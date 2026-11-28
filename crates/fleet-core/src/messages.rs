//! JSON payloads exchanged over MQTT.
//!
//! `#[derive(Serialize, Deserialize)]` makes serde generate the JSON
//! conversion code at compile time: no reflection, no runtime schema.

use serde::{Deserialize, Serialize};

use crate::EpochMillis;

/// One telemetry sample, published to `vehicles/{id}/telemetry` with QoS 1.
///
/// `(vehicle_id, msg_id)` uniquely identifies a sample. QoS 1 means the broker
/// may deliver the same sample more than once, so the ingestor dedups on this
/// pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Telemetry {
    pub vehicle_id: String,
    /// Per-vehicle message id: `boot_id << 32 | sequence`. The sequence
    /// increases by 1 per new sample; the boot id keeps ids unique when a
    /// device reboots and its counter restarts. A replayed (duplicate)
    /// message reuses the original `msg_id`.
    pub msg_id: u64,
    /// When the device took the sample (device clock, epoch ms).
    pub ts: EpochMillis,
    pub lat: f64,
    pub lon: f64,
    /// km/h
    pub speed: f64,
    pub battery_pct: f64,
    pub temp_c: f64,
}

/// A liveness signal, published to `vehicles/{id}/heartbeat`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Heartbeat {
    pub vehicle_id: String,
    pub ts: EpochMillis,
}

/// A command sent to a vehicle on `vehicles/{id}/commands`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Command {
    /// Assigned by the API. The vehicle echoes it back in its ack.
    pub command_id: String,
    pub name: String,
    /// Command-specific arguments. Missing in the JSON is the same as `null`.
    #[serde(default)]
    pub params: serde_json::Value,
}

/// Outcome of a command, as reported by the vehicle.
///
/// `rename_all = "snake_case"` serialises the variants as `"accepted"` and
/// `"rejected"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckStatus {
    Accepted,
    Rejected,
}

/// A vehicle's reply to a [`Command`], published to `vehicles/{id}/acks`.
///
/// Acks also travel over QoS 1, so the API may receive the same ack twice and
/// must handle it idempotently, just like a payment webhook.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommandAck {
    pub command_id: String,
    pub vehicle_id: String,
    pub status: AckStatus,
    /// Why the command was rejected, if it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub ts: EpochMillis,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_json_round_trip() {
        let t = Telemetry {
            vehicle_id: "veh-0001".into(),
            msg_id: 42,
            ts: 1_700_000_000_000,
            lat: 12.97,
            lon: 77.59,
            speed: 40.5,
            battery_pct: 81.0,
            temp_c: 35.2,
        };
        let json = serde_json::to_string(&t).unwrap();
        let back: Telemetry = serde_json::from_str(&json).unwrap();
        assert_eq!(t, back);
    }

    #[test]
    fn telemetry_rejects_missing_fields() {
        // No msg_id: this must fail to parse, not silently default to 0.
        let json =
            r#"{"vehicle_id":"v","ts":1,"lat":0,"lon":0,"speed":0,"battery_pct":50,"temp_c":20}"#;
        assert!(serde_json::from_str::<Telemetry>(json).is_err());
    }

    #[test]
    fn command_params_default_to_null() {
        let c: Command = serde_json::from_str(r#"{"command_id":"c1","name":"lock"}"#).unwrap();
        assert_eq!(c.params, serde_json::Value::Null);
    }

    #[test]
    fn ack_status_is_snake_case_and_reason_is_omitted_when_none() {
        let ack = CommandAck {
            command_id: "c1".into(),
            vehicle_id: "veh-0001".into(),
            status: AckStatus::Accepted,
            reason: None,
            ts: 1,
        };
        let json = serde_json::to_string(&ack).unwrap();
        assert!(json.contains(r#""status":"accepted""#));
        assert!(!json.contains("reason"));
    }
}

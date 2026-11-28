//! Validation of inbound messages. Pure functions: the caller passes in `now`.
//!
//! Anything that fails here is a "poison message": retrying it will never
//! help. The ingestor logs it, counts it and acks it, so the broker doesn't
//! redeliver it forever.

use thiserror::Error;

use crate::topics::{TopicError, validate_vehicle_id};
use crate::{EpochMillis, Heartbeat, Telemetry};

/// Devices may buffer data while offline and upload it later (uplink does
/// this), so old timestamps are legitimate up to a limit.
pub const MAX_AGE_MS: EpochMillis = 30 * 24 * 60 * 60 * 1000;
/// Allowed device clock drift into the future.
pub const MAX_FUTURE_SKEW_MS: EpochMillis = 5 * 60 * 1000;

#[derive(Debug, Error, PartialEq)]
pub enum ValidationError {
    #[error("payload vehicle_id `{payload}` does not match topic vehicle `{topic}`")]
    VehicleMismatch { topic: String, payload: String },
    #[error(transparent)]
    VehicleId(#[from] TopicError),
    #[error("msg_id {0} does not fit in a signed 64-bit integer")]
    MsgIdTooLarge(u64),
    #[error("timestamp {ts} is outside the accepted window (now = {now})")]
    Timestamp { ts: EpochMillis, now: EpochMillis },
    #[error("{field} = {value} is outside {min}..={max}")]
    OutOfRange {
        field: &'static str,
        value: f64,
        min: f64,
        max: f64,
    },
}

impl Telemetry {
    /// `topic_vehicle_id` comes from the MQTT topic. Requiring the payload to
    /// match stops one vehicle from writing data on behalf of another. (With
    /// broker ACLs, the topic itself is tied to the device's credentials.)
    pub fn validate(
        &self,
        topic_vehicle_id: &str,
        now: EpochMillis,
    ) -> Result<(), ValidationError> {
        check_vehicle(topic_vehicle_id, &self.vehicle_id)?;
        if i64::try_from(self.msg_id).is_err() {
            return Err(ValidationError::MsgIdTooLarge(self.msg_id));
        }
        check_ts(self.ts, now)?;
        range("lat", self.lat, -90.0, 90.0)?;
        range("lon", self.lon, -180.0, 180.0)?;
        range("speed", self.speed, 0.0, 400.0)?;
        range("battery_pct", self.battery_pct, 0.0, 100.0)?;
        range("temp_c", self.temp_c, -60.0, 200.0)?;
        Ok(())
    }
}

impl Heartbeat {
    pub fn validate(
        &self,
        topic_vehicle_id: &str,
        now: EpochMillis,
    ) -> Result<(), ValidationError> {
        check_vehicle(topic_vehicle_id, &self.vehicle_id)?;
        check_ts(self.ts, now)
    }
}

fn check_vehicle(topic: &str, payload: &str) -> Result<(), ValidationError> {
    validate_vehicle_id(payload)?;
    if topic == payload {
        Ok(())
    } else {
        Err(ValidationError::VehicleMismatch {
            topic: topic.to_owned(),
            payload: payload.to_owned(),
        })
    }
}

fn check_ts(ts: EpochMillis, now: EpochMillis) -> Result<(), ValidationError> {
    // saturating_* so extreme values can't overflow and panic in debug builds.
    let oldest = now.saturating_sub(MAX_AGE_MS);
    let newest = now.saturating_add(MAX_FUTURE_SKEW_MS);
    if ts > 0 && (oldest..=newest).contains(&ts) {
        Ok(())
    } else {
        Err(ValidationError::Timestamp { ts, now })
    }
}

/// `RangeInclusive::contains` is false for NaN, so NaN is rejected too.
fn range(field: &'static str, value: f64, min: f64, max: f64) -> Result<(), ValidationError> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        Err(ValidationError::OutOfRange {
            field,
            value,
            min,
            max,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: EpochMillis = 1_800_000_000_000;

    fn good() -> Telemetry {
        Telemetry {
            vehicle_id: "veh-1".into(),
            msg_id: 1,
            ts: NOW,
            lat: 12.9,
            lon: 77.5,
            speed: 50.0,
            battery_pct: 80.0,
            temp_c: 40.0,
        }
    }

    #[test]
    fn telemetry_validation_table() {
        // (description, mutation, expected to be valid?)
        type Case = (&'static str, fn(&mut Telemetry), bool);
        let cases: &[Case] = &[
            ("baseline", |_| {}, true),
            (
                "payload id differs from topic",
                |t| t.vehicle_id = "veh-2".into(),
                false,
            ),
            (
                "bad id characters",
                |t| t.vehicle_id = "veh/1".into(),
                false,
            ),
            ("msg_id too large", |t| t.msg_id = u64::MAX, false),
            ("msg_id at i64::MAX", |t| t.msg_id = i64::MAX as u64, true),
            ("ts zero", |t| t.ts = 0, false),
            (
                "ts 10 min in future",
                |t| t.ts = NOW + 10 * 60 * 1000,
                false,
            ),
            ("ts 4 min in future", |t| t.ts = NOW + 4 * 60 * 1000, true),
            (
                "ts 29 days old",
                |t| t.ts = NOW - 29 * 24 * 3600 * 1000,
                true,
            ),
            (
                "ts 31 days old",
                |t| t.ts = NOW - 31 * 24 * 3600 * 1000,
                false,
            ),
            ("lat > 90", |t| t.lat = 90.1, false),
            ("lon < -180", |t| t.lon = -180.5, false),
            ("negative speed", |t| t.speed = -1.0, false),
            ("battery 101", |t| t.battery_pct = 101.0, false),
            ("battery 0", |t| t.battery_pct = 0.0, true),
            ("temp NaN", |t| t.temp_c = f64::NAN, false),
            ("temp infinite", |t| t.temp_c = f64::INFINITY, false),
        ];
        for (desc, mutate, valid) in cases {
            let mut t = good();
            mutate(&mut t);
            assert_eq!(t.validate("veh-1", NOW).is_ok(), *valid, "{desc}");
        }
    }

    #[test]
    fn heartbeat_validation() {
        let hb = Heartbeat {
            vehicle_id: "veh-1".into(),
            ts: NOW,
        };
        assert!(hb.validate("veh-1", NOW).is_ok());
        assert!(hb.validate("veh-2", NOW).is_err());
        assert!(
            Heartbeat { ts: -5, ..hb }.validate("veh-1", NOW).is_err(),
            "negative ts"
        );
    }

    #[test]
    fn extreme_now_does_not_overflow() {
        let t = good();
        assert!(t.validate("veh-1", i64::MAX).is_err());
        assert!(t.validate("veh-1", i64::MIN).is_err());
    }
}

//! The MQTT topic layout, defined once.
//!
//! ```text
//! vehicles/{id}/telemetry   vehicle -> cloud   QoS 1
//! vehicles/{id}/heartbeat   vehicle -> cloud   QoS 0
//! vehicles/{id}/commands    cloud -> vehicle   QoS 1
//! vehicles/{id}/acks        vehicle -> cloud   QoS 1
//! alerts/{id}               cloud -> anyone    QoS 1
//! ```

use thiserror::Error;

/// Subscription filters for cloud-side consumers. `+` matches one topic level.
pub const ALL_TELEMETRY: &str = "vehicles/+/telemetry";
pub const ALL_HEARTBEATS: &str = "vehicles/+/heartbeat";
pub const ALL_ACKS: &str = "vehicles/+/acks";

pub fn telemetry(vehicle_id: &str) -> String {
    format!("vehicles/{vehicle_id}/telemetry")
}

pub fn heartbeat(vehicle_id: &str) -> String {
    format!("vehicles/{vehicle_id}/heartbeat")
}

pub fn commands(vehicle_id: &str) -> String {
    format!("vehicles/{vehicle_id}/commands")
}

pub fn acks(vehicle_id: &str) -> String {
    format!("vehicles/{vehicle_id}/acks")
}

pub fn alerts(vehicle_id: &str) -> String {
    format!("alerts/{vehicle_id}")
}

/// Which kind of `vehicles/{id}/...` message a topic carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageKind {
    Telemetry,
    Heartbeat,
    Commands,
    Acks,
}

/// A parsed `vehicles/{id}/{kind}` topic.
///
/// The lifetime `'a` says `vehicle_id` *borrows* from the topic string passed
/// to [`VehicleTopic::parse`]: no allocation and no copy. The compiler won't
/// let a `VehicleTopic` outlive the string it points into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VehicleTopic<'a> {
    pub vehicle_id: &'a str,
    pub kind: MessageKind,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TopicError {
    #[error("topic `{0}` is not of the form vehicles/{{id}}/{{kind}}")]
    Malformed(String),
    #[error("unknown message kind `{0}`")]
    UnknownKind(String),
    #[error("invalid vehicle id: {0}")]
    InvalidVehicleId(String),
}

impl<'a> VehicleTopic<'a> {
    pub fn parse(topic: &'a str) -> Result<Self, TopicError> {
        let mut parts = topic.split('/');
        // `let ... else` destructures, or runs the `else` branch (which must
        // return) when the pattern doesn't match.
        let (Some("vehicles"), Some(id), Some(kind), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(TopicError::Malformed(topic.to_owned()));
        };
        validate_vehicle_id(id)?;
        let kind = match kind {
            "telemetry" => MessageKind::Telemetry,
            "heartbeat" => MessageKind::Heartbeat,
            "commands" => MessageKind::Commands,
            "acks" => MessageKind::Acks,
            other => return Err(TopicError::UnknownKind(other.to_owned())),
        };
        Ok(Self {
            vehicle_id: id,
            kind,
        })
    }
}

/// Vehicle ids become topic levels, so they must not contain MQTT's level
/// separator or wildcards. Otherwise `veh/+` could subscribe to other cars'
/// topics.
pub fn validate_vehicle_id(id: &str) -> Result<(), TopicError> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(TopicError::InvalidVehicleId(id.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builders_and_parser_agree() {
        let cases = [
            (telemetry("veh-1"), MessageKind::Telemetry),
            (heartbeat("veh-1"), MessageKind::Heartbeat),
            (commands("veh-1"), MessageKind::Commands),
            (acks("veh-1"), MessageKind::Acks),
        ];
        for (topic, kind) in cases {
            let parsed = VehicleTopic::parse(&topic).unwrap();
            assert_eq!(parsed.vehicle_id, "veh-1");
            assert_eq!(parsed.kind, kind, "topic {topic}");
        }
    }

    #[test]
    fn parser_rejects_bad_topics() {
        let bad = [
            "",
            "vehicles",
            "vehicles/veh-1",
            "vehicles/veh-1/telemetry/extra",
            "cars/veh-1/telemetry",
            "vehicles//telemetry",
            "vehicles/veh+1/telemetry",
            "vehicles/veh-1/unknown",
        ];
        for topic in bad {
            assert!(
                VehicleTopic::parse(topic).is_err(),
                "should reject {topic:?}"
            );
        }
    }

    #[test]
    fn vehicle_id_rules() {
        assert!(validate_vehicle_id("veh-0001").is_ok());
        assert!(validate_vehicle_id("VIN_1HGCM82633A004352").is_ok());
        assert!(validate_vehicle_id("").is_err());
        assert!(validate_vehicle_id("a/b").is_err());
        assert!(validate_vehicle_id("#").is_err());
        assert!(validate_vehicle_id(&"x".repeat(65)).is_err());
    }
}

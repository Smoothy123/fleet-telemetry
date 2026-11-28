//! Shared types for the fleet-telemetry pipeline.
//!
//! Everything here is plain data plus pure helpers, so every component
//! (simulator, ingestor, rules, api) agrees on one wire format and one topic
//! layout, and the compiler catches it when one side changes.

pub mod alerts;
pub mod messages;
pub mod topics;
pub mod validate;

pub use alerts::{Alert, AlertKind, AlertState};
pub use messages::{AckStatus, Command, CommandAck, Heartbeat, Telemetry};
pub use topics::{MessageKind, TopicError, VehicleTopic};
pub use validate::ValidationError;

/// Milliseconds since the Unix epoch, the timestamp unit used on the wire.
///
/// `i64` (not `u64`) because that's what chrono and Postgres use, so we don't
/// need lossy casts later. Values before 1970 are rejected during validation.
pub type EpochMillis = i64;

/// Current wall-clock time in epoch milliseconds.
///
/// Returns 0 if the system clock is before 1970. That can't happen on a sane
/// host, and returning a value avoids a panic path.
pub fn now_millis() -> EpochMillis {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

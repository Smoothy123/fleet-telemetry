//! Fleet-wide counters, shared by all vehicle tasks.
//!
//! Why atomics instead of `Mutex<u64>`? Every vehicle task bumps these
//! constantly. An atomic increment is one CPU instruction with no lock, so
//! 1,000 tasks never wait on each other. A Mutex is the right tool when you
//! must update *several* values together. Here each counter is independent.

use std::sync::atomic::{AtomicU64, Ordering};

/// `*_sent` counts messages handed to the MQTT client, which may still be
/// queued locally (e.g. during a broker outage). `pubacks_received` is the
/// broker's confirmation of each QoS 1 message (telemetry + duplicates + acks).
#[derive(Debug, Default)]
pub struct Stats {
    pub telemetry_sent: AtomicU64,
    pub duplicates_sent: AtomicU64,
    pub heartbeats_sent: AtomicU64,
    pub publish_errors: AtomicU64,
    pub pubacks_received: AtomicU64,
    pub connects: AtomicU64,
    pub connection_errors: AtomicU64,
    pub commands_received: AtomicU64,
    pub commands_duplicate: AtomicU64,
    pub commands_invalid: AtomicU64,
    pub acks_sent: AtomicU64,
}

/// A plain copy of the counters at one moment, for logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub telemetry_sent: u64,
    pub duplicates_sent: u64,
    pub heartbeats_sent: u64,
    pub publish_errors: u64,
    pub pubacks_received: u64,
    pub connects: u64,
    pub connection_errors: u64,
    pub commands_received: u64,
    pub commands_duplicate: u64,
    pub commands_invalid: u64,
    pub acks_sent: u64,
}

/// `Relaxed` ordering: we only need each counter to be accurate on its own,
/// not ordered relative to other memory operations. That's the cheapest
/// ordering and is correct for counters.
pub fn inc(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

impl Stats {
    pub fn snapshot(&self) -> Snapshot {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Snapshot {
            telemetry_sent: load(&self.telemetry_sent),
            duplicates_sent: load(&self.duplicates_sent),
            heartbeats_sent: load(&self.heartbeats_sent),
            publish_errors: load(&self.publish_errors),
            pubacks_received: load(&self.pubacks_received),
            connects: load(&self.connects),
            connection_errors: load(&self.connection_errors),
            commands_received: load(&self.commands_received),
            commands_duplicate: load(&self.commands_duplicate),
            commands_invalid: load(&self.commands_invalid),
            acks_sent: load(&self.acks_sent),
        }
    }
}

impl Snapshot {
    pub fn log(&self, message: &'static str) {
        tracing::info!(
            telemetry_sent = self.telemetry_sent,
            duplicates_sent = self.duplicates_sent,
            heartbeats_sent = self.heartbeats_sent,
            publish_errors = self.publish_errors,
            pubacks_received = self.pubacks_received,
            connects = self.connects,
            connection_errors = self.connection_errors,
            commands_received = self.commands_received,
            commands_duplicate = self.commands_duplicate,
            commands_invalid = self.commands_invalid,
            acks_sent = self.acks_sent,
            "{message}"
        );
    }
}

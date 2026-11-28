//! How a vehicle responds to commands. Pure logic: no MQTT here.

use std::collections::{HashSet, VecDeque};

use fleet_core::{AckStatus, Command, CommandAck, EpochMillis};

/// Commands this fake vehicle knows how to run.
pub const KNOWN_COMMANDS: &[&str] = &["lock", "unlock", "horn", "reboot", "ota_update"];

/// Builds the ack for a command. Unknown command names are rejected with a
/// reason rather than ignored, so the API can show the operator *why* a
/// command failed. `ota_fails` is fault injection: this vehicle's firmware
/// install fails (for demoing rollout halts).
pub fn respond(cmd: &Command, vehicle_id: &str, now: EpochMillis, ota_fails: bool) -> CommandAck {
    let (status, reason) = if cmd.name == "ota_update" && ota_fails {
        (
            AckStatus::Rejected,
            Some("install failed: image signature verification error".to_owned()),
        )
    } else if KNOWN_COMMANDS.contains(&cmd.name.as_str()) {
        (AckStatus::Accepted, None)
    } else {
        (
            AckStatus::Rejected,
            Some(format!("unknown command `{}`", cmd.name)),
        )
    };
    CommandAck {
        command_id: cmd.command_id.clone(),
        vehicle_id: vehicle_id.to_owned(),
        status,
        reason,
        ts: now,
    }
}

/// Remembers the most recent command ids, oldest evicted first.
///
/// Commands arrive over QoS 1, so the vehicle can receive the same command
/// twice. Running "unlock" twice is harmless; "start OTA update" twice may not
/// be. So the vehicle runs each command once and simply re-sends the ack for a
/// duplicate. The re-sent ack also covers the case where our first ack was
/// lost. This is the device-side version of an idempotency key.
#[derive(Debug)]
pub struct RecentIds {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl RecentIds {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::with_capacity(capacity),
            seen: HashSet::with_capacity(capacity),
        }
    }

    /// Returns `true` the first time an id is seen, `false` for a duplicate.
    pub fn insert(&mut self, id: &str) -> bool {
        if self.seen.contains(id) {
            return false;
        }
        if self.order.len() == self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        self.order.push_back(id.to_owned());
        self.seen.insert(id.to_owned());
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(name: &str) -> Command {
        Command {
            command_id: "c-1".into(),
            name: name.into(),
            params: serde_json::Value::Null,
        }
    }

    #[test]
    fn known_and_unknown_commands() {
        // Table-driven: (command name, expected status, has reason?)
        let cases = [
            ("lock", AckStatus::Accepted, false),
            ("unlock", AckStatus::Accepted, false),
            ("self_destruct", AckStatus::Rejected, true),
            ("", AckStatus::Rejected, true),
        ];
        for (name, status, has_reason) in cases {
            let ack = respond(&cmd(name), "veh-0001", 5, false);
            assert_eq!(ack.status, status, "command {name:?}");
            assert_eq!(ack.reason.is_some(), has_reason, "command {name:?}");
            assert_eq!(ack.command_id, "c-1");
            assert_eq!(ack.vehicle_id, "veh-0001");
            assert_eq!(ack.ts, 5);
        }
    }

    #[test]
    fn ota_fault_injection_only_affects_ota() {
        assert_eq!(
            respond(&cmd("ota_update"), "v", 0, false).status,
            AckStatus::Accepted
        );
        let failed = respond(&cmd("ota_update"), "v", 0, true);
        assert_eq!(failed.status, AckStatus::Rejected);
        assert!(failed.reason.unwrap().contains("install failed"));
        assert_eq!(
            respond(&cmd("lock"), "v", 0, true).status,
            AckStatus::Accepted
        );
    }

    #[test]
    fn recent_ids_detects_duplicates_and_evicts() {
        let mut ids = RecentIds::new(2);
        assert!(ids.insert("a"));
        assert!(!ids.insert("a"), "duplicate");
        assert!(ids.insert("b"));
        assert!(ids.insert("c")); // evicts "a"
        assert!(ids.insert("a"), "evicted id counts as new again");
        assert!(!ids.insert("c"));
    }
}

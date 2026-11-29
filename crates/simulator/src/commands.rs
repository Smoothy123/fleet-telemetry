//! How a vehicle responds to commands. Pure logic: no MQTT here.

use std::collections::{HashSet, VecDeque};

use fleet_core::{AckStatus, Command, CommandAck, EpochMillis};

/// Commands this fake vehicle knows how to run.
pub const KNOWN_COMMANDS: &[&str] = &["lock", "unlock", "horn", "reboot", "ota_update"];

/// How this vehicle's OTA installs behave (fault injection for demos).
#[derive(Debug, Clone, Default)]
pub struct OtaBehaviour {
    /// This vehicle's installs always fail (e.g. flaky storage).
    pub install_fails: bool,
    /// Firmware versions that fail on *every* vehicle: a known-bad build.
    /// Makes the "bad release halts at the canary" demo deterministic.
    pub bad_versions: std::sync::Arc<[String]>,
}

impl OtaBehaviour {
    /// Why this OTA command fails, or `None` if it installs.
    fn failure(&self, cmd: &Command) -> Option<String> {
        let version = cmd
            .params
            .get("version")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if self.bad_versions.iter().any(|b| b == version) {
            Some(format!(
                "install failed: firmware {version} crashed on first boot"
            ))
        } else if self.install_fails {
            Some("install failed: image signature verification error".to_owned())
        } else {
            None
        }
    }
}

/// Builds the ack for a command. Unknown command names are rejected with a
/// reason rather than ignored, so the API can show the operator *why* a
/// command failed.
pub fn respond(
    cmd: &Command,
    vehicle_id: &str,
    now: EpochMillis,
    ota: &OtaBehaviour,
) -> CommandAck {
    let ota_failure = if cmd.name == "ota_update" {
        ota.failure(cmd)
    } else {
        None
    };
    let (status, reason) = if let Some(reason) = ota_failure {
        (AckStatus::Rejected, Some(reason))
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
            let ack = respond(&cmd(name), "veh-0001", 5, &OtaBehaviour::default());
            assert_eq!(ack.status, status, "command {name:?}");
            assert_eq!(ack.reason.is_some(), has_reason, "command {name:?}");
            assert_eq!(ack.command_id, "c-1");
            assert_eq!(ack.vehicle_id, "veh-0001");
            assert_eq!(ack.ts, 5);
        }
    }

    #[test]
    fn ota_fault_injection_only_affects_ota() {
        let healthy = OtaBehaviour::default();
        let flaky = OtaBehaviour {
            install_fails: true,
            ..OtaBehaviour::default()
        };
        assert_eq!(
            respond(&cmd("ota_update"), "v", 0, &healthy).status,
            AckStatus::Accepted
        );
        let failed = respond(&cmd("ota_update"), "v", 0, &flaky);
        assert_eq!(failed.status, AckStatus::Rejected);
        assert!(failed.reason.unwrap().contains("install failed"));
        assert_eq!(
            respond(&cmd("lock"), "v", 0, &flaky).status,
            AckStatus::Accepted
        );
    }

    #[test]
    fn bad_version_fails_on_every_vehicle() {
        let ota = OtaBehaviour {
            install_fails: false,
            bad_versions: vec!["3.0.1-bad".to_string()].into(),
        };
        let mut c = cmd("ota_update");
        c.params = serde_json::json!({"version": "3.0.1-bad"});
        let ack = respond(&c, "v", 0, &ota);
        assert_eq!(ack.status, AckStatus::Rejected);
        assert!(ack.reason.unwrap().contains("3.0.1-bad"));
        c.params = serde_json::json!({"version": "3.0.0"});
        assert_eq!(respond(&c, "v", 0, &ota).status, AckStatus::Accepted);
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

//! Staged OTA rollout policy: pure functions, like the alert rules.
//!
//! A rollout sends `ota_update` to a small *canary* slice of the fleet first.
//! Only if the canary succeeds does it expand to everyone else. If failures
//! cross the threshold at any point, it halts and the rest of the fleet never
//! receives the update.

use std::fmt;

/// Outcome counts for one stage. `pending = targeted - succeeded - failed`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub targeted: u32,
    pub succeeded: u32,
    pub failed: u32,
}

impl Tally {
    pub fn pending(self) -> u32 {
        self.targeted.saturating_sub(self.succeeded + self.failed)
    }
}

/// `std::ops::Add` lets us write `canary + full`.
impl std::ops::Add for Tally {
    type Output = Tally;
    fn add(self, o: Tally) -> Tally {
        Tally {
            targeted: self.targeted + o.targeted,
            succeeded: self.succeeded + o.succeeded,
            failed: self.failed + o.failed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Canary,
    Full,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// Results still pending, threshold not breached: keep waiting.
    Wait,
    /// Canary passed: send to the rest of the fleet.
    Expand,
    Complete,
    Halt(String),
}

impl fmt::Display for Decision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wait => f.write_str("wait"),
            Self::Expand => f.write_str("expand"),
            Self::Complete => f.write_str("complete"),
            Self::Halt(r) => write!(f, "halt: {r}"),
        }
    }
}

/// Decides the next step.
///
/// Halt rule: halt once `failed / targeted` exceeds the threshold, counting
/// every vehicle targeted so far. That's the earliest moment the outcome is
/// *certain*: even if every pending vehicle succeeded, the failure rate would
/// still be over the limit. So a halt is never a false alarm (one early
/// failure out of 50 doesn't trip it), and it never waits longer than needed.
pub fn decide(stage: Stage, canary: Tally, full: Tally, failure_threshold_pct: f64) -> Decision {
    let so_far = match stage {
        Stage::Canary => canary,
        Stage::Full => canary + full,
    };
    if so_far.targeted > 0 {
        let failure_pct = f64::from(so_far.failed) * 100.0 / f64::from(so_far.targeted);
        if failure_pct > failure_threshold_pct {
            let scope = match stage {
                Stage::Canary => "canary",
                Stage::Full => "rollout",
            };
            return Decision::Halt(format!(
                "{scope} failure rate {failure_pct:.1}% ({}/{}) exceeds {failure_threshold_pct}%",
                so_far.failed, so_far.targeted
            ));
        }
    }
    if so_far.pending() > 0 {
        return Decision::Wait;
    }
    match stage {
        Stage::Canary if full.targeted > 0 => Decision::Expand,
        _ => Decision::Complete,
    }
}

/// Splits `vehicles` into (canary, rest). Deterministic: vehicles are ordered
/// by a stable hash of (rollout id, vehicle id), and the first
/// `ceil(pct% * n)` become the canary. So the same rollout always picks the
/// same canary, different rollouts pick different ones (no vehicle is always
/// the guinea pig), and the canary isn't biased by id order (e.g. the oldest
/// vehicles).
pub fn split_canary<'a>(
    rollout_id: &str,
    vehicles: &'a [String],
    canary_pct: u8,
) -> (Vec<&'a str>, Vec<&'a str>) {
    let mut ordered: Vec<&str> = vehicles.iter().map(String::as_str).collect();
    ordered.sort_by_key(|v| (fnv1a(rollout_id, v), *v));
    ordered.dedup();
    let pct = usize::from(canary_pct.min(100));
    let n = (ordered.len() * pct).div_ceil(100);
    let rest = ordered.split_off(n.min(ordered.len()));
    (ordered, rest)
}

/// FNV-1a: tiny, stable across Rust versions and platforms (unlike
/// `std::hash::DefaultHasher`, which is randomly seeded per process).
fn fnv1a(salt: &str, s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in salt.bytes().chain([0u8]).chain(s.bytes()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(targeted: u32, succeeded: u32, failed: u32) -> Tally {
        Tally {
            targeted,
            succeeded,
            failed,
        }
    }

    #[test]
    fn decision_table() {
        use Decision::*;
        use Stage::*;
        let none = Tally::default();
        // (description, stage, canary, full, threshold %, expected)
        let cases: Vec<(&str, Stage, Tally, Tally, f64, Decision)> = vec![
            (
                "canary in progress",
                Canary,
                t(10, 3, 0),
                t(90, 0, 0),
                10.0,
                Wait,
            ),
            (
                "canary all good -> expand",
                Canary,
                t(10, 10, 0),
                t(90, 0, 0),
                10.0,
                Expand,
            ),
            (
                "1/10 failed = 10%, not above 10%",
                Canary,
                t(10, 9, 1),
                t(90, 0, 0),
                10.0,
                Expand,
            ),
            (
                "2/10 failed -> halt even with others pending",
                Canary,
                t(10, 0, 2),
                t(90, 0, 0),
                10.0,
                Halt(String::new()),
            ),
            (
                "1 early failure of 50 is not certain yet",
                Canary,
                t(50, 0, 1),
                t(50, 0, 0),
                10.0,
                Wait,
            ),
            (
                "canary of 100% completes without a full stage",
                Canary,
                t(5, 5, 0),
                none,
                10.0,
                Complete,
            ),
            (
                "full stage in progress",
                Full,
                t(10, 10, 0),
                t(90, 50, 5),
                10.0,
                Wait,
            ),
            (
                "full stage done",
                Full,
                t(10, 10, 0),
                t(90, 85, 5),
                10.0,
                Complete,
            ),
            (
                "full stage crosses threshold cumulatively",
                Full,
                t(10, 9, 1),
                t(90, 0, 10),
                10.0,
                Halt(String::new()),
            ),
            (
                "zero tolerance halts on first failure",
                Canary,
                t(10, 0, 1),
                t(90, 0, 0),
                0.0,
                Halt(String::new()),
            ),
            (
                "empty rollout completes",
                Canary,
                none,
                none,
                10.0,
                Complete,
            ),
        ];
        for (desc, stage, canary, full, threshold, expected) in cases {
            let got = decide(stage, canary, full, threshold);
            match (&got, &expected) {
                (Halt(reason), Halt(_)) => assert!(reason.contains("exceeds"), "{desc}: {reason}"),
                _ => assert_eq!(got, expected, "{desc}"),
            }
        }
    }

    #[test]
    fn canary_split_is_deterministic_sized_and_partitioning() {
        let fleet: Vec<String> = (0..1000).map(|i| format!("veh-{i:04}")).collect();
        let (canary, rest) = split_canary("r1", &fleet, 5);
        assert_eq!(canary.len(), 50);
        assert_eq!(canary.len() + rest.len(), 1000);
        assert!(canary.iter().all(|v| !rest.contains(v)), "disjoint");
        assert_eq!(
            split_canary("r1", &fleet, 5).0,
            canary,
            "same rollout, same canary"
        );
        assert_ne!(
            split_canary("r2", &fleet, 5).0,
            canary,
            "different rollout, different canary"
        );
        // Not just the lowest ids.
        assert!(canary.iter().any(|v| *v > "veh-0500"));
    }

    #[test]
    fn canary_rounds_up_and_handles_edges() {
        let fleet: Vec<String> = (0..3).map(|i| format!("v{i}")).collect();
        assert_eq!(
            split_canary("r", &fleet, 1).0.len(),
            1,
            "1% of 3 rounds up to 1"
        );
        assert_eq!(split_canary("r", &fleet, 100).1.len(), 0);
        assert_eq!(split_canary("r", &[], 10), (vec![], vec![]));
    }
}

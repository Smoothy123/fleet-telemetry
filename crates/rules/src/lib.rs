//! Alert rules as a pure function:
//!
//! ```text
//! step(vehicle_id, state, input, now, config) -> (new_state, alerts)
//! ```
//!
//! Same inputs always give the same outputs. The engine never reads the
//! clock (`now` is passed in) and never touches the network or database. So
//! a test like "battery low for 29 s → nothing, 30 s → alert" is a plain
//! function call that runs in microseconds, with no sleeping and no mocks.
//!
//! Two notions of time, on purpose:
//! - **Threshold rules** (battery, temperature) use the *device* timestamp of
//!   each sample (event time). "Low for 30 s" means 30 s of the vehicle's own
//!   readings, even if the data arrives late or in a burst after a dead zone.
//! - **Offline detection** uses *server* time (processing time). Silence
//!   can only be noticed by our own clock, since a silent vehicle sends no
//!   timestamps.

pub mod rollout;

use std::collections::HashMap;

use fleet_core::{Alert, AlertKind, AlertState, EpochMillis};

/// Thresholds. Each "clear" level differs from its "raise" level
/// (hysteresis), so a reading wobbling around the threshold doesn't produce
/// a flood of raise/clear pairs.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleConfig {
    /// Raise when battery < this...
    pub low_battery_pct: f64,
    /// ...for at least this long (device time)...
    pub low_battery_hold_ms: EpochMillis,
    /// ...and clear once battery >= this.
    pub low_battery_clear_pct: f64,
    pub high_temp_c: f64,
    pub high_temp_hold_ms: EpochMillis,
    pub high_temp_clear_c: f64,
    /// Raise offline after this long with no telemetry or heartbeat (server
    /// time).
    pub offline_after_ms: EpochMillis,
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            low_battery_pct: 20.0,
            low_battery_hold_ms: 30_000,
            low_battery_clear_pct: 25.0,
            high_temp_c: 90.0,
            high_temp_hold_ms: 0,
            high_temp_clear_c: 85.0,
            offline_after_ms: 30_000,
        }
    }
}

/// Only the fields the rules need. Decoupled from the wire format, so adding
/// a telemetry field doesn't touch the rules.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub ts: EpochMillis,
    pub battery_pct: f64,
    pub temp_c: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Input {
    Sample(Sample),
    Heartbeat,
    /// Periodic timer, so offline detection can fire with no data arriving.
    Tick,
}

/// One debounced threshold condition.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Condition {
    /// Device time of the first sample in the current breach.
    pending_since: Option<EpochMillis>,
    active: bool,
}

impl Condition {
    pub fn is_active(&self) -> bool {
        self.active
    }
}

/// Everything the engine remembers about one vehicle.
///
/// `Copy`: it's a few numbers and flags, so passing it by value is as cheap
/// as passing a pointer. `step` takes the old state by value and returns a
/// new one, with no shared mutable state anywhere.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct VehicleState {
    pub low_battery: Condition,
    pub high_temp: Condition,
    /// Server time we last heard from the vehicle.
    pub last_seen: Option<EpochMillis>,
    pub offline: bool,
    /// Device time of the newest sample so far, to spot out-of-order data.
    pub last_sample_ts: Option<EpochMillis>,
}

/// The pure transition function.
pub fn step(
    vehicle_id: &str,
    mut state: VehicleState,
    input: Input,
    now: EpochMillis,
    cfg: &RuleConfig,
) -> (VehicleState, Vec<Alert>) {
    // `state` was passed by value, so it's our own copy and mutating it
    // affects nothing outside. The caller sees the result only through the
    // return value.
    let mut alerts = Vec::new();
    let alert = |kind, transition, at, value, message: String| Alert {
        vehicle_id: vehicle_id.to_owned(),
        kind,
        state: transition,
        at,
        value,
        message,
    };

    match input {
        Input::Sample(s) => {
            mark_alive(&mut state, now, &mut alerts, &alert);

            // A sample older than one we've already evaluated came in out of
            // order (e.g. a redelivery after a reconnect). It still proves
            // the vehicle is alive, but it must not move threshold state
            // backwards in time.
            let in_order = state.last_sample_ts.is_none_or(|last| s.ts >= last);
            if in_order {
                state.last_sample_ts = Some(s.ts);

                let (cond, t) = debounce(
                    state.low_battery,
                    s.battery_pct < cfg.low_battery_pct,
                    s.battery_pct >= cfg.low_battery_clear_pct,
                    s.ts,
                    cfg.low_battery_hold_ms,
                );
                state.low_battery = cond;
                if let Some(t) = t {
                    let msg = match t {
                        AlertState::Raised => format!(
                            "battery {:.1}% below {}% for at least {}s",
                            s.battery_pct,
                            cfg.low_battery_pct,
                            cfg.low_battery_hold_ms / 1000
                        ),
                        AlertState::Cleared => {
                            format!("battery recovered to {:.1}%", s.battery_pct)
                        }
                    };
                    alerts.push(alert(
                        AlertKind::LowBattery,
                        t,
                        s.ts,
                        Some(s.battery_pct),
                        msg,
                    ));
                }

                let (cond, t) = debounce(
                    state.high_temp,
                    s.temp_c > cfg.high_temp_c,
                    s.temp_c <= cfg.high_temp_clear_c,
                    s.ts,
                    cfg.high_temp_hold_ms,
                );
                state.high_temp = cond;
                if let Some(t) = t {
                    let msg = match t {
                        AlertState::Raised => {
                            format!("temperature {:.1}°C above {}°C", s.temp_c, cfg.high_temp_c)
                        }
                        AlertState::Cleared => format!("temperature back to {:.1}°C", s.temp_c),
                    };
                    alerts.push(alert(AlertKind::HighTemp, t, s.ts, Some(s.temp_c), msg));
                }
            }
        }
        Input::Heartbeat => mark_alive(&mut state, now, &mut alerts, &alert),
        Input::Tick => {
            if let Some(seen) = state.last_seen
                && !state.offline
                && now.saturating_sub(seen) >= cfg.offline_after_ms
            {
                state.offline = true;
                let silent_s = now.saturating_sub(seen) / 1000;
                alerts.push(alert(
                    AlertKind::Offline,
                    AlertState::Raised,
                    now,
                    None,
                    format!("no telemetry or heartbeat for {silent_s}s"),
                ));
            }
        }
    }
    (state, alerts)
}

/// Any message proves the vehicle is alive, and clears offline if it was set.
fn mark_alive<F>(state: &mut VehicleState, now: EpochMillis, alerts: &mut Vec<Alert>, alert: &F)
where
    F: Fn(AlertKind, AlertState, EpochMillis, Option<f64>, String) -> Alert,
{
    state.last_seen = Some(state.last_seen.map_or(now, |t| t.max(now)));
    if state.offline {
        state.offline = false;
        alerts.push(alert(
            AlertKind::Offline,
            AlertState::Cleared,
            now,
            None,
            "vehicle is reporting again".into(),
        ));
    }
}

/// Debounce + hysteresis for one condition:
///
/// - inactive and `breached` → start (or continue) the hold timer; raise once
///   the breach has lasted `hold_ms`
/// - inactive and not breached → reset the timer
/// - active and `recovered` → clear
/// - active otherwise → no change (this band is the hysteresis)
fn debounce(
    cond: Condition,
    breached: bool,
    recovered: bool,
    ts: EpochMillis,
    hold_ms: EpochMillis,
) -> (Condition, Option<AlertState>) {
    if cond.active {
        return if recovered {
            (Condition::default(), Some(AlertState::Cleared))
        } else {
            (cond, None)
        };
    }
    if !breached {
        return (Condition::default(), None);
    }
    let since = cond.pending_since.unwrap_or(ts);
    if ts.saturating_sub(since) >= hold_ms {
        (
            Condition {
                pending_since: Some(since),
                active: true,
            },
            Some(AlertState::Raised),
        )
    } else {
        (
            Condition {
                pending_since: Some(since),
                active: false,
            },
            None,
        )
    }
}

/// Holds the state for every vehicle and applies [`step`].
///
/// Still free of I/O: it owns a `HashMap` and calls a pure function. The
/// ingestor's writer task owns the one `Engine`, so it needs no `Mutex`.
#[derive(Debug, Default)]
pub struct Engine {
    cfg: RuleConfig,
    vehicles: HashMap<String, VehicleState>,
}

impl Engine {
    pub fn new(cfg: RuleConfig) -> Self {
        Self {
            cfg,
            vehicles: HashMap::new(),
        }
    }

    pub fn config(&self) -> &RuleConfig {
        &self.cfg
    }

    pub fn len(&self) -> usize {
        self.vehicles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.vehicles.is_empty()
    }

    pub fn state(&self, vehicle_id: &str) -> Option<VehicleState> {
        self.vehicles.get(vehicle_id).copied()
    }

    /// Applies one input to one vehicle.
    pub fn apply(&mut self, vehicle_id: &str, input: Input, now: EpochMillis) -> Vec<Alert> {
        let old = self.vehicles.get(vehicle_id).copied().unwrap_or_default();
        let (new, alerts) = step(vehicle_id, old, input, now, &self.cfg);
        // Only allocate an owned key the first time we see a vehicle.
        match self.vehicles.get_mut(vehicle_id) {
            Some(slot) => *slot = new,
            None => {
                self.vehicles.insert(vehicle_id.to_owned(), new);
            }
        }
        alerts
    }

    /// Ticks every known vehicle. Output is sorted by vehicle id, so it's
    /// deterministic regardless of `HashMap` iteration order.
    pub fn tick(&mut self, now: EpochMillis) -> Vec<Alert> {
        let mut alerts = Vec::new();
        for (id, state) in &mut self.vehicles {
            let (new, mut out) = step(id, *state, Input::Tick, now, &self.cfg);
            *state = new;
            alerts.append(&mut out);
        }
        alerts.sort_by(|a, b| a.vehicle_id.cmp(&b.vehicle_id));
        alerts
    }

    /// Rebuilds state after a restart from what the database knows: when the
    /// vehicle was last seen and which alerts are still active. Without this,
    /// an alert active before a restart would never be cleared, and a vehicle
    /// that went silent while we were down would never be flagged offline.
    pub fn restore(&mut self, vehicle_id: &str, last_seen: EpochMillis, active: &[AlertKind]) {
        let mut state = self.vehicles.get(vehicle_id).copied().unwrap_or_default();
        state.last_seen = Some(state.last_seen.map_or(last_seen, |t| t.max(last_seen)));
        for kind in active {
            match kind {
                AlertKind::LowBattery => state.low_battery.active = true,
                AlertKind::HighTemp => state.high_temp.active = true,
                AlertKind::Offline => state.offline = true,
            }
        }
        self.vehicles.insert(vehicle_id.to_owned(), state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use AlertKind::*;
    use AlertState::*;

    const T0: EpochMillis = 1_800_000_000_000;

    fn sample(ts_offset_s: i64, battery: f64, temp: f64) -> Input {
        Input::Sample(Sample {
            ts: T0 + ts_offset_s * 1000,
            battery_pct: battery,
            temp_c: temp,
        })
    }

    /// One scenario: a list of (server time offset in seconds, input) and the
    /// alerts expected over the whole run, as (kind, state) pairs in order.
    struct Scenario {
        name: &'static str,
        steps: Vec<(i64, Input)>,
        expect: Vec<(AlertKind, AlertState)>,
    }

    fn run(cfg: &RuleConfig, steps: &[(i64, Input)]) -> Vec<(AlertKind, AlertState)> {
        let mut state = VehicleState::default();
        let mut out = Vec::new();
        for (t, input) in steps {
            let (next, alerts) = step("v1", state, *input, T0 + t * 1000, cfg);
            state = next;
            out.extend(alerts.into_iter().map(|a| (a.kind, a.state)));
        }
        out
    }

    /// Table-driven: each row is a scenario run through the pure function.
    #[test]
    fn rule_scenarios() {
        let cfg = RuleConfig::default();
        let ok = 80.0;
        let cool = 40.0;
        let scenarios = vec![
            Scenario {
                name: "healthy vehicle raises nothing",
                steps: (0..60).map(|s| (s, sample(s, ok, cool))).collect(),
                expect: vec![],
            },
            Scenario {
                name: "low battery for 29s does not raise (debounce)",
                steps: (0..30).map(|s| (s, sample(s, 15.0, cool))).collect(),
                expect: vec![],
            },
            Scenario {
                name: "low battery for exactly 30s raises once",
                steps: (0..=40).map(|s| (s, sample(s, 15.0, cool))).collect(),
                expect: vec![(LowBattery, Raised)],
            },
            Scenario {
                name: "a dip that recovers inside the window resets the timer",
                steps: vec![
                    (0, sample(0, 15.0, cool)),
                    (20, sample(20, 15.0, cool)),
                    (21, sample(21, 21.0, cool)), // back above 20: timer resets
                    (22, sample(22, 15.0, cool)),
                    (50, sample(50, 15.0, cool)), // only 28s since the reset
                ],
                expect: vec![],
            },
            Scenario {
                name: "hysteresis: 20..25% band neither clears nor re-raises",
                steps: vec![
                    (0, sample(0, 10.0, cool)),
                    (30, sample(30, 10.0, cool)), // raise
                    (31, sample(31, 22.0, cool)), // in band: still active
                    (32, sample(32, 19.0, cool)),
                    (33, sample(33, 24.9, cool)),
                    (34, sample(34, 25.0, cool)), // clear
                ],
                expect: vec![(LowBattery, Raised), (LowBattery, Cleared)],
            },
            Scenario {
                name: "high temperature raises immediately and clears at 85",
                steps: vec![
                    (0, sample(0, ok, 91.0)),
                    (1, sample(1, ok, 95.0)), // still hot: no repeat
                    (2, sample(2, ok, 86.0)), // in band
                    (3, sample(3, ok, 85.0)), // clear
                ],
                expect: vec![(HighTemp, Raised), (HighTemp, Cleared)],
            },
            Scenario {
                name: "exactly 90C is not above 90C",
                steps: vec![(0, sample(0, ok, 90.0))],
                expect: vec![],
            },
            Scenario {
                name: "debounce uses device time, so a late burst still raises",
                // The server receives all samples within one second, but the
                // device timestamps span 30s of low battery.
                steps: (0..=30).map(|s| (100, sample(s, 15.0, cool))).collect(),
                expect: vec![(LowBattery, Raised)],
            },
            Scenario {
                name: "out-of-order sample does not clear an active alert",
                steps: vec![
                    (0, sample(0, 10.0, cool)),
                    (30, sample(30, 10.0, cool)), // raise
                    (31, sample(5, 90.0, cool)),  // older reading arriving late
                ],
                expect: vec![(LowBattery, Raised)],
            },
            Scenario {
                name: "offline after 30s of silence, cleared by next heartbeat",
                steps: vec![
                    (0, Input::Heartbeat),
                    (29, Input::Tick), // 29s: not yet
                    (30, Input::Tick), // raise
                    (45, Input::Tick), // no repeat
                    (50, Input::Heartbeat),
                ],
                expect: vec![(Offline, Raised), (Offline, Cleared)],
            },
            Scenario {
                name: "telemetry also counts as liveness",
                steps: vec![
                    (0, sample(0, ok, cool)),
                    (25, sample(25, ok, cool)),
                    (50, Input::Tick), // only 25s since the last sample
                ],
                expect: vec![],
            },
            Scenario {
                name: "never-seen vehicle is never offline",
                steps: vec![(1_000, Input::Tick)],
                expect: vec![],
            },
            Scenario {
                name: "two conditions can be active at once",
                steps: vec![
                    (0, sample(0, 10.0, 95.0)), // hot now; battery timer starts
                    (30, sample(30, 10.0, 95.0)),
                ],
                expect: vec![(HighTemp, Raised), (LowBattery, Raised)],
            },
        ];

        for s in scenarios {
            assert_eq!(run(&cfg, &s.steps), s.expect, "scenario: {}", s.name);
        }
    }

    #[test]
    fn step_is_deterministic_and_does_not_mutate_its_input() {
        let cfg = RuleConfig::default();
        let before = VehicleState::default();
        let a = step("v1", before, sample(0, 10.0, 95.0), T0, &cfg);
        let b = step("v1", before, sample(0, 10.0, 95.0), T0, &cfg);
        assert_eq!(a, b);
        assert_eq!(before, VehicleState::default());
    }

    #[test]
    fn alert_payload_carries_vehicle_value_and_event_time() {
        let cfg = RuleConfig::default();
        let (_, alerts) = step(
            "veh-9",
            VehicleState::default(),
            sample(7, 80.0, 99.5),
            T0,
            &cfg,
        );
        let a = &alerts[0];
        assert_eq!(a.vehicle_id, "veh-9");
        assert_eq!(a.at, T0 + 7_000, "threshold alerts use device time");
        assert_eq!(a.value, Some(99.5));
        assert!(a.message.contains("99.5"));
    }

    #[test]
    fn engine_tracks_vehicles_independently_and_ticks_deterministically() {
        let mut e = Engine::new(RuleConfig::default());
        e.apply("b", Input::Heartbeat, T0);
        e.apply("a", Input::Heartbeat, T0);
        e.apply("c", Input::Heartbeat, T0 + 20_000);
        let alerts = e.tick(T0 + 30_000);
        let ids: Vec<_> = alerts.iter().map(|a| a.vehicle_id.as_str()).collect();
        assert_eq!(ids, ["a", "b"], "c was seen 10s ago; output sorted");
        assert!(e.tick(T0 + 31_000).is_empty(), "no repeats");
        assert_eq!(e.len(), 3);
    }

    #[test]
    fn restore_lets_a_pre_restart_alert_clear() {
        let mut e = Engine::new(RuleConfig::default());
        e.restore("v1", T0, &[LowBattery, Offline]);
        let alerts = e.apply("v1", sample(0, 90.0, 40.0), T0 + 1_000);
        let got: Vec<_> = alerts.iter().map(|a| (a.kind, a.state)).collect();
        assert_eq!(got, vec![(Offline, Cleared), (LowBattery, Cleared)]);
    }

    #[test]
    fn restore_flags_vehicles_that_went_silent_while_we_were_down() {
        let mut e = Engine::new(RuleConfig::default());
        e.restore("v1", T0, &[]);
        let alerts = e.tick(T0 + 60_000);
        assert_eq!(alerts.len(), 1);
        assert_eq!((alerts[0].kind, alerts[0].state), (Offline, Raised));
    }
}

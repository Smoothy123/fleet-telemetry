//! The physics of a fake vehicle: a seeded random walk.
//!
//! No I/O and no clock reads. The caller passes in the RNG and the timestamp,
//! so tests are deterministic.

use std::collections::VecDeque;

use fleet_core::{EpochMillis, Telemetry};
use rand::{Rng, RngExt};

const MAX_SPEED_KMH: f64 = 120.0;

/// Builds the first msg_id of a boot: `boot_id << 32 | 1`.
///
/// The ingestor dedups on (vehicle_id, msg_id). A plain counter that
/// restarts at 1 after a reboot would collide with the previous boot's ids,
/// and every new message would be silently dropped as a "duplicate". (This
/// happened: re-running the Compose demo stored nothing.) Putting a boot id in
/// the high 32 bits keeps ids unique across reboots and increasing, while the
/// low 32 bits still count messages within a boot (gaps = loss). `boot_id` is
/// masked to 31 bits so msg_id always fits Postgres BIGINT (i64).
pub fn first_msg_id(boot_id: u32) -> u64 {
    (u64::from(boot_id & 0x7FFF_FFFF) << 32) | 1
}
/// Roughly how many km one degree of latitude spans.
const KM_PER_DEG: f64 = 111.0;

#[derive(Debug, Clone)]
pub struct VehicleModel {
    vehicle_id: String,
    next_msg_id: u64,
    lat: f64,
    lon: f64,
    heading_rad: f64,
    speed: f64,
    battery_pct: f64,
    temp_c: f64,
    /// Fault injection: a failing cooling system, for demoing high_temp
    /// alerts.
    overheating: bool,
}

impl VehicleModel {
    /// Starts somewhere around Bengaluru. Battery starts between 15% and 100%,
    /// so some vehicles begin near the low-battery threshold and alerts show
    /// up quickly in demos.
    pub fn new<R: Rng>(vehicle_id: String, boot_id: u32, rng: &mut R) -> Self {
        Self {
            vehicle_id,
            next_msg_id: first_msg_id(boot_id),
            lat: 12.97 + rng.random_range(-0.1..0.1),
            lon: 77.59 + rng.random_range(-0.1..0.1),
            heading_rad: rng.random_range(0.0..std::f64::consts::TAU),
            speed: rng.random_range(0.0..60.0),
            battery_pct: rng.random_range(15.0..100.0),
            temp_c: rng.random_range(25.0..40.0),
            overheating: false,
        }
    }

    pub fn set_overheating(&mut self, on: bool) {
        self.overheating = on;
    }

    /// Moves the vehicle forward `dt_secs` and returns the new sample.
    ///
    /// `&mut self`: this method needs exclusive (mutable) access to update
    /// the state. The borrow checker ensures nothing else reads the model
    /// while we're writing to it.
    pub fn step<R: Rng>(&mut self, rng: &mut R, dt_secs: f64, now: EpochMillis) -> Telemetry {
        // Speed: random walk, clamped.
        self.speed = (self.speed + rng.random_range(-5.0..5.0)).clamp(0.0, MAX_SPEED_KMH);
        self.heading_rad =
            (self.heading_rad + rng.random_range(-0.2..0.2)).rem_euclid(std::f64::consts::TAU);

        // Position: distance travelled along the current heading.
        let km = self.speed * dt_secs / 3600.0;
        self.lat = (self.lat + km * self.heading_rad.cos() / KM_PER_DEG).clamp(-89.0, 89.0);
        let lon_scale = KM_PER_DEG * self.lat.to_radians().cos();
        self.lon += km * self.heading_rad.sin() / lon_scale;
        if self.lon > 180.0 {
            self.lon -= 360.0;
        } else if self.lon < -180.0 {
            self.lon += 360.0;
        }

        // Battery drains faster at speed and never goes negative.
        let drain_per_sec = 0.002 + self.speed * 0.0002;
        self.battery_pct = (self.battery_pct - drain_per_sec * dt_secs).max(0.0);

        // Temperature eases toward a speed-dependent target, plus noise.
        let fault = if self.overheating { 65.0 } else { 0.0 };
        let target = 30.0 + self.speed * 0.45 + fault;
        self.temp_c += (target - self.temp_c) * 0.1 + rng.random_range(-0.5..0.5);

        let msg_id = self.next_msg_id;
        self.next_msg_id += 1;

        Telemetry {
            vehicle_id: self.vehicle_id.clone(),
            msg_id,
            ts: now,
            lat: self.lat,
            lon: self.lon,
            speed: self.speed,
            battery_pct: self.battery_pct,
            temp_c: self.temp_c,
        }
    }
}

/// Keeps the last N payloads that were sent, so they can be re-sent unchanged
/// to simulate duplicate delivery.
#[derive(Debug)]
pub struct ReplayBuffer {
    capacity: usize,
    items: VecDeque<Vec<u8>>,
}

impl ReplayBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            items: VecDeque::with_capacity(capacity),
        }
    }

    /// Takes ownership of `payload`. The caller passes in a clone if it still
    /// needs its own copy.
    pub fn push(&mut self, payload: Vec<u8>) {
        if self.capacity == 0 {
            return;
        }
        if self.items.len() == self.capacity {
            self.items.pop_front();
        }
        self.items.push_back(payload);
    }

    /// Returns a borrowed reference to a random stored payload. Callers clone
    /// it only if they actually send it.
    pub fn pick<R: Rng>(&self, rng: &mut R) -> Option<&Vec<u8>> {
        if self.items.is_empty() {
            return None;
        }
        self.items.get(rng.random_range(0..self.items.len()))
    }
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    #[test]
    fn msg_ids_are_sequential_and_values_stay_in_range() {
        let mut rng = StdRng::seed_from_u64(7);
        let mut v = VehicleModel::new("veh-0001".into(), 0, &mut rng);
        for i in 1..=10_000u64 {
            let t = v.step(&mut rng, 1.0, 1_000 * i64::try_from(i).unwrap());
            assert_eq!(t.msg_id, i, "boot 0: low bits count from 1");
            assert!(
                (0.0..=MAX_SPEED_KMH).contains(&t.speed),
                "speed {}",
                t.speed
            );
            assert!((0.0..=100.0).contains(&t.battery_pct));
            assert!((-90.0..=90.0).contains(&t.lat));
            assert!((-180.0..=180.0).contains(&t.lon));
            assert!(t.temp_c.is_finite());
        }
    }

    #[test]
    fn same_seed_gives_same_run() {
        let run = |seed| {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut v = VehicleModel::new("v".into(), 7, &mut rng);
            (0..100)
                .map(|i| v.step(&mut rng, 1.0, i))
                .collect::<Vec<_>>()
        };
        assert_eq!(run(42), run(42));
        assert_ne!(run(42), run(43));
    }

    #[test]
    fn overheating_vehicle_crosses_90c() {
        let mut rng = StdRng::seed_from_u64(3);
        let mut v = VehicleModel::new("v".into(), 0, &mut rng);
        v.set_overheating(true);
        let max = (0..120)
            .map(|i| v.step(&mut rng, 1.0, i).temp_c)
            .fold(f64::MIN, f64::max);
        assert!(max > 90.0, "max temp {max}");
    }

    #[test]
    fn msg_ids_do_not_collide_across_reboots_and_fit_bigint() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut boot1 = VehicleModel::new("v".into(), 100, &mut rng);
        let mut boot2 = VehicleModel::new("v".into(), 101, &mut rng);
        let a: Vec<u64> = (0..1000)
            .map(|i| boot1.step(&mut rng, 1.0, i).msg_id)
            .collect();
        let b: Vec<u64> = (0..1000)
            .map(|i| boot2.step(&mut rng, 1.0, i).msg_id)
            .collect();
        assert!(
            a.iter().all(|id| !b.contains(id)),
            "a reboot must not reuse ids"
        );
        assert!(b[0] > a[999], "ids keep increasing across reboots");
        assert_eq!(b[1] - b[0], 1, "sequential within a boot");
        assert!(
            i64::try_from(first_msg_id(u32::MAX)).is_ok(),
            "always fits BIGINT"
        );
    }

    #[test]
    fn replay_buffer_evicts_oldest() {
        let mut buf = ReplayBuffer::new(2);
        buf.push(vec![1]);
        buf.push(vec![2]);
        buf.push(vec![3]);
        let mut rng = StdRng::seed_from_u64(1);
        for _ in 0..50 {
            let picked = buf.pick(&mut rng).unwrap();
            assert_ne!(picked, &vec![1], "oldest entry should have been evicted");
        }
    }

    #[test]
    fn empty_replay_buffer_picks_nothing() {
        let buf = ReplayBuffer::new(4);
        assert!(buf.pick(&mut StdRng::seed_from_u64(1)).is_none());
    }
}

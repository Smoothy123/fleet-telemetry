//! Command-line flags. Each flag can also come from an environment variable,
//! which is how it's configured in Docker Compose.

use std::time::Duration;

use clap::Parser;

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Simulates a fleet of vehicles publishing telemetry over MQTT"
)]
pub struct Args {
    #[arg(long, env = "MQTT_HOST", default_value = "localhost")]
    pub mqtt_host: String,

    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    pub mqtt_port: u16,

    /// Number of virtual vehicles. Each one gets its own MQTT connection, like
    /// a real car would.
    #[arg(long, env = "SIM_VEHICLES", default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..))]
    pub vehicles: u32,

    /// Vehicle ids are `{prefix}-{index:04}`, e.g. `veh-0007`.
    #[arg(long, env = "SIM_ID_PREFIX", default_value = "veh", value_parser = id_prefix)]
    pub id_prefix: String,

    /// Telemetry messages per second, per vehicle.
    #[arg(long, env = "SIM_RATE_HZ", default_value_t = 1.0, value_parser = rate_hz)]
    pub rate_hz: f64,

    #[arg(long, env = "SIM_HEARTBEAT_SECS", default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    pub heartbeat_secs: u64,

    /// Chance (0.0 to 1.0) per tick of also re-publishing an earlier message
    /// with the same msg_id. Used to test deduplication.
    #[arg(long, env = "SIM_DUPLICATE_RATE", default_value_t = 0.0, value_parser = probability)]
    pub duplicate_rate: f64,

    /// Fraction of vehicles (0.0 to 1.0) given a cooling fault, so their
    /// temperature climbs past 90°C (demos the high_temp alert).
    #[arg(long, env = "SIM_OVERHEAT_RATE", default_value_t = 0.0, value_parser = probability)]
    pub overheat_rate: f64,

    /// Fraction of vehicles (0.0 to 1.0) whose OTA install fails: they reject
    /// `ota_update` (demos rollout auto-halt).
    #[arg(long, env = "SIM_OTA_FAILURE_RATE", default_value_t = 0.0, value_parser = probability)]
    pub ota_failure_rate: f64,

    /// Firmware versions that fail to install on every vehicle (a known-bad
    /// build), comma-separated. Demos a rollout halting at its canary.
    #[arg(long, env = "SIM_OTA_BAD_VERSIONS", value_delimiter = ',')]
    pub ota_bad_versions: Vec<String>,

    /// Stop after this many seconds, counted from when the last vehicle has
    /// been started. Runs until Ctrl-C if not set.
    #[arg(long, env = "SIM_DURATION_SECS")]
    pub duration_secs: Option<u64>,

    /// New connections per second during ramp-up. Avoids a thundering herd of
    /// 1,000 simultaneous CONNECTs.
    #[arg(long, env = "SIM_CONNECT_RATE", default_value_t = 200, value_parser = clap::value_parser!(u32).range(1..))]
    pub connect_rate: u32,

    /// Seed for the random generators, so a run can be reproduced. Picked at
    /// random if not set.
    #[arg(long, env = "SIM_SEED")]
    pub seed: Option<u64>,
}

impl Args {
    pub fn telemetry_period(&self) -> Duration {
        Duration::from_secs_f64(1.0 / self.rate_hz)
    }

    pub fn connect_stagger(&self) -> Duration {
        Duration::from_secs_f64(1.0 / f64::from(self.connect_rate))
    }
}

// Custom clap parsers. A bad value is reported as a normal CLI error with the
// flag name, instead of failing (or panicking) later at runtime.

fn probability(s: &str) -> Result<f64, String> {
    let p: f64 = s.parse().map_err(|e| format!("{e}"))?;
    if (0.0..=1.0).contains(&p) {
        Ok(p)
    } else {
        Err(format!("{p} is not between 0.0 and 1.0"))
    }
}

fn rate_hz(s: &str) -> Result<f64, String> {
    let r: f64 = s.parse().map_err(|e| format!("{e}"))?;
    if r.is_finite() && r > 0.0 && r <= 100.0 {
        Ok(r)
    } else {
        Err(format!("{r} must be > 0 and <= 100"))
    }
}

fn id_prefix(s: &str) -> Result<String, String> {
    fleet_core::topics::validate_vehicle_id(s)
        .map(|()| s.to_owned())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probability_bounds() {
        assert_eq!(probability("0").unwrap(), 0.0);
        assert_eq!(probability("1.0").unwrap(), 1.0);
        assert!(probability("-0.1").is_err());
        assert!(probability("1.5").is_err());
        assert!(probability("NaN").is_err());
        assert!(probability("abc").is_err());
    }

    #[test]
    fn rate_bounds() {
        assert!(rate_hz("1").is_ok());
        assert!(rate_hz("0").is_err());
        assert!(rate_hz("inf").is_err());
        assert!(rate_hz("101").is_err());
    }

    #[test]
    fn defaults_parse() {
        let args = Args::try_parse_from(["simulator"]).unwrap();
        assert_eq!(args.vehicles, 10);
        assert_eq!(args.telemetry_period(), Duration::from_secs(1));
    }

    #[test]
    fn zero_vehicles_is_rejected() {
        assert!(Args::try_parse_from(["simulator", "--vehicles", "0"]).is_err());
    }
}

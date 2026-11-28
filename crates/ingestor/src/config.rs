use std::net::SocketAddr;
use std::time::Duration;

use clap::{ArgAction, Parser};

#[derive(Debug, Clone, Parser)]
#[command(version, about = "Ingests vehicle telemetry from MQTT into Postgres")]
pub struct Config {
    #[arg(long, env = "MQTT_HOST", default_value = "localhost")]
    pub mqtt_host: String,

    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    pub mqtt_port: u16,

    /// Must be stable across restarts for a persistent session to resume.
    #[arg(long, env = "INGESTOR_CLIENT_ID", default_value = "fleet-ingestor")]
    pub client_id: String,

    /// Ask the broker to keep our subscriptions and un-acked QoS 1 messages
    /// while we're disconnected (MQTT clean_session = false).
    #[arg(long, env = "INGESTOR_PERSISTENT_SESSION", default_value_t = true, action = ArgAction::Set)]
    pub persistent_session: bool,

    /// Local-dev default; set DATABASE_URL in any real deployment.
    #[arg(
        long,
        env = "DATABASE_URL",
        default_value = "postgres://fleet:fleet@localhost:5432/fleet"
    )]
    pub database_url: String,

    #[arg(long, env = "DB_MAX_CONNECTIONS", default_value_t = 5)]
    pub db_max_connections: u32,

    /// Flush when a batch reaches this many messages...
    #[arg(long, env = "BATCH_MAX", default_value_t = 500, value_parser = clap::value_parser!(u64).range(1..))]
    pub batch_max: u64,

    /// ...or when this long has passed since the batch's first message.
    #[arg(long, env = "BATCH_LINGER_MS", default_value_t = 50)]
    pub batch_linger_ms: u64,

    /// The broker's per-subscriber inflight window for QoS 1 (rumqttd 0.19
    /// hardcodes 100). The writer flushes early once a batch holds this many
    /// un-acked messages, since none will arrive until it acks.
    #[arg(long, env = "BROKER_INFLIGHT_WINDOW", default_value_t = 100, value_parser = clap::value_parser!(u64).range(1..))]
    pub broker_inflight_window: u64,

    /// Bounded queue between the MQTT loop and the DB writer. When it's full,
    /// the MQTT loop stops reading from the broker: that's the backpressure.
    #[arg(long, env = "CHANNEL_CAPACITY", default_value_t = 2000, value_parser = clap::value_parser!(u64).range(1..))]
    pub channel_capacity: u64,

    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9100")]
    pub metrics_addr: SocketAddr,

    /// Raise low_battery when battery < this for LOW_BATTERY_HOLD_SECS.
    /// Clears at this + 5.
    #[arg(long, env = "LOW_BATTERY_PCT", default_value_t = 20.0)]
    pub low_battery_pct: f64,

    #[arg(long, env = "LOW_BATTERY_HOLD_SECS", default_value_t = 30)]
    pub low_battery_hold_secs: u64,

    /// Raise high_temp immediately above this. Clears at this - 5.
    #[arg(long, env = "HIGH_TEMP_C", default_value_t = 90.0)]
    pub high_temp_c: f64,

    /// Raise offline after this long without telemetry or heartbeats.
    #[arg(long, env = "OFFLINE_AFTER_SECS", default_value_t = 30)]
    pub offline_after_secs: u64,
}

fn secs_to_ms(secs: u64) -> i64 {
    i64::try_from(secs.saturating_mul(1000)).unwrap_or(i64::MAX)
}

impl Config {
    pub fn rule_config(&self) -> rules::RuleConfig {
        rules::RuleConfig {
            low_battery_pct: self.low_battery_pct,
            low_battery_hold_ms: secs_to_ms(self.low_battery_hold_secs),
            low_battery_clear_pct: self.low_battery_pct + 5.0,
            high_temp_c: self.high_temp_c,
            high_temp_hold_ms: 0,
            high_temp_clear_c: self.high_temp_c - 5.0,
            offline_after_ms: secs_to_ms(self.offline_after_secs),
        }
    }

    pub fn linger(&self) -> Duration {
        Duration::from_millis(self.batch_linger_ms)
    }

    /// clap's range parsers produce u64; convert once here. Saturating, so a
    /// huge value on a 32-bit target can't panic.
    pub fn batch_max(&self) -> usize {
        usize::try_from(self.batch_max).unwrap_or(usize::MAX)
    }

    pub fn broker_window(&self) -> usize {
        usize::try_from(self.broker_inflight_window).unwrap_or(usize::MAX)
    }

    pub fn channel_capacity(&self) -> usize {
        usize::try_from(self.channel_capacity).unwrap_or(usize::MAX)
    }
}

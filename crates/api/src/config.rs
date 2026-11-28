use std::net::SocketAddr;

use clap::{ArgAction, Parser};

#[derive(Debug, Clone, Parser)]
#[command(version, about = "Fleet HTTP API")]
pub struct Config {
    #[arg(long, env = "API_ADDR", default_value = "0.0.0.0:8080")]
    pub listen_addr: SocketAddr,

    /// Local-dev default; set DATABASE_URL in any real deployment.
    #[arg(
        long,
        env = "DATABASE_URL",
        default_value = "postgres://fleet:fleet@localhost:5432/fleet"
    )]
    pub database_url: String,

    #[arg(long, env = "DB_MAX_CONNECTIONS", default_value_t = 10)]
    pub db_max_connections: u32,

    #[arg(long, env = "MQTT_HOST", default_value = "localhost")]
    pub mqtt_host: String,

    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    pub mqtt_port: u16,

    #[arg(long, env = "API_CLIENT_ID", default_value = "fleet-api")]
    pub client_id: String,

    /// Keep the acks subscription (and un-acked acks) across API restarts.
    #[arg(long, env = "API_PERSISTENT_SESSION", default_value_t = true, action = ArgAction::Set)]
    pub persistent_session: bool,

    /// A vehicle counts as online if seen within this many seconds. Should
    /// match the ingestor's OFFLINE_AFTER_SECS.
    #[arg(long, env = "OFFLINE_AFTER_SECS", default_value_t = 30)]
    pub offline_after_secs: u64,

    /// Commands with no ack after this many seconds become `expired`.
    #[arg(long, env = "COMMAND_TTL_SECS", default_value_t = 60)]
    pub command_ttl_secs: u64,

    /// How often the rollout controller re-evaluates active rollouts.
    #[arg(long, env = "ROLLOUT_TICK_MS", default_value_t = 2000)]
    pub rollout_tick_ms: u64,
}

//! The API as a library, so tests can drive the real router in-process.

pub mod config;
pub mod error;
pub mod mqtt;
pub mod routes;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use rumqttc::{AsyncClient, MqttOptions};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

pub use config::Config;

/// Shared by all handlers. Cloned per request, which is cheap: `PgPool` and
/// `AsyncClient` are handles around an `Arc` internally, and the rest are
/// `Arc`s or `Copy`.
#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub mqtt: AsyncClient,
    pub mqtt_connected: Arc<AtomicBool>,
    pub offline_after: chrono::Duration,
}

/// The running API: shared state plus its background tasks (MQTT event loop
/// and the expired-command sweeper).
pub struct Api {
    pub state: AppState,
    tasks: Vec<JoinHandle<()>>,
}

impl Api {
    pub fn start(cfg: &Config, db: PgPool, shutdown: CancellationToken) -> Self {
        let mut opts = MqttOptions::new(&cfg.client_id, &cfg.mqtt_host, cfg.mqtt_port);
        opts.set_keep_alive(Duration::from_secs(30))
            .set_clean_session(!cfg.persistent_session)
            .set_manual_acks(true);
        let (mqtt, eventloop) = AsyncClient::new(opts, 1000);
        let connected = Arc::new(AtomicBool::new(false));

        let eventloop_task = tokio::spawn(mqtt::run_eventloop(
            eventloop,
            mqtt.clone(),
            db.clone(),
            Arc::clone(&connected),
            shutdown.clone(),
        ));
        let ttl =
            chrono::Duration::seconds(i64::try_from(cfg.command_ttl_secs).unwrap_or(i64::MAX));
        let sweeper = tokio::spawn(expire_commands(db.clone(), ttl, shutdown));

        let offline_after =
            chrono::Duration::seconds(i64::try_from(cfg.offline_after_secs).unwrap_or(i64::MAX));
        Self {
            state: AppState {
                db,
                mqtt,
                mqtt_connected: connected,
                offline_after,
            },
            tasks: vec![eventloop_task, sweeper],
        }
    }

    pub fn router(&self) -> axum::Router {
        routes::router(self.state.clone())
    }

    /// Waits for the background tasks to finish (after shutdown).
    pub async fn wait(self) {
        for task in self.tasks {
            if let Err(e) = task.await {
                warn!(error = %e, "background task panicked");
            }
        }
    }
}

/// Marks commands that never got an ack as `expired`. Runs every few
/// seconds; cheap thanks to the partial index on in-flight commands.
async fn expire_commands(db: PgPool, ttl: chrono::Duration, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = tick.tick() => {}
        }
        let result = async {
            let mut conn = db.acquire().await?;
            fleet_db::commands::expire_older_than(&mut conn, chrono::Utc::now() - ttl).await
        }
        .await;
        match result {
            Ok(0) => {}
            Ok(n) => info!(expired = n, "expired un-acked commands"),
            Err(e) => warn!(error = %e, "command expiry sweep failed"),
        }
    }
}

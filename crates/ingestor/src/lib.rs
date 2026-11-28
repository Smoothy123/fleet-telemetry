//! The ingestor as a library, so integration tests can run the real pipeline
//! in-process against a real broker and a per-test database.

pub mod config;
pub mod http;
pub mod metrics;
pub mod mqtt;
pub mod writer;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use anyhow::Context;
use rumqttc::{AsyncClient, MqttOptions};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub use config::Config;
pub use metrics::Metrics;

/// Capacity of rumqttc's request channel (our acks travel through it). Well
/// above the broker's inflight limit, so `try_ack` doesn't fail in practice.
const MQTT_REQUEST_CAP: usize = 10_000;

/// Runs the pipeline until `shutdown` is cancelled and everything is drained.
pub async fn run(
    cfg: Config,
    pool: PgPool,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    // Before spawning anything, so a failure here leaves no task behind.
    let mut engine = rules::Engine::new(cfg.rule_config());
    let restored = restore_rules(&pool, &mut engine)
        .await
        .context("restoring rules state from the database")?;
    tracing::info!(vehicles = restored, "rules engine state restored");

    let mut opts = MqttOptions::new(&cfg.client_id, &cfg.mqtt_host, cfg.mqtt_port);
    opts.set_keep_alive(Duration::from_secs(30))
        .set_clean_session(!cfg.persistent_session)
        // Ack only after the DB commit. See writer.rs.
        .set_manual_acks(true);
    let (client, eventloop) = AsyncClient::new(opts, MQTT_REQUEST_CAP);

    // Alerts go out on their own connection so a burst of them can never hold
    // back the PUBACKs on the consuming connection. The publisher stops after
    // the writer (its only user) is done.
    let writer_done = CancellationToken::new();
    let mut pub_opts = MqttOptions::new(
        format!("{}-pub", cfg.client_id),
        &cfg.mqtt_host,
        cfg.mqtt_port,
    );
    pub_opts.set_keep_alive(Duration::from_secs(30));
    let (alerts, publisher_task) =
        fleet_runtime::mqtt::spawn_publisher(pub_opts, MQTT_REQUEST_CAP, writer_done.clone());

    let (tx, rx) = mpsc::channel(cfg.channel_capacity());
    let generation = Arc::new(AtomicU64::new(0));

    let mqtt_task = tokio::spawn(mqtt::run(
        eventloop,
        client.clone(),
        tx,
        Arc::clone(&generation),
        Arc::clone(&metrics),
        shutdown.clone(),
        writer_done.clone(),
    ));

    let writer = writer::Writer {
        pool,
        client,
        alerts,
        rx,
        generation,
        metrics,
        batch_max: cfg.batch_max(),
        linger: cfg.linger(),
        broker_window: cfg.broker_window(),
        shutdown,
        engine,
    };
    let writer_task = tokio::spawn(async move {
        // A drop guard cancels the token when it goes out of scope, even if
        // the writer panics. So the MQTT task always learns the writer is gone.
        let _done = writer_done.drop_guard();
        writer.run().await;
    });

    let (mqtt_res, writer_res, publisher_res) =
        tokio::join!(mqtt_task, writer_task, publisher_task);
    mqtt_res.context("mqtt task panicked")?;
    writer_res.context("writer task panicked")?;
    publisher_res.context("alert publisher panicked")?;
    Ok(())
}

/// Seeds the engine with each recently active vehicle's last-seen time and
/// active alerts, so state survives an ingestor restart (see
/// `Engine::restore`).
async fn restore_rules(pool: &PgPool, engine: &mut rules::Engine) -> Result<usize, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    let since = chrono::Utc::now() - chrono::Duration::hours(24);
    let vehicles = fleet_db::vehicles::for_rules_restore(&mut conn, since).await?;
    let mut active: HashMap<String, Vec<fleet_core::AlertKind>> = HashMap::new();
    for (vehicle_id, kind) in fleet_db::alerts::active(&mut conn).await? {
        active.entry(vehicle_id).or_default().push(kind);
    }
    for v in &vehicles {
        let kinds = active.get(&v.vehicle_id).map_or(&[][..], Vec::as_slice);
        engine.restore(&v.vehicle_id, v.last_seen_at.timestamp_millis(), kinds);
    }
    Ok(vehicles.len())
}

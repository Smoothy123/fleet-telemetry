use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use ingestor::{Config, Metrics};
use tracing::{error, info, warn};

/// Once shutdown starts, this is how long draining may take before we give
/// up. Anything still un-acked is redelivered by the broker later.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(15);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    fleet_runtime::init_tracing()?;
    let cfg = Config::parse();
    info!(
        broker = %format!("{}:{}", cfg.mqtt_host, cfg.mqtt_port),
        client_id = %cfg.client_id,
        persistent_session = cfg.persistent_session,
        batch_max = cfg.batch_max,
        linger_ms = cfg.batch_linger_ms,
        "starting ingestor"
    );

    let pool = fleet_db::connect(&cfg.database_url, cfg.db_max_connections)
        .await
        .context("connecting to postgres")?;
    fleet_db::migrate(&pool)
        .await
        .context("running migrations")?;

    let shutdown = fleet_runtime::shutdown_token();
    let metrics = Arc::new(Metrics::default());

    let http = tokio::spawn(ingestor::http::serve(
        cfg.metrics_addr,
        Arc::clone(&metrics),
        shutdown.clone(),
    ));
    let mut pipeline = tokio::spawn(ingestor::run(cfg, pool, metrics, shutdown.clone()));

    let result = tokio::select! {
        res = &mut pipeline => res.context("pipeline task panicked")?,
        () = async { shutdown.cancelled().await; tokio::time::sleep(SHUTDOWN_GRACE).await } => {
            warn!(grace = ?SHUTDOWN_GRACE, "drain took too long; exiting (un-acked messages will be redelivered)");
            pipeline.abort();
            Ok(())
        }
    };
    // If the pipeline stopped on its own, stop the HTTP server too.
    shutdown.cancel();
    match http.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => error!(error = format!("{e:#}"), "metrics server failed"),
        Err(e) => error!(error = %e, "metrics server panicked"),
    }
    info!("ingestor stopped");
    result
}

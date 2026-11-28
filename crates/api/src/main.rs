use std::time::Duration;

use anyhow::Context;
use api::{Api, Config};
use clap::Parser;
use tracing::{info, warn};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    fleet_runtime::init_tracing()?;
    let cfg = Config::parse();

    let pool = fleet_db::connect(&cfg.database_url, cfg.db_max_connections)
        .await
        .context("connecting to postgres")?;
    fleet_db::migrate(&pool)
        .await
        .context("running migrations")?;

    let shutdown = fleet_runtime::shutdown_token();
    let api = Api::start(&cfg, pool, shutdown.clone());

    let listener = tokio::net::TcpListener::bind(cfg.listen_addr)
        .await
        .with_context(|| format!("binding {}", cfg.listen_addr))?;
    info!(addr = %cfg.listen_addr, "api listening");

    // Graceful: on shutdown, stop accepting connections and let in-flight
    // requests finish.
    axum::serve(listener, api.router())
        .with_graceful_shutdown(shutdown.clone().cancelled_owned())
        .await
        .context("http server")?;

    if tokio::time::timeout(Duration::from_secs(10), api.wait())
        .await
        .is_err()
    {
        warn!("background tasks did not stop in time");
    }
    info!("api stopped");
    Ok(())
}

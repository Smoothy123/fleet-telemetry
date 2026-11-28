//! Fleet simulator: N virtual vehicles, each with its own MQTT connection.

mod commands;
mod config;
mod model;
mod stats;
mod vehicle;

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tokio::task::JoinSet;
use tracing::{error, info};

use crate::config::Args;
use crate::stats::Stats;
use crate::vehicle::Settings;

const STATS_INTERVAL: Duration = Duration::from_secs(10);

/// `#[tokio::main]` wraps `main` so it runs inside a multi-threaded tokio
/// runtime. Returning `anyhow::Result` means any `?` error ends the process
/// with a readable message and a non-zero exit code.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    fleet_runtime::init_tracing()?;
    let args = Args::parse();
    // Doesn't need to be cryptographically random, just different per run.
    // It's logged, so any run can be replayed with --seed.
    let seed = args
        .seed
        .unwrap_or_else(|| fleet_core::now_millis().unsigned_abs());
    info!(
        vehicles = args.vehicles,
        rate_hz = args.rate_hz,
        duplicate_rate = args.duplicate_rate,
        seed,
        broker = %format!("{}:{}", args.mqtt_host, args.mqtt_port),
        "starting simulator"
    );

    let shutdown = fleet_runtime::shutdown_token();
    let stats = Arc::new(Stats::default());
    let settings = Arc::new(Settings {
        mqtt_host: args.mqtt_host.clone(),
        mqtt_port: args.mqtt_port,
        telemetry_period: args.telemetry_period(),
        heartbeat_period: Duration::from_secs(args.heartbeat_secs),
        duplicate_rate: args.duplicate_rate,
        overheat_rate: args.overheat_rate,
    });

    let reporter = tokio::spawn(report_stats(Arc::clone(&stats), shutdown.clone()));

    // JoinSet owns a group of spawned tasks and lets us wait for all of them.
    let mut vehicles = JoinSet::new();
    let stagger = args.connect_stagger();
    for i in 0..args.vehicles {
        let id = format!("{}-{:04}", args.id_prefix, i);
        vehicles.spawn(vehicle::run(
            id,
            Arc::clone(&settings),
            Arc::clone(&stats),
            seed.wrapping_add(u64::from(i)),
            shutdown.clone(),
        ));
        tokio::select! {
            () = shutdown.cancelled() => break,
            () = tokio::time::sleep(stagger) => {}
        }
    }
    info!(spawned = vehicles.len(), "ramp-up complete");

    // Start the duration timer only after ramp-up, so a "60 s" run really has
    // all vehicles publishing for 60 s.
    if let Some(secs) = args.duration_secs {
        let token = shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = tokio::time::sleep(Duration::from_secs(secs)) => {
                    info!(secs, "duration elapsed; stopping");
                    token.cancel();
                }
            }
        });
    }

    let mut failed = 0usize;
    while let Some(joined) = vehicles.join_next().await {
        // Two layers: the outer Result says whether the task panicked or was
        // cancelled; the inner one is the vehicle's own error.
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                failed += 1;
                error!(error = format!("{e:#}"), "vehicle stopped with an error");
            }
            Err(e) => {
                failed += 1;
                error!(error = %e, "vehicle task panicked or was cancelled");
            }
        }
    }

    // All vehicles are done, so stop the reporter too, even if we got here
    // without a shutdown signal.
    shutdown.cancel();
    if let Err(e) = reporter.await {
        error!(error = %e, "stats reporter failed");
    }
    stats.snapshot().log("final stats");

    if failed > 0 {
        anyhow::bail!("{failed} vehicle task(s) failed");
    }
    Ok(())
}

async fn report_stats(stats: Arc<Stats>, shutdown: tokio_util::sync::CancellationToken) {
    let mut tick = tokio::time::interval(STATS_INTERVAL);
    tick.tick().await; // the first tick fires immediately; skip it
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = tick.tick() => stats.snapshot().log("stats"),
        }
    }
}

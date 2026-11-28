//! Runtime plumbing shared by every binary. This lives apart from
//! `fleet-core` so the pure crates never pull in tokio.

pub mod mqtt;

use std::io::IsTerminal;

use anyhow::Context;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// Sets up structured logging.
///
/// - `RUST_LOG` picks verbosity per module (default `info`), e.g.
///   `RUST_LOG=simulator=debug,rumqttc=warn`.
/// - `LOG_FORMAT=json` prints one JSON object per line (for containers and log
///   pipelines). Anything else prints human-readable lines.
pub fn init_tracing() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("LOG_FORMAT").is_ok_and(|v| v.eq_ignore_ascii_case("json"));

    // Colour codes only when a human is watching; never in files or pipes.
    let ansi = std::io::stdout().is_terminal();
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(ansi);
    let result = if json {
        builder.json().flatten_event(true).try_init()
    } else {
        builder.try_init()
    };
    // try_init only fails if a logger is already installed. Report it instead
    // of panicking.
    result
        .map_err(|e| anyhow::anyhow!(e))
        .context("installing tracing subscriber")
}

/// Returns a token that is cancelled on Ctrl-C or SIGTERM.
///
/// `CancellationToken` is a cheap-to-clone handle. Every task gets a clone and
/// `select!`s on `token.cancelled()`, so one signal reaches all of them.
/// Docker and Kubernetes stop containers with SIGTERM, which is why we listen
/// for it as well as Ctrl-C.
pub fn shutdown_token() -> CancellationToken {
    let token = CancellationToken::new();
    let trigger = token.clone();
    tokio::spawn(async move {
        wait_for_signal().await;
        tracing::info!("shutdown signal received");
        trigger.cancel();
    });
    token
}

async fn wait_for_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "failed to listen for Ctrl-C");
            // Never resolve, so a broken Ctrl-C handler doesn't shut us down.
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let sigterm = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let sigterm = std::future::pending::<()>();

    // Whichever finishes first wins; the other future is dropped.
    tokio::select! {
        () = ctrl_c => {},
        () = sigterm => {},
    }
}

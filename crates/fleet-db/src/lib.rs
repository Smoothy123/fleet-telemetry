//! All database access goes through this crate, so all the SQL lives in one
//! place and is covered by the integration tests in `tests/`.
//!
//! Functions that are part of a larger transaction take
//! `&mut PgConnection`. A caller holding a `Transaction` passes `&mut *tx`:
//! the transaction dereferences to its underlying connection, so the same
//! function works inside or outside a transaction.

pub mod alerts;
pub mod commands;
pub mod rollouts;
pub mod telemetry;
pub mod vehicles;

use std::time::Duration;

use sqlx::PgPool;
use sqlx::migrate::Migrator;
use sqlx::postgres::PgPoolOptions;

/// Migrations from `/migrations`, embedded into the binary at compile time.
/// The binaries run them at startup; `#[sqlx::test]` runs them for every
/// test database.
pub static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("could not connect to Postgres after {attempts} attempts: {source}")]
    Connect {
        attempts: u32,
        #[source]
        source: sqlx::Error,
    },
    #[error("migration failed: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

/// Connects with retries. In Docker Compose, Postgres may still be starting
/// when our services start, and failing fast there would make the services
/// crash-loop.
pub async fn connect(url: &str, max_connections: u32) -> Result<PgPool, DbError> {
    const ATTEMPTS: u32 = 10;
    let mut delay = Duration::from_millis(500);
    let mut attempt = 1;
    loop {
        let result = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await;
        match result {
            Ok(pool) => return Ok(pool),
            Err(source) if attempt >= ATTEMPTS => {
                return Err(DbError::Connect {
                    attempts: attempt,
                    source,
                });
            }
            Err(e) => {
                tracing::warn!(attempt, error = %e, "postgres not reachable yet; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
                attempt += 1;
            }
        }
    }
}

/// Applies pending migrations. sqlx takes a Postgres advisory lock while
/// migrating, so the ingestor and the API can both call this at startup
/// without racing.
pub async fn migrate(pool: &PgPool) -> Result<(), DbError> {
    MIGRATOR.run(pool).await?;
    Ok(())
}

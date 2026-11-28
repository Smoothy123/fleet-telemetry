//! Alert persistence. Every write is idempotent, so a retry or a duplicate
//! transition is harmless.

use chrono::{DateTime, Utc};
use fleet_core::{Alert, AlertKind, AlertState};
use serde::Serialize;
use sqlx::PgConnection;

/// Applies a transition. Returns the alert row id if it changed something,
/// or `None` if it was a no-op (already raised / nothing to clear). Callers
/// publish to MQTT only on a real change, so subscribers don't see repeats.
pub async fn apply(conn: &mut PgConnection, alert: &Alert) -> Result<Option<i64>, sqlx::Error> {
    let at = DateTime::from_timestamp_millis(alert.at).unwrap_or_else(Utc::now);
    match alert.state {
        AlertState::Raised => {
            // The ON CONFLICT target names the partial unique index's columns
            // and predicate, which is how Postgres picks that index.
            sqlx::query_scalar(
                "INSERT INTO alerts (vehicle_id, kind, message, value, raised_at)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (vehicle_id, kind) WHERE cleared_at IS NULL DO NOTHING
                 RETURNING id",
            )
            .bind(&alert.vehicle_id)
            .bind(alert.kind.as_str())
            .bind(&alert.message)
            .bind(alert.value)
            .bind(at)
            .fetch_optional(conn)
            .await
        }
        AlertState::Cleared => {
            sqlx::query_scalar(
                "UPDATE alerts SET cleared_at = $3
                 WHERE vehicle_id = $1 AND kind = $2 AND cleared_at IS NULL
                 RETURNING id",
            )
            .bind(&alert.vehicle_id)
            .bind(alert.kind.as_str())
            .bind(at)
            .fetch_optional(conn)
            .await
        }
    }
}

/// All currently active alerts, used to rebuild rules state at startup.
pub async fn active(conn: &mut PgConnection) -> Result<Vec<(String, AlertKind)>, sqlx::Error> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT vehicle_id, kind FROM alerts WHERE cleared_at IS NULL")
            .fetch_all(conn)
            .await?;
    // The CHECK constraint means parse can't fail; skip rather than panic if
    // it ever does.
    Ok(rows
        .into_iter()
        .filter_map(|(v, k)| k.parse().ok().map(|k| (v, k)))
        .collect())
}

#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct AlertRow {
    pub id: i64,
    pub vehicle_id: String,
    pub kind: String,
    pub message: String,
    pub value: Option<f64>,
    pub raised_at: DateTime<Utc>,
    pub cleared_at: Option<DateTime<Utc>>,
    pub active: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusFilter {
    Active,
    Cleared,
    All,
}

/// Newest first, optionally for one vehicle. A NULL parameter means "no
/// filter", which keeps it to one static SQL string instead of building SQL
/// dynamically.
pub async fn list(
    conn: &mut PgConnection,
    vehicle_id: Option<&str>,
    status: StatusFilter,
    limit: i64,
) -> Result<Vec<AlertRow>, sqlx::Error> {
    let status = match status {
        StatusFilter::Active => Some(true),
        StatusFilter::Cleared => Some(false),
        StatusFilter::All => None,
    };
    sqlx::query_as::<_, AlertRow>(
        "SELECT id, vehicle_id, kind, message, value, raised_at, cleared_at,
                (cleared_at IS NULL) AS active
         FROM alerts
         WHERE ($1::text IS NULL OR vehicle_id = $1)
           AND ($2::bool IS NULL OR (cleared_at IS NULL) = $2)
         ORDER BY raised_at DESC
         LIMIT $3",
    )
    .bind(vehicle_id)
    .bind(status)
    .bind(limit)
    .fetch_all(conn)
    .await
}

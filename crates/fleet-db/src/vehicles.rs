//! The `vehicles` table: one row per vehicle with liveness timestamps.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::PgConnection;

/// Records "vehicle X was seen at T" for a whole batch in one statement.
///
/// Takes a `BTreeMap`, which iterates in key order, for two reasons:
/// 1. Each vehicle appears once. Postgres rejects an `ON CONFLICT DO UPDATE`
///    that touches the same row twice in one statement.
/// 2. Rows are locked in a consistent (sorted) order. If two transactions lock
///    the same vehicles in different orders they can deadlock; a global lock
///    order makes that impossible. Same rule as with MySQL row locks.
///
/// `GREATEST` keeps a late-arriving older batch from moving `last_seen_at`
/// backwards.
pub async fn upsert_last_seen(
    conn: &mut PgConnection,
    seen: &BTreeMap<String, DateTime<Utc>>,
) -> Result<(), sqlx::Error> {
    if seen.is_empty() {
        return Ok(());
    }
    let ids: Vec<&str> = seen.keys().map(String::as_str).collect();
    let times: Vec<DateTime<Utc>> = seen.values().copied().collect();
    sqlx::query(
        r#"
        INSERT INTO vehicles (vehicle_id, first_seen_at, last_seen_at)
        SELECT id, t, t FROM UNNEST($1::text[], $2::timestamptz[]) AS s(id, t)
        ORDER BY id
        ON CONFLICT (vehicle_id) DO UPDATE
            SET last_seen_at = GREATEST(vehicles.last_seen_at, EXCLUDED.last_seen_at)
        "#,
    )
    .bind(&ids)
    .bind(&times)
    .execute(conn)
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct VehicleRow {
    pub vehicle_id: String,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
}

/// Most recently seen first. Served by `vehicles_last_seen_idx`.
pub async fn list(conn: &mut PgConnection, limit: i64) -> Result<Vec<VehicleRow>, sqlx::Error> {
    sqlx::query_as::<_, VehicleRow>(
        "SELECT vehicle_id, first_seen_at, last_seen_at
         FROM vehicles ORDER BY last_seen_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await
}

pub async fn get(
    conn: &mut PgConnection,
    vehicle_id: &str,
) -> Result<Option<VehicleRow>, sqlx::Error> {
    sqlx::query_as::<_, VehicleRow>(
        "SELECT vehicle_id, first_seen_at, last_seen_at FROM vehicles WHERE vehicle_id = $1",
    )
    .bind(vehicle_id)
    .fetch_optional(conn)
    .await
}

/// Vehicles to load into the rules engine at startup: those seen since
/// `since`, plus any with an active alert (so that alert can still clear).
pub async fn for_rules_restore(
    conn: &mut PgConnection,
    since: DateTime<Utc>,
) -> Result<Vec<VehicleRow>, sqlx::Error> {
    sqlx::query_as::<_, VehicleRow>(
        "SELECT vehicle_id, first_seen_at, last_seen_at
         FROM vehicles
         WHERE last_seen_at >= $1
            OR vehicle_id IN (SELECT vehicle_id FROM alerts WHERE cleared_at IS NULL)",
    )
    .bind(since)
    .fetch_all(conn)
    .await
}

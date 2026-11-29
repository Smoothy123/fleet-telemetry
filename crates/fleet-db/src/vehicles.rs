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

/// One row of the live fleet view: a vehicle plus its latest sample.
#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct FleetRow {
    pub vehicle_id: String,
    pub last_seen_at: DateTime<Utc>,
    pub ts: Option<DateTime<Utc>>,
    pub battery_pct: Option<f64>,
    pub temp_c: Option<f64>,
    pub speed: Option<f64>,
}

/// Vehicles seen since `since`, each with its newest sample. The LATERAL
/// subquery is one index probe per vehicle on `telemetry_vehicle_ts_idx`
/// (`ORDER BY ts DESC LIMIT 1`), so it stays cheap however big telemetry grows.
pub async fn fleet_snapshot(
    conn: &mut PgConnection,
    since: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<FleetRow>, sqlx::Error> {
    sqlx::query_as::<_, FleetRow>(
        "SELECT v.vehicle_id, v.last_seen_at, t.ts, t.battery_pct, t.temp_c, t.speed
         FROM vehicles v
         LEFT JOIN LATERAL (
             SELECT ts, battery_pct, temp_c, speed FROM telemetry
             WHERE vehicle_id = v.vehicle_id ORDER BY ts DESC LIMIT 1
         ) t ON true
         WHERE v.last_seen_at >= $1
         ORDER BY v.vehicle_id
         LIMIT $2",
    )
    .bind(since)
    .bind(limit)
    .fetch_all(conn)
    .await
}

/// Headline counts for the dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, sqlx::FromRow)]
pub struct FleetStats {
    pub telemetry_rows: i64,
    pub vehicles_online: i64,
    pub active_alerts: i64,
    /// p95 of (commit time - device timestamp) over rows ingested in the last
    /// 60 s; `None` when nothing arrived. Unlike the ingestor's since-start
    /// histogram, this recovers after a backlog, so a crash shows as a spike.
    pub latency_p95_ms: Option<f64>,
}

/// `count(*)` on telemetry is a full scan. Fine for a demo-sized table, polled
/// every few seconds. A large deployment would read `pg_class.reltuples`
/// (an estimate) or keep a counter instead.
pub async fn stats(
    conn: &mut PgConnection,
    online_since: DateTime<Utc>,
) -> Result<FleetStats, sqlx::Error> {
    sqlx::query_as::<_, FleetStats>(
        "SELECT (SELECT count(*) FROM telemetry) AS telemetry_rows,
                (SELECT count(*) FROM vehicles WHERE last_seen_at >= $1) AS vehicles_online,
                (SELECT count(*) FROM alerts WHERE cleared_at IS NULL) AS active_alerts,
                (SELECT percentile_cont(0.95) WITHIN GROUP (
                     ORDER BY extract(epoch FROM ingested_at - ts) * 1000)
                 FROM telemetry WHERE ingested_at >= now() - interval '60 seconds')::float8 AS latency_p95_ms",
    )
    .bind(online_since)
    .fetch_one(conn)
    .await
}

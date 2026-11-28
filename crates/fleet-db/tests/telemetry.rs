//! Integration tests against a real Postgres. `#[sqlx::test]` creates a fresh,
//! migrated database for each test and drops it afterwards, so tests are
//! isolated and can run in parallel.
//!
//! Run with: `docker compose up -d --wait` and then
//! `DATABASE_URL=postgres://fleet:fleet@localhost:5432/fleet cargo test -- --include-ignored`

// Test code: a panic *is* the failure report, so unwrap/expect are fine here.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use fleet_db::telemetry::{self, NewTelemetry};
use fleet_db::vehicles;
use sqlx::PgPool;

fn row(vehicle: &str, msg_id: i64, ts: DateTime<Utc>) -> NewTelemetry {
    NewTelemetry {
        vehicle_id: vehicle.into(),
        msg_id,
        ts,
        lat: 1.0,
        lon: 2.0,
        speed: 3.0,
        battery_pct: 50.0,
        temp_c: 30.0,
    }
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs postgres: docker compose up -d --wait"]
async fn insert_batch_deduplicates_within_and_across_batches(pool: PgPool) -> sqlx::Result<()> {
    let now = Utc::now();
    let mut conn = pool.acquire().await?;

    // Batch contains a duplicate of itself (v1/1 twice).
    let first = vec![row("v1", 1, now), row("v1", 1, now), row("v1", 2, now)];
    let inserted = telemetry::insert_batch(&mut conn, &first).await?;
    assert_eq!(inserted.len(), 2, "in-batch duplicate inserted once");

    // Full replay of the same batch plus one new row.
    let mut replay = first.clone();
    replay.push(row("v2", 1, now));
    let inserted = telemetry::insert_batch(&mut conn, &replay).await?;
    assert_eq!(
        inserted,
        vec![("v2".to_string(), 1)],
        "only the new row is returned"
    );

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telemetry")
        .fetch_one(&mut *conn)
        .await?;
    assert_eq!(count, 3);
    Ok(())
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs postgres: docker compose up -d --wait"]
async fn last_seen_never_moves_backwards(pool: PgPool) -> sqlx::Result<()> {
    let mut conn = pool.acquire().await?;
    let t1 = Utc::now();
    let t0 = t1 - Duration::seconds(60);

    vehicles::upsert_last_seen(&mut conn, &BTreeMap::from([("v1".to_string(), t1)])).await?;
    // A late, older batch must not rewind last_seen_at.
    vehicles::upsert_last_seen(&mut conn, &BTreeMap::from([("v1".to_string(), t0)])).await?;

    let v = vehicles::get(&mut conn, "v1")
        .await?
        .expect("vehicle exists");
    assert_eq!(v.last_seen_at.timestamp_micros(), t1.timestamp_micros());
    assert_eq!(v.first_seen_at.timestamp_micros(), t1.timestamp_micros());
    Ok(())
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs postgres: docker compose up -d --wait"]
async fn latest_and_history_use_device_time(pool: PgPool) -> sqlx::Result<()> {
    let mut conn = pool.acquire().await?;
    let base = DateTime::from_timestamp(1_800_000_000, 0).expect("valid ts");
    // msg_id order differs from ts order, so latest/history must sort by ts.
    let rows: Vec<_> = (0..10)
        .map(|i| row("v1", 10 - i, base + Duration::seconds(i)))
        .collect();
    telemetry::insert_batch(&mut conn, &rows).await?;

    let latest = telemetry::latest(&mut conn, "v1").await?.expect("has rows");
    assert_eq!(latest.ts, base + Duration::seconds(9));
    assert_eq!(latest.msg_id, 1);

    // [base+2, base+5): 3 rows, newest first.
    let hist = telemetry::history(
        &mut conn,
        "v1",
        base + Duration::seconds(2),
        base + Duration::seconds(5),
        100,
    )
    .await?;
    let secs: Vec<i64> = hist.iter().map(|r| (r.ts - base).num_seconds()).collect();
    assert_eq!(secs, vec![4, 3, 2]);

    assert!(telemetry::latest(&mut conn, "nope").await?.is_none());
    Ok(())
}

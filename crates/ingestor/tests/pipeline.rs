//! End-to-end tests: real rumqttd broker, real Postgres, the real ingestor
//! pipeline running in-process.
//!
//! Every test uses unique vehicle ids and its own database, so tests can share
//! one broker and run in parallel.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::*;
use sqlx::PgPool;

/// The core guarantee: at-least-once delivery + a unique constraint gives
/// exactly one row per (vehicle_id, msg_id), however many times a message is
/// delivered.
#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn replayed_messages_create_zero_duplicate_rows(pool: PgPool) {
    let run = unique("dup");
    let ingestor = Running::start(&pool, &format!("ing-{run}"), false).await;
    let mut publisher = Publisher::connect(&format!("pub-{run}")).await;

    const VEHICLES: u64 = 4;
    const PER_VEHICLE: u64 = 50;
    let mut messages = Vec::new();
    for v in 0..VEHICLES {
        let id = format!("{run}-{v}");
        for msg_id in 1..=PER_VEHICLE {
            messages.push((fleet_core::topics::telemetry(&id), telemetry(&id, msg_id)));
        }
    }
    // Original pass, a full replay, then a third copy of the first 20.
    for (topic, payload) in messages.iter().chain(&messages).chain(&messages[..20]) {
        publisher.publish(topic, payload.clone()).await;
    }
    publisher.wait_acked().await;

    let unique_expected = i64::try_from(VEHICLES * PER_VEHICLE).unwrap();
    let dupes_expected = u64::try_from(messages.len() + 20).unwrap() - VEHICLES * PER_VEHICLE;
    wait_until("all messages processed", || {
        let (pool, run, m) = (pool.clone(), run.clone(), Arc::clone(&ingestor.metrics));
        async move {
            count_rows(&pool, &run).await.0 >= unique_expected
                && m.telemetry_duplicates.load(Ordering::Relaxed) >= dupes_expected
        }
    })
    .await;

    let (rows, distinct) = count_rows(&pool, &run).await;
    assert_eq!(
        rows, unique_expected,
        "exactly one row per (vehicle_id, msg_id)"
    );
    assert_eq!(distinct, rows);
    let vehicles: i64 =
        sqlx::query_scalar("SELECT count(*) FROM vehicles WHERE vehicle_id LIKE $1 || '%'")
            .bind(&run)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        vehicles,
        i64::try_from(VEHICLES).unwrap(),
        "last_seen tracked per vehicle"
    );
    ingestor.stop().await;
}

/// Poison messages are counted and acked, never written, and never block the
/// pipeline.
#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn invalid_messages_are_dropped_and_do_not_block(pool: PgPool) {
    let run = unique("bad");
    let ingestor = Running::start(&pool, &format!("ing-{run}"), false).await;
    let mut publisher = Publisher::connect(&format!("pub-{run}")).await;

    let id = format!("{run}-0");
    let topic = fleet_core::topics::telemetry(&id);
    publisher.publish(&topic, b"not json".to_vec()).await;
    publisher
        .publish(&topic, telemetry("someone-else", 1))
        .await; // spoofed id
    let mut out_of_range: serde_json::Value = serde_json::from_slice(&telemetry(&id, 2)).unwrap();
    out_of_range["battery_pct"] = 250.0.into();
    publisher
        .publish(&topic, serde_json::to_vec(&out_of_range).unwrap())
        .await;
    // A valid message after the bad ones must still get through.
    publisher.publish(&topic, telemetry(&id, 3)).await;
    publisher.wait_acked().await;

    wait_until("valid message stored", || {
        let (pool, run) = (pool.clone(), run.clone());
        async move { count_rows(&pool, &run).await.0 == 1 }
    })
    .await;
    assert!(ingestor.metrics.invalid.load(Ordering::Relaxed) >= 3);
    ingestor.stop().await;
}

/// At-least-once across an ingestor restart: with a persistent session, the
/// broker queues QoS 1 messages published while the ingestor is down and
/// delivers them when it comes back.
#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn messages_published_while_ingestor_is_down_are_not_lost(pool: PgPool) {
    let run = unique("down");
    let client_id = format!("ing-{run}");

    // First run registers the persistent session and subscriptions.
    Running::start(&pool, &client_id, true).await.stop().await;

    let mut publisher = Publisher::connect(&format!("pub-{run}")).await;
    let id = format!("{run}-0");
    for msg_id in 1..=30 {
        publisher
            .publish(&fleet_core::topics::telemetry(&id), telemetry(&id, msg_id))
            .await;
    }
    publisher.wait_acked().await;
    assert_eq!(
        count_rows(&pool, &run).await.0,
        0,
        "nothing stored while down"
    );

    let ingestor = Running::start(&pool, &client_id, true).await;
    wait_until("queued messages delivered after restart", || {
        let (pool, run) = (pool.clone(), run.clone());
        async move { count_rows(&pool, &run).await.0 == 30 }
    })
    .await;
    ingestor.stop().await;

    // Clean up: connecting once with clean_session=true makes the broker
    // discard the stored session. Otherwise it would keep queueing every
    // future message for a client that never comes back.
    Running::start(&pool, &client_id, false).await.stop().await;
}

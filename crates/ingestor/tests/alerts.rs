//! Alert rules end to end, in a separate test binary on purpose.
//!
//! Every test ingestor subscribes to `vehicles/+/telemetry`. If this test ran
//! in parallel with the pipeline tests, their ingestors would also run rules
//! for this test's vehicle and publish *their own* alerts to the same topic.
//! (Production has the same issue: N ingestors with a plain subscription
//! produce N copies of each alert. See the README's scaling notes.) Cargo runs
//! test binaries one after another, so a separate file isolates this test.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;

use common::*;
use fleet_core::{AlertKind, AlertState};
use sqlx::PgPool;

/// Rules end to end: debounced low battery, offline after silence, both
/// cleared on recovery. Each transition is stored once and published once,
/// in order.
#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn alerts_are_debounced_stored_published_and_cleared(pool: PgPool) {
    let run = unique("alr");
    let id = format!("{run}-0");
    let ingestor = Running::start(&pool, &format!("ing-{run}"), false).await;
    let received = collect_alerts(&format!("sub-{run}"), &fleet_core::topics::alerts(&id)).await;
    let mut publisher = Publisher::connect(&format!("pub-{run}")).await;
    let topic = fleet_core::topics::telemetry(&id);

    // Low battery spanning 1.5 s of *device* time (the hold is 1 s), sent
    // back to back.
    let now = fleet_core::now_millis();
    publisher
        .publish(&topic, telemetry_at(&id, 1, now - 1_500, 10.0))
        .await;
    publisher
        .publish(&topic, telemetry_at(&id, 2, now, 10.0))
        .await;
    publisher.wait_acked().await;
    wait_until("low_battery raised", || {
        let (pool, id) = (pool.clone(), id.clone());
        async move { active_alerts(&pool, &id).await == ["low_battery"] }
    })
    .await;

    // Silence for more than offline_after (2 s).
    wait_until("offline raised", || {
        let (pool, id) = (pool.clone(), id.clone());
        async move { active_alerts(&pool, &id).await == ["low_battery", "offline"] }
    })
    .await;

    // Recovery: a heartbeat clears offline, a healthy sample clears battery.
    let heartbeat = serde_json::to_vec(&fleet_core::Heartbeat {
        vehicle_id: id.clone(),
        ts: fleet_core::now_millis(),
    })
    .unwrap();
    publisher
        .publish(&fleet_core::topics::heartbeat(&id), heartbeat)
        .await;
    publisher
        .publish(&topic, telemetry_at(&id, 3, fleet_core::now_millis(), 90.0))
        .await;
    publisher.wait_acked().await;
    wait_until("all alerts cleared", || {
        let (pool, id) = (pool.clone(), id.clone());
        async move { active_alerts(&pool, &id).await.is_empty() }
    })
    .await;

    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM alerts WHERE vehicle_id = $1")
        .bind(&id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(total, 2, "one row per episode: low_battery and offline");

    wait_until("subscriber saw all four transitions", || {
        let received = Arc::clone(&received);
        async move { received.lock().unwrap().len() >= 4 }
    })
    .await;
    let got: Vec<_> = received
        .lock()
        .unwrap()
        .iter()
        .map(|a| (a.kind, a.state))
        .collect();
    assert_eq!(
        got,
        vec![
            (AlertKind::LowBattery, AlertState::Raised),
            (AlertKind::Offline, AlertState::Raised),
            (AlertKind::Offline, AlertState::Cleared),
            (AlertKind::LowBattery, AlertState::Cleared),
        ]
    );
    ingestor.stop().await;
}

//! Regression test for a deadlock found by the 4x load test.
//!
//! A burst of alerts (1,000+ vehicles going offline at once, e.g. a cell
//! tower outage) must not stall telemetry ingestion. Originally the alert
//! publishes and the telemetry PUBACKs shared one MQTT connection. The burst
//! filled the client's outgoing inflight window, which stopped it from
//! sending PUBACKs. The broker, waiting on those acks, stopped delivering to
//! us. Neither side could make progress.
//!
//! Own test binary: it raises many alerts that other tests shouldn't see.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use sqlx::PgPool;

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn alert_storm_does_not_stall_ingestion(pool: PgPool) {
    let run = unique("storm");
    let ingestor = Running::start(&pool, &format!("ing-{run}"), false).await;
    let mut publisher = Publisher::connect(&format!("pub-{run}")).await;

    // Wave 1: one message each from 1,500 vehicles, which then go silent.
    // offline_after is 2 s in the test config, so ~2 s later the ingestor
    // raises 1,500 offline alerts at once.
    const STORM: u64 = 1_500;
    for i in 0..STORM {
        let id = format!("{run}-a{i}");
        publisher
            .publish(&fleet_core::topics::telemetry(&id), telemetry(&id, 1))
            .await;
    }
    publisher.wait_acked().await;
    let wave1 = i64::try_from(STORM).unwrap();
    wait_until("wave 1 stored", || {
        let (pool, run) = (pool.clone(), run.clone());
        async move { count_rows(&pool, &format!("{run}-a")).await.0 == wave1 }
    })
    .await;

    // Wave 2: different vehicles publish steadily for ~5 s, straddling the
    // moment the alert storm fires.
    const WAVE2_VEHICLES: u64 = 200;
    const WAVE2_ROUNDS: u64 = 25;
    for round in 1..=WAVE2_ROUNDS {
        for i in 0..WAVE2_VEHICLES {
            let id = format!("{run}-b{i}");
            publisher
                .publish(&fleet_core::topics::telemetry(&id), telemetry(&id, round))
                .await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    publisher.wait_acked().await;

    let wave2 = i64::try_from(WAVE2_VEHICLES * WAVE2_ROUNDS).unwrap();
    wait_until("wave 2 fully stored despite the alert storm", || {
        let (pool, run) = (pool.clone(), run.clone());
        async move { count_rows(&pool, &format!("{run}-b")).await.0 == wave2 }
    })
    .await;

    let offline: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM alerts WHERE kind = 'offline' AND vehicle_id LIKE $1 || '-a%'",
    )
    .bind(&run)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        offline, wave1,
        "every silent vehicle got exactly one offline alert"
    );
    ingestor.stop().await;
}

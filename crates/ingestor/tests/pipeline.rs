//! End-to-end tests: real rumqttd broker, real Postgres, the real ingestor
//! pipeline running in-process.
//!
//! Every test uses unique vehicle ids and its own database, so tests can share
//! one broker and run in parallel.

// Test code: a panic *is* the failure report, so unwrap/expect are fine here.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ingestor::{Config, Metrics};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

fn mqtt_host() -> String {
    std::env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".into())
}

/// Short unique tag for this test run. Vehicle ids are limited to
/// [A-Za-z0-9_-].
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}{}x{}", nanos % 1_000_000_000, std::process::id())
}

fn test_config(client_id: &str, persistent: bool) -> Config {
    Config {
        mqtt_host: mqtt_host(),
        mqtt_port: 1883,
        client_id: client_id.into(),
        persistent_session: persistent,
        database_url: String::new(), // unused: the pool is passed in
        db_max_connections: 5,
        batch_max: 100,
        batch_linger_ms: 20,
        channel_capacity: 1000,
        metrics_addr: "127.0.0.1:0".parse().unwrap(),
    }
}

struct Running {
    shutdown: CancellationToken,
    metrics: Arc<Metrics>,
    handle: JoinHandle<anyhow::Result<()>>,
}

impl Running {
    async fn start(pool: &PgPool, client_id: &str, persistent: bool) -> Self {
        let shutdown = CancellationToken::new();
        let metrics = Arc::new(Metrics::default());
        let handle = tokio::spawn(ingestor::run(
            test_config(client_id, persistent),
            pool.clone(),
            Arc::clone(&metrics),
            shutdown.clone(),
        ));
        let m = Arc::clone(&metrics);
        wait_until("ingestor subscribed", || {
            let m = Arc::clone(&m);
            async move { m.subscribed.load(Ordering::Relaxed) > 0 }
        })
        .await;
        Self {
            shutdown,
            metrics,
            handle,
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.handle.await.unwrap().unwrap();
    }
}

/// A plain MQTT publisher that counts PUBACKs, so the test knows when the
/// broker has accepted everything.
struct Publisher {
    client: AsyncClient,
    pubacks: Arc<AtomicU64>,
    sent: u64,
}

impl Publisher {
    async fn connect(client_id: &str) -> Self {
        let mut opts = MqttOptions::new(client_id, mqtt_host(), 1883);
        opts.set_keep_alive(Duration::from_secs(10));
        let (client, mut eventloop) = AsyncClient::new(opts, 1000);
        let pubacks = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&pubacks);
        tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::PubAck(_))) => {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        });
        Self {
            client,
            pubacks,
            sent: 0,
        }
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>) {
        self.client
            .publish(topic, QoS::AtLeastOnce, false, payload)
            .await
            .unwrap();
        self.sent += 1;
    }

    async fn wait_acked(&self) {
        let (sent, acks) = (self.sent, Arc::clone(&self.pubacks));
        wait_until("broker acked all publishes", || {
            let acks = Arc::clone(&acks);
            async move { acks.load(Ordering::Relaxed) >= sent }
        })
        .await;
    }
}

fn telemetry(vehicle: &str, msg_id: u64) -> Vec<u8> {
    serde_json::to_vec(&fleet_core::Telemetry {
        vehicle_id: vehicle.into(),
        msg_id,
        ts: fleet_core::now_millis(),
        lat: 12.9,
        lon: 77.6,
        speed: 40.0,
        battery_pct: 70.0,
        temp_c: 35.0,
    })
    .unwrap()
}

async fn wait_until<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for: {what}");
}

async fn count_rows(pool: &PgPool, prefix: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT count(*), count(DISTINCT (vehicle_id, msg_id))
         FROM telemetry WHERE vehicle_id LIKE $1 || '%'",
    )
    .bind(prefix)
    .fetch_one(pool)
    .await
    .unwrap()
}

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
}

//! Staged OTA rollouts end to end: real API (router + controller), real
//! broker, per-test DB, and a fake fleet that acks `ota_update`. Chosen
//! vehicles reject it ("install failed").

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use api::{Api, Config};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use fleet_core::{AckStatus, Command, CommandAck, MessageKind, VehicleTopic, topics};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS, SubscribeFilter};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn mqtt_host() -> String {
    std::env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".into())
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}{}x{}", nanos % 1_000_000_000, std::process::id())
}

fn config(client_id: &str) -> Config {
    Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        database_url: String::new(),
        db_max_connections: 5,
        mqtt_host: mqtt_host(),
        mqtt_port: 1883,
        client_id: client_id.into(),
        persistent_session: false,
        offline_after_secs: 30,
        command_ttl_secs: 60,
        rollout_tick_ms: 200,
    }
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if body.is_some() {
        req = req.header("content-type", "application/json");
    }
    let req = req
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn seed_fleet(pool: &PgPool, ids: &[String]) {
    let mut conn = pool.acquire().await.unwrap();
    let now = chrono::Utc::now();
    let seen: BTreeMap<String, _> = ids.iter().map(|id| (id.clone(), now)).collect();
    fleet_db::vehicles::upsert_last_seen(&mut conn, &seen)
        .await
        .unwrap();
}

/// One MQTT client acting for a whole fleet: it subscribes to each vehicle's
/// command topic (not a wildcard, so parallel tests don't answer each other's
/// commands) and acks every `ota_update`. Vehicles in `failing` reject it.
async fn fake_fleet(name: &str, ids: &[String], failing: HashSet<String>) {
    let mut opts = MqttOptions::new(format!("fleet-{name}"), mqtt_host(), 1883);
    opts.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(opts, 1000);
    let filters = ids
        .iter()
        .map(|id| SubscribeFilter::new(topics::commands(id), QoS::AtLeastOnce));
    client.subscribe_many(filters).await.unwrap();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut ready = Some(ready_tx);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => {
                    if let Some(tx) = ready.take() {
                        let _ = tx.send(());
                    }
                }
                Ok(Event::Incoming(Packet::Publish(p))) => {
                    let Ok(VehicleTopic {
                        vehicle_id,
                        kind: MessageKind::Commands,
                    }) = VehicleTopic::parse(&p.topic)
                    else {
                        continue;
                    };
                    let cmd: Command = serde_json::from_slice(&p.payload).unwrap();
                    let fails = failing.contains(vehicle_id);
                    let ack = CommandAck {
                        command_id: cmd.command_id,
                        vehicle_id: vehicle_id.to_owned(),
                        status: if fails {
                            AckStatus::Rejected
                        } else {
                            AckStatus::Accepted
                        },
                        reason: fails.then(|| "install failed".to_owned()),
                        ts: fleet_core::now_millis(),
                    };
                    client
                        .try_publish(
                            topics::acks(vehicle_id),
                            QoS::AtLeastOnce,
                            false,
                            serde_json::to_vec(&ack).unwrap(),
                        )
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(10), ready_rx)
        .await
        .unwrap()
        .unwrap();
}

async fn wait_for(app: &axum::Router, uri: &str, status: &str) -> Value {
    for _ in 0..150 {
        let (code, body) = call(app, "GET", uri, None).await;
        assert_eq!(code, StatusCode::OK);
        if body["status"] == status {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (_, body) = call(app, "GET", uri, None).await;
    panic!("{uri} never reached {status}; last: {body}");
}

async fn ready(app: &axum::Router) {
    for _ in 0..100 {
        if call(app, "GET", "/readyz", None).await.0 == StatusCode::OK {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("api never ready");
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn healthy_rollout_goes_canary_then_full_then_completes(pool: PgPool) {
    let run = unique("ota");
    let ids: Vec<String> = (0..20).map(|i| format!("{run}-{i}")).collect();
    seed_fleet(&pool, &ids).await;
    fake_fleet(&run, &ids, HashSet::new()).await;
    let shutdown = CancellationToken::new();
    let api = Api::start(
        &config(&format!("api-{run}")),
        pool.clone(),
        shutdown.clone(),
    );
    let app = api.router();
    ready(&app).await;

    let (status, body) = call(
        &app,
        "POST",
        "/rollouts",
        Some(json!({"version": "2.0.0", "canary_pct": 20, "failure_threshold_pct": 10, "vehicle_ids": ids})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["canary"]["targeted"], 4, "20% of 20");
    assert_eq!(body["full"]["targeted"], 16);
    let uri = format!("/rollouts/{}", body["id"].as_str().unwrap());

    let done = wait_for(&app, &uri, "completed").await;
    assert_eq!(done["canary"]["succeeded"], 4);
    assert_eq!(done["full"]["succeeded"], 16);
    assert!(done["halt_reason"].is_null());

    // Exactly one ota_update per vehicle, with the version in params.
    let per_vehicle: Vec<(String, i64)> = sqlx::query_as(
        "SELECT vehicle_id, count(*) FROM commands WHERE name = 'ota_update' GROUP BY vehicle_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(per_vehicle.len(), 20);
    assert!(per_vehicle.iter().all(|(_, n)| *n == 1), "{per_vehicle:?}");
    let version: String = sqlx::query_scalar("SELECT params->>'version' FROM commands LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, "2.0.0");

    shutdown.cancel();
    api.wait().await;
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn failing_canary_halts_and_spares_the_fleet(pool: PgPool) {
    let run = unique("otabad");
    let ids: Vec<String> = (0..20).map(|i| format!("{run}-{i}")).collect();
    seed_fleet(&pool, &ids).await;
    // Every install fails, so the canary must catch it.
    fake_fleet(&run, &ids, ids.iter().cloned().collect()).await;
    let shutdown = CancellationToken::new();
    let api = Api::start(
        &config(&format!("api-{run}")),
        pool.clone(),
        shutdown.clone(),
    );
    let app = api.router();
    ready(&app).await;

    let (status, body) = call(
        &app,
        "POST",
        "/rollouts",
        Some(json!({"version": "2.0.1-bad", "canary_pct": 20, "failure_threshold_pct": 10, "vehicle_ids": ids})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();

    let halted = wait_for(&app, &format!("/rollouts/{id}"), "halted").await;
    assert!(
        halted["halt_reason"]
            .as_str()
            .unwrap()
            .contains("canary failure rate"),
        "{halted}"
    );

    // The point of a canary: the other 16 vehicles never got the update.
    let dispatched_full: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM rollout_targets
         WHERE rollout_id = $1::uuid AND stage = 'full' AND command_id IS NOT NULL",
    )
    .bind(&id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(dispatched_full, 0);
    // Stays halted: later ticks don't resume it.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let (_, again) = call(&app, "GET", &format!("/rollouts/{id}"), None).await;
    assert_eq!(again["status"], "halted");

    shutdown.cancel();
    api.wait().await;
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn rollout_validation(pool: PgPool) {
    let run = unique("otaval");
    seed_fleet(&pool, &[format!("{run}-0")]).await;
    let shutdown = CancellationToken::new();
    let api = Api::start(
        &config(&format!("api-{run}")),
        pool.clone(),
        shutdown.clone(),
    );
    let app = api.router();

    let bad = [
        json!({"version": "1", "canary_pct": 0, "failure_threshold_pct": 5}),
        json!({"version": "1", "canary_pct": 10, "failure_threshold_pct": 101}),
        json!({"version": "", "canary_pct": 10, "failure_threshold_pct": 5}),
    ];
    for body in bad {
        assert_eq!(
            call(&app, "POST", "/rollouts", Some(body.clone())).await.0,
            StatusCode::BAD_REQUEST,
            "{body}"
        );
    }
    let unknown = json!({"version": "1", "canary_pct": 10, "failure_threshold_pct": 5, "vehicle_ids": ["ghost"]});
    assert_eq!(
        call(&app, "POST", "/rollouts", Some(unknown)).await.0,
        StatusCode::NOT_FOUND
    );
    let missing = format!("/rollouts/{}", uuid::Uuid::new_v4());
    assert_eq!(
        call(&app, "GET", &missing, None).await.0,
        StatusCode::NOT_FOUND
    );

    shutdown.cancel();
    api.wait().await;
}

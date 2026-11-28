//! Staged OTA rollouts: HTTP handlers plus the controller loop.
//!
//! ```text
//! POST /rollouts ─▶ plan stored (canary / full targets) ─▶ canary dispatched
//!
//! controller, every tick, for each active rollout:
//!   1. dispatch any target in an active stage that has no command yet
//!   2. tally outcomes from the commands table
//!   3. rules::rollout::decide()  (pure)  ─▶  wait | expand | complete | halt
//!   4. apply with a conditional UPDATE   ─▶  only one controller wins
//! ```
//!
//! Step 1 makes the controller crash-safe: if the process dies between
//! "status = full" and dispatching, the next tick finds the undispatched
//! targets and sends them. Every rollout command carries the idempotency key
//! `rollout:{id}`, so a vehicle can never be sent the same update twice.

use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use fleet_db::rollouts::{NewRollout, RolloutRow, StageCounts};
use rules::rollout::{Decision, Stage, Tally, decide, split_canary};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use crate::AppState;
use crate::commands::dispatch;
use crate::error::ApiError;
use crate::routes::{limit, vehicle_id};

/// The command sent to vehicles. `params`: `{"version": "...", "rollout_id": "..."}`.
pub const OTA_COMMAND: &str = "ota_update";
const MAX_TARGETS: usize = 10_000;

#[derive(Debug, Deserialize)]
pub struct CreateRollout {
    pub version: String,
    /// Percentage of targets in the canary stage (1-100).
    pub canary_pct: u8,
    /// Halt once failures exceed this percentage of targets so far (0-100).
    pub failure_threshold_pct: f64,
    /// Explicit targets. Default: every known vehicle.
    #[serde(default)]
    pub vehicle_ids: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct RolloutView {
    #[serde(flatten)]
    pub rollout: RolloutRow,
    pub canary: StageCounts,
    pub full: StageCounts,
}

pub async fn create(
    State(s): State<AppState>,
    Json(body): Json<CreateRollout>,
) -> Result<(StatusCode, Json<RolloutView>), ApiError> {
    let version = body.version.trim();
    if version.is_empty() || version.len() > 64 {
        return Err(ApiError::BadRequest(
            "`version` must be 1-64 characters".into(),
        ));
    }
    if !(1..=100).contains(&body.canary_pct) {
        return Err(ApiError::BadRequest("`canary_pct` must be 1-100".into()));
    }
    if !(0.0..=100.0).contains(&body.failure_threshold_pct) {
        return Err(ApiError::BadRequest(
            "`failure_threshold_pct` must be 0-100".into(),
        ));
    }

    let mut conn = s.db.acquire().await?;
    let targets: Vec<String> = match body.vehicle_ids {
        Some(ids) => {
            for id in &ids {
                vehicle_id(id)?;
                if fleet_db::vehicles::get(&mut conn, id).await?.is_none() {
                    return Err(ApiError::NotFound(format!("unknown vehicle `{id}`")));
                }
            }
            ids
        }
        None => fleet_db::vehicles::list(&mut conn, i64::try_from(MAX_TARGETS).unwrap_or(i64::MAX))
            .await?
            .into_iter()
            .map(|v| v.vehicle_id)
            .collect(),
    };
    drop(conn);
    if targets.is_empty() {
        return Err(ApiError::BadRequest("no target vehicles".into()));
    }
    if targets.len() > MAX_TARGETS {
        return Err(ApiError::BadRequest(format!(
            "at most {MAX_TARGETS} targets"
        )));
    }

    let id = Uuid::new_v4();
    let (canary, full) = split_canary(&id.to_string(), &targets, body.canary_pct);
    fleet_db::rollouts::create(
        &s.db,
        NewRollout {
            id,
            version,
            canary_pct: i16::from(body.canary_pct),
            failure_threshold_pct: body.failure_threshold_pct,
            canary: &canary,
            full: &full,
        },
    )
    .await?;
    info!(rollout_id = %id, version, canary = canary.len(), full = full.len(), "rollout created");

    // Start the canary now rather than waiting for the next tick.
    reconcile(&s, id).await?;
    Ok((StatusCode::CREATED, Json(view(&s, id).await?)))
}

pub async fn get(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<RolloutView>, ApiError> {
    let id = Uuid::parse_str(&id)
        .map_err(|_| ApiError::BadRequest("rollout id must be a UUID".into()))?;
    Ok(Json(view(&s, id).await?))
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    limit: Option<i64>,
}

pub async fn list(
    State(s): State<AppState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<Vec<RolloutRow>>, ApiError> {
    let mut conn = s.db.acquire().await?;
    Ok(Json(
        fleet_db::rollouts::list(&mut conn, limit(q.limit, 50)?).await?,
    ))
}

async fn view(s: &AppState, id: Uuid) -> Result<RolloutView, ApiError> {
    let mut conn = s.db.acquire().await?;
    let rollout = fleet_db::rollouts::get(&mut conn, id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("unknown rollout `{id}`")))?;
    let (canary, full) = fleet_db::rollouts::counts(&mut conn, id).await?;
    Ok(RolloutView {
        rollout,
        canary,
        full,
    })
}

fn tally(c: StageCounts) -> Tally {
    let n = |v: i64| u32::try_from(v.max(0)).unwrap_or(u32::MAX);
    Tally {
        targeted: n(c.targeted),
        succeeded: n(c.succeeded),
        failed: n(c.failed),
    }
}

/// One controller step for one rollout (see module docs).
pub async fn reconcile(s: &AppState, id: Uuid) -> Result<(), ApiError> {
    let mut conn = s.db.acquire().await?;
    let Some(rollout) = fleet_db::rollouts::get(&mut conn, id).await? else {
        return Ok(());
    };
    let stage = match rollout.status.as_str() {
        "canary" => Stage::Canary,
        "full" => Stage::Full,
        _ => return Ok(()), // completed or halted: nothing to do
    };

    // 1. Dispatch anything in an active stage that hasn't been sent yet.
    let stages: &[&str] = match stage {
        Stage::Canary => &["canary"],
        Stage::Full => &["canary", "full"],
    };
    let pending = fleet_db::rollouts::undispatched(&mut conn, id, stages).await?;
    drop(conn);
    let params = json!({ "version": rollout.version, "rollout_id": id });
    let key = format!("rollout:{id}");
    for vehicle in &pending {
        // A publish failure marks that command `failed`, which counts toward
        // the halt threshold. If the broker is down, halting is the right
        // outcome.
        let row = match dispatch(s, vehicle, OTA_COMMAND, &params, Some(&key)).await {
            Ok(
                crate::commands::Dispatched::New(row) | crate::commands::Dispatched::Existing(row),
            ) => row,
            Err(ApiError::Unavailable(reason)) => {
                warn!(rollout_id = %id, vehicle, %reason, "could not dispatch OTA command");
                continue;
            }
            Err(e) => return Err(e),
        };
        let mut conn = s.db.acquire().await?;
        fleet_db::rollouts::set_command(&mut conn, id, vehicle, row.id).await?;
    }

    // 2-4. Tally, decide, apply.
    let mut conn = s.db.acquire().await?;
    let (canary, full) = fleet_db::rollouts::counts(&mut conn, id).await?;
    let decision = decide(
        stage,
        tally(canary),
        tally(full),
        rollout.failure_threshold_pct,
    );
    let from = rollout.status.as_str();
    let applied = match &decision {
        Decision::Wait => false,
        Decision::Expand => {
            fleet_db::rollouts::transition(&mut conn, id, from, "full", None).await?
        }
        Decision::Complete => {
            fleet_db::rollouts::transition(&mut conn, id, from, "completed", None).await?
        }
        Decision::Halt(reason) => {
            fleet_db::rollouts::transition(&mut conn, id, from, "halted", Some(reason)).await?
        }
    };
    if applied {
        info!(rollout_id = %id, %decision, ?canary, ?full, "rollout transition");
    }
    Ok(())
}

/// The controller loop. Single-threaded per API instance; safe with several
/// instances because every transition is a conditional UPDATE and every
/// dispatch is idempotent.
pub async fn controller(state: AppState, tick: Duration, shutdown: CancellationToken) {
    let mut interval = tokio::time::interval(tick);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        let active = async {
            let mut conn = state.db.acquire().await?;
            fleet_db::rollouts::active(&mut conn).await
        }
        .await;
        match active {
            Ok(rollouts) => {
                for r in rollouts {
                    if let Err(e) = reconcile(&state, r.id).await {
                        warn!(rollout_id = %r.id, error = %e, "rollout reconcile failed");
                    }
                }
            }
            Err(e) => warn!(error = %e, "could not list active rollouts"),
        }
    }
}

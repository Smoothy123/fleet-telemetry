//! Rollout persistence. Outcomes aren't stored here: they're derived by
//! joining targets to their commands, so there's a single source of truth
//! (the command's status, updated by vehicle acks and the expiry sweeper).

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct RolloutRow {
    pub id: Uuid,
    pub version: String,
    pub canary_pct: i16,
    pub failure_threshold_pct: f64,
    pub status: String,
    pub halt_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub struct NewRollout<'a> {
    pub id: Uuid,
    pub version: &'a str,
    pub canary_pct: i16,
    pub failure_threshold_pct: f64,
    pub canary: &'a [&'a str],
    pub full: &'a [&'a str],
}

/// Creates the rollout and all its targets atomically: either the whole plan
/// is recorded or nothing is.
pub async fn create(pool: &PgPool, r: NewRollout<'_>) -> Result<RolloutRow, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row: RolloutRow = sqlx::query_as(
        "INSERT INTO rollouts (id, version, canary_pct, failure_threshold_pct)
         VALUES ($1, $2, $3, $4)
         RETURNING id, version, canary_pct, failure_threshold_pct, status, halt_reason,
                   created_at, updated_at",
    )
    .bind(r.id)
    .bind(r.version)
    .bind(r.canary_pct)
    .bind(r.failure_threshold_pct)
    .fetch_one(&mut *tx)
    .await?;
    for (stage, vehicles) in [("canary", r.canary), ("full", r.full)] {
        sqlx::query(
            "INSERT INTO rollout_targets (rollout_id, vehicle_id, stage)
             SELECT $1, v, $3 FROM UNNEST($2::text[]) AS v",
        )
        .bind(r.id)
        .bind(vehicles)
        .bind(stage)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(row)
}

pub async fn get(conn: &mut PgConnection, id: Uuid) -> Result<Option<RolloutRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, version, canary_pct, failure_threshold_pct, status, halt_reason,
                created_at, updated_at
         FROM rollouts WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(conn)
    .await
}

pub async fn list(conn: &mut PgConnection, limit: i64) -> Result<Vec<RolloutRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, version, canary_pct, failure_threshold_pct, status, halt_reason,
                created_at, updated_at
         FROM rollouts ORDER BY created_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(conn)
    .await
}

pub async fn active(conn: &mut PgConnection) -> Result<Vec<RolloutRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, version, canary_pct, failure_threshold_pct, status, halt_reason,
                created_at, updated_at
         FROM rollouts WHERE status IN ('canary', 'full') ORDER BY created_at",
    )
    .fetch_all(conn)
    .await
}

/// Targets of the given stages that haven't been sent a command yet.
pub async fn undispatched(
    conn: &mut PgConnection,
    rollout_id: Uuid,
    stages: &[&str],
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT vehicle_id FROM rollout_targets
         WHERE rollout_id = $1 AND stage = ANY($2) AND command_id IS NULL
         ORDER BY vehicle_id",
    )
    .bind(rollout_id)
    .bind(stages)
    .fetch_all(conn)
    .await
}

pub async fn set_command(
    conn: &mut PgConnection,
    rollout_id: Uuid,
    vehicle_id: &str,
    command_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE rollout_targets SET command_id = $3
         WHERE rollout_id = $1 AND vehicle_id = $2 AND command_id IS NULL",
    )
    .bind(rollout_id)
    .bind(vehicle_id)
    .bind(command_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// Per-stage counts: (targeted, succeeded, failed). Rejected, failed
/// (couldn't publish) and expired (no ack before TTL) all count as failures.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StageCounts {
    pub targeted: i64,
    pub succeeded: i64,
    pub failed: i64,
}

pub async fn counts(
    conn: &mut PgConnection,
    rollout_id: Uuid,
) -> Result<(StageCounts, StageCounts), sqlx::Error> {
    let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(
        "SELECT t.stage,
                count(*),
                count(*) FILTER (WHERE c.status = 'accepted'),
                count(*) FILTER (WHERE c.status IN ('rejected', 'failed', 'expired'))
         FROM rollout_targets t
         LEFT JOIN commands c ON c.id = t.command_id
         WHERE t.rollout_id = $1
         GROUP BY t.stage",
    )
    .bind(rollout_id)
    .fetch_all(conn)
    .await?;
    let (mut canary, mut full) = (StageCounts::default(), StageCounts::default());
    for (stage, targeted, succeeded, failed) in rows {
        let c = StageCounts {
            targeted,
            succeeded,
            failed,
        };
        match stage.as_str() {
            "canary" => canary = c,
            _ => full = c,
        }
    }
    Ok((canary, full))
}

/// Moves `from -> to` only if the rollout is still in `from`. Returns whether
/// this call made the transition, so with several controllers (API replicas)
/// exactly one wins, and only the winner acts on it.
pub async fn transition(
    conn: &mut PgConnection,
    id: Uuid,
    from: &str,
    to: &str,
    halt_reason: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let done = sqlx::query(
        "UPDATE rollouts SET status = $3, halt_reason = $4, updated_at = now()
         WHERE id = $1 AND status = $2",
    )
    .bind(id)
    .bind(from)
    .bind(to)
    .bind(halt_reason)
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

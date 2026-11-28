//! Command lifecycle. Every state change is a conditional UPDATE
//! (`WHERE status IN (...)`), so races resolve in the database:
//!
//! - an ack that arrives *before* we've marked the command `sent` still wins
//!   (`mark_sent` won't overwrite `accepted`);
//! - a duplicate ack (acks are QoS 1 too) is a no-op;
//! - an ack after expiry is ignored.

use chrono::{DateTime, Utc};
use fleet_core::{AckStatus, CommandAck};
use serde::Serialize;
use sqlx::PgConnection;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct CommandRow {
    pub id: Uuid,
    pub vehicle_id: String,
    pub name: String,
    pub params: serde_json::Value,
    pub status: String,
    pub reason: Option<String>,
    pub idempotency_key: Option<String>,
    pub created_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
    pub acked_at: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub enum Created {
    /// A new command was recorded; the caller should publish it.
    New(CommandRow),
    /// The idempotency key was already used for the same command. Return the
    /// original and do *not* publish again.
    Existing(CommandRow),
}

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// Carries only the original command's id. Errors should stay small:
    /// every `Result` is as big as its largest variant.
    #[error("idempotency key was already used for a different command ({existing_id})")]
    KeyReuse { existing_id: Uuid },
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

pub struct NewCommand<'a> {
    pub id: Uuid,
    pub vehicle_id: &'a str,
    pub name: &'a str,
    pub params: &'a serde_json::Value,
    pub idempotency_key: Option<&'a str>,
}

/// Records a command, idempotently when a key is given.
///
/// `ON CONFLICT DO NOTHING` + re-select (rather than "SELECT, then INSERT if
/// missing") is race-free. Two concurrent requests with the same key can't
/// both insert: one wins, and the other sees the winner's row.
pub async fn create(conn: &mut PgConnection, cmd: NewCommand<'_>) -> Result<Created, CreateError> {
    let inserted: Option<CommandRow> = sqlx::query_as(
        "INSERT INTO commands (id, vehicle_id, name, params, idempotency_key)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (vehicle_id, idempotency_key) WHERE idempotency_key IS NOT NULL
         DO NOTHING
         RETURNING id, vehicle_id, name, params, status, reason, idempotency_key,
                   created_at, sent_at, acked_at",
    )
    .bind(cmd.id)
    .bind(cmd.vehicle_id)
    .bind(cmd.name)
    .bind(cmd.params)
    .bind(cmd.idempotency_key)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(row) = inserted {
        return Ok(Created::New(row));
    }

    // Conflict, so a key was given and a row with it exists.
    let existing: CommandRow = sqlx::query_as(
        "SELECT id, vehicle_id, name, params, status, reason, idempotency_key,
                created_at, sent_at, acked_at
         FROM commands WHERE vehicle_id = $1 AND idempotency_key = $2",
    )
    .bind(cmd.vehicle_id)
    .bind(cmd.idempotency_key)
    .fetch_one(&mut *conn)
    .await?;
    // Same key, different request: a client bug that must not be hidden.
    if existing.name != cmd.name || &existing.params != cmd.params {
        return Err(CreateError::KeyReuse {
            existing_id: existing.id,
        });
    }
    Ok(Created::Existing(existing))
}

/// pending -> sent. Returns `None` if the command already moved on (e.g. the
/// ack beat us here).
pub async fn mark_sent(
    conn: &mut PgConnection,
    id: Uuid,
) -> Result<Option<CommandRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE commands SET status = 'sent', sent_at = now()
         WHERE id = $1 AND status = 'pending'
         RETURNING id, vehicle_id, name, params, status, reason, idempotency_key,
                   created_at, sent_at, acked_at",
    )
    .bind(id)
    .fetch_optional(conn)
    .await
}

/// pending -> failed (couldn't hand it to the broker).
pub async fn mark_failed(
    conn: &mut PgConnection,
    id: Uuid,
    reason: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE commands SET status = 'failed', reason = $2 WHERE id = $1 AND status = 'pending'",
    )
    .bind(id)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(())
}

/// Applies a vehicle's ack. Idempotent, and it only accepts an ack from the
/// vehicle the command was sent to. Returns the updated row if this ack
/// changed the status.
pub async fn record_ack(
    conn: &mut PgConnection,
    ack: &CommandAck,
) -> Result<Option<CommandRow>, sqlx::Error> {
    let Ok(id) = Uuid::parse_str(&ack.command_id) else {
        return Ok(None); // not one of ours
    };
    let status = match ack.status {
        AckStatus::Accepted => "accepted",
        AckStatus::Rejected => "rejected",
    };
    let acked_at = DateTime::from_timestamp_millis(ack.ts).unwrap_or_else(Utc::now);
    sqlx::query_as(
        "UPDATE commands SET status = $3, reason = $4, acked_at = $5
         WHERE id = $1 AND vehicle_id = $2 AND status IN ('pending', 'sent')
         RETURNING id, vehicle_id, name, params, status, reason, idempotency_key,
                   created_at, sent_at, acked_at",
    )
    .bind(id)
    .bind(&ack.vehicle_id)
    .bind(status)
    .bind(&ack.reason)
    .bind(acked_at)
    .fetch_optional(conn)
    .await
}

/// In-flight commands older than `cutoff` become `expired`. Returns how many.
/// Without this, a command sent to an offline vehicle would show `sent`
/// forever.
pub async fn expire_older_than(
    conn: &mut PgConnection,
    cutoff: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    let done = sqlx::query(
        "UPDATE commands SET status = 'expired', reason = 'no ack before TTL'
         WHERE status IN ('pending', 'sent') AND created_at < $1",
    )
    .bind(cutoff)
    .execute(conn)
    .await?;
    Ok(done.rows_affected())
}

pub async fn get(conn: &mut PgConnection, id: Uuid) -> Result<Option<CommandRow>, sqlx::Error> {
    // Static SQL only: sqlx 0.9 rejects strings built at runtime (e.g. with
    // format!) unless explicitly wrapped in AssertSqlSafe, an
    // injection guard.
    sqlx::query_as(
        "SELECT id, vehicle_id, name, params, status, reason, idempotency_key,
                created_at, sent_at, acked_at
         FROM commands WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(conn)
    .await
}

pub async fn list_for_vehicle(
    conn: &mut PgConnection,
    vehicle_id: &str,
    limit: i64,
) -> Result<Vec<CommandRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, vehicle_id, name, params, status, reason, idempotency_key,
                created_at, sent_at, acked_at
         FROM commands WHERE vehicle_id = $1 ORDER BY created_at DESC LIMIT $2",
    )
    .bind(vehicle_id)
    .bind(limit)
    .fetch_all(conn)
    .await
}

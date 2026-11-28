// Test code: a panic *is* the failure report, so unwrap/expect are fine here.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use fleet_core::{Alert, AlertKind, AlertState};
use fleet_db::alerts::{self, StatusFilter};
use sqlx::PgPool;

fn alert(vehicle: &str, kind: AlertKind, state: AlertState, at: i64) -> Alert {
    Alert {
        vehicle_id: vehicle.into(),
        kind,
        state,
        at,
        value: Some(10.0),
        message: "test".into(),
    }
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs postgres: docker compose up -d --wait"]
async fn raise_and_clear_are_idempotent(pool: PgPool) -> sqlx::Result<()> {
    let mut conn = pool.acquire().await?;
    let t = 1_800_000_000_000;
    let raise = alert("v1", AlertKind::LowBattery, AlertState::Raised, t);
    let clear = alert("v1", AlertKind::LowBattery, AlertState::Cleared, t + 5_000);

    assert!(
        alerts::apply(&mut conn, &raise).await?.is_some(),
        "first raise"
    );
    assert!(
        alerts::apply(&mut conn, &raise).await?.is_none(),
        "re-raise is a no-op"
    );
    // A different kind for the same vehicle is independent.
    let hot = alert("v1", AlertKind::HighTemp, AlertState::Raised, t);
    assert!(alerts::apply(&mut conn, &hot).await?.is_some());

    let active = alerts::active(&mut conn).await?;
    assert_eq!(active.len(), 2);

    assert!(alerts::apply(&mut conn, &clear).await?.is_some(), "clear");
    assert!(
        alerts::apply(&mut conn, &clear).await?.is_none(),
        "re-clear is a no-op"
    );

    // After clearing, a new episode can be raised.
    assert!(
        alerts::apply(&mut conn, &raise).await?.is_some(),
        "new episode"
    );

    let all = alerts::list(&mut conn, Some("v1"), StatusFilter::All, 10).await?;
    assert_eq!(all.len(), 3);
    let cleared = alerts::list(&mut conn, None, StatusFilter::Cleared, 10).await?;
    assert_eq!(cleared.len(), 1);
    assert!(!cleared[0].active && cleared[0].cleared_at.is_some());
    let active = alerts::list(&mut conn, None, StatusFilter::Active, 10).await?;
    assert_eq!(active.len(), 2);
    Ok(())
}

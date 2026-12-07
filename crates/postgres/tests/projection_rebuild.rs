//! View rebuilds exercise real PostgreSQL checkpoint and outbox boundaries.
#![allow(clippy::unwrap_used)]

use std::num::NonZeroU32;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Store,
    events::{
        EventError, EventStream, ExpectedRevision, ProjectionFuture, ProjectionVersion,
        RecordedEvent,
    },
};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Recorded(u32);

impl WireMessage for Recorded {
    const NAME: &'static str = "view.recorded";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a real PostgreSQL server with isolated test databases"]
async fn rebuild_replaces_only_projected_view_without_consuming_pending_delivery(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE view_input(tenant text, stream uuid, revision bigint, rebuilt bool,
                PRIMARY KEY(tenant,stream,revision))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let stream_id = Uuid::new_v4();
    let north = EventStream::new("north", stream_id, "rebuild.sample", 1).unwrap();
    let south = EventStream::new("south", stream_id, "rebuild.sample", 1).unwrap();
    for stream in [&north, &south] {
        let mut scope = store.begin().await.unwrap();
        let events = [
            Envelope::encode(&Recorded(1)).unwrap(),
            Envelope::encode(&Recorded(2)).unwrap(),
        ];
        scope
            .append_events(stream, ExpectedRevision::NoStream, &events)
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
        store
            .project_stream("orders", stream, 1, |row, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO view_input VALUES($1,$2,$3,false)")
                        .bind(row.stream.tenant())
                        .bind(row.stream.id())
                        .bind(row.revision as i64)
                        .execute(scope.connection())
                        .await?;
                    scope
                        .stage(
                            "projection",
                            row.stream.tenant(),
                            &row.envelope,
                            &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                        )
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    let failed = store
        .rebuild_stream_projection(
            "orders",
            &north,
            3,
            move |connection| reset(connection, stream_id),
            |_, _| Box::pin(async { Err(EventError::Rejected("projection mapper failed")) }),
        )
        .await;
    assert!(matches!(failed, Err(EventError::Rejected(_))));
    assert_eq!(
        observed(&pool).await,
        vec![
            ("north".to_owned(), 1, false),
            ("south".to_owned(), 1, false)
        ]
    );

    let rebuilt = store
        .rebuild_stream_projection(
            "orders",
            &north,
            3,
            move |connection| reset(connection, stream_id),
            |row, connection| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO view_input VALUES($1,$2,$3,true)")
                        .bind(row.stream.tenant())
                        .bind(row.stream.id())
                        .bind(row.revision as i64)
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (rebuilt.previous_revision, rebuilt.revision, rebuilt.applied),
        (1, 1, 1)
    );
    assert_eq!(
        observed(&pool).await,
        vec![
            ("north".to_owned(), 1, true),
            ("south".to_owned(), 1, false)
        ]
    );
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outbox, 2);
    let pending = store
        .project_stream("orders", &north, 3, |row, scope| {
            Box::pin(async move {
                assert_eq!(row.revision, 2);
                scope
                    .stage(
                        "projection",
                        row.stream.tenant(),
                        &row.envelope,
                        &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                    )
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        (pending.previous_revision, pending.revision, pending.applied),
        (1, 2, 1)
    );
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outbox, 3);
    assert!(matches!(
        store
            .rebuild_stream_projection("orders", &north, 1, must_not_reset, must_not_apply)
            .await,
        Err(EventError::Invalid(_))
    ));
    assert!(
        store
            .rebuild_stream_projection("missing", &north, 3, must_not_reset, must_not_apply)
            .await
            .unwrap()
            .is_none()
    );
}

fn reset(connection: &mut PgConnection, stream_id: Uuid) -> ProjectionFuture<'_> {
    Box::pin(async move {
        sqlx::query("DELETE FROM view_input WHERE tenant='north' AND stream=$1")
            .bind(stream_id)
            .execute(connection)
            .await?;
        Ok(())
    })
}

fn must_not_reset(_connection: &mut PgConnection) -> ProjectionFuture<'_> {
    panic!("missing or oversized checkpoint must not reset the view")
}

fn must_not_apply<'a>(
    _row: &'a raddle_postgres::events::RecordedEvent,
    _connection: &'a mut PgConnection,
) -> ProjectionFuture<'a> {
    panic!("missing or oversized checkpoint must not apply an event")
}

async fn observed(pool: &PgPool) -> Vec<(String, i64, bool)> {
    sqlx::query_as("SELECT tenant,revision,rebuilt FROM view_input ORDER BY tenant,revision")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a real PostgreSQL server with isolated test databases"]
async fn versioned_views_rewind_restart_and_roll_back_without_rewinding_subscriptions(
    pool: PgPool,
) {
    sqlx::query(
        "CREATE TABLE versioned_view (version integer, revision bigint, PRIMARY KEY (version, revision))"
    ).execute(&pool).await.unwrap();
    let store = Store::new(pool.clone());
    let stream = EventStream::new("north", Uuid::new_v4(), "rebuild.sample", 1).unwrap();
    let v1 = ProjectionVersion::new("orders", NonZeroU32::new(1).unwrap()).unwrap();
    let v2 = ProjectionVersion::new("orders", NonZeroU32::new(2).unwrap()).unwrap();
    let mut scope = store.begin().await.unwrap();
    let events = [1, 2, 3].map(|number| Envelope::encode(&Recorded(number)).unwrap());
    scope
        .append_events(&stream, ExpectedRevision::NoStream, &events)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    store
        .project_stream("orders", &stream, 3, |event, scope| {
            Box::pin(async move {
                scope
                    .stage(
                        "projection",
                        "north",
                        &event.envelope,
                        &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                    )
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    store
        .project_view(&v1, &stream, 3, |event, connection| {
            write_version(1, event, connection)
        })
        .await
        .unwrap()
        .unwrap();
    let failed = store
        .project_view(&v2, &stream, 3, |event, connection| {
            Box::pin(async move {
                write_version(2, event, connection).await?;
                if event.revision == 2 {
                    Err(EventError::Rejected("fixture projection rejected"))
                } else {
                    Ok(())
                }
            })
        })
        .await;
    assert!(matches!(failed, Err(EventError::Rejected(_))));
    let second = Store::new(pool.clone());
    let started = second
        .project_view(&v2, &stream, 1, |event, connection| {
            write_version(2, event, connection)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!((started.previous_revision, started.revision), (0, 1));
    let rewound = second
        .rewind_view(&v1, &stream, 1, 3, reset_v1, |event, connection| {
            write_version(1, event, connection)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (rewound.previous_revision, rewound.revision, rewound.applied),
        (3, 1, 1)
    );
    let rows: Vec<(i32, i64)> =
        sqlx::query_as("SELECT version, revision FROM versioned_view ORDER BY version, revision")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [(1, 1), (2, 1)]);
    let failed = second
        .rewind_view(&v1, &stream, 1, 3, reset_v1, |_, _| {
            Box::pin(async { Err(EventError::Rejected("rewind failed")) })
        })
        .await;
    assert!(matches!(failed, Err(EventError::Rejected(_))));
    let resumed = store
        .project_view(&v1, &stream, 3, |event, connection| {
            write_version(1, event, connection)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (resumed.previous_revision, resumed.revision, resumed.applied),
        (1, 3, 2)
    );
    let cleared = store
        .rewind_view(&v1, &stream, 0, 3, reset_v1, must_not_apply)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((cleared.previous_revision, cleared.revision), (3, 0));
    let subscription = second
        .project_stream("orders", &stream, 3, |_, _| {
            panic!("view management must not rewind the messaging subscription")
        })
        .await
        .unwrap();
    assert_eq!(
        (subscription.previous_revision, subscription.applied),
        (3, 0)
    );
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outbox, 3);
}

fn write_version<'a>(
    version: i32,
    event: &'a RecordedEvent,
    connection: &'a mut PgConnection,
) -> ProjectionFuture<'a> {
    Box::pin(async move {
        sqlx::query("INSERT INTO versioned_view VALUES ($1, $2)")
            .bind(version)
            .bind(event.revision as i64)
            .execute(connection)
            .await?;
        Ok(())
    })
}

fn reset_v1(connection: &mut PgConnection) -> ProjectionFuture<'_> {
    Box::pin(async move {
        sqlx::query("DELETE FROM versioned_view WHERE version=1")
            .execute(connection)
            .await?;
        Ok(())
    })
}

//! Observes app-owned and handler-owned append effects across two PostgreSQL stores.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_postgres::Store;
use raddle_postgres::events::{AppendResult, EventError, EventStream, ExpectedRevision};
use raddle_testkit::projection::{Checkpoint, CheckpointError, wait_for_checkpoints};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

const PROJECTION: &str = "fixture.reservation";
const BUDGET: Duration = Duration::from_secs(10);
const INTERVAL: Duration = Duration::from_millis(50);
const LAG_BUDGET: Duration = Duration::from_millis(500);

#[derive(Deserialize, Serialize)]
struct Reserved(u32);

impl WireMessage for Reserved {
    const NAME: &'static str = "fixture.reserved";
    const VERSION: u32 = 1;
}

struct Append(Envelope);

impl Request for Append {
    type Reply = AppendResult;
    type Error = EventError;
}

async fn append(
    store: &Store,
    stream: &EventStream,
    event: Envelope,
) -> Result<AppendResult, EventError> {
    let mut scope = store.begin().await?;
    let target = scope
        .append_events(stream, ExpectedRevision::NoStream, &[event])
        .await?;
    scope.commit(Utc::now()).await?;
    Ok(target)
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL cluster via DATABASE_URL"]
async fn checkpoint_wait_identifies_the_lagging_store_and_reads_correlated_commits(pool: PgPool) {
    let database = format!("checkpoint_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!("CREATE DATABASE {database} TEMPLATE template0"))
        .execute(&pool)
        .await
        .unwrap();
    let opts = pool.connect_options().as_ref().clone().database(&database);
    let ancillary_pool = PgPoolOptions::new().connect_with(opts).await.unwrap();
    let primary = Store::new(pool.clone());
    let ancillary = Store::new(ancillary_pool.clone());
    primary.migrate().await.unwrap();
    ancillary.migrate().await.unwrap();

    let stream = EventStream::new("owner", Uuid::new_v4(), "reservations", 1).unwrap();
    let correlation = Uuid::new_v4();
    let cause = Uuid::new_v4();
    let event = |value| {
        Envelope::encode(&Reserved(value))
            .unwrap()
            .correlated(correlation, cause)
            .unwrap()
    };
    let direct_event = event(3);
    let handler_event = event(7);
    let (direct_id, handler_id) = (direct_event.id(), handler_event.id());
    let direct = append(&primary, &stream, direct_event).await.unwrap();
    let mut builder = RuntimeBuilder::default();
    let (handler_store, handler_stream) = (ancillary.clone(), stream.clone());
    builder
        .handle(move |request: Append| {
            let (store, stream) = (handler_store.clone(), handler_stream.clone());
            async move { append(&store, &stream, request.0).await }
        })
        .unwrap();
    let handled = builder.build().invoke(Append(handler_event)).await.unwrap();
    let targets = [
        Checkpoint {
            name: "primary",
            revision: direct.revision,
        },
        Checkpoint {
            name: "ancillary",
            revision: handled.revision,
        },
        Checkpoint {
            name: "no-events",
            revision: 0,
        },
    ];
    let (tenant, stream_id) = (stream.tenant(), stream.id());
    let read = |name| {
        let selected = match name {
            "primary" => &pool,
            "ancillary" => &ancillary_pool,
            _ => panic!("a zero-revision target must not be read"),
        };
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT revision FROM raddle_event_checkpoints WHERE projection=$1 AND tenant=$2 AND stream_id=$3",
            )
            .bind(PROJECTION)
            .bind(tenant)
            .bind(stream_id)
            .fetch_optional(selected)
            .await
            .map(|revision| revision.map(|value| value as u64))
        }
    };
    let mut projecting = primary.begin().await.unwrap();
    projecting
        .project_events(PROJECTION, &stream, 1, |_, _| Box::pin(async { Ok(()) }))
        .await
        .unwrap();
    assert!(matches!(
        wait_for_checkpoints(&targets, LAG_BUDGET, INTERVAL, read).await,
        Err(CheckpointError::TimedOut(names)) if names == ["primary", "ancillary"]
    ));
    projecting.commit(Utc::now()).await.unwrap();
    assert!(matches!(
        wait_for_checkpoints(&targets, LAG_BUDGET, INTERVAL, read).await,
        Err(CheckpointError::TimedOut(names)) if names == ["ancillary"]
    ));
    let (status, page) = tokio::join!(
        wait_for_checkpoints(&targets, BUDGET, INTERVAL, read),
        ancillary.project_stream(PROJECTION, &stream, 1, |_, _| Box::pin(async { Ok(()) }))
    );
    status.unwrap();
    assert_eq!(page.unwrap().revision, 1);
    for (store, id, amount) in [(&primary, direct_id, 3), (&ancillary, handler_id, 7)] {
        let mut scope = store.begin().await.unwrap();
        let events = scope.load_events(&stream, 0, 4).await.unwrap();
        let [record] = events.as_slice() else {
            panic!("expected one committed event")
        };
        assert_eq!(record.envelope.id(), id);
        assert_eq!(record.envelope.correlation_id(), Some(correlation));
        assert_eq!(record.envelope.causation_id(), Some(cause));
        assert_eq!(record.envelope.decode::<Reserved>().unwrap().0, amount);
        scope.rollback().await.unwrap();
    }
    ancillary_pool.close().await;
    sqlx::raw_sql(&format!("DROP DATABASE {database}"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

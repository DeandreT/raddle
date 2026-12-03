//! The named relay entry point against real PostgreSQL event and outbox storage.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    DeliveryKind, Store,
    events::{EventError, EventRelay, EventStream, ExpectedRevision, ProjectionProgress},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

const NAME: &str = "order-notices";
const TENANT: &str = "tenant-a";
const DESTINATION: &str = "orders-out";

#[derive(Deserialize, Serialize)]
struct OrderPlaced(u32);

impl WireMessage for OrderPlaced {
    const NAME: &'static str = "test.order-placed";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct OrderViewed;

impl WireMessage for OrderViewed {
    const NAME: &'static str = "test.order-viewed";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct OrderNotice(u32);

impl WireMessage for OrderNotice {
    const NAME: &'static str = "test.order-notice";
    const VERSION: u32 = 1;
}

fn register(store: &Store, stream: &EventStream, reject: bool) -> EventRelay {
    store
        .register_event_relay(
            NAME,
            stream.clone(),
            Codecs::default(),
            DESTINATION,
            move |OrderPlaced(order)| {
                if reject && order == 3 {
                    return Err(EventError::Rejected("notice mapping rejected"));
                }
                Ok(OrderNotice(order))
            },
        )
        .unwrap()
}

async fn append(
    store: &Store,
    stream: &EventStream,
    expected: ExpectedRevision,
    events: &[Envelope],
) {
    let mut scope = store.begin().await.unwrap();
    scope.append_events(stream, expected, events).await.unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

async fn committed_state(pool: &PgPool, stream: &EventStream) -> (i64, i64) {
    // Read-only witness of the committed checkpoint and all jobs from the relay.
    sqlx::query_as(
        "SELECT
            (SELECT revision FROM raddle_event_checkpoints
             WHERE projection=$1 AND tenant=$2 AND stream_id=$3),
            (SELECT count(*) FROM raddle_jobs WHERE source=$1)",
    )
    .bind(NAME)
    .bind(stream.tenant())
    .bind(stream.id())
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn named_event_relay_restarts_and_rolls_back_a_rejected_page(pool: PgPool) {
    let producer = Store::new(pool.clone());
    let stream = EventStream::new(TENANT, Uuid::new_v4(), "orders", 1).unwrap();
    let correlation_id = Uuid::new_v4();
    let first = Envelope::encode(&OrderPlaced(1))
        .unwrap()
        .correlated(correlation_id, Uuid::new_v4())
        .unwrap();
    let viewed = Envelope::encode(&OrderViewed).unwrap();
    append(
        &producer,
        &stream,
        ExpectedRevision::NoStream,
        &[first.clone(), viewed],
    )
    .await;

    let start_pool = || {
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
    };
    let first_pool = start_pool().await.unwrap();
    let relay = register(&Store::new(first_pool.clone()), &stream, false);
    assert_eq!(
        relay.run_once(2).await.unwrap(),
        ProjectionProgress {
            previous_revision: 0,
            revision: 2,
            applied: 2
        }
    );
    assert_eq!(committed_state(&pool, &stream).await, (2, 1));
    drop(relay);
    first_pool.close().await;

    let second = Envelope::encode(&OrderPlaced(2)).unwrap();
    let third = Envelope::encode(&OrderPlaced(3)).unwrap();
    let trailing = Envelope::encode(&OrderViewed).unwrap();
    append(
        &producer,
        &stream,
        ExpectedRevision::Exact(2),
        &[second.clone(), third.clone(), trailing],
    )
    .await;
    let other_stream = EventStream::new(TENANT, Uuid::new_v4(), "orders", 1).unwrap();
    let other_tenant = EventStream::new("tenant-b", stream.id(), "orders", 1).unwrap();
    append(
        &producer,
        &other_stream,
        ExpectedRevision::NoStream,
        &[Envelope::encode(&OrderPlaced(90)).unwrap()],
    )
    .await;
    append(
        &producer,
        &other_tenant,
        ExpectedRevision::NoStream,
        std::slice::from_ref(&first),
    )
    .await;

    let restarted_pool = start_pool().await.unwrap();
    let restarted = Store::new(restarted_pool.clone());
    let rejecting = register(&restarted, &stream, true);
    // Revision 3 stages outgoing work, then revision 4 rejects the same page.
    assert!(matches!(
        rejecting.run_once(2).await,
        Err(EventError::Rejected("notice mapping rejected"))
    ));
    assert_eq!(committed_state(&pool, &stream).await, (2, 1));
    drop(rejecting);

    let resumed = register(&restarted, &stream, false);
    assert_eq!(
        resumed.run_once(2).await.unwrap(),
        ProjectionProgress {
            previous_revision: 2,
            revision: 4,
            applied: 2
        }
    );
    assert_eq!(committed_state(&pool, &stream).await, (4, 3));
    assert_eq!(
        resumed.run_once(2).await.unwrap(),
        ProjectionProgress {
            previous_revision: 4,
            revision: 5,
            applied: 1
        }
    );
    assert_eq!(
        resumed.run_once(2).await.unwrap(),
        ProjectionProgress {
            previous_revision: 5,
            revision: 5,
            applied: 0
        }
    );
    assert_eq!(committed_state(&pool, &stream).await, (5, 3));

    let jobs = producer
        .claim_for(
            DeliveryKind::Remote,
            DESTINATION,
            10,
            Duration::from_secs(30),
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(jobs.len(), 3);
    let mut mapped = Vec::new();
    for job in jobs {
        assert_eq!(
            (job.source(), job.tenant(), job.destination()),
            (NAME, TENANT, DESTINATION)
        );
        let envelope = job.envelope().unwrap();
        let notice = envelope.decode::<OrderNotice>().unwrap();
        mapped.push((notice.0, envelope));
        producer.complete(&job, Utc::now()).await.unwrap();
    }
    mapped.sort_unstable_by_key(|(order, _)| *order);
    for ((order, message), (expected_order, event)) in
        mapped
            .into_iter()
            .zip([(1, first), (2, second), (3, third)])
    {
        assert_eq!(order, expected_order);
        assert_ne!(message.id(), event.id());
        assert_eq!(message.causation_id(), Some(event.id()));
        assert_eq!(
            message.correlation_id(),
            event.correlation_id().or(Some(event.id()))
        );
    }
    restarted_pool.close().await;
    eprintln!(
        "registered relay: checkpoint/jobs 2/1, rejected page 2/1, resumed 4/3, filtered-only page 5/3; three typed outbox jobs with the configured tenant and original event causation"
    );
}

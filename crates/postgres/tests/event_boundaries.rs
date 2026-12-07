//! Cross-stream decisions against a real isolated PostgreSQL store.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, JobStatus, RetryPolicy, Scope, Store, Worker,
    events::{
        BoundaryDecision, BoundaryExistence, EventError, EventStream, ExpectedRevision,
        TaggedEvent, TaggedWrite,
    },
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Booked(u32);

impl WireMessage for Booked {
    const NAME: &'static str = "boundary.seat-booked";
    const VERSION: u32 = 1;
}

fn stream(tenant: &str) -> EventStream {
    EventStream::new(tenant, Uuid::new_v4(), "boundary.reservations", 1).unwrap()
}

fn event(seat: u32) -> Envelope {
    Envelope::encode(&Booked(seat)).unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a real PostgreSQL server with isolated test databases"]
async fn concurrent_cross_stream_decisions_leave_one_event_and_one_outgoing_delivery(pool: PgPool) {
    sqlx::query("CREATE TABLE business_reservations (customer text PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let tags = ["screening-1", "customer-1"];
    let mut first = store.begin().await.unwrap();
    let mut second = store.begin().await.unwrap();
    for (scope, customer) in [(&mut first, "first"), (&mut second, "second")] {
        sqlx::query("INSERT INTO business_reservations VALUES ($1)")
            .bind(customer)
            .execute(scope.connection())
            .await
            .unwrap();
    }

    let first_stream = stream("north");
    let second_stream = stream("north");
    let first_event = event(1);
    let second_event = event(2);
    let first_outgoing = event(11);
    let second_outgoing = event(12);

    let read_complete = tokio::sync::Barrier::new(2);
    let (a, b) = tokio::join!(
        async {
            let first_view = first
                .load_boundary("north", &tags, BoundaryExistence::AllowEmpty, 8)
                .await
                .unwrap();
            assert!(first_view.events().is_empty());
            read_complete.wait().await;
            let result = first_view
                .append(
                    &first_stream,
                    ExpectedRevision::NoStream,
                    &[TaggedEvent {
                        envelope: &first_event,
                        tags: &tags,
                    }],
                )
                .await;
            finish(first, result, &first_outgoing).await
        },
        async {
            let second_view = second
                .load_boundary("north", &tags, BoundaryExistence::AllowEmpty, 8)
                .await
                .unwrap();
            assert!(second_view.events().is_empty());
            read_complete.wait().await;
            let result = second_view
                .append(
                    &second_stream,
                    ExpectedRevision::NoStream,
                    &[TaggedEvent {
                        envelope: &second_event,
                        tags: &tags,
                    }],
                )
                .await;
            finish(second, result, &second_outgoing).await
        },
    );
    assert_ne!(a, b);
    let mut read = store.begin().await.unwrap();
    let boundary = read
        .load_boundary("north", &tags, BoundaryExistence::RequireExisting, 1)
        .await
        .unwrap();
    assert_eq!(boundary.events().len(), 1);
    let committed = &boundary.events()[0];
    let (expected_stream, expected_event) = if a {
        (&first_stream, &first_event)
    } else {
        (&second_stream, &second_event)
    };
    assert_eq!(&committed.stream, expected_stream);
    assert_eq!(
        committed.envelope.to_vec().unwrap(),
        expected_event.to_vec().unwrap()
    );
    drop(boundary);
    read.rollback().await.unwrap();
    let customer: Vec<String> = sqlx::query_scalar("SELECT customer FROM business_reservations")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(customer, if a { ["first"] } else { ["second"] });
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE tenant='north'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outbox, 1);
}

async fn finish(
    mut scope: Scope<'static>,
    result: Result<raddle_postgres::events::AppendResult, EventError>,
    outgoing: &Envelope,
) -> bool {
    match result {
        Ok(_) => {
            scope
                .stage(
                    "test",
                    "north",
                    outgoing,
                    &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                )
                .await
                .unwrap();
            scope.commit(Utc::now()).await.unwrap();
            true
        }
        Err(EventError::BoundaryConflict) => {
            assert!(matches!(
                scope.commit(Utc::now()).await,
                Err(Error::RollbackOnly)
            ));
            false
        }
        Err(error) => panic!("unexpected boundary result: {error}"),
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a real PostgreSQL server with isolated test databases"]
async fn boundary_ignores_unrelated_tags_and_tenants_and_rejects_incomplete_folds(pool: PgPool) {
    const BOUNDARY_MIGRATION: i64 = 202612060002;
    let mut predecessor = sqlx::migrate!();
    let incoming = predecessor
        .iter()
        .find(|migration| migration.version == BOUNDARY_MIGRATION)
        .unwrap()
        .checksum
        .to_vec();
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != BOUNDARY_MIGRATION)
            .cloned()
            .collect(),
    );
    predecessor.run(&pool).await.unwrap();
    let mut expected = migration_checksums(&pool).await;
    assert!(
        !expected
            .iter()
            .any(|(version, _)| *version == BOUNDARY_MIGRATION)
    );

    // Seed an ordinary event using the predecessor's schema; it has no tags.
    let legacy = stream("north");
    let legacy_event = event(0);
    sqlx::query(
        "WITH tenant AS (
            INSERT INTO raddle_event_tenants (tenant,position) VALUES ($1,1) RETURNING tenant
         ), stream AS (
            INSERT INTO raddle_event_streams (tenant,stream_id,aggregate_contract,epoch,revision)
            SELECT tenant,$2,$3,$4,1 FROM tenant RETURNING tenant,stream_id
         )
         INSERT INTO raddle_events (tenant,stream_id,revision,tenant_position,event_id,envelope)
         SELECT tenant,stream_id,1,1,$5,$6 FROM stream",
    )
    .bind(legacy.tenant())
    .bind(legacy.id())
    .bind(legacy.aggregate())
    .bind(legacy.epoch() as i32)
    .bind(legacy_event.id())
    .bind(legacy_event.to_vec().unwrap())
    .execute(&pool)
    .await
    .unwrap();

    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    expected.push((BOUNDARY_MIGRATION, incoming));
    expected.sort_by_key(|(version, _)| *version);
    assert_eq!(migration_checksums(&pool).await, expected);
    let (bytes, tags): (Vec<u8>, Vec<String>) =
        sqlx::query_as("SELECT envelope,boundary_tags FROM raddle_events WHERE tenant=$1 AND stream_id=$2 AND revision=1")
            .bind(legacy.tenant())
            .bind(legacy.id())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(bytes, legacy_event.to_vec().unwrap());
    assert!(tags.is_empty());
    eprintln!(
        "retained {} installed SQLx versions and checksums plus the existing event; added only {BOUNDARY_MIGRATION}",
        expected.len() - 1
    );

    let target = stream("north");
    let other = stream("north");
    let south = stream("south");
    let e1 = event(1);
    let e2 = event(2);
    let e3 = event(3);
    let e4 = event(4);
    let selected = ["screening-2", "customer-2"];
    let mut seed = store.begin().await.unwrap();
    seed.append_tagged_events(
        &target,
        ExpectedRevision::NoStream,
        &[TaggedEvent {
            envelope: &e1,
            tags: &selected,
        }],
    )
    .await
    .unwrap();
    seed.commit(Utc::now()).await.unwrap();

    let mut decision = store.begin().await.unwrap();
    let boundary = decision
        .load_boundary("north", &selected, BoundaryExistence::RequireExisting, 1)
        .await
        .unwrap();
    assert_eq!(boundary.events().len(), 1);
    assert_eq!(boundary.events()[0].envelope.id(), e1.id());
    let mut unrelated = store.begin().await.unwrap();
    unrelated
        .append_tagged_events(
            &other,
            ExpectedRevision::NoStream,
            &[TaggedEvent {
                envelope: &e2,
                tags: &["unrelated"],
            }],
        )
        .await
        .unwrap();
    unrelated.commit(Utc::now()).await.unwrap();
    let mut peer_tenant = store.begin().await.unwrap();
    peer_tenant
        .append_tagged_events(
            &south,
            ExpectedRevision::NoStream,
            &[TaggedEvent {
                envelope: &e3,
                tags: &selected,
            }],
        )
        .await
        .unwrap();
    peer_tenant.commit(Utc::now()).await.unwrap();

    boundary
        .append(
            &target,
            ExpectedRevision::Exact(1),
            &[TaggedEvent {
                envelope: &e4,
                tags: &["customer-2"],
            }],
        )
        .await
        .unwrap();
    decision.commit(Utc::now()).await.unwrap();
    let mut too_small = store.begin().await.unwrap();
    assert!(matches!(
        too_small
            .load_boundary("north", &selected, BoundaryExistence::RequireExisting, 1)
            .await,
        Err(EventError::BoundaryLimitExceeded)
    ));
    assert!(matches!(
        too_small.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    let mut missing = store.begin().await.unwrap();
    assert!(matches!(
        missing
            .load_boundary("north", &["absent"], BoundaryExistence::RequireExisting, 8)
            .await,
        Err(EventError::BoundaryMissing)
    ));
    assert!(matches!(
        missing.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));

    let mut complete = store.begin().await.unwrap();
    let snapshot = complete
        .load_boundary("north", &selected, BoundaryExistence::RequireExisting, 8)
        .await
        .unwrap();
    let event_ids = snapshot
        .events()
        .iter()
        .map(|event| event.envelope.id())
        .collect::<Vec<_>>();
    assert_eq!(event_ids, [e1.id(), e4.id()]);
    assert!(snapshot.events()[0].tenant_position < snapshot.events()[1].tenant_position);
    drop(snapshot);
    complete.rollback().await.unwrap();
}

async fn migration_checksums(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a real PostgreSQL server with isolated test databases"]
async fn registered_handler_loads_trusted_boundary_and_stages_only_successful_decisions(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    for tenant in ["north", "south"] {
        let mut scope = store.begin().await.unwrap();
        let seed = event(91);
        scope
            .append_tagged_events(
                &stream(tenant),
                ExpectedRevision::NoStream,
                &[TaggedEvent {
                    envelope: &seed,
                    tags: &["seat-1"],
                }],
            )
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
    }
    let policy = RetryPolicy::try_new(
        Duration::from_millis(10),
        Duration::from_millis(10),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    let bound = stream("north");
    let out = event(97);
    let out_id = out.id();
    worker
        .handle_boundary::<Booked, _, _>(
            "reserve",
            Codecs::default(),
            BoundaryExistence::RequireExisting,
            8,
            |command| vec![format!("seat-{}", command.0)],
            move |command, prior| {
                assert_eq!(
                    command.0, 1,
                    "missing boundary must stop before the decision"
                );
                assert!(matches!(prior.len(), 1 | 2));
                assert!(prior.iter().all(|event| event.stream.tenant() == "north"));
                Ok(BoundaryDecision {
                    stream: bound.clone(),
                    expected: ExpectedRevision::NoStream,
                    events: vec![TaggedWrite {
                        envelope: event(11),
                        tags: vec!["seat-1".into()],
                    }],
                    outgoing: vec![(
                        out.clone(),
                        vec![Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
                    )],
                })
            },
        )
        .unwrap();

    let now = Utc::now();
    let mut tx = store.begin().await.unwrap();
    let good = event(1)
        .with_header("tenant-id".into(), "south".into())
        .unwrap();
    let good_id = tx
        .stage(
            "app",
            "north",
            &good,
            &[Delivery::new(DeliveryKind::Local, "reserve", now)],
        )
        .await
        .unwrap()[0];
    let missing_id = tx
        .stage(
            "app",
            "north",
            &event(2),
            &[Delivery::new(DeliveryKind::Local, "reserve", now)],
        )
        .await
        .unwrap()[0];
    tx.commit(now).await.unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    assert_eq!(
        store
            .inspect("north", good_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(
        store
            .inspect("north", missing_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );

    // A second admitted command reaches the same checked handler, but the
    // stream from the committed decision now conflicts with NoStream.
    let mut tx = store.begin().await.unwrap();
    let conflict_id = tx
        .stage(
            "app",
            "north",
            &event(1),
            &[Delivery::new(DeliveryKind::Local, "reserve", Utc::now())],
        )
        .await
        .unwrap()[0];
    tx.commit(Utc::now()).await.unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    let conflict = store.inspect("north", conflict_id).await.unwrap().unwrap();
    assert_eq!(conflict.status, JobStatus::Ready);
    assert_eq!(conflict.attempts, 1);

    let outbox: Vec<(String, Uuid)> =
        sqlx::query_as("SELECT tenant, message_id FROM raddle_jobs WHERE kind='remote'")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(outbox, [("north".into(), out_id)]);
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT tenant,count(*) FROM raddle_events GROUP BY tenant ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [("north".into(), 2), ("south".into(), 1)]);
}

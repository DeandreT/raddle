//! Real-file scheduling through the SQLite transaction, admin and worker APIs.
#![allow(clippy::unwrap_used)]

use std::{borrow::Cow, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, ScheduleChange, ScheduleFilter, ScheduledSelector, Store, Worker,
    events::{EventStream, ExpectedRevision},
};
use serde::{Deserialize, Serialize};
use sqlx::{SqlitePool, migrate::Migrator, sqlite::SqliteConnectOptions};
use uuid::Uuid;

#[path = "scheduled/groups.rs"]
mod groups;

#[derive(Serialize, Deserialize)]
struct Timeout(u32);

impl WireMessage for Timeout {
    const NAME: &'static str = "booking.timeout";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Notification(u32);

impl WireMessage for Notification {
    const NAME: &'static str = "booking.notification";
    const VERSION: u32 = 1;
}

async fn book(
    store: &Store,
    tenant: &str,
    destination: &str,
    envelope: &Envelope,
    due: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled(
            "application",
            tenant,
            envelope,
            &[Delivery::new(DeliveryKind::Local, destination, due)],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids[0]
}

#[tokio::test]
async fn bookings_page_by_saga_and_promote_only_the_selected_due_delivery_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("bookings.db");
    let store = Store::open(&database).await.unwrap();
    store.migrate().await.unwrap();
    let now = Utc::now();
    let future = now + TimeDelta::days(1);
    let selected = Envelope::encode(&Timeout(42))
        .unwrap()
        .with_header("saga-id".into(), "order-7".into())
        .unwrap();
    let first = book(&store, "north", "orders", &selected, future).await;
    let other_queue = book(&store, "north", "returns", &selected, future).await;
    let other_tenant = book(&store, "south", "orders", &selected, future).await;
    let second = Envelope::encode(&Timeout(51))
        .unwrap()
        .with_header("saga-id".into(), "order-7".into())
        .unwrap();
    let second_id = book(
        &store,
        "north",
        "orders",
        &second,
        future + TimeDelta::seconds(2),
    )
    .await;
    let interposed = Envelope::encode(&Notification(13)).unwrap();
    let notification = book(
        &store,
        "north",
        "orders",
        &interposed,
        future + TimeDelta::seconds(1),
    )
    .await;
    let unrelated = Envelope::encode(&Timeout(63))
        .unwrap()
        .with_header("saga-id".into(), "cancel-me".into())
        .unwrap();
    book(&store, "north", "orders", &unrelated, future).await;
    book(&store, "north", "orders", &unrelated, future).await;
    let extra = Envelope::encode(&Timeout(72))
        .unwrap()
        .with_header("saga-id".into(), "cancel-me".into())
        .unwrap();
    book(&store, "north", "orders", &extra, future).await;
    assert_eq!(
        book(&store, "north", "orders", &selected, future).await,
        first
    );
    let mut scope = store.begin().await.unwrap();
    let ordinary = scope
        .stage(
            "application",
            "north",
            &Envelope::encode(&Timeout(99)).unwrap(),
            &[Delivery::new(DeliveryKind::Local, "orders", future)],
        )
        .await
        .unwrap()[0];
    sqlx::query("CREATE TABLE effects(tenant TEXT NOT NULL, amount INTEGER NOT NULL)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    store.close().await;

    let reopened = Store::open(&database).await.unwrap();
    let admin = reopened
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    assert_eq!(
        admin.summarize().await.unwrap(),
        vec![
            (Notification::NAME.to_owned(), 1),
            (Timeout::NAME.to_owned(), 4)
        ]
    );
    let saga = Some(ScheduledSelector::Saga("order-7"));
    let page = admin.page(saga, None, 1).await.unwrap();
    assert_eq!(page.total, 2);
    let job = &page.jobs[0];
    assert_eq!((job.id(), job.message_id()), (first, selected.id()));
    assert_eq!(job.tenant, "north");
    assert_eq!(job.saga.as_deref(), Some("order-7"));
    let page = admin.page(saga, page.next, 1).await.unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(page.jobs[0].id(), second_id);
    assert!(page.next.is_none());
    assert_eq!(admin.page(None, None, 1).await.unwrap().total, 5);
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Saga("absent"))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Saga("cancel-me"))
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Job(ordinary))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Job(other_queue))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Job(other_tenant))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Contract(Notification::NAME))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Job(notification))
            .await
            .unwrap(),
        0
    );
    assert!(
        admin
            .reschedule(first, now - TimeDelta::seconds(1))
            .await
            .unwrap()
    );
    assert_eq!(
        admin
            .page(Some(ScheduledSelector::Job(first)), None, 1)
            .await
            .unwrap()
            .jobs[0]
            .due_at()
            .unwrap()
            .timestamp_millis(),
        (now - TimeDelta::seconds(1)).timestamp_millis()
    );
    assert_eq!(
        book(&reopened, "north", "orders", &selected, future).await,
        first
    );

    let original_bytes = selected.to_vec().unwrap();
    let mut worker = Worker::try_new(reopened.clone(), Duration::from_secs(2)).unwrap();
    worker
        .handle::<Timeout, _>("orders", Codecs::default(), move |message, scope| {
            assert!(scope.promoted_schedule());
            assert_eq!(
                scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                original_bytes
            );
            Box::pin(async move {
                assert_eq!(scope.tenant(), Some("north"));
                sqlx::query("INSERT INTO effects VALUES('north', ?)")
                    .bind(i64::from(message.0))
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    assert_eq!(
        admin.cancel(ScheduledSelector::Job(first)).await.unwrap(),
        0
    );
    assert!(!admin.reschedule(first, future).await.unwrap());
    assert_eq!(
        admin
            .cancel(ScheduledSelector::Job(second_id))
            .await
            .unwrap(),
        1
    );
    assert_eq!(admin.page(None, None, 3).await.unwrap().total, 0);
    for (tenant, destination, id) in [
        ("north", "returns", other_queue),
        ("south", "orders", other_tenant),
    ] {
        let sibling = reopened
            .schedule(tenant, destination, DeliveryKind::Local)
            .unwrap();
        let sibling = sibling.page(None, None, 2).await.unwrap();
        assert_eq!(sibling.jobs[0].id(), id);
        assert_eq!(sibling.jobs[0].message_id(), selected.id());
    }
    let mut scope = reopened.begin().await.unwrap();
    let effects: Vec<(String, i64)> = sqlx::query_as("SELECT tenant,amount FROM effects")
        .fetch_all(scope.connection())
        .await
        .unwrap();
    assert_eq!(effects, vec![("north".to_owned(), 42)]);
    scope.rollback().await.unwrap();
    reopened.close().await;
}

#[tokio::test]
async fn populated_legacy_schema_keeps_existing_delayed_rows_out_of_booking_administration() {
    static MIGRATIONS: Migrator = sqlx::migrate!();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("legacy.db");
    let store = Store::open(&database).await.unwrap();
    let pool = SqlitePool::connect(&format!("sqlite:{}", database.display()))
        .await
        .unwrap();
    assert_eq!(MIGRATIONS.migrations[0].version, 202610240001);
    Migrator {
        migrations: Cow::Borrowed(&MIGRATIONS.migrations[..1]),
        ..Migrator::DEFAULT
    }
    .run(&pool)
    .await
    .unwrap();
    let envelope = Envelope::encode(&Timeout(1)).unwrap();
    let id = Uuid::new_v4();
    let due = Utc::now() + TimeDelta::days(1);
    sqlx::query(
        "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,
                                fingerprint,available_at,max_attempts)
         VALUES(?,'application','north','orders','local',?,?,X'00',?,5)",
    )
    .bind(id.to_string())
    .bind(envelope.id().to_string())
    .bind(envelope.to_vec().unwrap())
    .bind(due.timestamp_millis())
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    store.migrate().await.unwrap();
    let admin = store
        .schedule("north", "orders", DeliveryKind::Local)
        .unwrap();
    assert_eq!(admin.page(None, None, 1).await.unwrap().total, 0);
    assert_eq!(admin.cancel(ScheduledSelector::Job(id)).await.unwrap(), 0);
    assert!(!admin.reschedule(id, Utc::now()).await.unwrap());
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            "orders",
            1,
            Duration::from_secs(10),
            due,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.id().unwrap(), id);
    assert!(!claim.promoted_schedule());
    assert_eq!(claim.envelope().unwrap().id(), envelope.id());
    store.complete(&claim, due).await.unwrap();
    store.close().await;
}

#[tokio::test]
async fn scheduling_and_event_histories_merge_without_rewriting_applied_migrations() {
    const INITIAL: i64 = 202610240001;
    const SCHEDULED: i64 = 202612060001;
    const EVENTS: i64 = 202612030010;
    const BOUNDARIES: i64 = 202612060011;
    for history in [
        [INITIAL, SCHEDULED].as_slice(),
        &[INITIAL, EVENTS, BOUNDARIES],
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("populated.db");
        let pool = SqlitePool::connect_with(
            SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
        let migrations = sqlx::migrate!();
        Migrator {
            migrations: Cow::Owned(
                migrations
                    .iter()
                    .filter(|migration| history.contains(&migration.version))
                    .cloned()
                    .collect(),
            ),
            ..Migrator::DEFAULT
        }
        .run(&pool)
        .await
        .unwrap();
        let before: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations")
                .fetch_all(&pool)
                .await
                .unwrap();
        let store = Store::new(pool);
        let envelope = Envelope::encode(&Timeout(42))
            .unwrap()
            .with_header("group-id".into(), "booking/1".into())
            .unwrap();
        let now = Utc::now();
        let stream = EventStream::new("north", envelope.id(), "booking.history", 1).unwrap();
        let bookings = if history.contains(&SCHEDULED) {
            let due = now + TimeDelta::days(1);
            let north = book(&store, "north", "orders", &envelope, due).await;
            let south = book(&store, "south", "orders", &envelope, due).await;
            // Pin the old byte recipe independently of replay through today's producer.
            use sha2::{Digest, Sha256};
            let mut legacy = Sha256::new();
            legacy.update(envelope.to_vec().unwrap());
            legacy.update(serde_json::to_vec(&(due, (), (), 5)).unwrap());
            legacy.update(b"\0raddle.sqlite.scheduled");
            let mut scope = store.begin().await.unwrap();
            let fingerprint: Vec<u8> =
                sqlx::query_scalar("SELECT fingerprint FROM raddle_jobs WHERE id=?")
                    .bind(north.to_string())
                    .fetch_one(scope.connection())
                    .await
                    .unwrap();
            assert_eq!(fingerprint, legacy.finalize().to_vec());
            scope.rollback().await.unwrap();
            Some([("north", north), ("south", south)])
        } else {
            let mut scope = store.begin().await.unwrap();
            scope
                .append_messages(&stream, ExpectedRevision::NoStream, &[Timeout(42)])
                .await
                .unwrap();
            scope.commit(now).await.unwrap();
            None
        };
        store.close().await;

        let reopened = Store::open(path).await.unwrap();
        reopened.migrate().await.unwrap();
        let mut scope = reopened.begin().await.unwrap();
        let after: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations")
                .fetch_all(scope.connection())
                .await
                .unwrap();
        for version in [INITIAL, SCHEDULED, EVENTS, BOUNDARIES, 202612300001] {
            assert_eq!(after.iter().filter(|row| row.0 == version).count(), 1);
        }
        assert!(before.iter().all(|row| after.contains(row)));
        scope.rollback().await.unwrap();
        if let Some(bookings) = bookings {
            for (tenant, id) in bookings {
                let schedule = reopened
                    .schedule(tenant, "orders", DeliveryKind::Local)
                    .unwrap();
                let page = schedule.page(None, None, 2).await.unwrap();
                assert_eq!(page.total, 1);
                assert_eq!(page.jobs[0].id(), id);
                assert_eq!(page.jobs[0].message_id(), envelope.id());
                assert_eq!(page.jobs[0].group_id(), None);
                assert_eq!(
                    book(
                        &reopened,
                        tenant,
                        "orders",
                        &envelope,
                        now + TimeDelta::days(1)
                    )
                    .await,
                    id
                );
                let grouped = ScheduleFilter {
                    group_id: Some("booking/1"),
                    ..Default::default()
                };
                assert_eq!(
                    schedule
                        .change_matching(&grouped, ScheduleChange::Cancel, 1)
                        .await
                        .unwrap()
                        .changed,
                    0
                );
                let ids = [envelope.id()];
                let named = ScheduleFilter {
                    message_ids: &ids,
                    ..Default::default()
                };
                assert_eq!(
                    schedule
                        .change_matching(&named, ScheduleChange::Cancel, 1)
                        .await
                        .unwrap()
                        .changed,
                    1
                );
            }
        } else {
            let page = reopened.load_events(&stream, 0, 2).await.unwrap().unwrap();
            assert_eq!(page.events.len(), 1);
            assert_eq!(
                Codecs::default()
                    .decode::<Timeout>(&page.events[0].envelope)
                    .unwrap()
                    .0,
                42
            );
            let other = EventStream::new("south", envelope.id(), "booking.history", 1).unwrap();
            assert!(reopened.load_events(&other, 0, 2).await.unwrap().is_none());
        }
        reopened.close().await;
    }
}

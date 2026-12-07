//! Real PostgreSQL checkpoints polled by two independently owned hosts.
#![allow(clippy::unwrap_used)]

#[path = "event_relay/discovery.rs"]
mod discovery;

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, WireMessage};
use raddle_host::Host;
use raddle_messaging::event_relay::{self, Failure, Settings, Status};
use raddle_postgres::{
    Store,
    events::{EventError, EventRelay, EventStream, ExpectedRevision},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{sync::watch, time::timeout};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Order(u16);

impl WireMessage for Order {
    const NAME: &'static str = "hosted.order";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct FutureOrder(u16);

impl WireMessage for FutureOrder {
    const NAME: &'static str = Order::NAME;
    const VERSION: u32 = 2;
}

fn relay(store: &Store, stream: &EventStream, reject: bool) -> EventRelay {
    store
        .register_event_relay(
            "hosted-orders",
            stream.clone(),
            Codecs::default(),
            "notices",
            move |order: Order| {
                if reject {
                    return Err(EventError::Rejected("fixture mapping"));
                }
                Ok(order)
            },
        )
        .unwrap()
}

fn settings() -> Settings {
    Settings {
        interval: Duration::from_millis(25),
        page_timeout: Duration::from_secs(8),
        page_size: 1,
        transient_retries: 3,
    }
}

async fn wait_for(status: &mut watch::Receiver<Status>, expected: Status) {
    timeout(
        Duration::from_secs(20),
        status.wait_for(|status| *status == expected),
    )
    .await
    .unwrap()
    .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL Unix-socket fixture"]
async fn competing_hosts_resume_checkpoints_and_pause_only_the_failing_binding(pool: PgPool) {
    let store = Store::new(pool.clone());
    let id = Uuid::new_v4();
    let stream = |tenant| EventStream::new(tenant, id, "orders", 1).unwrap();
    let shared = stream("shared");
    let poison = stream("poison");
    let newer = stream("newer");
    let missing = stream("gap");
    let mut scope = store.begin().await.unwrap();
    scope
        .append_messages(&shared, ExpectedRevision::NoStream, &[Order(2), Order(3)])
        .await
        .unwrap();
    scope
        .append_messages(&poison, ExpectedRevision::NoStream, &[Order(4)])
        .await
        .unwrap();
    scope
        .append_messages(&newer, ExpectedRevision::NoStream, &[FutureOrder(5)])
        .await
        .unwrap();
    scope
        .append_messages(&missing, ExpectedRevision::NoStream, &[Order(6)])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    sqlx::query("DELETE FROM raddle_events WHERE tenant='gap' AND stream_id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE SEQUENCE fixture_insert_attempt;
         CREATE FUNCTION temporary_relay_fault() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.tenant='shared' AND NEXTVAL('fixture_insert_attempt')=1 THEN
                 RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='one transient fault';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER fixture_relay_fault BEFORE INSERT ON raddle_jobs
             FOR EACH ROW EXECUTE FUNCTION temporary_relay_fault();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut first = Host::new(Duration::from_secs(10)).unwrap();
    let mut second = Host::new(Duration::from_secs(10)).unwrap();
    let mut left = event_relay::attach(
        &mut first,
        "shared",
        relay(&store, &shared, false),
        settings(),
    )
    .unwrap();
    let mut right = event_relay::attach(
        &mut second,
        "shared-copy",
        relay(&store, &shared, false),
        settings(),
    )
    .unwrap();
    let mut rejected = event_relay::attach(
        &mut first,
        "poison",
        relay(&store, &poison, true),
        settings(),
    )
    .unwrap();
    let mut unsupported = event_relay::attach(
        &mut first,
        "newer",
        relay(&store, &newer, false),
        settings(),
    )
    .unwrap();
    let mut gap = event_relay::attach(
        &mut second,
        "gap",
        relay(&store, &missing, false),
        settings(),
    )
    .unwrap();
    let first_control = first.handle();
    let second_control = second.handle();
    let first_task = tokio::spawn(first.run());
    let second_task = tokio::spawn(second.run());
    wait_for(&mut rejected, Status::Paused(Failure::RejectedEvent)).await;
    wait_for(&mut unsupported, Status::Paused(Failure::UnsupportedEvent)).await;
    wait_for(&mut gap, Status::Paused(Failure::OrderMismatch)).await;
    wait_for(&mut left, Status::Running(2)).await;
    wait_for(&mut right, Status::Running(2)).await;
    first_control.shutdown();
    second_control.shutdown();
    first_task.await.unwrap().unwrap();
    second_task.await.unwrap().unwrap();
    assert_eq!(*left.borrow(), Status::Stopped);
    assert_eq!(*right.borrow(), Status::Stopped);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT last_value FROM fixture_insert_attempt")
            .fetch_one(&pool)
            .await
            .unwrap(),
        3,
    );
    let before: Vec<(String, i64)> =
        sqlx::query_as("SELECT tenant,count(*) FROM raddle_jobs GROUP BY tenant ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(before, [("shared".into(), 2)]);

    let mut after_repair = Host::new(Duration::from_secs(10)).unwrap();
    let mut repaired = event_relay::attach(
        &mut after_repair,
        "poison",
        relay(&store, &poison, false),
        settings(),
    )
    .unwrap();
    let mut resumed = event_relay::attach(
        &mut after_repair,
        "shared",
        relay(&store, &shared, false),
        settings(),
    )
    .unwrap();
    let control = after_repair.handle();
    let task = tokio::spawn(after_repair.run());
    wait_for(&mut repaired, Status::Running(1)).await;
    wait_for(&mut resumed, Status::Running(2)).await;
    control.shutdown();
    task.await.unwrap().unwrap();
    let after: Vec<(String, i64)> =
        sqlx::query_as("SELECT tenant,count(*) FROM raddle_jobs GROUP BY tenant ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(after, [("poison".into(), 1), ("shared".into(), 2)]);
}

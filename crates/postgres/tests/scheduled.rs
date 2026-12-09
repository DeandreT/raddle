//! Scheduled saga timeout management through the PostgreSQL store and worker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, RetryPolicy, SagaState, SagaTimeout,
    ScheduledSagaTimeoutQuery, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Order;

impl SagaState for Order {
    const NAME: &'static str = "test.order";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Return;

impl SagaState for Return {
    const NAME: &'static str = "test.return";
    const VERSION: u32 = 1;
}

async fn book<S: SagaState>(
    store: &Store,
    tenant: &str,
    key: &str,
    endpoint: &str,
    due: DateTime<Utc>,
    initial: impl FnOnce() -> S,
) {
    let mut scope = store.begin().await.unwrap();
    let mut saga = scope.saga(tenant, key, initial).await.unwrap();
    scope
        .schedule_saga_timeout(&mut saga, endpoint, due)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

fn order_page(correlation: &str, page: u32, page_size: u32) -> ScheduledSagaTimeoutQuery<'_> {
    ScheduledSagaTimeoutQuery {
        kind: Order::NAME,
        correlation,
        page,
        page_size,
    }
}

async fn persisted_order(pool: &PgPool) -> serde_json::Value {
    sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM raddle_sagas s WHERE tenant='shop' AND kind=$1 AND correlation='a'",
    )
    .bind(Order::NAME)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pages_filter_by_tenant_and_persisted_saga_before_counting_matches(pool: PgPool) {
    let store = Store::new(pool);
    // Use database precision and make tied due times independent of wall-clock
    // timing; the durable insertion sequence breaks ties.
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 600, 0).unwrap();
    book(&store, "shop", "other", "before", due, || Order).await;
    book(
        &store,
        "shop",
        "a",
        "first",
        due + TimeDelta::seconds(1),
        || Order,
    )
    .await;
    book(
        &store,
        "shop",
        "a",
        "wrong-kind",
        due + TimeDelta::seconds(2),
        || Return,
    )
    .await;
    book(
        &store,
        "neighbor",
        "a",
        "wrong-tenant",
        due + TimeDelta::seconds(3),
        || Order,
    )
    .await;
    book(
        &store,
        "shop",
        "other",
        "between",
        due + TimeDelta::seconds(4),
        || Order,
    )
    .await;
    book(
        &store,
        "shop",
        "a",
        "second",
        due + TimeDelta::seconds(5),
        || Order,
    )
    .await;
    book(
        &store,
        "shop",
        "a",
        "third",
        due + TimeDelta::seconds(5),
        || Order,
    )
    .await;
    book(
        &store,
        "shop",
        "other",
        "after",
        due + TimeDelta::seconds(7),
        || Order,
    )
    .await;

    let first = store
        .scheduled_saga_timeouts("shop", &order_page("a", 1, 2))
        .await
        .unwrap();
    let second = store
        .scheduled_saga_timeouts("shop", &order_page("a", 2, 2))
        .await
        .unwrap();
    let end = store
        .scheduled_saga_timeouts("shop", &order_page("a", 3, 2))
        .await
        .unwrap();
    assert_eq!(
        (first.total_count, second.total_count, end.total_count),
        (3, 3, 3)
    );
    assert!(end.items.is_empty());
    let matches = first.items.iter().chain(&second.items).collect::<Vec<_>>();
    let destinations = matches
        .iter()
        .map(|item| item.destination.as_str())
        .collect::<Vec<_>>();
    assert_eq!(destinations, ["first", "second", "third"]);
    assert!(
        matches.iter().all(|item| item.tenant == "shop"
            && item.kind == Order::NAME
            && item.correlation == "a")
    );
    assert_eq!(matches[0].due, due + TimeDelta::seconds(1));
    assert_eq!(matches[2].due, due + TimeDelta::seconds(5));

    let unrelated = store
        .scheduled_saga_timeouts("shop", &order_page("other", 1, 5))
        .await
        .unwrap();
    let destinations = unrelated
        .items
        .iter()
        .map(|item| item.destination.as_str())
        .collect::<Vec<_>>();
    assert_eq!(destinations, ["before", "between", "after"]);
    assert_eq!(unrelated.items[0].due, due);
    assert_eq!(unrelated.items[2].due, due + TimeDelta::seconds(7));
    let neighbor = store
        .scheduled_saga_timeouts("neighbor", &order_page("a", 1, 2))
        .await
        .unwrap();
    assert_eq!(neighbor.total_count, 1);
    assert_eq!(neighbor.items[0].destination, "wrong-tenant");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cancellation_retires_only_the_selected_unowned_wakeup(pool: PgPool) {
    let store = Store::new(pool.clone());
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 600, 0).unwrap();
    book(&store, "shop", "a", "timeouts", due, || Order).await;
    book(&store, "shop", "a", "claimed-elsewhere", due, || Order).await;
    book(&store, "shop", "other", "untouched", due, || Order).await;
    let original_saga = persisted_order(&pool).await;
    let booked = store
        .scheduled_saga_timeouts("shop", &order_page("a", 1, 10))
        .await
        .unwrap();
    assert_eq!(booked.total_count, 2);
    let target = booked.items[0].id;
    let original: Vec<u8> = sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE id=$1")
        .bind(target)
        .fetch_one(&pool)
        .await
        .unwrap();
    let original = Envelope::from_slice(&original, Default::default()).unwrap();
    let already_owned = store
        .claim_for(
            DeliveryKind::Local,
            "claimed-elsewhere",
            1,
            Duration::from_secs(30),
            due,
        )
        .await
        .unwrap();
    assert_eq!(already_owned[0].id(), booked.items[1].id);
    assert!(
        !store
            .cancel_scheduled_saga_timeout("shop", already_owned[0].id(), "operator", "not mine")
            .await
            .unwrap()
    );
    assert!(
        !store
            .cancel_scheduled_saga_timeout("neighbor", target, "operator", "wrong tenant")
            .await
            .unwrap()
    );
    assert!(
        store
            .cancel_scheduled_saga_timeout("shop", target, "operator", "retire one wakeup")
            .await
            .unwrap()
    );
    assert!(
        !store
            .cancel_scheduled_saga_timeout("shop", target, "operator", "repeat")
            .await
            .unwrap()
    );
    let remaining = store
        .scheduled_saga_timeouts("shop", &order_page("a", 1, 10))
        .await
        .unwrap();
    assert_eq!(remaining.total_count, 0);
    let untouched = store
        .scheduled_saga_timeouts("shop", &order_page("other", 1, 10))
        .await
        .unwrap();
    assert_eq!(untouched.total_count, 1);
    assert_eq!(untouched.items[0].destination, "untouched");
    assert_eq!(persisted_order(&pool).await, original_saga);
    assert_eq!(
        store
            .inspect("shop", already_owned[0].id())
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );

    let mut scope = store.begin().await.unwrap();
    let redelivery = scope
        .stage(
            "raddle.sagas",
            "shop",
            &original,
            &[Delivery::new(DeliveryKind::Local, "timeouts", due)],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(redelivery, [target]);
    assert_eq!(
        store.inspect("shop", target).await.unwrap().unwrap().status,
        JobStatus::Discarded
    );
    let audit: Vec<(String, String)> =
        sqlx::query_as("SELECT actor,reason FROM raddle_discard_audit WHERE job_id=$1")
            .bind(target)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(audit, [("operator".into(), "retire one wakeup".into())]);

    // Ask the ordinary due-claim path at the original booking time without
    // sleeping or rewriting the canceled row's clock/state.
    let due_claims = store
        .claim_for(
            DeliveryKind::Local,
            "timeouts",
            10,
            Duration::from_secs(30),
            due,
        )
        .await
        .unwrap();
    assert!(due_claims.is_empty());

    let healthy_due = Utc::now() - TimeDelta::seconds(1);
    book(&store, "neighbor", "a", "timeouts", healthy_due, || Order).await;
    sqlx::query("CREATE TABLE handled_timeouts(tenant text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<SagaTimeout, _>("timeouts", Codecs::default(), |timeout, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().unwrap().to_owned();
                let saga = scope
                    .saga(&tenant, &timeout.correlation, || Order)
                    .await
                    .unwrap();
                assert!(saga.accepts_timeout(&timeout, Utc::now()));
                sqlx::query("INSERT INTO handled_timeouts(tenant) VALUES($1)")
                    .bind(tenant)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    let tenants: Vec<String> = sqlx::query_scalar("SELECT tenant FROM handled_timeouts")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(tenants, ["neighbor"]);
}

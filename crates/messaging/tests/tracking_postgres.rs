//! Tracks delayed work across real PostgreSQL claim and commit boundaries.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{LocalOnlyFlush, ScopedHandler};
use raddle_messaging::tracking::{ActivityKind, WaitError};
use raddle_messaging::{BoxFuture, BusBuilder, DurableEndpoint, MessageContext};
use raddle_postgres::{Delivery, DeliveryKind, FailureDisposition, JobStatus, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

const TENANT: &str = "track-tenant";
const DESTINATION: &str = "tracked-deliveries";
const RETRY_DESTINATION: &str = "tracked-retries";

#[derive(Serialize, Deserialize)]
struct Item {
    succeeds: bool,
}

impl WireMessage for Item {
    const NAME: &'static str = "test.tracked.delivery";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct IncompatibleItem {
    succeeds: String,
}

impl WireMessage for IncompatibleItem {
    const NAME: &'static str = Item::NAME;
    const VERSION: u32 = Item::VERSION;
}

#[derive(Default)]
struct Handler {
    written: Notify,
    finish: Notify,
}

impl ScopedHandler<Item> for Handler {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        item: &'a Item,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Self::Error>> {
        Box::pin(async move {
            sqlx::query("INSERT INTO processed_items (id) VALUES ($1)")
                .bind(context.envelope().id())
                .execute(scope.connection())
                .await?;
            if !item.succeeds {
                return Err(sqlx::Error::Protocol("fixture disposition".into()));
            }
            self.written.notify_one();
            self.finish.notified().await;
            Ok(HandlerOutput::reply(()))
        })
    }
}

async fn stage(
    store: &Store,
    envelope: &Envelope,
    destination: &str,
    available_at: DateTime<Utc>,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            TENANT,
            envelope,
            &[Delivery::new(
                DeliveryKind::Local,
                destination,
                available_at,
            )],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids[0]
}

async fn committed_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM processed_items")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn tracked_durable_wait_observes_commit_and_rejection_but_not_retry(pool: PgPool) {
    sqlx::query("CREATE TABLE processed_items (id UUID PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let bus = BusBuilder::new(RuntimeBuilder::default().build()).build();
    let handler = Arc::new(Handler::default());
    let mut endpoint =
        DurableEndpoint::new(store.clone(), DESTINATION, 1, Default::default()).unwrap();
    endpoint.message_bus(bus.clone());
    endpoint
        .handle_with_policy::<Item, _, _>(
            Arc::clone(&handler),
            Arc::new(LocalOnlyFlush),
            Duration::from_secs(10),
            |_| FailureDisposition::Reject,
        )
        .unwrap();
    let mut retrying =
        DurableEndpoint::new(store.clone(), RETRY_DESTINATION, 1, Default::default()).unwrap();
    retrying.message_bus(bus.clone());
    retrying
        .handle::<Item, _>(Arc::clone(&handler), Arc::new(LocalOnlyFlush))
        .unwrap();

    let session = bus.track_activity().unwrap();
    let correlation = Uuid::new_v4();
    let causation = Uuid::new_v4();
    let delayed = Envelope::encode(&Item { succeeds: true })
        .unwrap()
        .correlated(correlation, causation)
        .unwrap();
    let due = Utc::now() + chrono::Duration::seconds(3);
    let delivery = stage(&store, &delayed, DESTINATION, due).await;
    let short = Duration::from_millis(20);
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    assert!(matches!(
        session.wait_for_message::<Item>(short).await,
        Err(WaitError::TimedOut { .. })
    ));
    assert!(session.history().records.is_empty());
    tokio::time::sleep((due - Utc::now()).to_std().unwrap_or_default()).await;

    let (claims, ()) = tokio::join!(endpoint.run_once(), async {
        tokio::time::timeout(Duration::from_secs(5), handler.written.notified())
            .await
            .unwrap();
        assert_eq!(committed_count(&pool).await, 0);
        assert!(matches!(
            session.wait_for_message::<Item>(short).await,
            Err(WaitError::TimedOut { .. })
        ));
        let history = session.history();
        assert_eq!(history.records.len(), 1);
        assert_eq!(history.records[0].kind, ActivityKind::Received);
        assert_eq!(history.records[0].delivery_id, Some(delivery));
        handler.finish.notify_one();
    });
    assert_eq!(claims.unwrap(), 1);
    let success = session.wait_for_message::<Item>(short).await.unwrap();
    assert_eq!(success.kind, ActivityKind::Succeeded);
    assert_eq!(success.message_id, delayed.id());
    assert_eq!(success.delivery_id, Some(delivery));
    assert_eq!(success.correlation_id, Some(correlation));
    assert_eq!(success.causation_id, Some(causation));
    assert_eq!(
        store
            .inspect(TENANT, delivery)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(committed_count(&pool).await, 1);
    drop(session);

    let session = bus.track_activity().unwrap();
    let incompatible = Envelope::encode(&IncompatibleItem {
        succeeds: "not-a-bool".into(),
    })
    .unwrap();
    let incompatible_delivery = stage(&store, &incompatible, DESTINATION, Utc::now()).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(
        store
            .inspect(TENANT, incompatible_delivery)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    assert!(session.history().records.is_empty());

    let retry = Envelope::encode(&Item { succeeds: false }).unwrap();
    let retry_delivery = stage(&store, &retry, RETRY_DESTINATION, Utc::now()).await;
    assert_eq!(retrying.run_once().await.unwrap(), 1);
    assert_eq!(
        store
            .inspect(TENANT, retry_delivery)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    assert!(matches!(
        session.wait_for_message::<Item>(short).await,
        Err(WaitError::TimedOut { .. })
    ));
    assert_eq!(session.history().records.len(), 1);

    let rejected = Envelope::encode(&Item { succeeds: false }).unwrap();
    let rejected_delivery = stage(&store, &rejected, DESTINATION, Utc::now()).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    let failure = session.wait_for_message::<Item>(short).await.unwrap();
    assert_eq!(failure.kind, ActivityKind::Failed);
    assert_eq!(failure.message_id, rejected.id());
    assert_eq!(failure.delivery_id, Some(rejected_delivery));
    assert_eq!(
        store
            .inspect(TENANT, rejected_delivery)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    assert_eq!(committed_count(&pool).await, 1);
}

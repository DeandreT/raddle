//! Request-scoped SQL work and real RabbitMQ confirms with no managed listeners.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{TimeDelta, Utc};
use lapin::options::QueueDeleteOptions;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, HostHandle, RuntimeMode};
use raddle_messaging::effects::{Effect, HandlerOutput};
use raddle_messaging::scoped::{Failure, HandleFuture, Phase, PostCommitError, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, MessageBus, MessageContext, TrustedOrigin,
};
use raddle_postgres::{
    DurabilityPass, DurabilityStore, HandlerFailure, JobStatus, RetryPolicy, Scope, Store,
};
use raddle_rabbitmq::{Connection, Publisher, Queue, Receiver, Route, Topology};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const TENANT: &str = "fixture";
const LOCAL: &str = "inbox";
const REMOTE: &str = "broker";

#[derive(Serialize, Deserialize)]
struct Order(i32);
impl WireMessage for Order {
    const NAME: &'static str = "test.serverless-outbox-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("fixture handler error")]
struct TestError;

struct Handler;
impl ScopedHandler<Order> for Handler {
    type Resources = ();
    type Reply = i32;
    type Error = TestError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        order: &'a Order,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, i32, (), TestError> {
        Box::pin(async move {
            sqlx::query("INSERT INTO roots VALUES ($1)")
                .bind(order.0)
                .execute(scope.connection())
                .await
                .map_err(|_| TestError)?;
            let outgoing = context.bus().unwrap().intent(order, context, true).unwrap();
            let mut output = HandlerOutput::reply(order.0);
            output.effects.push(Effect::Outgoing(outgoing)).unwrap();
            Ok(output)
        })
    }

    fn phase<'a>(
        &'a self,
        phase: Phase,
        order: &'a Order,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async move {
            if matches!(phase, Phase::After) && order.0 == 2 {
                return Err(TestError);
            }
            Ok(())
        })
    }
}

struct CheckedPublisher {
    transport: Publisher,
    pool: PgPool,
}
impl Transport for CheckedPublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_scoped(destination, None, envelope).await
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        assert_eq!(tenant, Some(TENANT));
        let value = envelope.decode::<Order>().unwrap().0;
        if [1, 2, 3].contains(&value) {
            let root: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM roots WHERE id=$1)")
                .bind(value)
                .fetch_one(&self.pool)
                .await
                .unwrap();
            assert!(root, "broker send started before the root committed");
        }
        self.transport
            .publish_scoped(destination, tenant, envelope)
            .await
    }
}

async fn bus(
    handle: &HostHandle,
    pool: &PgPool,
    connection: &Connection,
    queue: &str,
) -> MessageBus {
    let transport = connection
        .publisher([Route {
            alias: REMOTE.into(),
            exchange: String::new(),
            routing_key: queue.into(),
        }])
        .await
        .unwrap();
    let mut builder = BusBuilder::serverless_with_outbox(
        RuntimeBuilder::default().build(),
        handle,
        Store::new(pool.clone()),
        RetryPolicy::default(),
    )
    .unwrap();
    builder.serverless_local(LOCAL).unwrap();
    builder
        .remote(
            REMOTE,
            CheckedPublisher {
                transport,
                pool: pool.clone(),
            },
        )
        .unwrap();
    builder.route::<Order>(LOCAL).unwrap();
    builder.route::<Order>(REMOTE).unwrap();
    builder.build()
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated(TENANT, "http", None).unwrap()
}

fn request(value: i32) -> MessageContext {
    MessageContext::new(
        origin(),
        Envelope::encode(&Order(value)).unwrap(),
        Utc::now(),
    )
}

async fn consume(receiver: &mut Receiver) -> (i32, Uuid) {
    let mut delivery = receiver.receive(WAIT).await.unwrap().unwrap();
    let envelope = delivery.decode().unwrap();
    let value = envelope.decode::<Order>().unwrap().0;
    delivery.complete().await.unwrap();
    (value, envelope.id())
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and RabbitMQ"]
async fn confirmed_request_effects_and_explicit_recovery_use_the_same_store_and_routes(
    pool: PgPool,
) {
    for table in [
        "CREATE TABLE roots (id integer PRIMARY KEY)",
        "CREATE TABLE inbox_done (id integer PRIMARY KEY)",
    ] {
        sqlx::query(table).execute(&pool).await.unwrap();
    }
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let queue = format!("raddle-serverless-{}", uuid::Uuid::new_v4());
    let broker = Connection::connect(&uri).await.unwrap();
    let sending = Connection::connect(&uri).await.unwrap();
    broker
        .declare_topology(
            &Topology::new(
                [],
                [Queue {
                    name: queue.clone(),
                    durable: true,
                }],
                [],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, WAIT).unwrap();
    let handle = host.handle();
    let store = Store::new(pool.clone());
    let plain = Host::with_mode(RuntimeMode::Serverless, WAIT).unwrap();
    assert!(matches!(
        BusBuilder::serverless_with_outbox(
            RuntimeBuilder::default().build(),
            &plain.handle(),
            store.clone(),
            RetryPolicy::default(),
        ),
        Err(BusError::Invalid(_))
    ));
    let sending_bus = bus(&handle, &pool, &sending, &queue).await;
    let earlier_due = sending_bus
        .schedule(&Order(7), origin(), Utc::now())
        .await
        .unwrap();
    assert_eq!((earlier_due.jobs.len(), earlier_due.remote.len()), (2, 1));

    let result = sending_bus
        .execute_serverless(Arc::new(Handler), request(1))
        .await
        .unwrap();
    assert_eq!(result.reply, 1);
    assert_eq!(result.post_commit, Ok(()));
    assert_eq!(result.receipt.jobs.len(), 2);
    assert_eq!(result.receipt.remote.len(), 1);
    let first_remote = result.receipt.remote[0].0;
    let confirmed = store.inspect(TENANT, first_remote).await.unwrap().unwrap();
    assert_eq!(
        (confirmed.status, confirmed.attempts),
        (JobStatus::Completed, 1)
    );
    assert!(matches!(
        sending_bus
            .execute_serverless(Arc::new(Handler), request(2))
            .await,
        Err(Failure::Handler(TestError))
    ));
    sending_bus
        .send_to(REMOTE, &Order(4), origin())
        .await
        .unwrap();
    let mut receiver = broker.receiver(&queue, 1).await.unwrap();
    assert_eq!(consume(&mut receiver).await, (1, confirmed.message_id));
    assert_eq!(consume(&mut receiver).await.0, 4);
    assert!(
        receiver
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    for job in &earlier_due.jobs {
        let untouched = store.inspect(TENANT, *job).await.unwrap().unwrap();
        assert_eq!(
            (untouched.status, untouched.attempts),
            (JobStatus::Ready, 0)
        );
    }

    sending.close().await.unwrap();
    let failed_send = sending_bus
        .execute_serverless(Arc::new(Handler), request(3))
        .await
        .unwrap();
    assert_eq!(failed_send.reply, 3);
    assert_eq!(failed_send.post_commit, Err(PostCommitError::Flush));
    let failed_id = failed_send.receipt.remote[0].0;
    let pending = store.inspect(TENANT, failed_id).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 1));
    let handled: i64 = sqlx::query_scalar("SELECT count(*) FROM inbox_done")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(handled, 0);
    assert!(handle.snapshot().services.is_empty());

    let recovery_bus = bus(&handle, &pool, &broker, &queue).await;
    let due = recovery_bus
        .schedule(&Order(5), origin(), Utc::now())
        .await
        .unwrap();
    let future = recovery_bus
        .schedule(&Order(6), origin(), Utc::now() + TimeDelta::hours(1))
        .await
        .unwrap();
    assert_eq!((due.jobs.len(), due.remote.len()), (2, 1));
    assert_eq!((future.jobs.len(), future.remote.len()), (2, 1));
    assert!(
        receiver
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    let mut pass = DurabilityPass::new(
        store.clone(),
        recovery_bus.outbox_transport(),
        RetryPolicy::default(),
    );
    pass.inbox()
        .handle::<Order, _>(LOCAL, Codecs::default(), |order, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO inbox_done VALUES($1)")
                    .bind(order.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    // Only this fixture row is re-aged; failure and ordinary expiry use real database clocks.
    sqlx::query(
        "UPDATE raddle_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(failed_id)
    .execute(&pool)
    .await
    .unwrap();
    let stores = [DurabilityStore {
        name: "primary",
        pass: &pass,
        retention: None,
        extensions: &[],
    }];
    assert!(
        !handle
            .run_durability_pass(&stores, 16, WAIT)
            .await
            .unwrap()
            .has_more_work()
    );
    let recovered = store.inspect(TENANT, failed_id).await.unwrap().unwrap();
    assert_eq!(
        (recovered.status, recovered.attempts),
        (JobStatus::Completed, 2)
    );
    assert_eq!(recovered.message_id, pending.message_id);
    for (table, expected) in [("roots", &[1, 3][..]), ("inbox_done", &[1, 3, 5, 7][..])] {
        let committed: Vec<i32> =
            sqlx::query_scalar(&format!("SELECT id FROM {table} ORDER BY id"))
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(committed, expected);
    }
    let mut broker_orders = [
        consume(&mut receiver).await,
        consume(&mut receiver).await,
        consume(&mut receiver).await,
    ];
    broker_orders.sort_unstable_by_key(|(order, _)| *order);
    assert_eq!(broker_orders.map(|(order, _)| order), [3, 5, 7]);
    assert_eq!(broker_orders[0].1, pending.message_id);
    for job in due.jobs.into_iter().chain(earlier_due.jobs) {
        assert_eq!(
            store.inspect(TENANT, job).await.unwrap().unwrap().status,
            JobStatus::Completed
        );
    }
    for job in future.jobs {
        let waiting = store.inspect(TENANT, job).await.unwrap().unwrap();
        assert_eq!((waiting.status, waiting.attempts), (JobStatus::Ready, 0));
    }
    assert!(
        receiver
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    receiver.close().await.unwrap();
    let raw = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let channel = raw.create_channel().await.unwrap();
    channel
        .queue_delete(queue.into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    channel.close(200, "fixture complete".into()).await.unwrap();
    raw.close(200, "fixture complete".into()).await.unwrap();
    broker.close().await.unwrap();
    eprintln!(
        "confirmed RabbitMQ sends after SQL commit, verified rollback, recovered the failed send, and ran due local and remote bookings while retaining future bookings"
    );
}

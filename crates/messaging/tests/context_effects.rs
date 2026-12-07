//! Trusted metadata boundaries and explicit typed return wrappers.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::{sync::Arc, time::Duration};

use chrono::{TimeZone, Utc};
use futures_util::stream;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_host::Host;
use raddle_messaging::effects::{Effect, EffectError, EffectIter, Effects, HandlerOutput};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, Cancellation, HeaderError, LocalQueue, MessageContext,
    QueueMode, QueueSettings, TrustedOrigin,
    scoped::{Failure, HandleFuture, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{DeliveryKind, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Input;
impl WireMessage for Input {
    const NAME: &'static str = "test.context";
    const VERSION: u32 = 1;
}

fn context() -> MessageContext {
    let envelope = Envelope::encode(&Input)
        .unwrap()
        .with_header("tenant".into(), "attacker".into())
        .unwrap()
        .with_header("x-count".into(), "42".into())
        .unwrap()
        .with_header("x-bad".into(), "not-a-number".into())
        .unwrap()
        .with_header("authorization".into(), "not-trusted".into())
        .unwrap();
    MessageContext::new(
        TrustedOrigin::authenticated("tenant-a", "source-a", Some("alice".into())).unwrap(),
        envelope,
        Utc.timestamp_opt(1234, 0).unwrap(),
    )
}

#[test]
fn trusted_context_header_bindings_and_child_metadata_do_not_upgrade_untrusted_identity() {
    let context = context();
    assert_eq!(context.origin().tenant(), "tenant-a");
    assert_eq!(context.origin().source(), "source-a");
    assert_eq!(context.origin().username(), Some("alice"));
    assert_eq!(context.now(), Utc.timestamp_opt(1234, 0).unwrap());
    assert_eq!(context.header::<usize>("x-count"), Ok(42));
    assert_eq!(context.header::<usize>("x-bad"), Err(HeaderError::Invalid));
    assert_eq!(context.header::<usize>("absent"), Err(HeaderError::Missing));
    let outgoing = Envelope::encode(&Input)
        .unwrap()
        .with_header("x-count".into(), "99".into())
        .unwrap();
    let outgoing = context
        .outgoing(outgoing, &BTreeSet::from(["x-count".into()]))
        .unwrap();
    assert_eq!(
        outgoing.headers().get("x-count").map(String::as_str),
        Some("99")
    );
    assert!(!outgoing.headers().contains_key("tenant"));
    assert!(!outgoing.headers().contains_key("authorization"));
    assert_eq!(outgoing.correlation_id(), Some(context.correlation_id()));
    assert_eq!(outgoing.causation_id(), Some(context.envelope().id()));
}

#[tokio::test]
async fn message_cancellation_is_independent_but_host_shutdown_reaches_every_child() {
    let host = Cancellation::new();
    let first = host.child();
    let second = host.child();
    first.cancel();
    first.cancelled().await;
    assert!(!host.is_cancelled());
    assert!(!second.is_cancelled());
    host.cancel();
    second.cancelled().await;
    assert!(second.is_cancelled());
}

#[tokio::test]
async fn explicit_optional_tuple_iterable_and_stream_return_shapes_are_bounded_and_cancellable() {
    let _: Effects<()> = Effects::returned((
        Some(Effect::Nothing),
        None::<Effect<()>>,
        vec![Effect::Nothing],
    ))
    .unwrap();
    let _: Effects<()> = Effects::returned(EffectIter((0..256).map(|_| Effect::Nothing))).unwrap();
    assert!(matches!(
        Effects::<()>::returned(EffectIter((0..257).map(|_| Effect::Nothing))),
        Err(EffectError::Capacity)
    ));
    let context = context();
    let _: Effects<()> = Effects::from_stream(stream::iter([Ok(Effect::Nothing)]), &context)
        .await
        .unwrap();
    let _: Effects<()> = Effects::from_stream(stream::empty(), &context)
        .await
        .unwrap();
    assert!(matches!(
        Effects::<()>::from_stream(stream::iter([Err(EffectError::Failed("source"))]), &context)
            .await,
        Err(EffectError::Failed("source"))
    ));
    context.cancellation().cancel();
    assert!(matches!(
        Effects::<()>::from_stream(stream::pending(), &context).await,
        Err(EffectError::Cancelled)
    ));
}

#[derive(Deserialize, Serialize)]
struct Reminder(u32);

impl WireMessage for Reminder {
    const NAME: &'static str = "test.reminder";
    const VERSION: u32 = 1;
}

struct Plan(MessageContext);

impl Request for Plan {
    type Reply = HandlerOutput<&'static str, ()>;
    type Error = BusError;
}

struct NoNetwork;

impl Transport for NoNetwork {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("intent inspection must not publish");
    }
}

#[tokio::test]
async fn caller_inspects_handler_reply_immediate_fanout_and_delayed_intent_without_io() {
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.remote("orders", NoNetwork).unwrap();
    bus.remote("audit", NoNetwork).unwrap();
    bus.route::<Input>("orders").unwrap();
    bus.route::<Input>("audit").unwrap();
    bus.route::<Reminder>("orders").unwrap();
    let bus = bus.build();
    let context = context();
    let correlation = context.correlation_id();
    let causation = context.envelope().id();
    let now = context.now();
    let due = now + chrono::Duration::minutes(5);
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |Plan(context)| {
            let bus = bus.clone();
            async move {
                let immediate = bus.intent(&Input, &context, true)?;
                let reminder = bus
                    .intent(&Reminder(23), &context, true)?
                    .with_available_at(due);
                Ok(HandlerOutput {
                    reply: "accepted",
                    effects: Effects::returned((
                        Effect::Outgoing(immediate),
                        Effect::inline(|_, _, _| panic!("inspection must not execute effects")),
                        Effect::Outgoing(reminder),
                    ))
                    .unwrap(),
                })
            }
        })
        .unwrap();
    let result = runtime.build().invoke(Plan(context)).await.unwrap();
    assert_eq!(result.reply, "accepted");
    let intents: Vec<_> = result.effects.outgoing().collect();
    assert_eq!(intents.len(), 2);
    for intent in &intents {
        assert_eq!(intent.envelope.correlation_id(), Some(correlation));
        assert_eq!(intent.envelope.causation_id(), Some(causation));
    }
    assert_eq!(intents[0].envelope.contract(), Input::NAME);
    assert_eq!(
        intents[0]
            .deliveries
            .iter()
            .map(|d| d.destination.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["orders", "audit"])
    );
    assert!(
        intents[0]
            .deliveries
            .iter()
            .all(|d| d.available_at == now && d.kind == DeliveryKind::Remote)
    );
    assert_eq!(intents[1].envelope.decode::<Reminder>().unwrap().0, 23);
    assert_eq!(intents[1].deliveries.len(), 1);
    assert_eq!(intents[1].deliveries[0].destination, "orders");
    assert_eq!(intents[1].deliveries[0].available_at, due);
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum ReturnShape {
    Mixed,
    Stream,
    BrokenStream,
    TooMany,
}

impl WireMessage for ReturnShape {
    const NAME: &'static str = "fixture.return-shape";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Notification(i32);

impl WireMessage for Notification {
    const NAME: &'static str = "fixture.return-notification";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
enum ReturnError {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Bus(#[from] BusError),
    #[error(transparent)]
    Shape(#[from] EffectError),
}

fn record(position: i32) -> Effect<()> {
    Effect::inline(move |_, scope, _| {
        Box::pin(async move {
            sqlx::query("INSERT INTO inline_returns(position) VALUES($1)")
                .bind(position)
                .execute(scope.connection())
                .await
                .map_err(raddle_postgres::Error::from)?;
            Ok(())
        })
    })
}

struct Returns;

impl ScopedHandler<ReturnShape> for Returns {
    type Resources = ();
    type Reply = Notification;
    type Error = ReturnError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), ReturnError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        shape: &'a ReturnShape,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, Notification, (), ReturnError> {
        Box::pin(async move {
            sqlx::query("INSERT INTO return_roots VALUES($1)")
                .bind(context.envelope().id())
                .execute(scope.connection())
                .await?;
            let effects = match shape {
                ReturnShape::Mixed => Effects::returned((
                    record(1),
                    (Some(record(2)), None::<Effect<()>>),
                    (
                        vec![Effect::Outgoing(context.returned(&Notification(3), true)?)],
                        EffectIter([record(4)]),
                    ),
                ))?,
                ReturnShape::Stream => {
                    let collected = stream::unfold(5, |next| async move {
                        tokio::task::yield_now().await;
                        (next < 7).then(|| (Ok(record(next)), next + 1))
                    });
                    let child = Effect::Outgoing(context.returned(&Notification(7), true)?);
                    use futures_util::StreamExt;
                    Effects::from_stream(collected.chain(stream::iter([Ok(child)])), context)
                        .await?
                }
                ReturnShape::BrokenStream => {
                    let collected =
                        stream::iter([Ok(record(8)), Err(EffectError::Failed("source"))]);
                    Effects::from_stream(collected, context).await?
                }
                ReturnShape::TooMany => Effects::returned(EffectIter((0..257).map(record)))?,
            };
            Ok(HandlerOutput {
                reply: Notification(99),
                effects,
            })
        })
    }
}

fn return_context(shape: ReturnShape) -> MessageContext {
    MessageContext::new(
        TrustedOrigin::authenticated("tenant-a", "fixture", None).unwrap(),
        Envelope::encode(&shape)
            .unwrap()
            .with_header("x-count".into(), "42".into())
            .unwrap()
            .with_header("tenant".into(), "untrusted".into())
            .unwrap(),
        Utc::now(),
    )
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn managed_returns_interpret_effect_shapes_without_publishing_the_typed_reply(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE return_roots(id uuid PRIMARY KEY);
         CREATE TABLE inline_returns(sequence bigserial PRIMARY KEY, position integer NOT NULL);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.propagate_header("x-count").unwrap();
    let store = Store::new(pool.clone());
    builder.durable("notifications", store.clone()).unwrap();
    builder.route::<Notification>("notifications").unwrap();
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    };
    let (endpoint, runner) = LocalQueue::new(settings).unwrap();
    let (invocations, invocation_runner) = LocalQueue::new(settings).unwrap();
    builder.local("returns", endpoint).unwrap();
    builder.execution_queue(invocations).unwrap();
    let registered = builder
        .scoped::<ReturnShape, _>(
            "returns",
            Arc::new(Returns),
            store,
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let bus = builder.build();
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    runner.attach(&mut host, "returns").unwrap();
    invocation_runner.attach(&mut host, "invocation").unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    let mut roots = Vec::new();
    for shape in [ReturnShape::Mixed, ReturnShape::Stream] {
        let context = return_context(shape);
        roots.push(context.envelope().id());
        let committed = bus.invoke_scoped(&registered, context).await.unwrap();
        assert_eq!(committed.reply.0, 99);
        assert_eq!(committed.receipt.jobs.len(), 1);
        committed.post_commit.unwrap();
    }
    let broken = bus
        .invoke_scoped(&registered, return_context(ReturnShape::BrokenStream))
        .await;
    assert!(matches!(
        broken,
        Err(Failure::Handler(ReturnError::Shape(EffectError::Failed(
            "source"
        ))))
    ));
    let over_budget = bus
        .invoke_scoped(&registered, return_context(ReturnShape::TooMany))
        .await;
    assert!(matches!(
        over_budget,
        Err(Failure::Handler(ReturnError::Shape(EffectError::Capacity)))
    ));
    stop.shutdown();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let positions: Vec<i32> =
        sqlx::query_scalar("SELECT position FROM inline_returns ORDER BY sequence")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(positions, [1, 2, 4, 5, 6]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM return_roots")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
    let jobs: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT tenant,envelope FROM raddle_jobs WHERE destination='notifications' ORDER BY sequence",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(jobs.len(), 2);
    for ((tenant, bytes), (number, root)) in jobs.into_iter().zip([3, 7].into_iter().zip(roots)) {
        let envelope = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(tenant, "tenant-a");
        assert_eq!(envelope.decode::<Notification>().unwrap().0, number);
        assert_eq!(envelope.causation_id(), Some(root));
        assert_eq!(
            envelope.headers().get("x-count").map(String::as_str),
            Some("42")
        );
        assert!(!envelope.headers().contains_key("tenant"));
    }
}

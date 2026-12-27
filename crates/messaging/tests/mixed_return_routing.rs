//! One scoped return across a routed cascade, explicit endpoints and broker topic bindings.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{
    RuntimeBuilder,
    routing::EndpointAlias,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, LocalQueue, MessageContext, QueueMode, QueueSettings,
    TrustedOrigin,
    effects::{Effect, EffectError, Effects, HandlerOutput},
    scoped::{LocalOnlyFlush, PostCommitError, ScopedHandler},
};
use raddle_postgres::{OutboxWorker, RetryPolicy, Scope, Store};
use raddle_rabbitmq::{
    Binding, Connection, Exchange, ExchangeKind, ManagedResource, Queue, Route, Topology,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Work;
impl WireMessage for Work {
    const NAME: &'static str = "test.mixed-return-work";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Answer(u32);
impl WireMessage for Answer {
    const NAME: &'static str = "test.mixed-return-answer";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Notice(u32);
impl WireMessage for Notice {
    const NAME: &'static str = "test.mixed-return-notice";
    const VERSION: u32 = 1;
}

struct Handler {
    direct: EndpointAlias,
    topic: EndpointAlias,
    deferred: EndpointAlias,
}

impl ScopedHandler<Work> for Handler {
    type Resources = ();
    type Reply = Answer;
    type Error = EffectError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Work,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<Answer, ()>, Self::Error>> {
        Box::pin(async move {
            let unknown = EndpointAlias::try_new("unconfigured").unwrap();
            assert!(matches!(
                context.returned_to(&unknown, &Notice(0)),
                Err(BusError::NoRoute)
            ));
            let refused = EndpointAlias::try_new("refused").unwrap();
            assert!(matches!(
                context.returned_to(&refused, &Notice(0)),
                Err(BusError::Transport(TransportError::Rejected))
            ));
            let bad_route = |_| EffectError::Failed("unavailable return route");
            let ordinary = context.returned(&Notice(1), true).map_err(bad_route)?;
            let direct = context
                .returned_to(&self.direct, &Notice(2))
                .map_err(bad_route)?;
            let topic = context
                .returned_to(&self.topic, &Notice(3))
                .map_err(bad_route)?;
            let deferred = context
                .returned_to(&self.deferred, &Notice(4))
                .map_err(bad_route)?
                .with_available_at(context.now() + TimeDelta::seconds(6));
            Ok(HandlerOutput {
                reply: Answer(12),
                effects: Effects::returned(Vec::from(
                    [ordinary, direct, topic, deferred].map(Effect::Outgoing),
                ))?,
            })
        })
    }
}

struct NoDirectSend;
impl Transport for NoDirectSend {
    fn preflight_publish(&self, alias: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if alias == "refused" || tenant != Some("tenant") {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("scoped effects use the confirmed outbox");
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and RabbitMQ"]
async fn scoped_return_replies_only_to_caller_and_confirms_named_topic_and_due_cascades(
    pool: PgPool,
) {
    let rabbit = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap()
        .with_identifier_prefix(&format!("returns-{}", Uuid::new_v4().simple()))
        .unwrap();
    let queues = [
        "ordinary",
        "direct",
        "topic",
        "deferred",
        "answers",
        "nonmatching",
    ];
    let topology = Topology::new(
        [Exchange {
            name: "return-topics".into(),
            kind: ExchangeKind::Topic,
            durable: true,
        }],
        queues.map(|name| Queue {
            name: name.into(),
            durable: true,
        }),
        [("topic", "work.#"), ("nonmatching", "audit.#")].map(|(queue, key)| Binding {
            queue: queue.into(),
            exchange: "return-topics".into(),
            routing_key: key.into(),
        }),
    )
    .unwrap();
    rabbit.declare_topology(&topology).await.unwrap();
    let routes = [
        ("ordinary", "", "ordinary"),
        ("direct", "", "direct"),
        ("topic", "return-topics", "work.created"),
        ("deferred", "", "deferred"),
        ("answers", "", "answers"),
    ];
    let publisher = rabbit
        .publisher(routes.map(|(alias, exchange, routing_key)| Route {
            alias: alias.into(),
            exchange: exchange.into(),
            routing_key: routing_key.into(),
        }))
        .await
        .unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    runner.attach(&mut host, "work").unwrap();
    let stop = host.handle();
    let joined = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    for (alias, _, _) in routes {
        builder.remote(alias, NoDirectSend).unwrap();
    }
    builder.remote("refused", NoDirectSend).unwrap();
    builder.route::<Notice>("ordinary").unwrap();
    builder.route::<Answer>("answers").unwrap();
    let bus = builder.build();
    let handler = Arc::new(Handler {
        direct: EndpointAlias::try_new("direct").unwrap(),
        topic: EndpointAlias::try_new("topic").unwrap(),
        deferred: EndpointAlias::try_new("deferred").unwrap(),
    });
    let store = Store::new(pool.clone());
    let parent = Envelope::encode(&Work).unwrap();
    let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let due = now + TimeDelta::seconds(6);
    let caller = TrustedOrigin::authenticated("tenant", "caller", None).unwrap();
    let result = bus
        .execute::<Work, _>(
            handler,
            MessageContext::new(caller, parent.clone(), now),
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
        .await
        .unwrap();
    assert_eq!(result.reply, Answer(12));
    assert_eq!(result.receipt.jobs.len(), 4);
    assert!(matches!(result.post_commit, Err(PostCommitError::Flush)));
    let jobs: Vec<(String, String, DateTime<Utc>)> = sqlx::query_as(
        "SELECT destination, tenant, available_at FROM raddle_jobs ORDER BY destination",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        jobs,
        [
            ("deferred".into(), "tenant".into(), due),
            ("direct".into(), "tenant".into(), now),
            ("ordinary".into(), "tenant".into(), now),
            ("topic".into(), "tenant".into(), now)
        ]
    );

    let outbox = OutboxWorker::new(store, publisher, RetryPolicy::default());
    assert_eq!(outbox.run_once_for("deferred", 1).await.unwrap(), 0);
    for (name, number) in [("ordinary", 1), ("direct", 2), ("topic", 3)] {
        assert_eq!(outbox.run_once_for(name, 1).await.unwrap(), 1);
        check_message(&rabbit, &parent, name, number).await;
    }
    tokio::time::sleep((due - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(50))
        .await;
    assert_eq!(outbox.run_once_for("deferred", 1).await.unwrap(), 1);
    check_message(&rabbit, &parent, "deferred", 4).await;
    for name in ["answers", "nonmatching", "ordinary"] {
        let mut receiver = rabbit.receiver(name, 1).await.unwrap();
        assert!(
            receiver
                .receive(Duration::from_millis(100))
                .await
                .unwrap()
                .is_none()
        );
        receiver.close().await.unwrap();
    }
    stop.shutdown();
    joined.await.unwrap().unwrap();
    outbox.into_transport().close().await.unwrap();
    for queue in queues {
        rabbit
            .remove_idle(&topology, ManagedResource::Queue(queue))
            .await
            .unwrap();
    }
    rabbit
        .remove_idle(&topology, ManagedResource::Exchange("return-topics"))
        .await
        .unwrap();
    rabbit.close().await.unwrap();
    println!(
        "one typed caller reply and four correlated confirmed cascades: ordinary, direct, topic, scheduled"
    );
}

async fn check_message(rabbit: &Connection, parent: &Envelope, queue: &str, value: u32) {
    let mut receiver = rabbit.receiver(queue, 1).await.unwrap();
    let mut held = receiver
        .receive(Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let message = held.decode().unwrap();
    assert_eq!(message.decode::<Notice>().unwrap().0, value);
    assert_eq!(message.correlation_id(), Some(parent.id()));
    assert_eq!(message.causation_id(), Some(parent.id()));
    held.complete().await.unwrap();
    receiver.close().await.unwrap();
}

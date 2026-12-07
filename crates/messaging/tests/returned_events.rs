//! Returned event intents and outgoing custody in an ordinary PostgreSQL invocation.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
    effects::{Effect, EffectError, Effects, EventIntent, HandlerOutput, Outgoing, PostgresEvents},
    scoped::{Failure, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{
    Delivery, DeliveryKind, Scope, Store,
    events::{EventError, EventStream, ExpectedRevision},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Command(u8);
impl WireMessage for Command {
    const NAME: &'static str = "test.returned-event-command";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Changed(u8);
impl WireMessage for Changed {
    const NAME: &'static str = "test.returned-event";
    const VERSION: u32 = 1;
}

struct Handler {
    binding: PostgresEvents,
    stream: EventStream,
}

impl ScopedHandler<Command> for Handler {
    type Resources = ();
    type Reply = ();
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
        command: &'a Command,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Self::Error>> {
        Box::pin(async move {
            let event = || Envelope::encode(&Changed(command.0)).map_err(EventError::from);
            let outgoing = Outgoing {
                envelope: event()?,
                deliveries: vec![Delivery::new(DeliveryKind::Local, "child", Utc::now())],
            };
            if command.0 == 3 {
                // A real staged outbox row must disappear when the returned
                // event hits a revision conflict later in the same root.
                scope
                    .stage(
                        context.origin().source(),
                        context.origin().tenant(),
                        &outgoing.envelope,
                        &outgoing.deliveries,
                    )
                    .await?;
            }
            let stream = self.stream.clone();
            let intent = match command.0 {
                0 => EventIntent::StartStream {
                    stream,
                    events: vec![event()?],
                },
                1 => EventIntent::AppendEvents {
                    stream,
                    revision: 99,
                    events: vec![],
                },
                _ => EventIntent::AppendEvents {
                    stream,
                    revision: 1,
                    events: vec![event()?],
                },
            };
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned((
                    self.binding.effect(intent),
                    Effect::Outgoing(outgoing),
                ))?,
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires two disposable PostgreSQL databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn returned_events_use_the_selected_store_and_roll_back_atomic_outgoing_on_revision_conflict(
    primary: PgPool,
) {
    let second_url = std::env::var("RADDLE_SECOND_DATABASE_URL").unwrap();
    let secondary = PgPool::connect(&second_url).await.unwrap();
    let primary_store = Store::new(primary.clone());
    let secondary_store = Store::new(secondary.clone());
    secondary_store.migrate().await.unwrap();
    let stores = [
        ("primary", primary_store.clone()),
        ("secondary", secondary_store),
    ];
    assert!(matches!(
        PostgresEvents::select(&stores, None),
        Err(raddle_messaging::BusError::Ambiguous)
    ));
    assert!(matches!(
        PostgresEvents::select(&stores, Some("missing")),
        Err(raddle_messaging::BusError::Invalid(_))
    ));
    let binding = PostgresEvents::select(&stores, Some("secondary")).unwrap();
    let handler = Arc::new(Handler {
        binding: binding.clone(),
        stream: EventStream::new("tenant", Uuid::new_v4(), "aggregate", 1).unwrap(),
    });
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    runner.attach(&mut host, "executions").unwrap();
    let stop = host.handle();
    let owned = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let context = |command| {
        MessageContext::new(
            TrustedOrigin::authenticated("tenant", "ingress", None).unwrap(),
            Envelope::encode(&Command(command)).unwrap(),
            Utc::now(),
        )
    };
    assert!(matches!(
        bus.execute::<Command, _>(
            Arc::clone(&handler),
            context(0),
            primary_store,
            Arc::new(LocalOnlyFlush)
        )
        .await,
        Err(Failure::Effect(EffectError::Failed(
            "event store differs from root transaction"
        )))
    ));
    for (command, revision) in [(0, 1), (1, 1), (2, 2)] {
        let committed = bus
            .execute::<Command, _>(
                Arc::clone(&handler),
                context(command),
                binding.store().clone(),
                Arc::new(LocalOnlyFlush),
            )
            .await
            .unwrap();
        assert_eq!(committed.receipt.jobs.len(), 1);
        assert_eq!(
            observe(&secondary).await,
            (revision, i64::from(command) + 1, revision)
        );
    }
    assert!(matches!(
        bus.execute::<Command, _>(
            handler,
            context(3),
            binding.store().clone(),
            Arc::new(LocalOnlyFlush)
        )
        .await,
        Err(Failure::Effect(EffectError::Event(
            EventError::RevisionConflict {
                expected: ExpectedRevision::Exact(1),
                actual: 2
            }
        )))
    ));
    assert_eq!(observe(&secondary).await, (2, 3, 2));
    assert_eq!(observe(&primary).await, (0, 0, 0));
    stop.shutdown();
    owned.await.unwrap().unwrap();
    secondary.close().await;
    println!(
        "explicit secondary committed stream and outbox; empty stale-token append left revision unchanged, real conflict rolled back staged custody"
    );
}

async fn observe(pool: &PgPool) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT COALESCE((SELECT max(revision) FROM raddle_event_streams), 0),
                (SELECT count(*) FROM raddle_jobs),
                (SELECT count(*) FROM raddle_events)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

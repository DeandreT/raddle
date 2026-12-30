//! Explicit response capabilities on an ordered set, independently of invoke-all.
#![allow(clippy::unwrap_used)]

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::Utc;
use futures_util::{FutureExt, Stream, StreamExt};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::composition::{Group, Then};
use raddle_messaging::effects::{Effect, Effects, HandlerOutput, Outgoing};
use raddle_messaging::handler_routing::{
    HandlerSet, MultipleHandlerBehavior, SelectionError, StreamFailure,
};
use raddle_messaging::scoped::{Failure, HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_postgres::{Delivery, DeliveryKind, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Query(i32);
impl WireMessage for Query {
    const NAME: &'static str = "test.scoped-selection";
    const VERSION: u32 = 1;
}

fn input(id: i32) -> MessageContext {
    MessageContext::new(
        TrustedOrigin::authenticated("tenant", "caller", None).unwrap(),
        Envelope::encode(&Query(id)).unwrap(),
        Utc::now(),
    )
}

#[derive(Debug, thiserror::Error)]
#[error("fixture failure")]
struct Fault;

#[derive(Default)]
struct Trace {
    created: AtomicUsize,
    disposed: AtomicUsize,
    polls: AtomicUsize,
    dropped: AtomicUsize,
}

struct Items {
    trace: Arc<Trace>,
    id: i32,
    next: i32,
}
impl Stream for Items {
    type Item = Result<i32, Fault>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.trace.polls.fetch_add(1, Ordering::SeqCst);
        match (self.id, self.next) {
            (2, 1) => Poll::Pending,
            (3, 1) => Poll::Ready(Some(Err(Fault))),
            (4, 1) => Poll::Ready(None),
            _ => {
                self.next += 1;
                Poll::Ready(Some(Ok(self.next)))
            }
        }
    }
}
impl Drop for Items {
    fn drop(&mut self) {
        self.trace.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct Producer(i32, Arc<Trace>);
impl ScopedHandler<Query> for Producer {
    type Resources = ();
    type Error = Fault;
    type Reply = (i32, String, Items);

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Fault>> {
        self.1.created.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        query: &'a Query,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> HandleFuture<'a, Self::Reply, (), Fault> {
        Box::pin(async move {
            sqlx::query("INSERT INTO writes VALUES ($1,$2,txid_current())")
                .bind(query.0)
                .bind(self.0)
                .execute(scope.connection())
                .await
                .map_err(|_| Fault)?;
            if query.0 < 0 {
                return Err(Fault);
            }
            let child = Outgoing {
                envelope: Envelope::encode(&Query(self.0)).map_err(|_| Fault)?,
                deliveries: vec![Delivery::new(DeliveryKind::Local, "children", Utc::now())],
            };
            Ok(HandlerOutput {
                reply: (
                    self.0,
                    format!("answer:{}", query.0),
                    Items {
                        trace: self.1.clone(),
                        id: query.0,
                        next: 0,
                    },
                ),
                effects: Effects::returned(Effect::Outgoing(child)).map_err(|_| Fault)?,
            })
        })
    }

    fn dispose<'a>(&'a self, _: (), _: &'a MessageContext) -> BoxFuture<'a, Result<(), Fault>> {
        self.1.disposed.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

fn group(name: &str, member: i32, trace: &Arc<Trace>) -> Group<Producer> {
    Group::new(name, Arc::new(Producer(member, trace.clone())))
}

#[tokio::test]
async fn missing_and_ambiguous_outputs_fail_before_admission() {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    pool.close().await;
    let trace = Arc::new(Trace::default());
    let both = |id| {
        group(id, 1, &trace)
            .project_reply::<Query, i32>(|r| r.0)
            .unwrap()
            .project_stream::<Query, i32, _>(|r| r.2)
            .unwrap()
    };
    assert!(
        both("duplicate")
            .project_reply::<Query, i32>(|r| r.0)
            .is_err()
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (_, plan) = HandlerSet::<Query, _>::new(Then::new(both("z"), both("a")))
        .register_ordered(
            &mut builder,
            "orders",
            Store::new(pool),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    // No managed execution queue: even an attempted admission would return Closed.
    let bus = builder.build();
    assert!(matches!(
        bus.invoke_for_scoped::<String, _, _>(&plan, input(1)).await,
        Err(SelectionError::Missing { kind: "reply", .. })
    ));
    assert!(matches!(
        bus.stream_for_scoped::<u32, _, _>(&plan, input(1)).await,
        Err(SelectionError::Missing { kind: "stream", .. })
    ));
    assert!(
        matches!(bus.invoke_for_scoped::<i32, _, _>(&plan, input(1)).await,
        Err(SelectionError::Ambiguous {groups, ..}) if groups == ["z", "a"])
    );
    assert!(
        matches!(bus.stream_for_scoped::<i32, _, _>(&plan, input(1)).await,
        Err(SelectionError::Ambiguous {groups, ..}) if groups == ["z", "a"])
    );
    assert_eq!(trace.created.load(Ordering::SeqCst), 0);
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn selected_reply_and_stream_commit_only_their_own_effects(pool: PgPool) {
    sqlx::query("CREATE TABLE writes(id integer PRIMARY KEY, member integer, tx bigint UNIQUE)")
        .execute(&pool)
        .await
        .unwrap();
    let skipped = Arc::new(Trace::default());
    let replies = Arc::new(Trace::default());
    let streams = Arc::new(Trace::default());
    let chain = Then::new(
        group("observer", 1, &skipped),
        Then::new(
            group("answer", 2, &replies)
                .project_reply::<Query, i32>(|r| r.0)
                .unwrap()
                .project_reply::<Query, String>(|r| r.1)
                .unwrap()
                .project_reply::<Query, u64>(|_| panic!("projection failed"))
                .unwrap(),
            group("items", 3, &streams)
                .project_stream::<Query, i32, _>(|r| r.2)
                .unwrap(),
        ),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    builder.execution_queue(queue).unwrap();
    runner.attach(&mut host, "invocations").unwrap();
    let (dispatch, plan) = HandlerSet::<Query, _>::new(chain)
        .behavior(MultipleHandlerBehavior::Separated)
        .sticky("answer", "z")
        .unwrap()
        .sticky("items", "a")
        .unwrap()
        .register_ordered(
            &mut builder,
            "orders",
            Store::new(pool.clone()),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let bus = builder.build();
    for (name, _, runner) in dispatch.owners.local {
        runner.attach(&mut host, &name).unwrap();
    }
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let cancelled = input(8);
    cancelled.cancellation().cancel();
    assert!(matches!(
        bus.stream_for_scoped::<i32, _, _>(&plan, cancelled).await,
        Err(SelectionError::Execution {
            cause: Failure::Cancelled,
            ..
        })
    ));
    assert_eq!(streams.created.load(Ordering::SeqCst), 0);
    let attachment = Arc::new(());
    let lifetime = Arc::downgrade(&attachment);
    let request = input(1).with_local_data(attachment);
    let parent = request.cancellation().clone();
    let mut open = bus
        .stream_for_scoped::<i32, _, _>(&plan, request)
        .await
        .unwrap();
    assert_eq!(open.endpoint, "a");
    assert_eq!(open.commit.group, "items");
    assert_eq!(open.commit.receipt.jobs.len(), 1);
    assert_eq!(streams.disposed.load(Ordering::SeqCst), 1);
    assert!(lifetime.upgrade().is_some());
    assert_eq!(streams.polls.load(Ordering::SeqCst), 0);
    assert_eq!(replies.created.load(Ordering::SeqCst), 0);
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT envelope FROM raddle_jobs WHERE id=$1 AND destination='children'",
    )
    .bind(open.commit.receipt.jobs[0])
    .fetch_one(&pool)
    .await
    .unwrap();
    let child = Envelope::from_slice(&bytes, Default::default()).unwrap();
    assert_eq!(child.causation_id(), Some(open.commit.envelope_id));
    assert_eq!(child.decode::<Query>().unwrap().0, 3);
    assert_eq!(open.reply.next().await.unwrap().unwrap(), 1);
    // One execution slot is sufficient even while the infinite source is open.
    let reply = bus
        .invoke_for_scoped::<String, _, _>(&plan, input(5))
        .await
        .unwrap();
    assert_eq!(reply.endpoint, "z");
    assert_eq!(reply.commit.group, "answer");
    assert_eq!(reply.reply, "answer:5");
    assert_eq!(reply.commit.receipt.jobs.len(), 1);
    assert_eq!(
        bus.invoke_for_scoped::<i32, _, _>(&plan, input(6))
            .await
            .unwrap()
            .reply,
        2
    );
    assert_eq!(streams.polls.load(Ordering::SeqCst), 1);
    drop(open);
    assert!(lifetime.upgrade().is_none());
    assert!(!parent.is_cancelled());
    assert_eq!(streams.dropped.load(Ordering::SeqCst), 1);

    for id in 2..=4 {
        let request = input(id);
        let cancel = request.cancellation().clone();
        let mut items = bus
            .stream_for_scoped::<i32, _, _>(&plan, request)
            .await
            .unwrap()
            .reply;
        assert_eq!(items.next().await.unwrap().unwrap(), 1);
        match id {
            2 => {
                assert!(items.next().now_or_never().is_none());
                cancel.cancel();
                assert!(matches!(
                    items.next().await,
                    Some(Err(StreamFailure::Cancelled))
                ));
            }
            3 => assert!(
                matches!(items.next().await, Some(Err(StreamFailure::Source(e))) if e.is::<Fault>())
            ),
            _ => assert!(items.next().await.is_none()),
        }
        assert_eq!(streams.dropped.load(Ordering::SeqCst), id as usize);
        assert!(items.next().await.is_none());
    }
    assert!(matches!(
        bus.invoke_for_scoped::<u64, _, _>(&plan, input(7)).await,
        Err(SelectionError::Execution {
            cause: Failure::Panicked,
            ..
        })
    ));
    assert!(matches!(
        bus.stream_for_scoped::<i32, _, _>(&plan, input(-1)).await,
        Err(SelectionError::Execution {
            cause: Failure::Handler(_),
            ..
        })
    ));
    assert_eq!(skipped.created.load(Ordering::SeqCst), 0);
    assert_eq!(
        sqlx::query_as::<_, (i32, i32)>("SELECT id,member FROM writes ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [(1, 3), (2, 3), (3, 3), (4, 3), (5, 2), (6, 2)]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        6
    );
    stop.shutdown();
    task.await.unwrap().unwrap();
}

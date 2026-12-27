//! Native context binding and dependency lifetimes through managed typed invocation.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, HeaderError, LocalQueue, MessageContext, QueueMode,
    QueueSettings, TrustedOrigin,
    effects::HandlerOutput,
    scoped::{Completion, Failure, HandleFuture, LocalOnlyFlush, Phase, ScopedHandler},
};
use raddle_postgres::{Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{sync::Notify, time::timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "fixture.scoped-dependencies";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Wire(#[from] raddle::wire::WireError),
    #[error(transparent)]
    Header(#[from] HeaderError),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error("business rule declined the work")]
    Rejected,
}

#[derive(Debug, PartialEq, Eq)]
enum Visit {
    Created(usize),
    Loaded(usize, Uuid),
    Handled(usize, Uuid),
    PostProcessed(usize, Uuid),
    Rejected(usize),
    HeaderRejected(usize, HeaderError),
    Cancelled(usize),
    Finally(usize, Completion),
    Disposed(usize),
    Dropped(usize),
}

#[derive(Default)]
struct Shared {
    next: AtomicUsize,
    visits: Mutex<Vec<Visit>>,
    entered: Notify,
}

impl Shared {
    fn record(&self, visit: Visit) {
        self.visits.lock().unwrap().push(visit);
    }
}

struct Loaded {
    id: Uuid,
    value: i32,
}

struct Dependencies {
    identity: usize,
    shared: Arc<Shared>,
    transaction: (i32, String),
    loaded: Option<Loaded>,
}

impl Drop for Dependencies {
    fn drop(&mut self) {
        self.shared.record(Visit::Dropped(self.identity));
    }
}

struct Handler(Arc<Shared>);

fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

async fn transaction(scope: &mut Scope<'static>) -> Result<(i32, String), sqlx::Error> {
    sqlx::query_as("SELECT pg_backend_pid(), pg_current_xact_id()::text")
        .fetch_one(scope.connection())
        .await
}

impl ScopedHandler<Work> for Handler {
    type Reply = i32;
    type Resources = Dependencies;
    type Error = TestError;

    fn create<'a>(
        &'a self,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Dependencies, TestError>> {
        Box::pin(async move {
            assert_eq!(context.now(), now());
            assert_eq!(context.origin().tenant(), "trusted");
            assert_eq!(context.origin().source(), "control");
            assert_eq!(context.origin().username(), Some("alice"));
            assert_eq!(context.header::<String>("tenant").unwrap(), "untrusted");
            assert_eq!(context.header::<String>("username").unwrap(), "mallory");
            assert_eq!(context.bus().unwrap().timeout_for::<Work>().unwrap(), WAIT);
            let transaction = transaction(scope).await?;
            let identity = self.0.next.fetch_add(1, Ordering::SeqCst) + 1;
            self.0.record(Visit::Created(identity));
            Ok(Dependencies {
                identity,
                shared: self.0.clone(),
                transaction,
                loaded: None,
            })
        })
    }

    fn phase<'a>(
        &'a self,
        phase: Phase,
        work: &'a Work,
        deps: &'a mut Dependencies,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async move {
            assert_eq!(deps.transaction, transaction(scope).await?);
            assert!(Arc::ptr_eq(&deps.shared, &self.0));
            match phase {
                Phase::Load => {
                    let units = context.header::<i32>("units")?;
                    let base: i32 = sqlx::query_scalar("SELECT base FROM settings")
                        .fetch_one(scope.connection())
                        .await?;
                    let id = context.envelope().id();
                    assert!(
                        deps.loaded
                            .replace(Loaded {
                                id,
                                value: base * units
                            })
                            .is_none()
                    );
                    self.0.record(Visit::Loaded(deps.identity, id));
                }
                Phase::PostProcess => {
                    let loaded = deps.loaded.as_ref().unwrap();
                    assert_eq!(loaded.id, context.envelope().id());
                    sqlx::query("INSERT INTO postprocessed VALUES($1,$2)")
                        .bind(work.0)
                        .bind(loaded.value)
                        .execute(scope.connection())
                        .await?;
                    self.0
                        .record(Visit::PostProcessed(deps.identity, loaded.id));
                }
                _ => {}
            }
            Ok(())
        })
    }

    fn handle<'a>(
        &'a self,
        work: &'a Work,
        deps: &'a mut Dependencies,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, i32, Dependencies, TestError> {
        Box::pin(async move {
            assert_eq!(deps.transaction, transaction(scope).await?);
            let loaded = deps.loaded.as_ref().unwrap();
            assert_eq!(loaded.id, context.envelope().id());
            sqlx::query("INSERT INTO handled VALUES($1,$2)")
                .bind(work.0)
                .bind(loaded.value)
                .execute(scope.connection())
                .await?;
            self.0.record(Visit::Handled(deps.identity, loaded.id));
            match work.0 {
                2 => Err(TestError::Rejected),
                3 => {
                    self.0.entered.notify_one();
                    std::future::pending().await
                }
                _ => Ok(HandlerOutput::reply(loaded.value + 1)),
            }
        })
    }

    fn on_exception<'a>(
        &'a self,
        error: &'a Failure<TestError>,
        deps: &'a mut Dependencies,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.0.record(match error {
                Failure::Handler(TestError::Rejected) => Visit::Rejected(deps.identity),
                Failure::Handler(TestError::Header(error)) => {
                    Visit::HeaderRejected(deps.identity, *error)
                }
                Failure::Cancelled => {
                    assert!(context.cancellation().is_cancelled());
                    Visit::Cancelled(deps.identity)
                }
                error => panic!("unexpected lifecycle error: {error}"),
            });
        })
    }

    fn finally<'a>(
        &'a self,
        completion: Completion,
        deps: &'a mut Dependencies,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async move {
            self.0.record(Visit::Finally(deps.identity, completion));
            Ok(())
        })
    }

    fn dispose<'a>(
        &'a self,
        deps: Dependencies,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            self.0.record(Visit::Disposed(deps.identity));
            drop(deps);
            Ok(())
        })
    }
}

fn context(work: i32, units: Option<&str>) -> MessageContext {
    let mut envelope = Envelope::encode(&Work(work))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
        .with_header("username".into(), "mallory".into())
        .unwrap();
    if let Some(units) = units {
        envelope = envelope.with_header("units".into(), units.into()).unwrap();
    }
    MessageContext::new(
        TrustedOrigin::authenticated("trusted", "control", Some("alice".into())).unwrap(),
        envelope,
        now(),
    )
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn typed_dependencies_follow_their_invocation_through_load_failure_and_cleanup(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE settings(base integer NOT NULL);
         INSERT INTO settings VALUES(3);
         CREATE TABLE handled(id integer PRIMARY KEY, value integer NOT NULL);
         CREATE TABLE postprocessed(LIKE handled INCLUDING ALL);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let shared = Arc::new(Shared::default());
    let handler = Arc::new(Handler(shared.clone()));
    let store = Store::new(pool.clone());
    let mut host = Host::new(WAIT).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    };
    let (local, local_runner) = LocalQueue::new(settings).unwrap();
    let (invocations, invocation_runner) = LocalQueue::new(settings).unwrap();
    assert!(matches!(
        builder.scoped::<Work, _>(
            "missing",
            handler.clone(),
            store.clone(),
            Arc::new(LocalOnlyFlush)
        ),
        Err(BusError::Invalid(_))
    ));
    builder.local("work", local).unwrap();
    builder.execution_queue(invocations).unwrap();
    builder.message_timeout::<Work>(WAIT).unwrap();
    let registration = builder
        .scoped::<Work, _>(
            "work",
            handler.clone(),
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    assert!(matches!(
        builder.scoped::<Work, _>("work", handler, store, Arc::new(LocalOnlyFlush)),
        Err(BusError::Invalid("duplicate handler"))
    ));
    assert_eq!(shared.next.load(Ordering::SeqCst), 0);
    local_runner.attach(&mut host, "work").unwrap();
    invocation_runner.attach(&mut host, "invocations").unwrap();
    let bus = builder.build();
    let stop = host.handle();
    let run = tokio::spawn(host.run());

    let success = context(1, Some("7"));
    let success_id = success.envelope().id();
    let result = bus.invoke_scoped(&registration, success).await.unwrap();
    assert_eq!(result.reply, 22);
    result.post_commit.unwrap();
    let rejected = context(2, Some("8"));
    let rejected_id = rejected.envelope().id();
    assert!(matches!(
        bus.invoke_scoped(&registration, rejected).await,
        Err(Failure::Handler(TestError::Rejected))
    ));
    for (work, units, error) in [
        (4, None, HeaderError::Missing),
        (5, Some("bad"), HeaderError::Invalid),
    ] {
        let result = bus.invoke_scoped(&registration, context(work, units)).await;
        assert!(
            matches!(result, Err(Failure::Handler(TestError::Header(observed))) if observed == error)
        );
    }

    let cancelled = context(3, Some("9"));
    let cancelled_id = cancelled.envelope().id();
    let signal = cancelled.cancellation().clone();
    let invoke = bus.invoke_scoped(&registration, cancelled);
    tokio::pin!(invoke);
    timeout(WAIT, async {
        tokio::select! {
            result = &mut invoke => panic!("cancelled invocation finished early: {result:?}"),
            () = shared.entered.notified() => {}
        }
    })
    .await
    .unwrap();
    signal.cancel();
    assert!(matches!(
        timeout(WAIT, invoke).await.unwrap(),
        Err(Failure::Cancelled)
    ));
    stop.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();

    use Completion::{Committed, Failed};
    use Visit::*;
    assert_eq!(
        *shared.visits.lock().unwrap(),
        [
            Created(1),
            Loaded(1, success_id),
            Handled(1, success_id),
            PostProcessed(1, success_id),
            Finally(1, Committed),
            Disposed(1),
            Dropped(1),
            Created(2),
            Loaded(2, rejected_id),
            Handled(2, rejected_id),
            Rejected(2),
            Finally(2, Failed),
            Disposed(2),
            Dropped(2),
            Created(3),
            HeaderRejected(3, HeaderError::Missing),
            Finally(3, Failed),
            Disposed(3),
            Dropped(3),
            Created(4),
            HeaderRejected(4, HeaderError::Invalid),
            Finally(4, Failed),
            Disposed(4),
            Dropped(4),
            Created(5),
            Loaded(5, cancelled_id),
            Handled(5, cancelled_id),
            Cancelled(5),
            Finally(5, Failed),
            Disposed(5),
            Dropped(5),
        ]
    );
    let handled: Vec<(i32, i32)> = sqlx::query_as("SELECT id,value FROM handled")
        .fetch_all(&pool)
        .await
        .unwrap();
    let processed: Vec<(i32, i32)> = sqlx::query_as("SELECT id,value FROM postprocessed")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(handled, [(1, 21)]);
    assert_eq!(processed, handled);
}

struct LoadBefore(AtomicUsize);

impl ScopedHandler<Work> for LoadBefore {
    type Resources = Option<i32>;
    type Reply = i32;
    type Error = TestError;

    fn create<'a>(
        &'a self,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Self::Resources, TestError>> {
        Box::pin(async move {
            let Work(id) = context.envelope().decode()?;
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(
                sqlx::query_scalar("SELECT value FROM entities WHERE tenant=$1 AND id=$2")
                    .bind(context.origin().tenant())
                    .bind(id)
                    .fetch_optional(scope.connection())
                    .await?,
            )
        })
    }

    fn phase<'a>(
        &'a self,
        phase: Phase,
        _: &'a Work,
        loaded: &'a mut Self::Resources,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), TestError>> {
        Box::pin(async move {
            if matches!(phase, Phase::Before) {
                let value = loaded.as_mut().ok_or(TestError::Rejected)?;
                *value += 1;
            }
            Ok(())
        })
    }

    fn handle<'a>(
        &'a self,
        work: &'a Work,
        loaded: &'a mut Self::Resources,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, i32, Self::Resources, TestError> {
        Box::pin(async move {
            let updated = loaded.unwrap();
            sqlx::query("UPDATE entities SET value=$3 WHERE tenant=$1 AND id=$2")
                .bind(context.origin().tenant())
                .bind(work.0)
                .bind(updated)
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(updated))
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn before_can_use_the_once_loaded_entity_and_prevent_missing_handler_entry(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE entities(tenant text, id integer, value integer NOT NULL,
                               PRIMARY KEY(tenant,id));
         INSERT INTO entities VALUES ('trusted',1,7), ('untrusted',1,90), ('untrusted',2,91);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let settings = QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    };
    let (execution, runner) = LocalQueue::new(settings).unwrap();
    let mut host = Host::new(WAIT).unwrap();
    runner.attach(&mut host, "invocations").unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(execution).unwrap();
    builder.message_timeout::<Work>(WAIT).unwrap();
    let bus = builder.build();
    let handler = Arc::new(LoadBefore(AtomicUsize::new(0)));
    let store = Store::new(pool.clone());
    let success = bus
        .execute::<Work, _>(
            handler.clone(),
            context(1, None),
            store.clone(),
            Arc::new(LocalOnlyFlush),
        )
        .await
        .unwrap();
    assert_eq!(success.reply, 8);
    success.post_commit.unwrap();
    let absent = bus
        .execute::<Work, _>(
            handler.clone(),
            context(2, None),
            store,
            Arc::new(LocalOnlyFlush),
        )
        .await;
    assert!(matches!(absent, Err(Failure::Handler(TestError::Rejected))));
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    let values: Vec<(String, i32, i32)> =
        sqlx::query_as("SELECT tenant,id,value FROM entities ORDER BY tenant,id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        values,
        [
            ("trusted".into(), 1, 8),
            ("untrusted".into(), 1, 90),
            ("untrusted".into(), 2, 91)
        ]
    );
    stop.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
}

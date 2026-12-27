//! One application route admits both volatile and durable subscribers.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle::{RuntimeBuilder, wire::WireMessage};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, DurableEndpoint, LocalQueue, MessageContext, QueueMode, QueueSettings,
    TrustedOrigin,
    effects::HandlerOutput,
    scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{RetryPolicy, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "fixture.bus-admission";
    const VERSION: u32 = 1;
}

struct Subscriber {
    entered: mpsc::UnboundedSender<(i32, Uuid)>,
    release: Arc<Semaphore>,
}

impl ScopedHandler<Work> for Subscriber {
    type Reply = ();
    type Resources = ();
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
        work: &'a Work,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            sqlx::query("INSERT INTO admission_effects VALUES($1,$2)")
                .bind(work.0)
                .bind(context.envelope().id())
                .execute(scope.connection())
                .await?;
            self.entered
                .send((work.0, context.envelope().id()))
                .unwrap();
            self.release.acquire().await.unwrap().forget();
            Ok(HandlerOutput {
                reply: (),
                effects: Default::default(),
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn send_and_publish_admit_the_same_routes_while_subscribers_are_blocked(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE admission_effects (number integer PRIMARY KEY, message uuid NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let origin = TrustedOrigin::authenticated("tenant", "fixture", None).unwrap();
    let store = Store::new(pool.clone());
    let mut host = Host::new(WAIT).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 2,
        parallelism: 1,
    })
    .unwrap();
    builder.local("buffered", queue).unwrap();
    builder.durable("durable", store.clone()).unwrap();
    builder.route::<Work>("buffered").unwrap();
    builder.route::<Work>("durable").unwrap();
    let (local_tx, mut local) = mpsc::unbounded_channel();
    let (done_tx, mut done) = mpsc::unbounded_channel();
    let local_release = Arc::new(Semaphore::new(0));
    let release = local_release.clone();
    builder
        .handle::<Work, _, _>("buffered", move |work, context| {
            let (release, local_tx, done_tx) = (release.clone(), local_tx.clone(), done_tx.clone());
            async move {
                local_tx.send((work.0, context.envelope().id())).unwrap();
                release.acquire().await.unwrap().forget();
                done_tx.send(work.0).unwrap();
                Ok(())
            }
        })
        .unwrap();
    runner.attach(&mut host, "buffered").unwrap();
    let (durable_tx, mut durable) = mpsc::unbounded_channel();
    let durable_release = Arc::new(Semaphore::new(0));
    let mut endpoint = DurableEndpoint::new(store, "durable", 1, RetryPolicy::default()).unwrap();
    endpoint
        .handle::<Work, _>(
            Arc::new(Subscriber {
                entered: durable_tx,
                release: durable_release.clone(),
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    endpoint
        .attach(&mut host, Duration::from_millis(10))
        .unwrap();
    let bus = builder.build();
    let stop = host.handle();
    let run = tokio::spawn(host.run());

    timeout(WAIT, bus.send(&Work(1), origin.clone()))
        .await
        .unwrap()
        .unwrap();
    let first = timeout(WAIT, local.recv()).await.unwrap().unwrap();
    assert_eq!(first.0, 1);
    assert_eq!(timeout(WAIT, durable.recv()).await.unwrap().unwrap(), first);
    timeout(WAIT, bus.publish(&Work(2), origin))
        .await
        .unwrap()
        .unwrap();
    assert!(local.try_recv().is_err());
    assert!(durable.try_recv().is_err());
    assert!(done.try_recv().is_err());
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM admission_effects)")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    let statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM raddle_jobs WHERE destination='durable' ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(statuses, ["active", "ready"]);

    local_release.add_permits(2);
    durable_release.add_permits(2);
    let second = timeout(WAIT, local.recv()).await.unwrap().unwrap();
    assert_eq!(second.0, 2);
    assert_ne!(second.1, first.1);
    assert_eq!(
        timeout(WAIT, durable.recv()).await.unwrap().unwrap(),
        second
    );
    stop.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    assert_eq!(done.try_recv().unwrap(), 1);
    assert_eq!(done.try_recv().unwrap(), 2);
    let effects: Vec<(i32, Uuid)> =
        sqlx::query_as("SELECT number,message FROM admission_effects ORDER BY number")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [first, second]);
}

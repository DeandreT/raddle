//! The same application functions registered on the local runtime and both SQL workers.
#![allow(clippy::unwrap_used)]

use std::{num::NonZeroUsize, time::Duration};

use chrono::Utc;
use raddle::{
    ExecutionError, RuntimeBuilder,
    storage::{SagaOutcome, SagaRejected},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_memory as memory;
use raddle_postgres as postgres;
use raddle_sqlite as sqlite;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, types::Json};

const KIND: &str = "fixture.portable-reservation";
const QUEUE: &str = "portable-saga";
const PRIMARY: (&str, &str) = ("north", "same");
const NEIGHBORS: [(&str, &str, u32); 2] = [("south", "same", 11), ("north", "other", 16)];

#[derive(Deserialize, Serialize)]
struct Reservation(u32);

impl WireMessage for Reservation {
    const NAME: &'static str = KIND;
    const VERSION: u32 = 1;
}

impl sqlite::SagaState for Reservation {
    const NAME: &'static str = KIND;
}

impl postgres::SagaState for Reservation {
    const NAME: &'static str = KIND;
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Open {
    key: String,
    units: u32,
}

impl WireMessage for Open {
    const NAME: &'static str = "fixture.portable-open";
    const VERSION: u32 = 1;
}

impl Open {
    fn key(&self) -> &str {
        &self.key
    }
}

#[derive(Deserialize, Serialize)]
struct Change {
    key: String,
    action: Action,
}

#[derive(Deserialize, Serialize)]
enum Action {
    Add(u32),
    Finish(u32),
}

impl WireMessage for Change {
    const NAME: &'static str = "fixture.portable-change";
    const VERSION: u32 = 1;
}

impl Change {
    fn key(&self) -> &str {
        &self.key
    }
}

fn open(message: Open) -> Result<Reservation, SagaRejected> {
    (1..=24)
        .contains(&message.units)
        .then_some(Reservation(message.units))
        .ok_or(SagaRejected)
}

fn change(message: Change, state: &mut Reservation) -> Result<SagaOutcome, SagaRejected> {
    match message.action {
        Action::Add(units) => {
            state.0 = state.0.checked_add(units).ok_or(SagaRejected)?;
            (state.0 <= 24)
                .then_some(SagaOutcome::Continue)
                .ok_or(SagaRejected)
        }
        Action::Finish(expected) => (state.0 == expected)
            .then_some(SagaOutcome::Complete)
            .ok_or(SagaRejected),
    }
}

enum Command {
    Open(u32),
    Change(Action),
}

impl Command {
    fn envelope(self, tenant: &str, key: &str) -> Envelope {
        let envelope = match self {
            Self::Open(units) => Envelope::encode(&Open {
                key: key.into(),
                units,
            }),
            Self::Change(action) => Envelope::encode(&Change {
                key: key.into(),
                action,
            }),
        };
        let other_tenant = if tenant == "north" { "south" } else { "north" };
        envelope
            .unwrap()
            .with_header("tenant".into(), other_tenant.into())
            .unwrap()
            .with_header("saga-id".into(), "other".into())
            .unwrap()
    }
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    units: u32,
    completed: bool,
    revision: Option<i64>,
}

enum Completion {
    Remove,
    Tombstone,
}

async fn exercise(
    send: impl AsyncFn(&str, &str, Command) -> bool,
    read: impl AsyncFn(&str, &str) -> Option<Snapshot>,
    completion: Completion,
) {
    use Action::{Add, Finish};
    use Command::{Change, Open};

    let tombstones = matches!(completion, Completion::Tombstone);
    let (tenant, key) = PRIMARY;
    assert!(!send(tenant, key, Open(0)).await);
    assert_eq!(read(tenant, key).await, None);
    assert_eq!(send(tenant, key, Change(Add(1))).await, tombstones);
    assert_eq!(read(tenant, key).await, None);

    assert!(send(tenant, key, Open(4)).await);
    for (tenant, key, units) in NEIGHBORS {
        assert!(send(tenant, key, Open(units)).await);
    }
    let initial = read(tenant, key).await.unwrap();
    assert_eq!((initial.units, initial.completed), (4, false));
    assert!(!send(tenant, key, Open(9)).await);
    assert_eq!(read(tenant, key).await, Some(initial));

    assert!(send(tenant, key, Change(Add(3))).await);
    let before = read(tenant, key).await.unwrap();
    assert_eq!((before.units, before.completed), (7, false));
    assert!(!send(tenant, key, Change(Add(30))).await);
    assert_eq!(read(tenant, key).await, Some(before));

    assert!(send(tenant, key, Change(Finish(7))).await);
    assert_eq!(send(tenant, key, Change(Add(1))).await, tombstones);
    if tombstones {
        let completed = read(tenant, key).await.unwrap();
        assert_eq!((completed.units, completed.completed), (7, true));
        assert!(!send(tenant, key, Open(9)).await);
        assert_eq!(read(tenant, key).await, Some(completed));
    } else {
        assert_eq!(read(tenant, key).await, None);
        assert!(send(tenant, key, Open(9)).await);
        assert_eq!(read(tenant, key).await.unwrap().units, 9);
    }
    for (tenant, key, units) in NEIGHBORS {
        let state = read(tenant, key).await.unwrap();
        assert_eq!((state.units, state.completed), (units, false));
    }
}

fn prototype() -> memory::Store {
    memory::Store::open(
        memory::Mode::Prototype,
        memory::PrototypePolicy::new(memory::Deployment::NonProduction),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn unchanged_saga_handlers_run_on_prototype() {
    let store = prototype();
    let mut builder = RuntimeBuilder::default();
    store
        .register_saga_start(&mut builder, Open::key, open)
        .unwrap();
    store
        .register_saga_handler(&mut builder, Codecs::default(), Change::key, change)
        .unwrap();
    let runtime = builder.build();
    let codecs = Codecs::default();
    exercise(
        async |tenant, key, command| {
            let result = match command {
                Command::Open(units) => {
                    runtime
                        .invoke(memory::SagaRequest::new(
                            tenant,
                            Open {
                                key: key.into(),
                                units,
                            },
                        ))
                        .await
                }
                Command::Change(action) => {
                    runtime
                        .invoke(memory::SagaRequest::new(
                            tenant,
                            Change {
                                key: key.into(),
                                action,
                            },
                        ))
                        .await
                }
            };
            match result {
                Ok(()) => true,
                Err(ExecutionError::Handler(
                    memory::Error::Missing | memory::Error::Exists | memory::Error::SagaRejected(_),
                )) => false,
                other => panic!("unexpected prototype dispatch result: {other:?}"),
            }
        },
        async |tenant, key| {
            store
                .document::<Reservation>(tenant, key, &codecs)
                .unwrap()
                .map(|state| Snapshot {
                    units: state.0,
                    completed: false,
                    revision: None,
                })
        },
        Completion::Remove,
    )
    .await;

    drop(runtime);
    drop(store);
    let (tenant, key) = PRIMARY;
    assert!(
        prototype()
            .document::<Reservation>(tenant, key, &codecs)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn unchanged_saga_handlers_run_on_sqlite() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sagas.sqlite");
    let store = sqlite::Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let reader = sqlite::Store::open(&path).await.unwrap();
    let mut worker = sqlite::Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .register_saga_start(QUEUE, Codecs::default(), Open::key, open)
        .unwrap();
    worker
        .register_saga_handler(QUEUE, Codecs::default(), Change::key, change)
        .unwrap();
    exercise(
        async |tenant, key, command: Command| {
            let now = Utc::now();
            let mut scope = store.begin().await.unwrap();
            let envelope = command.envelope(tenant, key);
            let delivery = sqlite::Delivery::new(sqlite::DeliveryKind::Local, QUEUE, now);
            let jobs = scope
                .stage(QUEUE, tenant, &envelope, &[delivery])
                .await
                .unwrap();
            scope.commit(now).await.unwrap();
            assert!(worker.run_once().await.unwrap());
            let job = reader.inspect(tenant, jobs[0]).await.unwrap().unwrap();
            match job.status.as_str() {
                "completed" => true,
                "dead" => false,
                other => panic!("unexpected SQLite job status: {other}"),
            }
        },
        async |tenant, key| {
            reader
                .load_saga::<Reservation>(tenant, key)
                .await
                .unwrap()
                .map(|saga| Snapshot {
                    units: saga.state().0,
                    completed: false,
                    revision: Some(saga.revision()),
                })
        },
        Completion::Remove,
    )
    .await;

    drop(worker);
    store.close().await;
    reader.close().await;
    let reopened = sqlite::Store::open(&path).await.unwrap();
    let (tenant, key) = PRIMARY;
    let saga = reopened
        .load_saga::<Reservation>(tenant, key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saga.state().0, 9);
    reopened.close().await;
}

async fn postgres_snapshot(pool: &PgPool, tenant: &str, key: &str) -> Option<Snapshot> {
    let row: Option<(Json<Reservation>, bool, i64)> = sqlx::query_as(
        "SELECT state, completed, revision FROM raddle_sagas
         WHERE tenant=$1 AND kind=$2 AND correlation=$3",
    )
    .bind(tenant)
    .bind(KIND)
    .bind(key)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.map(|(Json(Reservation(units)), completed, revision)| Snapshot {
        units,
        completed,
        revision: Some(revision),
    })
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn unchanged_saga_handlers_run_on_postgres(pool: PgPool) {
    let writer = PgPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = postgres::Store::new(writer.clone());
    store.migrate().await.unwrap();
    let mut worker = postgres::Worker::new(store.clone(), postgres::RetryPolicy::default());
    worker
        .register_saga_start(QUEUE, Codecs::default(), Open::key, open)
        .unwrap();
    worker
        .register_saga_handler(QUEUE, Codecs::default(), Change::key, change)
        .unwrap();
    exercise(
        async |tenant, key, command: Command| {
            let now = Utc::now();
            let mut scope = store.begin().await.unwrap();
            let envelope = command.envelope(tenant, key);
            let delivery = postgres::Delivery::new(postgres::DeliveryKind::Local, QUEUE, now);
            let jobs = scope
                .stage(QUEUE, tenant, &envelope, &[delivery])
                .await
                .unwrap();
            scope.commit(now).await.unwrap();
            assert_eq!(worker.run_once(1).await.unwrap(), 1);
            match store
                .inspect(tenant, jobs[0])
                .await
                .unwrap()
                .unwrap()
                .status
            {
                postgres::JobStatus::Completed => true,
                postgres::JobStatus::Dead => false,
                other => panic!("unexpected PostgreSQL job status: {other:?}"),
            }
        },
        async |tenant, key| postgres_snapshot(&pool, tenant, key).await,
        Completion::Tombstone,
    )
    .await;

    drop(worker);
    drop(store);
    writer.close().await;
    let reopened = PgPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let (tenant, key) = PRIMARY;
    let completed = postgres_snapshot(&reopened, tenant, key).await.unwrap();
    assert_eq!((completed.units, completed.completed), (7, true));
    reopened.close().await;
}

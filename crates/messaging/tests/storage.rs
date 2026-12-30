//! Real PostgreSQL execution of returned typed storage decisions.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::SubscriptionName;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::effects::{
    Effect, EffectError, Effects, HandlerOutput, PostgresDocuments, Storage, StorageAction,
};
use raddle_messaging::scoped::{Failure, LocalOnlyFlush, Phase, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_postgres::{Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[path = "storage/revisions.rs"]
mod revisions;

#[derive(Serialize, Deserialize)]
struct Save;
impl WireMessage for Save {
    const NAME: &'static str = "test.storage-actions";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Saved(i32);
impl WireMessage for Saved {
    const NAME: &'static str = "test.storage-saved";
    const VERSION: u32 = 1;
}

#[derive(Clone)]
struct Item {
    id: i32,
    value: i32,
}
struct Repository(AtomicUsize);
impl Storage<Item, ()> for Repository {
    fn apply<'a>(
        &'a self,
        action: StorageAction<Item>,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            let (sql, item, require_existing) = match action {
                StorageAction::Insert(item) => {
                    ("INSERT INTO items(id,value) VALUES($1,$2)", item, false)
                }
                StorageAction::Update(item) | StorageAction::Store(item) => {
                    ("UPDATE items SET value=$2 WHERE id=$1", item, true)
                }
                StorageAction::Upsert(item) => (
                    "INSERT INTO items(id,value) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET value=excluded.value",
                    item,
                    false,
                ),
                StorageAction::Delete(item) => (
                    "DELETE FROM items WHERE id=$1 AND $2::int IS NOT NULL",
                    item,
                    false,
                ),
                StorageAction::Nothing => {
                    return Err(EffectError::Failed("nothing-must-not-call-repository"));
                }
                _ => return Err(EffectError::Failed("unsupported-storage-action")),
            };
            let rows = sqlx::query(sql)
                .bind(item.id)
                .bind(item.value)
                .execute(scope.connection())
                .await
                .map_err(raddle_postgres::Error::from)?;
            if require_existing && rows.rows_affected() != 1 {
                return Err(EffectError::Failed("missing-record"));
            }
            Ok(())
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("storage decision failed")]
struct DecisionError;
struct Handler {
    actions: Vec<StorageAction<Item>>,
    optional: Option<StorageAction<Item>>,
    notice: Option<Saved>,
    repository: Arc<Repository>,
}
impl ScopedHandler<Save> for Handler {
    type Resources = ();
    type Reply = ();
    type Error = DecisionError;
    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), DecisionError>> {
        Box::pin(async { Ok(()) })
    }
    fn handle<'a>(
        &'a self,
        _: &'a Save,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, DecisionError>> {
        Box::pin(async move {
            let effects = self
                .actions
                .iter()
                .cloned()
                .map(|action| Effect::storage(action, Arc::clone(&self.repository)))
                .collect::<Vec<_>>();
            let optional = self
                .optional
                .clone()
                .map(|action| Effect::storage(action, Arc::clone(&self.repository)));
            let outgoing = self
                .notice
                .as_ref()
                .map(|notice| context.returned(notice, true).map(Effect::Outgoing))
                .transpose()
                .map_err(|_| DecisionError)?;
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned((effects, optional, outgoing))
                    .map_err(|_| DecisionError)?,
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn returned_storage_unit_of_work_distinguishes_store_update_upsert_delete_and_noop(
    pool: PgPool,
) {
    sqlx::query("CREATE TABLE items(id integer PRIMARY KEY,value integer NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "storage").unwrap();
    let shutdown = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let repository = Arc::new(Repository(AtomicUsize::new(0)));
    let phases = [
        vec![
            StorageAction::Nothing,
            StorageAction::Insert(Item { id: 1, value: 10 }),
            StorageAction::Update(Item { id: 1, value: 20 }),
            StorageAction::Store(Item { id: 1, value: 30 }),
            StorageAction::Upsert(Item { id: 2, value: 40 }),
        ],
        vec![
            StorageAction::Insert(Item { id: 3, value: 50 }),
            StorageAction::Store(Item { id: 999, value: 60 }),
        ],
        vec![
            StorageAction::Delete(Item { id: 2, value: 0 }),
            StorageAction::Upsert(Item { id: 1, value: 70 }),
        ],
    ];
    for (index, actions) in phases.into_iter().enumerate() {
        let context = MessageContext::new(
            TrustedOrigin::authenticated("tenant", "storage", None).unwrap(),
            Envelope::encode(&Save).unwrap(),
            Utc::now(),
        );
        let result = bus
            .execute::<Save, _>(
                Arc::new(Handler {
                    actions,
                    optional: None,
                    notice: None,
                    repository: Arc::clone(&repository),
                }),
                context,
                Store::new(pool.clone()),
                Arc::new(LocalOnlyFlush),
            )
            .await;
        if index == 1 {
            assert!(matches!(
                result,
                Err(Failure::Effect(EffectError::Failed("missing-record")))
            ));
        } else {
            assert!(result.unwrap().post_commit.is_ok());
        }
    }
    assert_eq!(
        sqlx::query_as::<_, (i32, i32)>("SELECT id,value FROM items ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [(1, 70)]
    );
    assert_eq!(repository.0.load(Ordering::SeqCst), 8); // Nothing never calls the storage adapter
    shutdown.shutdown();
    task.await.unwrap().unwrap();
}

#[derive(Clone, Deserialize, Serialize)]
struct Document {
    external_reference: String,
    amount: i32,
}

struct DocumentHandler {
    documents: Arc<PostgresDocuments<Document>>,
    expected: Option<i32>,
    required: bool,
    actions: Vec<StorageAction<Document>>,
    handled: Arc<AtomicUsize>,
}

impl ScopedHandler<Save> for DocumentHandler {
    type Resources = Option<Document>;
    type Reply = ();
    type Error = EffectError;

    fn create<'a>(
        &'a self,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Self::Resources, Self::Error>> {
        Box::pin(async move {
            if self.required {
                self.documents
                    .require(scope, context, "shared")
                    .await
                    .map(Some)
            } else {
                self.documents.load(scope, context, "shared").await
            }
        })
    }

    fn phase<'a>(
        &'a self,
        phase: Phase,
        _: &'a Save,
        resource: &'a mut Self::Resources,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        if phase == Phase::Before {
            assert_eq!(resource.as_ref().map(|doc| doc.amount), self.expected);
        }
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Save,
        resource: &'a mut Self::Resources,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), Self::Resources>, Self::Error>> {
        Box::pin(async move {
            assert_eq!(resource.as_ref().map(|doc| doc.amount), self.expected);
            self.handled.fetch_add(1, Ordering::SeqCst);
            let effects = self
                .actions
                .iter()
                .cloned()
                .map(|action| Effect::storage(action, Arc::clone(&self.documents)))
                .collect::<Vec<_>>();
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned((None::<Effect<_>>, effects))?,
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn postgres_documents_enroll_loaded_state_and_returned_actions_in_trusted_tenant(
    pool: PgPool,
) {
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "documents").unwrap();
    let shutdown = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let collection = SubscriptionName::try_new("test-documents").unwrap();
    let repository = Arc::new(PostgresDocuments::new(collection, |doc: &Document| {
        &doc.external_reference
    }));
    let handled = Arc::new(AtomicUsize::new(0));
    let record = |amount| Document {
        external_reference: "shared".into(),
        amount,
    };
    let absent = |amount| Document {
        external_reference: "absent".into(),
        amount,
    };
    let phases = [
        (
            "north",
            None,
            false,
            vec![StorageAction::Nothing, StorageAction::Insert(record(10))],
        ),
        (
            "south",
            None,
            false,
            vec![StorageAction::Upsert(record(75))],
        ),
        (
            "north",
            Some(10),
            true,
            vec![
                StorageAction::Update(record(20)),
                StorageAction::Store(absent(99)),
            ],
        ),
        (
            "north",
            Some(10),
            true,
            vec![StorageAction::Store(record(30))],
        ),
        (
            "south",
            Some(75),
            true,
            vec![StorageAction::Delete(record(0))],
        ),
        ("south", None, true, vec![]),
        ("north", Some(30), true, vec![]),
    ];
    for (phase, (tenant, expected, required, actions)) in phases.into_iter().enumerate() {
        let context = MessageContext::new(
            TrustedOrigin::authenticated(tenant, "documents", None).unwrap(),
            Envelope::encode(&Save)
                .unwrap()
                .with_header("tenant".into(), "forged".into())
                .unwrap(),
            Utc::now(),
        );
        let result = bus
            .execute::<Save, _>(
                Arc::new(DocumentHandler {
                    documents: Arc::clone(&repository),
                    expected,
                    required,
                    actions,
                    handled: Arc::clone(&handled),
                }),
                context,
                Store::new(pool.clone()),
                Arc::new(LocalOnlyFlush),
            )
            .await;
        match phase {
            2 => assert!(matches!(
                result,
                Err(Failure::Effect(EffectError::Failed(
                    "required document is missing"
                )))
            )),
            5 => assert!(matches!(
                result,
                Err(Failure::Handler(EffectError::Failed(
                    "required document is missing"
                )))
            )),
            _ => assert!(result.unwrap().post_commit.is_ok()),
        }
    }
    assert_eq!(handled.load(Ordering::SeqCst), 6);
    let tenants: Vec<String> = sqlx::query_scalar("SELECT tenant FROM raddle_documents")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(tenants, ["north"]);
    shutdown.shutdown();
    task.await.unwrap().unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn nullable_storage_and_outgoing_share_the_managed_commit(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE accepted_values(value integer PRIMARY KEY);
         INSERT INTO accepted_values VALUES (7);
         CREATE TABLE items(
             id integer PRIMARY KEY,
             value integer NOT NULL REFERENCES accepted_values(value)
                 DEFERRABLE INITIALLY DEFERRED
         );",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "storage").unwrap();
    let shutdown = host.handle();
    let task = tokio::spawn(host.run());
    let store = Store::new(pool.clone());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    builder.durable("notices", store.clone()).unwrap();
    builder.route::<Saved>("notices").unwrap();
    let bus = builder.build();
    let repository = Arc::new(Repository(AtomicUsize::new(0)));
    let mut committed_jobs = Vec::new();
    for (optional, notice) in [
        (None, None),
        (Some(Item { id: 1, value: 7 }), Some(Saved(1))),
        (Some(Item { id: 2, value: 9 }), Some(Saved(2))),
    ] {
        let rejects_at_commit = notice.as_ref().is_some_and(|notice| notice.0 == 2);
        let expected_jobs = usize::from(notice.is_some());
        let result = bus
            .execute::<Save, _>(
                Arc::new(Handler {
                    actions: Vec::new(),
                    optional: optional.map(StorageAction::Insert),
                    notice,
                    repository: Arc::clone(&repository),
                }),
                MessageContext::new(
                    TrustedOrigin::authenticated("tenant", "storage", None).unwrap(),
                    Envelope::encode(&Save).unwrap(),
                    Utc::now(),
                ),
                store.clone(),
                Arc::new(LocalOnlyFlush),
            )
            .await;
        if rejects_at_commit {
            assert!(matches!(
                result,
                Err(Failure::Database(raddle_postgres::Error::Database(sqlx::Error::Database(error))))
                    if error.code().as_deref() == Some("23503")
            ));
        } else {
            let committed = result.unwrap();
            assert!(committed.post_commit.is_ok());
            assert_eq!(committed.receipt.jobs.len(), expected_jobs);
            committed_jobs.extend(committed.receipt.jobs);
        }
    }
    assert_eq!(repository.0.load(Ordering::SeqCst), 2);
    assert_eq!(
        sqlx::query_as::<_, (i32, i32)>("SELECT id,value FROM items")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [(1, 7)],
    );
    assert_eq!(
        sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT id FROM raddle_jobs WHERE destination='notices'"
        )
        .fetch_all(&pool)
        .await
        .unwrap(),
        committed_jobs,
    );
    shutdown.shutdown();
    task.await.unwrap().unwrap();
}

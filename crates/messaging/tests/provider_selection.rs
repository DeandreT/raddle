//! One typed request graph with independently chosen storage adapters.
#![allow(clippy::unwrap_used)]

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::Utc;
use raddle::{
    ExecutionError, Request, Runtime, RuntimeBuilder, SubscriptionName,
    storage::{ProviderMap, ProviderSelectionError, StorageAction},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_memory::{Deployment, Mode, PrototypePolicy};
use raddle_messaging::{
    MessageContext, TrustedOrigin,
    effects::{EffectError, PostgresDocuments, Storage},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Deserialize, Serialize)]
struct Account {
    id: String,
    balance: u32,
}

impl WireMessage for Account {
    const NAME: &'static str = "example.account";
    const VERSION: u32 = 1;
}

fn account_id(account: &Account) -> &str {
    &account.id
}

enum Change {
    Read,
    Open(u32),
    Add(u32),
}

struct AccountRequest {
    authorized_tenant: &'static str,
    provider: Option<SubscriptionName>,
    change: Change,
}

#[derive(Debug, thiserror::Error)]
enum AccountError {
    #[error(transparent)]
    Selection(#[from] ProviderSelectionError),
    #[error("opening balance must be positive")]
    Refused,
    #[error("required account is missing")]
    Missing,
    #[error(transparent)]
    Postgres(#[from] raddle_postgres::Error),
    #[error(transparent)]
    PostgresDocument(#[from] EffectError),
    #[error(transparent)]
    Sqlite(#[from] raddle_sqlite::Error),
    #[error(transparent)]
    Prototype(#[from] raddle_memory::Error),
}

impl Request for AccountRequest {
    type Reply = Option<u32>;
    type Error = AccountError;
}

const ACCOUNT: &str = "shared-id";

fn dispatch_loaded(
    current: Option<Account>,
    change: Change,
    calls: &AtomicUsize,
) -> Result<(Option<u32>, StorageAction<Account>), AccountError> {
    if matches!(change, Change::Add(_)) && current.is_none() {
        return Err(AccountError::Missing);
    }
    decide(current, change, calls)
}

fn decide(
    current: Option<Account>,
    change: Change,
    calls: &AtomicUsize,
) -> Result<(Option<u32>, StorageAction<Account>), AccountError> {
    calls.fetch_add(1, Ordering::Relaxed);
    let decision = match change {
        Change::Read => (
            current.map(|account| account.balance),
            StorageAction::Nothing,
        ),
        Change::Open(0) => return Err(AccountError::Refused),
        Change::Open(balance) => (
            Some(balance),
            StorageAction::Insert(Account {
                id: ACCOUNT.into(),
                balance,
            }),
        ),
        Change::Add(amount) => {
            let mut account = current.ok_or(AccountError::Missing)?;
            account.balance = account
                .balance
                .checked_add(amount)
                .ok_or(AccountError::Refused)?;
            (Some(account.balance), StorageAction::Store(account))
        }
    };
    Ok(decision)
}

enum Backend {
    Postgres(raddle_postgres::Store),
    Sqlite(raddle_sqlite::Store),
    Prototype(raddle_memory::Store),
}

impl Backend {
    async fn execute(
        &self,
        tenant: &str,
        change: Change,
        calls: &AtomicUsize,
    ) -> Result<Option<u32>, AccountError> {
        let collection = name("accounts");
        match self {
            Self::Postgres(store) => {
                let context = MessageContext::new(
                    TrustedOrigin::authenticated(tenant, "typed-handler", None).unwrap(),
                    Envelope::encode(&Account {
                        id: ACCOUNT.into(),
                        balance: 0,
                    })
                    .unwrap(),
                    Utc::now(),
                );
                let docs = PostgresDocuments::new(collection, account_id);
                let mut scope = store.begin().await?;
                let current = docs.load(&mut scope, &context, ACCOUNT).await?;
                let (reply, action) = dispatch_loaded(current, change, calls)?;
                docs.apply(action, &mut (), &mut scope, &context).await?;
                scope.commit(Utc::now()).await?;
                Ok(reply)
            }
            Self::Sqlite(store) => {
                let docs = raddle_sqlite::Documents::new(collection, account_id);
                let mut scope = store.begin().await?;
                let current = docs.load(&mut scope, tenant, ACCOUNT).await?;
                let (reply, action) = dispatch_loaded(current, change, calls)?;
                docs.apply(&mut scope, tenant, &[action]).await?;
                scope.commit(Utc::now()).await?;
                Ok(reply)
            }
            Self::Prototype(store) => {
                let current = store.document(tenant, ACCOUNT, &Codecs::default())?;
                let (reply, action) = dispatch_loaded(current, change, calls)?;
                store.apply(tenant, ACCOUNT, action)?;
                Ok(reply)
            }
        }
    }
}

fn name(value: &str) -> SubscriptionName {
    SubscriptionName::try_new(value).unwrap()
}

fn graph(map: ProviderMap<Backend>, calls: Arc<AtomicUsize>) -> Runtime {
    let map = Arc::new(map);
    let mut builder = RuntimeBuilder::default();
    builder
        .handle(move |request: AccountRequest| {
            let map = map.clone();
            let calls = calls.clone();
            async move {
                map.resolve::<Account>(request.authorized_tenant, request.provider.as_ref())?
                    .execute(request.authorized_tenant, request.change, &calls)
                    .await
            }
        })
        .unwrap();
    builder.build()
}

async fn send(
    graph: &Runtime,
    tenant: &'static str,
    provider: Option<&str>,
    change: Change,
) -> Result<Option<u32>, ExecutionError<AccountError>> {
    graph
        .invoke(AccountRequest {
            authorized_tenant: tenant,
            provider: provider.map(name),
            change,
        })
        .await
}

fn prototype() -> raddle_memory::Store {
    raddle_memory::Store::open(
        Mode::Prototype,
        PrototypePolicy::new(Deployment::NonProduction),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap()
}

async fn exercise_provider(
    graph: &Runtime,
    calls: &AtomicUsize,
    tenant: &'static str,
    provider: Option<&str>,
    opening: u32,
) {
    let before = calls.load(Ordering::Relaxed);
    assert!(matches!(
        send(graph, tenant, provider, Change::Add(5)).await,
        Err(ExecutionError::Handler(AccountError::Missing))
    ));
    assert_eq!(calls.load(Ordering::Relaxed), before);
    assert_eq!(
        send(graph, tenant, provider, Change::Read).await.unwrap(),
        None
    );
    assert_eq!(calls.load(Ordering::Relaxed), before + 1);
    assert!(matches!(
        send(graph, tenant, provider, Change::Open(0)).await,
        Err(ExecutionError::Handler(AccountError::Refused))
    ));
    assert_eq!(
        send(graph, tenant, provider, Change::Read).await.unwrap(),
        None
    );
    assert_eq!(
        send(graph, tenant, provider, Change::Open(opening))
            .await
            .unwrap(),
        Some(opening)
    );
    assert!(matches!(
        send(graph, tenant, provider, Change::Open(999)).await,
        Err(ExecutionError::Handler(
            AccountError::PostgresDocument(_)
                | AccountError::Sqlite(_)
                | AccountError::Prototype(raddle_memory::Error::Exists)
        ))
    ));
    assert_eq!(
        send(graph, tenant, provider, Change::Add(5)).await.unwrap(),
        Some(opening + 5)
    );
}

#[tokio::test]
async fn same_graph_selects_sqlite_or_prototype_and_reopens_only_sqlite_state() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("accounts.db");
    let sqlite = raddle_sqlite::Store::open(&path).await.unwrap();
    sqlite.migrate().await.unwrap();
    let capacity = NonZeroUsize::new(8).unwrap();
    let production = PrototypePolicy::new(Deployment::Production);
    assert!(matches!(
        raddle_memory::Store::open(Mode::Prototype, production, capacity),
        Err(raddle_memory::Error::ProductionRefused)
    ));
    assert!(matches!(
        raddle_memory::Store::open(
            Mode::default(),
            production.allow_volatile_in_production(),
            capacity
        ),
        Err(raddle_memory::Error::Disabled)
    ));
    assert!(
        raddle_memory::Store::open(
            Mode::Prototype,
            production.allow_volatile_in_production(),
            capacity
        )
        .is_ok()
    );

    let mut map = ProviderMap::default();
    map.register::<Account>(name("sqlite"), None, Backend::Sqlite(sqlite.clone()))
        .unwrap();
    map.register::<Account>(name("prototype"), None, Backend::Prototype(prototype()))
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let first = graph(map, calls.clone());
    assert!(matches!(
        send(&first, "north", None, Change::Read).await,
        Err(ExecutionError::Handler(AccountError::Selection(
            ProviderSelectionError::Ambiguous
        )))
    ));
    assert!(matches!(
        send(&first, "north", Some("redis"), Change::Open(900)).await,
        Err(ExecutionError::Handler(AccountError::Selection(
            ProviderSelectionError::Unmapped
        )))
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    exercise_provider(&first, &calls, "north", Some("sqlite"), 10).await;
    exercise_provider(&first, &calls, "north", Some("prototype"), 20).await;
    exercise_provider(&first, &calls, "south", Some("sqlite"), 30).await;
    drop(first);
    sqlite.close().await;

    let reopened = raddle_sqlite::Store::open(&path).await.unwrap();
    let mut map = ProviderMap::default();
    map.register::<Account>(name("sqlite"), None, Backend::Sqlite(reopened))
        .unwrap();
    map.register::<Account>(name("prototype"), None, Backend::Prototype(prototype()))
        .unwrap();
    let restarted = graph(map, calls);
    assert_eq!(
        send(&restarted, "north", Some("sqlite"), Change::Read)
            .await
            .unwrap(),
        Some(15)
    );
    assert_eq!(
        send(&restarted, "south", Some("sqlite"), Change::Read)
            .await
            .unwrap(),
        Some(35)
    );
    assert_eq!(
        send(&restarted, "north", Some("prototype"), Change::Read)
            .await
            .unwrap(),
        None
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn one_registered_handler_selects_postgres_sqlite_and_prototype(pool: PgPool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("accounts.db");
    let sqlite = raddle_sqlite::Store::open(&path).await.unwrap();
    sqlite.migrate().await.unwrap();
    let mut map = ProviderMap::default();
    map.register::<Account>(
        name("postgres"),
        None,
        Backend::Postgres(raddle_postgres::Store::new(pool.clone())),
    )
    .unwrap();
    map.register::<Account>(
        name("sqlite"),
        Some("local"),
        Backend::Sqlite(sqlite.clone()),
    )
    .unwrap();
    map.register::<Account>(
        name("prototype"),
        Some("preview"),
        Backend::Prototype(prototype()),
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let first = graph(map, calls.clone());
    assert!(matches!(
        send(&first, "preview", Some("postgres"), Change::Open(99)).await,
        Err(ExecutionError::Handler(AccountError::Selection(
            ProviderSelectionError::Unmapped
        )))
    ));
    assert!(matches!(
        send(&first, "north", Some("prototype"), Change::Open(99)).await,
        Err(ExecutionError::Handler(AccountError::Selection(
            ProviderSelectionError::Unmapped
        )))
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    exercise_provider(&first, &calls, "north", None, 10).await;
    exercise_provider(&first, &calls, "preview", None, 20).await;
    exercise_provider(&first, &calls, "local", None, 30).await;
    assert_eq!(
        send(&first, "north", None, Change::Read).await.unwrap(),
        Some(15)
    );
    drop(first);
    sqlite.close().await;

    let reopened = PgPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let mut map = ProviderMap::default();
    map.register::<Account>(
        name("postgres"),
        None,
        Backend::Postgres(raddle_postgres::Store::new(reopened)),
    )
    .unwrap();
    map.register::<Account>(
        name("sqlite"),
        Some("local"),
        Backend::Sqlite(raddle_sqlite::Store::open(&path).await.unwrap()),
    )
    .unwrap();
    map.register::<Account>(
        name("prototype"),
        Some("preview"),
        Backend::Prototype(prototype()),
    )
    .unwrap();
    let restarted = graph(map, calls);
    assert_eq!(
        send(&restarted, "north", None, Change::Read).await.unwrap(),
        Some(15)
    );
    assert_eq!(
        send(&restarted, "preview", None, Change::Read)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        send(&restarted, "local", None, Change::Read).await.unwrap(),
        Some(35)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_documents")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

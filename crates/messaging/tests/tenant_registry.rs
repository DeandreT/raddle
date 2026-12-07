//! Routed documents, sagas and events against physically separate PostgreSQL databases.
#![allow(clippy::unwrap_used)]

#[path = "tenant_registry/explicit_publish.rs"]
mod explicit_publish;
#[path = "tenant_registry/registry_outage.rs"]
mod registry_outage;
#[path = "tenant_registry/routing_policy.rs"]
mod routing_policy;
#[path = "tenant_registry/schedule_replay.rs"]
mod schedule_replay;

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RuntimeBuilder, SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageBus, MessageContext, QueueMode, QueueSettings,
    TrustedOrigin,
    effects::{Effect, EffectError, Effects, HandlerOutput, PostgresDocuments, StorageAction},
    scoped::{Failure, LocalOnlyFlush, ScopedHandler},
};
use raddle_postgres::{
    Error, SagaState, Scope, Store,
    events::{EventStream, ExpectedRevision},
    tenancy::Registry,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
struct Write {
    id: String,
    value: u32,
    stream: Uuid,
}

impl WireMessage for Write {
    const NAME: &'static str = "tenancy.write";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Saga(u32);

impl SagaState for Saga {
    const NAME: &'static str = "tenancy.saga";
    const VERSION: u32 = 1;
}

struct Handler(Arc<PostgresDocuments<Write>>);

impl ScopedHandler<Write> for Handler {
    type Resources = ();
    type Error = EffectError;
    type Reply = ();

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        command: &'a Write,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, EffectError>> {
        Box::pin(async move {
            let tenant = context.origin().tenant();
            let mut saga = scope
                .saga(tenant, &command.id, || Saga(command.value))
                .await?;
            saga.state_mut().0 = command.value;
            scope.save_saga(&mut saga).await?;
            let stream = EventStream::new(tenant, command.stream, "tenancy.stream", 1)
                .map_err(|_| EffectError::Failed("stream setup"))?;
            scope
                .append_messages(
                    &stream,
                    ExpectedRevision::NoStream,
                    std::slice::from_ref(command),
                )
                .await
                .map_err(|_| EffectError::Failed("stream append"))?;
            Ok(HandlerOutput {
                reply: (),
                effects: Effects::returned(Effect::storage(
                    StorageAction::Upsert(command.clone()),
                    Arc::clone(&self.0),
                ))?,
            })
        })
    }
}

fn name(value: &str) -> SubscriptionName {
    SubscriptionName::try_new(value).unwrap()
}

async fn database(master: &PgPool) -> (String, PgPool) {
    let name = format!("test_tenant_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{name}\""))
        .execute(master)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(master.connect_options().as_ref().clone().database(&name))
        .await
        .unwrap();
    Store::new(pool.clone()).migrate().await.unwrap();
    (name, pool)
}

async fn invoke(
    bus: &MessageBus,
    registry: &Registry,
    handler: Arc<Handler>,
    tenant: &str,
    module: Option<&SubscriptionName>,
    command: Write,
) -> Result<(), Failure<EffectError>> {
    let context = MessageContext::new(
        TrustedOrigin::authenticated(tenant, "write", None).unwrap(),
        Envelope::encode(&command)
            .unwrap()
            .with_header("tenant".into(), "untrusted".into())
            .unwrap(),
        Utc::now(),
    );
    bus.execute_tenant::<Write, _>(handler, context, registry, module, Arc::new(LocalOnlyFlush))
        .await?;
    Ok(())
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn dynamic_registration_routes_names_and_keeps_store_outage_local(master: PgPool) {
    let (north_name, north) = database(&master).await;
    let (south_name, south) = database(&master).await;
    let registry = Registry::new(master.clone());
    let north_store = name("north-db");
    let south_store = name("south-db");
    let audit = name("audit");
    registry
        .register_store(&north_store, Store::new(north.clone()))
        .unwrap();
    registry.bind("north", None, &north_store).await.unwrap();
    assert!(matches!(
        registry.resolve("south", None).await,
        Err(Error::Invalid(_))
    ));
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "tenanted-work").unwrap();
    let control = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    let bus = builder.build();
    let handler = Arc::new(Handler(Arc::new(PostgresDocuments::new(
        name("records"),
        |row: &Write| &row.id,
    ))));
    registry
        .register_store(&south_store, Store::new(south.clone()))
        .unwrap();
    registry.bind("south", None, &south_store).await.unwrap();
    registry.bind("north", None, &north_store).await.unwrap();
    assert!(matches!(
        registry.bind("north", None, &south_store).await,
        Err(Error::IdentityConflict)
    ));
    let stream = Uuid::new_v4();
    let write = |value| Write {
        id: "shared".into(),
        value,
        stream,
    };
    invoke(
        &bus,
        &registry,
        handler.clone(),
        "north",
        Some(&audit),
        write(1),
    )
    .await
    .unwrap();
    invoke(&bus, &registry, handler.clone(), "south", None, write(2))
        .await
        .unwrap();
    registry
        .bind("north", Some(&audit), &south_store)
        .await
        .unwrap();
    invoke(
        &bus,
        &registry,
        handler.clone(),
        "north",
        Some(&audit),
        write(3),
    )
    .await
    .unwrap();
    assert!(
        invoke(&bus, &registry, handler.clone(), "north", None, write(90))
            .await
            .is_err()
    );

    let north_tenants: Vec<String> = sqlx::query_scalar("SELECT tenant FROM raddle_documents")
        .fetch_all(&north)
        .await
        .unwrap();
    let south_tenants: Vec<String> =
        sqlx::query_scalar("SELECT tenant FROM raddle_documents ORDER BY tenant")
            .fetch_all(&south)
            .await
            .unwrap();
    assert_eq!(north_tenants, ["north"]);
    assert_eq!(south_tenants, ["north", "south"]);
    assert_eq!(
        sqlx::query_scalar::<_, sqlx::types::Json<i32>>("SELECT state FROM raddle_sagas")
            .fetch_one(&north)
            .await
            .unwrap()
            .0,
        1,
    );
    for table in ["raddle_documents", "raddle_events", "raddle_sagas"] {
        for (database, count) in [(&master, 0i64), (&north, 1), (&south, 2)] {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) FROM {table}"))
                    .fetch_one(database)
                    .await
                    .unwrap(),
                count
            );
        }
    }
    north.close().await;
    let missing = invoke(
        &bus,
        &registry,
        handler.clone(),
        "north",
        None,
        Write {
            id: "down".into(),
            value: 60,
            stream: Uuid::new_v4(),
        },
    )
    .await;
    assert!(matches!(
        missing,
        Err(Failure::Database(Error::Database(sqlx::Error::PoolClosed)))
    ));
    invoke(
        &bus,
        &registry,
        handler,
        "south",
        None,
        Write {
            id: "healthy".into(),
            value: 40,
            stream: Uuid::new_v4(),
        },
    )
    .await
    .unwrap();
    let ready: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raddle_documents WHERE tenant='south'")
            .fetch_one(&south)
            .await
            .unwrap();
    assert_eq!(ready, 2);
    control.shutdown();
    task.await.unwrap().unwrap();
    south.close().await;
    for name in [north_name, south_name] {
        sqlx::query(&format!("DROP DATABASE \"{name}\" WITH (FORCE)"))
            .execute(&master)
            .await
            .unwrap();
    }
}

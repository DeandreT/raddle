//! Trusted tenant context crosses the normal scoped phases and returned custody.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RuntimeBuilder, SubscriptionName,
    wire::{Envelope, WireError, WireMessage},
};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TenantCase,
    TenantPolicy,
    effects::{Effect, EffectError, Effects, HandlerOutput},
    scoped::{LocalOnlyFlush, Phase, ScopedHandler},
};
use raddle_postgres::{Scope, Store, tenancy::Registry};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Barrier;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Write;
impl WireMessage for Write {
    const NAME: &'static str = "test.concurrent-tenant-write";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Child;
impl WireMessage for Child {
    const NAME: &'static str = "test.concurrent-tenant-child";
    const VERSION: u32 = 1;
}

struct Handler(Barrier);

impl ScopedHandler<Write> for Handler {
    type Resources = ();
    type Reply = String;
    type Error = EffectError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn phase<'a>(
        &'a self,
        phase: Phase,
        _: &'a Write,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            if matches!(phase, Phase::Before) {
                sqlx::query("INSERT INTO tenant_trace VALUES ($1,$2,$3,current_database())")
                    .bind(context.origin().tenant())
                    .bind(context.origin().username().unwrap())
                    .bind(context.correlation_id())
                    .execute(scope.connection())
                    .await
                    .map_err(raddle_postgres::Error::from)?;
                self.0.wait().await;
            }
            Ok(())
        })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Write,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<String, ()>, Self::Error>> {
        Box::pin(async move {
            let child = context
                .returned(&Child, true)
                .map_err(|_| EffectError::Failed("child route unavailable"))?;
            Ok(HandlerOutput {
                reply: context.origin().tenant().to_owned(),
                effects: Effects::returned(Effect::Outgoing(child))?,
            })
        })
    }
}

async fn isolated_store(master: &PgPool) -> (String, PgPool) {
    let name = format!("tenant_{}", Uuid::new_v4().simple());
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
    sqlx::query("CREATE TABLE tenant_trace(tenant text PRIMARY KEY, username text, correlation uuid, database_name text)")
        .execute(&pool).await.unwrap();
    (name, pool)
}

fn input(correlation: Uuid, other_tenant: &str) -> Envelope {
    Envelope::encode(&Write)
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap()
        .with_header("tenant".into(), other_tenant.into())
        .unwrap()
        .with_header("username".into(), "untrusted".into())
        .unwrap()
        .with_header("trace".into(), other_tenant.into())
        .unwrap()
}

// This fixture is the separately trusted ingress: headers do not participate
// in the authorization decision. The runtime starts at its authorized result.
fn authorize(
    policy: &TenantPolicy,
    caller: &str,
    selected: &str,
    envelope: Envelope,
) -> Result<MessageContext, WireError> {
    if !matches!(
        (caller, selected),
        ("reader", "NORTH") | ("operator", "NORTH" | "SOUTH")
    ) {
        return Err(WireError::Invalid("unauthorized tenant selection"));
    }
    policy.context(
        Some(selected),
        "authorized",
        Some(caller.into()),
        envelope,
        Utc::now(),
    )
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn concurrent_authorized_tenant_context_fences_middleware_store_and_child_identity(
    master: PgPool,
) {
    let (north_db, north) = isolated_store(&master).await;
    let (south_db, south) = isolated_store(&master).await;
    let registry = Registry::new(master.clone());
    for (tenant, pool) in [("north", &north), ("south", &south)] {
        let name = SubscriptionName::try_new(tenant).unwrap();
        registry
            .register_store(&name, Store::new(pool.clone()))
            .unwrap();
        registry.bind(tenant, None, &name).await.unwrap();
    }

    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 2,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(15)).unwrap();
    runner.attach(&mut host, "tenants").unwrap();
    let stop = host.handle();
    let joined = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    // Resolve a normal remote child; LocalOnlyFlush leaves real outbox custody
    // in the parent store. This placeholder publisher is never called.
    builder.remote("children", NoDirectSend).unwrap();
    builder.route::<Child>("children").unwrap();
    builder.propagate_header("trace").unwrap();
    let bus = builder.build();
    let policy = TenantPolicy::new(TenantCase::Lowercase, None).unwrap();
    let (north_id, south_id) = (Uuid::new_v4(), Uuid::new_v4());
    let (north_input, south_input) = (input(north_id, "south"), input(south_id, "north"));
    assert!(authorize(&policy, "reader", "SOUTH", south_input.clone()).is_err());
    let north_context = authorize(&policy, "reader", "NORTH", north_input.clone()).unwrap();
    let south_context = authorize(&policy, "operator", "SOUTH", south_input.clone()).unwrap();
    let handler = Arc::new(Handler(Barrier::new(2)));
    let flush = Arc::new(LocalOnlyFlush);
    let (a, b) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            bus.execute_tenant::<Write, _>(
                handler.clone(),
                north_context,
                &registry,
                None,
                flush.clone()
            ),
            bus.execute_tenant::<Write, _>(handler, south_context, &registry, None, flush),
        )
    })
    .await
    .unwrap();
    assert_eq!(a.unwrap().reply, "north");
    assert_eq!(b.unwrap().reply, "south");
    for (pool, tenant, username, database, correlation, causation, trace) in [
        (
            &north,
            "north",
            "reader",
            north_db,
            north_id,
            north_input.id(),
            "south",
        ),
        (
            &south,
            "south",
            "operator",
            south_db,
            south_id,
            south_input.id(),
            "north",
        ),
    ] {
        let phases: Vec<(String, String, Uuid, String)> =
            sqlx::query_as("SELECT tenant,username,correlation,database_name FROM tenant_trace")
                .fetch_all(pool)
                .await
                .unwrap();
        assert_eq!(
            phases,
            [(tenant.into(), username.into(), correlation, database)]
        );
        let jobs: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT tenant,destination,envelope FROM raddle_jobs WHERE status='ready'",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(
            (jobs[0].0.as_str(), jobs[0].1.as_str()),
            (tenant, "children")
        );
        let child = Envelope::from_slice(&jobs[0].2, Default::default()).unwrap();
        child.decode::<Child>().unwrap();
        assert_eq!(
            (child.correlation_id(), child.causation_id()),
            (Some(correlation), Some(causation))
        );
        assert_eq!(child.headers().len(), 1);
        assert_eq!(child.headers().get("trace").unwrap(), trace);
    }
    stop.shutdown();
    joined.await.unwrap().unwrap();
    north.close().await;
    south.close().await;
    println!(
        "authorized tenant and principal reached overlapping PostgreSQL phases, and only each matching store observed its correlated child"
    );
}

struct NoDirectSend;
impl raddle::transport::Transport for NoDirectSend {
    async fn publish(
        &self,
        _: &str,
        _: &Envelope,
    ) -> Result<(), raddle::transport::TransportError> {
        panic!("scoped return must use outbox custody");
    }
}

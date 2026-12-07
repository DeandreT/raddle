use raddle::wire::{Codecs, WireError};
use raddle_messaging::{TenantCase, TenantPolicy};
use raddle_postgres::{
    RetryPolicy, Worker,
    events::{Aggregate, EventError},
};

use super::{
    Arc, BoxFuture, BusBuilder, Duration, Effect, Effects, Envelope, EventStream, ExpectedRevision,
    HandlerOutput, Host, LocalOnlyFlush, LocalQueue, MessageContext, PgPool, QueueMode,
    QueueSettings, Registry, RuntimeBuilder, Scope, ScopedHandler, Store, Utc, Uuid, Write,
    database, name,
};

#[derive(Default)]
struct Counter(u32);

impl Aggregate for Counter {
    const NAME: &'static str = "tenant.counter";
    const EPOCH: u32 = 1;
    type Event = Write;

    fn apply(&mut self, event: Write) -> Result<(), EventError> {
        self.0 += event.value;
        Ok(())
    }
}

struct Record;

impl ScopedHandler<Write> for Record {
    type Resources = ();
    type Error = EventError;
    type Reply = u32;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EventError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Write,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<u32, ()>, EventError>> {
        Box::pin(async move {
            let tenant = context.origin().tenant();
            assert_eq!(context.header::<String>("tenant").unwrap(), tenant);
            let stream = EventStream::new(tenant, message.stream, Counter::NAME, Counter::EPOCH)?;
            if message.value == 0 {
                sqlx::query("INSERT INTO tenant_effects VALUES ($1, 0)")
                    .bind(tenant)
                    .execute(scope.connection())
                    .await?;
                let loaded = scope
                    .rehydrate_required::<Counter>(&stream, &Codecs::default(), 8)
                    .await?;
                return Ok(HandlerOutput {
                    reply: loaded.state.0,
                    effects: Effects::default(),
                });
            }
            scope
                .append_messages(
                    &stream,
                    ExpectedRevision::NoStream,
                    std::slice::from_ref(message),
                )
                .await?;
            let loaded = scope
                .rehydrate_required::<Counter>(&stream, &Codecs::default(), 8)
                .await?;
            let child = context
                .returned(message, true)
                .map_err(|_| EventError::Rejected("child route"))?;
            Ok(HandlerOutput {
                reply: loaded.state.0,
                effects: Effects::returned(Effect::Outgoing(child))
                    .map_err(|_| EventError::Rejected("child effect"))?,
            })
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn policy_routes_required_aggregates_and_cascades_under_canonical_tenants(master: PgPool) {
    let (north_name, north) = database(&master).await;
    let (south_name, south) = database(&master).await;
    let registry = Registry::new(master.clone());
    let north_store = Store::new(north.clone());
    let south_store = Store::new(south.clone());
    for (tenant, pool, store) in [
        ("north", &north, &north_store),
        ("south", &south, &south_store),
    ] {
        let binding = name(tenant);
        registry.register_store(&binding, store.clone()).unwrap();
        registry.bind(tenant, None, &binding).await.unwrap();
        sqlx::query("CREATE TABLE tenant_effects (tenant text, payload integer)")
            .execute(pool)
            .await
            .unwrap();
    }
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "tenant-policy").unwrap();
    let control = host.handle();
    let task = tokio::spawn(host.run());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.execution_queue(queue).unwrap();
    builder.durable("child", north_store.clone()).unwrap();
    builder.route::<Write>("child").unwrap();
    builder.propagate_header("tenant").unwrap();
    let bus = builder.build();
    let required = TenantPolicy::new(TenantCase::Lowercase, None).unwrap();
    let defaulted = TenantPolicy::new(TenantCase::Lowercase, Some("NORTH")).unwrap();
    let stream = Uuid::new_v4();
    let envelope = |value| {
        Envelope::encode(&Write {
            id: "same-id".into(),
            stream,
            value,
        })
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap()
    };
    assert!(matches!(
        required.context(None, "api", None, envelope(99), Utc::now()),
        Err(WireError::Invalid("tenant is required"))
    ));
    let run = |context| {
        bus.execute_tenant::<Write, _>(
            Arc::new(Record),
            context,
            &registry,
            None,
            Arc::new(LocalOnlyFlush),
        )
    };
    let north_context = defaulted
        .context(None, "api", None, envelope(11), Utc::now())
        .unwrap();
    let north_receipt = run(north_context).await.unwrap();
    assert_eq!(north_receipt.reply, 11);
    assert_eq!(north_receipt.receipt.tenant, "north");

    // The stream exists in north, but the required load from south still
    // stops the handler and rolls back its earlier transactional write.
    let missing = required
        .context(Some("SoUtH"), "api", None, envelope(0), Utc::now())
        .unwrap();
    assert!(matches!(
        run(missing).await,
        Err(super::Failure::Handler(EventError::MissingAggregate))
    ));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tenant_effects")
        .fetch_one(&south)
        .await
        .unwrap();
    assert_eq!(count, 0);

    let explicit = defaulted
        .context(Some("SoUtH"), "api", None, envelope(22), Utc::now())
        .unwrap();
    let south_receipt = run(explicit).await.unwrap();
    assert_eq!(south_receipt.reply, 22);
    assert_eq!(south_receipt.receipt.tenant, "south");

    for (tenant, pool, store, value) in [
        ("north", &north, north_store, 11),
        ("south", &south, south_store, 22),
    ] {
        let recorded = EventStream::new(tenant, stream, Counter::NAME, Counter::EPOCH).unwrap();
        let mut scope = store.begin().await.unwrap();
        let folded = scope
            .rehydrate_required::<Counter>(&recorded, &Codecs::default(), 8)
            .await
            .unwrap();
        assert_eq!((folded.state.0, folded.revision), (value, 1));
        scope.rollback().await.unwrap();

        let mut worker = Worker::new(store, RetryPolicy::default());
        worker
            .handle::<Write, _>("child", Codecs::default(), |message, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    sqlx::query("INSERT INTO tenant_effects VALUES ($1,$2)")
                        .bind(tenant)
                        .bind(i32::try_from(message.value).unwrap())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            })
            .unwrap();
        assert_eq!(worker.run_once(1).await.unwrap(), 1);
        let stored: (String, i32) = sqlx::query_as("SELECT tenant,payload FROM tenant_effects")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(stored, (tenant.into(), i32::try_from(value).unwrap()));
        let bytes: Vec<u8> =
            sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE destination='child'")
                .fetch_one(pool)
                .await
                .unwrap();
        let child = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(
            child.headers().get("tenant").map(String::as_str),
            Some(tenant)
        );
    }

    control.shutdown();
    task.await.unwrap().unwrap();
    north.close().await;
    south.close().await;
    for database in [north_name, south_name] {
        sqlx::query(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
            .execute(&master)
            .await
            .unwrap();
    }
}

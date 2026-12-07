use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use fe2o3_amqp_types::messaging::ApplicationProperties;
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope};
use raddle_host::{Host, RestartPolicy, RuntimeMode};
use raddle_postgres::{DeadLetterQuery, HandlerFailure, RetryPolicy, Store, Worker};
use raddle_servicebus::{Connection, PostgresRecoveryBinding, Source};
use sqlx::PgPool;
use sw_domain::{CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig};
use sw_protocol::BrokerRejection;
use sw_server::BrokerHandle;
use sw_storage::MemoryStore;
use tokio::time::{sleep, timeout};

use super::{CONNECTION, Node, Order, TestResult};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct CommitWitness {
    broker: BrokerHandle,
    pool: PgPool,
    completed: Arc<AtomicUsize>,
}

impl sw_protocol::Broker for CommitWitness {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let complete = matches!(command, CommandKind::Complete { .. })
            && (entity.is_dead_letter_queue() || entity.as_str() == "selected-errors");
        if complete {
            let tenant = if entity.as_str() == "selected-errors" {
                "managed"
            } else if entity.as_str().starts_with("orders/") {
                "queue"
            } else {
                "subscription"
            };
            let rows: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND status='dead'",
            )
            .bind(tenant)
            .fetch_one(&self.pool)
            .await
            .expect("observe committed durable custody");
            assert_eq!(rows, 1, "completed before PostgreSQL custody for {tenant}");
        }
        let outcome = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await?;
        if complete {
            assert!(matches!(outcome, CommandOutcome::Completed));
            self.completed.fetch_add(1, Ordering::Release);
        }
        Ok(outcome)
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        self.broker.deliverable(namespace, entity).await;
    }
}

async fn native_original(
    connection: &Connection,
    primary: Source,
    send: &str,
    number: u32,
) -> TestResult<Envelope> {
    let original =
        Envelope::encode(&Order { number })?.with_header("tenant-id".into(), "spoofed".into())?;
    let publisher = connection
        .publisher([("source".into(), send.into())])
        .await
        .map_err(|error| format!("{send} attach sender: {error:?}"))?;
    publisher
        .publish("source", &original)
        .await
        .map_err(|error| format!("{send} send original: {error:?}"))?;
    publisher
        .close()
        .await
        .map_err(|error| format!("{send} close sender: {error:?}"))?;
    let mut receiver = connection
        .receiver(primary, None, 0)
        .await
        .map_err(|error| format!("{send} attach primary receiver: {error:?}"))?;
    let mut received = receiver
        .receive(1, WAIT)
        .await
        .map_err(|error| format!("{send} receive original: {error:?}"))?;
    receiver
        .dead_letter(
            received.first_mut().ok_or("native original missing")?,
            "StoreFixture",
        )
        .await
        .map_err(|error| format!("{send} dead-letter original: {error:?}"))?;
    receiver
        .close()
        .await
        .map_err(|error| format!("{send} close primary receiver: {error:?}"))?;
    Ok(original)
}

async fn managed_original(node: &Node, entity: &str, number: u32) -> TestResult<Envelope> {
    let original =
        Envelope::encode(&Order { number })?.with_header("tenant-id".into(), "spoofed".into())?;
    let options = azservicebus::ServiceBusClientOptions {
        custom_endpoint_address: Some(url::Url::parse(&format!("amqp://{}", node.address))?),
        retry_options: azservicebus::ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: WAIT,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut client = Box::pin(
        azservicebus::ServiceBusClient::unsecured().new_from_connection_string(CONNECTION, options),
    )
    .await?;
    let mut sender = Box::pin(client.create_sender(entity, Default::default())).await?;
    let mut message = azservicebus::ServiceBusMessage::new(original.to_vec()?);
    let properties = message
        .application_properties_mut()
        .get_or_insert_with(ApplicationProperties::default);
    properties.insert("exception-type".into(), "ManagedFixture".into());
    properties.insert(
        "exception-message".into(),
        "managed rejected original".into(),
    );
    properties.insert("exception-stack".into(), "fixture stack".into());
    properties.insert("original-destination".into(), "source-orders".into());
    Box::pin(sender.send_message(message)).await?;
    Box::pin(sender.dispose()).await?;
    Box::pin(client.dispose()).await?;
    Ok(original)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated PostgreSQL fixture"]
async fn configured_host_recovers_native_and_managed_errors_into_ordinary_store() -> TestResult {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let store = Store::new(pool.clone());
    store.migrate().await?;
    let completed = Arc::new(AtomicUsize::new(0));
    let node = Node::start_with_broker(MemoryStore::default(), |broker| CommitWitness {
        broker,
        pool: pool.clone(),
        completed: completed.clone(),
    })
    .await?;
    let result = async {
        for entity in ["selected-errors", "configured-only-errors"] {
            node.broker.handle().submit_blocking(
                NamespaceName::new("raddle")?,
                EntityPath::new(entity)?,
                CommandKind::CreateQueue { config: QueueConfig::default() },
            )?;
        }
        let connection = Connection::emulator(CONNECTION, node.address).await
            .map_err(|error| format!("connect to Switchyard: {error:?}"))?;
        let queue = native_original(&connection, Source::Queue("orders".into()), "orders", 17).await?;
        let sub = native_original(&connection, Source::Subscription { topic: "events".into(), subscription: "audit".into() }, "events", 23).await?;
        let managed = managed_original(&node, "selected-errors", 31).await
            .map_err(|error| format!("seed selected managed queue: {error:?}"))?;
        let neighbor = managed_original(&node, "configured-only-errors", 41).await
            .map_err(|error| format!("seed untouched queue: {error:?}"))?;
        println!("seeded_native_queue_subscription_and_managed_originals=true");
        let mut host = Host::with_mode(RuntimeMode::Solo, Duration::from_secs(20))?;
        for (tenant, source) in [
            ("queue", Source::DeadLetters("orders".into())),
            ("subscription", Source::SubscriptionDeadLetters { topic: "events".into(), subscription: "audit".into() }),
            ("managed", Source::Queue("selected-errors".into())),
        ] {
            connection.attach_postgres_dead_letter_recovery(
                &mut host, tenant, RestartPolicy::NEVER, source, store.clone(),
                PostgresRecoveryBinding { source: format!("servicebus-{tenant}"), tenant: tenant.into(), destination: "orders".into() },
            )?;
        }
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        let observed = timeout(WAIT, async {
            while completed.load(Ordering::Acquire) != 3 {
                sleep(Duration::from_millis(25)).await;
            }
        }).await;
        handle.shutdown();
        timeout(WAIT, task).await??
            .map_err(|error| format!("recovery Host: {error:?}; snapshot: {:?}", handle.snapshot()))?;
        observed.map_err(|error| format!("waiting for recoveries ({} confirmed): {error}", completed.load(Ordering::Acquire)))?;
        let query = DeadLetterQuery { limit: 3, after: 0, destination: None, contract: None, error_code: None };
        let mut managed_id = None;
        for (tenant, original) in [("queue", queue), ("subscription", sub), ("managed", managed)] {
            let records = store.search_dead_letters(tenant, &query).await?.items;
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.envelope.to_vec()?, original.to_vec()?);
            let diagnostics = store.recovered_dead_letter_diagnostics(tenant, record.id).await?.ok_or("missing native diagnostics")?;
            if tenant == "managed" {
                assert_eq!(diagnostics["exception-type"], "ManagedFixture");
                assert_eq!(diagnostics["exception-message"], "managed rejected original");
                assert_eq!(diagnostics["exception-stack"], "fixture stack");
                assert_eq!(diagnostics["original-destination"], "source-orders");
                managed_id = Some(record.id);
            } else {
                assert_eq!(diagnostics["dead-letter-reason"], "StoreFixture");
                assert_eq!(diagnostics["exception-type"], "StoreFixture");
                assert_eq!(diagnostics["dead-letter-description"], "the receiver rejected the message");
            }
        }
        assert!(store.search_dead_letters("spoofed", &query).await?.items.is_empty());
        let mut untouched = connection.receiver(Source::Queue("configured-only-errors".into()), None, 0).await
            .map_err(|error| format!("attach untouched receiver: {error:?}"))?;
        let mut remaining = untouched.receive(1, WAIT).await
            .map_err(|error| format!("read untouched queue: {error:?}"))?;
        assert_eq!(remaining.pop().ok_or("untouched original is missing")?.decode()?.id(), neighbor.id());
        untouched.close().await
            .map_err(|error| format!("close untouched receiver: {error:?}"))?;
        let id = managed_id.ok_or("missing managed job")?;
        assert!(!store.replay_dead_letter_bounded("queue", id, "operator", "repair", Utc::now()).await?);
        assert!(store.replay_dead_letter_bounded("managed", id, "operator", "repair", Utc::now()).await?);
        sqlx::query("CREATE TABLE servicebus_recovery_effect(tenant text, value bigint)").execute(&pool).await?;
        let mut worker = Worker::new(store.clone(), RetryPolicy::default());
        worker.handle::<Order, _>("orders", Codecs::default(), |Order { number }, scope| Box::pin(async move {
            let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
            sqlx::query("INSERT INTO servicebus_recovery_effect VALUES ($1,$2)")
                .bind(tenant).bind(i64::from(number)).execute(scope.connection()).await.map_err(|_| HandlerFailure::Retry)?;
            Ok(())
        }))?;
        assert_eq!(worker.run_once(4).await?, 1);
        let effects: Vec<(String, i64)> = sqlx::query_as("SELECT tenant,value FROM servicebus_recovery_effect").fetch_all(&pool).await?;
        assert_eq!(effects, [("managed".into(), 31)]);
        println!("native_queue_and_subscription=true managed_queue=true confirmed_after_commit=3 neighbor_untouched=true scoped_replay_effects=1");
        connection.close().await
            .map_err(|error| format!("close Switchyard connection: {error:?}"))?;
        Ok(())
    }.await;
    node.close().await;
    pool.close().await;
    result
}

use std::future::pending;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_messaging::{
    BusBuilder, BusError, IngressError, JsonIngress, LocalQueue, MessageBus, QueueError, QueueMode,
    QueueSettings, TrustedOrigin,
};
use raddle_postgres::{DeadLetterQuery, Store};
use raddle_servicebus::{
    AckOutcome, Connection, DeadLetterDefaults, FailedDelivery, FailedDeliveryMode,
    NativeAckOptions, PostgresRecoveryBinding, Source,
};
use sqlx::PgPool;
use sw_domain::{CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig};
use sw_protocol::BrokerRejection;
use sw_server::{BrokerHandle, TimerWorker};
use sw_storage::MemoryStore;

use super::{CONNECTION, Node, Order, TestResult};

const WAIT: Duration = Duration::from_secs(4);
const REASON: &str = "InvalidOrder";
const DESCRIPTION: &str = "The handler rejected this order";
const FALLBACK_SOURCE: &str = "source-disabled";
const REFUSED_QUEUE: &str = "refused-errors";
const DEFAULT: &str = "wolverine-dead-letter-queue";
const PREFIXED: &str = "fixture.wolverine-dead-letter-queue";
const TRANSPORT: &str = "transport-errors";
const NAMED: &str = "named-errors";

#[derive(Clone)]
struct Witness {
    broker: BrokerHandle,
    pool: PgPool,
    events: Arc<Mutex<Vec<String>>>,
}

impl sw_protocol::Broker for Witness {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let target = entity.as_str().to_owned();
        let copy = matches!(
            command,
            CommandKind::Send { .. } | CommandKind::SendBatch { .. }
        ) && [DEFAULT, PREFIXED, TRANSPORT, NAMED, REFUSED_QUEUE]
            .contains(&target.as_str());
        if copy && target == REFUSED_QUEUE {
            return Err(BrokerRejection::Unavailable(
                "fixture refused error copy".into(),
            ));
        }
        let completing =
            matches!(command, CommandKind::Complete { .. }) && target.starts_with("source-");
        let checking_store = completing && target == FALLBACK_SOURCE;
        if checking_store {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM raddle_jobs WHERE tenant='trusted-tenant' AND status='dead'",
            )
            .fetch_one(&self.pool)
            .await
            .expect("observe committed Store admission");
            assert_eq!(count, 1);
        }
        let result = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await?;
        if copy {
            assert!(matches!(
                result,
                CommandOutcome::Sent { .. } | CommandOutcome::BatchSent { stored: 1, .. }
            ));
            self.events.lock().unwrap().push(format!("copy:{target}"));
        }
        if completing {
            assert!(matches!(result, CommandOutcome::Completed));
            let mut events = self.events.lock().unwrap();
            // The SDK can submit link cleanup after management confirmation.
            // Check storage on each submission; record only accepted settlement.
            if checking_store {
                events.push("store:committed".into());
            }
            events.push(format!("complete:{target}"));
        }
        Ok(result)
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        self.broker.deliverable(namespace, entity).await;
    }
}

fn handler_bus() -> TestResult<MessageBus> {
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("orders", queue)?;
    bus.route::<Order>("orders")?;
    bus.handle::<Order, _, _>("orders", |_, context| async move {
        assert_eq!(context.origin().tenant(), "trusted-tenant");
        Err(QueueError::Handler)
    })?;
    Ok(bus.build())
}

async fn failed_handler(bus: &MessageBus, original: Envelope) -> Result<(), FailedDelivery> {
    let origin = TrustedOrigin::authenticated("trusted-tenant", "configured-source", None).unwrap();
    let ingress = JsonIngress::new(Default::default());
    let result = bus
        .receive(
            &ingress,
            &original.to_vec().unwrap(),
            origin,
            Utc::now(),
            true,
        )
        .await;
    assert!(
        matches!(
            result,
            Err(IngressError::Admission(BusError::Queue(
                QueueError::Handler
            )))
        ),
        "expected the registered handler to refuse the original: {result:?}"
    );
    Err(FailedDelivery {
        exception_type: REASON.into(),
        exception_message: DESCRIPTION.into(),
        exception_stack: Some("redacted fixture stack".into()),
    })
}

async fn process(
    connection: &Connection,
    source: &str,
    mode: FailedDeliveryMode,
    defaults: DeadLetterDefaults,
) -> TestResult<(Envelope, AckOutcome)> {
    let bus = handler_bus()?;
    let publisher = connection
        .publisher([("orders".into(), source.into())])
        .await?;
    let original = Envelope::encode(&Order { number: 17 })?;
    publisher.publish("orders", &original).await?;
    let settings = NativeAckOptions {
        parallelism: 1,
        capacity: Some(1),
        receive_wait: WAIT,
        ..Default::default()
    };
    let mut receiver = connection
        .failed_delivery_receiver(Source::Queue(source.into()), settings, mode, defaults)
        .await?;
    let batch = receiver
        .process_batch(pending(), |envelope| failed_handler(&bus, envelope))
        .await?;
    let [receipt] = batch.receipts.as_slice() else {
        return Err("expected one handler outcome".into());
    };
    assert_eq!(receipt.id, Some(original.id()));
    receiver.close().await?;
    publisher.close().await?;
    Ok((original, receipt.outcome))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable PostgreSQL and the selected Switchyard fixture"]
async fn managed_and_disabled_failure_routes_preserve_source_custody() -> TestResult {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let store = Store::new(pool.clone());
    store.migrate().await?;
    let events = Arc::new(Mutex::new(Vec::new()));
    let node = Node::start_with_broker(MemoryStore::default(), |broker| Witness {
        broker,
        pool: pool.clone(),
        events: events.clone(),
    })
    .await?;
    let result = async {
        for entity in [
            "source-default", "source-prefixed", "source-transport", "source-named",
            FALLBACK_SOURCE, "source-refused", DEFAULT, PREFIXED, TRANSPORT, NAMED, REFUSED_QUEUE,
        ] {
            node.broker.handle().submit_blocking(
                NamespaceName::new("raddle")?,
                EntityPath::new(entity)?,
                CommandKind::CreateQueue { config: QueueConfig::default() },
            )?;
        }
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        for (source, transport, prefix, override_queue, target) in [
            ("source-default", None, None, None, DEFAULT),
            ("source-prefixed", None, Some("fixture"), None, PREFIXED),
            ("source-transport", Some(TRANSPORT), Some("unused"), None, TRANSPORT),
            ("source-named", Some(TRANSPORT), Some("unused"), Some(NAMED), NAMED),
        ] {
            events.lock().unwrap().clear();
            let (original, outcome) = process(&connection, source,
                FailedDeliveryMode::Managed { queue: override_queue.map(str::to_owned) },
                DeadLetterDefaults { queue: transport.map(str::to_owned), system_queue_prefix: prefix.map(str::to_owned) },
            ).await?;
            assert_eq!(outcome, AckOutcome::Completed);
            assert_eq!(*events.lock().unwrap(), [format!("copy:{target}"), format!("complete:{source}")]);
            let mut reader = connection.receiver(Source::Queue(target.into()), None, 0).await?;
            let mut copy = reader.receive(1, WAIT).await?.pop().ok_or("missing managed copy")?;
            assert_eq!(copy.data_body()?, original.to_vec()?);
            let meta = copy.dead_letter_metadata();
            assert_eq!(meta.exception_type, Some(REASON));
            assert_eq!(meta.exception_message, Some(DESCRIPTION));
            assert_eq!(meta.exception_stack, Some("redacted fixture stack"));
            assert_eq!(meta.original_destination, Some(source));
            chrono::DateTime::parse_from_rfc3339(meta.failed_at.ok_or("missing failure time")?)?;
            reader.complete(&mut copy).await?;
            reader.close().await?;
        }

        events.lock().unwrap().clear();
        let (original, outcome) = process(&connection, FALLBACK_SOURCE,
            FailedDeliveryMode::Disabled {
                store: store.clone(),
                binding: PostgresRecoveryBinding { source: FALLBACK_SOURCE.into(), tenant: "trusted-tenant".into(), destination: "orders".into() },
            },
            DeadLetterDefaults { queue: Some(TRANSPORT.into()), system_queue_prefix: Some("unused".into()) },
        ).await?;
        assert_eq!(outcome, AckOutcome::Completed);
        assert_eq!(*events.lock().unwrap(), ["store:committed", "complete:source-disabled"]);
        let found = store.search_dead_letters("trusted-tenant", &DeadLetterQuery {
            limit: 1, after: 0, destination: None, contract: None, error_code: None,
        }).await?.items.pop().ok_or("missing Store original")?;
        assert_eq!(found.envelope.to_vec()?, original.to_vec()?);

        events.lock().unwrap().clear();
        let (original, outcome) = process(&connection, "source-refused",
            FailedDeliveryMode::Managed { queue: Some(REFUSED_QUEUE.into()) }, DeadLetterDefaults::default()).await?;
        assert_eq!(outcome, AckOutcome::LeftUnsettled);
        assert!(events.lock().unwrap().is_empty());
        node.clock.advance(120_000);
        TimerWorker::new(&node.broker.handle()).sweep_once()?;
        let mut retained = connection.receiver(Source::Queue("source-refused".into()), None, 0).await?;
        let mut held = retained.receive(1, WAIT).await?.pop().ok_or("source receipt was lost after refusing the copy")?;
        assert_eq!(held.data_body()?, original.to_vec()?);
        retained.complete(&mut held).await?;
        retained.close().await?;
        connection.close().await?;
        println!("default_prefix_transport_and_named=true managed_copy_confirmed_before_source_complete=true disabled_store_before_complete=true refused_copy_retained_original=true");
        Ok(())
    }.await;
    node.close().await;
    pool.close().await;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the retained standalone broker with rich native settlement"]
async fn inline_failure_uses_the_source_subqueue_and_ignores_managed_default() -> TestResult {
    let address: std::net::SocketAddr = std::env::var("RADDLE_RICH_FIXTURE_AMQP")?.parse()?;
    assert!(address.ip().is_loopback());
    let config = std::fs::read_to_string(std::env::var("RADDLE_RICH_FIXTURE_CONNECTION_FILE")?)?;
    let connection = Connection::emulator(config.trim(), address).await?;
    let (original, outcome) = process(
        &connection,
        "orders",
        FailedDeliveryMode::Inline,
        DeadLetterDefaults {
            queue: Some("unprovisioned-managed-queue".into()),
            system_queue_prefix: Some("unused".into()),
        },
    )
    .await?;
    assert_eq!(outcome, AckOutcome::DeadLettered);
    let mut reader = connection
        .receiver(Source::DeadLetters("orders".into()), None, 0)
        .await?;
    let mut failed = reader
        .receive(1, WAIT)
        .await?
        .pop()
        .ok_or("missing native original")?;
    assert_eq!(failed.data_body()?, original.to_vec()?);
    let metadata = failed.dead_letter_metadata();
    assert_eq!(metadata.reason, Some(REASON));
    assert_eq!(metadata.description, Some(DESCRIPTION));
    assert_eq!(metadata.exception_type, Some(REASON));
    assert_eq!(metadata.original_destination, Some("orders"));
    reader.complete(&mut failed).await?;
    reader.close().await?;
    connection.close().await?;
    println!(
        "native_source_subqueue=true ignored_managed_default=true rich_original_confirmed=true"
    );
    Ok(())
}

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::{Connection, Error, HeldMessage, RecoveryOutcome, Source};
use sw_domain::{CommandKind, CommandOutcome, EntityPath, NamespaceName};
use sw_protocol::BrokerRejection;
use sw_server::{BrokerHandle, TimerWorker};
use sw_storage::MemoryStore;
use tokio::sync::Notify;

use super::{CONNECTION, Node, Order, TestResult};

const OPERATION: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_secs(2);

struct Witness {
    sink_confirmed: AtomicBool,
    hold_confirmation: bool,
    completions: AtomicUsize,
    committed: Notify,
    release: Notify,
}

impl Witness {
    async fn start(hold_confirmation: bool) -> TestResult<(Node, Arc<Self>)> {
        let witness = Arc::new(Self {
            sink_confirmed: AtomicBool::new(false),
            hold_confirmation,
            completions: AtomicUsize::new(0),
            committed: Notify::new(),
            release: Notify::new(),
        });
        let node = Node::start_with_broker(MemoryStore::default(), |broker| Observe {
            broker,
            witness: Arc::clone(&witness),
        })
        .await?;
        Ok((node, witness))
    }
}

#[derive(Clone)]
struct Observe {
    broker: BrokerHandle,
    witness: Arc<Witness>,
}

impl sw_protocol::Broker for Observe {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let completing =
            entity.is_dead_letter_queue() && matches!(command, CommandKind::Complete { .. });
        if completing {
            assert!(
                self.witness.sink_confirmed.load(Ordering::Acquire),
                "completed without durable custody"
            );
            self.witness.completions.fetch_add(1, Ordering::Relaxed);
        }
        let outcome = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await?;
        if completing && self.witness.hold_confirmation {
            assert!(matches!(outcome, CommandOutcome::Completed));
            self.witness.committed.notify_one();
            self.witness.release.notified().await;
        }
        Ok(outcome)
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        sw_protocol::Broker::deliverable(&self.broker, namespace, entity).await;
    }
}

fn commit_file(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(body)?;
    file.sync_all()?;
    File::open(path.parent().expect("fixture directory"))?.sync_all()?;
    Ok(())
}

async fn seed(connection: &Connection, entity: &str, source: Source) -> TestResult<Envelope> {
    let publisher = connection
        .publisher([("send".into(), entity.into())])
        .await?;
    let envelope = Envelope::encode(&Order { number: 7 })?;
    publisher.publish("send", &envelope).await?;
    publisher.close().await?;
    let mut receiver = connection
        .receiver(source, None, 0)
        .await
        .map_err(|error| format!("open primary: {error}"))?;
    let mut received = receiver.receive(1, WAIT).await?;
    receiver
        .dead_letter(
            received.first_mut().ok_or("missing original")?,
            "recovery-fixture",
        )
        .await
        .map_err(|error| format!("transfer to dead-letter subqueue: {error}"))?;
    receiver.close().await?;
    Ok(envelope)
}

fn check_original(message: &HeldMessage, envelope: &Envelope) {
    assert_eq!(message.decode().expect("test envelope").id(), envelope.id());
    assert_eq!(
        message.native_message_id().as_deref(),
        Some(envelope.id().to_string().as_str())
    );
    assert_eq!(
        message.dead_letter_metadata().reason,
        Some("recovery-fixture")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_and_subscription_recover_originals_after_an_unconfirmed_sink_commit() -> TestResult {
    let fixtures = [
        (
            "orders",
            Source::Queue("orders".into()),
            Source::DeadLetters("orders".into()),
        ),
        (
            "events",
            Source::Subscription {
                topic: "events".into(),
                subscription: "audit".into(),
            },
            Source::SubscriptionDeadLetters {
                topic: "events".into(),
                subscription: "audit".into(),
            },
        ),
    ];
    for (entity, primary, dead) in fixtures {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("committed");
        let (node, witness) = Witness::start(false).await?;
        let result = tokio::time::timeout(Duration::from_secs(25), async {
            let connection = Connection::emulator(CONNECTION, node.address).await?;
            assert!(matches!(
                connection
                    .dead_letter_recovery(primary.clone(), OPERATION)
                    .await,
                Err(Error::Invalid(_))
            ));
            let original = seed(&connection, entity, primary)
                .await
                .map_err(|error| format!("seed {entity}: {error}"))?;
            let mut recovery = connection
                .dead_letter_recovery(dead.clone(), OPERATION)
                .await
                .map_err(|error| format!("open {entity} dead-letter recovery: {error}"))?;
            let outcome = recovery
                .recover_one(WAIT, async |message| {
                    check_original(message, &original);
                    commit_file(&path, message.data_body().expect("fixture body"))
                        .expect("sink write");
                    Err("sink response lost")
                })
                .await
                .map_err(|error| format!("first {entity} handoff: {error}"))?;
            assert_eq!(
                outcome,
                Some(RecoveryOutcome::SinkError("sink response lost"))
            );
            assert_eq!(witness.completions.load(Ordering::Relaxed), 0);
            drop(recovery);
            drop(connection);

            node.clock.advance(120_000);
            let broker = node.broker.handle();
            TimerWorker::new(&broker).sweep_once()?;
            let restarted = Connection::emulator(CONNECTION, node.address).await?;
            let mut recovery = restarted
                .dead_letter_recovery(dead, OPERATION)
                .await
                .map_err(|error| format!("reopen {entity} dead-letter recovery: {error}"))?;
            let outcome = recovery
                .recover_one(WAIT, async |message| {
                    check_original(message, &original);
                    assert_eq!(fs::read(&path)?, message.data_body()?);
                    witness.sink_confirmed.store(true, Ordering::Release);
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
                })
                .await
                .map_err(|error| format!("second {entity} handoff: {error}"))?;
            assert!(
                matches!(outcome, Some(RecoveryOutcome::Recovered)),
                "{entity}: {outcome:?}"
            );
            assert_eq!(witness.completions.load(Ordering::Relaxed), 1);
            assert_eq!(
                recovery
                    .recover_one(Duration::from_millis(200), async |_| -> Result<(), ()> {
                        panic!("confirmed dead letter was delivered again")
                    })
                    .await?,
                None
            );
            recovery.close().await?;
            restarted.close().await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await;
        node.close().await;
        result??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_broker_confirmation_after_durable_custody_remains_uncertain() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("committed");
    let (node, witness) = Witness::start(true).await?;
    let result = tokio::time::timeout(Duration::from_secs(25), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let original = seed(&connection, "orders", Source::Queue("orders".into())).await?;
        let source = Source::DeadLetters("orders".into());
        let mut recovery = connection
            .dead_letter_recovery(source.clone(), OPERATION)
            .await?;
        let outcome = recovery
            .recover_one(WAIT, async |message| {
                check_original(message, &original);
                commit_file(&path, message.data_body().expect("fixture body"))?;
                witness.sink_confirmed.store(true, Ordering::Release);
                Ok::<_, std::io::Error>(())
            })
            .await?;
        assert!(
            matches!(outcome, Some(RecoveryOutcome::SettlementUnconfirmed)),
            "{outcome:?}"
        );
        tokio::time::timeout(WAIT, witness.committed.notified())
            .await
            .map_err(|_| "the broker did not commit the completion")?;
        assert_eq!(fs::read(&path)?, original.to_vec()?);
        witness.release.notify_one();
        recovery
            .close()
            .await
            .map_err(|error| format!("retire uncertain receiver: {error}"))?;
        let restarted = Connection::emulator(CONNECTION, node.address).await?;
        let mut verifier = tokio::time::timeout(WAIT, restarted.receiver(source, None, 0))
            .await
            .map_err(|_| "open independent verifier timed out")??;
        assert!(
            verifier
                .receive(1, Duration::from_millis(250))
                .await?
                .is_empty()
        );
        verifier.close().await?;
        assert_eq!(witness.completions.load(Ordering::Relaxed), 1);
        restarted.close().await?;
        let _ = tokio::time::timeout(WAIT, connection.close()).await;
        Ok(())
    })
    .await;
    witness.release.notify_one();
    node.close().await;
    result?
}

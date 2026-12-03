//! Broker-owned handler retries over the public ordinary-queue driver.

use std::future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::{
    AckDisposition, AckOutcome, Connection, NativeAckOptions, Receiver, Source,
};
use sw_domain::{BrokerError, CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig};
use sw_protocol::BrokerRejection;
use sw_server::{BrokerHandle, ManualClock, TimerWorker};
use sw_storage::MemoryStore;
use tokio::sync::Notify;

use super::{CONNECTION, Node, Order, TestResult};

const WAIT: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_millis(150);
const RETRY_DELAY: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug)]
enum Fault {
    None,
    RefuseSchedule,
    WithholdSchedule,
    WithholdCompletion,
}

#[derive(Clone)]
struct Schedule {
    native_id: String,
    due: u64,
    stored: u32,
    sequence: Option<i64>,
}

#[derive(Default)]
struct Events {
    schedules: Mutex<Vec<Schedule>>,
    completions: AtomicUsize,
    cancellations: AtomicUsize,
    reply: Notify,
}

#[derive(Clone)]
struct Witness {
    broker: BrokerHandle,
    events: Arc<Events>,
    fault: Fault,
}

impl sw_protocol::Broker for Witness {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let scheduled = match &command {
            CommandKind::SendBatch { messages } => messages
                .first()
                .and_then(|input| Some((input.message_id.clone(), input.scheduled_enqueue_at?))),
            _ => None,
        };
        let first_completion = matches!(command, CommandKind::Complete { .. })
            && self.events.completions.fetch_add(1, Ordering::Relaxed) == 0;
        if first_completion && matches!(self.fault, Fault::None | Fault::WithholdCompletion) {
            assert!(
                self.events
                    .schedules
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|schedule| schedule.stored == 1),
                "original completion preceded retry custody"
            );
        }
        if matches!(command, CommandKind::CancelScheduled { .. }) {
            self.events.cancellations.fetch_add(1, Ordering::Relaxed);
        }
        if let (Some((native_id, due)), Fault::RefuseSchedule) = (&scheduled, self.fault) {
            self.events.schedules.lock().unwrap().push(Schedule {
                native_id: native_id.clone(),
                due: due.as_millis(),
                stored: 0,
                sequence: None,
            });
            return Err(BrokerRejection::Refused(BrokerError::QueueNotFound));
        }
        let outcome = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await?;
        if let Some((native_id, due)) = scheduled {
            let CommandOutcome::BatchSent { sequences, stored } = &outcome else {
                panic!("unexpected schedule outcome: {outcome:?}");
            };
            self.events.schedules.lock().unwrap().push(Schedule {
                native_id,
                due: due.as_millis(),
                stored: *stored,
                sequence: Some(i64::try_from(sequences[0].as_u64()).unwrap()),
            });
            if matches!(self.fault, Fault::WithholdSchedule) {
                self.events.reply.notified().await;
            }
        }
        if first_completion && matches!(self.fault, Fault::WithholdCompletion) {
            assert!(matches!(outcome, CommandOutcome::Completed));
            self.events.reply.notified().await;
        }
        Ok(outcome)
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        sw_protocol::Broker::deliverable(&self.broker, namespace, entity).await;
    }
}

async fn fixture(fault: Fault) -> TestResult<(Node, Arc<Events>)> {
    let events = Arc::new(Events::default());
    let clock = ManualClock::at(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis()
            .try_into()?,
    );
    let config = QueueConfig {
        lock_duration_millis: 30_000,
        requires_duplicate_detection: true,
        ..QueueConfig::default()
    };
    let node = Node::start_with_clock(MemoryStore::default(), clock, config, |broker| Witness {
        broker,
        fault,
        events: Arc::clone(&events),
    })
    .await?;
    Ok((node, events))
}

fn options() -> NativeAckOptions {
    NativeAckOptions {
        parallelism: 1,
        capacity: Some(1),
        lock_duration: Duration::from_secs(30),
        receive_wait: WAIT,
        operation_timeout: Duration::from_secs(2),
        ..NativeAckOptions::default()
    }
}

fn source() -> Source {
    Source::Queue("orders".into())
}

async fn seed(connection: &Connection, same_id_control: bool) -> TestResult<Envelope> {
    let envelope = Envelope::encode(&Order { number: 42 })?
        .with_header("tenant".into(), "fixture-tenant".into())?;
    let publisher = connection
        .publisher([("send".into(), "orders".into())])
        .await?;
    publisher.publish("send", &envelope).await?;
    if same_id_control {
        // The broker acknowledges this management call even though its
        // duplicate detector suppresses a message with the original native ID.
        publisher
            .schedule_after("send", &envelope, RETRY_DELAY)
            .await?;
    }
    publisher.close().await?;
    Ok(envelope)
}

async fn take(reader: &mut Receiver, original: &Envelope, native_id: &str) -> TestResult {
    let mut held = reader
        .receive(1, WAIT)
        .await?
        .pop()
        .ok_or("missing delivery")?;
    assert_eq!(held.decode()?.to_vec()?, original.to_vec()?);
    assert_eq!(held.native_message_id().as_deref(), Some(native_id));
    reader.complete(&mut held).await?;
    Ok(())
}

async fn after_due(
    node: &Node,
    reader: &mut Receiver,
    retry: &Schedule,
    original: &Envelope,
) -> TestResult {
    let broker = node.broker.handle();
    let timers = TimerWorker::new(&broker);
    node.clock.set(retry.due - 1);
    assert_eq!(timers.sweep_once()?.scheduled_activated, 0);
    assert!(reader.receive(1, IDLE).await?.is_empty());
    node.clock.advance(1);
    assert_eq!(timers.sweep_once()?.scheduled_activated, retry.stored);
    if retry.stored == 1 {
        take(reader, original, &retry.native_id).await?;
    }
    assert!(reader.receive(1, IDLE).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_survives_receiver_shutdown_and_bypasses_original_message_id_deduplication()
-> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let original = seed(&connection, true).await?;
        let mut native = connection
            .native_ack_queue_with_scheduled_retry("orders".into(), options())
            .await?;
        let report = native
            .process_batch(future::pending(), |_| async {
                AckDisposition::RetryAfter(RETRY_DELAY)
            })
            .await?;
        let schedules = events.schedules.lock().unwrap().clone();
        let [control, retry] = schedules.as_slice() else {
            panic!("expected one same-ID control and one actual retry");
        };
        assert_eq!(control.native_id, original.id().to_string());
        assert_eq!(control.stored, 0);
        assert_eq!(retry.stored, 1);
        assert_ne!(retry.native_id, control.native_id);
        let sequence_number = retry.sequence.unwrap();
        assert_eq!(report.receipts.len(), 1);
        assert_eq!(report.receipts[0].id, Some(original.id()));
        assert_eq!(
            report.receipts[0].outcome,
            AckOutcome::RetryScheduled { sequence_number }
        );
        assert_eq!(events.completions.load(Ordering::Relaxed), 1);
        native.close().await?;
        connection.close().await?;

        let restarted = Connection::emulator(CONNECTION, node.address).await?;
        let mut reader = restarted.receiver(source(), None, 0).await?;
        after_due(&node, &mut reader, retry, &original).await?;
        reader.close().await?;
        restarted.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_or_unconfirmed_schedule_never_completes_the_original() -> TestResult {
    for fault in [Fault::RefuseSchedule, Fault::WithholdSchedule] {
        let (node, events) = fixture(fault).await?;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            let connection = Connection::emulator(CONNECTION, node.address).await?;
            let original = seed(&connection, false).await?;
            let mut native = connection
                .native_ack_queue_with_scheduled_retry("orders".into(), options())
                .await?;
            let report = native
                .process_batch(future::pending(), |_| async {
                    AckDisposition::RetryAfter(RETRY_DELAY)
                })
                .await?;
            assert_eq!(report.receipts.len(), 1);
            assert_eq!(
                report.receipts[0].outcome,
                AckOutcome::RetryScheduleUnconfirmed
            );
            assert_eq!(events.completions.load(Ordering::Relaxed), 0);
            let schedules = events.schedules.lock().unwrap().clone();
            let [retry] = schedules.as_slice() else {
                panic!("retried or missed the schedule");
            };
            assert_eq!(
                retry.stored,
                u32::from(matches!(fault, Fault::WithholdSchedule))
            );
            assert_eq!(events.cancellations.load(Ordering::Relaxed), 0);
            events.reply.notify_one();
            // A session with a failed management request need not retire
            // cleanly. Observe custody from a fresh connection after loss.
            drop(native);
            drop(connection);
            // Release the original lock well before any accepted copy is due.
            node.clock.advance(35_000);
            assert_eq!(
                TimerWorker::new(&node.broker.handle())
                    .sweep_once()?
                    .scheduled_activated,
                0
            );
            let restarted = Connection::emulator(CONNECTION, node.address).await?;
            let mut reader = restarted.receiver(source(), None, 0).await?;
            take(&mut reader, &original, &original.id().to_string())
                .await
                .map_err(|error| format!("{fault:?}: retained original: {error}"))?;
            after_due(&node, &mut reader, retry, &original)
                .await
                .map_err(|error| format!("{fault:?}: after due: {error}"))?;
            reader.close().await?;
            restarted.close().await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await;
        events.reply.notify_one();
        node.close().await;
        result??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unconfirmed_completion_reports_the_confirmed_schedule_identity() -> TestResult {
    let (node, events) = fixture(Fault::WithholdCompletion).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let original = seed(&connection, false).await?;
        let mut native = connection
            .native_ack_queue_with_scheduled_retry("orders".into(), options())
            .await?;
        let report = native
            .process_batch(future::pending(), |_| async {
                AckDisposition::RetryAfter(RETRY_DELAY)
            })
            .await?;
        let schedules = events.schedules.lock().unwrap().clone();
        let [retry] = schedules.as_slice() else {
            panic!("retried or missed the schedule");
        };
        assert_eq!(retry.stored, 1);
        assert_eq!(
            report.receipts[0].outcome,
            AckOutcome::RetryCompletionUnconfirmed {
                sequence_number: retry.sequence.unwrap(),
            }
        );
        assert_eq!(events.completions.load(Ordering::Relaxed), 1);
        assert_eq!(events.cancellations.load(Ordering::Relaxed), 0);
        events.reply.notify_one();
        native.close().await?;
        let restarted = Connection::emulator(CONNECTION, node.address).await?;
        let mut reader = restarted.receiver(source(), None, 0).await?;
        after_due(&node, &mut reader, retry, &original).await?;
        reader.close().await?;
        restarted.close().await?;
        let _ = tokio::time::timeout(WAIT, connection.close()).await;
        Ok(())
    })
    .await;
    events.reply.notify_one();
    node.close().await;
    result?
}

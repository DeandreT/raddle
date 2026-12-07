//! Broker-owned handler retries over the public ordinary-queue driver.

#[path = "scheduled_retry/detach.rs"]
mod detach;

use std::future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_servicebus::{
    AckDisposition, AckOutcome, Connection, NativeAckOptions, Receiver, Source,
};
use sw_domain::{BrokerError, CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig};
use sw_protocol::BrokerRejection;
use sw_server::{BrokerHandle, Clock, ManualClock, TimerWorker};
use sw_storage::MemoryStore;
use tokio::sync::Notify;

use self::detach::DetachProxy;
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

#[derive(Clone, Debug)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_reopens_after_a_schedule_reply_link_detaches() -> TestResult {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        node.broker.handle().submit_blocking(
            NamespaceName::new("raddle")?,
            EntityPath::new("healthy")?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
        let proxy = DetachProxy::start(node.address).await?;
        let connection = Connection::emulator(CONNECTION, proxy.address)
            .await
            .map_err(|e| format!("publisher connection through proxy: {e}"))?;
        let publisher = connection
            .publisher([
                ("orders".into(), "orders".into()),
                ("healthy".into(), "healthy".into()),
            ])
            .await
            .map_err(|e| format!("open publisher: {e}"))?;
        let first = Envelope::encode(&Order { number: 1 })?;
        let second = Envelope::encode(&Order { number: 2 })?;
        let healthy = Envelope::encode(&Order { number: 3 })?;
        let due = UNIX_EPOCH + Duration::from_millis(node.clock.now().as_millis()) + RETRY_DELAY;
        assert!(matches!(
            publisher.schedule_at("orders", &first, due).await,
            Err(TransportError::Transient)
        ));
        assert!(proxy.fired.load(Ordering::Relaxed));
        // This is a separate route on the exact same socket, before repair.
        publisher
            .schedule_at("healthy", &healthy, due)
            .await
            .map_err(|e| format!("healthy schedule: {e:?}"))?;
        let second_handle = publisher
            .schedule_at("orders", &second, due)
            .await
            .map_err(|e| format!("second schedule: {e:?}"))?;
        let schedules = events.schedules.lock().unwrap().clone();
        let [a, other, b] = schedules.as_slice() else {
            panic!("expected exactly one dispatch per explicit schedule");
        };
        assert_eq!(a.native_id, first.id().to_string());
        assert_eq!(other.native_id, healthy.id().to_string());
        assert_eq!(b.native_id, second.id().to_string());
        assert!(schedules.iter().all(|schedule| schedule.stored == 1));
        assert_ne!(a.sequence, b.sequence);
        assert_eq!(events.cancellations.load(Ordering::Relaxed), 0);

        // Cancel the known second handle only after witnessing the three
        // schedules. Delivery of the first proves the handle names the second.
        publisher.cancel_scheduled(&second_handle).await?;
        publisher.close().await?;
        connection.close().await?;
        node.clock.set(a.due);
        assert_eq!(
            TimerWorker::new(&node.broker.handle())
                .sweep_once()?
                .scheduled_activated,
            2
        );
        let reader_connection = Connection::emulator(CONNECTION, node.address).await?;
        let mut orders = reader_connection.receiver(source(), None, 0).await?;
        let mut other_queue = reader_connection
            .receiver(Source::Queue("healthy".into()), None, 0)
            .await?;
        take(&mut orders, &first, &a.native_id).await?;
        take(&mut other_queue, &healthy, &other.native_id).await?;
        assert!(orders.receive(1, IDLE).await?.is_empty());
        orders.close().await?;
        other_queue.close().await?;

        let terminal = reader_connection
            .publisher([("orders".into(), "orders".into())])
            .await?;
        reader_connection.close().await?;
        for _ in 0..2 {
            let message = Envelope::encode(&Order { number: 4 })?;
            assert!(matches!(
                tokio::time::timeout(
                    WAIT,
                    terminal.schedule_after("orders", &message, RETRY_DELAY)
                )
                .await?,
                Err(TransportError::Transient)
            ));
        }
        assert_eq!(events.schedules.lock().unwrap().len(), 3);
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dedicated_retry_sender_recovers_for_the_next_native_ack_batch() -> TestResult {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let seeder = Connection::emulator(CONNECTION, node.address).await?;
        let first = seed(&seeder, false).await?;
        let second = seed(&seeder, false).await?;
        seeder.close().await?;
        let proxy = DetachProxy::start(node.address).await?;
        let connection = Connection::emulator(CONNECTION, proxy.address)
            .await
            .map_err(|e| format!("NativeAck connection through proxy: {e}"))?;
        let mut receiver = connection
            .native_ack_queue_with_scheduled_retry("orders".into(), options())
            .await
            .map_err(|e| format!("open NativeAck: {e}"))?;
        let retry = |_| async { AckDisposition::RetryAfter(RETRY_DELAY) };
        let uncertain = receiver
            .process_batch(future::pending(), retry)
            .await
            .map_err(|e| format!("first NativeAck batch: {e}"))?;
        assert_eq!(uncertain.receipts[0].id, Some(first.id()));
        assert_eq!(
            uncertain.receipts[0].outcome,
            AckOutcome::RetryScheduleUnconfirmed
        );
        assert!(proxy.fired.load(Ordering::Relaxed));
        assert_eq!(events.completions.load(Ordering::Relaxed), 0);
        let confirmed = receiver
            .process_batch(future::pending(), retry)
            .await
            .map_err(|e| format!("second NativeAck batch: {e}"))?;
        let schedules = events.schedules.lock().unwrap().clone();
        let [a, b] = schedules.as_slice() else {
            panic!("expected two distinct explicit retry dispatches: {schedules:?}; {confirmed:?}");
        };
        assert_eq!(confirmed.receipts[0].id, Some(second.id()));
        assert_eq!(
            confirmed.receipts[0].outcome,
            AckOutcome::RetryScheduled {
                sequence_number: b.sequence.unwrap(),
            }
        );
        assert_eq!((a.stored, b.stored), (1, 1));
        assert_ne!(a.sequence, b.sequence);
        assert_ne!(a.native_id, b.native_id);
        assert_eq!(events.completions.load(Ordering::Relaxed), 1);
        assert_eq!(events.cancellations.load(Ordering::Relaxed), 0);
        receiver
            .close()
            .await
            .map_err(|e| format!("close NativeAck: {e}"))?;
        connection
            .close()
            .await
            .map_err(|e| format!("close NativeAck connection: {e}"))?;

        node.clock.set(a.due.max(b.due));
        assert_eq!(
            TimerWorker::new(&node.broker.handle())
                .sweep_once()?
                .scheduled_activated,
            2
        );
        let restarted = Connection::emulator(CONNECTION, node.address).await?;
        let mut reader = restarted.receiver(source(), None, 0).await?;
        take(&mut reader, &first, &first.id().to_string()).await?;
        take(&mut reader, &first, &a.native_id).await?;
        take(&mut reader, &second, &b.native_id).await?;
        assert!(reader.receive(1, IDLE).await?.is_empty());
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

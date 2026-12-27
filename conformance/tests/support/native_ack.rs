//! Native acknowledgments through the public receiver over a real AMQP socket.

use std::collections::BTreeSet;
use std::future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::Envelope;
use raddle_servicebus::{
    AckDisposition, AckOutcome, AckShutdown, Connection, Error, NativeAckOptions, NativeAckPhase,
    Source,
};
use sw_domain::{
    BrokerError, CommandKind, CommandOutcome, EntityPath, LockToken, NamespaceName, QueueConfig,
    SequenceNumber,
};
use sw_protocol::BrokerRejection;
use sw_server::{BrokerHandle, Clock, SystemClock, TimerWorker};
use sw_storage::MemoryStore;
use tokio::sync::Notify;

use super::{CONNECTION, Node, Order, TestResult};

const LEASE: Duration = Duration::from_secs(3);
const WATCHDOG: Duration = Duration::from_secs(30);

type Completion = (LockToken, Option<Result<CommandOutcome, BrokerRejection>>);

#[derive(Default)]
struct SettlementTrace {
    locks: Vec<LockToken>,
    attempts: Vec<Completion>,
}

impl SettlementTrace {
    fn assert_settled(&self, sequence: u64, token: LockToken) {
        println!(
            "sequence={sequence} locks={:?} attempts={:?}",
            self.locks, self.attempts
        );
        let (confirmed, cleanup) = self.attempts.split_first().expect("confirmed completion");
        assert_eq!(*confirmed, (token, Some(Ok(CommandOutcome::Completed))));
        // After management confirms deletion, link credit cleanup may
        // submit the same completion once more for the deleted sequence.
        if !cleanup.is_empty() {
            let missing = BrokerError::MessageNotFound {
                sequence: SequenceNumber::new(sequence),
            };
            assert_eq!(
                cleanup,
                [(token, Some(Err(BrokerRejection::Refused(missing))))]
            );
        }
    }
}

#[derive(Default)]
struct Events {
    renewed: Mutex<BTreeSet<u64>>,
    renewal: Notify,
    committed: Notify,
    send_confirmation: Notify,
    session_required: Notify,
    completions_for_first: AtomicUsize,
    follower_refused: Notify,
    leader: Mutex<SettlementTrace>,
    follower: Mutex<SettlementTrace>,
    unexpected_commands: AtomicUsize,
    published: AtomicUsize,
}

impl Events {
    fn queued_trace(&self, sequence: SequenceNumber) -> Option<&Mutex<SettlementTrace>> {
        match sequence.as_u64() {
            1 => Some(&self.leader),
            2 => Some(&self.follower),
            _ => {
                self.unexpected_commands.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    RefuseFirstRenewal,
    RefuseQueuedRenewal,
    HoldFirstCompletion,
}

#[derive(Clone)]
struct InstrumentedBroker {
    broker: BrokerHandle,
    events: Arc<Events>,
    fault: Fault,
}

impl sw_protocol::Broker for InstrumentedBroker {
    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let mut completion = None;
        if matches!(self.fault, Fault::RefuseQueuedRenewal) {
            match &command {
                CommandKind::RenewLock { sequence, .. } if sequence.as_u64() == 2 => {
                    self.events.follower_refused.notify_one();
                    return Err(BrokerRejection::Refused(BrokerError::LockExpired {
                        sequence: *sequence,
                        locked_until: SystemClock.now(),
                    }));
                }
                CommandKind::Send { .. } => {
                    self.events.published.fetch_add(1, Ordering::Relaxed);
                }
                CommandKind::SendBatch { messages } => {
                    self.events
                        .published
                        .fetch_add(messages.len(), Ordering::Relaxed);
                }
                CommandKind::Defer { .. } => {
                    self.events
                        .unexpected_commands
                        .fetch_add(1, Ordering::Relaxed);
                }
                CommandKind::Abandon { sequence, .. }
                | CommandKind::DeadLetter { sequence, .. }
                    if sequence.as_u64() == 2 =>
                {
                    self.events
                        .unexpected_commands
                        .fetch_add(1, Ordering::Relaxed);
                }
                CommandKind::Complete {
                    sequence,
                    lock_token,
                } => {
                    completion = self.events.queued_trace(*sequence).map(|trace| {
                        let mut record = trace.lock().expect("completion attempts");
                        // Keep cancelled submissions visible to the final assertion.
                        record.attempts.push((*lock_token, None));
                        (trace, record.attempts.len() - 1)
                    });
                }
                _ => {}
            }
        }
        let renewal = match &command {
            CommandKind::RenewLock { sequence, .. } => {
                if sequence.as_u64() == 1 && matches!(self.fault, Fault::RefuseFirstRenewal) {
                    return Err(BrokerRejection::Refused(BrokerError::LockExpired {
                        sequence: *sequence,
                        locked_until: SystemClock.now(),
                    }));
                }
                Some(sequence.as_u64())
            }
            _ => None,
        };
        let first_completion =
            matches!(&command, CommandKind::Complete { sequence, .. } if sequence.as_u64() == 1);
        if first_completion {
            self.events
                .completions_for_first
                .fetch_add(1, Ordering::Relaxed);
        }
        let outcome = sw_protocol::Broker::submit(&self.broker, namespace, entity, command).await;
        if let Some((trace, index)) = completion {
            trace.lock().expect("completion attempts").attempts[index].1 = Some(outcome.clone());
        }
        if matches!(
            outcome,
            Err(BrokerRejection::Refused(BrokerError::SessionRequired))
        ) {
            self.events.session_required.notify_one();
        }
        let outcome = outcome?;
        if matches!(self.fault, Fault::RefuseQueuedRenewal)
            && let CommandOutcome::Received(Some(delivery)) = &outcome
            && let Some(trace) = self.events.queued_trace(delivery.sequence)
        {
            trace
                .lock()
                .expect("delivery locks")
                .locks
                .push(delivery.lock.expect("peek-lock delivery").token);
        }
        if let (Some(sequence), CommandOutcome::LockRenewed { .. }) = (renewal, &outcome) {
            self.events
                .renewed
                .lock()
                .expect("renewal events")
                .insert(sequence);
            self.events.renewal.notify_one();
        }
        if first_completion && matches!(self.fault, Fault::HoldFirstCompletion) {
            assert!(matches!(outcome, CommandOutcome::Completed));
            self.events.committed.notify_one();
            self.events.send_confirmation.notified().await;
        }
        Ok(outcome)
    }

    async fn deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        sw_protocol::Broker::deliverable(&self.broker, namespace, entity).await;
    }
}

async fn fixture(fault: Fault) -> TestResult<(Node<SystemClock>, Arc<Events>)> {
    let events = Arc::new(Events::default());
    let node = Node::start_with_clock(
        MemoryStore::default(),
        SystemClock,
        QueueConfig {
            lock_duration_millis: LEASE.as_millis().try_into()?,
            ..QueueConfig::default()
        },
        |broker| InstrumentedBroker {
            broker,
            fault,
            events: Arc::clone(&events),
        },
    )
    .await?;
    Ok((node, events))
}

fn options(parallelism: u32) -> NativeAckOptions {
    NativeAckOptions {
        parallelism,
        capacity: Some(2),
        lock_duration: LEASE,
        receive_wait: Duration::from_millis(200),
        operation_timeout: Duration::from_secs(1),
        ..NativeAckOptions::default()
    }
}

async fn publish_orders(connection: &Connection, count: u32) -> TestResult<Vec<Envelope>> {
    let publisher = connection
        .publisher([("send".into(), "orders".into())])
        .await?;
    let mut messages = Vec::new();
    for number in 1..=count {
        let message = Envelope::encode(&Order { number })?;
        publisher.publish("send", &message).await?;
        messages.push(message);
    }
    publisher.close().await?;
    Ok(messages)
}

async fn assert_ready(connection: &Connection, expected: &[Envelope]) -> TestResult {
    let mut reader = connection
        .receiver(Source::Queue("orders".into()), None, 0)
        .await?;
    let mut received = reader.receive(2, Duration::from_millis(350)).await?;
    assert_eq!(received.len(), expected.len());
    for (message, wanted) in received.iter_mut().zip(expected) {
        assert_eq!(message.decode()?.id(), wanted.id());
        reader.complete(message).await?;
    }
    reader.close().await?;
    Ok(())
}

struct MarkOnDrop(Arc<AtomicBool>);

impl Drop for MarkOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renews_queued_and_running_receipts_before_confirmed_completion() -> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let messages = publish_orders(&connection, 2).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let observer = receiver.observe();
        let idle = observer.snapshot();
        assert_eq!(idle.phase, NativeAckPhase::Idle);
        assert_eq!((idle.batch_limit, idle.handler_limit), (2, 1));
        let started = Notify::new();
        let finish_active = Notify::new();
        let queued_started = AtomicBool::new(false);

        let processing = receiver.process_batch(future::pending(), |envelope| {
            let started = &started;
            let finish_active = &finish_active;
            let queued_started = &queued_started;
            async move {
                let order = envelope.decode::<Order>().expect("test order");
                if order.number == 1 {
                    started.notify_one();
                    finish_active.notified().await;
                } else {
                    queued_started.store(true, Ordering::Relaxed);
                }
                AckDisposition::Complete
            }
        });
        let inspect_broker = async {
            started.notified().await;
            let active = observer.snapshot();
            assert_eq!(active.phase, NativeAckPhase::Processing);
            assert_eq!((active.queued, active.handling, active.settling), (1, 1, 0));
            loop {
                if events.renewed.lock().expect("renewal events").len() == 2 {
                    break;
                }
                events.renewal.notified().await;
            }
            assert!(!queued_started.load(Ordering::Relaxed));
            tokio::time::sleep(LEASE / 2 + Duration::from_millis(100)).await;
            let handle = node.broker.handle();
            assert_eq!(
                TimerWorker::new(&handle)
                    .sweep_once()?
                    .locks_returned_to_ready,
                0
            );
            assert_ready(&connection, &[]).await?;
            finish_active.notify_one();
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        };
        let (batch, _) = tokio::try_join!(
            async {
                processing
                    .await
                    .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
            },
            inspect_broker
        )?;
        assert_eq!(batch.shutdown, AckShutdown::Running);
        assert_eq!(batch.receipts.len(), 2);
        for (receipt, envelope) in batch.receipts.iter().zip(messages) {
            assert_eq!(receipt.id, Some(envelope.id()));
            assert_eq!(receipt.outcome, AckOutcome::Completed);
        }
        assert_eq!(observer.snapshot(), idle);
        receiver.close().await?;
        assert_eq!(observer.snapshot().phase, NativeAckPhase::Closed);
        assert_ready(&connection, &[]).await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_handler_holds_ordinary_lock_past_original_interval() -> TestResult {
    let node = Node::start_with_clock(
        MemoryStore::default(),
        SystemClock,
        QueueConfig {
            lock_duration_millis: LEASE.as_millis().try_into()?,
            ..QueueConfig::default()
        },
        |broker| broker,
    )
    .await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let peer = Connection::emulator(CONNECTION, node.address).await?;
        let source = Source::Queue("orders".into());
        let mut listener = connection
            .native_ack_receiver(
                source.clone(),
                NativeAckOptions {
                    capacity: Some(1),
                    ..options(1)
                },
            )
            .await?;
        let mut peer_receiver = peer.receiver(source, None, 0).await?;
        let expected = publish_orders(&connection, 1).await?[0].id();
        let entered = Notify::new();
        let release = Notify::new();

        let processing = listener.process_batch(future::pending(), |envelope| {
            let entered = &entered;
            let release = &release;
            async move {
                assert_eq!(envelope.id(), expected);
                assert_eq!(envelope.decode::<Order>().expect("test order").number, 1);
                entered.notify_one();
                release.notified().await;
                AckDisposition::Complete
            }
        });
        let handle = node.broker.handle();
        let peek = || -> TestResult<CommandOutcome> {
            Ok(handle.submit_blocking(
                NamespaceName::new("raddle")?,
                EntityPath::new("orders")?,
                CommandKind::Peek {
                    from_sequence: SequenceNumber::new(0),
                    max_messages: 2,
                    session: None,
                },
            )?)
        };
        let observe_while_held = async {
            entered.notified().await;
            // The ordinary receipt was locked before the handler entered.
            let held_since = tokio::time::Instant::now();
            tokio::time::sleep(LEASE + Duration::from_millis(100)).await;
            let sweep = TimerWorker::new(&handle).sweep_once()?;
            assert_eq!(sweep.commands_failed, 0);
            assert_eq!(sweep.locks_returned_to_ready, 0);
            assert!(peer_receiver.receive(1, Duration::from_millis(350)).await?.is_empty());
            let CommandOutcome::Peeked(messages) = peek()? else {
                panic!("unexpected broker peek outcome");
            };
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].message_id, expected.to_string());
            println!(
                "ordinary queue lock={LEASE:?}; handler gated for {:?}: {expected} still stored, no expired lock or peer receipt",
                held_since.elapsed()
            );
            release.notify_one();
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        };
        let (batch, ()) = tokio::try_join!(
            async {
                processing
                    .await
                    .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
            },
            observe_while_held,
        )?;

        assert_eq!(batch.shutdown, AckShutdown::Running);
        assert_eq!(batch.receipts.len(), 1);
        assert_eq!(batch.receipts[0].id, Some(expected));
        assert_eq!(batch.receipts[0].outcome, AckOutcome::Completed);
        assert_eq!(peek()?, CommandOutcome::Peeked(Vec::new()));
        assert!(peer_receiver.receive(1, Duration::from_millis(350)).await?.is_empty());
        println!("original listener confirmed Complete for {expected}; broker browse and peer receive empty with both connections open");
        listener.close().await?;
        peer_receiver.close().await?;
        peer.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_renewal_retires_one_handler_and_healthy_work_keeps_its_lease() -> TestResult {
    let (node, _) = fixture(Fault::RefuseFirstRenewal).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let messages = publish_orders(&connection, 2).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let dropped = Arc::new(AtomicBool::new(false));
        let batch = receiver
            .process_batch(future::pending(), |envelope| {
                let dropped = Arc::clone(&dropped);
                async move {
                    if envelope.decode::<Order>().expect("test order").number == 1 {
                        let _marker = MarkOnDrop(dropped);
                        future::pending::<()>().await;
                    }
                    AckDisposition::Complete
                }
            })
            .await?;
        assert_eq!(batch.receipts.len(), 2);
        assert_eq!(batch.receipts[0].id, Some(messages[0].id()));
        assert_eq!(batch.receipts[0].outcome, AckOutcome::RenewalUnconfirmed);
        assert!(dropped.load(Ordering::Relaxed));
        assert_eq!(batch.receipts[1].id, Some(messages[1].id()));
        assert_eq!(batch.receipts[1].outcome, AckOutcome::Completed);
        receiver.close().await?;
        tokio::time::sleep(LEASE).await;
        let handle = node.broker.handle();
        TimerWorker::new(&handle).sweep_once()?;
        assert_ready(&connection, &messages[..1]).await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_queued_renewal_drops_only_the_follower_without_republish() -> TestResult {
    let (node, events) = fixture(Fault::RefuseQueuedRenewal).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let originals = publish_orders(&connection, 2).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let mut observer = receiver.observe();
        let entered = Notify::new();
        let release = Notify::new();
        let calls = AtomicUsize::new(0);
        let processing = receiver.process_batch(future::pending(), |envelope| {
            calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(envelope.id(), originals[0].id());
            entered.notify_one();
            let release = &release;
            async move {
                release.notified().await;
                AckDisposition::Complete
            }
        });
        let control = async {
            entered.notified().await;
            let active = observer.snapshot();
            assert_eq!((active.queued, active.handling), (1, 1));
            events.follower_refused.notified().await;
            while observer.snapshot().queued != 0 {
                observer.changed().await.expect("receipt observer closed");
            }
            assert_eq!(observer.snapshot().handling, 1);
            release.notify_one();
        };
        let (batch, ()) = tokio::join!(processing, control);
        let batch = batch?;
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(batch.receipts.len(), 2);
        assert_eq!(batch.receipts[0].id, Some(originals[0].id()));
        assert_eq!(batch.receipts[0].outcome, AckOutcome::Completed);
        assert_eq!(batch.receipts[1].id, Some(originals[1].id()));
        assert_eq!(batch.receipts[1].outcome, AckOutcome::RenewalUnconfirmed);
        let leader = || events.leader.lock().expect("leader settlements");
        let follower = || events.follower.lock().expect("follower settlements");
        let head = {
            let trace = leader();
            assert_eq!(trace.locks.len(), 1);
            let token = trace.locks[0];
            assert_eq!(
                trace.attempts.first(),
                Some(&(token, Some(Ok(CommandOutcome::Completed))))
            );
            token
        };
        assert!(follower().attempts.is_empty());
        assert_eq!(events.unexpected_commands.load(Ordering::Relaxed), 0);
        receiver.close().await?;
        tokio::time::sleep(LEASE).await;
        let handle = node.broker.handle();
        // Detach leaves the ordinary lock for broker expiry, not a disposition.
        let sweep = TimerWorker::new(&handle).sweep_once()?;
        assert_eq!(sweep.locks_returned_to_ready, 1);
        let CommandOutcome::Peeked(remaining) = handle.submit_blocking(
            NamespaceName::new("raddle")?,
            EntityPath::new("orders")?,
            CommandKind::Peek {
                from_sequence: SequenceNumber::new(0),
                max_messages: 2,
                session: None,
            },
        )?
        else {
            panic!("expected broker peek")
        };
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].sequence.as_u64(), 2);
        assert_eq!(remaining[0].message_id, originals[1].id().to_string());
        assert_eq!(events.published.load(Ordering::Relaxed), 2);
        assert_eq!(events.unexpected_commands.load(Ordering::Relaxed), 0);
        let mut reader = connection
            .receiver(Source::Queue("orders".into()), None, 0)
            .await?;
        let mut received = reader.receive(2, Duration::from_millis(350)).await?;
        assert_eq!(received.len(), 1);
        let recovered = &mut received[0];
        assert_eq!(recovered.decode()?.id(), originals[1].id());
        assert_eq!(recovered.data_body()?, originals[1].to_vec()?.as_slice());
        let locks = follower().locks.clone();
        assert_eq!(locks.len(), 2);
        assert_ne!(locks[0], locks[1]);
        assert!(follower().attempts.is_empty());
        reader.complete(recovered).await?;
        reader.close().await?;
        assert_ready(&connection, &[]).await?;
        connection.close().await?;
        assert_eq!(leader().locks, [head]);
        assert_eq!(follower().locks, locks);
        leader().assert_settled(1, head);
        follower().assert_settled(2, locks[1]);
        assert_eq!(events.unexpected_commands.load(Ordering::Relaxed), 0);
        assert_eq!(events.published.load(Ordering::Relaxed), 2);
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_during_settlement_never_reports_an_unconfirmed_complete() -> TestResult {
    let (node, events) = fixture(Fault::HoldFirstCompletion).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let messages = publish_orders(&connection, 2).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let observer = receiver.observe();
        let second_started = AtomicBool::new(false);
        let second_dropped = Arc::new(AtomicBool::new(false));
        let stop = async {
            events.committed.notified().await;
            let during = observer.snapshot();
            assert_eq!(during.phase, NativeAckPhase::Processing);
            assert_eq!((during.queued, during.handling, during.settling), (0, 1, 1));
        };
        let batch = tokio::time::timeout(
            Duration::from_secs(5),
            receiver.process_batch(stop, |envelope| {
                let second_started = &second_started;
                let second_dropped = Arc::clone(&second_dropped);
                async move {
                    if envelope.decode::<Order>().expect("test order").number == 2 {
                        second_started.store(true, Ordering::Relaxed);
                        let _marker = MarkOnDrop(second_dropped);
                        future::pending::<()>().await;
                    }
                    AckDisposition::Complete
                }
            }),
        )
        .await??;
        assert_ne!(batch.shutdown, AckShutdown::Running);
        let closed = observer.snapshot();
        assert_eq!(closed.phase, NativeAckPhase::Closed);
        assert_eq!((closed.queued, closed.handling, closed.settling), (0, 0, 0));
        assert_eq!(batch.receipts.len(), 2);
        assert_eq!(batch.receipts[0].outcome, AckOutcome::SettlementUnconfirmed);
        assert_eq!(batch.receipts[1].outcome, AckOutcome::Stopped);
        assert!(!second_started.load(Ordering::Relaxed) || second_dropped.load(Ordering::Relaxed));
        assert!(matches!(
            receiver
                .process_batch(future::pending(), |_| async { AckDisposition::Complete })
                .await,
            Err(Error::Closed)
        ));
        events.send_confirmation.notify_one();
        assert_eq!(events.completions_for_first.load(Ordering::Relaxed), 1);
        tokio::time::sleep(LEASE).await;
        let handle = node.broker.handle();
        TimerWorker::new(&handle).sweep_once()?;
        assert_ready(&connection, &messages[1..]).await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    events.send_confirmation.notify_one();
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_batch_closes_observation_without_keeping_the_receiver_alive() -> TestResult {
    let (node, _) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let sent = publish_orders(&connection, 1).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let mut observer = receiver.observe();
        let started = Notify::new();
        let mut batch = Box::pin(receiver.process_batch(future::pending(), |_| {
            let started = &started;
            async move {
                started.notify_one();
                future::pending::<AckDisposition>().await
            }
        }));
        tokio::select! {
            () = started.notified() => {},
            result = &mut batch => panic!("batch finished before cancellation: {result:?}"),
        }
        assert_eq!(observer.snapshot().handling, 1);
        drop(batch);
        let terminal = observer
            .changed()
            .await
            .ok_or("missing terminal observation")?;
        assert_eq!(terminal.phase, NativeAckPhase::Closed);
        assert_eq!(
            (terminal.queued, terminal.handling, terminal.settling),
            (0, 0, 0)
        );
        assert!(matches!(
            receiver
                .process_batch(future::pending(), |_| async { AckDisposition::Complete })
                .await,
            Err(Error::Closed)
        ));
        drop(receiver);
        assert!(observer.changed().await.is_none());
        drop(connection);
        tokio::time::sleep(LEASE).await;
        let broker = node.broker.handle();
        TimerWorker::new(&broker).sweep_once()?;
        let restarted = Connection::emulator(CONNECTION, node.address).await?;
        assert_ready(&restarted, &sent).await?;
        restarted.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_before_the_settlement_starts_leaves_the_receipt_unsettled() -> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let messages = publish_orders(&connection, 1).await?;
        let mut receiver = connection
            .native_ack_receiver(Source::Queue("orders".into()), options(1))
            .await?;
        let stop = Notify::new();
        let batch = receiver
            .process_batch(stop.notified(), |_| async {
                stop.notify_one();
                AckDisposition::Complete
            })
            .await?;
        assert_ne!(batch.shutdown, AckShutdown::Running);
        assert_eq!(batch.receipts[0].id, Some(messages[0].id()));
        assert_eq!(batch.receipts[0].outcome, AckOutcome::Stopped);
        assert_eq!(events.completions_for_first.load(Ordering::Relaxed), 0);
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capped_handler_drops_at_lease_expiry_without_settlement() -> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let messages = publish_orders(&connection, 1).await?;
        let mut receiver = connection
            .native_ack_receiver(
                Source::Queue("orders".into()),
                NativeAckOptions {
                    maximum_renewal: Duration::from_millis(1),
                    ..options(1)
                },
            )
            .await?;
        let dropped = Arc::new(AtomicBool::new(false));
        let batch = receiver
            .process_batch(future::pending(), |_| {
                let dropped = Arc::clone(&dropped);
                async move {
                    let _marker = MarkOnDrop(dropped);
                    tokio::time::sleep(LEASE + Duration::from_millis(250)).await;
                    panic!("handler crossed its last confirmed deadline");
                }
            })
            .await?;
        assert_eq!(batch.receipts[0].outcome, AckOutcome::LeaseLost);
        assert!(dropped.load(Ordering::Relaxed));
        assert!(events.renewed.lock().expect("renewal events").is_empty());
        assert_eq!(events.completions_for_first.load(Ordering::Relaxed), 0);
        receiver.close().await?;
        TimerWorker::new(&node.broker.handle()).sweep_once()?;
        assert_ready(&connection, &messages).await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_ack_cannot_take_custody_from_a_session_required_queue() -> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        let publisher = connection
            .publisher([("send".into(), "sessions".into())])
            .await?;
        let envelope = Envelope::encode(&Order { number: 1 })?
            .with_header("session-id".into(), "mine".into())?;
        publisher.publish("send", &envelope).await?;
        publisher.close().await?;

        let source = Source::Queue("sessions".into());
        let handler_ran = AtomicBool::new(false);
        let unsupported = Connection::emulator(CONNECTION, node.address).await?;
        match unsupported
            .native_ack_receiver(source.clone(), options(1))
            .await
        {
            Err(Error::Service) => {}
            Ok(mut ordinary) => {
                let result = ordinary
                    .process_batch(future::pending(), |_| async {
                        handler_ran.store(true, Ordering::Relaxed);
                        AckDisposition::Complete
                    })
                    .await;
                match result {
                    Ok(batch) => assert!(batch.receipts.is_empty()),
                    Err(Error::Service) => {}
                    Err(error) => return Err(error.into()),
                }
                // This pin can attach an ordinary link and refuse its first
                // credit-driven receive asynchronously.
                tokio::time::timeout(Duration::from_secs(3), events.session_required.notified())
                    .await
                    .map_err(|_| "ordinary receive did not reach the broker session check")?;
                // The broker may already have detached the link after refusing receive.
                let _ = ordinary.close().await;
            }
            Err(error) => return Err(error.into()),
        }
        assert!(!handler_ran.load(Ordering::Relaxed));
        let mut ordered = connection.receiver(source, Some("mine"), 0).await?;
        assert_eq!(ordered.session_id(), Some("mine"));
        let mut received = ordered.receive(1, Duration::from_secs(2)).await?;
        let held = received.first_mut().ok_or("missing session delivery")?;
        assert_eq!(held.decode()?.id(), envelope.id());
        ordered.complete(held).await?;
        ordered.close().await?;
        connection.close().await?;
        // The rejected connection may already be closing at the broker.
        let _ = tokio::time::timeout(Duration::from_secs(2), unsupported.close()).await;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_ack_validates_sources_and_stops_renewing_without_revoking_a_live_lease()
-> TestResult {
    let (node, events) = fixture(Fault::None).await?;
    let result = tokio::time::timeout(WATCHDOG, async {
        let connection = Connection::emulator(CONNECTION, node.address).await?;
        assert!(matches!(
            connection
                .native_ack_receiver(Source::DeadLetters("orders".into()), options(1))
                .await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            connection
                .native_ack_receiver(
                    Source::Queue("orders".into()),
                    NativeAckOptions {
                        capacity: Some(1),
                        ..options(2)
                    }
                )
                .await,
            Err(Error::Invalid(_))
        ));
        publish_orders(&connection, 1).await?;
        let mut receiver = connection
            .native_ack_receiver(
                Source::Queue("orders".into()),
                NativeAckOptions {
                    maximum_renewal: Duration::from_millis(75),
                    ..options(1)
                },
            )
            .await?;
        let batch = receiver
            .process_batch(future::pending(), |_| async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                AckDisposition::Abandon
            })
            .await?;
        assert_eq!(batch.receipts.len(), 1);
        assert_eq!(batch.receipts[0].outcome, AckOutcome::Abandoned);
        assert!(events.renewed.lock().expect("renewal events").is_empty());
        let redelivered = receiver
            .process_batch(future::pending(), |_| async {
                AckDisposition::DeadLetter("synthetic rejection".into())
            })
            .await?;
        assert_eq!(redelivered.receipts[0].id, batch.receipts[0].id);
        assert_eq!(redelivered.receipts[0].outcome, AckOutcome::DeadLettered);
        receiver.close().await?;
        let mut dead = connection
            .receiver(Source::DeadLetters("orders".into()), None, 0)
            .await?;
        let mut received = dead.receive(1, Duration::from_secs(2)).await?;
        let held = received.first_mut().ok_or("missing native dead letter")?;
        assert_eq!(
            held.dead_letter_metadata().reason,
            Some("synthetic rejection")
        );
        dead.complete(held).await?;
        dead.close().await?;
        connection.close().await?;
        Ok(())
    })
    .await;
    node.close().await;
    result?
}

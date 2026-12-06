use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{BoxFuture, Cancellation, MessageContext, TrustedOrigin};
use raddle_policies::{
    Action, ErrorFilter, Jitter, Plan, PolicySet, ReplaySafety, Rule, Step, Tail as PolicyTail,
};
use raddle_postgres::{DeadLetterQuery, Scope, Store};
use raddle_pulsar::{DurableTailPolicy, TailPolicies, TailPolicyError};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::{
    Duration, Envelope, Event, Fixture, InitialPosition, LIVE, Transport, Uuid, WAIT, expect_live,
    timeout,
};

#[derive(Debug, thiserror::Error)]
#[error("synthetic typed handler failure")]
struct Boom(u32);

fn set_rule(policies: &mut PolicySet, event: u32, steps: Vec<Step>, tail: PolicyTail) {
    policies.endpoint(
        "live-orders",
        Rule {
            filter: ErrorFilter::predicate(move |error| {
                error
                    .downcast_ref::<Boom>()
                    .is_some_and(|error| error.0 == event)
            }),
            plan: Plan::new(steps, tail, Jitter::None).unwrap(),
        },
    );
}

fn add_reader<F, Fut>(host: &mut Host, connection: super::Connection, topic: super::Topic, run: F)
where
    F: Fn(raddle_pulsar::Tail, Cancellation) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<(), TailPolicyError>> + Send + 'static,
{
    host.service("pulsar-reader", RestartPolicy::NEVER, move |mut service| {
        let (connection, topic, run) = (connection.clone(), topic.clone(), run.clone());
        async move {
            let tail = connection
                .tail_from_latest(&topic)
                .await
                .map_err(|_| ServiceFailure::Permanent)?;
            let cancellation = Cancellation::new();
            service.set_ready(true);
            let listen = run(tail, cancellation.clone());
            tokio::pin!(listen);
            let result = tokio::select! {
                result = &mut listen => result,
                () = service.cancelled() => { cancellation.cancel(); listen.await }
            };
            result.map_err(|error| {
                eprintln!("{error:?}");
                ServiceFailure::Permanent
            })
        }
    })
    .unwrap();
}

async fn reader_name(fixture: &Fixture, named: bool) -> String {
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 + usize::from(named))
        .await;
    let subs = fixture.subscriptions().await;
    let (name, stats) = subs.iter().find(|(name, _)| name.as_str() != LIVE).unwrap();
    assert_eq!(stats["durable"], false);
    name.clone()
}

struct Warnings(Arc<AtomicUsize>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

type Seen = (u32, Uuid, u32, Instant);

async fn expect(
    effects: &mut mpsc::Receiver<Seen>,
    value: u32,
    envelope: &Envelope,
    attempt: u32,
) -> Instant {
    let (actual, id, count, at) = timeout(WAIT, effects.recv()).await.unwrap().unwrap();
    assert_eq!((actual, id, count), (value, envelope.id(), attempt));
    at
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable loopback Pulsar broker"]
async fn volatile_policies_continue_on_the_same_reader() {
    let (fixture, connection) = Fixture::new().await;
    let publisher = connection
        .publisher("orders", &fixture.topic)
        .await
        .unwrap();
    let mut named = connection
        .receiver(&fixture.topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let mut policies = PolicySet::default();
    let terminal = PolicyTail::Terminal(Action::DeadLetter);
    let cool = Duration::from_millis(220);
    let pause = Duration::from_millis(360);
    let delay = Duration::from_millis(1300);
    set_rule(
        &mut policies,
        1,
        vec![Step::new(Action::Requeue); 2],
        terminal,
    );
    set_rule(
        &mut policies,
        2,
        vec![],
        PolicyTail::Repeat(Step::new(Action::Requeue)),
    );
    set_rule(
        &mut policies,
        3,
        vec![Step::new(Action::Requeue).pausing(pause)],
        terminal,
    );
    policies.global(Rule {
        filter: ErrorFilter::predicate(|error| {
            error
                .downcast_ref::<Boom>()
                .is_some_and(|error| error.0 == 4)
        }),
        plan: Plan::new(
            vec![Step::new(Action::Immediate); 2],
            terminal,
            Jitter::None,
        )
        .unwrap(),
    });
    set_rule(
        &mut policies,
        5,
        vec![Step::new(Action::Cooldown(cool))],
        terminal,
    );
    set_rule(
        &mut policies,
        6,
        vec![Step::new(Action::Schedule(delay))],
        terminal,
    );
    set_rule(&mut policies, 7, vec![], terminal);
    set_rule(
        &mut policies,
        8,
        vec![],
        PolicyTail::Terminal(Action::Discard),
    );
    let warnings = Arc::new(AtomicUsize::new(0));
    let origin = TrustedOrigin::authenticated("fixture-tenant", "hot-tail", None).unwrap();
    let mut binding = tracing::subscriber::with_default(Warnings(Arc::clone(&warnings)), || {
        TailPolicies::new("live-orders", origin.clone(), policies, 8, WAIT).unwrap()
    });
    assert_eq!(warnings.load(Ordering::Relaxed), 1);
    let (send, mut effects) = mpsc::channel(32);
    let counts = Mutex::new(BTreeMap::<u32, u32>::new());
    binding
        .handle::<Event, Boom, _, _>(ReplaySafety::Idempotent, move |event, context| {
            let send = send.clone();
            let count = {
                let mut counts = counts.lock().unwrap();
                let count = counts.entry(event.0).or_default();
                *count += 1;
                *count
            };
            let origin = origin.clone();
            async move {
                assert_eq!(context.origin(), &origin);
                send.send((event.0, context.envelope().id(), count, Instant::now()))
                    .await
                    .unwrap();
                let failures = match event.0 {
                    1..=3 | 5..=8 => 1,
                    4 => 2,
                    _ => 0,
                };
                if count <= failures {
                    Err(Boom(event.0))
                } else {
                    Ok(())
                }
            }
        })
        .unwrap();
    let binding = Arc::new(binding);
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    add_reader(
        &mut host,
        connection,
        fixture.topic.clone(),
        move |tail, cancellation| {
            let binding = Arc::clone(&binding);
            async move { tail.listen_with_policy(&binding, &cancellation).await }
        },
    );
    let task = tokio::spawn(host.run());
    let reader = reader_name(&fixture, true).await;

    let mut originals = Vec::new();
    for value in 1..=8 {
        let failed = Envelope::encode(&Event(value)).unwrap();
        publisher.publish("orders", &failed).await.unwrap();
        let first = expect(&mut effects, value, &failed, 1).await;
        originals.push(failed);
        let failed = originals.last().unwrap();
        match value {
            4 => {
                expect(&mut effects, value, failed, 2).await;
                expect(&mut effects, value, failed, 3).await;
            }
            5 => assert!(expect(&mut effects, value, failed, 2).await >= first + cool),
            _ => {}
        }
        let valid = Envelope::encode(&Event(value + 20)).unwrap();
        publisher.publish("orders", &valid).await.unwrap();
        let successor = expect(&mut effects, value + 20, &valid, 1).await;
        if value == 3 {
            assert!(successor >= first + pause);
        }
        if value == 6 {
            assert!(expect(&mut effects, value, failed, 2).await >= first + delay);
        }
        assert_eq!(reader_name(&fixture, true).await, reader);
        originals.push(valid);
    }
    assert!(
        timeout(Duration::from_millis(180), effects.recv())
            .await
            .is_err()
    );
    assert_eq!(handle.snapshot().services[0].attempt, 1);
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    fixture
        .wait_for_subscriptions(|subs| {
            subs.len() == 1 && subs[LIVE]["msgBacklog"] == originals.len()
        })
        .await;
    assert_eq!(fixture.get("stats").await["msgInCounter"], originals.len());
    assert_eq!(
        fixture.get("../").await,
        serde_json::json!([fixture.topic.as_str()])
    );
    for envelope in &originals {
        expect_live(&mut named, envelope, true).await;
    }
    named.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "startup warned once; finite/indefinite/paused requeue dropped; cooldown, inline and memory schedule retried; every valid successor ran on the same reader and named originals stayed intact"
    );
}

struct DurableHandler(mpsc::Sender<Seen>, Mutex<BTreeMap<u32, u32>>);

impl ScopedHandler<Event> for DurableHandler {
    type Resources = ();
    type Reply = ();
    type Error = Boom;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Boom>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Event,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Boom> {
        Box::pin(async move {
            let count = {
                let mut counts = self.1.lock().unwrap();
                let count = counts.entry(message.0).or_default();
                *count += 1;
                *count
            };
            self.0
                .send((message.0, context.envelope().id(), count, Instant::now()))
                .await
                .unwrap();
            if message.0 == 1 || (matches!(message.0, 2 | 3) && count == 1) {
                Err(Boom(message.0))
            } else {
                Ok(HandlerOutput::reply(()))
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable loopback Pulsar and PostgreSQL fixtures"]
async fn durable_policy_stores_fault_and_scheduled_work_on_the_same_reader() {
    let (fixture, connection) = Fixture::new().await;
    let publisher = connection
        .publisher("orders", &fixture.topic)
        .await
        .unwrap();
    let dsn = std::env::var("RADDLE_PULSAR_POLICY_POSTGRES").unwrap();
    let url = url::Url::parse(&dsn).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let tenant = format!("tenant-{}", Uuid::new_v4().simple());
    let origin = TrustedOrigin::authenticated(&tenant, "hot-tail", None).unwrap();
    let mut policies = PolicySet::default();
    let delay = Duration::from_millis(700);
    set_rule(
        &mut policies,
        2,
        vec![Step::new(Action::Schedule(delay))],
        PolicyTail::Terminal(Action::DeadLetter),
    );
    set_rule(
        &mut policies,
        3,
        vec![Step::new(Action::Requeue)],
        PolicyTail::Terminal(Action::DeadLetter),
    );
    let (binding, mut worker) =
        DurableTailPolicy::new(store.clone(), "live-orders", origin, policies, 1).unwrap();
    let (send, mut effects) = mpsc::channel(12);
    worker
        .handle_policy::<Event, _>(
            Arc::new(DurableHandler(send, Mutex::default())),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let binding = Arc::new(binding);
    let mut host = Host::new(WAIT).unwrap();
    worker.attach(&mut host, Duration::from_millis(25)).unwrap();
    let handle = host.handle();
    add_reader(
        &mut host,
        connection,
        fixture.topic.clone(),
        move |tail, cancellation| {
            let binding = Arc::clone(&binding);
            async move {
                tail.listen_with_durable_policy(&binding, &cancellation)
                    .await
            }
        },
    );
    let task = tokio::spawn(host.run());
    let reader = reader_name(&fixture, false).await;
    for value in [1, 2, 3] {
        let envelope = Envelope::encode(&Event(value)).unwrap();
        publisher.publish("orders", &envelope).await.unwrap();
        let first = expect(&mut effects, value, &envelope, 1).await;
        if value == 2 {
            assert!(expect(&mut effects, value, &envelope, 2).await >= first + delay);
        }
        let valid = Envelope::encode(&Event(value + 20)).unwrap();
        publisher.publish("orders", &valid).await.unwrap();
        expect(&mut effects, value + 20, &valid, 1).await;
        assert_eq!(reader_name(&fixture, false).await, reader);
        if value == 1 {
            let dead = store
                .search_dead_letters(
                    &tenant,
                    &DeadLetterQuery {
                        limit: 10,
                        after: 0,
                        destination: Some("live-orders".into()),
                        contract: None,
                        error_code: Some("policy-dead-letter".into()),
                    },
                )
                .await
                .unwrap();
            assert_eq!(dead.items.len(), 1);
            assert_eq!(dead.items[0].envelope.id(), envelope.id());
            assert_eq!(
                dead.items[0].envelope.to_vec().unwrap(),
                envelope.to_vec().unwrap()
            );
        }
    }
    assert!(
        timeout(Duration::from_millis(180), effects.recv())
            .await
            .is_err()
    );
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|service| service.attempt == 1)
    );
    assert_eq!(fixture.get("stats").await["msgInCounter"], 6);
    assert_eq!(
        fixture.get("../").await,
        serde_json::json!([fixture.topic.as_str()])
    );
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    fixture.wait_for_subscriptions(|subs| subs.is_empty()).await;
    pool.close().await;
    publisher.close().await.unwrap();
    println!(
        "PostgreSQL stored the exact terminal original and scheduled a same-ID attempt; requeue dropped; each later valid message reached the same original reader"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable loopback Pulsar and PostgreSQL fixtures"]
async fn storage_admission_failure_is_not_a_stored_handler_fault() {
    let (fixture, connection) = Fixture::new().await;
    let publisher = connection
        .publisher("orders", &fixture.topic)
        .await
        .unwrap();
    let dsn = std::env::var("RADDLE_PULSAR_POLICY_POSTGRES").unwrap();
    assert_eq!(url::Url::parse(&dsn).unwrap().host_str(), Some("127.0.0.1"));
    let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
    let origin = TrustedOrigin::authenticated("unavailable-storage", "hot-tail", None).unwrap();
    let (binding, _) = DurableTailPolicy::new(
        Store::new(pool.clone()),
        "live-orders",
        origin,
        PolicySet::default(),
        1,
    )
    .unwrap();
    let tail = connection.tail_from_latest(&fixture.topic).await.unwrap();
    let mut named = connection
        .receiver(&fixture.topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let reader = reader_name(&fixture, true).await;
    pool.close().await;
    let task = tokio::spawn(async move {
        tail.listen_with_durable_policy(&binding, &Cancellation::new())
            .await
    });
    let original = Envelope::encode(&Event(1)).unwrap();
    publisher.publish("orders", &original).await.unwrap();
    assert!(matches!(
        timeout(WAIT, task).await.unwrap().unwrap(),
        Err(TailPolicyError::Storage(_))
    ));
    expect_live(&mut named, &original, true).await;
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && !subs.contains_key(&reader))
        .await;
    assert_eq!(
        fixture.get("../").await,
        serde_json::json!([fixture.topic.as_str()])
    );
    named.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "unavailable inbox reported storage admission failure; no handler/policy retry or native dead-letter publication; independent named original survived"
    );
}

use super::*;
use chrono::Timelike;
use raddle::routing::EndpointAlias;
use raddle_host::Host;
use raddle_messaging::routing::{MessageDeclaration, MessageRole, RoutingConfig, SourceOptions};
use raddle_postgres::{CronSchedule, RecurringOccurrence, Store};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};
use uuid::Uuid;

fn options() -> InvokeOptions {
    InvokeOptions {
        timeout: Some(Duration::from_secs(30)),
        remote_timeout: Duration::from_secs(20),
        allow_remote: true,
    }
    .for_skip_while_running()
}

#[tokio::test(start_paused = true)]
async fn timer_budget_keeps_local_execution_and_shorter_deadlines() {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|input: Double| async move {
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok(Answer(input.0 * 2))
        })
        .unwrap();
    let local = BusBuilder::new(runtime.build()).build();
    assert_eq!(options().remote_timeout, Duration::from_secs(5));
    let answer = local
        .invoke_with(Double(3), origin("caller"), options())
        .await
        .unwrap();
    assert_eq!(answer.0, 6);
    let short = InvokeOptions {
        timeout: Some(Duration::from_secs(1)),
        remote_timeout: Duration::from_millis(250),
        allow_remote: false,
    }
    .for_skip_while_running();
    assert!(!short.allow_remote);
    assert_eq!(short.remote_timeout, Duration::from_millis(250));
    let start = Instant::now();
    assert!(matches!(
        local.invoke_with(Double(4), origin("caller"), short).await,
        Err(InvokeError::TimedOut)
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(1));
}

struct TimerRequests {
    responder: Requests,
    seen: mpsc::UnboundedSender<Envelope>,
}

impl Consumer for TimerRequests {
    async fn accept(&self, peer: Peer, envelope: Envelope) -> Delivery {
        self.seen.send(envelope.clone()).unwrap();
        self.responder.accept(peer, envelope).await
    }
}

struct TimerReplies {
    hub: Arc<ReplyHubInvoker<Publisher>>,
    seen: mpsc::UnboundedSender<(Uuid, bool)>,
}

impl Consumer for TimerReplies {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        let request = envelope.causation_id().unwrap();
        let accepted = self
            .hub
            .accept_reply(&origin("configured-server"), envelope)
            .unwrap();
        self.seen.send((request, accepted)).unwrap();
        Delivery::Accepted
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL and loopback TCP"]
async fn next_timer_request_ignores_late_reply_and_never_publishes(pool: PgPool) {
    timeout(Duration::from_secs(30), exercise_timer(pool))
        .await
        .unwrap();
}

async fn exercise_timer(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let requests = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let replies = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let address = requests.local_addr().unwrap();
    let hub = Arc::new(
        ReplyHubInvoker::new(
            publisher("requests", address),
            1,
            "replies",
            [("requests".into(), "configured-server".into())],
        )
        .unwrap(),
    );
    let (started, mut handlers) = mpsc::unbounded_channel();
    let mut runtime = RuntimeBuilder::try_new(2).unwrap();
    runtime
        .handle(move |input: Double| {
            let started = started.clone();
            async move {
                let (release, wait) = oneshot::channel();
                started.send(release).unwrap();
                wait.await.unwrap();
                Ok(Answer(input.0 * 2))
            }
        })
        .unwrap();
    let mut responder = RemoteResponder::new(
        publisher("replies", replies.local_addr().unwrap()),
        runtime.build(),
        ["replies".into()],
    )
    .unwrap();
    responder.handle::<Double>().unwrap();
    let stop = CancellationToken::new();
    let (seen, mut incoming) = mpsc::unbounded_channel();
    let service = tokio::spawn(requests.run(
        Arc::new(TimerRequests {
            responder: Requests(responder),
            seen,
        }),
        stop.clone(),
    ));
    let (seen, mut outcomes) = mpsc::unbounded_channel();
    let listener = tokio::spawn(replies.run(
        Arc::new(TimerReplies {
            hub: hub.clone(),
            seen,
        }),
        stop.clone(),
    ));

    // Publication would leave a durable job; invocation uses only the TCP peer.
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .remote("requests", publisher("requests", address))
        .unwrap();
    builder.route::<Double>("requests").unwrap();
    builder.remote_invoker(hub.clone(), true);
    builder.durable("subscriber", store).unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Double>(MessageRole::Outgoing).unwrap())
        .unwrap();
    routing
        .source(
            "publish-only",
            "Durable subscriber",
            SourceOptions::TERMINATING,
            |_: &MessageDeclaration| Ok(vec![EndpointAlias::try_new("subscriber").unwrap()]),
        )
        .unwrap();
    let bus = builder.build_routed(routing).unwrap();
    let (done, mut results) = mpsc::unbounded_channel();
    let mut host = Host::new(Duration::from_secs(10)).unwrap();
    let timer = bus.clone();
    host.cron_timer_skip_while_running(
        "double",
        CronSchedule::new("* * * * * *", None).unwrap(),
        move |due| {
            let (timer, done) = (timer.clone(), done.clone());
            async move {
                let message = Double(due.second());
                let id = Uuid::new_v4();
                let envelope = Envelope::with_identity(id, due, &message)
                    .unwrap()
                    .with_header("raddle-recurring-schedule".into(), "double".into())
                    .unwrap();
                let context =
                    MessageContext::new(origin("configured-caller"), envelope, Utc::now());
                let start = Instant::now();
                let result = timer.invoke_context(message, context, options()).await;
                done.send((due, id, result, start.elapsed(), Utc::now()))
                    .unwrap();
            }
        },
    )
    .unwrap();
    let handle = host.handle();
    let running = tokio::spawn(host.run());
    let first = incoming.recv().await.unwrap();
    let slow = handlers.recv().await.unwrap();
    assert_eq!(hub.pending().unwrap(), 1);
    let (due, id, result, elapsed, finished) = results.recv().await.unwrap();
    assert!(matches!(result, Err(InvokeError::TimedOut)));
    assert!((Duration::from_secs(5)..Duration::from_secs(9)).contains(&elapsed));
    assert_eq!(
        RecurringOccurrence::from_envelope(&first).unwrap(),
        RecurringOccurrence {
            schedule: "double",
            occurred_at: due,
            id,
        }
    );
    let next = incoming.recv().await.unwrap();
    let current = handlers.recv().await.unwrap();
    handle.shutdown();
    let occurrence = RecurringOccurrence::from_envelope(&next).unwrap();
    assert_ne!(occurrence.id, id);
    assert_eq!(occurrence.schedule, "double");
    assert_eq!(occurrence.occurred_at.timestamp_subsec_nanos(), 0);
    assert_eq!(occurrence.occurred_at.timestamp(), finished.timestamp() + 1);
    assert!(occurrence.occurred_at > due + chrono::TimeDelta::seconds(5));
    // The old handler finishes with the sole registration occupied by the next tick.
    slow.send(()).unwrap();
    assert_eq!(outcomes.recv().await.unwrap(), (id, false));
    assert_eq!(hub.pending().unwrap(), 1);
    current.send(()).unwrap();
    assert_eq!(outcomes.recv().await.unwrap(), (occurrence.id, true));
    let (due, id, result, _, _) = results.recv().await.unwrap();
    assert_eq!((due, id), (occurrence.occurred_at, occurrence.id));
    assert_eq!(result.unwrap().0, next.decode::<Double>().unwrap().0 * 2);
    running.await.unwrap().unwrap();
    assert_eq!(hub.pending().unwrap(), 0);
    assert!(incoming.try_recv().is_err());

    // Cancel an admitted request and observe its late reply independently.
    let message = Double(42);
    let context = MessageContext::new(
        origin("configured-caller"),
        Envelope::encode(&message).unwrap(),
        Utc::now(),
    );
    let cancel = context.cancellation().clone();
    let caller = bus.clone();
    let pending =
        tokio::spawn(async move { caller.invoke_context(message, context, options()).await });
    let request = incoming.recv().await.unwrap();
    let release = handlers.recv().await.unwrap();
    cancel.cancel();
    assert!(matches!(
        pending.await.unwrap(),
        Err(InvokeError::Cancelled)
    ));
    assert_eq!(hub.pending().unwrap(), 0);
    release.send(()).unwrap();
    assert_eq!(outcomes.recv().await.unwrap(), (request.id(), false));

    let short = InvokeOptions {
        remote_timeout: Duration::from_millis(250),
        ..options()
    }
    .for_skip_while_running();
    let start = Instant::now();
    let result = bus
        .invoke_with(Double(9), origin("configured-caller"), short)
        .await;
    assert!(matches!(result, Err(InvokeError::TimedOut)));
    assert!((short.remote_timeout..Duration::from_secs(4)).contains(&start.elapsed()));
    assert_eq!(hub.pending().unwrap(), 0);
    let short_id = incoming.recv().await.unwrap().id();
    handlers.recv().await.unwrap().send(()).unwrap();
    assert_eq!(outcomes.recv().await.unwrap(), (short_id, false));
    stop.cancel();
    service.await.unwrap().unwrap();
    listener.await.unwrap().unwrap();

    // Includes ready and dead jobs. Prove the subscriber is live with a separate publication.
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    bus.publish(&Double(7), origin("configured-caller"))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE destination='subscriber' AND status='ready'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}

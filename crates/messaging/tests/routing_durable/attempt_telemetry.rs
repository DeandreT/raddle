use std::sync::Mutex;

use raddle_messaging::scoped::CommitReceipt;
use raddle_messaging::{EndpointObservation, ObservedOperation};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event as TraceEvent, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};
use uuid::Uuid;

use super::{
    Arc, AtomicI32, AtomicUsize, BTreeMap, BoxFuture, BusBuilder, CancellationToken,
    DurableEndpoint, Duration, Endpoint, Envelope, Fault, HandleFuture, HandlerOutput, Host, Inbox,
    Limits, LocalOnlyFlush, MessageContext, Ordering, PgPool, Projected, Publisher, Receiver,
    RuntimeBuilder, Scope, ScopedHandler, Store, Utc, origin, retry,
};

const BUDGET: Duration = Duration::from_secs(10);
const TRACE: &str = "00-1234567890abcdef1234567890abcdef-9876543210abcdef-01";
const PRIVATE_HEADER: &str = "not-for-tracing";

#[derive(Debug, Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
}

#[derive(Debug, Default)]
struct Attempt {
    fields: Fields,
    phases: Vec<Fields>,
}

struct Capture(Arc<Mutex<Vec<Attempt>>>);

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let span = ctx.span(id).unwrap();
        if span.name() == "raddle.durable.handle" {
            let mut observation = Attempt::default();
            attrs.record(&mut observation.fields);
            span.extensions_mut().insert(observation);
        }
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(observation) = ctx.span(id).unwrap().extensions_mut().get_mut::<Attempt>() {
            record.record(&mut observation.fields);
        }
    }

    fn on_event(&self, event: &TraceEvent<'_>, ctx: Context<'_, S>) {
        if event.metadata().target() != "raddle_messaging::attempt" {
            return;
        }
        let span = ctx.event_span(event).unwrap();
        let mut extensions = span.extensions_mut();
        let attempt = extensions.get_mut::<Attempt>().unwrap();
        let mut fields = Fields::default();
        event.record(&mut fields);
        attempt.phases.push(fields);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        if let Some(observation) = ctx.span(&id).unwrap().extensions_mut().remove::<Attempt>() {
            self.0.lock().unwrap().push(observation);
        }
    }
}

struct Persist {
    fail_first: bool,
    calls: AtomicUsize,
    committed: Arc<Notify>,
}

impl ScopedHandler<Projected> for Persist {
    type Resources = ();
    type Reply = ();
    type Error = Fault;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Fault>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Projected,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Fault> {
        Box::pin(async move {
            let first = self.calls.fetch_add(1, Ordering::Relaxed) == 0;
            let reference = if self.fail_first && first { 2 } else { 1 };
            sqlx::query("INSERT INTO fixture_written (value, allowed) VALUES ($1, $2)")
                .bind(message.0)
                .bind(reference)
                .execute(scope.connection())
                .await
                .map_err(|_| Fault)?;
            Ok(HandlerOutput::reply(()))
        })
    }

    fn after_commit<'a>(
        &'a self,
        _: &'a mut (),
        _: &'a CommitReceipt,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Fault>> {
        Box::pin(async {
            self.committed.notify_one();
            Ok(())
        })
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_tcp_receive_retry_reports_attempts_and_only_the_real_commit(pool: PgPool) {
    let traces = Arc::new(Mutex::new(Vec::new()));
    tracing::subscriber::set_global_default(Registry::default().with(Capture(traces.clone())))
        .unwrap();
    let store = Store::new(pool.clone());
    sqlx::raw_sql(
        "CREATE TABLE fixture_allowed (id integer PRIMARY KEY);
         INSERT INTO fixture_allowed VALUES (1);
         CREATE TABLE fixture_written (value integer PRIMARY KEY, allowed integer REFERENCES fixture_allowed
             DEFERRABLE INITIALLY DEFERRED);",
    ).execute(&pool).await.unwrap();

    let mut host = Host::new(BUDGET).unwrap();
    let mut receiver_bus = BusBuilder::new(RuntimeBuilder::default().build());
    receiver_bus.durable("selected", store.clone()).unwrap();
    receiver_bus.durable("quiet", store.clone()).unwrap();
    receiver_bus.route::<Projected>("selected").unwrap();
    let (taps, mut attempts) = mpsc::unbounded_channel::<EndpointObservation>();
    receiver_bus
        .wire_tap("selected", move |event| {
            let _ = taps.send(event);
        })
        .unwrap();
    let receiver_bus = receiver_bus.build();
    let quiet = Arc::new(Notify::new());
    for (name, traced) in [("selected", true), ("quiet", false)] {
        let mut lane = DurableEndpoint::new(store.clone(), name, 1, retry()).unwrap();
        lane.trace_attempts(traced);
        lane.message_bus(receiver_bus.clone());
        lane.handle::<Projected, _>(
            Arc::new(Persist {
                fail_first: traced,
                calls: AtomicUsize::new(0),
                committed: if traced {
                    Arc::new(Notify::new())
                } else {
                    quiet.clone()
                },
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
        lane.attach(&mut host, Duration::from_millis(10)).unwrap();
    }
    let stop_host = host.handle();
    let hosting = tokio::spawn(host.run());
    let peer = Arc::new(Inbox {
        bus: receiver_bus.clone(),
        failing: AtomicI32::new(-1),
        lost_ack: AtomicI32::new(-1),
        calls: AtomicUsize::new(0),
    });
    let listening = Receiver::bind("127.0.0.1:0".parse().unwrap(), Limits::default())
        .await
        .unwrap();
    let address = listening.local_addr().unwrap();
    let transport = Publisher::try_new(
        BTreeMap::from([(
            "remote".into(),
            Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
        )]),
        Limits::default(),
    )
    .unwrap();
    let stop_listener = CancellationToken::new();
    let listening = tokio::spawn(listening.run(peer, stop_listener.clone()));
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("remote", transport).unwrap();
    sender.route::<Projected>("remote").unwrap();
    let (published, mut sends) = mpsc::unbounded_channel::<EndpointObservation>();
    sender
        .wire_tap("remote", move |event| {
            let _ = published.send(event);
        })
        .unwrap();
    let conversation = Uuid::from_u128(18);
    let cause = Uuid::from_u128(19);
    let envelope = Envelope::encode(&Projected(548))
        .unwrap()
        .correlated(conversation, cause)
        .unwrap()
        .with_header("traceparent".into(), TRACE.into())
        .unwrap()
        .with_header("tenant".into(), PRIVATE_HEADER.into())
        .unwrap();
    let id = envelope.id();
    sender
        .build()
        .dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
        .await
        .unwrap();
    let send = timeout(BUDGET, sends.recv()).await.unwrap().unwrap();
    assert_eq!(send.message_id, id);
    assert!(send.succeeded);
    assert_eq!(send.operation, ObservedOperation::Publish);

    for success in [false, true] {
        let attempt = timeout(BUDGET, attempts.recv()).await.unwrap().unwrap();
        assert_eq!(attempt.endpoint, "selected");
        assert_eq!(attempt.operation, ObservedOperation::DurableHandle);
        assert_eq!(attempt.message_id, id);
        assert_eq!(attempt.succeeded, success);
    }
    receiver_bus
        .send_to("quiet", &Projected(549), origin())
        .await
        .unwrap();
    timeout(BUDGET, quiet.notified()).await.unwrap();
    stop_host.shutdown();
    timeout(BUDGET, hosting).await.unwrap().unwrap().unwrap();
    stop_listener.cancel();
    timeout(BUDGET, listening).await.unwrap().unwrap().unwrap();
    assert!(attempts.try_recv().is_err());

    let values: Vec<i32> = sqlx::query_scalar("SELECT value FROM fixture_written ORDER BY value")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(values, [548, 549]);
    let observations = traces.lock().unwrap();
    assert_eq!(observations.len(), 2, "{observations:?}");
    for (observation, success) in observations.iter().zip([false, true]) {
        let fields = &observation.fields.0;
        assert_eq!(fields["endpoint"], "selected");
        assert_eq!(fields["tenant"], "routing-tenant");
        assert_eq!(fields["source"], "configured-peer");
        assert_eq!(fields["message_id"], id.to_string());
        assert_eq!(fields["correlation_id"], conversation.to_string());
        assert!(fields["causation_id"].contains(&cause.to_string()));
        assert_eq!(fields["trace_id"], &TRACE[3..35]);
        assert_eq!(fields["parent_span_id"], &TRACE[36..52]);
        assert!(fields["handler_type"].ends_with("::Persist"));
        assert!(fields["envelope_age_ms"].parse::<u64>().is_ok());
        assert!(!fields.contains_key("transport_lag_ms"));
        assert!(!fields.contains_key("receive_dwell_ms"));
        let actual: Vec<_> = observation
            .phases
            .iter()
            .map(|fields| (fields.0["phase"].as_str(), fields.0["succeeded"].as_str()))
            .collect();
        let tail = if success {
            [
                ("commit", "true"),
                ("outbox_flush", "true"),
                ("attempt_finished", "true"),
            ]
        } else {
            [
                ("commit", "false"),
                ("exception", "false"),
                ("attempt_finished", "false"),
            ]
        };
        assert_eq!(
            actual,
            [
                ("deserialization", "true"),
                ("handler_started", "true"),
                ("handler_finished", "true"),
                tail[0],
                tail[1],
                tail[2]
            ]
        );
    }
    assert_ne!(
        observations[0].fields.0["span_id"],
        observations[1].fields.0["span_id"]
    );
    let output = format!("{observations:?}");
    assert!(!output.contains(PRIVATE_HEADER));
    assert!(!output.contains("violates foreign key"));
}

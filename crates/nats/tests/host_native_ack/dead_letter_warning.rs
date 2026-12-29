use super::{
    Bounds, Envelope, Fixture, GroupId, Host, NativeDisposition, Order, Provision, StorageType,
    StreamConfig, WAIT, mpsc, timeout,
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

#[derive(Default)]
struct Warning {
    endpoint: String,
    message: String,
}

impl Visit for Warning {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "endpoint" => self.endpoint = value.into(),
            "message" => self.message = value.into(),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

struct Warnings(mpsc::UnboundedSender<Warning>);

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && metadata.target() == "raddle_nats::native_ack"
            && *metadata.level() == Level::WARN
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut warning = Warning::default();
        event.record(&mut warning);
        self.0.send(warning).unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn dead_letter_warns_only_for_the_endpoint_without_a_destination() {
    let fixture = Fixture::new().await;
    // Keep the same writable DLQ available for both registrations.
    let dlq = format!("{}-outside", fixture.stream);
    fixture
        .jet
        .provision_stream(
            StreamConfig {
                name: dlq.clone(),
                subjects: vec![format!("{dlq}.dead")],
                storage: StorageType::File,
                ..StreamConfig::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
    let mut dead = fixture.observer.get_stream(&dlq).await.unwrap();
    let mut source = fixture.observer.get_stream(&fixture.stream).await.unwrap();
    let (send, mut warnings) = mpsc::unbounded_channel();
    // Host tasks share this test's runtime thread. Never install a global subscriber.
    let _capture = tracing::subscriber::set_default(Warnings(send));
    for (number, destination) in [(1, None), (2, Some("unbound-dlq"))] {
        let endpoint = format!("{}-{number}", fixture.stream);
        let mut settings = fixture.settings(WAIT);
        settings.source.endpoint = endpoint.clone();
        settings.dead_letter = destination.map(String::from);
        let mut host = Host::new(WAIT).unwrap();
        let handle = host.handle();
        let (seen, mut handled) = mpsc::unbounded_channel();
        fixture
            .jet
            .native_ack(settings)
            .unwrap()
            .attach(&mut host, "jetstream-native", move |input| {
                seen.send((input.envelope.id(), input.position)).unwrap();
                async { NativeDisposition::DeadLetter }
            })
            .unwrap();
        let task = tokio::spawn(host.run());
        fixture.wait_info(|_| true).await;
        let (id, sequence) = fixture.publish(number, &GroupId::new("orders")).await;
        let (received, position) = timeout(WAIT, handled.recv()).await.unwrap().unwrap();
        assert_eq!(
            (received, position.sequence, position.attempt),
            (id, sequence, 1)
        );
        fixture
            .wait_info(|info| {
                info.num_ack_pending == 0 && info.ack_floor.stream_sequence == sequence
            })
            .await;
        handle.shutdown();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
        // A cancelled pull from the old Host must not consume the control.
        fixture.wait_info(|info| info.num_waiting == 0).await;
        assert!(handled.is_empty());
        assert_eq!(source.info().await.unwrap().state.last_sequence, sequence);
        let state = &dead.info().await.unwrap().state;
        if destination.is_none() {
            let warning = warnings.try_recv().unwrap();
            assert_eq!(warning.endpoint, endpoint);
            assert!(warning.message.contains("no configured destination"));
            assert!(warning.message.contains("terminated without a copy"));
            assert_eq!((state.messages, state.last_sequence), (0, 0));
        } else {
            assert_eq!((state.messages, state.last_sequence), (1, 1));
            let raw = dead.get_raw_message(1).await.unwrap();
            let copy = Envelope::from_slice(&raw.payload, Bounds::default().envelope).unwrap();
            assert_eq!(copy.id(), id);
            assert_eq!(copy.decode::<Order>().unwrap().0, number);
        }
        assert!(warnings.is_empty());
    }
    fixture.core.close().await.unwrap();
}

//! Business values are opt-in on the ordinary typed bus handler path.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageStartAudit, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

#[derive(Serialize, Deserialize)]
struct Notice {
    category: String,
    private_note: String,
}

impl WireMessage for Notice {
    const NAME: &'static str = "test.audit-notice";
    const VERSION: u32 = 2;
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
}

#[derive(Clone, Default)]
struct AuditEvents(Arc<Mutex<Vec<(Level, Fields)>>>);

impl<S: Subscriber> Layer<S> for AuditEvents {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().name() == "message_start_audit" {
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields));
        }
    }
}

#[tokio::test]
async fn ordinary_handler_start_logs_only_the_selected_business_member_at_its_level() {
    let events = AuditEvents::default();
    let subscriber = Registry::default().with(events.clone());
    async {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        let settings = QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        };
        let (queue, _runner) = LocalQueue::new(settings).unwrap();
        for endpoint in ["audited", "disabled", "unconfigured"] {
            builder.local(endpoint, queue.clone()).unwrap();
        }
        let at_handler_start = events.clone();
        let logged_at_start = Arc::new(AtomicBool::new(false));
        let handler_observed = Arc::clone(&logged_at_start);
        builder
            .handle_with_start_audit(
                "audited",
                MessageStartAudit::new(Level::WARN).member("category", |m: &Notice| &m.category),
                move |_: Notice, _| {
                    handler_observed.store(
                        at_handler_start.0.lock().unwrap().len() == 1,
                        Ordering::Relaxed,
                    );
                    async { Err(QueueError::Handler) }
                },
            )
            .unwrap();
        builder
            .handle_with_start_audit(
                "disabled",
                MessageStartAudit::new(LevelFilter::OFF)
                    .member("category", |_: &Notice| -> &String {
                        panic!("audit is disabled")
                    }),
                |_: Notice, _| async { Ok(()) },
            )
            .unwrap();
        builder
            .handle("unconfigured", |_: Notice, _| async { Ok(()) })
            .unwrap();
        let bus = builder.build();
        let notice = Notice {
            category: "synthetic-category".into(),
            private_note: "unselected-synthetic-sibling".into(),
        };
        let origin = TrustedOrigin::authenticated("test", "audit-fixture", None).unwrap();
        let envelope = Envelope::encode(&notice).unwrap();
        let id = envelope.id();
        let result = bus
            .receiving_endpoint("audited", origin.clone())
            .unwrap()
            .dispatch(envelope)
            .await;
        assert!(matches!(result, Err(BusError::Queue(QueueError::Handler))));
        assert!(logged_at_start.load(Ordering::Relaxed));
        bus.send_to("disabled", &notice, origin.clone())
            .await
            .unwrap();
        bus.send_to("unconfigured", &notice, origin).await.unwrap();
        assert_eq!(
            events.0.lock().unwrap().as_slice(),
            &[(
                Level::WARN,
                Fields(BTreeMap::from([
                    ("message".into(), "Starting to process message".into()),
                    ("message_contract".into(), Notice::NAME.into()),
                    ("message_id".into(), id.to_string()),
                    ("message_version".into(), Notice::VERSION.to_string()),
                    ("member".into(), "category".into()),
                    ("value".into(), "synthetic-category".into()),
                ])),
            )]
        );
    }
    .with_subscriber(subscriber)
    .await;
}

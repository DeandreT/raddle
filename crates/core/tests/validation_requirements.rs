//! Non-exceptional validation through ordinary typed runtime invocation.
#![allow(clippy::unwrap_used)]

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use raddle::{
    Request, RuntimeBuilder,
    pipeline::{Pipeline, RequirementResult},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
    span::{Attributes, Id, Record},
};

struct Submit(String);
impl Request for Submit {
    type Reply = String;
    type Error = Infallible;
}

struct Warnings(Arc<Mutex<Vec<String>>>);

impl Visit for Warnings {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "warnings" {
            self.0.lock().unwrap().push(format!("{value:?}"));
        }
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() == Level::WARN
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        event.record(&mut Warnings(self.0.clone()));
    }
}

#[tokio::test]
async fn asynchronous_requirements_can_normalize_or_stop_with_and_without_warnings() {
    let handled = Arc::new(AtomicUsize::new(0));
    let pipeline = Pipeline::new({
        let handled = handled.clone();
        move |Submit(value): Submit, _| {
            handled.fetch_add(1, Ordering::SeqCst);
            async move { Ok(value) }
        }
    })
    .require(|Submit(value): Submit, _| async move {
        tokio::task::yield_now().await;
        let value = value.trim().to_owned();
        match value.as_str() {
            "" => RequirementResult::Stop {
                reply: "ignored".into(),
                warnings: Vec::new(),
            },
            "invalid" => RequirementResult::Stop {
                reply: "rejected".into(),
                warnings: vec!["invalid order".into()],
            },
            _ => RequirementResult::Continue(Submit(value)),
        }
    });
    let mut builder = RuntimeBuilder::default();
    builder.handle_pipeline(pipeline).unwrap();
    let runtime = builder.build();
    let warnings = Arc::new(Mutex::new(Vec::new()));
    async {
        assert_eq!(
            runtime.invoke(Submit("  ".into())).await.unwrap(),
            "ignored"
        );
        assert!(warnings.lock().unwrap().is_empty());
        assert_eq!(
            runtime.invoke(Submit("invalid".into())).await.unwrap(),
            "rejected"
        );
        assert_eq!(handled.load(Ordering::SeqCst), 0);
        assert_eq!(
            runtime.invoke(Submit(" order ".into())).await.unwrap(),
            "order"
        );
        assert_eq!(handled.load(Ordering::SeqCst), 1);
    }
    .with_subscriber(Warnings(warnings.clone()))
    .await;
    assert_eq!(&*warnings.lock().unwrap(), &["[\"invalid order\"]"]);
}

#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

#[derive(Default, Debug, PartialEq)]
struct Fields(BTreeMap<&'static str, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, _: &dyn std::fmt::Debug) {
        panic!("unexpected non-string field {}", field.name());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }
}

#[derive(Clone, Default)]
pub(crate) struct Capture(Arc<Mutex<Vec<Fields>>>);

type Expected<'a> = (&'a str, Option<(&'a str, &'a str)>);

impl Capture {
    pub(crate) fn assert_events(&self, expected: &[Expected<'_>]) {
        let actual = std::mem::take(&mut *self.0.lock().expect("capture lock"));
        assert_eq!(actual.len(), expected.len());
        for (event, &(kind, labels)) in actual.iter().zip(expected) {
            let mut fields = BTreeMap::from([("exception.type", kind.to_owned())]);
            if let Some((stage, category)) = labels {
                fields.insert("stage", stage.to_owned());
                fields.insert("category", category.to_owned());
            }
            assert_eq!(event.0, fields);
        }
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        if event.metadata().target() == "raddle_messaging::attempt_failure" {
            assert!(event.is_root());
            assert!(ctx.event_span(event).is_none());
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().expect("capture lock").push(fields);
        }
    }
}

use chrono::TimeDelta;
use tracing::Span;
use uuid::Uuid;

use crate::MessageContext;
use crate::scoped::Failure;

/// Failure telemetry never formats an error, its sources, or message data.
/// Rust type names are diagnostic labels, not stable wire identifiers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum AttemptFailureTrace {
    /// Do not emit failure events.
    #[default]
    Off,
    /// Emit only `exception.type` (a concrete type or a fixed runtime label).
    TypeOnly,
    /// Also emit a fixed `stage` and `category`, without text or stack traces.
    Redacted,
}

impl AttemptFailureTrace {
    pub(crate) fn decode_failed(self) {
        self.emit(
            "deserialization",
            std::any::type_name::<raddle::wire::WireError>(),
            "wire",
        );
    }

    pub(crate) fn commit_failed(self) {
        self.emit(
            "commit",
            std::any::type_name::<raddle_postgres::Error>(),
            "database",
        );
    }

    pub(crate) fn failure<E: std::error::Error + 'static>(
        self,
        stage: &'static str,
        failure: &Failure<E>,
    ) {
        if self == Self::Off {
            return;
        }
        let (kind, category) = match failure {
            Failure::Handler(_) => (std::any::type_name::<E>(), "handler"),
            Failure::Wire(_) => (std::any::type_name::<raddle::wire::WireError>(), "wire"),
            Failure::Effect(_) => (
                std::any::type_name::<crate::effects::EffectError>(),
                "effect",
            ),
            Failure::Database(_) | Failure::UncertainDatabase(_) => {
                (std::any::type_name::<raddle_postgres::Error>(), "database")
            }
            Failure::TimedOut => ("TimedOut", "timeout"),
            Failure::Panicked => ("Panicked", "panic"),
            Failure::Closed => ("Closed", "closed"),
            Failure::Cancelled => return,
        };
        self.emit(stage, kind, category);
    }

    fn emit(self, stage: &'static str, kind: &'static str, category: &'static str) {
        match self {
            Self::Off => (),
            Self::TypeOnly => tracing::event!(
                target: "raddle_messaging::attempt_failure", parent: None,
                tracing::Level::ERROR, { "exception.type" = kind }
            ),
            Self::Redacted => tracing::event!(
                target: "raddle_messaging::attempt_failure", parent: None,
                tracing::Level::ERROR, { "exception.type" = kind, stage, category }
            ),
        }
    }
}

pub(crate) fn span(endpoint: &str, context: &MessageContext) -> Span {
    let envelope = context.envelope();
    let parent = envelope
        .headers()
        .get("traceparent")
        .and_then(|value| trace_parent(value));
    let local_trace = Uuid::new_v4().simple().to_string();
    let trace_id = parent.map_or(local_trace.as_str(), |(trace, _, _)| trace);
    let span_id = Uuid::new_v4().as_u64_pair().0;
    let span = tracing::info_span!(
        "raddle.durable.handle",
        endpoint,
        contract = envelope.contract(),
        version = envelope.version(),
        message_id = %envelope.id(),
        correlation_id = %context.correlation_id(),
        causation_id = ?envelope.causation_id(),
        tenant = context.origin().tenant(),
        source = context.origin().source(),
        trace_id,
        span_id = %format_args!("{span_id:016x}"),
        parent_span_id = tracing::field::Empty,
        handler_type = tracing::field::Empty,
        envelope_age_ms = tracing::field::Empty,
    );
    if let Some((_, parent, _)) = parent {
        span.record("parent_span_id", parent);
    }
    if let Some(age) = nonnegative_millis(context.now() - envelope.created_at()) {
        span.record("envelope_age_ms", age);
    }
    span
}

fn nonnegative_millis(duration: TimeDelta) -> Option<i64> {
    (duration >= TimeDelta::zero()).then(|| duration.num_milliseconds())
}

// The envelope can carry arbitrary headers; record only validated W3C v00 IDs.
pub(crate) fn trace_parent(value: &str) -> Option<(&str, &str, &str)> {
    let mut fields = value.split('-');
    let (Some("00"), Some(trace), Some(parent), Some(flags), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return None;
    };
    let lower_hex = |text: &str, size| {
        text.len() == size
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    (lower_hex(trace, 32)
        && lower_hex(parent, 16)
        && lower_hex(flags, 2)
        && trace.bytes().any(|digit| digit != b'0')
        && parent.bytes().any(|digit| digit != b'0'))
    .then_some((trace, parent, flags))
}

pub(crate) fn phase(context: &MessageContext, phase: &'static str, succeeded: bool) {
    if context.trace_durable_attempt() {
        tracing::info!(target: "raddle_messaging::attempt", phase, succeeded);
    }
}

#[cfg(test)]
#[path = "../tests/support/failure_capture.rs"]
mod failure_capture;

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;
    use tracing_subscriber::layer::SubscriberExt;

    struct Hostile;

    impl fmt::Display for Hostile {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("unexpected Display")
        }
    }
    impl fmt::Debug for Hostile {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("unexpected Debug")
        }
    }
    impl std::error::Error for Hostile {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            panic!("unexpected source traversal")
        }
    }

    #[test]
    fn failure_modes_are_parentless_and_never_format_errors() {
        let capture = failure_capture::Capture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            let _parent = tracing::info_span!("ambient", tenant = "private").entered();
            let error = Failure::Handler(Hostile);
            AttemptFailureTrace::default().failure("execution", &error);
            AttemptFailureTrace::Redacted.failure("execution", &Failure::<Hostile>::Cancelled);
            capture.assert_events(&[]);
            AttemptFailureTrace::TypeOnly.failure("execution", &error);
            AttemptFailureTrace::Redacted.failure("execution", &error);
            let kind = std::any::type_name::<Hostile>();
            capture.assert_events(&[(kind, None), (kind, Some(("execution", "handler")))]);
        });
    }

    #[test]
    fn attempt_age_omits_negative_submillisecond_durations() {
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(-1)), None);
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(1)), Some(0));
    }
}

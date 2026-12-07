use chrono::TimeDelta;
use tracing::Span;
use uuid::Uuid;

use crate::MessageContext;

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
mod tests {
    use super::*;

    #[test]
    fn attempt_age_omits_negative_submillisecond_durations() {
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(-1)), None);
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(1)), Some(0));
    }
}

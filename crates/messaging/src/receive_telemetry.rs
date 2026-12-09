use std::time::Instant;

use chrono::{DateTime, TimeDelta, Utc};
use tracing::Span;

/// A receipt observed by this process, never persisted on an envelope or
/// copied to the context of a returned message.
pub(crate) struct ReceiveTrace {
    received_at: DateTime<Utc>,
    started: Instant,
    span: Span,
}

impl ReceiveTrace {
    pub(crate) fn rabbitmq(endpoint: &str) -> Self {
        let received_at = Utc::now();
        let started = Instant::now();
        let span = tracing::info_span!(
            "raddle.receive",
            transport = "rabbitmq",
            endpoint,
            transport_lag_ms = tracing::field::Empty,
            receive_dwell_ms = tracing::field::Empty,
        );
        Self {
            received_at,
            started,
            span,
        }
    }

    pub(crate) fn decode_span(&self, payload_size_bytes: usize) -> Span {
        tracing::info_span!(
            parent: &self.span,
            "raddle.receive.deserialize",
            payload_size_bytes,
        )
    }

    pub(crate) fn record_lag(&self, created_at: DateTime<Utc>) {
        if let Some(lag) = nonnegative_millis(self.received_at - created_at) {
            self.span.record("transport_lag_ms", lag);
        }
    }

    pub(crate) fn record_handler_start(&self) {
        let dwell = self.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        self.span.record("receive_dwell_ms", dwell);
    }
}

fn nonnegative_millis(duration: TimeDelta) -> Option<i64> {
    (duration >= TimeDelta::zero()).then(|| duration.num_milliseconds())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_submillisecond_observation_is_not_reported_as_zero() {
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(-1)), None);
        assert_eq!(nonnegative_millis(TimeDelta::microseconds(1)), Some(0));
    }
}

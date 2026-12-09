use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};

use super::ModelCompletion;

pub(super) struct UsageMetrics {
    input: Counter<u64>,
    output: Counter<u64>,
    total: Counter<u64>,
}

impl UsageMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        let counter = |name| meter.u64_counter(name).with_unit("{token}").build();
        Self {
            input: counter("raddle.ai.callout.input_tokens"),
            output: counter("raddle.ai.callout.output_tokens"),
            total: counter("raddle.ai.callout.total_tokens"),
        }
    }

    pub(super) fn record(&self, tag: Option<&str>, answer: &ModelCompletion) {
        if answer.input_tokens.is_none()
            && answer.output_tokens.is_none()
            && answer.total_tokens.is_none()
        {
            return;
        }
        let dimensions = [
            KeyValue::new("raddle.ai.tag", tag.unwrap_or("untagged").to_owned()),
            KeyValue::new(
                "gen_ai.response.model",
                answer
                    .model_id
                    .as_deref()
                    .unwrap_or("unspecified")
                    .to_owned(),
            ),
        ];
        if let Some(input) = answer.input_tokens {
            self.input.add(input, &dimensions);
        }
        if let Some(output) = answer.output_tokens {
            self.output.add(output, &dimensions);
        }
        if let Some(total) = answer.total_tokens.filter(|total| *total > 0) {
            self.total.add(total, &dimensions);
        }
    }
}

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use tonic::Code;

use crate::config::valid_resource;
use crate::{PublishError, PublishReceipt, Publisher};

/// Explicit native terminal publication route for one configured source topic.
pub struct NativeDeadLetter {
    source_topic: String,
    publisher: Publisher,
}

impl NativeDeadLetter {
    /// Pins the topic that feeds this subscription and a separate terminal
    /// publisher. The application supplies the source topic from its trusted
    /// provisioning plan; the broker delivery cannot change it.
    pub fn new(source_topic: &str, publisher: Publisher) -> Result<Self, PublishError> {
        if !valid_resource(source_topic, "topics") || source_topic == publisher.topic() {
            return Err(PublishError::Invalid);
        }
        Ok(Self {
            source_topic: source_topic.into(),
            publisher,
        })
    }

    pub(crate) async fn forward(
        &self,
        tenant: &str,
        subscription: &str,
        envelope: &Envelope,
        failure: Failure,
    ) -> Result<PublishReceipt, PublishError> {
        if failure.attempts == 0 || failure.exception_type.is_empty() {
            return Err(PublishError::Invalid);
        }
        let attributes = BTreeMap::from([
            (
                "exception-type".into(),
                bounded_attribute(failure.exception_type),
            ),
            (
                "exception-message".into(),
                bounded_attribute(failure.message),
            ),
            ("exception-stack".into(), bounded_attribute(failure.stack)),
            (
                "failed-at".into(),
                failure.failed_at.timestamp_millis().to_string(),
            ),
            ("original-destination".into(), self.source_topic.clone()),
            ("original-subscription".into(), subscription.into()),
            ("attempts".into(), failure.attempts.to_string()),
        ]);
        self.publisher
            .publish_diagnostic(tenant, envelope, attributes)
            .await
    }
}

fn bounded_attribute(mut value: String) -> String {
    value.truncate(value.floor_char_boundary(1024));
    value
}

/// Locally observed terminal failure. The application supplies the attempts;
/// delivery fields and user headers are not a failure policy.
pub struct Failure {
    /// Handler failure type or application code.
    pub exception_type: String,
    /// Handler failure message.
    pub message: String,
    /// Stack or equivalent diagnostic detail.
    pub stack: String,
    /// UTC time of the handler failure.
    pub failed_at: DateTime<Utc>,
    /// Number of application processing attempts, including the current one.
    pub attempts: u32,
}

/// Application decision for an inline delivery.
pub enum InlineDisposition {
    /// Handling succeeded; attempt the original ACK.
    Complete,
    /// Handling requires redelivery of the original.
    Retry,
    /// Apply the explicitly configured terminal topic.
    DeadLetter(Failure),
}

/// Inline handling result, independent of the original receipt's settlement.
pub enum InlineOutcome {
    /// Handler accepted the input.
    Complete,
    /// Handler requested retry.
    Retry,
    /// Input could not be mapped, so the handler was not called.
    Invalid,
    /// Terminal copy outcome. Only a valid broker ID permits the source ACK.
    DeadLetter(Result<PublishReceipt, PublishError>),
}

/// Inline result and the independent source acknowledgment or redelivery RPC.
pub struct InlineReport {
    /// Handling or publication outcome.
    pub outcome: InlineOutcome,
    /// The original settlement RPC outcome. Even a successful RPC does not
    /// prevent duplicate delivery in Pub/Sub's at-least-once mode.
    pub settlement: Result<(), Code>,
}

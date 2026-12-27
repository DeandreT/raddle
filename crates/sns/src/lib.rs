//! Native Amazon SNS publishing and explicit SQS subscription topology.

mod publisher;
mod topology;
#[cfg(feature = "wolverine-interop")]
pub mod wolverine;

use aws_sdk_sns::Client;
use aws_sdk_sns::config::retry::RetryConfig;
use aws_sdk_sns::error::{ProvideErrorMetadata, SdkError};

pub use publisher::{Publication, Publisher, Route};
pub use raddle_sqs::{
    Attribute, Canonical, CloudEvents, DeliveryOptions, EnvelopeMapper, Error, Message, RawJson,
    Timing,
};
pub use topology::{Subscription, SubscriptionOptions, Topic, TopicDefinition, Topology};

fn client_without_retries(client: &Client) -> Client {
    Client::from_conf(
        client
            .config()
            .to_builder()
            .retry_config(RetryConfig::disabled())
            .build(),
    )
}

fn classify<E: ProvideErrorMetadata>(error: SdkError<E>) -> Error {
    match error {
        SdkError::ConstructionFailure(_) => Error::Configuration,
        SdkError::ServiceError(context) => {
            let status = context.raw().status().as_u16();
            let code = context.err().code().unwrap_or_default();
            service_error(code, status)
        }
        _ => Error::Uncertain,
    }
}

fn service_error(code: &str, status: u16) -> Error {
    match code {
        "Throttled"
        | "Throttling"
        | "ThrottlingException"
        | "TooManyRequestsException"
        | "KMSThrottling"
        | "KMSThrottlingException" => Error::Retryable,
        "RequestTimeout" | "RequestTimeoutException" => Error::Uncertain,
        _ if status == 429 => Error::Retryable,
        _ if (400..500).contains(&status) && status != 408 => Error::Rejected,
        _ => Error::Uncertain,
    }
}

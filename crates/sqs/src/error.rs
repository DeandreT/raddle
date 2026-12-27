use aws_sdk_sqs::error::{ProvideErrorMetadata, SdkError};
use raddle::transport::TransportError;

/// Failure classification without including AWS credentials, URLs or payloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid endpoint, option or local resource configuration.
    #[error("invalid AWS messaging configuration")]
    Configuration,
    /// The mapper cannot represent or interpret this message.
    #[error("AWS message cannot be mapped")]
    Mapping,
    /// The request was definitively refused.
    #[error("AWS messaging request rejected")]
    Rejected,
    /// The broker refused the request with a retryable response, e.g. throttling.
    #[error("AWS messaging request must be retried")]
    Retryable,
    /// A broker decision was not observed; do not assume the request had no effect.
    #[error("AWS messaging outcome is uncertain")]
    Uncertain,
    /// This receipt no longer provides custody authority.
    #[error("SQS receipt no longer owns a visible lease")]
    LeaseLost,
}

impl From<Error> for TransportError {
    fn from(value: Error) -> Self {
        match value {
            Error::Configuration | Error::Mapping | Error::Rejected => Self::Rejected,
            _ => Self::Transient,
        }
    }
}

pub(crate) fn classify<E: ProvideErrorMetadata>(error: SdkError<E>, settlement: bool) -> Error {
    match error {
        SdkError::ServiceError(context) => {
            let status = context.raw().status().as_u16();
            service_error(context.err().code(), status, settlement)
        }
        SdkError::ConstructionFailure(_) => Error::Configuration,
        _ => Error::Uncertain,
    }
}

pub(crate) fn service_error(code: Option<&str>, status: u16, settlement: bool) -> Error {
    let code = code
        .unwrap_or_default()
        .rsplit('#')
        .next()
        .unwrap_or_default();
    match code {
        "ReceiptHandleIsInvalid"
        | "MessageNotInflight"
        | "QueueDoesNotExist"
        | "AWS.SimpleQueueService.NonExistentQueue"
            if settlement =>
        {
            Error::LeaseLost
        }
        "RequestThrottled"
        | "Throttling"
        | "Throttled"
        | "OverLimit"
        | "KmsThrottled"
        | "TooManyRequestsException" => Error::Retryable,
        "RequestTimeout" | "RequestTimeoutException" => Error::Uncertain,
        _ if status == 429 => Error::Retryable,
        _ if (400..500).contains(&status) && status != 408 => Error::Rejected,
        _ => Error::Uncertain,
    }
}

pub(crate) fn entry_error(code: &str, sender_fault: bool, settlement: bool) -> Error {
    service_error(Some(code), if sender_fault { 400 } else { 500 }, settlement)
}

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::Stream;
use tokio::time::{Instant, Sleep, sleep_until, timeout_at};
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};
use tonic::{CancellationHandle, Code, Request, Response, Status, Streaming};

use crate::server::deadline_status;
use crate::telemetry::TRACEPARENT;
use crate::{ClientError, RpcContext};

/// Portable client classification. An unclassified code retains its original
/// status and is never retried or reclassified based on its message text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RpcFailureKind {
    /// Cancellation was reported by the peer or transport.
    Cancelled,
    /// Local or server call deadline.
    Deadline,
    /// A request or its arguments were invalid.
    InvalidInput,
    /// The requested resource was not found.
    NotFound,
    /// Credentials or permissions were insufficient.
    AccessDenied,
    /// A business precondition failed.
    FailedPrecondition,
    /// The method or capability was not implemented.
    Unimplemented,
    /// Any other standard gRPC code.
    Other(Code),
}

/// A typed failure retaining the complete original status, details and metadata.
#[derive(Debug, thiserror::Error)]
#[error("gRPC call failed ({kind:?}): {status}")]
pub struct RpcFailure {
    kind: RpcFailureKind,
    #[source]
    status: Box<Status>,
}

impl RpcFailure {
    /// A portable classification. Inspect the original status for the precise code.
    pub fn kind(&self) -> RpcFailureKind {
        self.kind
    }

    /// The original gRPC status, including metadata and rich error details.
    pub fn status(&self) -> &Status {
        &self.status
    }

    /// Returns the original status unchanged for callers that need Tonic's API.
    pub fn into_status(self) -> Status {
        *self.status
    }
}

type Classify = Arc<dyn Fn(&Status) -> Option<RpcFailureKind> + Send + Sync>;

/// Request metadata and a monotonic whole-call client budget for one generated
/// Tonic invocation. The application supplies the channel and owns any retry policy.
pub struct GrpcCall {
    credential: MetadataValue<Ascii>,
    deadline: Instant,
    classify: Option<Classify>,
    outgoing: CancelOutgoing,
    traceparent: Option<MetadataValue<Ascii>>,
    #[cfg(feature = "messaging")]
    context_headers: Vec<(&'static str, MetadataValue<Ascii>)>,
}

impl GrpcCall {
    /// Starts a call budget of 1 ms–120 s and validates the explicit bearer.
    pub fn new(bearer: &str, duration: Duration) -> Result<Self, ClientError> {
        if bearer.is_empty()
            || bearer.len() > 4096
            || !bearer.bytes().all(|byte| byte.is_ascii_graphic())
            || !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&duration)
        {
            return Err(ClientError::InvalidInput);
        }
        let mut credential = MetadataValue::try_from(format!("Bearer {bearer}"))
            .map_err(|_| ClientError::InvalidInput)?;
        credential.set_sensitive(true);
        Ok(Self {
            credential,
            deadline: Instant::now() + duration,
            classify: None,
            outgoing: CancelOutgoing(None),
            traceparent: None,
            #[cfg(feature = "messaging")]
            context_headers: Vec::new(),
        })
    }

    /// Sets a status classification override. Return `None` for default mapping.
    pub fn with_status_mapping(
        mut self,
        classify: impl Fn(&Status) -> Option<RpcFailureKind> + Send + Sync + 'static,
    ) -> Self {
        self.classify = Some(Arc::new(classify));
        self
    }

    /// Continues an admitted typed RPC's diagnostic trace on an outgoing call.
    /// Explicit `traceparent` metadata takes precedence. A context from the
    /// legacy JSON dispatch has no native trace to forward.
    pub fn with_trace_context(mut self, context: &RpcContext) -> Self {
        self.traceparent = context
            .trace
            .and_then(|trace| trace.outbound().parse().ok());
        self
    }

    /// Opts in to propagating diagnostic envelope headers from a messaging
    /// context. Explicit request metadata wins and propagation never authorizes
    /// tenant selection on the server.
    #[cfg(feature = "messaging")]
    pub fn with_message_context(mut self, context: &raddle_messaging::MessageContext) -> Self {
        let envelope = context.envelope();
        self.context_headers = [
            ("correlation-id", Some(context.correlation_id().to_string())),
            ("tenant-id", Some(context.origin().tenant().to_owned())),
            ("message-id", Some(envelope.id().to_string())),
            (
                "parent-id",
                envelope.causation_id().map(|id| id.to_string()),
            ),
            (
                "conversation-id",
                envelope.correlation_id().map(|id| id.to_string()),
            ),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name, MetadataValue::try_from(value?).ok()?)))
        .collect();
        self
    }

    /// Adds credentials and the remaining standard gRPC timeout to a generated
    /// request. Caller-supplied application metadata and extensions stay intact.
    pub fn request<T>(&mut self, request: impl tonic::IntoRequest<T>) -> Request<T> {
        let mut request = request.into_request();
        request
            .metadata_mut()
            .insert("authorization", self.credential.clone());
        if let Some(traceparent) = &self.traceparent
            && !request.metadata().contains_key(TRACEPARENT)
        {
            request
                .metadata_mut()
                .insert(TRACEPARENT, traceparent.clone());
        }
        #[cfg(feature = "messaging")]
        for (name, value) in &self.context_headers {
            if !request.metadata().contains_key(*name) {
                request.metadata_mut().insert(*name, value.clone());
            }
        }
        request.set_timeout(self.deadline.saturating_duration_since(Instant::now()));
        self.outgoing = CancelOutgoing(Some(request.cancellation_handle()));
        request
    }

    /// Awaits a unary or client-streaming invocation, including the final status.
    /// Place any caller-owned retry policy inside this outer classification step.
    pub async fn finish<T>(
        self,
        result: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Response<T>, RpcFailure> {
        self.wait(result).await
    }

    async fn wait<T>(
        &self,
        result: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Response<T>, RpcFailure> {
        let result = if Instant::now() < self.deadline {
            timeout_at(self.deadline, result)
                .await
                .unwrap_or_else(|_| Err(deadline_status()))
        } else {
            Err(deadline_status())
        };
        result.map_err(|status| classify(&self.classify, status))
    }

    /// Receives initial metadata and wraps the response stream from a server-
    /// streaming or bidi method. The same deadline applies during consumption.
    pub async fn stream<T>(
        self,
        result: impl Future<Output = Result<Response<Streaming<T>>, Status>>,
    ) -> Result<Response<ClientStream<T>>, RpcFailure> {
        let response = self.wait(result).await?;
        Ok(response.map(|inner| ClientStream {
            inner: Some(inner),
            deadline: Box::pin(sleep_until(self.deadline)),
            classify: self.classify,
            outgoing: self.outgoing,
            done: false,
        }))
    }
}

/// Pull-driven response consumption with terminal status classification. Drop
/// to cancel the underlying HTTP/2 stream; previously received items stay valid.
pub struct ClientStream<T> {
    inner: Option<Streaming<T>>,
    deadline: Pin<Box<Sleep>>,
    classify: Option<Classify>,
    outgoing: CancelOutgoing,
    done: bool,
}

impl<T> ClientStream<T> {
    /// Reads one message, EOF, or the original terminal gRPC error with its kind.
    pub async fn message(&mut self) -> Result<Option<T>, RpcFailure> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx))
            .await
            .transpose()
    }

    /// Drains to successful EOF and returns the trailing metadata, if present.
    /// A terminal failure is yielded once by this or [`Self::message`].
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, RpcFailure> {
        while self.message().await?.is_some() {}
        match self.inner.as_mut() {
            Some(inner) => inner
                .trailers()
                .await
                .map_err(|status| classify(&self.classify, status)),
            None => Ok(None),
        }
    }
}

impl<T> Stream for ClientStream<T> {
    type Item = Result<T, RpcFailure>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let status = if self.deadline.as_mut().poll(cx).is_ready() {
            deadline_status()
        } else if let Some(inner) = self.inner.as_mut() {
            match std::task::ready!(Pin::new(inner).poll_next(cx)) {
                Some(Ok(message)) => return Poll::Ready(Some(Ok(message))),
                Some(Err(status)) => status,
                None => {
                    self.outgoing.cancel();
                    self.done = true;
                    return Poll::Ready(None);
                }
            }
        } else {
            return Poll::Ready(None);
        };
        self.inner = None;
        self.outgoing.cancel();
        self.done = true;
        Poll::Ready(Some(Err(classify(&self.classify, status))))
    }
}

#[derive(Default)]
struct CancelOutgoing(Option<CancellationHandle>);

impl CancelOutgoing {
    fn cancel(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.cancel();
        }
    }
}

impl Drop for CancelOutgoing {
    fn drop(&mut self) {
        self.cancel();
    }
}

fn classify(override_kind: &Option<Classify>, status: Status) -> RpcFailure {
    let kind = override_kind
        .as_ref()
        .and_then(|classify| classify(&status))
        .unwrap_or_else(|| match status.code() {
            Code::Cancelled => RpcFailureKind::Cancelled,
            Code::DeadlineExceeded => RpcFailureKind::Deadline,
            Code::InvalidArgument => RpcFailureKind::InvalidInput,
            Code::NotFound => RpcFailureKind::NotFound,
            Code::PermissionDenied | Code::Unauthenticated => RpcFailureKind::AccessDenied,
            Code::FailedPrecondition => RpcFailureKind::FailedPrecondition,
            Code::Unimplemented => RpcFailureKind::Unimplemented,
            code => RpcFailureKind::Other(code),
        });
    RpcFailure {
        kind,
        status: Box::new(status),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use tokio::time::{advance, sleep};

    #[tokio::test(start_paused = true)]
    async fn request_stamps_remaining_time_and_finish_expires_during_retry_backoff() {
        let mut call = GrpcCall::new("fixture", Duration::from_secs(5)).unwrap();
        let first = call.request(());
        let mut expected = Request::new(());
        expected.set_timeout(Duration::from_secs(5));
        assert_eq!(
            first.metadata().get("grpc-timeout").unwrap(),
            expected.metadata().get("grpc-timeout").unwrap()
        );
        advance(Duration::from_secs(3)).await;
        let fresh = call.request(());
        expected.set_timeout(Duration::from_secs(2));
        assert_eq!(
            fresh.metadata().get("grpc-timeout").unwrap(),
            expected.metadata().get("grpc-timeout").unwrap()
        );

        // A retry delay shorter than the original budget still exceeds the
        // remaining time. The caller's second attempt must never start.
        let mut attempts = 0;
        let failure = call
            .finish(async {
                attempts += 1;
                sleep(Duration::from_secs(3)).await;
                attempts += 1;
                Ok(Response::new(()))
            })
            .await
            .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(failure.kind(), RpcFailureKind::Deadline);
        assert_eq!(failure.status().code(), Code::DeadlineExceeded);
    }
}

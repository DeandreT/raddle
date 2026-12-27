use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderValue, StatusCode, header};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
#[cfg(feature = "transport-cloudevents")]
use raddle_serialization::cloudevents::{EventMetadata, Mapper};
use tokio::time::{Instant, timeout_at};
use url::Url;
use uuid::Uuid;

#[cfg(feature = "transport-cloudevents")]
use super::CLOUD_EVENT_CONTENT_TYPE;
use super::{
    HandlerFailure, INVOKE_CONTENT_TYPE, INVOKE_PATH, REPLY_CONTRACT, encode_inline,
    native_envelope,
};
use crate::transport::client::{collect_response, configure, peer, valid_tenant};
use crate::transport::{TransportClientError, valid_name};

/// An exact HTTP(S) peer, bearer and independently configured tenant.
pub struct InvokeEndpoint {
    url: Url,
    authorization: HeaderValue,
    tenant: String,
}

impl InvokeEndpoint {
    /// Configures a peer origin with no path, credentials, query or fragment.
    /// Use a credential whose verifier binds it to this tenant.
    pub fn new(origin: &str, bearer: &str, tenant: &str) -> Result<Self, TransportClientError> {
        if !valid_tenant(tenant) {
            return Err(TransportClientError::Invalid);
        }
        let (url, authorization) = peer(origin, INVOKE_PATH, bearer)?;
        Ok(Self {
            url,
            authorization,
            tenant: tenant.to_owned(),
        })
    }

    /// Expected tenant for this peer credential.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
}

/// Classified native inline call outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvokeError {
    /// Invalid configuration or input; the request was not sent.
    #[error("invalid inline invocation")]
    Invalid,
    /// The peer refused the request before dispatch.
    #[error("inline invocation refused")]
    Refused,
    /// A verified, correlated failure acknowledgment arrived from the handler.
    #[error("remote handler failed")]
    Handler,
    /// Local operation budget or peer deadline expired; effects may have completed.
    #[error("inline invocation deadline exceeded")]
    Deadline,
    /// No trustworthy reply; execution or commit may have completed.
    #[error("inline invocation outcome uncertain")]
    Uncertain,
}

/// Native HTTP inline invocation. Responses arrive on the same HTTP exchange;
/// there is no reply listener, acknowledgement hub, redirect or automatic retry.
#[derive(Clone)]
pub struct InvokeClient {
    client: reqwest::Client,
    endpoints: Arc<BTreeMap<String, InvokeEndpoint>>,
    timeout: Duration,
}

impl InvokeClient {
    /// Freezes an allowlist and whole-call deadline.
    pub fn new(
        endpoints: impl IntoIterator<Item = (String, InvokeEndpoint)>,
        timeout: Duration,
    ) -> Result<Self, TransportClientError> {
        let (client, endpoints) = configure(endpoints, timeout)?;
        Ok(Self {
            client,
            endpoints: Arc::new(endpoints),
            timeout,
        })
    }

    /// Invokes one already encoded request and validates the native typed reply.
    /// The caller owns the original envelope and any reconciliation or retry.
    pub async fn invoke<R: WireMessage>(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
    ) -> Result<R, InvokeError> {
        self.exchange(destination, tenant, envelope, R::NAME)
            .await?
            .decode::<R>()
            .map_err(|_| InvokeError::Uncertain)
    }

    /// Sends a structured CloudEvent and validates the native reply against
    /// the original envelope identity. The peer must opt in to the same
    /// projection; this method does not fall back to another format.
    #[cfg(feature = "transport-cloudevents")]
    pub async fn invoke_cloud_event<R: WireMessage>(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
        mapper: &Mapper,
        external: &EventMetadata,
    ) -> Result<R, InvokeError> {
        self.exchange_encoded(destination, tenant, envelope.id(), R::NAME, || {
            native_envelope(envelope).ok()?;
            let bytes = mapper.encode_structured(envelope, external).ok()?;
            (bytes.len() <= EnvelopeLimits::default().max_bytes)
                .then_some((CLOUD_EVENT_CONTENT_TYPE, bytes))
        })
        .await?
        .decode::<R>()
        .map_err(|_| InvokeError::Uncertain)
    }

    async fn exchange(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
        reply: &str,
    ) -> Result<Envelope, InvokeError> {
        self.exchange_encoded(destination, tenant, envelope.id(), reply, || {
            encode_inline(envelope).map(|bytes| (INVOKE_CONTENT_TYPE, bytes))
        })
        .await
    }

    async fn exchange_encoded(
        &self,
        destination: &str,
        tenant: &str,
        request_id: Uuid,
        reply: &str,
        encode: impl FnOnce() -> Option<(&'static str, Vec<u8>)>,
    ) -> Result<Envelope, InvokeError> {
        let deadline = Instant::now() + self.timeout;
        let endpoint = self
            .endpoints
            .get(destination)
            .filter(|endpoint| endpoint.tenant() == tenant)
            .ok_or(InvokeError::Invalid)?;
        if !valid_name(reply) || reply == HandlerFailure::NAME {
            return Err(InvokeError::Invalid);
        }
        let (media, bytes) = encode().ok_or(InvokeError::Invalid)?;
        if Instant::now() >= deadline {
            return Err(InvokeError::Deadline);
        }
        timeout_at(deadline, async {
            let response = self
                .client
                .post(endpoint.url.clone())
                .header(header::AUTHORIZATION, endpoint.authorization.clone())
                .header(header::CONTENT_TYPE, media)
                .header(REPLY_CONTRACT, reply)
                .body(bytes)
                .send()
                .await
                .map_err(|_| InvokeError::Uncertain)?;
            let status = response.status();
            match status {
                StatusCode::BAD_REQUEST
                | StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::METHOD_NOT_ALLOWED
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::UNSUPPORTED_MEDIA_TYPE => return Err(InvokeError::Refused),
                StatusCode::GATEWAY_TIMEOUT => return Err(InvokeError::Deadline),
                StatusCode::OK | StatusCode::INTERNAL_SERVER_ERROR => {}
                _ => return Err(InvokeError::Uncertain),
            }
            if response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_none_or(|value| value != INVOKE_CONTENT_TYPE)
            {
                return Err(InvokeError::Uncertain);
            }
            let limits = EnvelopeLimits::default();
            let body = collect_response(response, limits.max_bytes)
                .await
                .ok_or(InvokeError::Uncertain)?;
            let response =
                Envelope::from_slice(&body, limits).map_err(|_| InvokeError::Uncertain)?;
            native_envelope(&response).map_err(|_| InvokeError::Uncertain)?;
            if response.correlation_id() != Some(request_id)
                || response.causation_id() != Some(request_id)
            {
                return Err(InvokeError::Uncertain);
            }
            if status == StatusCode::OK && response.contract() == reply {
                return Ok(response);
            }
            if status == StatusCode::INTERNAL_SERVER_ERROR
                && response
                    .decode::<HandlerFailure>()
                    .is_ok_and(|failure| failure.request_id == request_id)
            {
                return Err(InvokeError::Handler);
            }
            Err(InvokeError::Uncertain)
        })
        .await
        .map_err(|_| InvokeError::Deadline)?
    }
}

#[cfg(feature = "transport-messaging")]
impl raddle_messaging::RemoteInvoker for InvokeClient {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a raddle_messaging::MessageContext,
        reply_contract: &'a str,
    ) -> raddle_messaging::BoxFuture<'a, Result<Envelope, raddle_messaging::BusError>> {
        use raddle::transport::TransportError;
        use raddle_messaging::BusError;
        Box::pin(async move {
            self.exchange(
                destination,
                context.origin().tenant(),
                context.envelope(),
                reply_contract,
            )
            .await
            .map_err(|error| match error {
                InvokeError::Invalid | InvokeError::Refused => TransportError::Rejected.into(),
                InvokeError::Handler => BusError::RemoteFailure,
                InvokeError::Deadline | InvokeError::Uncertain => TransportError::Transient.into(),
            })
        })
    }
}

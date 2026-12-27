use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderValue, StatusCode, header};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tokio::time::{Instant, timeout_at};
use url::Url;
use uuid::Uuid;

use super::{
    BATCH_CONTENT_TYPE, BatchReceipt, IdentifiedBatchReceipts, MAX_BATCH_MEMBERS, frame_envelopes,
    valid_name,
};

const MAX_RECEIPT_BYTES: usize = 8192;

#[cfg(feature = "transport-buffered")]
pub(super) mod buffered;

/// Exact peer HTTP origin and queue with a credential bound to one tenant.
pub struct BatchEndpoint {
    url: Url,
    authorization: HeaderValue,
    tenant: String,
}

impl BatchEndpoint {
    /// Builds the native batch route from an HTTP(S) origin and registered queue.
    /// The verifier on that peer must bind the bearer to `tenant`. An origin
    /// must have no path, credentials, query, or fragment.
    pub fn new(
        origin: &str,
        queue: &str,
        bearer: &str,
        tenant: &str,
    ) -> Result<Self, TransportClientError> {
        if !valid_name(queue) || !valid_tenant(tenant) {
            return Err(TransportClientError::Invalid);
        }
        let (url, authorization) = peer(origin, &format!("/_raddle/batch/{queue}"), bearer)?;
        Ok(Self {
            url,
            authorization,
            tenant: tenant.to_owned(),
        })
    }
}

pub(super) fn valid_tenant(tenant: &str) -> bool {
    !tenant.is_empty() && tenant.len() <= 128 && !tenant.chars().any(char::is_control)
}

pub(super) fn peer(
    origin: &str,
    path: &str,
    bearer: &str,
) -> Result<(Url, HeaderValue), TransportClientError> {
    let mut url = Url::parse(origin).map_err(|_| TransportClientError::Invalid)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || bearer.is_empty()
        || bearer.len() > 4096
        || !bearer.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(TransportClientError::Invalid);
    }
    url.set_path(path);
    let mut authorization = HeaderValue::from_str(&format!("Bearer {bearer}"))
        .map_err(|_| TransportClientError::Invalid)?;
    authorization.set_sensitive(true);
    Ok((url, authorization))
}

/// Local preflight error. Possible remote custody is represented in receipts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportClientError {
    /// Invalid endpoint, configuration, alias, or batch. No request was sent.
    Invalid,
    /// The HTTP client could not be initialized.
    Unavailable,
}

impl std::fmt::Display for TransportClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "invalid HTTP transport configuration or input",
            Self::Unavailable => "HTTP transport client unavailable",
        })
    }
}

impl std::error::Error for TransportClientError {}

/// A custody outcome attached to the exact original envelope.
#[derive(Debug)]
pub struct BatchMember<'a> {
    envelope: &'a Envelope,
    receipt: BatchReceipt,
}

impl<'a> BatchMember<'a> {
    /// Original stable identity, independent of the attempt.
    pub fn id(&self) -> Uuid {
        self.envelope.id()
    }

    /// The original, unmodified message.
    pub fn envelope(&self) -> &'a Envelope {
        self.envelope
    }

    /// The confirmation, retry, or permanent rejection.
    pub fn receipt(&self) -> BatchReceipt {
        self.receipt
    }
}

/// Ordered receipts for the unique submitted identities.
#[derive(Debug)]
pub struct BatchReport<'a> {
    members: Vec<BatchMember<'a>>,
}

impl<'a> BatchReport<'a> {
    /// The response in original submission order.
    pub fn members(&self) -> &[BatchMember<'a>] {
        &self.members
    }

    /// The unconfirmed messages that should be retried without changing identity.
    pub fn retryable(&self) -> impl Iterator<Item = &'a Envelope> + '_ {
        self.members
            .iter()
            .filter(|member| member.receipt == BatchReceipt::Retry)
            .map(BatchMember::envelope)
    }
}

/// Native HTTP transport over configured endpoint aliases. It never follows a
/// redirect, uses ambient proxies, or automatically retries a submission.
#[derive(Clone)]
pub struct TransportClient {
    client: reqwest::Client,
    endpoints: Arc<BTreeMap<String, BatchEndpoint>>,
    timeout: Duration,
}

impl TransportClient {
    /// Freezes an allowlist and the whole-operation deadline.
    pub fn new(
        endpoints: impl IntoIterator<Item = (String, BatchEndpoint)>,
        timeout: Duration,
    ) -> Result<Self, TransportClientError> {
        let (client, endpoints) = configure(endpoints, timeout)?;
        Ok(Self {
            client,
            endpoints: Arc::new(endpoints),
            timeout,
        })
    }

    /// Sends one bounded batch. An unreadable, inconsistent, or lost receipt
    /// confirms nothing; the corresponding members remain retryable.
    pub async fn send_batch<'a>(
        &self,
        destination: &str,
        envelopes: impl IntoIterator<Item = &'a Envelope>,
    ) -> Result<BatchReport<'a>, TransportClientError> {
        let deadline = Instant::now() + self.timeout;
        let endpoint = self
            .endpoints
            .get(destination)
            .ok_or(TransportClientError::Invalid)?;
        let envelopes: Vec<_> = envelopes.into_iter().take(MAX_BATCH_MEMBERS + 1).collect();
        if !(1..=MAX_BATCH_MEMBERS).contains(&envelopes.len()) {
            return Err(TransportClientError::Invalid);
        }
        let unique: BTreeSet<_> = envelopes.iter().map(|envelope| envelope.id()).collect();
        if unique.len() != envelopes.len() {
            return Err(TransportClientError::Invalid);
        }
        let bytes = frame_envelopes(envelopes.iter().copied())
            .map_err(|_| TransportClientError::Invalid)?;
        let ids: Vec<_> = envelopes.iter().map(|envelope| envelope.id()).collect();
        let receipts = self.submit(endpoint, bytes, &ids, deadline).await;
        Ok(BatchReport {
            members: envelopes
                .into_iter()
                .zip(receipts)
                .map(|(envelope, receipt)| BatchMember { envelope, receipt })
                .collect(),
        })
    }

    async fn submit(
        &self,
        endpoint: &BatchEndpoint,
        bytes: Vec<u8>,
        ids: &[Uuid],
        deadline: Instant,
    ) -> Vec<BatchReceipt> {
        let receipts = if Instant::now() < deadline {
            timeout_at(deadline, self.send(endpoint, bytes, ids))
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        receipts.unwrap_or_else(|| vec![BatchReceipt::Retry; ids.len()])
    }

    async fn send(
        &self,
        endpoint: &BatchEndpoint,
        bytes: Vec<u8>,
        ids: &[Uuid],
    ) -> Option<Vec<BatchReceipt>> {
        let response = self
            .client
            .post(endpoint.url.clone())
            .header(header::AUTHORIZATION, endpoint.authorization.clone())
            .header(header::CONTENT_TYPE, BATCH_CONTENT_TYPE)
            .body(bytes)
            .send()
            .await
            .ok()?;
        let status = response.status();
        if matches!(
            status,
            StatusCode::BAD_REQUEST
                | StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::METHOD_NOT_ALLOWED
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::UNSUPPORTED_MEDIA_TYPE
        ) {
            return Some(vec![BatchReceipt::Rejected; ids.len()]);
        }
        if !matches!(
            status,
            StatusCode::OK | StatusCode::UNPROCESSABLE_ENTITY | StatusCode::SERVICE_UNAVAILABLE
        ) || response.headers().get(header::CONTENT_TYPE)? != "application/json"
        {
            return None;
        }
        let bytes = collect_response(response, MAX_RECEIPT_BYTES).await?;
        let report: IdentifiedBatchReceipts = serde_json::from_slice(&bytes).ok()?;
        if report.members.len() != ids.len()
            || report.message_ids.len() != ids.len()
            || super::receipt_status(&report.members) != status
            || !report.members.iter().zip(&report.message_ids).zip(ids).all(
                |((receipt, id), expected)| match id {
                    Some(id) => id == expected,
                    None => *receipt == BatchReceipt::Retry,
                },
            )
        {
            return None;
        }
        Some(report.members)
    }
}

pub(super) fn configure<T>(
    endpoints: impl IntoIterator<Item = (String, T)>,
    timeout: Duration,
) -> Result<(reqwest::Client, BTreeMap<String, T>), TransportClientError> {
    if !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&timeout) {
        return Err(TransportClientError::Invalid);
    }
    let mut configured = BTreeMap::new();
    for (alias, endpoint) in endpoints {
        if configured.len() >= 256 || !valid_name(&alias) || configured.contains_key(&alias) {
            return Err(TransportClientError::Invalid);
        }
        configured.insert(alias, endpoint);
    }
    if configured.is_empty() {
        return Err(TransportClientError::Invalid);
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .build()
        .map_err(|_| TransportClientError::Unavailable)?;
    Ok((client, configured))
}

pub(super) async fn collect_response(
    mut response: reqwest::Response,
    limit: usize,
) -> Option<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return None;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len() + chunk.len() > limit {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    Some(bytes)
}

impl Transport for TransportClient {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        self.endpoints
            .get(destination)
            .filter(|endpoint| tenant == Some(endpoint.tenant.as_str()))
            .map(|_| ())
            .ok_or(TransportError::Rejected)
    }

    async fn publish(
        &self,
        _destination: &str,
        _envelope: &Envelope,
    ) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        let report =
            self.send_batch(destination, [envelope])
                .await
                .map_err(|error| match error {
                    TransportClientError::Invalid => TransportError::Rejected,
                    TransportClientError::Unavailable => TransportError::Transient,
                })?;
        outcome(report.members[0].receipt())
    }
}

fn outcome(receipt: BatchReceipt) -> Result<(), TransportError> {
    match receipt {
        BatchReceipt::Accepted => Ok(()),
        BatchReceipt::Retry => Err(TransportError::Transient),
        BatchReceipt::Rejected => Err(TransportError::Rejected),
    }
}

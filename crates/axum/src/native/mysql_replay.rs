use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use raddle_mysql::Store;
use raddle_mysql::responses::{Error, ResponseStart};
use raddle_postgres::http_responses::StoredResponse;
use sha2::{Digest, Sha256};

use super::endpoint::{capture_response, replayed, run_handler};
use super::{Endpoint, EndpointContext, EndpointContract, Problem, ResponseKind};

/// Opt-in InnoDB response replay for authenticated native endpoints.
///
/// Requires `Idempotency-Key`. Scopes it by verified tenant and subject,
/// registered operation name, and selected API version. Matching calls wait
/// for the transaction, then replay its response; a changed request returns
/// 422. A database failure or the 30-second transaction deadline returns 503.
#[derive(Clone)]
pub struct MySqlReplayPolicy {
    /// The migrated store shared by the endpoint's business writes and reply.
    pub store: Store,
}

impl MySqlReplayPolicy {
    pub(super) fn validate(&self, contract: &EndpointContract) -> Result<(), Problem> {
        if contract.replay.is_some() || contract.anonymous {
            return Err(Problem::invalid(
                "MySQL replay requires one authenticated policy",
            ));
        }
        if contract
            .responses
            .iter()
            .any(|kind| matches!(kind, ResponseKind::Text | ResponseKind::Started))
        {
            return Err(Problem::invalid("unsupported MySQL replay response"));
        }
        Ok(())
    }

    pub(super) async fn execute<E: Endpoint>(
        &self,
        endpoint: &E,
        contract: &EndpointContract,
        input: E::Input,
        context: &mut EndpointContext,
        fingerprint: [u8; 32],
    ) -> Result<Response, Problem> {
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            let principal = context
                .principal()
                .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
            let operation = operation_scope(
                &contract.name,
                context.api_version.as_deref(),
                principal.subject(),
            );
            let mut keys = context.headers.get_all("idempotency-key").iter();
            let key = keys
                .next()
                .filter(|_| keys.next().is_none())
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| Problem::invalid("Idempotency-Key"))?;
            match self
                .store
                .begin_response(principal.tenant(), &operation, key, fingerprint)
                .await
            {
                Ok(ResponseStart::Replayed(bytes)) => return replayed(decode(&bytes)?),
                Ok(ResponseStart::Pending(pending)) => context.mysql_response = Some(pending),
                Err(Error::Mismatch) => return Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY)),
                Err(Error::Invalid("request key")) => {
                    return Err(Problem::invalid("Idempotency-Key"));
                }
                _ => return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE)),
            }

            let rendered = run_handler(endpoint, contract, input, context, &[]).await?;
            if rendered.response.status().as_u16() >= 400 {
                return Ok(rendered.response);
            }
            let (response, stored) = capture_response(rendered.response).await?;
            let pending = context
                .mysql_response
                .take()
                .ok_or_else(Problem::internal)?;
            pending
                .commit(&encode(&stored)?)
                .await
                .map_err(|error| match error {
                    Error::Invalid(_) => Problem::internal(),
                    _ => Problem::new(StatusCode::SERVICE_UNAVAILABLE),
                })?;
            endpoint.after_commit(context).await?;
            Ok(response)
        })
        .await;
        // Refusal, rendering failure or timeout drops the uncommitted claim
        // and business work before the endpoint's finally hook.
        context.mysql_response.take();
        result.map_err(|_| Problem::new(StatusCode::SERVICE_UNAVAILABLE))?
    }
}

fn operation_scope(name: &str, version: Option<&str>, subject: &str) -> String {
    let mut hash = Sha256::new();
    for field in [name, version.unwrap_or(""), subject] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    format!("http-v1.{:x}", hash.finalize())
}

// Versioned by the operation prefix: status, Location length plus one (zero
// means absent), Location bytes, then the exact rendered body bytes.
fn encode(stored: &StoredResponse) -> Result<Vec<u8>, Problem> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&stored.status.to_be_bytes());
    if let Some(location) = &stored.location {
        let size = u16::try_from(location.len() + 1).map_err(|_| Problem::internal())?;
        bytes.extend_from_slice(&size.to_be_bytes());
        bytes.extend_from_slice(location.as_bytes());
    } else {
        bytes.extend_from_slice(&0u16.to_be_bytes());
    }
    bytes.extend_from_slice(&stored.body);
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Result<StoredResponse, Problem> {
    let ([status_high, status_low, size_high, size_low], bytes) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(Problem::internal)?;
    let size = u16::from_be_bytes([*size_high, *size_low]);
    let (location, body) = if size == 0 {
        (None, bytes)
    } else {
        let (location, body) = bytes
            .split_at_checked(usize::from(size - 1))
            .ok_or_else(Problem::internal)?;
        let location = std::str::from_utf8(location).map_err(|_| Problem::internal())?;
        (Some(location.to_owned()), body)
    };
    let stored = StoredResponse {
        status: u16::from_be_bytes([*status_high, *status_low]),
        body: body.to_vec(),
        location,
    };
    stored.validate().map_err(|_| Problem::internal())?;
    Ok(stored)
}

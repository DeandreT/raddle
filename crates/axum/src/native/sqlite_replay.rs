use std::time::Duration;

use axum::http::StatusCode;
use chrono::Utc;
use raddle_postgres::http_responses::StoredResponse;
use raddle_sqlite::ResponseClaims;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{EndpointContext, EndpointContract, HttpMethod, Problem, Tenancy};

/// Required idempotency keys scoped by authorized tenant, subject, route and version.
/// Claims commit separately from handler effects. Reap expired claims explicitly,
/// allowing enough time for outstanding work to finish.
#[derive(Clone)]
pub struct SqliteReplayPolicy {
    /// Provisioned with `raddle_sqlite::Store::enable_response_claims`.
    pub store: ResponseClaims,
    /// Positive retention period, at most 30 days.
    pub ttl: Duration,
}

impl std::fmt::Debug for SqliteReplayPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteReplayPolicy")
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

pub(super) enum Start<'a> {
    Claimed(Claim<'a>),
    Replay(StoredResponse),
}

pub(super) struct Claim<'a> {
    store: &'a ResponseClaims,
    id: String,
    attempt: Uuid,
}

impl SqliteReplayPolicy {
    pub(super) fn validate(&self, contract: &EndpointContract) -> Result<(), Problem> {
        if contract.replay.is_some()
            || contract.method != HttpMethod::Post
            || contract.anonymous
            || matches!(contract.tenancy, Tenancy::Disabled)
            || self.ttl.is_zero()
            || self.ttl > Duration::from_secs(30 * 86400)
        {
            return Err(Problem::invalid("SQLite response replay policy"));
        }
        Ok(())
    }

    pub(super) async fn start(
        &self,
        contract: &EndpointContract,
        context: &EndpointContext,
        fingerprint: [u8; 32],
    ) -> Result<Start<'_>, Problem> {
        let mut keys = context.headers.get_all("idempotency-key").iter();
        let key = keys
            .next()
            .and_then(|v| v.to_str().ok())
            .filter(|v| {
                !v.is_empty()
                    && v.len() <= 128
                    && v.bytes().all(|b| b.is_ascii_graphic())
                    && keys.next().is_none()
            })
            .ok_or_else(|| Problem::invalid("Idempotency-Key"))?;
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        let tenant = context.tenant().ok_or_else(super::tenant::missing)?;
        let mut hash = Sha256::new();
        for part in [
            tenant,
            principal.subject(),
            &contract.name,
            context.api_version.as_deref().unwrap_or_default(),
            contract.method.as_str(),
            context.uri.path(),
            key,
        ] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        let id = format!("http:{:x}", hash.finalize());
        let fingerprint = format!("{:x}", sha2::digest::Output::<Sha256>::from(fingerprint));
        let attempt = Uuid::new_v4();
        let expires =
            Utc::now() + chrono::Duration::from_std(self.ttl).map_err(|_| Problem::internal())?;
        if self
            .store
            .try_claim(&id, &fingerprint, attempt, expires)
            .await
            .map_err(unavailable)?
        {
            return Ok(Start::Claimed(Claim {
                store: &self.store,
                id,
                attempt,
            }));
        }
        // A concurrent release between insert and lookup is still not ownership.
        let existing = self
            .store
            .find(&id)
            .await
            .map_err(unavailable)?
            .ok_or_else(conflict)?;
        if existing.fingerprint != fingerprint {
            return Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY));
        }
        let response = existing.response.ok_or_else(conflict)?;
        Ok(Start::Replay(StoredResponse {
            status: response.status,
            body: response.body.unwrap_or_default().into_bytes(),
            location: response.location,
        }))
    }
}

impl Claim<'_> {
    pub(super) async fn release(self) -> Result<(), Problem> {
        if !self
            .store
            .release_unanswered(&self.id, self.attempt)
            .await
            .map_err(unavailable)?
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) async fn record(self, response: StoredResponse) -> Result<(), Problem> {
        let stored = raddle_sqlite::StoredResponse {
            status: response.status,
            location: response.location,
            body: Some(String::from_utf8(response.body).map_err(|_| Problem::internal())?),
        };
        if !self
            .store
            .record_response(&self.id, self.attempt, &stored)
            .await
            .map_err(unavailable)?
        {
            return Err(conflict());
        }
        Ok(())
    }
}

fn unavailable(_: raddle_sqlite::Error) -> Problem {
    Problem::new(StatusCode::SERVICE_UNAVAILABLE)
}

fn conflict() -> Problem {
    Problem::new(StatusCode::CONFLICT)
}

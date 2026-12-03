use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName};
use http_body::Frame;
use sqlx::PgPool;
use tonic::body::Body;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::{ConfigurationError, Principal, RpcContext};

/// PostgreSQL store for optional gRPC logical idempotency. It enrolls no business
/// transaction and does not replay replies. Configure every replica of an
/// idempotent method with the same store and window.
#[derive(Clone)]
pub struct LogicalRpcStore {
    pool: PgPool,
}

impl LogicalRpcStore {
    /// Binds an existing pool; migrations and cleanup are explicit operations.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Installs the gRPC-private claim table and expiry index. Run during
    /// application-controlled PostgreSQL schema provisioning.
    pub async fn migrate(&self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS raddle_grpc_logical_claims (
                tenant TEXT NOT NULL,
                method TEXT NOT NULL,
                key TEXT NOT NULL,
                owner UUID NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant, method, key)
            );
            CREATE INDEX IF NOT EXISTS raddle_grpc_logical_claims_expiry
            ON raddle_grpc_logical_claims (expires_at);",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Removes one bounded page of expired claims, skipping locks held by peers.
    pub async fn prune_expired(&self) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            "WITH expired AS (
                SELECT tenant, method, key FROM raddle_grpc_logical_claims
                WHERE expires_at <= clock_timestamp()
                ORDER BY expires_at LIMIT 256 FOR UPDATE SKIP LOCKED
            )
            DELETE FROM raddle_grpc_logical_claims AS claim USING expired
            WHERE (claim.tenant, claim.method, claim.key) = (expired.tenant, expired.method, expired.key)",
        )
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Clone)]
pub(crate) struct LogicalPolicy {
    header: HeaderName,
    window: Duration,
    store: LogicalRpcStore,
}

impl LogicalPolicy {
    pub(crate) fn new(
        header: &str,
        window: Duration,
        store: LogicalRpcStore,
    ) -> Result<Self, ConfigurationError> {
        let header = HeaderName::from_bytes(header.as_bytes())
            .map_err(|_| ConfigurationError::InvalidContract)?;
        let name = header.as_str();
        if name.len() > 64
            || name.starts_with("grpc-")
            || name.ends_with("-bin")
            || matches!(name, "authorization" | "content-type" | "te" | "host")
        {
            return Err(ConfigurationError::InvalidContract);
        }
        if !(Duration::from_millis(1)..=Duration::from_secs(604_800)).contains(&window) {
            return Err(ConfigurationError::InvalidBudget);
        }
        Ok(Self {
            header,
            window,
            store,
        })
    }

    pub(crate) async fn claim(
        &self,
        principal: &Principal,
        context: &RpcContext,
        method: &str,
        headers: &HeaderMap,
    ) -> Result<Claim, Status> {
        let mut values = headers.get_all(&self.header).iter();
        let key = values
            .next()
            .and_then(|value| value.to_str().ok())
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 128
                    && value.bytes().all(|b| b.is_ascii_graphic())
            })
            .ok_or_else(|| Status::invalid_argument("logical RPC key required"))?;
        if values.next().is_some() {
            return Err(Status::invalid_argument("ambiguous logical RPC key"));
        }
        let token = Uuid::new_v4();
        let active = context
            .deadline()
            .saturating_duration_since(tokio::time::Instant::now());
        // Never make a claim reclaimable while its original call is admitted.
        let duration = self.window.max(active + Duration::from_millis(1));
        let milliseconds = duration.as_secs_f64() * 1000.0;
        let result = sqlx::query(
            "INSERT INTO raddle_grpc_logical_claims AS claim (tenant, method, key, owner, expires_at)
             VALUES ($1, $2, $3, $4, clock_timestamp() + $5 * interval '1 millisecond')
             ON CONFLICT (tenant, method, key) DO UPDATE
             SET owner = excluded.owner, expires_at = excluded.expires_at
             WHERE claim.expires_at <= clock_timestamp()",
        )
        .bind(principal.tenant())
        .bind(method)
        .bind(key)
        .bind(token)
        .bind(milliseconds)
        .execute(&self.store.pool)
        .await
        .map_err(|_| Status::unavailable("logical RPC claim unavailable"))?;
        if result.rows_affected() != 1 {
            return Err(Status::already_exists("logical RPC key already used"));
        }
        Ok(Claim {
            store: self.store.clone(),
            tenant: principal.tenant().into(),
            method: method.into(),
            key: key.into(),
            token,
        })
    }
}

pub(crate) struct Claim {
    store: LogicalRpcStore,
    tenant: String,
    method: String,
    key: String,
    token: Uuid,
}

impl Claim {
    async fn release(self) -> Result<(), Status> {
        sqlx::query(
            "DELETE FROM raddle_grpc_logical_claims
             WHERE tenant = $1 AND method = $2 AND key = $3 AND owner = $4",
        )
        .bind(self.tenant)
        .bind(self.method)
        .bind(self.key)
        .bind(self.token)
        .execute(&self.store.pool)
        .await
        .map_err(|_| Status::unavailable("logical RPC release uncertain"))?;
        Ok(())
    }

    pub(crate) async fn protect(self, response: http::Response<Body>) -> http::Response<Body> {
        if let Some(status) = Status::from_header_map(response.headers()) {
            if releases(&status)
                && let Err(failure) = self.release().await
            {
                return failure.into_http();
            }
            return response;
        }
        response.map(|body| {
            Body::new(Finish {
                body,
                claim: Some(self),
                cleanup: None,
            })
        })
    }
}

// Explicit failures with a known terminal handler result can release their key.
// Transport abandon, deadline and unknown outcomes retain the claim until its
// configured expiry: turning them into permission to replay can duplicate writes.
fn releases(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::InvalidArgument
            | Code::NotFound
            | Code::PermissionDenied
            | Code::Unauthenticated
            | Code::FailedPrecondition
            | Code::Aborted
            | Code::Unimplemented
    )
}

type Cleanup = Pin<Box<dyn Future<Output = Frame<Bytes>> + Send>>;

struct Finish {
    body: Body,
    claim: Option<Claim>,
    cleanup: Option<Cleanup>,
}

impl http_body::Body for Finish {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.cleanup.is_none() {
            let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
            let terminal = frame
                .as_ref()
                .and_then(|frame| frame.as_ref().ok())
                .and_then(Frame::trailers_ref)
                .and_then(Status::from_header_map);
            if !terminal.as_ref().is_some_and(releases) {
                return Poll::Ready(frame);
            }
            let (Some(claim), Some(Ok(frame))) = (self.claim.take(), frame) else {
                return Poll::Ready(None);
            };
            self.cleanup = Some(Box::pin(async move {
                match claim.release().await {
                    Ok(()) => frame,
                    Err(status) => {
                        let mut metadata = HeaderMap::new();
                        let _ = status.add_header(&mut metadata);
                        Frame::trailers(metadata)
                    }
                }
            }));
        }
        let Some(cleanup) = self.cleanup.as_mut() else {
            return Poll::Ready(None);
        };
        let frame = std::task::ready!(cleanup.as_mut().poll(cx));
        self.cleanup = None;
        Poll::Ready(Some(Ok(frame)))
    }
}

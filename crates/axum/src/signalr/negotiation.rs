use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use axum::Json;
use axum::extract::{OriginalUri, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use tokio::time::Instant;
use uuid::Uuid;

use super::HubRouter;
#[cfg(feature = "transport-messaging")]
use super::ingress;

const TOKEN_LIFETIME: Duration = Duration::from_secs(30);
const MAX_PENDING: usize = 64;

#[derive(PartialEq)]
pub(super) struct Scope {
    pub(super) path: String,
    #[cfg(feature = "transport-messaging")]
    pub(super) origin: Option<raddle_messaging::TrustedOrigin>,
}

struct Pending {
    scope: Scope,
    expires: Instant,
}

#[derive(Default)]
pub(super) struct PendingConnections(Mutex<HashMap<Uuid, Pending>>);

impl PendingConnections {
    fn issue(&self, scope: Scope) -> Result<Uuid, StatusCode> {
        let mut pending = self.0.lock().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let now = Instant::now();
        pending.retain(|_, entry| entry.expires > now);
        if pending.len() >= MAX_PENDING {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let token = Uuid::new_v4();
        pending.insert(
            token,
            Pending {
                scope,
                expires: now + TOKEN_LIFETIME,
            },
        );
        Ok(token)
    }

    pub(super) fn claim(&self, token: Uuid, scope: &Scope) -> Result<(), StatusCode> {
        let mut pending = self.0.lock().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if !pending
            .get(&token)
            .is_some_and(|entry| entry.expires > Instant::now() && &entry.scope == scope)
        {
            return Err(StatusCode::NOT_FOUND);
        }
        // Check and consume together so concurrent upgrades cannot reuse a token.
        pending.remove(&token);
        Ok(())
    }
}

#[derive(Deserialize)]
pub(super) struct NegotiateQuery {
    #[serde(rename = "negotiateVersion")]
    version: Option<u32>,
}

#[derive(Deserialize)]
pub(super) struct UpgradeQuery {
    pub(super) id: Option<Uuid>,
}

pub(super) async fn negotiate(
    State(HubRouter { pending, .. }): State<HubRouter>,
    OriginalUri(uri): OriginalUri,
    Query(query): Query<NegotiateQuery>,
    #[cfg(feature = "transport-messaging")] ingress::Authorized(receiver): ingress::Authorized,
) -> Result<Response, StatusCode> {
    if query.version != Some(1) {
        return Ok(
            Json(json!({"error": "Only SignalR negotiation version 1 is supported"}))
                .into_response(),
        );
    }
    let Some(path) = uri.path().strip_suffix("/negotiate") else {
        return Err(StatusCode::NOT_FOUND);
    };
    let token = pending.issue(Scope {
        path: if path.is_empty() { "/" } else { path }.to_owned(),
        #[cfg(feature = "transport-messaging")]
        origin: receiver.map(|receiver| receiver.origin),
    })?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "negotiateVersion": 1,
            "connectionId": Uuid::new_v4(),
            "connectionToken": token,
            "availableTransports": [{"transport": "WebSockets", "transferFormats": ["Text"]}],
        })),
    )
        .into_response())
}

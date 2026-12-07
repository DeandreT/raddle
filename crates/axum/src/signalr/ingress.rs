use axum::extract::FromRequestParts;
use axum::http::{StatusCode, request::Parts};
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata};
use raddle_messaging::{MessageBus, MessageContext, TrustedOrigin};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::caller::Caller;
use super::calling_connection_selector;
use super::returns::InheritedConnection;
use super::{SEPARATOR, Utf8Bytes};

#[derive(Clone)]
pub(super) struct Registration {
    pub(super) bus: MessageBus,
    pub(super) contract: &'static str,
    pub(super) version: u32,
    pub(super) inherit_connection: bool,
}

pub(super) struct Receiver {
    registration: Registration,
    pub(super) origin: TrustedOrigin,
}

pub(super) struct Authorized(pub(super) Option<Receiver>);

impl<S: Sync> FromRequestParts<S> for Authorized {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        let Some(registration) = parts.extensions.get::<Registration>() else {
            return Ok(Self(None));
        };
        let origin = parts
            .extensions
            .get::<TrustedOrigin>()
            .ok_or(StatusCode::UNAUTHORIZED)?;
        Ok(Self(Some(Receiver {
            registration: registration.clone(),
            origin: origin.clone(),
        })))
    }
}

#[derive(Deserialize)]
struct Event {
    #[serde(rename = "type")]
    contract: String,
    data: Value,
    id: Option<Uuid>,
    time: Option<DateTime<Utc>>,
    traceid: Option<String>,
}

impl Receiver {
    #[cfg(feature = "signalr-client")]
    pub(super) fn for_contract<M: raddle::wire::WireMessage>(
        bus: MessageBus,
        origin: TrustedOrigin,
    ) -> Self {
        Self {
            registration: Registration {
                bus,
                contract: M::NAME,
                version: M::VERSION,
                inherit_connection: false,
            },
            origin,
        }
    }

    pub(super) async fn receive(
        &self,
        invocation: &Value,
        caller: &Caller,
    ) -> Result<Option<Utf8Bytes>, ()> {
        let id = invocation
            .get("invocationId")
            .map(|id| id.as_str().filter(|id| !id.is_empty()).ok_or(()))
            .transpose()?;
        let error = if invocation["target"]
            .as_str()
            .is_some_and(|name| name.eq_ignore_ascii_case("ReceiveMessage"))
        {
            match invocation["arguments"].as_array().map(Vec::as_slice) {
                Some([Value::String(payload)]) => {
                    self.dispatch(payload, Some(caller)).await;
                    None
                }
                _ => Some("ReceiveMessage requires one JSON string argument"),
            }
        } else {
            Some("Unknown hub method")
        };
        Ok(id.map(|id| {
            let mut completion = json!({"type": 3, "invocationId": id});
            if let Some(error) = error {
                completion["error"] = json!(error);
            }
            let mut frame = completion.to_string();
            frame.push(SEPARATOR);
            frame.into()
        }))
    }

    /// Returns whether the configured bus accepted the envelope.
    pub(super) async fn dispatch(&self, payload: &str, caller: Option<&Caller>) -> bool {
        let now = Utc::now();
        let Some(envelope) = self.envelope(payload, now) else {
            tracing::debug!("SignalR ReceiveMessage could not map the application message");
            return false;
        };
        let context = MessageContext::new(self.origin.clone(), envelope, now);
        let context = match caller {
            Some(caller) => context.with_local_data(caller.clone()),
            None => context,
        };
        let context = if self.registration.inherit_connection
            && let Some(selector) = calling_connection_selector(&context)
        {
            context.with_return_data(InheritedConnection(selector))
        } else {
            context
        };
        // As with the pinned hub, receiving failures do not become a hub-method
        // result or a delivery acknowledgment.
        if self.registration.bus.dispatch(context, true).await.is_err() {
            tracing::debug!("SignalR ReceiveMessage could not dispatch the application message");
            return false;
        }
        true
    }

    fn envelope(&self, payload: &str, now: DateTime<Utc>) -> Option<Envelope> {
        let event: Event = serde_json::from_str(payload).ok()?;
        if event.contract != self.registration.contract {
            return None;
        }
        Envelope::from_parts(
            EnvelopeMetadata {
                id: event.id.unwrap_or_else(Uuid::new_v4),
                contract: event.contract,
                version: self.registration.version,
                created_at: event.time.unwrap_or(now),
                correlation_id: event.traceid.and_then(|id| Uuid::parse_str(&id).ok()),
                causation_id: None,
                headers: Default::default(),
            },
            event.data,
            EnvelopeLimits::default(),
        )
        .ok()
    }
}

use std::cell::Cell;
use std::sync::Arc;
use std::time::SystemTime;

use raddle::grouping::DispatchOptions;
use raddle::routing::EndpointAlias;
use raddle::transport::{Topic, TopicError};
use raddle::wire::{Envelope, WireMessage};
use url::Url;
use uuid::Uuid;

use super::{BusBuilder, BusError, BusMode, Endpoint, MessageBus, routed::with_options};
use crate::TrustedOrigin;

pub(super) type UriResolver = Arc<dyn Fn(&Url) -> Option<EndpointAlias> + Send + Sync>;

/// A refusal from the framework endpoint-URI registry. Errors omit input URI data.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum EndpointUriError {
    /// The input is not a valid absolute endpoint URI.
    #[error("malformed endpoint URI")]
    Malformed,
    /// The absolute URI uses a scheme the application did not register.
    #[error("endpoint URI scheme is not registered")]
    UnknownScheme,
    /// The registered scheme could not resolve this URI to a configured alias.
    #[error("endpoint URI has no configured endpoint")]
    UnresolvedEndpoint,
}

/// Per-message options for direct topic publication. Unsupported options are
/// refused before publishing; they do not change ordinary routing defaults.
#[derive(Clone, Debug, Default)]
pub struct TopicDeliveryOptions {
    /// Absolute expiration projected by a capable broker publisher.
    pub expires_at: Option<SystemTime>,
    /// Optional `(correlation_id, causation_id)` on the outgoing envelope.
    /// Neither identifier changes the trusted origin.
    pub correlation: Option<(Uuid, Uuid)>,
    /// Explicit grouping/transport-key overrides, if the topic publisher supports them.
    pub dispatch: DispatchOptions,
}

impl BusBuilder {
    /// Registers an application-owned scheme resolver, called synchronously on a
    /// parsed URI. Use a pure mapping to return an alias for an accepted URI,
    /// or `None` for an unmapped address. The registry opens no transports.
    pub fn register_uri_scheme(
        &mut self,
        scheme: &str,
        resolve: impl Fn(&Url) -> Option<EndpointAlias> + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        self.require_messaging()?;
        let mut bytes = scheme.bytes();
        if scheme.len() > 128
            || !bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
        {
            return Err(BusError::Invalid("invalid endpoint URI scheme"));
        }
        let scheme = scheme.to_ascii_lowercase();
        if self.uri_schemes.len() >= 256 || self.uri_schemes.contains_key(&scheme) {
            return Err(BusError::Invalid(
                "duplicate endpoint URI scheme or capacity exceeded",
            ));
        }
        self.uri_schemes.insert(scheme, Arc::new(resolve));
        Ok(())
    }
}

impl MessageBus {
    /// Resolves an absolute URI of at most 2048 bytes through a registered
    /// scheme to an existing alias. Parser recoveries (including embedded
    /// credentials) are refused; the original URI is never sent to a transport.
    pub fn resolve_endpoint_uri(&self, input: &str) -> Result<EndpointAlias, EndpointUriError> {
        if input.len() > 2048 || !input.is_ascii() {
            return Err(EndpointUriError::Malformed);
        }
        let invalid = Cell::new(false);
        let uri = Url::options()
            .syntax_violation_callback(Some(&|_| invalid.set(true)))
            .parse(input)
            .map_err(|_| EndpointUriError::Malformed)?;
        if invalid.get()
            || !uri.username().is_empty()
            || uri.password().is_some()
            || uri.fragment().is_some()
            || (uri.host_str().is_none() && uri.path().trim_matches('/').is_empty())
        {
            return Err(EndpointUriError::Malformed);
        }
        let resolve = self
            .0
            .uri_schemes
            .get(uri.scheme())
            .ok_or(EndpointUriError::UnknownScheme)?;
        resolve(&uri)
            .filter(|alias| self.0.endpoints.contains_key(alias.as_str()))
            .ok_or(EndpointUriError::UnresolvedEndpoint)
    }

    /// Resolves a registered endpoint URI and uses that alias's ordinary direct send.
    pub async fn send_to_uri<M: WireMessage>(
        &self,
        uri: &str,
        message: &M,
        origin: TrustedOrigin,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let alias = self.resolve_endpoint_uri(uri)?;
        self.send_to(alias.as_str(), message, origin).await
    }

    /// Publishes a typed message to a concrete topic on one configured
    /// topic-capable remote alias. The alias selects the broker and topic
    /// scope; broker subscriptions determine fan-out. Ordinary publication
    /// selectors and projections are bypassed. Success means broker acceptance
    /// (or an expired send skipped by a capable publisher), not processing.
    /// This operation cannot stage a topic in the serverless outbox.
    pub async fn broadcast_to_topic<M: WireMessage>(
        &self,
        endpoint: &str,
        topic: &str,
        message: &M,
        origin: TrustedOrigin,
        options: TopicDeliveryOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        if matches!(self.0.mode, BusMode::ServerlessWithOutbox { .. }) {
            return Err(BusError::Invalid(
                "topic publication is unsupported by the serverless outbox",
            ));
        }
        let transport = match self.0.endpoints.get(endpoint) {
            Some(Endpoint::Remote(transport)) => transport,
            Some(_) => return Err(TopicError::Unsupported.into()),
            None => return Err(BusError::Invalid("unknown endpoint")),
        };
        let topic = Topic::try_new(topic)?;
        let mut envelope = with_options(Envelope::encode(message)?, options.dispatch)?;
        if let Some((correlation, causation)) = options.correlation {
            envelope = envelope.correlated(correlation, causation)?;
        }
        self.require_non_actor(&envelope)?;
        transport.preflight_topic(endpoint, &topic, &envelope, options.expires_at)?;
        transport.preflight_publish(endpoint, origin.tenant())?;
        let result = self
            .with_endpoint_deadline(
                endpoint,
                transport.publish_topic(
                    endpoint,
                    &topic,
                    origin.tenant(),
                    &envelope,
                    options.expires_at,
                ),
            )
            .await;
        self.observe_publication(endpoint, &envelope, result.is_ok());
        result
    }
}

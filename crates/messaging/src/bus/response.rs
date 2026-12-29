use std::sync::atomic::Ordering;

use raddle::wire::{Envelope, WireError, WireMessage};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BusBuilder, BusError, Endpoint, MessageBus, key};
use crate::{BoxFuture, LocalQueue, MessageContext, QueueError, TrustedOrigin};

pub(super) const RESPONSE_TO: &str = "raddle-response-to";
pub(super) const REQUIRED_RESPONSE: &str = "raddle-required-response";

pub(super) struct RequiredResponse<'a> {
    contract: &'a str,
    version: u32,
    endpoint: &'a str,
}

impl RequiredResponse<'_> {
    fn matches(&self, message: &Envelope) -> bool {
        message.contract() == self.contract && message.version() == self.version
    }
}

/// A requested-response send completed at the handler without producing the
/// declared wire contract. Delivered to the caller's configured reply endpoint.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingResponse {
    /// The requested stable wire contract.
    pub contract: String,
    /// The requested wire schema version.
    pub version: u32,
}

impl WireMessage for MissingResponse {
    const NAME: &'static str = "raddle.missing-response";
    const VERSION: u32 = 1;
}

/// The ordinary wire messages produced by a local handler. A unit, single
/// message, or tuple of two or three needs no response-specific wrapper.
pub trait ReturnedMessages<const N: usize> {
    /// Encodes the entire result before any child is sent.
    fn into_envelopes(self) -> Result<[Envelope; N], WireError>;
}

impl ReturnedMessages<0> for () {
    fn into_envelopes(self) -> Result<[Envelope; 0], WireError> {
        Ok([])
    }
}

impl<M: WireMessage> ReturnedMessages<1> for M {
    fn into_envelopes(self) -> Result<[Envelope; 1], WireError> {
        Ok([Envelope::encode(&self)?])
    }
}

impl<A: WireMessage, B: WireMessage> ReturnedMessages<2> for (A, B) {
    fn into_envelopes(self) -> Result<[Envelope; 2], WireError> {
        Ok([Envelope::encode(&self.0)?, Envelope::encode(&self.1)?])
    }
}

impl<A: WireMessage, B: WireMessage, C: WireMessage> ReturnedMessages<3> for (A, B, C) {
    fn into_envelopes(self) -> Result<[Envelope; 3], WireError> {
        let (first, second, third) = self;
        Ok([
            Envelope::encode(&first)?,
            Envelope::encode(&second)?,
            Envelope::encode(&third)?,
        ])
    }
}

impl BusBuilder {
    /// Binds one confirmed remote reply route to an authenticated tenant and
    /// source. The route is registered with [`Self::remote`] before calling this.
    pub fn response_route(
        &mut self,
        caller: &TrustedOrigin,
        endpoint: &str,
    ) -> Result<(), BusError> {
        self.require_messaging()?;
        let Some(Endpoint::Remote(transport)) = self.endpoints.get(endpoint) else {
            return Err(BusError::Invalid(
                "response needs a configured remote route",
            ));
        };
        let key = (caller.tenant().to_owned(), caller.source().to_owned());
        if self.response_routes.len() >= 256 || self.response_routes.contains_key(&key) {
            return Err(BusError::Invalid(
                "duplicate response route or capacity exceeded",
            ));
        }
        transport.preflight_publish(endpoint, caller.tenant())?;
        self.response_routes.insert(key, endpoint.to_owned());
        Ok(())
    }

    /// Registers a local handler that returns ordinary wire messages.
    /// Inline handlers send requested results to the validated reply route.
    /// A request for a result on a buffered binding is rejected before queue
    /// admission. Ordinary returns use publication routes in either mode.
    /// A buffered dispatch acknowledges admission only; its host publishes
    /// returns when the handler runs. A return to its own full queue fails
    /// rather than blocking the worker that needs to drain it.
    /// Routing attempts continue after an error within the handler deadline.
    /// Sends are not part of a durable transaction.
    pub fn handle_returning<M, F, Fut, R, const N: usize>(
        &mut self,
        endpoint: &str,
        handler: F,
    ) -> Result<(), BusError>
    where
        M: WireMessage,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<R, QueueError>> + Send + 'static,
        R: ReturnedMessages<N>,
    {
        if matches!(self.endpoints.get(endpoint), Some(Endpoint::Local(queue)) if queue.is_partitioned())
        {
            return Err(BusError::Invalid(
                "ordinary returns require an unpartitioned local handler",
            ));
        }
        self.register_handler(endpoint, move |message, context| {
            let future = handler(message, context);
            async move {
                future
                    .await?
                    .into_envelopes()
                    .map(Vec::from)
                    .map_err(|_| QueueError::Handler)
            }
        })
    }
}

impl MessageBus {
    /// Advertises a configured return alias for an explicit handler response.
    /// Returns the original message ID after publication, without a reply waiter.
    /// Supplies no trusted tenant to the transport. The receiver must independently
    /// authenticate the tenant and source and allow the advertised alias.
    /// Invalid aliases, encoding failures, missing or ambiguous remote routes and
    /// transport failures return errors. Dropping the future cannot recall a send.
    pub async fn send_with_reply_to<M: WireMessage>(
        &self,
        message: &M,
        reply_to: &str,
    ) -> Result<Uuid, BusError> {
        self.0.require_messaging()?;
        self.send_addressed(Envelope::encode(message)?, reply_to)
            .await
    }

    /// Sends a message asking the receiver for the declared wire contract and
    /// version from one direct inline handler. Each matching return is sent
    /// as a separate message. Returns after broker acceptance of the request.
    /// Register ordinary handlers on the reply listener for `R` and, if needed,
    /// [`MissingResponse`]; no waiter is created.
    /// The request has no trusted tenant to pass to tenant-bound transports.
    pub async fn send_requiring_response<M: WireMessage, R: WireMessage>(
        &self,
        message: &M,
        reply_to: &str,
    ) -> Result<Uuid, BusError> {
        self.0.require_messaging()?;
        let (contract, version) = key::<R>()?;
        let envelope = Envelope::encode(message)?
            .with_header(REQUIRED_RESPONSE.into(), format!("{contract}:{version}"))?;
        self.send_addressed(envelope, reply_to).await
    }

    async fn send_addressed(&self, envelope: Envelope, reply_to: &str) -> Result<Uuid, BusError> {
        raddle::SubscriptionName::try_new(reply_to)
            .map_err(|_| BusError::Invalid("invalid response route alias"))?;
        let contract = (envelope.contract().to_owned(), envelope.version());
        let alias = match self.0.resolver.invocation(&contract) {
            [] => return Err(BusError::NoRoute),
            [alias] => alias,
            _ => return Err(BusError::Ambiguous),
        };
        let Some(Endpoint::Remote(transport)) = self.0.endpoints.get(alias) else {
            return Err(BusError::Invalid("response request needs a remote route"));
        };
        let envelope = envelope.with_header(RESPONSE_TO.into(), reply_to.into())?;
        let sent = envelope.id();
        // As with typed invoke, publication projections cannot replace the
        // identity whose response the caller will observe.
        transport.publish(alias, None, &envelope).await?;
        Ok(sent)
    }
}

impl MessageContext {
    /// Sends directly to the configured caller from an active inline handler.
    /// This awaits transport acceptance; it does not stage a durable effect.
    /// Await each publication before starting another. Clones share the same
    /// permission, which expires when the handler finishes or is dropped.
    /// An overlapping attempt, a required response or an unauthorized route is
    /// rejected. Encoding and transport errors propagate. Once publication starts,
    /// failure or cancellation can leave delivery uncertain and disables further
    /// attempts for this handler. Earlier accepted responses are not rolled back.
    pub async fn respond_to_sender<M: WireMessage>(&self, message: &M) -> Result<(), BusError> {
        let inactive =
            || BusError::Invalid("explicit reply requires an active addressed inline handler");
        let mut scope = self.inline_reply().ok_or_else(inactive)?;
        let bus = self.bus().ok_or_else(inactive)?;
        scope.has_changed().map_err(|_| inactive())?;
        if self.envelope().headers().contains_key(REQUIRED_RESPONSE) {
            return Err(BusError::Invalid("cannot replace a required response"));
        }
        let endpoint = self.configured_response_route(bus)?;
        let reply = self.outgoing(Envelope::encode(message)?, &bus.0.propagated)?;
        if scope.borrow().swap(true, Ordering::AcqRel) {
            return Err(BusError::Invalid(
                "explicit publication pending or uncertain",
            ));
        }
        // Only confirmed acceptance permits a subsequent deliberate publication.
        // The handler owns the sole sender and never changes the watched value.
        tokio::select! {
            biased;
            _ = scope.changed() => return Err(inactive()),
            result = publish_response(bus, endpoint, self.origin().tenant(), &reply) => result?,
        }
        scope.borrow().store(false, Ordering::Release);
        Ok(())
    }

    pub(super) fn complete_returns<'a>(
        &'a self,
        bus: &'a MessageBus,
        returned: Vec<Envelope>,
        required: Option<RequiredResponse<'a>>,
        deadline: tokio::time::Instant,
        buffered_parent: Option<&'a LocalQueue>,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(async move {
            if returned.is_empty() && required.is_none() {
                return Ok(());
            }
            tokio::select! {
                biased;
                () = self.cancellation().cancelled() => Err(QueueError::Cancelled.into()),
                _ = tokio::time::sleep_until(deadline) => {
                    self.cancellation().cancel();
                    Err(QueueError::Handler.into())
                }
                result = self.route_returned_messages(bus, returned, required, buffered_parent) => result,
            }
        })
    }

    async fn route_returned_messages(
        &self,
        bus: &MessageBus,
        returned: Vec<Envelope>,
        required: Option<RequiredResponse<'_>>,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        let tenant = self.origin().tenant();
        let mut failure = None;
        if let Some(required) = &required
            && !returned.iter().any(|message| required.matches(message))
        {
            let missing = Envelope::encode(&MissingResponse {
                contract: required.contract.to_owned(),
                version: required.version,
            })
            .and_then(|message| self.outgoing(message, &bus.0.propagated));
            failure = match missing {
                Ok(message) => publish_response(bus, required.endpoint, tenant, &message)
                    .await
                    .err(),
                Err(error) => Some(error.into()),
            };
        }
        for message in returned {
            let response_route = required
                .as_ref()
                .filter(|required| required.matches(&message))
                .map(|required| required.endpoint);
            let result = match self.outgoing(message, &bus.0.propagated) {
                Ok(message) => match response_route {
                    Some(endpoint) => publish_response(bus, endpoint, tenant, &message).await,
                    None => {
                        bus.dispatch_from(self.for_return(message), false, buffered_parent)
                            .await
                    }
                },
                Err(error) => Err(error.into()),
            };
            if let Err(error) = result
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(super) fn required_response<'a>(
        &'a self,
        bus: &'a MessageBus,
    ) -> Result<Option<RequiredResponse<'a>>, BusError> {
        let Some(value) = self.envelope().headers().get(REQUIRED_RESPONSE) else {
            return Ok(None);
        };
        let invalid = BusError::Invalid("invalid required response contract");
        let (contract, version) = value.split_once(':').ok_or(invalid)?;
        raddle::SubscriptionName::try_new(contract)
            .map_err(|_| BusError::Invalid("invalid required response contract"))?;
        let version = version
            .parse::<std::num::NonZeroU32>()
            .map_err(|_| BusError::Invalid("invalid required response version"))?;
        Ok(Some(RequiredResponse {
            contract,
            version: version.get(),
            endpoint: self.configured_response_route(bus)?,
        }))
    }

    fn configured_response_route<'a>(&self, bus: &'a MessageBus) -> Result<&'a str, BusError> {
        let key = (
            self.origin().tenant().to_owned(),
            self.origin().source().to_owned(),
        );
        bus.0
            .response_routes
            .get(&key)
            .filter(|alias| self.envelope().headers().get(RESPONSE_TO) == Some(*alias))
            .map(String::as_str)
            .ok_or(BusError::Invalid(
                "response route is missing or not allowed for sender",
            ))
    }
}

async fn publish_response(
    bus: &MessageBus,
    endpoint: &str,
    tenant: &str,
    response: &Envelope,
) -> Result<(), BusError> {
    // Bypass publication and its projections. Registration guarantees a remote endpoint.
    let Endpoint::Remote(transport) = &bus.0.endpoints[endpoint] else {
        unreachable!("response route is validated at registration");
    };
    transport.publish(endpoint, Some(tenant), response).await?;
    Ok(())
}

//! Typed start-or-handle actors for one PostgreSQL-owned slot per alias.
//!
//! Ordinary Send/Publish returns after durable admission. Handlers must stage
//! effects in the supplied scope: a stale revision can repeat the callback.
//! An explicit retry or a version conflict gets one fresh attempt. Rejected
//! and exhausted deliveries remain in the mailbox as `dead` receipts.

use std::collections::BTreeMap;
use std::sync::Arc;

use raddle::grouping::Dispatch;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
pub use raddle_postgres::actors::{ActorId, Mailbox, placement};
use raddle_postgres::{Error, HandlerFailure, HandlerFuture, Scope, Store};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::{BusBuilder, BusError, BusMode, Key, MessageBus, MessageContext, key};

type Identify = dyn Fn(&Envelope) -> Result<Uuid, Error> + Send + Sync;
type Handle<S> = dyn for<'a> Fn(ActorId, &Envelope, &'a mut S, &'a mut Scope<'static>) -> HandlerFuture<'a>
    + Send
    + Sync;

#[derive(Clone)]
pub(super) struct Route {
    mailbox: Mailbox,
}

impl Route {
    pub(super) async fn admit(&self, context: &MessageContext) -> Result<(), BusError> {
        let envelope = context.envelope();
        if context.cancellation().is_cancelled() {
            return Err(BusError::SendInterrupted);
        }
        if context.delivery_options.is_some() || context.unknown_json.is_some() {
            return Err(BusError::Invalid("unsupported actor delivery options"));
        }
        let origin = context.origin();
        self.mailbox
            .send_from(origin.tenant(), origin.source(), envelope)
            .await?;
        Ok(())
    }
}

type Registration<S> = (Arc<Identify>, Box<Handle<S>>);

/// Typed state shared by all message contracts of this actor type.
/// `Default` constructs a new activation only when no committed state exists.
pub struct ActorDefinition<S> {
    alias: raddle::SubscriptionName,
    store: Store,
    parallelism: usize,
    handlers: BTreeMap<Key, Registration<S>>,
}

impl<S: Default + Serialize + DeserializeOwned + Send + 'static> ActorDefinition<S> {
    /// Builds configuration only. Provision the store with `Store::migrate`.
    pub fn new(store: Store, alias: &str, parallelism: usize) -> Result<Self, BusError> {
        if !(1..=256).contains(&parallelism) {
            return Err(BusError::Invalid("invalid actor concurrency"));
        }
        Ok(Self {
            alias: raddle::SubscriptionName::try_new(alias)
                .map_err(|_| BusError::Invalid("invalid actor alias"))?,
            store,
            parallelism,
            handlers: BTreeMap::new(),
        })
    }

    /// Snapshot of the contracts registered so far, including their ID selectors.
    /// Obtain this after registering handlers to send directly to the mailbox.
    pub fn mailbox(&self) -> Mailbox {
        let selectors: BTreeMap<_, _> = self
            .handlers
            .iter()
            .map(|(key, (identify, _))| (key.clone(), identify.clone()))
            .collect();
        Mailbox::new(self.store.clone(), self.alias.clone(), move |envelope| {
            if envelope
                .headers()
                .contains_key(super::response::RESPONSE_TO)
                || envelope
                    .headers()
                    .contains_key(super::response::REQUIRED_RESPONSE)
            {
                return Err(Error::Invalid("unsupported actor response"));
            }
            let key = (envelope.contract().to_owned(), envelope.version());
            let identify = selectors
                .get(&key)
                .ok_or(Error::Invalid("unknown actor contract"))?;
            identify(envelope)
        })
    }

    /// Registers an exclusive wire contract. The selector must be stable across restarts.
    pub fn handle<M: WireMessage>(
        &mut self,
        identify: fn(&M) -> Uuid,
        handle: impl for<'a> Fn(ActorId, M, &'a mut S, &'a mut Scope<'static>) -> HandlerFuture<'a>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), BusError> {
        let contract = key::<M>()?;
        if self.handlers.contains_key(&contract) || self.handlers.len() >= 1024 {
            return Err(BusError::Invalid(
                "duplicate actor handler or capacity exceeded",
            ));
        }
        let selector: Arc<Identify> =
            Arc::new(move |envelope| Ok(identify(&envelope.decode::<M>()?)));
        let transition: Box<Handle<S>> = Box::new(move |id, envelope, state, scope| match envelope
            .decode::<M>()
        {
            Ok(message) if identify(&message) == id.id() => handle(id, message, state, scope),
            _ => Box::pin(async { Err(HandlerFailure::Reject) }),
        });
        self.handlers.insert(contract, (selector, transition));
        Ok(())
    }
}

impl MessageBus {
    pub(super) fn require_non_actor(&self, envelope: &Envelope) -> Result<(), BusError> {
        if !self.0.actors.is_empty()
            && self
                .0
                .actors
                .contains_key(&(envelope.contract().to_owned(), envelope.version()))
        {
            return Err(BusError::Invalid("actor messages require their mailbox"));
        }
        Ok(())
    }
}

impl BusBuilder {
    /// Freezes ordinary routes and one actor type together. Actor contracts
    /// cannot fan out to ordinary subscribers or bypass the owner by invoking.
    pub fn build_with_actor<S: Default + Serialize + DeserializeOwned + Send + 'static>(
        mut self,
        definition: ActorDefinition<S>,
    ) -> Result<(MessageBus, ActorRunner<S>), BusError> {
        if !matches!(self.mode, BusMode::Managed) || definition.handlers.is_empty() {
            return Err(BusError::Invalid(
                "actors require managed messaging and handlers",
            ));
        }
        let mailbox = definition.mailbox();
        for contract in definition.handlers.keys() {
            if self.routes.contains_key(contract)
                || self.handlers.keys().any(|(_, key)| key == contract)
                || self.routed_receivers.contains_key(contract)
                || self.selected_durable.values().any(|key| key == contract)
                || self
                    .grouped_durable
                    .values()
                    .any(|(_, keys)| keys.contains(contract))
                || self.message_expirations.contains_key(contract)
                || self.message_header_rules.contains_key(contract)
            {
                return Err(BusError::Invalid("actor contract already configured"));
            }
            self.actors.insert(
                contract.clone(),
                Route {
                    mailbox: mailbox.clone(),
                },
            );
        }
        Ok((self.build(), ActorRunner(definition)))
    }
}

/// Single-use, host-owned actor service. Shutdown joins admitted turns;
/// queued originals stay durable for the next owner.
pub struct ActorRunner<S>(ActorDefinition<S>);

impl<S: Default + Serialize + DeserializeOwned + Send + 'static> ActorRunner<S> {
    /// Install without starting tasks. A second owner fails before readiness.
    pub fn attach(self, host: &mut Host, name: &str) -> Result<(), HostError> {
        let definition = Arc::new(self.0);
        host.messaging_service(name, RestartPolicy::NEVER, move |context| {
            let definition = definition.clone();
            async move {
                let slot = definition
                    .mailbox()
                    .acquire()
                    .await
                    .map_err(|_| ServiceFailure::Transient)?
                    .ok_or(ServiceFailure::Permanent)?;
                context.set_ready(true);
                slot.run::<S, _>(
                    definition.parallelism,
                    context.shutdown(),
                    move |id, envelope, state, scope| {
                        let contract = (envelope.contract().to_owned(), envelope.version());
                        match definition.handlers.get(&contract) {
                            Some((_, handle))
                                if envelope.dispatch().and_then(Dispatch::group)
                                    == Some(&placement(definition.alias.as_str(), id)) =>
                            {
                                handle(id.clone(), envelope, state, scope)
                            }
                            _ => Box::pin(async { Err(HandlerFailure::Reject) }),
                        }
                    },
                )
                .await
                .map_err(|_| ServiceFailure::Transient)
            }
        })
    }
}

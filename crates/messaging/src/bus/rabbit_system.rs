use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_host::{
    Host, HostError, HostHandle, RestartPolicy, RuntimeMode, ServiceContext, ServiceFailure,
};
use raddle_rabbitmq::{Connection, Publisher, Receiver, Requeue, Route, SystemQueue};
use tokio::sync::{OnceCell, watch};

use super::{BusBuilder, BusError, BusMode};
use crate::{
    BoxFuture, MessageContext, RemoteInvoker, RemoteResponder, ReplyHubInvoker, TrustedOrigin,
};

/// Failure to install RabbitMQ routes before the Host starts.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RabbitHostError {
    /// Invalid bus configuration.
    #[error(transparent)]
    Bus(#[from] BusError),
    /// Host listener registration failed.
    #[error(transparent)]
    Host(#[from] HostError),
    /// RabbitMQ publisher setup failed.
    #[error(transparent)]
    Broker(#[from] raddle_rabbitmq::Error),
}

/// Admission for replies delivered by a dedicated RabbitMQ trust boundary.
pub struct RabbitReplySettings {
    /// Trusted reply writer and tenant established by the broker binding.
    /// Every route in this registration uses this same peer identity.
    pub origin: TrustedOrigin,
    /// Maximum outstanding calls and reply consumer prefetch, both 1–256.
    pub capacity: u16,
}

/// Observes the return address of a Host-owned RabbitMQ reply consumer.
#[derive(Clone)]
pub struct RabbitReplyAddress(watch::Receiver<Option<Arc<LiveReplies>>>);

/// A live reply address awaiting explicit configuration on the trusted peer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RabbitReplyRoute {
    /// The native protocol alias carried in outgoing envelopes.
    pub alias: String,
    /// Exact queue name, including the configured broker identifier prefix.
    pub queue: String,
}

impl RabbitReplyAddress {
    /// Returns the live route while a reply consumer is active. Install it on
    /// trusted peers explicitly; inbound aliases do not create routes.
    pub fn active_route(&self) -> Option<RabbitReplyRoute> {
        self.0.borrow().as_ref().map(|live| live.route.clone())
    }
}

impl BusBuilder {
    /// Installs confirmed RabbitMQ routes without opening a channel during registration.
    /// The publisher opens on the first application send or when the reply
    /// service starts. A configured reply consumer starts with a Solo or
    /// Balanced Host and serves the normal [`crate::MessageBus::invoke`] path.
    /// Pass `None` for send-only binding. Both serverless modes omit the
    /// listener and return address, even when reply settings were supplied.
    ///
    /// Reserve the reply queue for the independently authenticated peer in the
    /// settings. Keep the broker credentials/routing permissions separate from
    /// ordinary application publishers. This binding owns a listener channel,
    /// not the supplied connection or its unrelated queues.
    pub async fn rabbitmq(
        &mut self,
        host: &mut Host,
        name: &str,
        connection: Connection,
        routes: impl IntoIterator<Item = Route>,
        replies: Option<RabbitReplySettings>,
    ) -> Result<RabbitReplyAddress, RabbitHostError> {
        self.require_messaging()?;
        if !matches!(
            (host.mode(), &self.mode),
            (RuntimeMode::Balanced | RuntimeMode::Solo, BusMode::Managed)
                | (RuntimeMode::Serverless, BusMode::Serverless)
                | (
                    RuntimeMode::ServerlessWithOutbox,
                    BusMode::ServerlessWithOutbox { .. }
                )
        ) {
            return Err(BusError::Invalid("RabbitMQ bus and host modes differ").into());
        }
        let routes: Vec<_> = routes.into_iter().take(257).collect();
        if routes.is_empty() || self.endpoints.len() + routes.len() > 256 {
            return Err(BusError::Invalid("invalid RabbitMQ route count").into());
        }
        let mut aliases = BTreeSet::new();
        for route in &routes {
            self.validate_endpoint(&route.alias)?;
            if !aliases.insert(route.alias.clone()) {
                return Err(BusError::Invalid("duplicate RabbitMQ route").into());
            }
        }
        let replies = replies.filter(|_| host.mode().starts_messaging_services());
        if let Some(settings) = &replies {
            if self.remote.is_some() {
                return Err(BusError::Invalid("remote invoker is already configured").into());
            }
            if !(1..=256).contains(&settings.capacity)
                || raddle::SubscriptionName::try_new(settings.origin.source()).is_err()
            {
                return Err(BusError::Invalid("invalid RabbitMQ reply admission").into());
            }
        }
        connection.validate_publisher_routes(&routes)?;
        let sender = RabbitPublisher(Arc::new(PublisherState {
            host: host.handle(),
            connection: connection.clone(),
            routes,
            channel: OnceCell::new(),
        }));
        let (publish_address, address) = watch::channel(None);
        let address = RabbitReplyAddress(address);
        if let Some(settings) = replies {
            let startup = Arc::new(ReplySettings {
                connection,
                sender: sender.clone(),
                settings,
                aliases: aliases.clone(),
            });
            host.external_service(name, RestartPolicy::NEVER, move |context| {
                let startup = Arc::clone(&startup);
                let publish_address = publish_address.clone();
                async move { startup.listen(publish_address, context).await }
            })?;
            self.remote_invoker(Arc::new(address.clone()), true);
        }
        for alias in aliases {
            self.remote(&alias, sender.clone())?;
        }
        Ok(address)
    }
}

#[derive(Clone)]
struct RabbitPublisher(Arc<PublisherState>);

struct PublisherState {
    host: HostHandle,
    connection: Connection,
    routes: Vec<Route>,
    channel: OnceCell<Publisher>,
}

impl RabbitPublisher {
    async fn get(&self) -> Result<&Publisher, TransportError> {
        let state = &self.0;
        if state.host.external_startup_suppressed() {
            return Err(TransportError::Rejected);
        }
        state
            .channel
            .get_or_try_init(|| async {
                if state.host.external_startup_suppressed() {
                    return Err(TransportError::Rejected);
                }
                state
                    .connection
                    .publisher(state.routes.iter().cloned())
                    .await
                    .map_err(|_| TransportError::Transient)
            })
            .await
    }
}

impl Transport for RabbitPublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.get().await?.publish(destination, envelope).await
    }
}

struct LiveReplies {
    route: RabbitReplyRoute,
    origin: TrustedOrigin,
    invoker: ReplyHubInvoker<RabbitPublisher>,
}

impl RemoteInvoker for RabbitReplyAddress {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        Box::pin(async move {
            let mut address = self.0.clone();
            let live = address
                .borrow_and_update()
                .clone()
                .filter(|live| live.origin.tenant() == context.origin().tenant())
                .ok_or(BusError::RemoteDisabled)?;
            tokio::select! {
                biased;
                _ = address.changed() => Err(TransportError::Transient.into()),
                reply = live.invoker.request(destination, context, reply_contract) => reply,
            }
        })
    }
}

struct ReplySettings {
    connection: Connection,
    sender: RabbitPublisher,
    settings: RabbitReplySettings,
    aliases: BTreeSet<String>,
}

struct ReplyOwner(watch::Sender<Option<Arc<LiveReplies>>>);

impl Drop for ReplyOwner {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

impl ReplySettings {
    async fn listen(
        &self,
        publish_address: watch::Sender<Option<Arc<LiveReplies>>>,
        mut context: ServiceContext,
    ) -> Result<(), ServiceFailure> {
        self.sender
            .get()
            .await
            .map_err(|_| ServiceFailure::Permanent)?;
        if *context.shutdown().borrow() {
            return Ok(());
        }
        let mut inbox = self
            .connection
            .system_receiver(SystemQueue::Reply, self.settings.capacity)
            .await
            .map_err(|_| ServiceFailure::Permanent)?;
        let consumed = async {
            let origin = self.settings.origin.clone();
            let invoker = ReplyHubInvoker::new(
                self.sender.clone(),
                usize::from(self.settings.capacity),
                &inbox.logical_name,
                self.aliases
                    .iter()
                    .map(|alias| (alias.clone(), origin.source().to_owned())),
            )
            .map_err(|_| ServiceFailure::Permanent)?;
            let live = Arc::new(LiveReplies {
                route: RabbitReplyRoute {
                    alias: inbox.logical_name,
                    queue: inbox.queue_name,
                },
                origin,
                invoker,
            });
            let owner = ReplyOwner(publish_address);
            owner.0.send_replace(Some(Arc::clone(&live)));
            context.set_ready(true);
            loop {
                tokio::select! {
                    biased;
                    () = context.cancelled() => return Ok(()),
                    delivery = inbox.receiver.receive(Duration::from_secs(1)) => {
                        let Some(mut delivery) = delivery.map_err(|_| ServiceFailure::Permanent)? else {
                            continue;
                        };
                        let settled = match delivery.decode() {
                            Ok(envelope) if envelope.require_legacy_dispatch().is_ok() => {
                                live.invoker
                                    .accept_reply(&live.origin, envelope)
                                    .map_err(|_| ServiceFailure::Permanent)?;
                                delivery.complete().await
                            }
                            _ => delivery.reject(Requeue::No).await,
                        };
                        settled.map_err(|_| ServiceFailure::Permanent)?;
                    }
                }
            }
        }
        .await;
        let closed = inbox
            .receiver
            .close()
            .await
            .map_err(|_| ServiceFailure::Permanent);
        consumed.and(closed)
    }
}

impl<T: Transport + 'static> RemoteResponder<T> {
    /// Attaches the native request dispatcher to an existing RabbitMQ queue
    /// reserved for requests. The queue's trusted source is configured by the
    /// application; envelope headers cannot supply it.
    pub fn attach_rabbitmq(
        self,
        host: &mut Host,
        name: &str,
        connection: Connection,
        queue: String,
        origin: TrustedOrigin,
    ) -> Result<(), HostError> {
        let responder = Arc::new(self);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let responder = Arc::clone(&responder);
            let connection = connection.clone();
            let queue = queue.clone();
            let origin = origin.clone();
            async move {
                let receiver = connection
                    .receiver(&queue, 1)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                responder.run_rabbitmq(receiver, origin, context).await
            }
        })
    }

    pub(crate) async fn run_rabbitmq(
        &self,
        mut receiver: Receiver,
        origin: TrustedOrigin,
        mut context: ServiceContext,
    ) -> Result<(), ServiceFailure> {
        let handled = async {
            context.set_ready(true);
            loop {
                let delivery = tokio::select! {
                    biased;
                    () = context.cancelled() => return Ok(()),
                    delivery = receiver.receive(Duration::from_secs(1)) => delivery,
                };
                let Some(mut delivery) = delivery.map_err(|_| ServiceFailure::Permanent)? else {
                    continue;
                };
                let settled = match delivery.decode() {
                    Ok(envelope) => {
                        let context =
                            MessageContext::new(origin.clone(), envelope, chrono::Utc::now());
                        match self.respond(&context).await {
                            Ok(()) => delivery.complete().await,
                            Err(BusError::Transport(TransportError::Transient)) => {
                                return Err(ServiceFailure::Permanent);
                            }
                            Err(_) => delivery.reject(Requeue::No).await,
                        }
                    }
                    Err(_) => delivery.reject(Requeue::No).await,
                };
                settled.map_err(|_| ServiceFailure::Permanent)?;
            }
        }
        .await;
        let closed = receiver
            .close()
            .await
            .map_err(|_| ServiceFailure::Permanent);
        handled.and(closed)
    }
}

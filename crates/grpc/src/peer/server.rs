use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, Runtime};
use tonic::{Response, Status};

use super::protocol::peer_server::{Peer, PeerServer};
use super::protocol::{
    CallRequest, Disposition, EnvelopeBatch, EnvelopeFrame, PingReply, PingRequest, Receipt,
    Receipts,
};
use super::{Delivery, MAX_BATCH_MEMBERS, limits};
use crate::diagnostics::BUILTIN_DESCRIPTORS;
use crate::error::runtime_status;
use crate::typed::authenticated;
use crate::{
    Authenticated, ConfigurationError, MAX_MESSAGE_BYTES, Principal, RpcContext, TypedGrpc,
    TypedService,
};

/// Receives canonical envelopes under the verified peer/tenant identity.
pub trait PeerConsumer: Send + Sync + 'static {
    /// Returns `Accepted` only after its declared custody boundary has completed.
    /// Other members of the same batch remain independent.
    fn accept(&self, message: Authenticated<Envelope>) -> impl Future<Output = Delivery> + Send;
}

impl<F, Fut> PeerConsumer for F
where
    F: Fn(Authenticated<Envelope>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Delivery> + Send,
{
    fn accept(&self, message: Authenticated<Envelope>) -> impl Future<Output = Delivery> + Send {
        self(message)
    }
}

/// Peer receive service with the same security and admission as typed RPCs.
pub type PeerService<C> = TypedService<PeerServer<PeerReceiver<C>>>;

type Key = (&'static str, u32);
type Registry = BTreeMap<Key, Box<dyn Inline>>;
type Reply = Pin<Box<dyn Future<Output = Result<EnvelopeFrame, Status>> + Send>>;

/// Configures a peer receiver and its exact inline call contract registrations.
pub struct PeerBuilder<C> {
    grpc: TypedGrpc,
    consumer: C,
    inline: Registry,
}

impl<C: PeerConsumer> PeerBuilder<C> {
    /// A peer service shares the server's verifier, runtime, deadline and limits.
    pub fn new(grpc: TypedGrpc, consumer: C) -> Self {
        Self {
            grpc,
            consumer,
            inline: BTreeMap::new(),
        }
    }

    /// Exposes an existing `Authenticated<M>` runtime handler as a peer `Call`
    /// for `M`'s exact envelope contract and version, without remote fallback.
    pub fn request<M>(&mut self) -> Result<&mut Self, ConfigurationError>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let key = (M::NAME, M::VERSION);
        if !contract(M::NAME)
            || !contract(M::Reply::NAME)
            || M::VERSION == 0
            || M::Reply::VERSION == 0
            || self.inline.contains_key(&key)
        {
            return Err(ConfigurationError::InvalidContract);
        }
        if self.inline.len() >= 256 {
            return Err(ConfigurationError::InvalidBudget);
        }
        self.inline
            .insert(key, Box::new(Registered::<M>(PhantomData)));
        Ok(self)
    }

    /// Builds the generated Tonic service with explicit permission aliases for
    /// health, enqueued delivery and inline invocation.
    pub fn build(
        self,
        ping_permission: &str,
        send_permission: &str,
        call_permission: &str,
    ) -> Result<PeerService<C>, ConfigurationError> {
        let receiver = PeerReceiver {
            consumer: self.consumer,
            runtime: self.grpc.runtime.clone(),
            inline: self.inline,
        };
        self.grpc.service_with_descriptors(
            PeerServer::from_arc(Arc::new(receiver))
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
            &[
                ("Ping", ping_permission),
                ("Send", send_permission),
                ("SendBatch", send_permission),
                ("Call", call_permission),
            ],
            BUILTIN_DESCRIPTORS,
        )
    }
}

/// Implementation behind a generated peer service. Use [`PeerBuilder`] to
/// construct the protected service.
pub struct PeerReceiver<C> {
    consumer: C,
    runtime: Runtime,
    inline: Registry,
}

#[tonic::async_trait]
impl<C: PeerConsumer> Peer for PeerReceiver<C> {
    async fn ping(
        &self,
        request: tonic::Request<PingRequest>,
    ) -> Result<Response<PingReply>, Status> {
        authenticated(request)?;
        Ok(Response::new(PingReply {}))
    }

    async fn send(
        &self,
        request: tonic::Request<EnvelopeFrame>,
    ) -> Result<Response<Receipt>, Status> {
        let (principal, context, frame) = authenticated(request)?.into_parts();
        let disposition = self.accept(&principal, &context, frame).await;
        Ok(Response::new(disposition))
    }

    async fn send_batch(
        &self,
        request: tonic::Request<EnvelopeBatch>,
    ) -> Result<Response<Receipts>, Status> {
        let (principal, context, batch) = authenticated(request)?.into_parts();
        if !(1..=MAX_BATCH_MEMBERS).contains(&batch.members.len()) {
            return Err(Status::invalid_argument("invalid peer batch size"));
        }
        let mut members = Vec::with_capacity(batch.members.len());
        for frame in batch.members {
            members.push(self.accept(&principal, &context, frame).await);
        }
        Ok(Response::new(Receipts { members }))
    }

    async fn call(
        &self,
        request: tonic::Request<CallRequest>,
    ) -> Result<Response<EnvelopeFrame>, Status> {
        let (principal, context, request) = authenticated(request)?.into_parts();
        let frame = request
            .message
            .ok_or_else(|| Status::invalid_argument("peer envelope required"))?;
        let envelope = Envelope::from_slice(&frame.envelope, limits())
            .map_err(|_| Status::invalid_argument("invalid peer envelope"))?;
        let entry = self
            .inline
            .iter()
            .find(|((contract, version), _)| {
                *contract == envelope.contract() && *version == envelope.version()
            })
            .map(|(_, entry)| entry)
            .ok_or_else(|| Status::not_found("peer call contract not registered"))?;
        if entry.reply_contract() != request.reply_contract {
            return Err(Status::invalid_argument("unexpected peer reply contract"));
        }
        entry
            .call(
                self.runtime.clone(),
                Authenticated::new(principal, context, envelope),
            )
            .await
            .map(Response::new)
    }
}

impl<C: PeerConsumer> PeerReceiver<C> {
    async fn accept(
        &self,
        principal: &Principal,
        context: &RpcContext,
        frame: EnvelopeFrame,
    ) -> Receipt {
        let disposition = match Envelope::from_slice(&frame.envelope, limits()) {
            Err(_) => Disposition::Rejected,
            Ok(_) if context.is_cancelled() => Disposition::Retry,
            Ok(envelope) => match self
                .consumer
                .accept(Authenticated::new(
                    principal.clone(),
                    context.clone(),
                    envelope,
                ))
                .await
            {
                Delivery::Accepted => Disposition::Accepted,
                Delivery::Retry => Disposition::Retry,
                Delivery::Rejected => Disposition::Rejected,
            },
        };
        Receipt {
            disposition: disposition as i32,
        }
    }
}

trait Inline: Send + Sync {
    fn reply_contract(&self) -> &'static str;
    fn call(&self, runtime: Runtime, envelope: Authenticated<Envelope>) -> Reply;
}

struct Registered<M>(PhantomData<fn() -> M>);

impl<M> Inline for Registered<M>
where
    M: Request + WireMessage,
    M::Reply: WireMessage,
{
    fn reply_contract(&self) -> &'static str {
        M::Reply::NAME
    }

    fn call(&self, runtime: Runtime, envelope: Authenticated<Envelope>) -> Reply {
        Box::pin(async move {
            let (principal, context, envelope) = envelope.into_parts();
            let id = envelope.id();
            let message = envelope
                .decode::<M>()
                .map_err(|_| Status::invalid_argument("invalid peer request"))?;
            let reply = runtime
                .invoke(Authenticated::new(principal, context, message))
                .await
                .map_err(runtime_status)?;
            let reply = Envelope::encode(&reply)
                .and_then(|reply| reply.correlated(id, id))
                .map_err(|_| Status::internal("failed to encode peer reply"))?;
            reply
                .validate(limits())
                .map_err(|_| Status::resource_exhausted("peer reply size limit exceeded"))?;
            let envelope = reply
                .to_vec()
                .map_err(|_| Status::internal("failed to encode peer reply"))?;
            Ok(EnvelopeFrame { envelope })
        })
    }
}

pub(super) fn contract(name: &str) -> bool {
    name.len() <= 128 && raddle::SubscriptionName::try_new(name).is_ok()
}

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tonic::Code;
use tonic::transport::Channel;

use super::protocol::peer_client::PeerClient as GeneratedClient;
use super::protocol::{
    CallRequest, Disposition, EnvelopeBatch, EnvelopeFrame, PingRequest, Receipt,
};
use super::{Delivery, MAX_BATCH_MEMBERS, limits};
use crate::{GrpcCall, MAX_MESSAGE_BYTES, RpcFailure};

/// Configuration for one trusted alias. The application owns TLS and peer
/// authentication on the configured channel.
pub struct PeerEndpoint {
    channel: Channel,
    bearer: String,
    #[cfg(feature = "messaging")]
    pub(super) tenant: String,
}

impl PeerEndpoint {
    /// Associates an application-created channel and bearer with the credential's
    /// configured tenant. This binding is checked on MessageBus remote invocation.
    pub fn new(
        channel: Channel,
        bearer: impl Into<String>,
        tenant: &str,
    ) -> Result<Self, PeerError> {
        if tenant.is_empty()
            || tenant.len() > 128
            || !tenant.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(PeerError::Invalid);
        }
        let bearer = bearer.into();
        GrpcCall::new(&bearer, Duration::from_secs(1)).map_err(|_| PeerError::Invalid)?;
        Ok(Self {
            channel,
            bearer,
            #[cfg(feature = "messaging")]
            tenant: tenant.to_owned(),
        })
    }
}

/// A peer configuration, frame, or outcome failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PeerError {
    /// Invalid alias, request, batch size, credential or timeout.
    #[error("invalid peer configuration or message")]
    Invalid,
    /// The authenticated peer returned an unrecognized or inconsistent result.
    /// No custody or commit can be inferred from this failure.
    #[error("peer outcome is uncertain")]
    Indeterminate,
    /// The exact underlying gRPC failure, with its code and trailing metadata.
    #[error(transparent)]
    Rpc(#[from] RpcFailure),
}

/// Confirmed transport over caller-configured channels, with no implicit
/// discovery, connection creation, retry or replay.
#[derive(Clone)]
pub struct PeerClient {
    pub(super) peers: Arc<BTreeMap<String, PeerEndpoint>>,
    duration: Duration,
}

impl PeerClient {
    /// Validates a bounded alias map and a whole-operation timeout.
    pub fn new(
        peers: impl IntoIterator<Item = (String, PeerEndpoint)>,
        duration: Duration,
    ) -> Result<Self, PeerError> {
        if !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&duration) {
            return Err(PeerError::Invalid);
        }
        let mut map = BTreeMap::new();
        for (alias, peer) in peers {
            if map.len() >= 256 || !super::server::contract(&alias) || map.contains_key(&alias) {
                return Err(PeerError::Invalid);
            }
            map.insert(alias, peer);
        }
        if map.is_empty() {
            return Err(PeerError::Invalid);
        }
        Ok(Self {
            peers: Arc::new(map),
            duration,
        })
    }

    /// Checks a configured endpoint's authenticated gRPC service, not its
    /// database readiness or ability to execute a particular handler.
    pub async fn ping(&self, destination: &str) -> Result<(), PeerError> {
        let (mut client, mut call) = self.call_to(destination)?;
        let request = call.request(PingRequest {});
        call.finish(client.ping(request)).await?;
        Ok(())
    }

    /// Sends one native envelope and returns exactly its custody receipt.
    pub async fn send(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<Delivery, PeerError> {
        let (mut client, mut call) = self.call_to(destination)?;
        let request = call.request(encode(envelope)?);
        let reply = call.finish(client.send(request)).await?;
        receipt(reply.into_inner())
    }

    /// Sends a finite batch and returns results in member order. A lost reply
    /// leaves all unconfirmed members eligible for retry with the same identity.
    pub async fn send_batch(
        &self,
        destination: &str,
        envelopes: &[Envelope],
    ) -> Result<Vec<Delivery>, PeerError> {
        if !(1..=MAX_BATCH_MEMBERS).contains(&envelopes.len()) {
            return Err(PeerError::Invalid);
        }
        let (mut client, mut call) = self.call_to(destination)?;
        let mut batch = EnvelopeBatch {
            members: Vec::with_capacity(envelopes.len()),
        };
        for envelope in envelopes {
            batch.members.push(encode(envelope)?);
            if batch.encoded_len() > MAX_MESSAGE_BYTES {
                return Err(PeerError::Invalid);
            }
        }
        let request = call.request(batch);
        let reply = call.finish(client.send_batch(request)).await?.into_inner();
        if reply.members.len() != envelopes.len() {
            return Err(PeerError::Indeterminate);
        }
        reply.members.into_iter().map(receipt).collect()
    }

    /// Invokes a peer's allowlisted inline handler and checks the returned
    /// causal identity and contract before releasing the reply to the caller.
    pub async fn invoke(
        &self,
        destination: &str,
        envelope: &Envelope,
        reply_contract: &str,
    ) -> Result<Envelope, PeerError> {
        if !super::server::contract(reply_contract) {
            return Err(PeerError::Invalid);
        }
        let (mut client, mut call) = self.call_to(destination)?;
        let request = call.request(CallRequest {
            message: Some(encode(envelope)?),
            reply_contract: reply_contract.into(),
        });
        let reply = call.finish(client.call(request)).await?.into_inner();
        let reply = Envelope::from_slice(&reply.envelope, limits())
            .map_err(|_| PeerError::Indeterminate)?;
        if reply.correlation_id() != Some(envelope.id())
            || reply.causation_id() != Some(envelope.id())
            || reply.contract() != reply_contract
        {
            return Err(PeerError::Indeterminate);
        }
        Ok(reply)
    }

    fn call_to(
        &self,
        destination: &str,
    ) -> Result<(GeneratedClient<Channel>, GrpcCall), PeerError> {
        let peer = self.peers.get(destination).ok_or(PeerError::Invalid)?;
        let client = GeneratedClient::new(peer.channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let call = GrpcCall::new(&peer.bearer, self.duration).map_err(|_| PeerError::Invalid)?;
        Ok((client, call))
    }
}

impl Transport for PeerClient {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        match self.send(destination, envelope).await {
            Ok(Delivery::Accepted) => Ok(()),
            Ok(Delivery::Rejected) | Err(PeerError::Invalid) => Err(TransportError::Rejected),
            Err(PeerError::Rpc(error))
                if matches!(
                    error.status().code(),
                    Code::Unauthenticated
                        | Code::PermissionDenied
                        | Code::InvalidArgument
                        | Code::Unimplemented
                ) =>
            {
                Err(TransportError::Rejected)
            }
            _ => Err(TransportError::Transient),
        }
    }
}

fn encode(envelope: &Envelope) -> Result<EnvelopeFrame, PeerError> {
    envelope
        .validate(limits())
        .map_err(|_| PeerError::Invalid)?;
    let envelope = envelope.to_vec().map_err(|_| PeerError::Invalid)?;
    Ok(EnvelopeFrame { envelope })
}

fn receipt(receipt: Receipt) -> Result<Delivery, PeerError> {
    match Disposition::try_from(receipt.disposition) {
        Ok(Disposition::Accepted) => Ok(Delivery::Accepted),
        Ok(Disposition::Retry) => Ok(Delivery::Retry),
        Ok(Disposition::Rejected) => Ok(Delivery::Rejected),
        _ => Err(PeerError::Indeterminate),
    }
}

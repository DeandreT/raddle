use chrono::Utc;
use raddle::transport::TransportError;
use raddle::wire::Envelope;
use raddle_messaging::{
    BoxFuture, BusError, MessageBus, MessageContext, RemoteInvoker, TrustedOrigin,
};
use tonic::Code;

use super::{Delivery, PeerClient, PeerConsumer, PeerError};
use crate::Authenticated;

/// Receives gRPC peer messages through the actual MessageBus route and custody
/// path. Durability is a property of the configured destination.
pub struct BusPeerConsumer {
    bus: MessageBus,
}

impl BusPeerConsumer {
    /// Uses ordinary bus ingress with an explicit trusted origin derived from the
    /// verified peer principal; caller-controlled envelope headers remain data.
    pub fn new(bus: MessageBus) -> Self {
        Self { bus }
    }
}

impl PeerConsumer for BusPeerConsumer {
    async fn accept(&self, message: Authenticated<Envelope>) -> Delivery {
        let (principal, _, envelope) = message.into_parts();
        let Ok(origin) =
            TrustedOrigin::authenticated(principal.tenant(), principal.subject(), None)
        else {
            return Delivery::Rejected;
        };
        match self
            .bus
            .dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
            .await
        {
            Ok(()) => Delivery::Accepted,
            Err(
                BusError::NoRoute
                | BusError::Invalid(_)
                | BusError::Wire(_)
                | BusError::Routing(_)
                | BusError::Storage(
                    raddle_postgres::Error::IdentityConflict
                    | raddle_postgres::Error::Invalid(_)
                    | raddle_postgres::Error::Wire(_),
                )
                | BusError::Transport(TransportError::Rejected),
            ) => Delivery::Rejected,
            Err(_) => Delivery::Retry,
        }
    }
}

impl RemoteInvoker for PeerClient {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        Box::pin(async move {
            let peer = self
                .peers
                .get(destination)
                .ok_or(BusError::RemoteDisabled)?;
            if peer.tenant != context.origin().tenant() {
                return Err(BusError::Transport(TransportError::Rejected));
            }
            self.invoke(destination, context.envelope(), reply_contract)
                .await
                .map_err(|error| match error {
                    PeerError::Invalid => BusError::Transport(TransportError::Rejected),
                    PeerError::Rpc(status) => match status.status().code() {
                        Code::InvalidArgument | Code::NotFound | Code::FailedPrecondition => {
                            BusError::RemoteFailure
                        }
                        Code::PermissionDenied | Code::Unauthenticated | Code::Unimplemented => {
                            BusError::Transport(TransportError::Rejected)
                        }
                        _ => BusError::Transport(TransportError::Transient),
                    },
                    _ => BusError::Transport(TransportError::Transient),
                })
        })
    }
}

use chrono::Utc;
use prost::Message;
use raddle::wire::{Envelope, EnvelopeMetadata, WireMessage};
use raddle_messaging::scoped::{Failure, ScopedHandler};
use raddle_messaging::{MessageBus, MessageContext, ScopedRegistration, TrustedOrigin};
use tonic::{Response, Status};

use crate::logical::LogicalCall;
use crate::server::deadline_status;
use crate::typed::{authenticated, bounded_message};
use crate::{Rejection, TypedGrpc};

impl TypedGrpc {
    /// Invokes the bus's registered scoped handler for a unary protobuf request.
    /// The application maps its protobuf schema to the registered business
    /// contract. Business transactions, outbox and disposal belong to the
    /// scoped handler and host; the gRPC shim opens no transaction itself.
    ///
    /// An independently failed post-commit phase leaves the successful reply
    /// intact and adds `raddle-post-commit: incomplete` response metadata.
    /// An adapter-managed logical key is refused before mapping or dispatch:
    /// the host can finish commit and flush after the RPC has disappeared.
    pub async fn scoped_unary<P, M, H>(
        &self,
        request: tonic::Request<P>,
        bus: &MessageBus,
        registration: &ScopedRegistration<M, H>,
        decode: impl FnOnce(P) -> Result<M, Rejection>,
    ) -> Result<Response<H::Reply>, Status>
    where
        P: Message,
        M: WireMessage,
        H: ScopedHandler<M>,
        H::Reply: Message,
    {
        if let Some(call) = request.extensions().get::<LogicalCall>() {
            call.refused_before_dispatch();
            return Err(Status::failed_precondition(
                "logical RPC keys are not supported for scoped execution",
            ));
        }
        let (principal, rpc, protobuf) = authenticated(request)?.into_parts();
        let domain = decode(protobuf).map_err(Rejection::into_status)?;
        let origin = TrustedOrigin::authenticated(principal.tenant(), principal.subject(), None)
            .map_err(|_| Status::internal("invalid verified origin"))?;
        let now = Utc::now();
        let metadata = EnvelopeMetadata {
            id: uuid::Uuid::new_v4(),
            contract: M::NAME.to_owned(),
            version: M::VERSION,
            created_at: now,
            correlation_id: rpc.correlation_id(),
            causation_id: None,
            headers: Default::default(),
        };
        let payload = serde_json::to_value(domain)
            .map_err(|_| Status::invalid_argument("invalid scoped RPC request"))?;
        let envelope = Envelope::from_parts(metadata, payload, Default::default())
            .map_err(|_| Status::invalid_argument("invalid scoped RPC request"))?;
        let context = MessageContext::new(origin, envelope, now);
        let committed = bus
            .invoke_scoped(registration, context)
            .await
            .map_err(|error| {
                match error {
                    Failure::Handler(error) => self.errors.domain(&error, &principal, &rpc),
                    Failure::Cancelled => Status::cancelled("scoped RPC cancelled"),
                    Failure::TimedOut => deadline_status(),
                    Failure::Wire(_) => Status::invalid_argument("invalid scoped RPC request"),
                    Failure::Closed => Status::unavailable("scoped execution unavailable"),
                    // A failed database operation can include commit uncertainty.
                    Failure::Database(_) | Failure::UncertainDatabase(_) => {
                        Status::unknown("scoped database outcome uncertain")
                    }
                    _ => Status::internal("scoped execution failed"),
                }
            })?;
        let mut reply = Response::new(bounded_message(committed.reply)?);
        if committed.post_commit.is_err() {
            reply.metadata_mut().insert(
                "raddle-post-commit",
                tonic::metadata::MetadataValue::from_static("incomplete"),
            );
        }
        Ok(reply)
    }
}

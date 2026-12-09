use std::sync::Arc;

use prost::Message;
use raddle::Request;
use tonic::{Response, Status};

use crate::{Authenticated, Principal, Rejection, RpcContext, TypedGrpc};

/// Middleware attached to one application-generated unary method.
///
/// Hooks use the same cancellation and deadline as the RPC. They do not
/// authorize tenant selection or roll back application effects.
#[tonic::async_trait]
pub trait UnaryMiddleware<M>: Send + Sync + 'static
where
    M: Message + Request,
    M::Reply: Message,
{
    /// Runs after authentication, method permission and input validation, but
    /// before the registered handler. A rejection skips the handler.
    async fn before(&self, _request: &Authenticated<M>) -> Result<(), Rejection> {
        Ok(())
    }

    /// Runs only after the handler produced a successful, size-checked reply.
    /// The reply is still inside the RPC and may not reach the client.
    async fn after(&self, _reply: &M::Reply, _principal: &Principal, _context: &RpcContext) {}

    /// Releases resources owned by this middleware after `before` has started,
    /// including on refusal, handler error, deadline, or dropped call future.
    /// Runs once, synchronously; keep it nonblocking. It does not run when
    /// authentication, authorization, or validation refuses the call.
    fn finally(&self, _principal: &Principal, _context: &RpcContext) {}
}

type Validator<M> =
    dyn Fn(&M, &Principal, &RpcContext) -> Result<(), Rejection> + Send + Sync + 'static;

struct UnaryCleanup<'a, M>
where
    M: Message + Request,
    M::Reply: Message,
{
    middleware: &'a dyn UnaryMiddleware<M>,
    principal: &'a Principal,
    context: &'a RpcContext,
}

impl<M> Drop for UnaryCleanup<'_, M>
where
    M: Message + Request,
    M::Reply: Message,
{
    fn drop(&mut self) {
        self.middleware.finally(self.principal, self.context);
    }
}

/// One explicitly configured unary bridge. Store it on the application service
/// and call [`Self::invoke`] from the matching generated Tonic method.
///
/// It does not install middleware on other RPCs or on the underlying runtime.
pub struct UnaryMethod<M>
where
    M: Message + Request,
    M::Reply: Message,
{
    grpc: TypedGrpc,
    middleware: Arc<dyn UnaryMiddleware<M>>,
    validator: Option<Arc<Validator<M>>>,
}

impl<M> Clone for UnaryMethod<M>
where
    M: Message + Request,
    M::Reply: Message,
{
    fn clone(&self) -> Self {
        Self {
            grpc: self.grpc.clone(),
            middleware: Arc::clone(&self.middleware),
            validator: self.validator.clone(),
        }
    }
}

impl TypedGrpc {
    /// Configures unary middleware for one application method. Mount the
    /// generated service through the ordinary method allowlist.
    pub fn unary_method<M>(&self, middleware: impl UnaryMiddleware<M>) -> UnaryMethod<M>
    where
        M: Message + Request,
        M::Reply: Message,
    {
        UnaryMethod {
            grpc: self.clone(),
            middleware: Arc::new(middleware),
            validator: None,
        }
    }
}

impl<M> UnaryMethod<M>
where
    M: Message + Request,
    M::Reply: Message,
{
    /// Configures a side-effect-free validator that runs before middleware.
    /// A rejection also preserves the existing pre-dispatch claim semantics.
    pub fn with_validation(
        mut self,
        validator: impl Fn(&M, &Principal, &RpcContext) -> Result<(), Rejection> + Send + Sync + 'static,
    ) -> Self {
        self.validator = Some(Arc::new(validator));
        self
    }

    /// Runs the configured unary phases using the verified request from
    /// [`TypedGrpc::service`]. The ordinary runtime still owns handler admission.
    pub async fn invoke(&self, request: tonic::Request<M>) -> Result<Response<M::Reply>, Status> {
        if let Some(validator) = &self.validator {
            self.grpc.validate(&request, |body, principal, context| {
                validator(body, principal, context)
            })?;
        }
        // `before` may perform application work. Enter the conservative
        // dispatch boundary before running it, even if it later rejects.
        let request = crate::typed::authenticated(request)?;
        let principal = request.principal().clone();
        let context = request.context().clone();
        let _cleanup = UnaryCleanup {
            middleware: self.middleware.as_ref(),
            principal: &principal,
            context: &context,
        };
        self.middleware
            .before(&request)
            .await
            .map_err(Rejection::into_status)?;
        let reply = self
            .grpc
            .invoke_unary(request, &principal, &context)
            .await?;
        self.middleware.after(&reply, &principal, &context).await;
        Ok(Response::new(reply))
    }
}

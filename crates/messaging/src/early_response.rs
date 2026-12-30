use std::any::Any;
use std::convert::Infallible;
use std::ops::ControlFlow;
use std::sync::Arc;

use raddle::Request;

use crate::{BoxFuture, CommandCompleted};

/// The optional business result expected by an opted-in request producer.
///
/// For a wire request, implement this on the application's named reply
/// wrapper containing `Option<Response>`. `None` means no matching value.
/// Use `Infallible` for a command that expects no business response.
pub trait EarlyReply: Sized {
    /// Exact Rust type accepted from a stopped check.
    type Response: Send + 'static;

    /// Preserve absence without manufacturing a business value.
    fn from_response(response: Option<Self::Response>) -> Self;
}

impl<R: Send + 'static> EarlyReply for Option<R> {
    type Response = R;

    fn from_response(response: Option<R>) -> Self {
        response
    }
}

impl EarlyReply for CommandCompleted {
    type Response = Infallible;

    fn from_response(_: Option<Infallible>) -> Self {
        Self
    }
}

/// An owned, single-attempt response. It grants no publication permission.
pub struct EarlyResponse(Box<dyn Any + Send>);

impl EarlyResponse {
    /// Stop before the business handler, even if the caller did not ask
    /// for this value. The registered reply determines the expectation.
    pub fn stop<M>(value: impl Send + 'static) -> ControlFlow<Self, M> {
        ControlFlow::Break(Self(Box::new(value)))
    }

    fn finish<R: EarlyReply>(self) -> R {
        let value = match self.0.downcast::<R::Response>() {
            Ok(value) => Some(*value),
            Err(_) => {
                tracing::debug!("discarded unrequested or mismatched inline response");
                None
            }
        };
        R::from_response(value)
    }
}

/// Compose one producer for [`raddle::RuntimeBuilder::handle`]. The runtime
/// selects and admits it before the check runs. `Continue(message)` invokes
/// the business handler normally; [`EarlyResponse::stop`] returns directly.
/// Errors from either stage follow the ordinary request policy. Each retry
/// creates a fresh future; dropping it also drops any pending response.
pub fn with_early_response<M, Check, Checked, Handle, Handled>(
    check: Check,
    handle: Handle,
) -> impl Fn(M) -> BoxFuture<'static, Result<M::Reply, M::Error>> + Send + Sync + 'static
where
    M: Request,
    M::Reply: EarlyReply,
    Check: Fn(M) -> Checked + Send + Sync + 'static,
    Checked: Future<Output = Result<ControlFlow<EarlyResponse, M>, M::Error>> + Send + 'static,
    Handle: Fn(M) -> Handled + Send + Sync + 'static,
    Handled: Future<Output = Result<M::Reply, M::Error>> + Send + 'static,
{
    let stages = Arc::new((check, handle));
    move |message| -> BoxFuture<'static, Result<M::Reply, M::Error>> {
        let stages = stages.clone();
        Box::pin(async move {
            let (check, handle) = &*stages;
            match check(message).await? {
                ControlFlow::Break(response) => Ok(response.finish()),
                ControlFlow::Continue(message) => handle(message).await,
            }
        })
    }
}

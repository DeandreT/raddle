use std::any::type_name;
use std::error::Error;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::stream::{self, Stream, StreamExt};
use raddle::wire::WireMessage;
use raddle_postgres::Scope;
use uuid::Uuid;

use super::{GroupCommit, OrderedRegistration, child};
use crate::composition::{Chain, CompositionFailure, Group, Project};
use crate::effects::HandlerOutput;
use crate::scoped::{CommitReceipt, Completion, Failure, HandleFuture, ScopedHandler};
use crate::{BoxFuture, BusError, MessageBus, MessageContext};

/// One selected response with its endpoint alias and confirmed root outcome.
#[derive(Debug)]
pub struct Selected<R> {
    /// Frozen receiving alias, independent of the group ID.
    pub endpoint: String,
    /// Group identity, outgoing jobs and post-commit outcome.
    pub commit: GroupCommit,
    /// The projected value or caller-owned source.
    pub reply: R,
}

/// Selection failures precede admission. Execution failures retain the root cause.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SelectionError<E: Error + 'static> {
    /// No declared projection has this exact type and kind.
    #[error("{contract} has no {kind} producer for {requested}")]
    Missing {
        /// Input wire contract.
        contract: &'static str,
        /// Reply or stream.
        kind: &'static str,
        /// Diagnostic Rust type name.
        requested: &'static str,
    },
    /// Multiple groups advertised the requested output.
    #[error("{contract} has several {kind} producers for {requested}: {groups:?}")]
    Ambiguous {
        /// Input wire contract.
        contract: &'static str,
        /// Reply or stream.
        kind: &'static str,
        /// Diagnostic Rust type name.
        requested: &'static str,
        /// Matching stable group IDs in declaration order.
        groups: Vec<String>,
    },
    /// The selected root did not report a confirmed commit.
    #[error("selected group {group} failed: {cause}")]
    Execution {
        /// Selected group ID.
        group: String,
        /// Child identity for reconciliation.
        envelope_id: Uuid,
        /// Original typed failure, including uncertain completion.
        #[source]
        cause: Failure<CompositionFailure<E>>,
    },
}

// Project before staging/commit, under the runner's panic and cancellation
// boundary. Delegate the entire lifecycle to the same single-group selection.
struct Projected<H, A, R> {
    handler: Arc<H>,
    project: Project<A, R>,
}

impl<M, H, A, R> ScopedHandler<M> for Projected<H, A, R>
where
    M: WireMessage,
    H: ScopedHandler<M, Reply = A>,
    A: Send + 'static,
    R: Send + 'static,
{
    type Resources = H::Resources;
    type Reply = (R, MessageContext);
    type Error = H::Error;

    fn create<'a>(
        &'a self,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Self::Resources, Self::Error>> {
        self.handler.create(scope, context)
    }

    fn handle<'a>(
        &'a self,
        message: &'a M,
        resources: &'a mut Self::Resources,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, Self::Reply, Self::Resources, Self::Error> {
        Box::pin(async move {
            let output = self
                .handler
                .handle(message, resources, scope, context)
                .await?;
            let Some(reply) = (self.project)(output.reply) else {
                unreachable!("frozen projection and selected group must refer to the same leaf")
            };
            Ok(HandlerOutput {
                reply: (reply, context.clone()),
                effects: output.effects,
            })
        })
    }

    fn on_exception<'a>(
        &'a self,
        error: &'a Failure<Self::Error>,
        resources: &'a mut Self::Resources,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, ()> {
        self.handler.on_exception(error, resources, context)
    }

    fn after_commit<'a>(
        &'a self,
        resources: &'a mut Self::Resources,
        receipt: &'a CommitReceipt,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        self.handler.after_commit(resources, receipt, context)
    }

    fn finally<'a>(
        &'a self,
        completion: Completion,
        resources: &'a mut Self::Resources,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        self.handler.finally(completion, resources, context)
    }

    fn dispose<'a>(
        &'a self,
        resources: Self::Resources,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        self.handler.dispose(resources, context)
    }
}

impl MessageBus {
    /// Select exactly one declared reply before starting any root.
    pub async fn invoke_for_scoped<R: Send + 'static, M: WireMessage, C: Chain<M>>(
        &self,
        plan: &OrderedRegistration<M, C>,
        context: MessageContext,
    ) -> Result<Selected<R>, SelectionError<C::Error>> {
        self.select_scoped(plan, context, "reply", type_name::<R>(), |value, _| value)
            .await
    }

    /// Open one selected stream. Awaiting setup joins its SQL root; the caller
    /// then pulls items without retaining a database transaction or queue slot.
    pub async fn stream_for_scoped<T: Send + 'static, M: WireMessage, C: Chain<M>>(
        &self,
        plan: &OrderedRegistration<M, C>,
        context: MessageContext,
    ) -> Result<Selected<ScopedStream<T>>, SelectionError<C::Error>> {
        self.select_scoped(plan, context, "stream", type_name::<T>(), Source::<T>::open)
            .await
    }

    async fn select_scoped<M: WireMessage, C: Chain<M>, P: Send + 'static, R>(
        &self,
        plan: &OrderedRegistration<M, C>,
        context: MessageContext,
        kind: &'static str,
        requested: &'static str,
        finish: impl FnOnce(P, MessageContext) -> R,
    ) -> Result<Selected<R>, SelectionError<C::Error>> {
        let candidates: Vec<_> = plan
            .entries
            .iter()
            .filter_map(|entry| {
                let project = entry.handler.selected_projector::<M, P>()?;
                Some((entry, project))
            })
            .collect();
        let (entry, project) = match candidates.as_slice() {
            [] => {
                return Err(SelectionError::Missing {
                    contract: M::NAME,
                    kind,
                    requested,
                });
            }
            [(entry, project)] => (*entry, project.clone()),
            _ => {
                return Err(SelectionError::Ambiguous {
                    contract: M::NAME,
                    kind,
                    requested,
                    groups: candidates.iter().map(|(e, _)| e.group.clone()).collect(),
                });
            }
        };
        let envelope_id = Uuid::new_v4();
        let failed = |cause| SelectionError::Execution {
            group: entry.group.clone(),
            envelope_id,
            cause,
        };
        if context.cancellation().is_cancelled() {
            return Err(failed(Failure::Cancelled));
        }
        let input = child(&context, envelope_id).map_err(|e| failed(Failure::Wire(e)))?;
        let handler = Arc::new(Projected {
            handler: entry.handler.clone(),
            project,
        });
        let result = self
            .execute_root::<M, _>(
                handler,
                input,
                plan.store.clone(),
                plan.flush.clone(),
                true,
                entry.timeout,
            )
            .await
            .map_err(failed)?;
        let (value, execution) = result.reply;
        Ok(Selected {
            endpoint: entry.endpoint.clone(),
            commit: GroupCommit {
                group: entry.group.clone(),
                envelope_id,
                receipt: result.receipt,
                post_commit: result.post_commit,
            },
            reply: finish(value, execution),
        })
    }
}

/// Terminal error after the setup transaction committed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StreamFailure {
    /// Cooperative cancellation before the next item.
    #[error("scoped stream cancelled")]
    Cancelled,
    /// The original source error, available for downcasting.
    #[error("scoped stream source failed: {0}")]
    Source(#[source] Box<dyn Error + Send + Sync>),
}

type Items<T> = Pin<Box<dyn Stream<Item = Result<T, StreamFailure>> + Send>>;

// This private output type keeps item T distinct from an ordinary reply T.
struct Source<T>(Items<T>);

impl<H> Group<H> {
    /// Advertise an owned, fallible stream of exactly `T`. The source cannot
    /// borrow the handler transaction or its disposed attempt resources.
    pub fn project_stream<M: 'static, T: Send + 'static, S>(
        self,
        project: impl Fn(H::Reply) -> S + Send + Sync + 'static,
    ) -> Result<Self, BusError>
    where
        H: ScopedHandler<M>,
        S: Stream<Item = Result<T, H::Error>> + Send + 'static,
    {
        self.project_reply::<M, Source<T>>(move |reply| {
            Source(Box::pin(project(reply).map(|item| {
                item.map_err(|error| StreamFailure::Source(Box::new(error)))
            })))
        })
    }
}

struct Open<T> {
    source: Source<T>,
    context: MessageContext,
}

impl<T> Drop for Open<T> {
    fn drop(&mut self) {
        self.context.cancellation().cancel();
    }
}

impl<T: Send + 'static> Source<T> {
    fn open(self, context: MessageContext) -> ScopedStream<T> {
        let items = stream::unfold(
            Some(Open {
                source: self,
                context,
            }),
            |state| async move {
                let mut open = state?;
                let item = tokio::select! {
                    biased;
                    () = open.context.cancellation().cancelled() => Err(StreamFailure::Cancelled),
                    next = open.source.0.next() => next?,
                };
                let keep = item.is_ok().then_some(open);
                Some((item, keep))
            },
        );
        ScopedStream(Box::pin(items.fuse()))
    }
}

/// Caller-polled items. Completion, drop, cancellation or the first error
/// releases the source and execution context. No producer task is spawned.
pub struct ScopedStream<T>(Items<T>);

impl<T> std::fmt::Debug for ScopedStream<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedStream").finish_non_exhaustive()
    }
}

impl<T> Stream for ScopedStream<T> {
    type Item = Result<T, StreamFailure>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.as_mut().poll_next(cx)
    }
}

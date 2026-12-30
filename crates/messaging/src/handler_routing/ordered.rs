mod selection;
pub use selection::{ScopedStream, Selected, SelectionError, StreamFailure};

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use raddle::wire::{Envelope, EnvelopeLimits, WireError, WireMessage};
use raddle_postgres::Store;
use uuid::Uuid;

use super::{Chain, Composed, CompositionFailure, DispatchRegistration, HandlerSet};
use crate::scoped::{CommitReceipt, Failure, Flush, PostCommitError};
use crate::{BusBuilder, BusError, MessageBus, MessageContext};

struct Entry<C> {
    group: String,
    endpoint: String,
    handler: Arc<Composed<C>>,
    timeout: Option<Duration>,
}

/// Existing receiving ownership paired with the immutable inline plan.
pub type OrderedDispatch<M, C> = (DispatchRegistration<M, C>, OrderedRegistration<M, C>);

/// Frozen inline selections in declaration order, independent of queue ordering.
pub struct OrderedRegistration<M, C: Chain<M>> {
    entries: Vec<Entry<C>>,
    store: Store,
    flush: Arc<dyn Flush>,
    marker: PhantomData<fn(M)>,
}

impl<M, C: Chain<M>> OrderedRegistration<M, C> {
    /// Group IDs and selected endpoint aliases, including sticky assignments.
    pub fn selections(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|entry| (entry.group.as_str(), entry.endpoint.as_str()))
    }
}

impl<M: WireMessage + Send + Sync + 'static, C: Chain<M>> HandlerSet<M, C> {
    /// Register normal queued delivery and an additional inline invocation plan.
    /// The queue behavior and classic global registration retain their configured
    /// semantics. Inline invocation includes every declared group, even sticky
    /// groups, and excludes unrelated endpoint-only overrides.
    pub fn register_ordered(
        self,
        builder: &mut BusBuilder,
        default: &str,
        store: Store,
        flush: Arc<dyn Flush>,
    ) -> Result<OrderedDispatch<M, C>, BusError> {
        let mut ids = Vec::new();
        self.chain.identities(&mut ids);
        let entries = ids
            .into_iter()
            .map(|group| {
                let endpoint = self.endpoint_for(&group, default).to_owned();
                Entry {
                    timeout: self.options.get(&endpoint).and_then(|o| o.timeout),
                    endpoint,
                    handler: Arc::new(Composed::new(self.chain.clone(), vec![group.clone()])),
                    group,
                }
            })
            .collect();
        let dispatch = self.register(builder, default, store.clone(), flush.clone())?;
        Ok((
            dispatch,
            OrderedRegistration {
                entries,
                store,
                flush,
                marker: PhantomData,
            },
        ))
    }
}

/// One confirmed root. A post-commit error does not undo its effects.
#[derive(Debug)]
pub struct GroupCommit {
    /// Stable declared group ID.
    pub group: String,
    /// Identity of this invocation's child envelope.
    pub envelope_id: Uuid,
    /// Jobs committed with this group's business writes.
    pub receipt: CommitReceipt,
    /// Independent flush, callback and cleanup outcome.
    pub post_commit: Result<(), PostCommitError>,
}

/// The confirmed prefix and the first root without a confirmed commit.
/// Reconcile an uncertain database outcome before considering any retry.
#[derive(Debug, thiserror::Error)]
#[error("invoking {contract} failed at group {group}: {cause}; committed: {:?}; unstarted: {unstarted:?}",
    .committed.iter().map(|commit| commit.group.as_str()).collect::<Vec<_>>())]
pub struct InvokeAllError<E: std::error::Error + 'static> {
    /// Native message contract.
    pub contract: &'static str,
    /// Earlier confirmed commits in declaration order.
    pub committed: Vec<GroupCommit>,
    /// Group where invocation stopped.
    pub group: String,
    /// Attempt identity, including for an uncertain commit.
    pub envelope_id: Uuid,
    /// Original scoped failure with the concrete member error tree.
    #[source]
    pub cause: Failure<CompositionFailure<E>>,
    /// Remaining groups whose resources were never constructed.
    pub unstarted: Vec<String>,
}

fn child(context: &MessageContext, id: Uuid) -> Result<MessageContext, WireError> {
    let parent = context.envelope();
    parent.require_legacy_dispatch()?;
    let mut metadata = parent.metadata();
    metadata.id = id;
    metadata.causation_id = Some(parent.id());
    metadata.correlation_id = Some(context.correlation_id());
    let envelope = Envelope::from_parts(
        metadata,
        parent.plaintext_payload()?.clone(),
        EnvelopeLimits::default(),
    )?;
    Ok(context.clone().with_envelope(envelope))
}

impl MessageBus {
    /// Invoke each declared group inline on the managed execution queue, with a
    /// fresh transaction and deadline per group. Discard replies and retain all
    /// commit receipts. Join cleanup before advancing; never replay a prefix.
    pub async fn invoke_all_scoped<M, C>(
        &self,
        plan: &OrderedRegistration<M, C>,
        context: MessageContext,
    ) -> Result<Vec<GroupCommit>, InvokeAllError<C::Error>>
    where
        M: WireMessage + Send + Sync + 'static,
        C: Chain<M>,
    {
        let mut committed = Vec::with_capacity(plan.entries.len());
        for (index, entry) in plan.entries.iter().enumerate() {
            let envelope_id = Uuid::new_v4();
            let outcome = if context.cancellation().is_cancelled() {
                Err(Failure::Cancelled)
            } else {
                match child(&context, envelope_id) {
                    Ok(child) => {
                        self.execute_root::<M, _>(
                            entry.handler.clone(),
                            child,
                            plan.store.clone(),
                            plan.flush.clone(),
                            true,
                            entry.timeout,
                        )
                        .await
                    }
                    Err(error) => Err(Failure::Wire(error)),
                }
            };
            match outcome {
                Ok(root) => committed.push(GroupCommit {
                    group: entry.group.clone(),
                    envelope_id,
                    receipt: root.receipt,
                    post_commit: root.post_commit,
                }),
                Err(cause) => {
                    return Err(InvokeAllError {
                        contract: M::NAME,
                        committed,
                        group: entry.group.clone(),
                        envelope_id,
                        cause,
                        unstarted: plan.entries[index + 1..]
                            .iter()
                            .map(|e| e.group.clone())
                            .collect(),
                    });
                }
            }
        }
        Ok(committed)
    }
}

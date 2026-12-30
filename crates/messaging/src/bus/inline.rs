use std::any::TypeId;
use std::collections::btree_map::Entry;
use std::hash::{DefaultHasher, Hash, Hasher};

use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request};
use raddle_policies::{DriverError, PolicySet, ReplaySafety};

use super::{BusBuilder, BusError, InvokeError, MessageBus};

impl BusBuilder {
    /// Enables caller-owned immediate and cooldown retry for an existing local
    /// request handler. Every repeat uses the original validated message and
    /// stays under the original invocation deadline. Queue-only actions keep the
    /// typed error; this registration never affects remote or buffered delivery.
    ///
    /// The caller must explicitly authorize repeat effects. `Transactional`
    /// means the handler itself rolls back before returning a failed attempt.
    pub fn local_invoke_policy<M: Request + WireMessage>(
        &mut self,
        policies: PolicySet,
        replay: ReplaySafety,
    ) -> Result<(), BusError> {
        if !self.runtime.has_request::<M>() {
            return Err(BusError::Invalid("no registered local request handler"));
        }
        if !matches!(
            replay,
            ReplaySafety::Idempotent | ReplaySafety::Transactional
        ) {
            return Err(BusError::Invalid(
                "local invocation retry requires replay authorization",
            ));
        }
        let Entry::Vacant(entry) = self.invocation_policies.entry(TypeId::of::<M>()) else {
            return Err(BusError::Invalid("duplicate local invocation policy"));
        };
        entry.insert((policies, replay));
        Ok(())
    }
}

impl MessageBus {
    pub(super) async fn invoke_local<M: Request + WireMessage>(
        &self,
        mut message: M,
        envelope: &Envelope,
        deadline: tokio::time::Instant,
    ) -> Result<M::Reply, InvokeError<M::Error>> {
        let Some((policies, replay)) = self.0.invocation_policies.get(&TypeId::of::<M>()) else {
            return self
                .0
                .runtime
                .invoke(message)
                .await
                .map_err(InvokeError::Local);
        };
        let mut attempt = 1u64;
        loop {
            // timeout_at polls execution first. A retry waking from cooldown
            // or waiting for runtime admission must not win a deadline tie.
            let result = {
                let mut invocation = std::pin::pin!(self.0.runtime.invoke(message));
                std::future::poll_fn(|cx| {
                    if attempt > 1 && tokio::time::Instant::now() >= deadline {
                        return std::task::Poll::Ready(Err(InvokeError::<M::Error>::TimedOut));
                    }
                    invocation.as_mut().poll(cx).map(Ok)
                })
                .await?
            };
            let error = match result {
                Ok(reply) => return Ok(reply),
                Err(ExecutionError::Handler(error)) => error,
                Err(other) => return Err(InvokeError::Local(other)),
            };
            let mut jitter = DefaultHasher::new();
            (envelope.id(), attempt).hash(&mut jitter);
            let delay = {
                // timeout_at polls execution first, including when a failed
                // handler or a pending repair becomes ready at the deadline.
                let mut recovery = std::pin::pin!(policies.apply_inline_recovery(
                    M::NAME,
                    &error,
                    attempt,
                    jitter.finish(),
                    *replay,
                ));
                std::future::poll_fn(|cx| {
                    if tokio::time::Instant::now() >= deadline {
                        return std::task::Poll::Ready(Err(InvokeError::<M::Error>::TimedOut));
                    }
                    recovery.as_mut().poll(cx).map(Ok)
                })
                .await?
                .map_err(BusError::Policy)?
            };
            let Some(delay) = delay else {
                return Err(InvokeError::Local(ExecutionError::Handler(error)));
            };
            // An indefinitely failing immediate plan must still let the
            // enclosing deadline and caller cancellation be polled.
            if delay.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(delay).await;
            }
            attempt = attempt
                .checked_add(1)
                .ok_or(BusError::Policy(DriverError::Invalid))?;
            message = envelope.decode::<M>().map_err(BusError::from)?;
        }
    }
}

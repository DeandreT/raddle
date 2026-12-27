//! Scoped inbox access controls for caller-owned adapter fixtures.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::mpsc;

use crate::{Checkpoint, CheckpointObservation, checkpoint};

/// Different outcomes at the test adapter's access boundary.
#[derive(Debug, thiserror::Error)]
pub enum InboxAccessError<E> {
    /// The selected identity's inbox is deliberately unavailable.
    #[error("selected inbox access is unavailable")]
    Outage,
    /// The waiting case did not release the operation.
    #[error("inbox observation closed before release")]
    Cancelled,
    /// The actual inbox operation returned an error.
    #[error("inbox operation failed: {0}")]
    Provider(E),
}

/// Reusable gate for storage access under one application-chosen identity.
/// Independent keys use the real storage operation directly.
pub struct InboxControl<K> {
    selected: K,
    available: AtomicBool,
    checkpoint: Checkpoint<K>,
}

/// Creates a controller whose selected key starts available but waits for
/// explicit release at each access. The test supplies the operation deadline.
pub fn inbox_control<K>(
    selected: K,
) -> (InboxControl<K>, mpsc::Receiver<CheckpointObservation<K>>) {
    let (checkpoint, observations) = checkpoint();
    (
        InboxControl {
            selected,
            available: AtomicBool::new(true),
            checkpoint,
        },
        observations,
    )
}

impl<K: Clone + Eq> InboxControl<K> {
    /// Enables or refuses selected accesses. Does not cancel a provider
    /// operation that has already started.
    pub fn set_available(&self, available: bool) {
        self.available.store(available, Ordering::Release);
    }

    /// Runs an actual provider operation through the gate. An outage or a
    /// cancelled observation leaves the selected provider future unpolled.
    pub async fn access<T, E>(
        &self,
        key: &K,
        operation: impl Future<Output = Result<T, E>>,
    ) -> Result<T, InboxAccessError<E>> {
        if *key == self.selected {
            if !self.available.load(Ordering::Acquire) {
                return Err(InboxAccessError::Outage);
            }
            self.checkpoint
                .reach(key.clone())
                .await
                .map_err(|_| InboxAccessError::Cancelled)?;
            if !self.available.load(Ordering::Acquire) {
                return Err(InboxAccessError::Outage);
            }
        }
        operation.await.map_err(InboxAccessError::Provider)
    }
}

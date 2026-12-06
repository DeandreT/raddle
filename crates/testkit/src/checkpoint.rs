use tokio::sync::{mpsc, oneshot};

/// Distinguishes a cancelled fixture from an observed operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("test checkpoint closed before acknowledgement")]
pub struct CheckpointClosed;

/// Places an explicit, observable pause at a test fixture boundary.
///
/// There is no timer, thread, or background task. Drive the returned receiver
/// while the tested operation runs, and apply the test's deadline externally.
/// The channel holds at most one unseen observation.
pub fn checkpoint<T>() -> (Checkpoint<T>, mpsc::Receiver<CheckpointObservation<T>>) {
    let (send, receive) = mpsc::channel(1);
    (Checkpoint { send }, receive)
}

/// The part of a checkpoint installed at an application fixture boundary.
pub struct Checkpoint<T> {
    send: mpsc::Sender<CheckpointObservation<T>>,
}

impl<T> Clone for Checkpoint<T> {
    fn clone(&self) -> Self {
        Self {
            send: self.send.clone(),
        }
    }
}

impl<T> Checkpoint<T> {
    /// Reports a value and waits for the test to explicitly allow continuation.
    /// Dropping the receiver or the pending observation returns an error.
    pub async fn reach(&self, value: T) -> Result<(), CheckpointClosed> {
        let (release, wait) = oneshot::channel();
        self.send
            .send(CheckpointObservation { value, release })
            .await
            .map_err(|_| CheckpointClosed)?;
        wait.await.map_err(|_| CheckpointClosed)
    }
}

/// One observed operation that has not yet been allowed to continue.
pub struct CheckpointObservation<T> {
    value: T,
    release: oneshot::Sender<()>,
}

impl<T> CheckpointObservation<T> {
    /// The value recorded at the boundary.
    pub fn value(&self) -> &T {
        &self.value
    }

    /// Allows the operation to continue unless it has already been cancelled.
    pub fn release(self) -> Result<(), CheckpointClosed> {
        self.release.send(()).map_err(|_| CheckpointClosed)
    }
}

use tokio::sync::watch;

/// Local admission state for one SQS receiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ListenerStatus {
    /// The receiver can poll when it has local capacity.
    Accepting,
    /// The caller paused polling for backpressure.
    TooBusy,
    /// The caller stopped polling; the same receiver can be started again.
    Stopped,
    /// The receiver was dropped and cannot be started again.
    Closed,
}

#[derive(Clone, Copy)]
struct State {
    status: ListenerStatus,
    generation: u64,
}

/// Controls admission without borrowing the receiver or spawning any work.
/// Lifecycle changes never settle deliveries already handed to the caller.
#[derive(Clone)]
pub struct ListenerControl(watch::Sender<State>);

impl ListenerControl {
    pub(crate) fn new() -> Self {
        Self(
            watch::channel(State {
                status: ListenerStatus::Accepting,
                generation: 0,
            })
            .0,
        )
    }

    /// Returns this receiver's current local admission state.
    pub fn status(&self) -> ListenerStatus {
        self.0.borrow().status
    }

    /// Pauses polling for backpressure, including an in-progress long poll.
    pub fn pause(&self) {
        self.set(ListenerStatus::TooBusy);
    }

    /// Stops polling, including an in-progress long poll.
    pub fn stop(&self) {
        self.set(ListenerStatus::Stopped);
    }

    /// Resumes polling unless the receiver was dropped.
    pub fn start(&self) {
        self.set(ListenerStatus::Accepting);
    }

    /// Waits without polling until this receiver is accepting or permanently closed.
    /// Returns `false` if it closed.
    pub async fn wait_until_accepting(&self) -> bool {
        let mut state = self.0.subscribe();
        state
            .wait_for(|state| {
                matches!(
                    state.status,
                    ListenerStatus::Accepting | ListenerStatus::Closed
                )
            })
            .await
            .is_ok_and(|state| state.status == ListenerStatus::Accepting)
    }

    pub(crate) async fn receive<T>(&self, operation: impl Future<Output = T>) -> Option<T> {
        let mut changes = self.0.subscribe();
        let initial = *changes.borrow();
        if initial.status != ListenerStatus::Accepting {
            return None;
        }
        tokio::select! {
            biased;
            _ = changes.wait_for(|state| state.generation != initial.generation) => None,
            result = operation => {
                // A rapid stop/start still invalidates the old request.
                (self.0.borrow().generation == initial.generation).then_some(result)
            }
        }
    }

    pub(crate) fn close(&self) {
        self.set(ListenerStatus::Closed);
    }

    fn set(&self, status: ListenerStatus) {
        self.0.send_if_modified(|state| {
            if state.status == ListenerStatus::Closed || state.status == status {
                return false;
            }
            *state = State {
                status,
                generation: state.generation.wrapping_add(1),
            };
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_start_invalidates_the_old_poll_even_if_accepting_again() {
        let control = ListenerControl::new();
        let old = control.receive(async {
            control.stop();
            control.start();
            42
        });
        assert_eq!(old.await, None);
        assert_eq!(control.status(), ListenerStatus::Accepting);
        assert_eq!(control.receive(async { 42 }).await, Some(42));
        control.close();
        control.start();
        assert!(!control.wait_until_accepting().await);
    }
}

use tokio::sync::watch;

use super::{Slot, Work};

/// The local activity of one native-ack receiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeAckPhase {
    /// The receiver is open and waiting for its caller to drive a batch.
    Idle,
    /// The driver is waiting for a bounded receive to finish.
    Receiving,
    /// The driver is handling deliveries or applying their dispositions.
    Processing,
    /// Its last receive returned an error. The caller may drive another batch.
    ReceiveFailed,
    /// The driver stopped accepting work and is closing its links.
    Retiring,
    /// The receiver is no longer usable locally. See the batch's shutdown
    /// result for whether the broker confirmed retirement.
    Closed,
}

/// Local work known to one native-ack receiver at the last observation.
///
/// This is not broker queue depth, prefetch, or a namespace health check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct NativeAckSnapshot {
    /// The receiver's local activity.
    pub phase: NativeAckPhase,
    /// Live deliveries waiting for a handler lane.
    pub queued: u32,
    /// Live deliveries admitted to a handler lane, including pending callbacks.
    pub handling: u32,
    /// Live deliveries with a handler decision awaiting a broker disposition.
    pub settling: u32,
    /// Maximum deliveries this receiver can acquire in a batch.
    pub batch_limit: u32,
    /// Maximum concurrently admitted handlers.
    pub handler_limit: u32,
}

/// An opt-in observer that does not own the receiver or keep its links open.
#[derive(Clone)]
pub struct NativeAckObserver {
    pub(super) receiver: watch::Receiver<NativeAckSnapshot>,
}

impl NativeAckObserver {
    /// Reads the latest local state without waiting.
    pub fn snapshot(&self) -> NativeAckSnapshot {
        *self.receiver.borrow()
    }

    /// Waits for a newer snapshot, or returns `None` when observation ends.
    /// Intermediate snapshots may be coalesced if the driver advances faster
    /// than the observer can read.
    pub async fn changed(&mut self) -> Option<NativeAckSnapshot> {
        self.receiver.changed().await.ok()?;
        Some(*self.receiver.borrow_and_update())
    }
}

impl NativeAckSnapshot {
    pub(super) fn initial(phase: NativeAckPhase, batch_limit: u32, handler_limit: u32) -> Self {
        Self {
            phase,
            queued: 0,
            handling: 0,
            settling: 0,
            batch_limit,
            handler_limit,
        }
    }
}

pub(super) fn publish_phase(
    sender: Option<&watch::Sender<NativeAckSnapshot>>,
    phase: NativeAckPhase,
) {
    if let Some(sender) = sender {
        publish(sender, phase, (0, 0, 0));
    }
}

fn publish(
    sender: &watch::Sender<NativeAckSnapshot>,
    phase: NativeAckPhase,
    (queued, handling, settling): (u32, u32, u32),
) {
    sender.send_if_modified(|snapshot| {
        let next = NativeAckSnapshot {
            phase,
            queued,
            handling,
            settling,
            ..*snapshot
        };
        if *snapshot == next {
            return false;
        }
        *snapshot = next;
        true
    });
}

/// A dropped batch future takes its links with it, even when the outer
/// receiver and its observers are still live.
pub(super) struct BatchObservation<'a>(pub Option<&'a watch::Sender<NativeAckSnapshot>>);

impl BatchObservation<'_> {
    pub(super) fn phase(&self, phase: NativeAckPhase) {
        publish_phase(self.0, phase);
    }

    pub(super) fn processing(&self, slots: &[Slot]) {
        let Some(sender) = self.0 else {
            return;
        };
        let (mut queued, mut handling, mut settling) = (0, 0, 0);
        for slot in slots {
            match slot.work {
                Work::Queued(_) => queued += 1,
                Work::Active(_) => handling += 1,
                Work::Ready(_) | Work::RetryScheduled(_) => settling += 1,
                Work::Finished(_) => {}
            }
        }
        publish(
            sender,
            NativeAckPhase::Processing,
            (queued, handling, settling),
        );
    }

    pub(super) fn finish(mut self, phase: NativeAckPhase) {
        publish_phase(self.0.take(), phase);
    }
}

impl Drop for BatchObservation<'_> {
    fn drop(&mut self) {
        self.phase(NativeAckPhase::Closed);
    }
}

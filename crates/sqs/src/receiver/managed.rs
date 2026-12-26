use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use tokio::sync::watch;

use super::{Disposition, Receiver};

/// Admission state of one managed SQS receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerStatus {
    /// Registered but not yet running.
    Starting,
    /// New polls and dispatches are allowed.
    Accepting,
    /// Admission withdrawn; an earlier operation may still be finishing.
    TooBusy,
    /// Host service exited.
    Stopped,
}

/// Observations from the polling task, independent of queue depth.
#[derive(Clone, Copy, Debug)]
pub struct ListenerSnapshot {
    /// Current admission state.
    pub status: ListenerStatus,
    /// A poll or an admitted handler and its settlement are outstanding.
    pub in_flight: bool,
    /// Last successful receive response, including an empty long poll.
    pub last_activity: Option<DateTime<Utc>>,
    /// Last nonempty receive, including a receipt fenced before dispatch.
    pub last_delivery: Option<DateTime<Utc>>,
    generation: u64,
}

/// Control for a single Host-owned listener. Clones operate on the same task.
#[derive(Clone)]
pub struct ListenerControl(watch::Sender<ListenerSnapshot>);

impl ListenerControl {
    /// Current receiver observations.
    pub fn snapshot(&self) -> ListenerSnapshot {
        *self.0.borrow()
    }

    /// Withdraw admission immediately. Already admitted handlers retain custody.
    pub fn stop(&self) {
        self.0.send_modify(|s| {
            if s.status == ListenerStatus::Accepting {
                s.status = ListenerStatus::TooBusy;
                s.generation = s.generation.wrapping_add(1);
            }
        });
    }

    /// Wait for the current pause to become idle. Timeout never cancels a handler.
    /// Returns false on timeout, restart, shutdown or if not paused.
    pub async fn handback(&self, budget: Duration) -> bool {
        let mut state = self.0.subscribe();
        let generation = state.borrow().generation;
        let idle = state.wait_for(|s| {
            s.status != ListenerStatus::TooBusy || s.generation != generation || !s.in_flight
        });
        matches!(tokio::time::timeout(budget, idle).await, Ok(Ok(s))
            if s.status == ListenerStatus::TooBusy && s.generation == generation && !s.in_flight)
    }

    /// Resume a paused listener without reviving any earlier poll.
    pub fn start(&self) {
        self.0.send_modify(|s| {
            if s.status == ListenerStatus::TooBusy {
                s.status = ListenerStatus::Accepting;
            }
        });
    }
}

struct Running(watch::Sender<ListenerSnapshot>);

impl Running {
    fn begin_poll(&self) -> Option<u64> {
        let mut poll = None;
        self.0.send_if_modified(|s| {
            if s.status != ListenerStatus::Accepting || s.in_flight {
                return false;
            }
            s.in_flight = true;
            poll = Some(s.generation);
            true
        });
        poll
    }

    fn finish_poll<T>(
        &self,
        generation: u64,
        result: Result<Vec<T>, super::Error>,
    ) -> Result<Option<T>, ServiceFailure> {
        // Only Running::drop may release a failed poll, together with Stopped.
        let mut items = result.map_err(|_| ServiceFailure::Transient)?;
        let mut admitted = None;
        // Admission and stop share the same watch write lock. A stop/start
        // during receive invalidates the result even if accepting again.
        self.0.send_modify(|s| {
            s.last_activity = Some(Utc::now());
            if !items.is_empty() {
                s.last_delivery = s.last_activity;
            }
            if s.generation == generation {
                admitted = items.pop();
            }
            s.in_flight = admitted.is_some();
        });
        Ok(admitted)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.send_modify(|s| {
            s.status = ListenerStatus::Stopped;
            s.in_flight = false;
        });
    }
}

impl Receiver {
    /// Register a serial, single-receipt listener. Use a fresh receiver with
    /// batch size one, long polling enabled and fragment reassembly disabled.
    /// The callback follows [`Receiver::process`] cancellation and settlement rules.
    /// Poll or processing errors fail the service without assuming completion.
    pub fn attach_listener<F, Fut>(
        self,
        host: &mut Host,
        name: &str,
        handler: F,
    ) -> Result<ListenerControl, HostError>
    where
        F: Fn(Envelope) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Disposition> + Send + 'static,
    {
        if self.settings.batch_size != 1
            || self.settings.wait_seconds == 0
            || self.settings.reassemble_fragments
            || self.permits.available_permits() == 0
        {
            return Err(HostError::Invalid(
                "expected single-receipt SQS long polling",
            ));
        }
        let control = ListenerControl(
            watch::channel(ListenerSnapshot {
                status: ListenerStatus::Starting,
                generation: 0,
                in_flight: false,
                last_activity: None,
                last_delivery: None,
            })
            .0,
        );
        let task = Mutex::new(Some((self, handler, Running(control.0.clone()))));
        host.external_service(name, RestartPolicy::NEVER, move |mut context| {
            let owned = task.lock().ok().and_then(|mut slot| slot.take());
            async move {
                let (mut receiver, handler, running) = owned.ok_or(ServiceFailure::Permanent)?;
                let state = &running.0;
                let mut changes = state.subscribe();
                state.send_modify(|s| s.status = ListenerStatus::Accepting);
                context.set_ready(true);
                loop {
                    let Some(generation) = running.begin_poll() else {
                        tokio::select! {
                            _ = context.cancelled() => break,
                            _ = changes.wait_for(|s| s.status == ListenerStatus::Accepting) => continue,
                        }
                    };
                    let result = tokio::select! {
                        biased;
                        _ = context.cancelled() => break,
                        result = receiver.receive() => result,
                    };
                    if let Some(mut item) = running.finish_poll(generation, result)? {
                        receiver.process(&mut item, async |envelope| handler(envelope.clone()).await)
                            .await.map_err(|_| ServiceFailure::Transient)?;
                        state.send_modify(|s| s.in_flight = false);
                    }
                }
                Ok(())
            }
        })?;
        Ok(control)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Duration, ListenerControl, ListenerSnapshot, ListenerStatus, Running, ServiceFailure, watch,
    };

    fn listener() -> (ListenerControl, Running) {
        let (state, _) = watch::channel(ListenerSnapshot {
            status: ListenerStatus::Accepting,
            generation: 0,
            in_flight: false,
            last_activity: None,
            last_delivery: None,
        });
        (ListenerControl(state.clone()), Running(state))
    }

    #[test]
    fn immediate_restart_fences_only_the_old_poll() -> Result<(), &'static str> {
        let (control, running) = listener();
        let old = running.begin_poll().ok_or("initial poll refused")?;
        control.stop();
        control.start();
        assert_eq!(control.snapshot().status, ListenerStatus::Accepting);

        assert!(matches!(running.finish_poll(old, Ok(vec![1_u8])), Ok(None)));
        let fenced = control.snapshot();
        assert!(!fenced.in_flight);
        assert!(fenced.last_delivery.is_some());

        let fresh = running.begin_poll().ok_or("resumed poll refused")?;
        assert!(matches!(
            running.finish_poll(fresh, Ok(vec![1_u8])),
            Ok(Some(1))
        ));
        assert!(control.snapshot().in_flight);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn failed_poll_never_hands_back_or_resumes() -> Result<(), &'static str> {
        for restart in [false, true] {
            let (control, running) = listener();
            let poll = running.begin_poll().ok_or("initial poll refused")?;
            control.stop();
            if restart {
                control.start();
            }
            assert!(matches!(
                running.finish_poll::<u8>(poll, Err(crate::Error::Uncertain)),
                Err(ServiceFailure::Transient)
            ));
            assert!(control.snapshot().in_flight);
            assert!(running.begin_poll().is_none());
            assert!(!control.handback(Duration::from_secs(1)).await);
            drop(running);
            control.start();
            assert_eq!(control.snapshot().status, ListenerStatus::Stopped);
            assert!(!control.snapshot().in_flight);
            assert!(!control.handback(Duration::from_secs(1)).await);
        }
        Ok(())
    }
}

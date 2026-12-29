use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle_postgres::{CronExecutionPath, CronSchedule};
use tokio::sync::watch;
use tracing::Instrument;

use crate::{Host, HostError, RestartPolicy, ServiceFailure};

mod occurrence;
mod postgres;
pub use occurrence::{LocalCronOccurrence, LocalCronRetry};

/// Where a running timer is hosted.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CronTimerOwner {
    /// This process owns the timer without a distributed lease.
    Local,
}

/// A point-in-time sample of one registered cron timer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CronTimerStatus {
    /// Service name supplied at registration.
    pub name: String,
    /// Actual execution path, independent of the automatic cadence preference.
    pub path: CronExecutionPath,
    /// Present while the local timer task runs, including while paused.
    pub owner: Option<CronTimerOwner>,
    /// Total grid instants skipped during automatic dispatch. Excludes paused
    /// time, manual triggers and time before startup. If pause changes
    /// coalesce between observations, that uncertain span is excluded.
    pub skipped: u64,
}

struct RunningTimer(watch::Sender<CronTimerStatus>);

impl Drop for RunningTimer {
    fn drop(&mut self) {
        self.0.send_modify(|status| status.owner = None);
    }
}

/// Controls one storeless timer registered on this host.
pub struct LocalCronControl<F> {
    paused: watch::Sender<bool>,
    publish: F,
    schedule: CronSchedule,
    status: watch::Receiver<CronTimerStatus>,
}

impl<F> LocalCronControl<F> {
    /// Whether this timer currently refuses automatic and manual admission.
    pub fn is_paused(&self) -> bool {
        *self.paused.borrow()
    }

    /// Next future grid instant, excluding retries and manual requests.
    /// Paused, stopped and exhausted timers have no next firing.
    pub fn next_due(&self) -> Result<Option<DateTime<Utc>>, raddle_postgres::Error> {
        if self.is_paused() || self.status.borrow().owner.is_none() {
            return Ok(None);
        }
        self.schedule.next_after(Utc::now())
    }
}

/// Failure to publish a manual local cron occurrence.
#[derive(Debug, thiserror::Error)]
pub enum LocalCronTriggerError<E> {
    /// The timer was paused when the trigger was requested.
    #[error("recurring timer is paused")]
    Paused,
    /// Normal outgoing publication failed.
    #[error("manual recurring publication failed: {0}")]
    Publish(E),
}

impl<F, Fut, E> LocalCronControl<F>
where
    F: Fn(DateTime<Utc>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), E>> + Send,
{
    /// Publishes one extra occurrence from the calling task. It neither waits
    /// for nor uses the timer's automatic invocation and does not move its grid.
    /// The caller owns the publication future and its result.
    pub async fn trigger(&self) -> Result<(), LocalCronTriggerError<E>> {
        if *self.paused.borrow() {
            return Err(LocalCronTriggerError::Paused);
        }
        (self.publish)(Utc::now())
            .await
            .map_err(LocalCronTriggerError::Publish)
    }

    /// Refuses new manual triggers and suspends the timer without interrupting
    /// automatic or manual work already admitted.
    pub fn pause(&self) {
        self.set_paused(true);
    }

    /// Resumes at the next future cron instant, without replaying paused ticks.
    pub fn resume(&self) {
        self.set_paused(false);
    }

    fn set_paused(&self, paused: bool) {
        self.paused.send_if_modified(|current| {
            let changed = *current != paused;
            *current = paused;
            changed
        });
    }
}

impl Host {
    /// Runs a local cron timer that publishes each occurrence directly.
    /// Requires Balanced or Solo mode.
    ///
    /// The callback waits only for normal publication admission. Subscribers run
    /// on their configured queues and can overlap later firings. A publication
    /// error is logged, and the timer continues at the next future cron instant.
    pub fn cron_timer_publish<F, Fut, E>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        publish: F,
    ) -> Result<(), HostError>
    where
        F: Fn(DateTime<Utc>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::fmt::Display + Send + 'static,
    {
        self.local_cron_timer(name, schedule, watch::Sender::new(false), move |due, _| {
            let publication = publish(due);
            async move {
                if let Err(error) = publication.await {
                    tracing::warn!(%error, "recurring publication failed");
                }
            }
        })?;
        Ok(())
    }

    /// Runs a local cron timer and waits for each invocation to finish.
    ///
    /// Occurrences due while the invocation runs are skipped. The first
    /// invocation after startup or completion uses the next cron instant,
    /// never a backfill. The callback owns its handler error policy.
    ///
    /// This timer has no message store or cluster lease. Shutdown joins any
    /// invocation already in progress under the host's usual grace period.
    /// Requires Balanced or Solo mode.
    pub fn cron_timer_skip_while_running<F, Fut>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        invoke: F,
    ) -> Result<(), HostError>
    where
        F: Fn(DateTime<Utc>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.local_cron_timer(name, schedule, watch::Sender::new(false), move |due, _| {
            invoke(due)
        })?;
        Ok(())
    }

    /// Registers a storeless cron timer with pause, resume and manual trigger.
    /// Requires Balanced or Solo mode.
    ///
    /// `dispatch` runs at automatic cron instants; the timer skips elapsed
    /// instants while it runs. `publish` is the separate outgoing path for a
    /// manual trigger, even when `dispatch` invokes a handler directly.
    pub fn cron_timer_with_control<D, DispatchFut, F, PublishFut, E>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        dispatch: D,
        publish: F,
    ) -> Result<LocalCronControl<F>, HostError>
    where
        D: Fn(DateTime<Utc>) -> DispatchFut + Send + Sync + 'static,
        DispatchFut: Future<Output = ()> + Send + 'static,
        F: Fn(DateTime<Utc>) -> PublishFut + Send + Sync,
        PublishFut: Future<Output = Result<(), E>> + Send,
    {
        let paused = watch::Sender::new(false);
        let status =
            self.local_cron_timer(name, schedule.clone(), paused.clone(), move |due, _| {
                dispatch(due)
            })?;
        Ok(LocalCronControl {
            paused,
            publish,
            schedule,
            status,
        })
    }

    fn local_cron_timer<F, Fut>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        paused: watch::Sender<bool>,
        dispatch: F,
    ) -> Result<watch::Receiver<CronTimerStatus>, HostError>
    where
        F: Fn(DateTime<Utc>, watch::Receiver<bool>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if !self.mode().starts_messaging_services() {
            return Err(HostError::ModeDisallows {
                mode: self.mode(),
                service_kind: "recurring timer",
            });
        }
        let schedule = Arc::new(schedule);
        let dispatch = Arc::new(dispatch);
        let schedule_name: Arc<str> = Arc::from(name);
        let (status, observer) = watch::channel(CronTimerStatus {
            name: name.to_owned(),
            path: CronExecutionPath::Timer,
            owner: None,
            skipped: 0,
        });
        #[cfg(test)]
        let initial_cursor = self.initial_cron_cursor;
        self.service(name, RestartPolicy::NEVER, move |mut context| {
            let (schedule, dispatch) = (schedule.clone(), dispatch.clone());
            let schedule_name = schedule_name.clone();
            let pause_control = paused.clone();
            let status = status.clone();
            async move {
                let timer = RunningTimer(status);
                timer
                    .0
                    .send_modify(|s| s.owner = Some(CronTimerOwner::Local));
                let mut paused = pause_control.subscribe();
                let mut after = Utc::now();
                #[cfg(test)]
                if let Some(cursor) = initial_cursor {
                    after = cursor;
                }
                context.set_ready(true);
                loop {
                    let is_paused = {
                        let state = paused.borrow_and_update();
                        if state.has_changed() {
                            after = Utc::now().max(after);
                        }
                        *state
                    };
                    if is_paused {
                        tokio::select! {
                            biased;
                            () = context.cancelled() => return Ok(()),
                            _ = paused.changed() => {}
                        }
                        after = Utc::now().max(after);
                        continue;
                    }
                    let Some(due) = schedule
                        .next_after(after)
                        .map_err(|_| ServiceFailure::Permanent)?
                    else {
                        return Ok(());
                    };
                    let delay = due
                        .signed_duration_since(Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => return Ok(()),
                        _ = paused.changed() => {
                            after = Utc::now().max(after);
                            continue;
                        }
                        () = tokio::time::sleep(delay) => {}
                    }
                    let occurrence = tracing::info_span!(
                        parent: None,
                        "raddle.recurring.occurrence",
                        schedule.name = %schedule_name,
                        schedule.occurrence = %due,
                    );
                    let admission = paused.clone();
                    after = timer
                        .dispatch(&schedule, due, &mut paused, async {
                            dispatch(due, admission).await
                        })
                        .instrument(occurrence)
                        .await?;
                }
            }
        })?;
        self.timers
            .send_modify(|timers| timers.push(observer.clone()));
        Ok(observer)
    }
}

impl RunningTimer {
    // Observe one upcoming instant at a time. Keep polling the same callback
    // through pauses and shutdown; the host owns the shutdown grace period.
    async fn dispatch(
        &self,
        schedule: &CronSchedule,
        due: DateTime<Utc>,
        paused: &mut watch::Receiver<bool>,
        work: impl Future<Output = ()>,
    ) -> Result<DateTime<Utc>, ServiceFailure> {
        tokio::pin!(work);
        let mut cursor = due;
        let mut skipped = 0_u64;
        loop {
            let active = {
                let state = paused.borrow_and_update();
                // A pause and resume can arrive while we count the prior span.
                if state.has_changed() {
                    cursor = Utc::now().max(cursor);
                }
                !*state
            };
            let mut next = if active {
                schedule
                    .next_after(cursor)
                    .map_err(|_| ServiceFailure::Permanent)?
            } else {
                None
            };
            let (done, changed) = tokio::select! {
                biased;
                () = &mut work => (true, false),
                _ = paused.changed() => (false, true),
                () = async {
                    if let Some(next) = next {
                        tokio::time::sleep((next - Utc::now()).to_std().unwrap_or_default()).await;
                    } else {
                        std::future::pending().await
                    }
                } => (false, false),
            };
            let now = Utc::now().max(cursor);
            // A watch version can cover both a pause and a resume, even if
            // the callback won the select. Count only known active spans.
            if changed || paused.has_changed().unwrap_or(false) {
                next = None;
            }
            // The callback can finish on the same wake as the timer or
            // after a delayed wake. Include every due instant through now.
            while let Some(at) = next.filter(|at| *at <= now) {
                skipped += 1;
                self.0.send_modify(|s| s.skipped += 1);
                tracing::debug!(schedule.occurrence = %at, "skipped recurring occurrence");
                if at.timestamp() == now.timestamp() {
                    break;
                }
                next = schedule
                    .next_after(at)
                    .map_err(|_| ServiceFailure::Permanent)?;
            }
            cursor = now;
            if done {
                if skipped != 0 {
                    tracing::info!(skipped, "resuming recurring timer");
                }
                return Ok(cursor);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::ServiceState;
    use std::convert::Infallible;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn late_local_completion_counts_elapsed_instants_except_across_pause_changes() {
        let schedule = CronSchedule::new("* * * * * *", None).unwrap();
        let timer = RunningTimer(watch::Sender::new(CronTimerStatus {
            name: "late".into(),
            path: CronExecutionPath::Timer,
            owner: Some(CronTimerOwner::Local),
            skipped: 0,
        }));
        let (control, mut paused) = watch::channel(false);
        // Simulate a delayed wake. Completion wins the first poll, so no
        // pending tick is observed. Local accounting still covers the grid.
        let due = DateTime::from_timestamp(Utc::now().timestamp() - 5, 0).unwrap();
        let through = timer
            .dispatch(&schedule, due, &mut paused, std::future::ready(()))
            .await
            .unwrap();
        let elapsed = (through - due).num_seconds() as u64;
        assert!(elapsed >= 5);
        assert_eq!(timer.0.borrow().skipped, elapsed);

        // Both changes coalesce before the same ready completion is observed.
        timer
            .dispatch(&schedule, due, &mut paused, async {
                control.send_replace(true);
                control.send_replace(false);
            })
            .await
            .unwrap();
        assert_eq!(timer.0.borrow().skipped, elapsed);

        // The previous completion left a newer, active version unseen, just
        // as a transition during skip accounting would at the next borrow.
        assert!(paused.has_changed().unwrap());
        let before = Utc::now();
        let through = timer
            .dispatch(&schedule, due, &mut paused, std::future::ready(()))
            .await
            .unwrap();
        let added = timer.0.borrow().skipped - elapsed;
        assert!(added <= (through.timestamp() - before.timestamp()) as u64);
    }

    #[tokio::test]
    async fn manual_trigger_survives_the_last_annual_occurrence_without_rearming() {
        let schedule = CronSchedule::new("0 0 1 JAN *", None).unwrap();
        let last = schedule
            .next_after("4999-12-31T23:59:59Z".parse().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(schedule.next_after(last).unwrap(), None);
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        // Only the initial grid cursor is simulated. Manual requests use UTC now.
        host.initial_cron_cursor = Some(last);
        let (publish, mut manual) = mpsc::unbounded_channel();
        let (dispatch, mut automatic) = mpsc::unbounded_channel();
        let control = host
            .cron_timer_with_control(
                "yearly",
                schedule,
                move |due| {
                    dispatch.send(due).unwrap();
                    async {}
                },
                move |requested| {
                    publish.send(requested).unwrap();
                    async { Ok::<_, Infallible>(()) }
                },
            )
            .unwrap();
        let handle = host.handle();
        tokio::time::timeout(Duration::from_secs(2), host.run())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
        assert!(manual.try_recv().is_err());
        let before = Utc::now();
        control.trigger().await.unwrap();
        assert!((before..=Utc::now()).contains(&manual.try_recv().unwrap()));
        assert!(manual.try_recv().is_err());
        control.pause();
        assert!(matches!(
            control.trigger().await,
            Err(LocalCronTriggerError::Paused)
        ));
        control.resume();
        assert!(manual.try_recv().is_err());
        assert!(automatic.is_closed());
        assert!(automatic.try_recv().is_err());
        assert_eq!(handle.snapshot().services[0].attempt, 1);
        assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    }
}

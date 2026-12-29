use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle_postgres::CronSchedule;
use tokio::sync::watch;
use tracing::Instrument;

use crate::{Host, HostError, RestartPolicy, ServiceFailure};

mod postgres;

/// Controls one storeless timer registered on this host.
pub struct LocalCronControl<F> {
    paused: watch::Sender<bool>,
    publish: F,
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
        self.local_cron_timer(name, schedule, watch::Sender::new(false), move |due| {
            let publication = publish(due);
            async move {
                if let Err(error) = publication.await {
                    tracing::warn!(%error, "recurring publication failed");
                }
            }
        })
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
        self.local_cron_timer(name, schedule, watch::Sender::new(false), invoke)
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
        self.local_cron_timer(name, schedule, paused.clone(), dispatch)?;
        Ok(LocalCronControl { paused, publish })
    }

    fn local_cron_timer<F, Fut>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        paused: watch::Sender<bool>,
        dispatch: F,
    ) -> Result<(), HostError>
    where
        F: Fn(DateTime<Utc>) -> Fut + Send + Sync + 'static,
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
        #[cfg(test)]
        let initial_cursor = self.initial_cron_cursor;
        self.service(name, RestartPolicy::NEVER, move |mut context| {
            let (schedule, dispatch) = (schedule.clone(), dispatch.clone());
            let schedule_name = schedule_name.clone();
            let pause_control = paused.clone();
            async move {
                let mut paused = pause_control.subscribe();
                let mut after = Utc::now();
                #[cfg(test)]
                if let Some(cursor) = initial_cursor {
                    after = cursor;
                }
                context.set_ready(true);
                loop {
                    if *paused.borrow_and_update() {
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
                    async { dispatch(due).await }.instrument(occurrence).await;
                    after = Utc::now().max(due);
                }
            }
        })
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

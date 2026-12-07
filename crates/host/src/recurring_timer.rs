use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle_postgres::CronSchedule;
use tracing::Instrument;

use crate::{Host, HostError, RestartPolicy, RuntimeMode, ServiceFailure};

impl Host {
    /// Runs a local cron timer that publishes each occurrence directly.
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
        self.local_cron_timer(name, schedule, move |due| {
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
    /// A projection-only warm-up host cannot register a local cron timer.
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
        self.local_cron_timer(name, schedule, invoke)
    }

    fn local_cron_timer<F, Fut>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        dispatch: F,
    ) -> Result<(), HostError>
    where
        F: Fn(DateTime<Utc>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if self.mode() == RuntimeMode::ProjectionWarmup {
            return Err(HostError::ModeDisallows {
                mode: self.mode(),
                service_kind: "recurring timer",
            });
        }
        let schedule = Arc::new(schedule);
        let dispatch = Arc::new(dispatch);
        let schedule_name: Arc<str> = Arc::from(name);
        self.service(name, RestartPolicy::NEVER, move |mut context| {
            let (schedule, dispatch) = (schedule.clone(), dispatch.clone());
            let schedule_name = schedule_name.clone();
            async move {
                let mut after = Utc::now();
                context.set_ready(true);
                while let Some(due) = schedule
                    .next_after(after)
                    .map_err(|_| ServiceFailure::Permanent)?
                {
                    let delay = due
                        .signed_duration_since(Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => return Ok(()),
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
                Ok(())
            }
        })
    }
}

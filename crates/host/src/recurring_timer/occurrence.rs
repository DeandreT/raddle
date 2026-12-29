use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::ExecutionContext;
use raddle_postgres::CronSchedule;
use tokio::sync::watch;

use super::LocalCronControl;
use crate::{Host, HostError};

/// Attribution for one immediately published local timer occurrence.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LocalCronOccurrence {
    /// Registered service name.
    pub schedule: Arc<str>,
    /// Original grid instant or manual request time, in UTC.
    pub occurred_at: DateTime<Utc>,
    /// True for an independent request from the control handle.
    pub manual: bool,
    manual_request: Option<ExecutionContext>,
}

impl LocalCronOccurrence {
    /// Stable across retries. A manual request never aliases an automatic
    /// firing at the same instant.
    pub fn deduplication_id(&self) -> String {
        // The final UUID component cannot equal the UTC timestamp suffix,
        // even when a schedule name itself ends in ":manual".
        match self.manual_request {
            Some(request) => format!("{}:manual:{}", self.schedule, request.execution_id()),
            None => format!("{}:{}", self.schedule, self.occurred_at.to_rfc3339()),
        }
    }
}

/// Failure policy for automatic local publications. Manual calls never retry.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LocalCronRetry {
    /// Log the failure and advance to the next future grid instant.
    #[default]
    Never,
    /// Wait one second between attempts. Stop at the next grid instant or
    /// after this many additional attempts, whichever comes first.
    BeforeNext {
        /// Maximum additional attempts for one occurrence.
        retries: u32,
    },
}

impl Host {
    /// Publishes attributed occurrences on the local timer path. The callback
    /// may also run concurrently for manual triggers, even during a retry wait.
    /// Requires Balanced or Solo mode.
    pub fn cron_timer_occurrences<F, Fut, E>(
        &mut self,
        name: &str,
        schedule: CronSchedule,
        retry: LocalCronRetry,
        publish: F,
    ) -> Result<
        LocalCronControl<impl Fn(DateTime<Utc>) -> Fut + Send + Sync + use<F, Fut, E>>,
        HostError,
    >
    where
        F: Fn(LocalCronOccurrence) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::fmt::Display + Send + 'static,
    {
        let paused = watch::Sender::new(false);
        let shutdown = self.handle().subscribe_shutdown();
        let publish = Arc::new(publish);
        let automatic = publish.clone();
        let name_ref: Arc<str> = name.into();
        let automatic_name = name_ref.clone();
        let calendar = Arc::new(schedule.clone());
        let status = self.local_cron_timer(
            name,
            schedule.clone(),
            paused.clone(),
            move |due, admission| {
                let occurrence = LocalCronOccurrence {
                    schedule: automatic_name.clone(),
                    occurred_at: due,
                    manual: false,
                    manual_request: None,
                };
                let publish = automatic.clone();
                let shutdown = shutdown.clone();
                let calendar = calendar.clone();
                async move {
                    publish_automatic(occurrence, &calendar, retry, admission, shutdown, &*publish)
                        .await;
                }
            },
        )?;
        Ok(LocalCronControl {
            paused,
            schedule,
            status,
            publish: move |occurred_at| {
                publish(LocalCronOccurrence {
                    schedule: name_ref.clone(),
                    occurred_at,
                    manual: true,
                    manual_request: Some(ExecutionContext::new()),
                })
            },
        })
    }
}

async fn publish_automatic<F, Fut, E>(
    occurrence: LocalCronOccurrence,
    calendar: &CronSchedule,
    retry: LocalCronRetry,
    mut paused: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
    publish: &F,
) where
    F: Fn(LocalCronOccurrence) -> Fut + Sync,
    Fut: Future<Output = Result<(), E>> + Send,
    E: std::fmt::Display,
{
    let mut remaining = match retry {
        LocalCronRetry::Never => 0,
        LocalCronRetry::BeforeNext { retries } => retries,
    };
    loop {
        {
            let state = paused.borrow();
            if *state || state.has_changed() || *shutdown.borrow() {
                return;
            }
        }
        match publish(occurrence.clone()).await {
            Ok(()) => return,
            Err(error) => tracing::warn!(%error, "recurring publication failed"),
        }
        if remaining == 0 {
            return;
        }
        let Ok(Some(next)) = calendar.next_after(occurrence.occurred_at) else {
            return;
        };
        if next - Utc::now() <= chrono::TimeDelta::seconds(1) {
            return;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            _ = paused.changed() => return,
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        if Utc::now() >= next {
            return;
        }
        remaining -= 1;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::{sync::Mutex, time::Duration};

    use chrono::{DateTime, Utc};
    use raddle_postgres::CronSchedule;
    use tokio::sync::watch;

    use super::{LocalCronOccurrence, LocalCronRetry};
    use crate::{Host, LocalCronTriggerError};

    #[tokio::test]
    async fn simultaneous_manual_requests_have_distinct_clone_stable_ids() {
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let control = host
            .cron_timer_occurrences(
                "region.daily",
                CronSchedule::new("0 0 * * *", None).unwrap(),
                LocalCronRetry::Never,
                move |tick| {
                    sent.send(tick).unwrap();
                    std::future::ready(Ok::<_, std::convert::Infallible>(()))
                },
            )
            .unwrap();
        // Use the real manual publisher with the same request instant twice.
        let at = "2026-01-01T00:00:00Z".parse().unwrap();
        (control.publish)(at).await.unwrap();
        (control.publish)(at).await.unwrap();
        let first = received.try_recv().unwrap();
        let second = received.try_recv().unwrap();
        assert_eq!(first.occurred_at, second.occurred_at);
        assert_ne!(first.deduplication_id(), second.deduplication_id());
        assert_eq!(first.deduplication_id(), first.clone().deduplication_id());
        // Host names currently reject colons. Exercise the identifier format
        // independently of that registration restriction.
        let mut separated = first;
        separated.schedule = "region:daily".into();
        let automatic = LocalCronOccurrence {
            schedule: "region:daily:manual".into(),
            occurred_at: at,
            manual: false,
            manual_request: None,
        };
        assert_ne!(separated.deduplication_id(), automatic.deduplication_id());
    }

    #[tokio::test]
    async fn shutdown_interrupts_pending_retry_without_another_attempt() {
        let calendar = CronSchedule::new("0 0 1 JAN *", None).unwrap();
        let due = LocalCronOccurrence {
            schedule: "yearly".into(),
            occurred_at: calendar.next_after(Utc::now()).unwrap().unwrap(),
            manual: false,
            manual_request: None,
        };
        let (_pause, paused) = watch::channel(false);
        let (stop, shutdown) = watch::channel(false);
        let attempts = Mutex::new(0);
        let publish = |_| {
            *attempts.lock().unwrap() += 1;
            std::future::ready(Err("unavailable"))
        };
        let work = super::publish_automatic(
            due,
            &calendar,
            LocalCronRetry::BeforeNext { retries: 2 },
            paused,
            shutdown,
            &publish,
        );
        tokio::pin!(work);
        assert!(futures_util::poll!(&mut work).is_pending());
        assert_eq!(*attempts.lock().unwrap(), 1);
        stop.send_replace(true);
        assert!(futures_util::poll!(&mut work).is_ready());
        assert_eq!(*attempts.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn control_reports_grid_and_manual_requests_do_not_retry_or_rearm() {
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        let schedule = CronSchedule::new("0 0 1 JAN *", None).unwrap();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let control = host
            .cron_timer_occurrences(
                "yearly",
                schedule,
                LocalCronRetry::BeforeNext { retries: 2 },
                move |tick| {
                    sent.send(tick).unwrap();
                    std::future::ready(Err("manual failure"))
                },
            )
            .unwrap();
        control.pause();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        tokio::time::timeout(Duration::from_secs(2), async {
            while !handle.snapshot().ready {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(control.is_paused());
        assert_eq!(control.next_due().unwrap(), None);
        assert!(matches!(
            control.trigger().await,
            Err(LocalCronTriggerError::Paused)
        ));
        control.resume();
        assert!(!control.is_paused());
        let next = control.next_due().unwrap().unwrap();
        assert!(matches!(
            control.trigger().await,
            Err(LocalCronTriggerError::Publish("manual failure"))
        ));
        let manual = received.try_recv().unwrap();
        assert!(manual.manual);
        assert_eq!(&*manual.schedule, "yearly");
        assert!(manual.deduplication_id().starts_with("yearly:manual:"));
        assert!(received.try_recv().is_err());
        assert_eq!(control.next_due().unwrap(), Some(next));
        handle.shutdown();
        task.await.unwrap().unwrap();
        assert_eq!(control.next_due().unwrap(), None);
    }

    #[tokio::test]
    async fn same_due_retry_preserves_identity_and_manual_is_independent() {
        // Start just before a daily firing twelve hours in the past, well
        // inside the retry window regardless of the wall clock.
        let due = DateTime::from_timestamp(Utc::now().timestamp() - 43200, 0).unwrap();
        let calendar = CronSchedule::new(&due.format("%S %M %H * * *").to_string(), None).unwrap();
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        host.initial_cron_cursor = Some(due - chrono::TimeDelta::seconds(1));
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let control = host
            .cron_timer_occurrences(
                "daily",
                calendar,
                LocalCronRetry::BeforeNext { retries: 1 },
                move |tick| {
                    sent.send(tick).unwrap();
                    std::future::ready(Err("unavailable"))
                },
            )
            .unwrap();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        let occurrence = tokio::time::timeout(Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(occurrence.occurred_at, due);
        assert!(!occurrence.manual);
        assert!(control.trigger().await.is_err());
        let manual = received.try_recv().unwrap();
        assert!(manual.manual);
        assert_ne!(occurrence.deduplication_id(), manual.deduplication_id());
        let retry = tokio::time::timeout(Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retry, occurrence);
        assert_eq!(retry.deduplication_id(), occurrence.deduplication_id());
        handle.shutdown();
        task.await.unwrap().unwrap();
        assert!(received.try_recv().is_err());
    }

    #[tokio::test]
    async fn coalesced_pause_abandons_retry_and_exhaustion_never_rearms() {
        let calendar = CronSchedule::new("0 0 1 JAN *", None).unwrap();
        let (pause, paused) = watch::channel(false);
        let (_stop, shutdown) = watch::channel(false);
        for (after, change) in [
            (Utc::now(), true),
            ("2000-01-01T00:00:00Z".parse().unwrap(), false),
            ("4999-12-31T23:59:59Z".parse().unwrap(), false),
        ] {
            let due = LocalCronOccurrence {
                schedule: "yearly".into(),
                occurred_at: calendar.next_after(after).unwrap().unwrap(),
                manual: false,
                manual_request: None,
            };
            let attempts = Mutex::new(0);
            super::publish_automatic(
                due,
                &calendar,
                LocalCronRetry::BeforeNext { retries: 2 },
                pause.subscribe(),
                shutdown.clone(),
                &|_| {
                    *attempts.lock().unwrap() += 1;
                    if change {
                        pause.send_replace(true);
                        pause.send_replace(false);
                    }
                    std::future::ready(Err("unavailable"))
                },
            )
            .await;
            assert_eq!(attempts.into_inner().unwrap(), 1);
        }
        assert!(paused.has_changed().unwrap());
    }
}

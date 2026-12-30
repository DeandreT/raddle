//! The no-store timer drives typed runtime invocations without queuing missed ticks.
#![allow(clippy::unwrap_used)]

use std::{convert::Infallible, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{Request, RuntimeBuilder};
use raddle_host::{Host, HostError, RestartPolicy, RuntimeMode};
use raddle_postgres::CronSchedule;
use tokio::sync::{Notify, mpsc};

struct Rollup(DateTime<Utc>);
impl Request for Rollup {
    type Reply = ();
    type Error = Infallible;
}

#[test]
fn local_cron_timers_require_a_messaging_mode_before_registration() {
    let schedule = CronSchedule::new("* * * * * *", None).unwrap();
    for mode in [
        RuntimeMode::MediatorOnly,
        RuntimeMode::Serverless,
        RuntimeMode::ServerlessWithOutbox,
        RuntimeMode::ProjectionWarmup,
        RuntimeMode::Balanced,
        RuntimeMode::Solo,
    ] {
        let mut host = Host::with_mode(mode, Duration::from_secs(1)).unwrap();
        let allowed = matches!(mode, RuntimeMode::Balanced | RuntimeMode::Solo);
        let publish = |_| async { Ok::<_, Infallible>(()) };
        for registration in [
            host.cron_timer_publish("publish", schedule.clone(), publish),
            host.cron_timer_skip_while_running("skip", schedule.clone(), |_| async {}),
            host.cron_timer_with_control("control", schedule.clone(), |_| async {}, publish)
                .map(|_| ()),
        ] {
            if allowed {
                registration.unwrap();
            } else {
                assert!(
                    matches!(
                        registration,
                        Err(HostError::ModeDisallows { mode: refused, service_kind: "recurring timer" })
                            if refused == mode
                    ),
                    "{mode:?}"
                );
            }
        }
        let count = if allowed { 3 } else { 0 };
        assert_eq!(host.handle().snapshot().services.len(), count, "{mode:?}");
        assert_eq!(host.handle().cron_timers().len(), count, "{mode:?}");
        host.service("app", RestartPolicy::NEVER, |_| async { Ok(()) })
            .unwrap();
        assert_eq!(
            host.handle().snapshot().services.len(),
            count + 1,
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn local_cron_timer_skips_overlapping_ticks_and_keeps_its_cron_grid() {
    let wait = Duration::from_secs(15);
    let (entered, mut invocations) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let mut runtime = RuntimeBuilder::default();
    let gate = release.clone();
    runtime
        .handle(move |Rollup(due): Rollup| {
            let (entered, gate) = (entered.clone(), gate.clone());
            async move {
                entered.send(due).unwrap();
                gate.notified().await;
                Ok(())
            }
        })
        .unwrap();
    let runtime = runtime.build();
    let mut host = Host::new(wait).unwrap();
    let started = Utc::now();
    host.cron_timer_skip_while_running(
        "rollup",
        CronSchedule::new("*/2 * * * * *", Some("America/Chicago")).unwrap(),
        move |due| {
            let runtime = runtime.clone();
            async move { runtime.invoke(Rollup(due)).await.unwrap() }
        },
    )
    .unwrap();
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    let first = tokio::time::timeout(wait, invocations.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(first > started);
    assert_eq!(first.timestamp_subsec_nanos(), 0);

    tokio::time::sleep(Duration::from_millis(4200)).await;
    assert!(handle.cron_timers()[0].skipped >= 2);
    assert!(
        invocations.try_recv().is_err(),
        "overlapping invocation started"
    );
    let resumed = Utc::now();
    release.notify_one();
    let second = tokio::time::timeout(wait, invocations.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second > resumed && second >= first + TimeDelta::seconds(6));
    assert_eq!(
        handle.cron_timers()[0].skipped,
        (second - first).num_seconds() as u64 / 2 - 1
    );
    assert_eq!(second.timestamp_subsec_nanos(), 0);

    handle.shutdown();
    assert!(
        !run.is_finished(),
        "host returned before its current invocation joined"
    );
    release.notify_one();
    tokio::time::timeout(wait, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(invocations.try_recv().is_err());
}

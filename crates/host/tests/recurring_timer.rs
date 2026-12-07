//! The no-store timer drives typed runtime invocations without queuing missed ticks.
#![allow(clippy::unwrap_used)]

use std::{convert::Infallible, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{Request, RuntimeBuilder};
use raddle_host::{Host, HostError, RuntimeMode};
use raddle_postgres::CronSchedule;
use tokio::sync::{Notify, mpsc};

struct Rollup(DateTime<Utc>);
impl Request for Rollup {
    type Reply = ();
    type Error = Infallible;
}

#[test]
fn local_cron_timer_is_refused_in_projection_warmup_mode() {
    let mode = RuntimeMode::ProjectionWarmup;
    let mut host = Host::with_mode(mode, Duration::from_secs(1)).unwrap();
    let schedule = CronSchedule::new("* * * * * *", None).unwrap();
    assert!(matches!(
        host.cron_timer_skip_while_running("rollup", schedule, |_| async {}),
        Err(HostError::ModeDisallows { mode: refused, .. }) if refused == mode
    ));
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
        CronSchedule::new("* * * * * *", Some("America/Chicago")).unwrap(),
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

    tokio::time::sleep(Duration::from_millis(2200)).await;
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
    assert!(second > resumed && second >= first + TimeDelta::seconds(3));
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

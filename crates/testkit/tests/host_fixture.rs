//! Exercises real host failure reporting and joined fixture teardown.
#![cfg(feature = "host-fixtures")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use raddle_testkit::host_fixture::{DisposableHost, FixtureError, ResetError, with_host};
use tokio::sync::Notify;

#[tokio::test]
async fn startup_failure_returns_the_named_service_error_after_sibling_stop() {
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    let handle = host.handle();
    let started = Arc::new(Notify::new());
    let stopped = Arc::new(AtomicBool::new(false));
    host.service("sibling", RestartPolicy::NEVER, {
        let started = Arc::clone(&started);
        let stopped = Arc::clone(&stopped);
        move |mut context| {
            let started = Arc::clone(&started);
            let stopped = Arc::clone(&stopped);
            async move {
                started.notify_one();
                context.cancelled().await;
                stopped.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
    })
    .unwrap();
    host.service("dependency", RestartPolicy::NEVER, move |_| {
        let started = Arc::clone(&started);
        async move {
            started.notified().await;
            Err(ServiceFailure::Permanent)
        }
    })
    .unwrap();
    let result: Result<(), _> = with_host(
        host,
        Duration::from_secs(5),
        pending::<Result<(), Infallible>>(),
        |()| async { panic!("case entered after startup failure") },
    )
    .await;
    assert!(matches!(
        result,
        Err(FixtureError::Host(HostError::ServiceFailed { name, failure: ServiceFailure::Permanent }))
            if name == "dependency"
    ));
    assert!(stopped.load(Ordering::SeqCst));
    assert!(!handle.snapshot().running);
}

#[tokio::test]
async fn reset_names_the_timed_out_participant_and_stops_before_later_work() {
    let mut fixture = DisposableHost::new(Host::new(Duration::from_secs(1)).unwrap());
    fixture
        .register_reset("stalled", pending::<Result<(), Infallible>>)
        .unwrap()
        .register_reset("later", || async {
            Err::<(), _>(std::io::Error::other(
                "later participant ran after the deadline",
            ))
        })
        .unwrap();
    assert!(matches!(
        fixture.reset(Duration::ZERO).await,
        Err(ResetError::InvalidBudget)
    ));
    assert!(matches!(
        fixture.reset(Duration::from_millis(20)).await,
        Err(ResetError::TimedOut(name)) if name.as_str() == "stalled"
    ));
}

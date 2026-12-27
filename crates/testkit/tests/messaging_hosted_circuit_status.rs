//! Testkit host observation of the real messaging receive policy queue.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::{
    Cancellation, EndpointPolicies, MessageContext, PolicyQueue, PolicyQueueBuilder, TrustedOrigin,
};
use raddle_policies::{CircuitBreaker, CircuitOptions, MemoryStatus, ReplaySafety};
use raddle_testkit::host_fixture::{
    StateWaitError, wait_for_state, wait_for_state_until_cancelled, with_host,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{Instant, advance};

const BUDGET: Duration = Duration::from_secs(10);
const COOLDOWN: Duration = Duration::from_millis(100);

#[derive(Deserialize, Serialize)]
struct Work {
    fail: bool,
}

impl WireMessage for Work {
    const NAME: &'static str = "fixture.circuit-work";
    const VERSION: u32 = 1;
}

fn fresh_host() -> (Host, PolicyQueue, Arc<Notify>, Arc<Notify>) {
    let policies = EndpointPolicies::new(Default::default()).with_circuit(
        CircuitBreaker::new(CircuitOptions {
            minimum_samples: 1,
            pause: COOLDOWN,
            ..Default::default()
        })
        .unwrap(),
    );
    let mut queue = PolicyQueueBuilder::new("circuit", 8, BUDGET, policies).unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    queue
        .handle(
            {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move |work: Work, _| {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    async move {
                        entered.notify_one();
                        if work.fail {
                            release.notified().await;
                            return Err(std::io::Error::other("fixture receive failure"));
                        }
                        Ok(())
                    }
                }
            },
            ReplaySafety::Never,
        )
        .unwrap();
    let (queue, runner) = queue.build().unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "circuit").unwrap();
    (host, queue, entered, release)
}

async fn submit(queue: &PolicyQueue, fail: bool) {
    let origin = TrustedOrigin::authenticated("fixture", "caller", None).unwrap();
    let envelope = Envelope::encode(&Work { fail }).unwrap();
    queue
        .submit(MessageContext::new(origin, envelope, Utc::now()))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn hosted_receive_circuit_reports_future_and_existing_trip_until_probe_succeeds() {
    let (host, queue, entered, release) = fresh_host();
    let mut observed = queue.watch_circuit_pause();
    assert_eq!(*observed.borrow(), None);
    with_host(
        host,
        BUDGET,
        async {
            submit(&queue, true).await;
            entered.notified().await;
            Ok::<_, Infallible>(())
        },
        |()| async {
            let (trip, ()) = tokio::join!(
                wait_for_state(&mut observed, Instant::now() + BUDGET, Option::is_some),
                async { release.notify_one() },
            );
            let trip = trip.unwrap().unwrap();
            assert!(trip >= COOLDOWN);
            let mut connected_after_trip = queue.watch_circuit_pause();
            assert_eq!(
                wait_for_state(&mut connected_after_trip, Instant::now(), Option::is_some)
                    .await
                    .unwrap(),
                Some(trip)
            );

            submit(&queue, false).await;
            assert_eq!(*observed.borrow(), Some(trip));
            advance(COOLDOWN + Duration::from_millis(1)).await;
            assert_eq!(
                wait_for_state(&mut observed, Instant::now() + BUDGET, Option::is_none)
                    .await
                    .unwrap(),
                None
            );
            let states = queue.deliveries().unwrap();
            assert_eq!(states.len(), 2);
            assert!(matches!(states[0].status, MemoryStatus::DeadLetter { .. }));
            assert_eq!(states[1].status, MemoryStatus::Completed);
            Ok::<_, Infallible>(())
        },
    )
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn healthy_fresh_host_distinguishes_wait_timeout_cancellation_and_joined_shutdown() {
    let (host, queue, entered, _) = fresh_host();
    let mut observed = queue.watch_circuit_pause();
    let mut after_shutdown = observed.clone();
    with_host(
        host,
        BUDGET,
        async {
            submit(&queue, false).await;
            entered.notified().await;
            Ok::<_, Infallible>(())
        },
        |()| async {
            assert!(matches!(
                wait_for_state(
                    &mut observed,
                    Instant::now() + Duration::from_millis(20),
                    Option::is_some
                )
                .await,
                Err(StateWaitError::TimedOut(None))
            ));
            let cancellation = Cancellation::new();
            let (outcome, ()) = tokio::join!(
                wait_for_state_until_cancelled(
                    &mut observed,
                    Instant::now() + BUDGET,
                    Option::is_some,
                    cancellation.cancelled(),
                ),
                async { cancellation.cancel() },
            );
            assert_eq!(outcome.unwrap(), None);
            assert_eq!(*observed.borrow(), None);
            Ok::<_, Infallible>(())
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        wait_for_state(
            &mut after_shutdown,
            Instant::now() + BUDGET,
            Option::is_some
        )
        .await,
        Err(StateWaitError::Closed(None))
    ));
}

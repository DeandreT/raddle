//! Exercises scenarios with the native typed runtime and paused Tokio timers.
#![cfg(feature = "scenarios")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_testkit::scenario::{Checks, Phase, ScenarioError, run};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

struct Reserve(u32);

impl Request for Reserve {
    type Reply = Envelope;
    type Error = std::io::Error;
}

#[derive(Deserialize, Serialize)]
struct Reserved(u32);

impl WireMessage for Reserved {
    const NAME: &'static str = "scenario.reserved";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn scenario_runs_native_handler_and_preserves_all_independent_assertions() {
    let expected = Uuid::new_v4();
    let result = run(
        Duration::from_secs(5),
        async {
            let mut builder = RuntimeBuilder::default();
            builder
                .handle(|request: Reserve| async move {
                    if request.0 < 10 {
                        return Err(std::io::Error::other("too few items"));
                    }
                    Envelope::encode(&Reserved(request.0)).map_err(std::io::Error::other)
                })
                .unwrap();
            Ok::<_, std::io::Error>(builder.build())
        },
        |runtime| async move {
            Ok((
                runtime.invoke(Reserve(12)).await,
                runtime.invoke(Reserve(6)).await,
            ))
        },
        |(created, refused)| async move {
            let event = created.unwrap();
            let mut checks = Checks::default();
            checks.require(
                refused.is_err(),
                "reservation below the minimum was refused",
            );
            checks.require(
                event.decode::<Reserved>().unwrap().0 == 11,
                "unexpected reserved quantity",
            );
            checks.correlated(&event, expected);
            checks
        },
    )
    .await;
    let error = result.unwrap_err();
    assert!(matches!(&error, ScenarioError::Assertions(reasons) if reasons.len() == 2));
    assert_eq!(
        error.to_string(),
        "scenario assertions failed: unexpected reserved quantity; message correlation is missing"
    );
}

#[tokio::test(start_paused = true)]
async fn later_phases_inherit_the_same_budget_and_report_where_it_expired() {
    let begin = tokio::time::Instant::now();
    let result = run(
        Duration::from_millis(10),
        async {
            tokio::time::sleep(Duration::from_millis(6)).await;
            Ok::<_, &'static str>(())
        },
        |()| async {
            tokio::time::sleep(Duration::from_millis(3)).await;
            Ok(())
        },
        |()| async {
            tokio::time::sleep(Duration::from_millis(4)).await;
            Checks::default()
        },
    )
    .await;
    assert!(matches!(result, Err(ScenarioError::TimedOut(Phase::Then))));
    assert_eq!(begin.elapsed(), Duration::from_millis(10));
}

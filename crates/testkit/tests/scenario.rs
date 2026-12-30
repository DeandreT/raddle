//! Exercises scenarios with the native typed runtime and paused Tokio timers.
#![cfg(feature = "scenarios")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request, RuntimeBuilder};
use raddle_testkit::scenario::{Checks, Phase, ScenarioError, run};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[path = "scenario/schedule_only.rs"]
mod schedule_only;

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

#[tokio::test]
async fn keyed_checks_and_typed_refusals_report_only_fixture_mismatches() {
    for correct_expectations in [true, false] {
        let result =
            run(
                Duration::from_secs(5),
                async {
                    let mut builder = RuntimeBuilder::default();
                    builder
                        .handle(|request: Reserve| async move {
                            if request.0 == 0 {
                                return Err(std::io::Error::from(std::io::ErrorKind::InvalidInput));
                            }
                            Envelope::encode(&Reserved(request.0)).map_err(std::io::Error::other)
                        })
                        .unwrap();
                    Ok::<_, std::io::Error>(builder.build())
                },
                |runtime| async move {
                    let replies = [
                        runtime.invoke(Reserve(2)).await.unwrap(),
                        runtime.invoke(Reserve(1)).await.unwrap(),
                        runtime.invoke(Reserve(2)).await.unwrap(),
                    ];
                    Ok((replies, runtime.invoke(Reserve(0)).await))
                },
                |(replies, refused)| async move {
                    let mut checks = Checks::default();
                    let (expected, kind) = if correct_expectations {
                        ([1, 2, 2], std::io::ErrorKind::InvalidInput)
                    } else {
                        ([3, 2, 1], std::io::ErrorKind::PermissionDenied)
                    };
                    checks.keys(
                        "reservations",
                        &replies,
                        |reply| reply.decode::<Reserved>().unwrap().0,
                        expected,
                    );
                    checks.refused("zero quantity", &refused, |error| {
                    matches!(error, ExecutionError::Handler(error) if error.kind() == kind)
                });
                    if !correct_expectations {
                        let accepted = Ok::<_, std::io::Error>(&replies[0]);
                        checks.refused("available stock", &accepted, |_| true);
                    }
                    checks
                },
            )
            .await;
        if correct_expectations {
            result.unwrap();
        } else {
            let Err(ScenarioError::Assertions(reasons)) = result else {
                panic!("expected structured assertion failures");
            };
            assert_eq!(
                reasons,
                [
                    "reservations: key 2: expected 1, observed 2",
                    "reservations: key 3: expected 1, observed 0",
                    "zero quantity: refused with a different error",
                    "available stock: succeeded instead of refusing",
                ]
            );
        }
    }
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

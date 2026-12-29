//! Public cron selection samples a week and enforces the durable cadence floor.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use CronExecutionPath::{ScheduledMessages, Timer};
use raddle_postgres::{CronExecutionOptions, CronExecutionPath, CronSchedule};

#[test]
fn automatic_path_uses_the_weekly_gap_and_the_scheduled_worker_floor() {
    let automatic = CronExecutionOptions::default();
    let disabled = CronExecutionOptions {
        timer_threshold: Duration::ZERO,
        ..automatic
    };
    let nightly = CronSchedule::new("0 2 * * *", None).unwrap();
    let weekdays = CronSchedule::new("*/5 9-17 * * 1-5", Some("America/Chicago")).unwrap();
    let at_threshold = CronSchedule::new("*/15 * * * *", None).unwrap();
    let at_floor = CronSchedule::new("*/5 * * * * *", None).unwrap();
    let every_second = CronSchedule::new("* * * * * *", None).unwrap();

    assert_eq!(
        nightly.execution_path(automatic).unwrap(),
        ScheduledMessages
    );
    assert_eq!(weekdays.execution_path(automatic).unwrap(), Timer);
    assert_eq!(
        at_threshold.execution_path(automatic).unwrap(),
        ScheduledMessages
    );
    assert_eq!(
        at_floor.execution_path(disabled).unwrap(),
        ScheduledMessages
    );
    assert_eq!(every_second.execution_path(disabled).unwrap(), Timer);
}

#[test]
fn sparse_bursts_below_five_seconds_always_require_timers() {
    let disabled = CronExecutionOptions {
        timer_threshold: Duration::ZERO,
        ..CronExecutionOptions::default()
    };
    for (expression, zone) in [
        ("* * * 15 * *", None),
        ("0,30,34 0 8 * DEC *", Some("America/Chicago")),
        ("*/7 * 9 29 FEB *", None), // 56 to 00 across adjacent minutes
        ("0,59 0,59 9,10 L-2 * *", None),
        ("0,59 0,59 0,23 15,16 * *", None),
    ] {
        let schedule = CronSchedule::new(expression, zone).unwrap();
        for options in [CronExecutionOptions::default(), disabled] {
            assert_eq!(
                schedule.execution_path(options).unwrap(),
                Timer,
                "{expression}"
            );
        }
        assert!(
            matches!(
                schedule.execution_path(CronExecutionOptions {
                    override_path: Some(ScheduledMessages),
                    ..disabled
                }),
                Err(raddle_postgres::Error::Invalid(
                    "cron cadence is too fast for durable scheduling"
                ))
            ),
            "{expression}"
        );
    }
}

#[test]
fn sparse_schedules_keep_the_weekly_threshold_and_strict_floor() {
    for expression in [
        "*/5 * * 15 * *",
        "0,55 * * * DEC *",
        "0,59 0 9 15 * *",
        "0,59 0,59 0,23 15 * *",
        "*/10 9-17 15 * *",
        "0 9 29 FEB *",
    ] {
        let schedule = CronSchedule::new(expression, None).unwrap();
        for override_path in [None, Some(ScheduledMessages)] {
            assert_eq!(
                schedule
                    .execution_path(CronExecutionOptions {
                        override_path,
                        ..CronExecutionOptions::default()
                    })
                    .unwrap(),
                ScheduledMessages,
                "{expression}"
            );
        }
    }
}

#[test]
fn explicit_path_and_overlap_settings_are_validated_together() {
    let nightly = CronSchedule::new("0 2 * * *", None).unwrap();
    let five_seconds = CronSchedule::new("*/5 * * * * *", None).unwrap();
    let every_second = CronSchedule::new("* * * * * *", None).unwrap();
    let force_timer = CronExecutionOptions {
        override_path: Some(Timer),
        ..CronExecutionOptions::default()
    };
    let force_scheduled = CronExecutionOptions {
        override_path: Some(ScheduledMessages),
        ..CronExecutionOptions::default()
    };
    let skip = CronExecutionOptions {
        skip_while_running: true,
        ..CronExecutionOptions::default()
    };

    assert_eq!(nightly.execution_path(force_timer).unwrap(), Timer);
    assert_eq!(nightly.execution_path(skip).unwrap(), Timer);
    assert_eq!(
        five_seconds.execution_path(force_scheduled).unwrap(),
        ScheduledMessages
    );
    assert!(every_second.execution_path(force_scheduled).is_err());
    assert!(
        nightly
            .execution_path(CronExecutionOptions {
                skip_while_running: true,
                ..force_scheduled
            })
            .is_err()
    );
}

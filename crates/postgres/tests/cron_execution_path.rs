//! Public cron calendar and execution-path contracts.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use CronExecutionPath::{ScheduledMessages, Timer};
use raddle_postgres::{CronExecutionOptions, CronExecutionPath, CronSchedule};

#[test]
fn yearly_and_leap_dates_roll_over_in_the_configured_zone() {
    for (expression, zone, start, first, second) in [
        (
            "@yearly",
            "Pacific/Auckland",
            "2025-12-31T10:59:59Z",
            "2025-12-31T11:00:00Z",
            "2026-12-31T11:00:00Z",
        ),
        (
            "30 23 31 DEC *",
            "America/Chicago",
            "2026-01-01T05:29:59Z",
            "2026-01-01T05:30:00Z",
            "2027-01-01T05:30:00Z",
        ),
        (
            "15 0 0 29 FEB *",
            "Asia/Tokyo",
            "2026-01-01T00:00:00Z",
            "2028-02-28T15:00:15Z",
            "2032-02-28T15:00:15Z",
        ),
        (
            "0 9 29 2 *",
            "UTC",
            "2096-02-29T08:59:59Z",
            "2096-02-29T09:00:00Z",
            "2104-02-29T09:00:00Z",
        ),
    ] {
        let schedule = CronSchedule::new(expression, Some(zone)).unwrap();
        let due = schedule
            .next_after(start.parse().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(
            due,
            first.parse::<chrono::DateTime<chrono::Utc>>().unwrap(),
            "{expression} in {zone}"
        );
        assert_eq!(
            schedule.next_after(due).unwrap(),
            Some(second.parse().unwrap()),
            "{expression} in {zone}"
        );
    }
}

#[test]
fn a_last_representable_occurrence_differs_from_an_impossible_date() {
    let yearly = CronSchedule::new("0 0 1 1 *", None).unwrap();
    let last = "5000-01-01T00:00:00Z".parse().unwrap();
    assert_eq!(
        yearly
            .next_after("4999-12-31T23:59:59Z".parse().unwrap())
            .unwrap(),
        Some(last)
    );
    assert_eq!(yearly.next_after(last).unwrap(), None);
    let impossible = CronSchedule::new("0 0 30 FEB *", None).unwrap();
    assert_eq!(
        impossible
            .next_after("2026-01-01T00:00:00Z".parse().unwrap())
            .unwrap(),
        None
    );
    assert!(CronSchedule::new("0 0 0 1 JAN * 2026", None).is_err());
}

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
fn elapsed_gaps_include_clock_changes_and_adjusted_missing_times() {
    for (expression, zone, before, seconds) in [
        (
            "0,59 0,59 1,3 * MAR SUN",
            "America/Chicago",
            "2026-03-08T07:59:59Z",
            1,
        ),
        (
            "59 0,59 1,2 * MAR SUN",
            "America/Chicago",
            "2026-03-08T07:59:59Z",
            1,
        ),
        (
            "2 0 2,3 * MAR SUN",
            "America/Chicago",
            "2026-03-08T08:00:00Z",
            2,
        ),
        (
            "0,59 30,59 1,2 * OCT SUN",
            "Australia/Lord_Howe",
            "2026-10-03T15:29:59Z",
            1,
        ),
        (
            "0,55 0,59 1,3 * MAR SUN",
            "America/Chicago",
            "2026-03-08T07:59:55Z",
            5,
        ),
    ] {
        let schedule = CronSchedule::new(expression, Some(zone)).unwrap();
        let first = before.parse::<chrono::DateTime<chrono::Utc>>().unwrap();
        assert_eq!(
            schedule
                .next_after(first - chrono::TimeDelta::seconds(1))
                .unwrap(),
            Some(first),
            "{expression}"
        );
        assert_eq!(
            schedule.next_after(first).unwrap(),
            Some(first + chrono::TimeDelta::seconds(seconds)),
            "{expression}"
        );
    }
}

#[test]
fn timer_floor_uses_elapsed_time_at_zone_changes() {
    for (expression, zone, rapid) in [
        ("0,59 0,59 1,3 * MAR SUN", "America/Chicago", true),
        ("59 0,59 1,2 * MAR SUN", "America/Chicago", true),
        ("2 0 2,3 * MAR SUN", "America/Chicago", true),
        ("0,59 30,59 1,2 * OCT SUN", "Australia/Lord_Howe", true),
        ("0,59 0,59 1-1 * NOV SUN", "America/Chicago", true),
        ("0,55 0,59 1,3 * MAR SUN", "America/Chicago", false),
        ("5 0 2,3 * MAR SUN", "America/Chicago", false),
        ("0,59 0,59 1,3 * MAR MON", "America/Chicago", false),
        ("0,59 0,59 1,3 * MAR SUN", "America/Phoenix", false),
    ] {
        let schedule = CronSchedule::new(expression, Some(zone)).unwrap();
        let options = CronExecutionOptions {
            timer_threshold: Duration::ZERO,
            ..CronExecutionOptions::default()
        };
        let expected = if rapid { Timer } else { ScheduledMessages };
        for automatic in [options, CronExecutionOptions::default()] {
            assert_eq!(
                schedule.execution_path(automatic).unwrap(),
                expected,
                "{expression} {zone}"
            );
        }
        let forced = schedule.execution_path(CronExecutionOptions {
            override_path: Some(ScheduledMessages),
            ..options
        });
        assert_eq!(forced.is_err(), rapid, "{expression} {zone}");
    }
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

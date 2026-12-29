use std::time::Duration;

use chrono::{DateTime, Datelike, LocalResult, Offset, TimeDelta, TimeZone, Utc, Weekday};
use chrono_tz::{GapInfo, Tz};
use croner::errors::CronError;
use croner::parser::{CronParser, FixedTimeRule, Seconds, Year};
use croner::{Cron, YEAR_LOWER_LIMIT, YEAR_UPPER_LIMIT};

use crate::Error;

/// Where an application should run a recurring cron registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CronExecutionPath {
    /// Use a timer at the requested cron instant.
    Timer,
    /// Use the ordinary durable scheduled-message path.
    ScheduledMessages,
}

/// Configuration for resolving a cron registration's execution path.
#[derive(Clone, Copy, Debug)]
pub struct CronExecutionOptions {
    /// Select a timer for cadences strictly below this gap. The default is
    /// 15 minutes; zero still requires timers below the five-second floor.
    pub timer_threshold: Duration,
    /// Force a path rather than choosing by cadence.
    pub override_path: Option<CronExecutionPath>,
    /// Wait for an invocation before scheduling its successor; requires a timer.
    pub skip_while_running: bool,
}

impl Default for CronExecutionOptions {
    fn default() -> Self {
        Self {
            timer_threshold: Duration::from_secs(15 * 60),
            override_path: None,
            skip_while_running: false,
        }
    }
}

/// A parsed five-field or seconds-first six-field schedule in an IANA time zone.
#[derive(Clone, Debug)]
pub struct CronSchedule {
    expression: String,
    zone: Tz,
    cron: Cron,
    last_day: Option<(u32, bool)>,
}

impl CronSchedule {
    /// Parses a cron expression. Omit `timezone` for UTC.
    pub fn new(expression: &str, timezone: Option<&str>) -> Result<Self, Error> {
        let expression = expression.trim_matches([' ', '\t']);
        if expression.len() > 512 || !expression.is_ascii() {
            return Err(Error::Invalid("invalid recurring cron expression"));
        }
        let zone: Tz = timezone
            .unwrap_or("UTC")
            .parse()
            .map_err(|_| Error::Invalid("invalid recurring cron time zone"))?;
        let expanded = match expression.to_ascii_uppercase().as_str() {
            "@YEARLY" | "@ANNUALLY" => "0 0 1 1 *",
            "@MONTHLY" => "0 0 1 * *",
            "@WEEKLY" => "0 0 * * 0",
            "@DAILY" | "@MIDNIGHT" => "0 0 * * *",
            "@HOURLY" => "0 * * * *",
            "@EVERY_MINUTE" => "* * * * *",
            "@EVERY_SECOND" => "* * * * * *",
            _ => expression,
        };
        let mut fields: Vec<String> = expanded
            .split([' ', '\t'])
            .filter(|field| !field.is_empty())
            .map(|field| field.replace('?', "*").to_ascii_uppercase())
            .collect();
        if fields.len() == 5 {
            fields.insert(0, "0".into());
        }
        if fields.len() != 6 || expanded.contains(['@', '+', '\r', '\n']) {
            return Err(Error::Invalid("invalid recurring cron expression"));
        }

        // Cronos treats ranges, steps, and wildcards as intervals even if the
        // time fields happen to select a single value. Plain lists are fixed.
        let interval = fields[..3]
            .iter()
            .any(|field| field.contains(['-', '/', '*']));
        let last_day = if let Some(offset) = fields[3].strip_prefix("L-") {
            let (offset, weekday) = offset
                .strip_suffix('W')
                .map_or((offset, false), |n| (n, true));
            let offset = offset
                .parse::<u32>()
                .ok()
                .filter(|&n| n <= 30)
                .ok_or(Error::Invalid("invalid recurring cron last-day offset"))?;
            fields[3] = "L".into();
            Some((offset, weekday))
        } else {
            None
        };
        for (index, field) in fields.iter_mut().enumerate() {
            *field = normalize_ranges(field, index)?;
        }
        let mut cron = CronParser::builder()
            .seconds(Seconds::Required)
            .year(Year::Disallowed)
            .dom_and_dow(true)
            .sloppy_ranges(true)
            .fixed_time_rule(FixedTimeRule::NoWildcard)
            .build()
            .parse(&fields.join(" "))
            .map_err(|_| Error::Invalid("invalid recurring cron expression"))?;
        cron.pattern.seconds.from_wildcard = interval;
        Ok(Self {
            expression: expression.into(),
            zone,
            cron,
            last_day,
        })
    }

    /// The configured expression before normalization.
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// The configured IANA zone ID.
    pub fn timezone(&self) -> &str {
        self.zone.name()
    }

    /// Resolves the path at configuration time, without starting either runner.
    /// The shortest gap over a fixed UTC week determines automatic selection,
    /// so weekday-only and business-hour schedules agree across nodes. The
    /// five-second floor also applies to bursts outside that sample, including
    /// elapsed gaps at time-zone transitions from the 2000 anchor onward.
    pub fn execution_path(
        &self,
        options: CronExecutionOptions,
    ) -> Result<CronExecutionPath, Error> {
        use CronExecutionPath::{ScheduledMessages, Timer};
        let force_scheduled = options.override_path == Some(ScheduledMessages);
        if force_scheduled && options.skip_while_running {
            return Err(Error::Invalid("SkipWhileRunning requires a cron timer"));
        }
        if options.override_path == Some(Timer) || options.skip_while_running {
            return Ok(Timer);
        }
        let floor = Duration::from_secs(5);
        let cutoff = if force_scheduled {
            floor
        } else {
            options.timer_threshold.max(floor)
        };
        if self.has_gap_below(cutoff, floor)? {
            if force_scheduled {
                return Err(Error::Invalid(
                    "cron cadence is too fast for durable scheduling",
                ));
            }
            return Ok(Timer);
        }
        Ok(ScheduledMessages)
    }

    fn has_gap_below(&self, cutoff: Duration, floor: Duration) -> Result<bool, Error> {
        // Midnight UTC on Saturday, 2000-01-01 covers every weekday once.
        let anchor = DateTime::UNIX_EPOCH + TimeDelta::seconds(946_684_800);
        let end = anchor + TimeDelta::days(7);
        let Some(mut start) = self.next_after(anchor)? else {
            return Ok(false);
        };
        // Every selected minute uses the same seconds. Check that field even
        // when no dates match the sample, without walking every tick in a burst.
        let pattern = &self.cron.pattern;
        let seconds = pattern.seconds.values();
        if seconds
            .windows(2)
            .any(|s| u64::from(s[1] - s[0]) < floor.as_secs())
        {
            return Ok(true);
        }
        // A short gap can also straddle a minute, but only if both minutes
        // actually run (e.g. 0,59 once an hour is safe).
        if let (Some(first), Some(last)) = (seconds.first(), seconds.last())
            && u64::from(60 + first - last) < floor.as_secs()
            && self.has_adjacent_minutes(anchor + TimeDelta::seconds(i64::from(*first)))?
        {
            return Ok(true);
        }
        // Modern offset changes and adjusted missing times land on minute
        // boundaries. A newly short pair needs a tick within four seconds
        // of one, on either side (the other tick can be the boundary itself).
        if self.zone != Tz::UTC
            && seconds.iter().any(|s| matches!(*s, 1..=4 | 56..=59))
            && self.has_short_transition_gap(anchor)?
        {
            return Ok(true);
        }
        if cutoff == floor {
            return Ok(false);
        }
        while start < end {
            let Some(next) = self.next_after(start)? else {
                break;
            };
            let gap = next
                .signed_duration_since(start)
                .to_std()
                .map_err(|_| Error::Invalid("invalid cron occurrence order"))?;
            if gap < cutoff {
                return Ok(true);
            }
            start = next;
        }
        Ok(false)
    }

    fn has_short_transition_gap(&self, mut left: DateTime<Utc>) -> Result<bool, Error> {
        // chrono-tz 0.10.4 has no transitions after 2099. From 2000 on,
        // consecutive changes in a zone are more than six days apart.
        // Bracket each one without enumerating the schedule's occurrences.
        let offset = |at: DateTime<Utc>| self.zone.offset_from_utc_datetime(&at.naive_utc()).fix();
        let mut previous = offset(left);
        while left.year() < 2100 {
            let right = left + TimeDelta::days(4);
            let current = offset(right);
            if current != previous {
                let mut change = right;
                while change - left > TimeDelta::seconds(1) {
                    let mid = left + TimeDelta::seconds((change - left).num_seconds() / 2);
                    if offset(mid) == previous {
                        left = mid;
                    } else {
                        change = mid;
                    }
                }
                // Use the runner's own gap adjustment and repeated-hour rules.
                // Starting five seconds before the change excludes equality.
                let floor = TimeDelta::seconds(5);
                if let Some(first) = self.next_after(change - floor)?
                    && first <= change
                    && let Some(second) = self.next_after(first)?
                    && second - first < floor
                {
                    return Ok(true);
                }
                previous = current;
            }
            left = right;
        }
        Ok(false)
    }

    fn has_adjacent_minutes(&self, anchor: DateTime<Utc>) -> Result<bool, Error> {
        let pattern = &self.cron.pattern;
        for (values, last) in [(pattern.minutes.values(), 59), (pattern.hours.values(), 23)] {
            if values.windows(2).any(|v| v[1] == v[0] + 1) {
                return Ok(true);
            }
            if values.first() != Some(&0) || values.last() != Some(&last) {
                return Ok(false);
            }
        }
        // Only midnight remains. A month-end offset selects one isolated
        // date per month. Otherwise check dates over one Gregorian cycle.
        if self.last_day.is_some() {
            return Ok(false);
        }
        let mut previous = false;
        for day in 0..=146_097 {
            let matches = self
                .cron
                .is_time_matching(&(anchor + TimeDelta::days(day)))
                .map_err(|_| Error::Invalid("cannot compute next recurring cron occurrence"))?;
            if matches && previous {
                return Ok(true);
            }
            previous = matches;
        }
        Ok(false)
    }

    /// Returns the next UTC occurrence strictly after `after`, if one is
    /// found in the supported calendar (years 1 through 5000).
    pub fn next_after(&self, after: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, Error> {
        if !(YEAR_LOWER_LIMIT..=YEAR_UPPER_LIMIT).contains(&after.year()) {
            return Err(Error::Invalid(
                "recurring cron timestamp outside supported calendar",
            ));
        }
        self.next_in_calendar(after)
    }

    /// A late poll can cross the UTC year boundary after the last local
    /// firing. Only an authentic final cursor permits that out-of-range poll.
    pub(super) fn advance(
        &self,
        due: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        if now.year() <= YEAR_UPPER_LIMIT {
            if let Some(next) = self.next_after(now)? {
                return Ok(Some(next));
            }
        } else if due.with_timezone(&self.zone).year() > YEAR_UPPER_LIMIT
            || self.next_in_calendar(due)?.is_some()
        {
            return Err(Error::Invalid(
                "recurring cron timestamp outside supported calendar",
            ));
        }
        let before = due
            .checked_sub_signed(TimeDelta::seconds(1))
            .ok_or(Error::Invalid("invalid final cron occurrence"))?;
        if self.next_in_calendar(before)? != Some(due) {
            return Err(Error::Invalid("invalid final cron occurrence"));
        }
        Ok(None)
    }

    fn next_in_calendar(&self, after: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, Error> {
        let next = match self.last_day {
            Some((offset, weekday)) => self.next_with_month_end_offset(after, offset, weekday),
            None => next_in_zone(&self.cron, self.zone, after),
        };
        next.map_err(|_| Error::Invalid("cannot compute next recurring cron occurrence"))
    }

    fn next_with_month_end_offset(
        &self,
        after: DateTime<Utc>,
        offset: u32,
        weekday: bool,
    ) -> Result<Option<DateTime<Utc>>, CronError> {
        let local = after.with_timezone(&self.zone).date_naive();
        let mut month = local.with_day(1).ok_or(CronError::InvalidDate)?;
        let mut cron = self.cron.clone();
        // Gregorian dates and weekdays repeat every 400 years.
        let last_year = (local.year() + 400).min(YEAR_UPPER_LIMIT);
        while month.year() <= last_year {
            let following = month
                .checked_add_months(chrono::Months::new(1))
                .ok_or(CronError::InvalidDate)?;
            let end = following.pred_opt().ok_or(CronError::InvalidDate)?;
            if self.cron.pattern.month_match(month.month())? && end.day() > offset {
                let day = end.day() - offset;
                let date = month.with_day(day).ok_or(CronError::InvalidDate)?;
                let day = if weekday {
                    match date.weekday() {
                        Weekday::Sat if day == 1 => day + 2,
                        Weekday::Sat => day - 1,
                        Weekday::Sun if date == end => day - 2,
                        Weekday::Sun => day + 1,
                        _ => day,
                    }
                } else {
                    day
                };
                let bounds = CronParser::builder()
                    .seconds(Seconds::Required)
                    .year(Year::Required)
                    .build()
                    .parse(&format!("0 0 0 {day} {} * {}", month.month(), month.year()))?
                    .pattern;
                cron.pattern.days = bounds.days;
                cron.pattern.months = bounds.months;
                cron.pattern.years = bounds.years;
                if let Some(next) = next_in_zone(&cron, self.zone, after)? {
                    return Ok(Some(next));
                }
            }
            month = following;
        }
        Ok(None)
    }
}

fn normalize_ranges(field: &str, index: usize) -> Result<String, Error> {
    const MONTHS: [&str; 12] = [
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
    ];
    const WEEKDAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];
    let (first, last) = [(0, 59), (0, 59), (0, 23), (1, 31), (1, 12), (0, 7)][index];
    let value = |text: &str| {
        let names: &[&str] = match index {
            4 => &MONTHS,
            5 => &WEEKDAYS,
            _ => &[],
        };
        let number = text.parse::<i32>().ok().filter(|_| text.len() <= 2);
        number
            .or_else(|| {
                names
                    .iter()
                    .position(|&name| name == text)
                    .map(|n| n as i32 + first)
            })
            .filter(|n| (first..=last).contains(n))
            .ok_or(Error::Invalid("invalid recurring cron range"))
    };
    let mut parts = Vec::new();
    for part in field.split(',') {
        let (range, step) = if let Some((range, step)) = part.split_once('/') {
            let step = step
                .parse::<i32>()
                .ok()
                .filter(|n| (1..=last).contains(n) && !range.is_empty())
                .ok_or(Error::Invalid("invalid recurring cron step"))?;
            (range, step)
        } else {
            (part, 1)
        };
        let Some((low, high)) = range.split_once('-') else {
            parts.push(part.to_owned());
            continue;
        };
        let (low, high) = (value(low)?, value(high)?);
        if high >= low {
            parts.push(part.to_owned());
            continue;
        }
        // Cronos permits wraparound and carries the step phase through the
        // boundary. A weekday wrap crosses Sunday once, even with its two aliases.
        let end = if index == 5 { 6 } else { last };
        let continuation = first + step - (end - low) % step - 1;
        parts.extend(
            (low..=end)
                .step_by(step as usize)
                .chain((continuation..=high).step_by(step as usize))
                .map(|n| n.to_string()),
        );
    }
    Ok(parts.join(","))
}

fn optional<T>(result: Result<T, CronError>) -> Result<Option<T>, CronError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(CronError::TimeSearchLimitExceeded) => Ok(None),
        Err(error) => Err(error),
    }
}

fn next_in_zone(
    cron: &Cron,
    zone: Tz,
    after: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, CronError> {
    // Match wall-clock fields independently of the offset so a missing local
    // instant moves to the transition boundary for fixed and interval jobs.
    let local = after.with_timezone(&zone);
    let wall = optional(cron.find_next_occurrence(&local.naive_local().and_utc(), false))?;
    let mut adjusted = None;
    if let Some(wall) = wall {
        let wall = wall.naive_utc();
        match zone.from_local_datetime(&wall) {
            LocalResult::None => {
                adjusted = Some(
                    GapInfo::new(&wall, &zone)
                        .and_then(|gap| gap.end)
                        .ok_or(CronError::InvalidTime)?
                        .with_timezone(&Utc),
                );
            }
            resolved
                if !matches!(
                    zone.from_local_datetime(&local.naive_local()),
                    LocalResult::Ambiguous(..)
                ) =>
            {
                return Ok(resolved.earliest().map(|time| time.with_timezone(&Utc)));
            }
            _ => {}
        }
    }
    // In a fall-back repeat, a valid instant in the second pass through the
    // hour can precede the next wall-clock match. Let Croner order both passes.
    if matches!(
        zone.from_local_datetime(&local.naive_local()),
        LocalResult::Ambiguous(..)
    ) {
        let zoned = optional(cron.find_next_occurrence(&local, false))?
            .map(|time| time.with_timezone(&Utc));
        return Ok(adjusted
            .into_iter()
            .chain(zoned)
            .filter(|time| *time > after)
            .min());
    }
    Ok(adjusted)
}

pub(super) fn require_next(
    schedule: &CronSchedule,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, Error> {
    schedule
        .next_after(after)?
        .ok_or(Error::Invalid("no next recurring cron occurrence"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn time(value: &str) -> DateTime<Utc> {
        value.parse().unwrap()
    }

    #[test]
    fn only_an_authentic_last_local_cursor_accepts_a_late_out_of_range_poll() {
        let cron = CronSchedule::new("59 59 23 31 DEC *", Some("America/Chicago")).unwrap();
        let due = time("5001-01-01T05:59:59Z");
        let late = due + TimeDelta::seconds(1);
        assert_eq!(
            cron.next_after(time("5000-12-31T23:59:59Z")).unwrap(),
            Some(due)
        );
        assert_eq!(cron.advance(due, late).unwrap(), None);
        assert!(cron.advance(due - TimeDelta::seconds(1), late).is_err());
        assert!(cron.advance(time("4999-01-01T05:59:59Z"), late).is_err());
        assert!(cron.next_after(late).is_err());
    }

    #[test]
    fn next_is_exclusive_and_cronos_fields_use_and_and_sunday_aliases() {
        for (expression, start, expected) in [
            ("0 9 * * *", "2026-01-15T09:00:00Z", "2026-01-16T09:00:00Z"),
            (
                "30 0 9 * * *",
                "2026-01-15T00:00:00Z",
                "2026-01-15T09:00:30Z",
            ),
            (
                "0 9 13 * FRI",
                "2026-01-01T00:00:00Z",
                "2026-02-13T09:00:00Z",
            ),
            ("0 9 * * 7", "2026-01-01T00:00:00Z", "2026-01-04T09:00:00Z"),
            (
                "0 9 ? * MON#2",
                "2026-01-01T00:00:00Z",
                "2026-01-12T09:00:00Z",
            ),
            (
                "0 9 * * FRIL",
                "2026-01-01T00:00:00Z",
                "2026-01-30T09:00:00Z",
            ),
            ("0 9 LW 2 *", "2026-01-01T00:00:00Z", "2026-02-27T09:00:00Z"),
            (
                "0 9 L-2W 1 *",
                "2026-01-01T00:00:00Z",
                "2026-01-29T09:00:00Z",
            ),
            ("0 9 1W 2 *", "2026-01-01T00:00:00Z", "2026-02-02T09:00:00Z"),
            (
                "0 22-2 * * *",
                "2026-01-15T23:00:00Z",
                "2026-01-16T00:00:00Z",
            ),
            (
                "5/10 * * * * *",
                "2026-01-15T00:00:05Z",
                "2026-01-15T00:00:15Z",
            ),
            (
                "@every_second",
                "2026-01-15T00:00:05Z",
                "2026-01-15T00:00:06Z",
            ),
        ] {
            let cron = CronSchedule::new(expression, None)
                .unwrap_or_else(|error| panic!("{expression}: {error}"));
            assert_eq!(
                cron.next_after(time(start))
                    .unwrap_or_else(|error| panic!("{expression}: {error}")),
                Some(time(expected)),
                "{expression}"
            );
        }
        for invalid in ["", "* * * * * * *", "@reboot", "* * * * +MON", "0 25 * * *"] {
            assert!(CronSchedule::new(invalid, None).is_err(), "{invalid}");
        }
        assert!(CronSchedule::new("0 9 * * *", Some("Missing/Zone")).is_err());
        assert_eq!(
            CronSchedule::new("0 9 30 2 *", None)
                .unwrap()
                .next_after(time("2026-01-15T00:00:00Z"))
                .unwrap(),
            None
        );
    }

    #[test]
    fn chicago_gap_and_fold_follow_the_expression_interval_class() {
        for (expression, start, expected) in [
            ("0 9 * * *", "2026-01-15T00:00:00Z", "2026-01-15T15:00:00Z"),
            ("30 2 * * *", "2026-03-08T06:00:00Z", "2026-03-08T08:00:00Z"),
            (
                "*/15 2 * * *",
                "2026-03-08T07:59:59Z",
                "2026-03-08T08:00:00Z",
            ),
            ("30 1 * * *", "2026-11-01T00:00:00Z", "2026-11-01T06:30:00Z"),
            ("30 1 * * *", "2026-11-01T06:30:00Z", "2026-11-02T07:30:00Z"),
            (
                "30 1,13 * * *",
                "2026-11-01T06:30:00Z",
                "2026-11-01T19:30:00Z",
            ),
            (
                "30 1-1 * * *",
                "2026-11-01T06:30:00Z",
                "2026-11-01T07:30:00Z",
            ),
            (
                "*/15 1 * * *",
                "2026-11-01T06:45:00Z",
                "2026-11-01T07:00:00Z",
            ),
            (
                "*/15 1 * * *",
                "2026-11-01T07:15:00Z",
                "2026-11-01T07:30:00Z",
            ),
        ] {
            let cron = CronSchedule::new(expression, Some("America/Chicago")).unwrap();
            assert_eq!(
                cron.next_after(time(start)).unwrap(),
                Some(time(expected)),
                "{expression} after {start}"
            );
        }
    }
}

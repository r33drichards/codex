//! UTC subset of RFC 5545. Work per tick is bounded even after years offline.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Datelike};
use std::collections::BTreeMap;

const DAY: i64 = 86400;
const DAYS: [&str; 7] = ["MO", "TU", "WE", "TH", "FR", "SA", "SU"];

enum Frequency {
    Minutely,
    Hourly,
    Daily,
    Weekly,
}

struct Rule {
    frequency: Frequency,
    interval: i64,
    days: Vec<i64>,
    hour: Option<i64>,
    minute: Option<i64>,
}

fn number(value: &str, max: i64) -> Result<i64> {
    ensure!(
        value.bytes().all(|b| b.is_ascii_digit()),
        "invalid RRULE number"
    );
    let n: i64 = value.parse()?;
    ensure!(n <= max, "RRULE number out of range");
    Ok(n)
}

fn parse(rule: &str) -> Result<Rule> {
    ensure!(rule.len() <= 256, "RRULE too long");
    let rule = rule.to_ascii_uppercase();
    let mut fields = BTreeMap::new();
    for part in rule.strip_prefix("RRULE:").unwrap_or(&rule).split(';') {
        let (key, value) = part.split_once('=').context("invalid RRULE part")?;
        ensure!(fields.insert(key, value).is_none(), "duplicate RRULE part");
    }
    let frequency = match fields.remove("FREQ") {
        Some("MINUTELY") => Frequency::Minutely,
        Some("HOURLY") => Frequency::Hourly,
        Some("DAILY") => Frequency::Daily,
        Some("WEEKLY") => Frequency::Weekly,
        _ => bail!("unsupported RRULE frequency"),
    };
    let interval = number(
        fields.remove("INTERVAL").unwrap_or("1"),
        i64::from(i32::MAX),
    )?;
    ensure!(interval > 0, "zero RRULE interval");
    let mut days = Vec::new();
    let mut hour = None;
    let mut minute = None;
    if matches!(frequency, Frequency::Daily | Frequency::Weekly) {
        if let Some(list) = fields.remove("BYDAY") {
            for code in list.split(',') {
                let day = DAYS
                    .iter()
                    .position(|&s| s == code)
                    .context("invalid weekday")? as i64;
                ensure!(!days.contains(&day), "repeated weekday");
                days.push(day);
            }
        }
        hour = fields.remove("BYHOUR").map(|s| number(s, 23)).transpose()?;
    }
    if !matches!(frequency, Frequency::Minutely) {
        minute = fields
            .remove("BYMINUTE")
            .map(|s| number(s, 59))
            .transpose()?;
    }
    ensure!(fields.is_empty(), "unsupported RRULE part for frequency");
    Ok(Rule {
        frequency,
        interval,
        days,
        hour,
        minute,
    })
}

pub fn validate(rule: &str) -> Result<()> {
    parse(rule).map(|_| ())
}

/// Return only the newest matching instant in [start, now], in Unix seconds.
/// Both limits are UTC minutes. Missing clock components come from start.
pub fn latest(rule: &str, start: i64, now: i64) -> Result<Option<i64>> {
    let rule = parse(rule)?;
    let date = DateTime::from_timestamp(start, 0).context("invalid start")?;
    ensure!(DateTime::from_timestamp(now, 0).is_some(), "invalid now");
    ensure!(start % 60 == 0 && now % 60 == 0, "expected whole minutes");
    if now < start {
        return Ok(None);
    }
    let weekday = i64::from(date.weekday().num_days_from_monday());
    let midnight = start - start.rem_euclid(DAY);
    let minute = rule.minute.unwrap_or(start.rem_euclid(3600) / 60);
    let hour = rule.hour.unwrap_or(start.rem_euclid(DAY) / 3600);
    let at = midnight + hour * 3600 + minute * 60;
    // Chrono's date range and a positive 32-bit INTERVAL bound the arithmetic.
    let last = |anchor: i64, unit: i64| now - (now - anchor).rem_euclid(rule.interval * unit);
    let due = match rule.frequency {
        Frequency::Minutely => Some(last(start, 60)),
        Frequency::Hourly => Some(last(start - start.rem_euclid(3600) + minute * 60, 3600)),
        Frequency::Daily => {
            // Weekday alignment repeats after at most seven interval steps.
            let candidate = last(at, DAY);
            (0..7)
                .map(|i| candidate - i * rule.interval * DAY)
                .find(|&t| {
                    let day = (weekday + (t - midnight).div_euclid(DAY)).rem_euclid(7);
                    rule.days.is_empty() || rule.days.contains(&day)
                })
        }
        Frequency::Weekly if rule.days.is_empty() => Some(last(at, 7 * DAY)),
        Frequency::Weekly => {
            // The first week starts on the Monday containing DTSTART.
            let monday = at - weekday * DAY;
            rule.days
                .iter()
                .map(|day| last(monday + day * DAY, 7 * DAY))
                .max()
        }
    };
    Ok(due.filter(|&t| t >= start))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(value: &str) -> i64 {
        DateTime::parse_from_rfc3339(&format!("{value}:00Z"))
            .unwrap()
            .timestamp()
    }

    #[test]
    fn interval_is_anchored_and_missed_ticks_coalesce() -> Result<()> {
        let start = utc("2024-01-01T10:43");
        let rule = "RRULE:FREQ=MINUTELY;INTERVAL=15";
        assert_eq!(latest(rule, start, start - 60)?, None);
        assert_eq!(latest(rule, start, start)?, Some(start));
        assert_eq!(
            latest(rule, start, start + 10_000 * DAY + 960)?,
            Some(start + 10_000 * DAY + 900)
        );
        let hourly = "freq=hourly;interval=2;byminute=05";
        assert_eq!(latest(hourly, start, utc("2024-01-01T12:04"))?, None);
        assert_eq!(
            latest(hourly, start, utc("2024-01-01T12:05"))?,
            Some(utc("2024-01-01T12:05"))
        );
        Ok(())
    }

    #[test]
    fn daily_filters_interval_dates_across_leap_day() -> Result<()> {
        let start = utc("2024-02-27T08:00");
        let daily = "FREQ=DAILY;BYDAY=TH;INTERVAL=2;BYHOUR=9";
        assert_eq!(
            latest(daily, start, utc("2024-03-07T12:00"))?,
            Some(utc("2024-02-29T09:00"))
        );
        assert_eq!(
            latest(
                "FREQ=DAILY;INTERVAL=7;BYDAY=WE",
                start,
                utc("2024-03-07T12:00")
            )?,
            None
        );
        Ok(())
    }

    #[test]
    fn weekly_intervals_count_from_monday() -> Result<()> {
        let start = utc("2024-03-01T10:00");
        let rule = "FREQ=WEEKLY;INTERVAL=2;BYDAY=MO,FR;BYHOUR=12;BYMINUTE=30";
        assert_eq!(latest(rule, start, start)?, None);
        assert_eq!(
            latest(rule, start, utc("2024-03-11T12:29"))?,
            Some(utc("2024-03-01T12:30"))
        );
        assert_eq!(
            latest(rule, start, utc("2024-03-11T12:30"))?,
            Some(utc("2024-03-11T12:30"))
        );
        assert_eq!(
            latest("FREQ=WEEKLY", start, start + 8 * DAY)?,
            Some(start + 7 * DAY)
        );
        Ok(())
    }

    #[test]
    fn invalid_and_unsupported_rules_fail_closed() {
        for rule in [
            "",
            "FREQ=MONTHLY",
            "FREQ=MINUTELY;BYMINUTE=1",
            "FREQ=HOURLY;BYDAY=TU",
            "FREQ=HOURLY;INTERVAL=0",
            "FREQ=DAILY;INTERVAL=+1",
            "FREQ=DAILY;INTERVAL=2147483648",
            "FREQ=DAILY;BYHOUR=24",
            "FREQ=DAILY;BYMINUTE=60",
            "FREQ=DAILY;BYDAY=MO,MO",
            "FREQ=WEEKLY;BYDAY=MO,",
            "FREQ=DAILY;FREQ=DAILY",
            "FREQ=HOURLY;COUNT=3",
        ] {
            assert!(validate(rule).is_err(), "{rule}");
        }
        assert!(latest("FREQ=MINUTELY", 0, 1).is_err());
        assert!(latest("FREQ=MINUTELY", 0, i64::MAX).is_err());
    }
}

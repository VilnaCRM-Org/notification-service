//! The time an event occurred.

use std::fmt;
use std::ops::Range;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::InvalidValue;

/// The length of `YYYY-MM-DDTHH:MM:SS`, after which a time may hold a fraction.
const SECONDS_END: usize = 19;

/// The separators of `YYYY-MM-DDTHH:MM:SS` at their byte positions; every other byte before
/// [`SECONDS_END`] is a digit.
const SEPARATORS: [(usize, u8); 5] = [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')];

/// The first year of a time.
const FIRST_YEAR: u16 = 1970;

/// The last year of a time.
const LAST_YEAR: u16 = 9999;

/// The last whole second of 9999-12-31T23:59:59Z, since 1970.
const LAST_SECOND: u64 = 253_402_300_799;

/// The digits of a fraction that are kept: nanoseconds.
const NANO_DIGITS: usize = 9;

const SECONDS_PER_DAY: u64 = 86_400;

/// An RFC 3339 time in UTC from 1970 to 9999, ending with `Z` or `+00:00`, with any number of
/// fraction digits: the `occurredAt` of the envelope, kept as written and as an instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OccurredAt {
    text: String,
    seconds: u64,
    nanos: u32,
}

impl OccurredAt {
    /// Validates the time and computes its instant.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::OccurredAt`] when the text is not such a time: a date that the
    /// calendar does not have, an hour above 23, a minute above 59, a second above 60 (a leap
    /// second is accepted), a dot without digits, any offset but `Z` and `+00:00`, or any other
    /// text.
    pub fn parse(text: String) -> Result<Self, InvalidValue> {
        let body = text
            .strip_suffix('Z')
            .or_else(|| text.strip_suffix("+00:00"))
            .ok_or(InvalidValue::OccurredAt)?;
        let fraction = fraction_of(body).ok_or(InvalidValue::OccurredAt)?;
        let seconds = calendar_seconds(body.as_bytes()).ok_or(InvalidValue::OccurredAt)?;
        let nanos = nanos_of(fraction);
        Ok(Self {
            text,
            seconds,
            nanos,
        })
    }

    /// The time of `instant` to the millisecond, written `YYYY-MM-DDTHH:MM:SS.mmmZ`. An instant
    /// before 1970 is the epoch and one after the last millisecond of 9999 is that millisecond.
    #[must_use]
    pub fn from_instant(instant: SystemTime) -> Self {
        let last = Duration::new(LAST_SECOND, 999_000_000);
        let elapsed = instant
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .min(last);
        let (seconds, millis) = (elapsed.as_secs(), elapsed.subsec_millis());
        let days = seconds / SECONDS_PER_DAY;
        let time_of_day = seconds % SECONDS_PER_DAY;
        let year = year_of(days);
        let (month, day) = month_and_day(year, days.saturating_sub(days_before_year(year)));
        let (hour, minute, second) = (
            time_of_day / 3600,
            time_of_day % 3600 / 60,
            time_of_day % 60,
        );
        Self {
            text: format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
            ),
            seconds,
            nanos: millis.saturating_mul(1_000_000),
        }
    }

    /// The time as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Whole seconds since 1970-01-01T00:00:00Z.
    #[must_use]
    pub const fn unix_seconds(&self) -> u64 {
        self.seconds
    }

    /// Whole milliseconds since 1970-01-01T00:00:00Z; the digits after the third fraction digit are
    /// dropped.
    #[must_use]
    pub fn unix_millis(&self) -> u64 {
        self.seconds
            .saturating_mul(1000)
            .saturating_add(u64::from(self.nanos / 1_000_000))
    }

    /// The nanoseconds after the whole second; digits after the ninth are dropped.
    #[must_use]
    pub const fn nanos(&self) -> u32 {
        self.nanos
    }

    /// The instant of the time.
    #[must_use]
    pub fn instant(&self) -> SystemTime {
        UNIX_EPOCH
            .checked_add(Duration::new(self.seconds, self.nanos))
            .unwrap_or(UNIX_EPOCH)
    }

    /// Whether the time is strictly before `instant`.
    #[must_use]
    pub fn is_before(&self, instant: SystemTime) -> bool {
        self.instant() < instant
    }
}

impl fmt::Display for OccurredAt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

/// The fraction digits after `YYYY-MM-DDTHH:MM:SS`: empty when there is none; `None` when what
/// follows the seconds is not a dot and one or more digits.
fn fraction_of(body: &str) -> Option<&[u8]> {
    match body.as_bytes().get(SECONDS_END..)? {
        [] => Some(&[]),
        [b'.', digits @ ..] if !digits.is_empty() && digits.iter().all(u8::is_ascii_digit) => {
            Some(digits)
        }
        _other => None,
    }
}

/// The first nine fraction digits as nanoseconds, the missing ones counting as zeros.
fn nanos_of(fraction: &[u8]) -> u32 {
    (0..NANO_DIGITS).fold(0, |nanos: u32, position| {
        let digit = fraction
            .get(position)
            .map_or(0, |byte| u32::from(byte.saturating_sub(b'0')));
        nanos.saturating_mul(10).saturating_add(digit)
    })
}

/// The seconds since 1970 of `YYYY-MM-DDTHH:MM:SS`, or `None` when a digit or a separator is
/// misplaced or a field is outside the calendar: year 1970 to 9999, a day of the month (Gregorian
/// leap years), hour 0 to 23, minute 0 to 59, second 0 to 60.
fn calendar_seconds(body: &[u8]) -> Option<u64> {
    let separated = SEPARATORS
        .iter()
        .all(|&(position, separator)| body.get(position) == Some(&separator));
    let (year, month, day) = (
        digits(body, 0..4)?,
        digits(body, 5..7)?,
        digits(body, 8..10)?,
    );
    let (hour, minute, second) = (
        digits(body, 11..13)?,
        digits(body, 14..16)?,
        digits(body, 17..SECONDS_END)?,
    );
    let valid = separated
        && year >= FIRST_YEAR
        && (1..=days_in_month(year, month)).contains(&day)
        && hour <= 23
        && minute <= 59
        && second <= 60;
    valid.then(|| {
        let days = days_before_year(year)
            .saturating_add(days_before_month(year, month))
            .saturating_add(u64::from(day.saturating_sub(1)));
        days.saturating_mul(SECONDS_PER_DAY)
            .saturating_add(u64::from(hour).saturating_mul(3600))
            .saturating_add(u64::from(minute).saturating_mul(60))
            .saturating_add(u64::from(second))
    })
}

/// The number that the digits at `range` of `body` write; `None` when a byte there is not an
/// ASCII digit or `range` lies outside `body`. A field holds at most four digits, so no step
/// saturates.
fn digits(body: &[u8], range: Range<usize>) -> Option<u16> {
    body.get(range)?.iter().try_fold(0, |number: u16, &byte| {
        byte.is_ascii_digit().then(|| {
            number
                .saturating_mul(10)
                .saturating_add(u16::from(byte.saturating_sub(b'0')))
        })
    })
}

/// The year that holds the day `days` after 1970-01-01.
fn year_of(days: u64) -> u16 {
    (FIRST_YEAR..=LAST_YEAR)
        .take_while(|year| days_before_year(*year) <= days)
        .last()
        .unwrap_or(FIRST_YEAR)
}

/// The month and the day of the month of the day `day_of_year` (counted from 0) of `year`.
fn month_and_day(year: u16, day_of_year: u64) -> (u16, u16) {
    let month = (1..=12)
        .take_while(|month| days_before_month(year, *month) <= day_of_year)
        .last()
        .unwrap_or(1);
    let day = day_of_year
        .saturating_sub(days_before_month(year, month))
        .saturating_add(1);
    (month, u16::try_from(day).unwrap_or(1))
}

/// The days from 1970-01-01 to January 1st of `year`.
fn days_before_year(year: u16) -> u64 {
    let leap_years = |until: u64| {
        let last = until.saturating_sub(1);
        (last / 4)
            .saturating_sub(last / 100)
            .saturating_add(last / 400)
    };
    let years = u64::from(year);
    let first = u64::from(FIRST_YEAR);
    years
        .saturating_sub(first)
        .saturating_mul(365)
        .saturating_add(leap_years(years).saturating_sub(leap_years(first)))
}

/// The days of the months of `year` before `month`.
fn days_before_month(year: u16, month: u16) -> u64 {
    (1..month)
        .map(|earlier| u64::from(days_in_month(year, earlier)))
        .sum()
}

/// The days of `month` in `year`; 0 for a month outside 1 to 12.
const fn days_in_month(year: u16, month: u16) -> u16 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Divisible by 4 and not by 100, or divisible by 400.
const fn is_leap_year(year: u16) -> bool {
    year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400))
}

#[cfg(test)]
mod tests;

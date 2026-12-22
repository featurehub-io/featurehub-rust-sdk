//! ISO-8601 dates and date-times (rollout-strategies.yaml `matchers.iso_date_time`): always UTC, to the second.

use time::{Date, Duration, Month, OffsetDateTime, PrimitiveDateTime, Time, UtcOffset};

/// Takes exactly `count` ASCII digits from the front of `text`.
fn digits<'a>(text: &mut &'a str, count: usize) -> Option<u32> {
    let (number, rest): (&'a str, &'a str) = text.split_at_checked(count)?;
    if !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    *text = rest;
    number.parse().ok()
}

fn literal(text: &mut &str, expected: char) -> Option<()> {
    let rest = text.strip_prefix(|c: char| c.eq_ignore_ascii_case(&expected))?;
    *text = rest;
    Some(())
}

/// Reads a date (midnight UTC) or a date-time (UTC without an offset). `None` if it is anything else, or is not a
/// real date, time or offset.
pub(crate) fn parse(text: &str) -> Option<OffsetDateTime> {
    let mut rest = text.trim();
    let year = digits(&mut rest, 4)?;
    literal(&mut rest, '-')?;
    let month = digits(&mut rest, 2)?;
    literal(&mut rest, '-')?;
    let day = digits(&mut rest, 2)?;
    let month = Month::try_from(month as u8).ok()?;
    let date = Date::from_calendar_date(year as i32, month, day as u8).ok()?;
    if rest.is_empty() {
        return Some(PrimitiveDateTime::new(date, Time::MIDNIGHT).assume_utc());
    }

    literal(&mut rest, 'T')?;
    let hour = digits(&mut rest, 2)?;
    literal(&mut rest, ':')?;
    let minute = digits(&mut rest, 2)?;
    let mut second = 0;
    if literal(&mut rest, ':').is_some() {
        second = digits(&mut rest, 2)?;
        if literal(&mut rest, '.').is_some() {
            // the fraction is dropped: date-times are compared to the second
            let after = rest.trim_start_matches(|c: char| c.is_ascii_digit());
            if after.len() == rest.len() {
                return None;
            }
            rest = after;
        }
    }
    let time = Time::from_hms(hour as u8, minute as u8, second as u8).ok()?;
    let local = PrimitiveDateTime::new(date, time).assume_utc();
    if rest.is_empty() || (literal(&mut rest, 'Z').is_some() && rest.is_empty()) {
        return Some(local);
    }

    let sign = match rest.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    rest = &rest[1..];
    let hours = digits(&mut rest, 2)?;
    let _ = literal(&mut rest, ':');
    let minutes = digits(&mut rest, 2)?;
    if !rest.is_empty() || hours > 23 || minutes > 59 {
        return None;
    }
    local.checked_sub(Duration::minutes(sign * i64::from(hours * 60 + minutes)))
}

/// `YYYY-MM-DD`, in UTC.
pub(crate) fn format_date(at: OffsetDateTime) -> String {
    let at = at.checked_to_offset(UtcOffset::UTC).unwrap_or(at);
    format!("{:04}-{:02}-{:02}", at.year(), at.month() as u8, at.day())
}

/// `YYYY-MM-DDTHH:MM:SSZ`, in UTC; a fraction of a second is dropped.
pub(crate) fn format_date_time(at: OffsetDateTime) -> String {
    let at = at.checked_to_offset(UtcOffset::UTC).unwrap_or(at);
    let (hour, minute, second) = at.to_hms();
    format!("{}T{hour:02}:{minute:02}:{second:02}Z", format_date(at))
}

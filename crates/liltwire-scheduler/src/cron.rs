//! Numeric five-field cron, with Sunday zero and day-of-month/day-of-week OR.
use jiff::{Timestamp, tz::TimeZone};
use std::io::{self, ErrorKind};

/// Numeric five-field schedule evaluated in a selected time zone.
#[derive(Clone)]
pub struct Cron {
    fields: [u64; 5],
    zone: TimeZone,
}

fn number(s: &str) -> io::Result<u8> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ErrorKind::InvalidInput.into());
    }
    s.parse().map_err(|_| ErrorKind::InvalidInput.into())
}

fn field(s: &str, min: u8, max: u8) -> io::Result<u64> {
    let mut bits = 0;
    for item in s.split(',') {
        let (range, step) = if let Some((r, n)) = item.split_once('/') {
            (r, number(n)?)
        } else {
            (item, 1)
        };
        let (start, end) = if range == "*" {
            (min, max)
        } else if let Some((a, b)) = range.split_once('-') {
            (number(a)?, number(b)?)
        } else {
            let value = number(range)?;
            (value, if item.contains('/') { max } else { value })
        };
        if start < min || end > max || end < start || step == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        for value in (start..=end).step_by(usize::from(step)) {
            bits |= 1 << value;
        }
    }
    Ok(bits)
}

impl Cron {
    /// Validate the cron fields and resolve UTC or an available IANA time zone.
    pub fn parse(expression: &str, timezone: &str) -> io::Result<Self> {
        if expression.len() > 256 || timezone.is_empty() || timezone.len() > 128 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let parts: Vec<_> = expression.split_ascii_whitespace().collect();
        let [m, h, d, mo, dow] = parts.as_slice() else {
            return Err(ErrorKind::InvalidInput.into());
        };
        let fields = [
            field(m, 0, 59)?,
            field(h, 0, 23)?,
            field(d, 1, 31)?,
            field(mo, 1, 12)?,
            field(dow, 0, 6)?,
        ];
        let zone = if timezone == "UTC" {
            TimeZone::UTC
        } else {
            TimeZone::get(timezone).map_err(|_| ErrorKind::InvalidInput)?
        };
        Ok(Self { fields, zone })
    }

    /// Unix seconds strictly after the input. Skip nonexistent local times,
    /// choose the first instance of repeated times. Search at most eight years.
    pub fn next_after(&self, after: i64) -> io::Result<i64> {
        let start = Timestamp::from_second(after).map_err(|_| ErrorKind::InvalidInput)?;
        let current = self.zone.to_datetime(start);
        let mut date = current.date();
        let [mins, hours, days, months, week] = self.fields;
        for _ in 0..=366 * 8 {
            let dom = days & (1 << date.day()) != 0;
            let dow = week & (1 << date.weekday().to_sunday_zero_offset()) != 0;
            let day = if days == 0xffff_fffe || week == 0x7f {
                dom && dow
            } else {
                dom || dow
            };
            if day && months & (1 << date.month()) != 0 {
                for hour in 0..24 {
                    if hours & (1 << hour) == 0 {
                        continue;
                    }
                    for minute in 0..60 {
                        if mins & (1 << minute) == 0 {
                            continue;
                        }
                        let candidate = date.at(hour, minute, 0, 0);
                        if candidate <= current {
                            continue;
                        }
                        let instant = self
                            .zone
                            .to_ambiguous_timestamp(candidate)
                            .earlier()
                            .map_err(|_| ErrorKind::InvalidInput)?;
                        if instant > start && self.zone.to_datetime(instant) == candidate {
                            return Ok(instant.as_second());
                        }
                    }
                }
            }
            date = date.tomorrow().map_err(|_| ErrorKind::InvalidInput)?;
        }
        Err(ErrorKind::InvalidInput.into())
    }
}

/// Format Unix epoch seconds as compact UTC timestamp `YYYYMMDD-HHMMSS`.
pub fn format_utc_compact(epoch_secs: u64) -> String {
    let days = (epoch_secs / 86_400) as i64;
    let rem = epoch_secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}{month:02}{day:02}-{hour:02}{min:02}{sec:02}")
}

/// Howard Hinnant's civil-from-days algorithm (UTC).
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

/// Howard Hinnant's days-from-civil algorithm (UTC).
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let m = m as i64;
    let d = d as i64;
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Parse an HTTP-date (`Mon, 09 Dec 2026 14:21:16 GMT`) into Unix epoch milliseconds.
pub fn parse_rfc2822_to_epoch_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let without_day = if let Some((_, rest)) = s.split_once(',') {
        rest.trim()
    } else {
        s
    };
    let parts: Vec<&str> = without_day.split_whitespace().collect();
    if parts.len() < 4 {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month: u32 = match parts[1].to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[2].parse().ok()?;
    let hms: Vec<&str> = parts[3].split(':').collect();
    if hms.len() != 3 {
        return None;
    }
    let hour: i64 = hms[0].parse().ok()?;
    let min: i64 = hms[1].parse().ok()?;
    let sec: i64 = hms[2].parse().ok()?;
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + min * 60 + sec;
    Some(secs * 1000)
}

/// Parse RFC 3339 / ISO-8601 (`2026-12-09T14:21:16.123Z`) into Unix epoch milliseconds.
pub fn parse_rfc3339_to_epoch_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let (date_part, time_tz) = s.split_once('T').or_else(|| s.split_once('t'))?;
    let date_parts: Vec<&str> = date_part.split('-').collect();
    if date_parts.len() != 3 {
        return None;
    }
    let year: i64 = date_parts[0].parse().ok()?;
    let month: u32 = date_parts[1].parse().ok()?;
    let day: u32 = date_parts[2].parse().ok()?;

    let (time_part, tz_offset_secs) = if let Some(stripped) = time_tz.strip_suffix('Z').or_else(|| time_tz.strip_suffix('z')) {
        (stripped, 0i64)
    } else if let Some(idx) = time_tz.rfind('+') {
        let (t, off) = time_tz.split_at(idx);
        (t, parse_tz_offset(&off[1..], 1)?)
    } else if let Some(idx) = time_tz.rfind('-') {
        let (t, off) = time_tz.split_at(idx);
        (t, parse_tz_offset(&off[1..], -1)?)
    } else {
        (time_tz, 0i64)
    };

    let (hms_part, millis) = if let Some((hms, frac)) = time_part.split_once('.') {
        let mut digits = frac.chars().take(3).collect::<String>();
        while digits.len() < 3 {
            digits.push('0');
        }
        let ms: i64 = digits.parse().ok()?;
        (hms, ms)
    } else {
        (time_part, 0i64)
    };

    let hms: Vec<&str> = hms_part.split(':').collect();
    if hms.len() != 3 {
        return None;
    }
    let hour: i64 = hms[0].parse().ok()?;
    let min: i64 = hms[1].parse().ok()?;
    let sec: i64 = hms[2].parse().ok()?;

    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + min * 60 + sec - tz_offset_secs;
    Some(secs * 1000 + millis)
}

fn parse_tz_offset(off: &str, sign: i64) -> Option<i64> {
    let parts: Vec<&str> = off.split(':').collect();
    if parts.len() != 2 {
        return None;
    }
    let h: i64 = parts[0].parse().ok()?;
    let m: i64 = parts[1].parse().ok()?;
    Some(sign * (h * 3600 + m * 60))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_rfc2822_and_rfc3339() {
        let ms_http = parse_rfc2822_to_epoch_ms("Tue, 14 Nov 2023 22:13:20 GMT").unwrap();
        assert_eq!(ms_http, 1_700_000_000_000);

        let ms_iso = parse_rfc3339_to_epoch_ms("2023-11-14T22:13:20.456Z").unwrap();
        assert_eq!(ms_iso, 1_700_000_000_456);

        let ms_offset = parse_rfc3339_to_epoch_ms("2023-11-14T16:13:20-06:00").unwrap();
        assert_eq!(ms_offset, 1_700_000_000_000);
    }
}

//! 時間型の暦計算、文字列の解析、文字列への整形。
//!
//! DuckDB 2.0.1 の TIMESTAMP と TIMESTAMP WITH TIME ZONE に合わせて、プロレプティック・
//! グレゴリオ暦の暦計算、時刻文字列の解析、整形、`date_trunc` の切り捨てを扱う。
//! 依存クレートは使わず、`i64` のマイクロ秒だけで計算する。
//!
//! 基準:
//! - DuckDB 2.0.1 (コミット 8d78114e90) の TIMESTAMP と TIMESTAMPTZ の入出力
//! - 暦計算は Howard Hinnant の `days_from_civil` と `civil_from_days` と同じ式を使う

use alloc::format;
use alloc::string::String;
use core::fmt;

/// 1 秒のマイクロ秒数。
const MICROS_PER_SECOND: i64 = 1_000_000;
/// 1 分のマイクロ秒数。
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
/// 1 時間のマイクロ秒数。
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

/// 時間型の変換で起きたエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimeError {
    /// 文字列が時刻として解釈できない。
    InvalidFormat,
    /// 日時が `i64` のマイクロ秒で表せる範囲を超えた。
    OutOfRange,
}

impl fmt::Display for TimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => f.write_str("invalid timestamp format"),
            Self::OutOfRange => f.write_str("timestamp is out of range"),
        }
    }
}

impl core::error::Error for TimeError {}

/// 解析した日時の部品。
struct DateTimeFields {
    /// 1970-01-01 からの日数。
    days: i64,
    /// 1 日の中のマイクロ秒。
    micros_of_day: i64,
    /// タイムゾーンのオフセット (秒)。東側を正とする。
    offset_seconds: Option<i64>,
}

/// TIMESTAMP の文字列を、1970-01-01 00:00:00 からの naive マイクロ秒へ解析する。
///
/// 日付と時刻の区切りは空白または `T` を受け付ける。日付だけの場合は 00:00:00 と
/// する。数値オフセットと `Z` は DuckDB の TIMESTAMP と同じく無視する。タイムゾーン名は
/// 未対応として拒否する。
pub(crate) fn parse_timestamp(text: &str) -> Result<i64, TimeError> {
    let fields = parse_fields(text.trim())?;
    // 途中で `i64` の範囲を超えることがあるため、`i128` で計算してから戻す。
    let micros =
        i128::from(fields.days) * i128::from(MICROS_PER_DAY) + i128::from(fields.micros_of_day);
    i64::try_from(micros).map_err(|_| TimeError::OutOfRange)
}

/// TIMESTAMPTZ の文字列を、UTC の 1970-01-01 00:00:00 からのマイクロ秒へ解析する。
///
/// オフセットがなければ UTC として扱う。Ake はセッションのタイムゾーンを UTC に固定する
/// ため、オフセットを引いて UTC へ正規化する。タイムゾーン名は未対応として拒否する。
pub(crate) fn parse_timestamptz(text: &str) -> Result<i64, TimeError> {
    let fields = parse_fields(text.trim())?;
    // オフセットは東側を正とするため、UTC にするには引く。
    let micros = i128::from(fields.days) * i128::from(MICROS_PER_DAY)
        + i128::from(fields.micros_of_day)
        - i128::from(fields.offset_seconds.unwrap_or(0)) * i128::from(MICROS_PER_SECOND);
    i64::try_from(micros).map_err(|_| TimeError::OutOfRange)
}

/// 文字列から日時の部品を読む。
///
/// DuckDB 2.0.1 と同じく、年は 1〜6 桁、月と日と時と分と秒は 1〜2 桁を受け付ける。
/// 秒の小数部は 7 桁目以降を切り捨てる。小数部が空でも 0 として受け付ける。
fn parse_fields(text: &str) -> Result<DateTimeFields, TimeError> {
    let bytes = text.as_bytes();
    let mut index = 0usize;
    // 負の年は頭に `-` を付ける。DuckDB は `-1-01-01` のような書き方も受け付ける。
    let negative_year = bytes.get(index) == Some(&b'-');
    if negative_year {
        index += 1;
    }
    let mut year = parse_digits(bytes, &mut index, 6)?;
    if negative_year {
        year = -year;
    }
    expect_byte(bytes, &mut index, b'-')?;
    let month = parse_digits(bytes, &mut index, 2)?;
    expect_byte(bytes, &mut index, b'-')?;
    let day = parse_digits(bytes, &mut index, 2)?;
    // 日付の直後 (空白を挟んでもよい) に `(BC)` があれば紀元前とする。
    // DuckDB と同じく、紀元前の年は 1 から数えるため、`(BC)` の年 N は年 1 - N になる。
    let after_day = index;
    while bytes
        .get(index)
        .is_some_and(|byte| byte.is_ascii_whitespace())
    {
        index += 1;
    }
    if bytes
        .get(index..)
        .and_then(|rest| rest.get(..4))
        .is_some_and(|marker| marker.eq_ignore_ascii_case(b"(BC)"))
    {
        if negative_year || year == 0 {
            return Err(TimeError::InvalidFormat);
        }
        index += b"(BC)".len();
        year = 1 - year;
    } else {
        index = after_day;
    }
    // 月と日の範囲を確かめる。閏年は 400 年周期で判定する。
    let month_days = days_in_month(year, month).ok_or(TimeError::InvalidFormat)?;
    if day < 1 || day > month_days {
        return Err(TimeError::InvalidFormat);
    }
    let mut days = days_from_civil(year, month, day);
    let mut micros_of_day = 0i64;
    let mut offset_seconds = None;
    if index < bytes.len() {
        // 日付と時刻の区切りは T または空白だけを受け付ける。DuckDB と同じく、
        // 空白は連続していてもよい。小文字の t は DuckDB も拒否する。
        let separator = bytes[index];
        if separator == b'T' {
            index += 1;
        } else if separator.is_ascii_whitespace() {
            while bytes
                .get(index)
                .is_some_and(|byte| byte.is_ascii_whitespace())
            {
                index += 1;
            }
        } else {
            return Err(TimeError::InvalidFormat);
        }
        let hour = parse_digits(bytes, &mut index, 2)?;
        expect_byte(bytes, &mut index, b':')?;
        let minute = parse_digits(bytes, &mut index, 2)?;
        let mut second = 0i64;
        let mut micros = 0i64;
        if bytes.get(index) == Some(&b':') {
            index += 1;
            second = parse_digits(bytes, &mut index, 2)?;
            if bytes.get(index) == Some(&b'.') {
                index += 1;
                micros = parse_fraction(bytes, &mut index)?;
            }
        }
        // DuckDB は時刻とオフセットの間に空白を 1 つ置く書き方も受け付ける。
        if bytes.get(index) == Some(&b' ') {
            index += 1;
        }
        offset_seconds = parse_timezone(bytes, &mut index)?;
        // 時は 0〜23、分と秒は 0〜59 だけを受け付ける。閏秒 (60 秒) は拒否する。
        if hour > 24 || minute > 59 || second > 59 {
            return Err(TimeError::InvalidFormat);
        }
        if hour == 24 {
            // 24:00:00 だけを翌日の 00:00:00 として受け付ける。DuckDB と同じ振る舞い。
            if minute != 0 || second != 0 || micros != 0 {
                return Err(TimeError::InvalidFormat);
            }
            days = days.checked_add(1).ok_or(TimeError::OutOfRange)?;
        } else {
            micros_of_day = hour * MICROS_PER_HOUR
                + minute * MICROS_PER_MINUTE
                + second * MICROS_PER_SECOND
                + micros;
        }
    }
    Ok(DateTimeFields {
        days,
        micros_of_day,
        offset_seconds,
    })
}

/// 1 桁以上 `max` 桁以下の 10 進数字を読む。
///
/// `max` 桁を超えた位置に数字が続く場合は、区切り文字が無いものとして不正にする。
fn parse_digits(bytes: &[u8], index: &mut usize, max: usize) -> Result<i64, TimeError> {
    let start = *index;
    let mut value = 0i64;
    while let Some(&byte) = bytes.get(*index) {
        let Some(digit) = digit_value(byte) else {
            break;
        };
        if *index - start >= max {
            return Err(TimeError::InvalidFormat);
        }
        value = value * 10 + i64::from(digit);
        *index += 1;
    }
    if *index == start {
        Err(TimeError::InvalidFormat)
    } else {
        Ok(value)
    }
}

/// 固定桁数の 10 進数字を読む。
fn parse_fixed_digits(bytes: &[u8], index: &mut usize, count: usize) -> Result<i64, TimeError> {
    let end = index.checked_add(count).ok_or(TimeError::InvalidFormat)?;
    let slice = bytes.get(*index..end).ok_or(TimeError::InvalidFormat)?;
    let mut value = 0i64;
    for &byte in slice {
        let digit = digit_value(byte).ok_or(TimeError::InvalidFormat)?;
        value = value * 10 + i64::from(digit);
    }
    *index = end;
    Ok(value)
}

/// 指定した 1 バイトを消費する。
fn expect_byte(bytes: &[u8], index: &mut usize, expected: u8) -> Result<(), TimeError> {
    if bytes.get(*index) == Some(&expected) {
        *index += 1;
        Ok(())
    } else {
        Err(TimeError::InvalidFormat)
    }
}

/// ASCII 数字なら 0〜9 の値に直す。
fn digit_value(byte: u8) -> Option<u8> {
    if byte.is_ascii_digit() {
        Some(byte - b'0')
    } else {
        None
    }
}

/// 秒の小数部をマイクロ秒として読む。
///
/// 7 桁目以降は切り捨てる。小数点以下の数字が 1 つもない場合は 0 とする。
fn parse_fraction(bytes: &[u8], index: &mut usize) -> Result<i64, TimeError> {
    let mut value = 0i64;
    let mut significant = 0usize;
    while let Some(&byte) = bytes.get(*index) {
        let Some(digit) = digit_value(byte) else {
            break;
        };
        if significant < 6 {
            value = value * 10 + i64::from(digit);
            significant += 1;
        }
        // 7 桁目以降は読み飛ばす。
        *index += 1;
    }
    // 6 桁に満たない分は右を 0 で埋める。
    for _ in significant..6 {
        value *= 10;
    }
    Ok(value)
}

/// 時刻の後ろにあるタイムゾーンを読む。
///
/// `Z` と `±HH[:MM[:SS]]` を受け付け、オフセットを秒で返す。コロンなしの
/// `±HHMM` も DuckDB と同じく受け付ける。タイムゾーン名は未対応として拒否する。
/// 各成分は 2 桁で、0〜99 を受け付ける。DuckDB は 60 分や 60 秒を繰り上げて扱う。
fn parse_timezone(bytes: &[u8], index: &mut usize) -> Result<Option<i64>, TimeError> {
    let Some(&first) = bytes.get(*index) else {
        return Ok(None);
    };
    if first == b'Z' {
        *index += 1;
        if *index != bytes.len() {
            return Err(TimeError::InvalidFormat);
        }
        return Ok(Some(0));
    }
    if first != b'+' && first != b'-' {
        return Err(TimeError::InvalidFormat);
    }
    let sign = if first == b'+' { 1i64 } else { -1i64 };
    *index += 1;
    let hours = parse_fixed_digits(bytes, index, 2)?;
    let mut minutes = 0i64;
    let mut seconds = 0i64;
    if bytes.get(*index) == Some(&b':') {
        *index += 1;
        minutes = parse_fixed_digits(bytes, index, 2)?;
        if bytes.get(*index) == Some(&b':') {
            *index += 1;
            seconds = parse_fixed_digits(bytes, index, 2)?;
        }
    } else if bytes.get(*index).is_some_and(|byte| byte.is_ascii_digit()) {
        // コロンなしの HHMM も受け付ける。HHMMSS は DuckDB も拒否するため受け付けない。
        minutes = parse_fixed_digits(bytes, index, 2)?;
    }
    if *index != bytes.len() {
        return Err(TimeError::InvalidFormat);
    }
    Ok(Some(sign * (hours * 3600 + minutes * 60 + seconds)))
}

/// マイクロ秒を TIMESTAMP の文字列へ整形する。
pub(crate) fn format_timestamp(micros: i64) -> String {
    format_datetime(micros, false)
}

/// マイクロ秒を TIMESTAMPTZ の文字列へ整形する。
///
/// Ake は UTC 固定なので、末尾に `+00` を付ける。
pub(crate) fn format_timestamptz(micros: i64) -> String {
    format_datetime(micros, true)
}

/// マイクロ秒を DuckDB と同じ形式の文字列へ整形する。
///
/// 年が 1〜9999 は 4 桁、0 以下は 1 年ずらした 4 桁の紀元前の年と ` (BC)`、10000 以上は
/// 桁数そのままにする。` (BC)` は DuckDB と同じく日付の直後に置き、時刻より前に出す。
fn format_datetime(micros: i64, with_time_zone: bool) -> String {
    let (days, time_of_day) = split_micros(micros);
    let (year, month, day) = civil_from_days(days);
    let hour = time_of_day / MICROS_PER_HOUR;
    let minute = (time_of_day / MICROS_PER_MINUTE) % 60;
    let second = (time_of_day / MICROS_PER_SECOND) % 60;
    let micro = time_of_day % MICROS_PER_SECOND;
    let mut result = String::new();
    if year <= 0 {
        // 紀元前は 1 年から数えるため、年 0 は紀元前 1 年になる。
        result.push_str(&format!(
            "{:04}-{:02}-{:02} (BC) {:02}:{:02}:{:02}",
            1 - year,
            month,
            day,
            hour,
            minute,
            second
        ));
    } else if year <= 9999 {
        result.push_str(&format!(
            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
        ));
    } else {
        result.push_str(&format!(
            "{year}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
        ));
    }
    // 小数秒は末尾の 0 を削り、0 なら小数点を付けない。
    if micro != 0 {
        let fraction = format!("{micro:06}");
        result.push('.');
        result.push_str(fraction.trim_end_matches('0'));
    }
    if with_time_zone {
        result.push_str("+00");
    }
    result
}

/// マイクロ秒を日数と 1 日の中のマイクロ秒へ分ける。
///
/// 負の値でも 1 日の中のマイクロ秒が 0 以上になるよう、床方向へ丸める。
fn split_micros(micros: i64) -> (i64, i64) {
    (
        micros.div_euclid(MICROS_PER_DAY),
        micros.rem_euclid(MICROS_PER_DAY),
    )
}

/// 年月日から 1970-01-01 からの日数を返す。
///
/// プロレプティック・グレゴリオ暦で、年 0 以下も扱える。
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    // 1 月と 2 月は前年の 3 月から数える。
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// 1970-01-01 からの日数から年月日を返す。
///
/// プロレプティック・グレゴリオ暦で、年 0 以下も扱える。
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    } / 146_097;
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// 1970-01-01 からの日数の曜日を返す。
///
/// 月曜を 0、日曜を 6 とする。1970-01-01 は木曜日なので、月曜始まりにするため 3 を足す。
fn weekday_from_days(days: i64) -> i64 {
    (days + 3).rem_euclid(7)
}

/// 閏年かどうかを返す。
///
/// 400 年周期で判定する。1900 年と 2100 年は非閏年、2000 年は閏年になる。
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// 年月の日数を返す。月が 1〜12 でなければ `None` を返す。
fn days_in_month(year: i64, month: i64) -> Option<i64> {
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    Some(days)
}

/// ミリ秒をマイクロ秒へ変換する。オーバーフローはエラーにする。
pub(crate) fn millis_to_micros(millis: i64) -> Result<i64, TimeError> {
    millis.checked_mul(1_000).ok_or(TimeError::OutOfRange)
}

/// 秒 (浮動小数点) を最近傍への偶数丸めでマイクロ秒へ変換する。
///
/// DuckDB の `to_timestamp` と同じく、`seconds * 1_000_000.0` を最近傍への偶数丸めで
/// 整数にする。NaN と無限大と範囲外はエラーにする。
pub(crate) fn seconds_to_micros(seconds: f64) -> Result<i64, TimeError> {
    if !seconds.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    round_ties_even(seconds * 1_000_000.0)
}

/// 浮動小数点を最近傍への偶数丸めで `i64` にする。
///
/// `no_std` では `f64::round_ties_even` が使えないため、0 方向への切り捨てと小数部の
/// 比較で同じ結果を求める。NaN と無限大と範囲外はエラーにする。
fn round_ties_even(value: f64) -> Result<i64, TimeError> {
    if !value.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    // i64::MAX を f64 にすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if value < i64::MIN as f64 || value >= 9_223_372_036_854_775_808.0 {
        return Err(TimeError::OutOfRange);
    }
    // 0 方向へ切り捨てた整数と、その小数部に分ける。
    let truncated = value as i64;
    let fraction = value - truncated as f64;
    let rounded = if fraction > 0.5 {
        truncated.checked_add(1)
    } else if fraction < -0.5 {
        truncated.checked_sub(1)
    } else if fraction == 0.5 {
        // ちょうど半分のときは偶数側へ丸める。
        if truncated % 2 == 0 {
            Some(truncated)
        } else {
            truncated.checked_add(1)
        }
    } else if fraction == -0.5 {
        if truncated % 2 == 0 {
            Some(truncated)
        } else {
            truncated.checked_sub(1)
        }
    } else {
        Some(truncated)
    };
    rounded.ok_or(TimeError::OutOfRange)
}

/// `date_trunc` の切り捨て単位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateTruncPart {
    /// 千年紀。
    Millennium,
    /// 世紀。
    Century,
    /// 十年。
    Decade,
    /// 年。
    Year,
    /// 四半期。
    Quarter,
    /// 月。
    Month,
    /// 週 (月曜始まり)。
    Week,
    /// 日。
    Day,
    /// 時。
    Hour,
    /// 分。
    Minute,
    /// 秒。
    Second,
    /// ミリ秒。
    Millisecond,
    /// マイクロ秒。
    Microsecond,
}

impl DateTruncPart {
    /// 単位名から切り捨て単位を返す。
    ///
    /// 大文字小文字を無視し、DuckDB の別名も受け付ける。該当しなければ `None` を返す。
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        let normalized = name.to_ascii_lowercase();
        let part = match normalized.as_str() {
            // DuckDB 2.0.1 が受理する別名をすべて受け付ける。
            "millennium" | "millennia" | "mil" | "millenium" => Self::Millennium,
            "century" | "centuries" | "c" | "cent" => Self::Century,
            "decade" | "decades" | "dec" | "decs" => Self::Decade,
            "year" | "years" | "y" | "yr" | "yrs" => Self::Year,
            "quarter" | "quarters" => Self::Quarter,
            "month" | "months" | "mon" | "mons" => Self::Month,
            "week" | "weeks" | "w" => Self::Week,
            "day" | "days" | "d" | "dayofweek" | "dow" => Self::Day,
            "hour" | "hours" | "h" | "hr" | "hrs" => Self::Hour,
            "minute" | "minutes" | "min" | "mins" | "m" => Self::Minute,
            "second" | "seconds" | "s" | "sec" | "secs" | "epoch" => Self::Second,
            "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" => Self::Millisecond,
            "microsecond" | "microseconds" | "us" | "usec" | "usecs" => Self::Microsecond,
            _ => return None,
        };
        Some(part)
    }

    /// マイクロ秒をこの単位で切り捨てる。
    ///
    /// 負の値でも床方向へ切り捨てる。暦計算は日付単位、時刻の切り捨ては 1 日の中の
    /// マイクロ秒に対して行う。結果が `i64` の範囲を超える場合はエラーにする。
    pub(crate) fn truncate(self, micros: i64) -> Result<i64, TimeError> {
        let (days, time_of_day) = split_micros(micros);
        match self {
            Self::Microsecond => Ok(micros),
            // 1 日の中のマイクロ秒は 0 以上なので、余りを引くだけで床方向に切り捨てられる。
            Self::Millisecond => micros
                .checked_sub(time_of_day % 1_000)
                .ok_or(TimeError::OutOfRange),
            Self::Second => micros
                .checked_sub(time_of_day % MICROS_PER_SECOND)
                .ok_or(TimeError::OutOfRange),
            Self::Minute => micros
                .checked_sub(time_of_day % MICROS_PER_MINUTE)
                .ok_or(TimeError::OutOfRange),
            Self::Hour => micros
                .checked_sub(time_of_day % MICROS_PER_HOUR)
                .ok_or(TimeError::OutOfRange),
            Self::Day => days
                .checked_mul(MICROS_PER_DAY)
                .ok_or(TimeError::OutOfRange),
            Self::Week => {
                // 月曜始まりの週の初日へ切り捨てる。
                let weekday = weekday_from_days(days);
                let monday = days.checked_sub(weekday).ok_or(TimeError::OutOfRange)?;
                monday
                    .checked_mul(MICROS_PER_DAY)
                    .ok_or(TimeError::OutOfRange)
            }
            Self::Decade | Self::Century | Self::Millennium => {
                let (year, _, _) = civil_from_days(days);
                // DuckDB は年をその単位の桁数で 0 方向へ切り捨てる。年 1 を世紀で
                // 切り捨てると年 0 (紀元前 1 年) になり、負の年も 0 方向へ寄る。
                let width = match self {
                    Self::Decade => 10,
                    Self::Century => 100,
                    Self::Millennium => 1_000,
                    _ => 1,
                };
                let start_year = year - year % width;
                days_from_civil(start_year, 1, 1)
                    .checked_mul(MICROS_PER_DAY)
                    .ok_or(TimeError::OutOfRange)
            }
            Self::Month => {
                let (year, month, _) = civil_from_days(days);
                days_from_civil(year, month, 1)
                    .checked_mul(MICROS_PER_DAY)
                    .ok_or(TimeError::OutOfRange)
            }
            Self::Quarter => {
                let (year, month, _) = civil_from_days(days);
                // 1 月から 3 ヶ月ごとの四半期の初月へ切り捨てる。
                let quarter_month = ((month - 1) / 3) * 3 + 1;
                days_from_civil(year, quarter_month, 1)
                    .checked_mul(MICROS_PER_DAY)
                    .ok_or(TimeError::OutOfRange)
            }
            Self::Year => {
                let (year, _, _) = civil_from_days(days);
                days_from_civil(year, 1, 1)
                    .checked_mul(MICROS_PER_DAY)
                    .ok_or(TimeError::OutOfRange)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DateTruncPart, TimeError, civil_from_days, days_from_civil, format_timestamp,
        format_timestamptz, parse_timestamp, parse_timestamptz, seconds_to_micros,
        weekday_from_days,
    };

    #[test]
    fn civil_conversion_round_trips_across_eras() {
        // 年 0 や紀元前を含む暦で、日数と年月日の変換が往復する
        let cases = [
            (1970, 1, 1, 0),
            (2024, 1, 1, 19_723),
            (2024, 2, 29, 19_782),
            (2000, 2, 29, 11_016),
            (1900, 3, 1, -25_508),
            (0, 1, 1, -719_528),
            (-1, 12, 31, -719_529),
            (10_000, 1, 1, 2_932_897),
        ];
        for (year, month, day, expected_days) in cases {
            assert_eq!(
                days_from_civil(year, month, day),
                expected_days,
                "日数: {year}-{month}-{day}"
            );
            assert_eq!(
                civil_from_days(expected_days),
                (year, month, day),
                "年月日: {expected_days}"
            );
        }
    }

    #[test]
    fn weekday_starts_on_monday() {
        // 1970-01-01 は木曜日で、月曜を 0 とする
        assert_eq!(weekday_from_days(0), 3, "1970-01-01 は木曜日");
        // 2024-05-17 は金曜日
        let friday = days_from_civil(2024, 5, 17);
        assert_eq!(weekday_from_days(friday), 4, "2024-05-17 は金曜日");
        // 2024-05-20 は月曜日
        let monday = days_from_civil(2024, 5, 20);
        assert_eq!(weekday_from_days(monday), 0, "2024-05-20 は月曜日");
    }

    #[test]
    fn parsing_rejects_invalid_dates_and_times() {
        // 暦として不正な日付と時刻を拒否する
        for text in [
            "2024-02-30",
            "1900-02-29",
            "2024-13-01",
            "2024-00-01",
            "2024-01-00",
            "2024-01-01 23:59:60",
            "2024-01-01 24:00:01",
            "2024-01-01 24:00:00.000001",
            "2024-01-01 25:00:00",
            "2024-01-01 12:60:00",
            "2024-01-01 12:00:00 Europe/Berlin",
            "2024-01-01Z",
            "2024-01-01t12:00:00",
            "2024-01-01 12:00:00z",
            "2024-01-01 12:00:00+2",
            "2024-01-01 12:00:00+02:0",
            "2024-01-01 12:00:00+100:00",
            "2024-001-01",
            "2024-01-001",
        ] {
            assert_eq!(
                parse_timestamp(text),
                Err(TimeError::InvalidFormat),
                "不正な日時を拒否する: {text}"
            );
        }
    }

    #[test]
    fn parsing_handles_leap_years_and_next_day_midnight() {
        // 2000 年は閏年、2024 年も閏年、1900 年は非閏年
        assert_eq!(
            parse_timestamp("2000-02-29"),
            Ok(951_782_400_000_000),
            "2000-02-29 を受け付ける"
        );
        assert_eq!(
            parse_timestamp("2024-02-29"),
            Ok(1_709_164_800_000_000),
            "2024-02-29 を受け付ける"
        );
        // 24:00:00 は翌日の 00:00:00 になる
        assert_eq!(
            parse_timestamp("2024-01-01 24:00:00"),
            parse_timestamp("2024-01-02"),
            "24:00:00 は翌日"
        );
        // 年 0000 も受理する
        assert_eq!(
            parse_timestamp("0000-01-01"),
            Ok(-62_167_219_200_000_000),
            "年 0000 を受け付ける"
        );
    }

    #[test]
    fn parsing_accepts_flexible_fields_and_large_years() {
        // DuckDB と同じく、1 桁の月日時分秒と 5 桁以上の年を受け付ける
        let expected = parse_timestamp("2024-01-02 03:04:05").expect("解析できる");
        for text in ["2024-1-2 3:4:5", "2024-01-02 3:04:05", "2024-1-02 03:4:05"] {
            assert_eq!(
                parse_timestamp(text),
                Ok(expected),
                "1 桁のフィールドを受け付ける: {text}"
            );
        }
        // 2 桁の年も受け付ける
        assert_eq!(
            parse_timestamp("24-01-01"),
            parse_timestamp("0024-01-01"),
            "2 桁の年"
        );
        // 5 桁の年も整形できる
        assert_eq!(
            format_timestamp(parse_timestamp("10000-01-01").expect("解析できる")),
            "10000-01-01 00:00:00",
            "5 桁の年"
        );
        // 小数点以下の数字が空でも 0 として受け付ける
        assert_eq!(
            parse_timestamp("2024-01-01 12:00:00."),
            parse_timestamp("2024-01-01 12:00:00"),
            "空の小数部"
        );
    }

    #[test]
    fn parsing_accepts_bc_years() {
        // 紀元前の年は 1 から数えるため、`(BC)` の年 1 は年 0 になる
        assert_eq!(
            parse_timestamp("0001-01-01 (BC)"),
            parse_timestamp("0000-01-01"),
            "紀元前 1 年は年 0"
        );
        assert_eq!(
            parse_timestamp("0001-01-01 (bc)"),
            parse_timestamp("0000-01-01"),
            "小文字の (bc) も受け付ける"
        );
        assert_eq!(
            parse_timestamp("0002-01-01 (BC) 00:00:00"),
            parse_timestamp("-1-01-01"),
            "紀元前 2 年は年 -1"
        );
        assert_eq!(
            format_timestamp(parse_timestamp("0002-01-01 (BC) 00:00:00").expect("解析できる")),
            "0002-01-01 (BC) 00:00:00",
            "紀元前の年を整形できる"
        );
        // 年 0 は閏年であり、紀元前 1 年 2 月 29 日が存在する
        assert_eq!(
            parse_timestamp("0001-02-29 (BC)"),
            parse_timestamp("0000-02-29"),
            "紀元前 1 年は閏年"
        );
        // 負の年を `(BC)` と併用する書き方と、紀元前 0 年は拒否する
        for text in ["0000-01-01 (BC)", "-1-01-01 (BC)"] {
            assert_eq!(
                parse_timestamp(text),
                Err(TimeError::InvalidFormat),
                "不正な紀元前の年を拒否する: {text}"
            );
        }
    }

    #[test]
    fn formatting_and_parsing_round_trip_at_the_i64_edges() {
        // 整形した結果を読み戻しても、i64 の端の値が変わらない
        for micros in [i64::MIN, i64::MAX] {
            assert_eq!(
                parse_timestamp(&format_timestamp(micros)),
                Ok(micros),
                "TIMESTAMP の端の値を往復できる: {micros}"
            );
            assert_eq!(
                parse_timestamptz(&format_timestamptz(micros)),
                Ok(micros),
                "TIMESTAMPTZ の端の値を往復できる: {micros}"
            );
        }
    }

    #[test]
    fn parsing_ignores_or_applies_offsets() {
        // TIMESTAMP はオフセットを無視し、TIMESTAMPTZ は UTC へ正規化する
        assert_eq!(
            parse_timestamp("2024-01-01 12:00:00+02:00"),
            parse_timestamp("2024-01-01 12:00:00"),
            "TIMESTAMP はオフセットを無視する"
        );
        assert_eq!(
            parse_timestamptz("2024-01-01 12:00:00+02:00"),
            parse_timestamp("2024-01-01 10:00:00"),
            "TIMESTAMPTZ はオフセットを引く"
        );
        assert_eq!(
            parse_timestamptz("2024-01-01 12:00:00"),
            parse_timestamp("2024-01-01 12:00:00"),
            "オフセットがなければ UTC として扱う"
        );
        // コロンなしの HHMM も受け付ける
        assert_eq!(
            parse_timestamptz("2024-01-01 12:00:00+0200"),
            parse_timestamp("2024-01-01 10:00:00"),
            "HHMM のオフセット"
        );
        // 60 分や 60 秒も DuckDB と同じく繰り上げて扱う
        assert_eq!(
            parse_timestamptz("2024-01-01 12:00:00+00:60"),
            parse_timestamp("2024-01-01 11:00:00"),
            "60 分のオフセット"
        );
        assert_eq!(
            parse_timestamptz("2024-01-01 12:00:00+00:00:60"),
            parse_timestamp("2024-01-01 11:59:00"),
            "60 秒のオフセット"
        );
    }

    #[test]
    fn parsing_accepts_flexible_date_time_separators() {
        // T と連続する空白を日付と時刻の区切りとして受け付ける
        let expected = parse_timestamp("2024-01-01 12:00:00").expect("解析できる");
        for text in [
            "2024-01-01T12:00:00",
            "2024-01-01  12:00:00",
            "2024-01-01\t12:00:00",
        ] {
            assert_eq!(
                parse_timestamp(text),
                Ok(expected),
                "日付と時刻の区切りを受け付ける: {text:?}"
            );
        }
    }

    #[test]
    fn formatting_matches_duckdb() {
        // 整形は DuckDB の出力と同じにする
        assert_eq!(
            format_timestamp(parse_timestamp("2024-01-01 12:34:56.100000").expect("解析できる")),
            "2024-01-01 12:34:56.1",
            "小数秒の末尾の 0 を削る"
        );
        assert_eq!(
            format_timestamp(parse_timestamp("2024-01-01").expect("解析できる")),
            "2024-01-01 00:00:00",
            "秒がない場合は 00:00:00"
        );
        assert_eq!(
            format_timestamptz(parse_timestamp("2024-01-01 12:00:00").expect("解析できる")),
            "2024-01-01 12:00:00+00",
            "TIMESTAMPTZ は +00 を付ける"
        );
        assert_eq!(
            format_timestamp(parse_timestamp("0000-01-01").expect("解析できる")),
            "0001-01-01 (BC) 00:00:00",
            "年 0 は紀元前 1 年"
        );
        assert_eq!(
            format_timestamp(parse_timestamp("0001-01-01").expect("解析できる")),
            "0001-01-01 00:00:00",
            "年 1 は紀元前ではない"
        );
        // i64 の範囲で暦に変換できる限り、5 桁の年も整形できる
        let year_10000 = parse_timestamp("9999-12-31 23:59:59").expect("解析できる") + 1_000_000;
        assert_eq!(
            format_timestamp(year_10000),
            "10000-01-01 00:00:00",
            "年 10000 は 5 桁"
        );
    }

    #[test]
    fn seconds_are_rounded_to_nearest_even() {
        // DuckDB で確認した丸めの例
        assert_eq!(seconds_to_micros(0.000_000_5), Ok(0), "0.5 は偶数へ丸める");
        assert_eq!(seconds_to_micros(0.000_001_5), Ok(2), "1.5 は偶数へ丸める");
        assert_eq!(
            seconds_to_micros(-0.000_001_5),
            Ok(-2),
            "-1.5 は偶数へ丸める"
        );
        assert_eq!(seconds_to_micros(1.0), Ok(1_000_000), "1 秒");
        // NaN と無限大と範囲外はエラー
        assert_eq!(
            seconds_to_micros(f64::NAN),
            Err(TimeError::OutOfRange),
            "NaN を拒否する"
        );
        assert_eq!(
            seconds_to_micros(f64::INFINITY),
            Err(TimeError::OutOfRange),
            "無限大を拒否する"
        );
        assert_eq!(
            seconds_to_micros(1e20),
            Err(TimeError::OutOfRange),
            "範囲外を拒否する"
        );
    }

    #[test]
    fn date_trunc_truncates_negative_values_toward_floor() {
        // 負の値でも床方向へ切り捨てる
        let micros = parse_timestamp("1969-12-31 23:59:59.999999").expect("解析できる");
        assert_eq!(
            DateTruncPart::Day.truncate(micros),
            parse_timestamp("1969-12-31"),
            "日へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Month.truncate(micros),
            parse_timestamp("1969-12-01"),
            "月へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Year.truncate(micros),
            parse_timestamp("1969-01-01"),
            "年へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Hour.truncate(micros),
            parse_timestamp("1969-12-31 23:00:00"),
            "時へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Second.truncate(micros),
            parse_timestamp("1969-12-31 23:59:59"),
            "秒へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Millisecond.truncate(micros),
            parse_timestamp("1969-12-31 23:59:59.999"),
            "ミリ秒へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Microsecond.truncate(micros),
            Ok(micros),
            "マイクロ秒は変えない"
        );
        // 週は月曜始まり
        let sunday = parse_timestamp("2024-05-19 13:45:30").expect("解析できる");
        assert_eq!(
            DateTruncPart::Week.truncate(sunday),
            parse_timestamp("2024-05-13"),
            "週は月曜始まり"
        );
        // 世紀、十年、千年紀は年をその単位の桁数で 0 方向へ切り捨てる
        let year_2024 = parse_timestamp("2024-05-17 13:45:30").expect("解析できる");
        assert_eq!(
            DateTruncPart::Decade.truncate(year_2024),
            parse_timestamp("2020-01-01"),
            "十年へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Century.truncate(year_2024),
            parse_timestamp("2000-01-01"),
            "世紀へ切り捨てる"
        );
        assert_eq!(
            DateTruncPart::Millennium.truncate(year_2024),
            parse_timestamp("2000-01-01"),
            "千年紀へ切り捨てる"
        );
        // 年 1 を世紀へ切り捨てると年 0 になる
        assert_eq!(
            DateTruncPart::Century.truncate(parse_timestamp("0001-01-01").expect("解析できる")),
            parse_timestamp("0000-01-01"),
            "年 1 の世紀は年 0"
        );
        // 負の年も 0 方向へ切り捨てる。紀元前 2 年は年 -1 であり、世紀は年 0 になる
        let year_minus_one = parse_timestamp("0002-01-01 (BC)").expect("解析できる");
        assert_eq!(
            DateTruncPart::Century.truncate(year_minus_one),
            parse_timestamp("0000-01-01"),
            "年 -1 の世紀は年 0"
        );
        assert_eq!(
            DateTruncPart::Decade.truncate(year_minus_one),
            parse_timestamp("0000-01-01"),
            "年 -1 の十年は年 0"
        );
        assert_eq!(
            DateTruncPart::Millennium.truncate(year_minus_one),
            parse_timestamp("0000-01-01"),
            "年 -1 の千年紀は年 0"
        );
    }

    #[test]
    fn date_trunc_accepts_duckdb_aliases() {
        // DuckDB 2.0.1 の CLI で確認した別名を受理する
        for (names, part) in [
            (
                &["millennium", "millennia", "mil", "millenium"][..],
                DateTruncPart::Millennium,
            ),
            (
                &["century", "centuries", "c", "cent"][..],
                DateTruncPart::Century,
            ),
            (
                &["decade", "decades", "dec", "decs"][..],
                DateTruncPart::Decade,
            ),
            (
                &["year", "years", "y", "yr", "yrs"][..],
                DateTruncPart::Year,
            ),
            (&["quarter", "quarters"][..], DateTruncPart::Quarter),
            (
                &["month", "months", "mon", "mons"][..],
                DateTruncPart::Month,
            ),
            (&["week", "weeks", "w"][..], DateTruncPart::Week),
            (
                &["day", "days", "d", "dayofweek", "dow"][..],
                DateTruncPart::Day,
            ),
            (
                &["hour", "hours", "h", "hr", "hrs"][..],
                DateTruncPart::Hour,
            ),
            (
                &["minute", "minutes", "min", "mins", "m"][..],
                DateTruncPart::Minute,
            ),
            (
                &["second", "seconds", "s", "sec", "secs", "epoch"][..],
                DateTruncPart::Second,
            ),
            (
                &["millisecond", "milliseconds", "ms", "msec", "msecs"][..],
                DateTruncPart::Millisecond,
            ),
            (
                &["microsecond", "microseconds", "us", "usec", "usecs"][..],
                DateTruncPart::Microsecond,
            ),
        ] {
            for name in names {
                assert_eq!(
                    DateTruncPart::from_name(name),
                    Some(part),
                    "別名を受け付ける: {name}"
                );
            }
        }
    }

    #[test]
    fn formatting_handles_the_extreme_i64_values() {
        // i64 の端でも暦へ変換して整形できる
        assert_eq!(
            format_timestamp(i64::MIN),
            "290309-12-21 (BC) 19:59:05.224192",
            "i64::MIN は紀元前の 6 桁の年になる"
        );
        assert_eq!(
            format_timestamp(i64::MAX),
            "294247-01-10 04:00:54.775807",
            "i64::MAX は 6 桁の年になる"
        );
        assert_eq!(
            format_timestamptz(i64::MIN),
            "290309-12-21 (BC) 19:59:05.224192+00",
            "TIMESTAMPTZ は +00 を付ける"
        );
    }

    #[test]
    fn date_trunc_reports_overflow_at_the_edges() {
        // i64::MIN を切り捨てると結果が i64 の範囲を下回るためエラーにする
        for part in [
            DateTruncPart::Millisecond,
            DateTruncPart::Second,
            DateTruncPart::Minute,
            DateTruncPart::Hour,
            DateTruncPart::Day,
            DateTruncPart::Week,
            DateTruncPart::Month,
            DateTruncPart::Quarter,
            DateTruncPart::Year,
        ] {
            assert_eq!(
                part.truncate(i64::MIN),
                Err(TimeError::OutOfRange),
                "i64::MIN の切り捨ては範囲外になる: {part:?}"
            );
        }
        // 世紀、十年、千年紀は負の年を 0 方向へ切り捨てるため、範囲内に収まる
        for part in [
            DateTruncPart::Millennium,
            DateTruncPart::Century,
            DateTruncPart::Decade,
        ] {
            assert!(
                part.truncate(i64::MIN).is_ok(),
                "i64::MIN の切り捨ては範囲内になる: {part:?}"
            );
        }
        // マイクロ秒は切り捨てないのでそのまま返す
        assert_eq!(
            DateTruncPart::Microsecond.truncate(i64::MIN),
            Ok(i64::MIN),
            "マイクロ秒は範囲外でもそのまま"
        );
    }
}

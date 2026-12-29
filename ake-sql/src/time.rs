//! 時間型の暦計算、文字列の解析、文字列への整形。
//!
//! DuckDB 2.0.1 の TIMESTAMP と TIMESTAMP WITH TIME ZONE に合わせて、プロレプティック・
//! グレゴリオ暦の暦計算、時刻文字列の解析、整形、時間関数の成分抽出、切り捨て、差の計算を
//! 扱う。
//! 依存クレートは使わず、`i64` のマイクロ秒だけで計算する。
//!
//! 基準:
//! - DuckDB 2.0.1 (コミット 8d78114e90) の TIMESTAMP と TIMESTAMPTZ の入出力
//! - 暦計算は Howard Hinnant の `days_from_civil` と `civil_from_days` と同じ式を使う

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use crate::interval::Interval;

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
    /// 日付または時刻の成分が範囲外。
    InvalidDate,
    /// 日時が `i64` のマイクロ秒で表せる範囲を超えた。
    OutOfRange,
}

impl fmt::Display for TimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => f.write_str("invalid timestamp format"),
            Self::InvalidDate => f.write_str("invalid date or time"),
            Self::OutOfRange => f.write_str("timestamp is out of range"),
        }
    }
}

impl core::error::Error for TimeError {}

/// `strftime` の書式で起きたエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StrftimeError;

impl fmt::Display for StrftimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid strftime format")
    }
}

impl core::error::Error for StrftimeError {}

/// `strptime` の解析で起きたエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StrptimeError {
    /// 書式が不正。
    InvalidFormat,
    /// 入力が書式に一致しない、または日付として無効。
    InvalidInput,
    /// 未対応の指定子。
    Unsupported,
}

impl fmt::Display for StrptimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => f.write_str("invalid strptime format"),
            Self::InvalidInput => f.write_str("invalid timestamp input for strptime format"),
            Self::Unsupported => {
                f.write_str("strptime does not support %n, %Z, infinity, or -infinity")
            }
        }
    }
}

impl core::error::Error for StrptimeError {}

/// `strptime` の解析結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StrptimeResult {
    /// 1970-01-01 00:00:00 からのマイクロ秒。
    ///
    /// 書式に UTC オフセットがある場合は UTC へ正規化した値になる。
    pub(crate) micros: i64,
    /// 書式に UTC オフセットまたはタイムゾーン名があるか。
    pub(crate) is_timestamptz: bool,
}

/// 解析した日時の部品。
struct DateTimeFields {
    /// 1970-01-01 からの日数。
    days: i64,
    /// 24 時の繰り上げを適用する前の日付 (1970-01-01 からの日数)。
    date_days: i64,
    /// 1 日の中のマイクロ秒。
    micros_of_day: i64,
    /// 時刻部分のマイクロ秒。24 時は 24 時間。
    raw_time_micros: i64,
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

/// DATE の文字列を、1970-01-01 からの日数へ解析する。
///
/// DuckDB と同じく、日付の後ろに時刻やオフセットが付いていても日付だけを使う。
/// 時刻は 24 時ちょうどでも翌日へ繰り上げず、元の日付を返す。
pub(crate) fn parse_date(text: &str) -> Result<i32, TimeError> {
    let fields = parse_fields(text.trim())?;
    date_days_from_i64(fields.date_days)
}

/// TIME の文字列を、真夜中からのマイクロ秒へ解析する。
///
/// DuckDB と同じく、先頭に日付を書いてもよく、日付だけなら 00:00:00 として扱う。
/// 日付を書かない場合は、日付を補ってから同じ解析器に通す。
pub(crate) fn parse_time(text: &str) -> Result<i64, TimeError> {
    let text = text.trim();
    if let Ok(fields) = parse_fields(text) {
        return Ok(fields.raw_time_micros);
    }
    let prefixed = format!("1970-01-01 {text}");
    let fields = parse_fields(&prefixed)?;
    Ok(fields.raw_time_micros)
}

/// 文字列から日時の部品を読む。
///
/// 年は 1〜7 桁、月と日と時と分と秒は 1〜2 桁を受け付ける。
/// 秒の小数部は 7 桁目以降を切り捨てる。小数部が空でも 0 として受け付ける。
fn parse_fields(text: &str) -> Result<DateTimeFields, TimeError> {
    let bytes = text.as_bytes();
    let mut index = 0usize;
    // 負の年は頭に `-` を付ける。DuckDB は `-1-01-01` のような書き方も受け付ける。
    let negative_year = bytes.get(index) == Some(&b'-');
    if negative_year {
        index += 1;
    }
    let mut year = parse_digits(bytes, &mut index, 7)?;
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
    let date_days = days;
    let mut micros_of_day = 0i64;
    let mut raw_time_micros = 0i64;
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
        // DuckDB と同じく、コロンの直後に数字がなければ分を 0 とする。
        // 2 つ目のコロンが続く場合は分を省略したものとして、秒は読まない。
        let minute_present = bytes.get(index).is_some_and(|byte| byte.is_ascii_digit());
        let minute = if minute_present {
            parse_digits(bytes, &mut index, 2)?
        } else {
            0
        };
        let mut second = 0i64;
        let mut micros = 0i64;
        if minute_present && bytes.get(index) == Some(&b':') {
            index += 1;
            let second_present = bytes.get(index).is_some_and(|byte| byte.is_ascii_digit());
            if second_present {
                second = parse_digits(bytes, &mut index, 2)?;
            }
            if second_present && bytes.get(index) == Some(&b'.') {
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
        let raw_time = hour * MICROS_PER_HOUR
            + minute * MICROS_PER_MINUTE
            + second * MICROS_PER_SECOND
            + micros;
        raw_time_micros = raw_time;
        if hour == 24 {
            // 24:00:00 だけを翌日の 00:00:00 として受け付ける。DuckDB と同じ振る舞い。
            if minute != 0 || second != 0 || micros != 0 {
                return Err(TimeError::InvalidFormat);
            }
            days = days.checked_add(1).ok_or(TimeError::OutOfRange)?;
        } else {
            micros_of_day = raw_time;
        }
    }
    Ok(DateTimeFields {
        days,
        date_days,
        micros_of_day,
        raw_time_micros,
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

/// 1970-01-01 からの日数を DATE の文字列へ整形する。
///
/// DuckDB と同じく、年が 1〜9999 は 4 桁、0 以下は紀元前として表示し、10000 以上は
/// 桁数そのままにする。
pub(crate) fn format_date(days: i32) -> String {
    let (year, month, day) = civil_from_days(i64::from(days));
    if year <= 0 {
        format!("{:04}-{:02}-{:02} (BC)", 1 - year, month, day)
    } else if year <= 9_999 {
        format!("{year:04}-{month:02}-{day:02}")
    } else {
        format!("{year}-{month:02}-{day:02}")
    }
}

/// 真夜中からのマイクロ秒を TIME の文字列へ整形する。
///
/// 小数秒は末尾の 0 を削り、0 なら小数点を付けない。24 時間は `24:00:00` になる。
pub(crate) fn format_time(micros: i64) -> String {
    let hour = micros / MICROS_PER_HOUR;
    let minute = (micros / MICROS_PER_MINUTE) % 60;
    let second = (micros / MICROS_PER_SECOND) % 60;
    let micro = micros % MICROS_PER_SECOND;
    let mut result = format!("{hour:02}:{minute:02}:{second:02}");
    if micro != 0 {
        let fraction = format!("{micro:06}");
        result.push('.');
        result.push_str(fraction.trim_end_matches('0'));
    }
    result
}

/// DATE の日数を、1970-01-01 00:00:00 からのマイクロ秒へ変換する。
pub(crate) fn date_to_micros(days: i32) -> Result<i64, TimeError> {
    days_to_micros(i64::from(days))
}

/// 1970-01-01 からの日数を、1970-01-01 00:00:00 からのマイクロ秒へ変換する。
fn days_to_micros(days: i64) -> Result<i64, TimeError> {
    let micros = i128::from(days) * i128::from(MICROS_PER_DAY);
    i64::try_from(micros).map_err(|_| TimeError::OutOfRange)
}

/// DATE の日数を、1970-01-01 00:00:00 からのマイクロ秒数へ変換する。
///
/// DuckDB の `epoch_us(DATE)` と同じく、DATE の範囲全体を扱える場合は
/// マイクロ秒を `BIGINT` で返し、範囲を超える場合はエラーにする。
pub(crate) fn date_epoch_us(days: i32) -> Result<i64, TimeError> {
    days_to_micros(i64::from(days))
}

/// DATE の日数を、1970-01-01 00:00:00 からのナノ秒数へ変換する。
pub(crate) fn date_epoch_ns(days: i32) -> Result<i64, TimeError> {
    date_epoch_us(days)?
        .checked_mul(1_000)
        .ok_or(TimeError::OutOfRange)
}

/// INTERVAL を、1 か月を 30 日、1 日を 24 時間としてマイクロ秒へ換算する。
fn interval_to_micros(interval: &Interval) -> Result<i64, TimeError> {
    let months = i128::from(interval.months()) * 30 * i128::from(MICROS_PER_DAY);
    let days = i128::from(interval.days()) * i128::from(MICROS_PER_DAY);
    let total = months
        .checked_add(days)
        .and_then(|value| value.checked_add(i128::from(interval.micros())))
        .ok_or(TimeError::OutOfRange)?;
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// INTERVAL を、1970-01-01 00:00:00 からのマイクロ秒数へ換算する。
///
/// DuckDB の `epoch_us(INTERVAL)` と同じく、1 か月を 30 日、1 日を 24 時間として
/// 換算する。結果が `BIGINT` の範囲を超える場合はエラーにする。
pub(crate) fn interval_epoch_us(interval: &Interval) -> Result<i64, TimeError> {
    interval_to_micros(interval)
}

/// INTERVAL を、1970-01-01 00:00:00 からのナノ秒数へ換算する。
pub(crate) fn interval_epoch_ns(interval: &Interval) -> Result<i64, TimeError> {
    interval_epoch_us(interval)?
        .checked_mul(1_000)
        .ok_or(TimeError::OutOfRange)
}

/// INTERVAL を、エポックからのミリ秒数へ換算する。
///
/// DuckDB の `epoch_ms(INTERVAL)` と同じく、1 か月を 30 日、1 日を 24 時間として
/// 換算し、マイクロ秒からミリ秒への端数は 0 方向へ切り捨てる。
pub(crate) fn interval_epoch_ms(interval: &Interval) -> Result<i64, TimeError> {
    let months = i128::from(interval.months()) * 30 * i128::from(MICROS_PER_DAY);
    let days = i128::from(interval.days()) * i128::from(MICROS_PER_DAY);
    let micros = months
        .checked_add(days)
        .and_then(|value| value.checked_add(i128::from(interval.micros())))
        .ok_or(TimeError::OutOfRange)?;
    i64::try_from(micros / 1_000).map_err(|_| TimeError::OutOfRange)
}

/// INTERVAL の秒の成分 (マイクロ秒を含む) をナノ秒で返す。
pub(crate) fn interval_nanosecond(interval: &Interval) -> i64 {
    let micros = interval.micros();
    let second = (micros / MICROS_PER_SECOND) % 60;
    let micro = micros % MICROS_PER_SECOND;
    second * 1_000_000_000 + micro * 1_000
}

/// TIMESTAMP または TIMESTAMPTZ のマイクロ秒から、DATE の日数を取り出す。
///
/// 負の値でも床方向へ切り捨てる。
pub(crate) fn date_from_micros(micros: i64) -> Result<i32, TimeError> {
    let (days, _) = split_micros(micros);
    date_days_from_i64(days)
}

/// 1970-01-01 からの日数で表した日付を、1970 年 1 月からの通算月数へ変換する。
///
/// 年と月は暦のとおりに数える。負の月も扱える。
pub(crate) fn epoch_months_from_date(days: i32) -> Result<i32, TimeError> {
    let (year, month, _) = civil_from_days(i64::from(days));
    let months = (year - 1970) * 12 + month - 1;
    i32::try_from(months).map_err(|_| TimeError::OutOfRange)
}

/// 1970 年 1 月からの通算月数を、その月の 1 日の日数へ変換する。
pub(crate) fn date_from_epoch_months(months: i32) -> Result<i32, TimeError> {
    let months = i64::from(months);
    let year = 1970 + months.div_euclid(12);
    let month = months.rem_euclid(12) + 1;
    date_days_from_i64(days_from_civil(year, month, 1))
}

/// マイクロ秒で表した日時を、1970 年 1 月からの通算月数へ変換する。
///
/// 日付はローカルの暦として扱う。月の途中でも、その月の通算月数を返す。
pub(crate) fn epoch_months_from_micros(micros: i64) -> Result<i32, TimeError> {
    epoch_months_from_date(date_from_micros(micros)?)
}

/// TIMESTAMP のマイクロ秒から、1 日の中の時刻を取り出す。
pub(crate) fn time_from_micros(micros: i64) -> i64 {
    split_micros(micros).1
}

/// DuckDB が DATE として受け付ける最小の日数。
const MIN_DATE_DAYS: i64 = -2_147_483_646;

/// DuckDB が DATE として受け付ける最大の日数。
const MAX_DATE_DAYS: i64 = 2_147_483_646;

/// 1970-01-01 からの日数を DATE の 32 bit 整数へ収める。
///
/// DuckDB は DATE を `-2147483646` から `2147483646` までの日数で表し、
/// `i32` の端の値は日付として受け付けない。
fn date_days_from_i64(days: i64) -> Result<i32, TimeError> {
    if !(MIN_DATE_DAYS..=MAX_DATE_DAYS).contains(&days) {
        return Err(TimeError::OutOfRange);
    }
    i32::try_from(days).map_err(|_| TimeError::OutOfRange)
}

/// 曜日の英語名。日曜を先頭にする。
const WEEKDAY_NAMES: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

/// 月の英語名。1 月を先頭にする。
const MONTH_NAMES: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

/// 曜日の英語名を返す。
///
/// DuckDB の `dayname` と同じく、日曜を `"Sunday"` とする。
pub(crate) fn day_name(micros: i64) -> &'static str {
    let (days, _) = split_micros(micros);
    day_name_from_days(days)
}

/// 1970-01-01 からの日数で表した日付の曜日名を返す。
pub(crate) fn day_name_from_days(days: i64) -> &'static str {
    let sunday_based = (weekday_from_days(days) + 1) % 7;
    WEEKDAY_NAMES[sunday_based as usize]
}

/// 月の英語名を返す。
///
/// DuckDB の `monthname` と同じく、1 月を `"January"` とする。
pub(crate) fn month_name(micros: i64) -> &'static str {
    let (days, _) = split_micros(micros);
    month_name_from_days(days)
}

/// 1970-01-01 からの日数で表した日付の月名を返す。
pub(crate) fn month_name_from_days(days: i64) -> &'static str {
    let (_, month, _) = civil_from_days(days);
    MONTH_NAMES[(month - 1) as usize]
}

/// 秒の分を含むナノ秒を返す。
///
/// マイクロ秒の精度しか持たないため、値は 1000 の倍数になる。DuckDB の
/// `nanosecond` と同じく、秒の分も含めて 0〜999999999 の値を返す。
pub(crate) fn nanosecond(micros: i64) -> i64 {
    let (_, time_of_day) = split_micros(micros);
    let second = (time_of_day / MICROS_PER_SECOND) % 60;
    let micro = time_of_day % MICROS_PER_SECOND;
    second * 1_000_000_000 + micro * 1_000
}

/// ISO 週の年と週番号を返す。
/// DuckDB の `yearweek` と同じ整数を返す。
///
/// 紀元後は `年 * 100 + 週`、紀元前と年 0 は `年 * 100 - 週` になる。年 0 の
/// 第 1 週は `-1` になる。
pub(crate) fn year_week(micros: i64) -> i64 {
    let (days, _) = split_micros(micros);
    year_week_from_days(days)
}

/// 1970-01-01 からの日数で表した日付の `yearweek` を返す。
pub(crate) fn year_week_from_days(days: i64) -> i64 {
    let (year, week) = iso_week(days);
    if year > 0 {
        year * 100 + week
    } else {
        year * 100 - week
    }
}

/// 時間の書式を構成する項目。
#[derive(Debug, Clone, PartialEq, Eq)]
enum TimeFormatItem {
    /// 指定子以外の文字列。
    Literal(String),
    /// 書式指定子。
    Specifier {
        /// 指定子の種類。
        specifier: TimeFormatSpecifier,
        /// `%-` 修飾子が付いているか。
        unpadded: bool,
    },
}

/// 時間の書式の指定子。
///
/// `%c`、`%x`、`%X`、`%T` は解析時に展開するため、この列挙型には含めない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeFormatSpecifier {
    /// 曜日の省略形 (`%a`)。
    AbbreviatedWeekdayName,
    /// 曜日の完全形 (`%A`)。
    FullWeekdayName,
    /// 月の省略形 (`%b` と `%h`)。
    AbbreviatedMonthName,
    /// 月の完全形 (`%B`)。
    FullMonthName,
    /// 日 (`%d`)。
    DayOfMonth,
    /// マイクロ秒 (`%f`)。
    Microsecond,
    /// ミリ秒 (`%g`)。
    Millisecond,
    /// ISO 週の年 (`%G`)。
    IsoYear,
    /// 24 時間制の時 (`%H`)。
    Hour24,
    /// 12 時間制の時 (`%I`)。
    Hour12,
    /// 年初からの日数 (`%j`)。
    DayOfYear,
    /// 月 (`%m`)。
    Month,
    /// 分 (`%M`)。
    Minute,
    /// ナノ秒 (`%n`)。
    Nanosecond,
    /// 午前と午後 (`%p`)。
    AmPm,
    /// 秒 (`%S`)。
    Second,
    /// ISO の曜日 (`%u`)。
    IsoWeekday,
    /// 日曜始まりの週番号 (`%U`)。
    WeekNumberSunday,
    /// ISO 週番号 (`%V`)。
    IsoWeek,
    /// 日曜を 0 とする曜日 (`%w`)。
    SundayWeekday,
    /// 月曜始まりの週番号 (`%W`)。
    WeekNumberMonday,
    /// 年の下 2 桁 (`%y`)。
    YearWithoutCentury,
    /// 年 (`%Y`)。
    Year,
    /// UTC からのオフセット (`%z`)。
    UtcOffset,
    /// タイムゾーン名 (`%Z`)。
    TimeZoneName,
}

impl TimeFormatSpecifier {
    /// `%-` 修飾子を付けられる指定子かを返す。
    fn allows_unpadded(self) -> bool {
        matches!(
            self,
            Self::DayOfMonth
                | Self::Hour24
                | Self::Hour12
                | Self::DayOfYear
                | Self::Month
                | Self::Minute
                | Self::Second
                | Self::YearWithoutCentury
        )
    }
}

/// DuckDB の時間書式を項目へ分解する。
///
/// `%c`、`%x`、`%X`、`%T` は DuckDB と同じく解析時に展開する。`%%` は
/// リテラルの `%` にする。空の書式、未対応の指定子、末尾の `%`、許可されない
/// `%-` 修飾子はエラーにする。
fn parse_time_format(format: &str) -> Result<Vec<TimeFormatItem>, StrftimeError> {
    if format.is_empty() {
        return Err(StrftimeError);
    }
    let mut items = Vec::new();
    let mut literal = String::new();
    let mut chars = format.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            literal.push(ch);
            continue;
        }
        let Some(next) = chars.next() else {
            return Err(StrftimeError);
        };
        let (unpadded, specifier_char) = if next == '-' {
            let Some(specifier_char) = chars.next() else {
                return Err(StrftimeError);
            };
            (true, specifier_char)
        } else {
            (false, next)
        };
        let expansion = match specifier_char {
            'c' => Some("%Y-%m-%d %H:%M:%S"),
            'x' => Some("%Y-%m-%d"),
            'X' | 'T' => Some("%H:%M:%S"),
            _ => None,
        };
        if let Some(expansion) = expansion {
            if unpadded {
                return Err(StrftimeError);
            }
            if !literal.is_empty() {
                items.push(TimeFormatItem::Literal(core::mem::take(&mut literal)));
            }
            items.extend(parse_time_format(expansion)?);
            continue;
        }
        let specifier = match specifier_char {
            'a' => TimeFormatSpecifier::AbbreviatedWeekdayName,
            'A' => TimeFormatSpecifier::FullWeekdayName,
            'b' | 'h' => TimeFormatSpecifier::AbbreviatedMonthName,
            'B' => TimeFormatSpecifier::FullMonthName,
            'd' => TimeFormatSpecifier::DayOfMonth,
            'f' => TimeFormatSpecifier::Microsecond,
            'g' => TimeFormatSpecifier::Millisecond,
            'G' => TimeFormatSpecifier::IsoYear,
            'H' => TimeFormatSpecifier::Hour24,
            'I' => TimeFormatSpecifier::Hour12,
            'j' => TimeFormatSpecifier::DayOfYear,
            'm' => TimeFormatSpecifier::Month,
            'M' => TimeFormatSpecifier::Minute,
            'n' => TimeFormatSpecifier::Nanosecond,
            'p' => TimeFormatSpecifier::AmPm,
            'S' => TimeFormatSpecifier::Second,
            'u' => TimeFormatSpecifier::IsoWeekday,
            'U' => TimeFormatSpecifier::WeekNumberSunday,
            'V' => TimeFormatSpecifier::IsoWeek,
            'w' => TimeFormatSpecifier::SundayWeekday,
            'W' => TimeFormatSpecifier::WeekNumberMonday,
            'y' => TimeFormatSpecifier::YearWithoutCentury,
            'Y' => TimeFormatSpecifier::Year,
            'z' => TimeFormatSpecifier::UtcOffset,
            'Z' => TimeFormatSpecifier::TimeZoneName,
            '%' => {
                if unpadded {
                    return Err(StrftimeError);
                }
                literal.push('%');
                continue;
            }
            _ => return Err(StrftimeError),
        };
        if unpadded && !specifier.allows_unpadded() {
            return Err(StrftimeError);
        }
        if !literal.is_empty() {
            items.push(TimeFormatItem::Literal(core::mem::take(&mut literal)));
        }
        items.push(TimeFormatItem::Specifier {
            specifier,
            unpadded,
        });
    }
    if !literal.is_empty() {
        items.push(TimeFormatItem::Literal(literal));
    }
    Ok(items)
}

/// 数値を幅に合わせて 0 詰めし、結果へ追加する。
fn push_padded_number(result: &mut String, value: i64, width: usize, unpadded: bool) {
    if unpadded {
        result.push_str(&format!("{value}"));
    } else {
        result.push_str(&format!("{value:0width$}"));
    }
}

/// 日時を DuckDB の `strftime` と同じ書式で文字列へ整形する。
///
/// `is_timestamptz` が true の場合は `%Z` を `UTC` にし、false の場合は空にする。
/// `%z` はどちらも `+00` になる。空の書式、未対応の書式指定子、末尾の `%` は
/// エラーにする。
pub(crate) fn format_strftime(
    micros: i64,
    is_timestamptz: bool,
    format: &str,
) -> Result<String, StrftimeError> {
    let (days, time_of_day) = split_micros(micros);
    format_strftime_fields(days, time_of_day, is_timestamptz, format)
}

/// DATE を DuckDB の `strftime` と同じ書式で文字列へ整形する。
///
/// DATE は真夜中の日時として扱い、`%Z` は空、`%z` は `+00` になる。
pub(crate) fn format_strftime_date(days: i32, format: &str) -> Result<String, StrftimeError> {
    format_strftime_fields(i64::from(days), 0, false, format)
}

/// 日数と 1 日の中のマイクロ秒から、日時を書式に従って整形する。
fn format_strftime_fields(
    days: i64,
    time_of_day: i64,
    is_timestamptz: bool,
    format: &str,
) -> Result<String, StrftimeError> {
    let (year, month, day) = civil_from_days(days);
    let hour = time_of_day / MICROS_PER_HOUR;
    let minute = (time_of_day / MICROS_PER_MINUTE) % 60;
    let second = (time_of_day / MICROS_PER_SECOND) % 60;
    let micro = time_of_day % MICROS_PER_SECOND;
    // 月曜を 0 とする曜日と、ISO の 1 を月曜とする曜日、日曜を 0 とする曜日。
    let weekday = weekday_from_days(days);
    let iso_weekday = weekday + 1;
    let sunday_weekday = (weekday + 1) % 7;
    let day_of_year = days - days_from_civil(year, 1, 1) + 1;
    let (iso_year, iso_week_number) = iso_week(days);
    // 日曜始まりと月曜始まりの週番号。年始の日曜または月曜より前は 0 週になる。
    let week_sunday = (day_of_year + 6 - sunday_weekday) / 7;
    let week_monday = (day_of_year + 7 - iso_weekday) / 7;
    let full_weekday = day_name_from_days(days);
    let full_month = month_name_from_days(days);
    let hour12 = if hour % 12 == 0 { 12 } else { hour % 12 };
    let mut result = String::new();
    for item in parse_time_format(format)? {
        match item {
            TimeFormatItem::Literal(text) => result.push_str(&text),
            TimeFormatItem::Specifier {
                specifier,
                unpadded,
            } => match specifier {
                TimeFormatSpecifier::AbbreviatedWeekdayName => {
                    result.push_str(abbreviate(full_weekday));
                }
                TimeFormatSpecifier::FullWeekdayName => result.push_str(full_weekday),
                TimeFormatSpecifier::AbbreviatedMonthName => {
                    result.push_str(abbreviate(full_month));
                }
                TimeFormatSpecifier::FullMonthName => result.push_str(full_month),
                TimeFormatSpecifier::DayOfMonth => {
                    push_padded_number(&mut result, day, 2, unpadded);
                }
                TimeFormatSpecifier::Microsecond => {
                    result.push_str(&format!("{micro:06}"));
                }
                TimeFormatSpecifier::Millisecond => {
                    result.push_str(&format!("{:03}", micro / 1_000));
                }
                TimeFormatSpecifier::IsoYear => push_strftime_year(&mut result, iso_year),
                TimeFormatSpecifier::Hour24 => {
                    push_padded_number(&mut result, hour, 2, unpadded);
                }
                TimeFormatSpecifier::Hour12 => {
                    push_padded_number(&mut result, hour12, 2, unpadded);
                }
                TimeFormatSpecifier::DayOfYear => {
                    push_padded_number(&mut result, day_of_year, 3, unpadded);
                }
                TimeFormatSpecifier::Month => {
                    push_padded_number(&mut result, month, 2, unpadded);
                }
                TimeFormatSpecifier::Minute => {
                    push_padded_number(&mut result, minute, 2, unpadded);
                }
                TimeFormatSpecifier::Nanosecond => {
                    result.push_str(&format!("{:09}", micro * 1_000));
                }
                TimeFormatSpecifier::AmPm => {
                    result.push_str(if hour < 12 { "AM" } else { "PM" });
                }
                TimeFormatSpecifier::Second => {
                    push_padded_number(&mut result, second, 2, unpadded);
                }
                TimeFormatSpecifier::IsoWeekday => {
                    result.push_str(&format!("{iso_weekday}"));
                }
                TimeFormatSpecifier::WeekNumberSunday => {
                    result.push_str(&format!("{week_sunday:02}"));
                }
                TimeFormatSpecifier::IsoWeek => {
                    result.push_str(&format!("{iso_week_number:02}"));
                }
                TimeFormatSpecifier::SundayWeekday => {
                    result.push_str(&format!("{sunday_weekday}"));
                }
                TimeFormatSpecifier::WeekNumberMonday => {
                    result.push_str(&format!("{week_monday:02}"));
                }
                TimeFormatSpecifier::YearWithoutCentury => {
                    if unpadded {
                        result.push_str(&format!("{}", year.unsigned_abs() % 100));
                    } else {
                        result.push_str(&format!("{:02}", year.unsigned_abs() % 100));
                    }
                }
                TimeFormatSpecifier::Year => push_strftime_year(&mut result, year),
                TimeFormatSpecifier::UtcOffset => result.push_str("+00"),
                TimeFormatSpecifier::TimeZoneName => {
                    if is_timestamptz {
                        result.push_str("UTC");
                    }
                }
            },
        }
    }
    Ok(result)
}

/// `strptime` の書式が TIMESTAMPTZ を返すかを返す。
///
/// `%z` と `%Z` が含まれる場合に true になる。書式が不正ならエラーにする。
pub(crate) fn strptime_format_is_timestamptz(format: &str) -> Result<bool, StrptimeError> {
    let items = parse_time_format(format).map_err(|_| StrptimeError::InvalidFormat)?;
    Ok(is_timestamptz_format(&items))
}

/// `strptime` の書式を検査する。
///
/// 入力が NULL のときは、書式の構文だけを検査して NULL を返すために使う。
pub(crate) fn validate_strptime_format(format: &str) -> Result<(), StrptimeError> {
    strptime_format_is_timestamptz(format).map(|_| ())
}

/// 書式が TIMESTAMPTZ を返す指定子を含むかを返す。
fn is_timestamptz_format(items: &[TimeFormatItem]) -> bool {
    items.iter().any(|item| {
        matches!(
            item,
            TimeFormatItem::Specifier {
                specifier: TimeFormatSpecifier::UtcOffset | TimeFormatSpecifier::TimeZoneName,
                ..
            }
        )
    })
}

/// 入力の解析に対応していない指定子を書式が含むかを返す。
fn has_unsupported_strptime_specifier(items: &[TimeFormatItem]) -> bool {
    items.iter().any(|item| {
        matches!(
            item,
            TimeFormatItem::Specifier {
                specifier: TimeFormatSpecifier::Nanosecond | TimeFormatSpecifier::TimeZoneName,
                ..
            }
        )
    })
}

/// 入力が `strptime` の書式に一致するかを調べる。
///
/// DuckDB 2.0.1 の `StrpTimeFormat::Parse` と同じく、先頭と末尾の空白を読み飛ばし、
/// 既定の日時は 1900-01-01 00:00:00 にする。`%f` と `%g` が両方ある場合は後から
/// 出てきた値だけで小数秒を決める。
pub(crate) fn parse_strptime(input: &str, format: &str) -> Result<StrptimeResult, StrptimeError> {
    let items = parse_time_format(format).map_err(|_| StrptimeError::InvalidFormat)?;
    if has_unsupported_strptime_specifier(&items) {
        return Err(StrptimeError::Unsupported);
    }
    let is_timestamptz = is_timestamptz_format(&items);
    let input = input.as_bytes();
    let mut pos = 0usize;
    while pos < input.len() && is_time_space(input[pos]) {
        pos += 1;
    }
    // DuckDB は書式の解析より先に、epoch と infinity を特殊な入力として調べる。
    let remaining_len = input.len() - pos;
    if remaining_len > 4 && input[pos..pos + 5].eq_ignore_ascii_case(b"epoch") {
        ensure_special_input_end(input, pos + 5)?;
        return Ok(StrptimeResult {
            micros: 0,
            is_timestamptz,
        });
    }
    if remaining_len >= 8 && input[pos..pos + 8].eq_ignore_ascii_case(b"infinity") {
        ensure_special_input_end(input, pos + 8)?;
        return Err(StrptimeError::Unsupported);
    }
    if input.get(pos) == Some(&b'-')
        && remaining_len >= 9
        && input[pos + 1..pos + 9].eq_ignore_ascii_case(b"infinity")
    {
        ensure_special_input_end(input, pos + 9)?;
        return Err(StrptimeError::Unsupported);
    }
    let mut state = StrptimeState::new();
    for item in &items {
        match item {
            TimeFormatItem::Literal(literal) => {
                match_strptime_literal(input, &mut pos, literal)?;
            }
            TimeFormatItem::Specifier { specifier, .. } => {
                parse_strptime_specifier(&mut state, input, &mut pos, *specifier)?;
            }
        }
    }
    // 末尾の空白は読み飛ばす。
    while pos < input.len() && is_time_space(input[pos]) {
        pos += 1;
    }
    if pos != input.len() {
        return Err(StrptimeError::InvalidInput);
    }
    state.apply_ampm()?;
    let date_days = state.resolve_date()?;
    let micros = state.to_micros(date_days)?;
    Ok(StrptimeResult {
        micros,
        is_timestamptz,
    })
}

/// 特殊入力の後ろに空白以外の文字が残らないことを確かめる。
fn ensure_special_input_end(input: &[u8], mut end: usize) -> Result<(), StrptimeError> {
    while end < input.len() && is_time_space(input[end]) {
        end += 1;
    }
    if end == input.len() {
        Ok(())
    } else {
        Err(StrptimeError::InvalidInput)
    }
}

/// `strptime` の解析状態。
struct StrptimeState {
    /// 年。既定は 1900。
    year: i64,
    /// 月。既定は 1。
    month: i64,
    /// 日。既定は 1。
    day: i64,
    /// 時。既定は 0。
    hour: i64,
    /// 分。既定は 0。
    minute: i64,
    /// 秒。既定は 0。
    second: i64,
    /// マイクロ秒。既定は 0。
    micro: i64,
    /// UTC からのオフセット (秒)。東側を正とする。
    offset_seconds: i64,
    /// 午前と午後。
    ampm: StrptimeAmPm,
    /// どの指定子で日付を決めるか。
    offset_source: StrptimeOffsetSource,
    /// 週番号。`%U` と `%W` で使う。
    weekno: i64,
    /// 曜日。`%w` で使う。
    weekday: i64,
    /// `%w` を指定されたか。
    has_weekday: bool,
    /// 年初からの日数。`%j` で使う。
    yearday: i64,
    /// ISO 週の年。`%G` で使う。
    iso_year: i64,
    /// ISO 週番号。`%V` で使う。
    iso_week: i64,
    /// ISO の曜日。`%u` で使う。
    iso_weekday: i64,
}

impl StrptimeState {
    /// 既定値で状態を作る。
    fn new() -> Self {
        Self {
            year: 1900,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            second: 0,
            micro: 0,
            offset_seconds: 0,
            ampm: StrptimeAmPm::None,
            offset_source: StrptimeOffsetSource::None,
            weekno: 0,
            weekday: 0,
            has_weekday: false,
            yearday: 0,
            iso_year: 10_000,
            iso_week: 54,
            iso_weekday: 8,
        }
    }

    /// `%p` の指定を時へ反映する。
    fn apply_ampm(&mut self) -> Result<(), StrptimeError> {
        if self.ampm == StrptimeAmPm::None {
            return Ok(());
        }
        // DuckDB は 13 時以上に %p が付くとエラーにする。
        if self.hour > 12 {
            return Err(StrptimeError::InvalidInput);
        }
        match self.ampm {
            StrptimeAmPm::Am => {
                if self.hour == 12 {
                    self.hour = 0;
                }
            }
            StrptimeAmPm::Pm => {
                if self.hour != 12 {
                    self.hour += 12;
                }
            }
            StrptimeAmPm::None => {}
        }
        Ok(())
    }

    /// 指定子から日付を決め、1970-01-01 からの日数を返す。
    fn resolve_date(&self) -> Result<i64, StrptimeError> {
        match self.offset_source {
            StrptimeOffsetSource::IsoWeek => {
                // 既定の ISO 年、週、曜日は DuckDB と同じく 1900、1、1 にする。
                let iso_year = if self.iso_year > 9_999 {
                    1900
                } else {
                    self.iso_year
                };
                let iso_week = if self.iso_week > 53 { 1 } else { self.iso_week };
                let iso_weekday = if self.iso_weekday > 7 {
                    1
                } else {
                    self.iso_weekday
                };
                // 1 月 4 日を含む月曜始まりの週が第 1 週になる。
                let jan4 = days_from_civil(iso_year, 1, 4);
                let week1 = jan4 - weekday_from_days(jan4);
                Ok(week1 + (iso_week - 1) * 7 + (iso_weekday - 1))
            }
            StrptimeOffsetSource::WeekSunday | StrptimeOffsetSource::WeekMonday => {
                let monday_first = self.offset_source == StrptimeOffsetSource::WeekMonday;
                let jan1 = days_from_civil(self.year, 1, 1);
                let mut yeardate = jan1 - weekday_from_days(jan1);
                // 日曜始まりの週は、月曜始まりの週の前日から始まる。
                if !monday_first {
                    yeardate -= 1;
                }
                // 年始の週より前は第 0 週になり、その次の週が第 1 週になる。
                if yeardate >= jan1 {
                    yeardate -= 7;
                }
                let weekday = if self.has_weekday {
                    let offset = if monday_first { 1 } else { 0 };
                    (self.weekday + 7 - offset) % 7
                } else {
                    0
                };
                Ok(yeardate + self.weekno * 7 + weekday)
            }
            StrptimeOffsetSource::DayOfYear => {
                let date_days = days_from_civil(self.year, 1, 1) + self.yearday - 1;
                let (result_year, _, _) = civil_from_days(date_days);
                // 2023 年の 366 日目のように、翌年へあふれる値はエラーにする。
                if result_year != self.year {
                    return Err(StrptimeError::InvalidInput);
                }
                Ok(date_days)
            }
            StrptimeOffsetSource::None
            | StrptimeOffsetSource::DateFields
            | StrptimeOffsetSource::Year => {
                let max_day =
                    days_in_month(self.year, self.month).ok_or(StrptimeError::InvalidInput)?;
                if self.day < 1 || self.day > max_day {
                    return Err(StrptimeError::InvalidInput);
                }
                Ok(days_from_civil(self.year, self.month, self.day))
            }
        }
    }

    /// 日付と時刻を 1970-01-01 00:00:00 からのマイクロ秒にする。
    fn to_micros(&self, date_days: i64) -> Result<i64, StrptimeError> {
        let time_micros =
            ((self.hour * 60 + self.minute) * 60 + self.second) * MICROS_PER_SECOND + self.micro;
        // オフセットは東側を正とするため、UTC にするには引く。
        let total = i128::from(date_days) * i128::from(MICROS_PER_DAY) + i128::from(time_micros)
            - i128::from(self.offset_seconds) * i128::from(MICROS_PER_SECOND);
        i64::try_from(total).map_err(|_| StrptimeError::InvalidInput)
    }
}

/// `strptime` の午前と午後。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StrptimeAmPm {
    /// `%p` がない。
    None,
    /// 午前。
    Am,
    /// 午後。
    Pm,
}

/// `strptime` で日付を決める指定子の状態。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StrptimeOffsetSource {
    /// 年、月、日だけを使う。
    None,
    /// `%m` または `%d` を指定した。
    DateFields,
    /// 年だけを指定した。
    Year,
    /// `%U` を指定した。
    WeekSunday,
    /// `%W` を指定した。
    WeekMonday,
    /// `%G` または `%V` を指定した。
    IsoWeek,
    /// `%j` を指定した。
    DayOfYear,
}

/// 入力が書式のリテラルに一致するか調べ、位置を進める。
fn match_strptime_literal(
    input: &[u8],
    pos: &mut usize,
    literal: &str,
) -> Result<(), StrptimeError> {
    let literal = literal.as_bytes();
    let mut index = 0usize;
    while index < literal.len() {
        if is_time_space(literal[index]) {
            // 書式の連続した空白は、入力の連続した空白に一致させる。
            if *pos >= input.len() || !is_time_space(input[*pos]) {
                return Err(StrptimeError::InvalidInput);
            }
            while *pos < input.len() && is_time_space(input[*pos]) {
                *pos += 1;
            }
            index += 1;
            while index < literal.len() && is_time_space(literal[index]) {
                index += 1;
            }
            continue;
        }
        if input.get(*pos) != Some(&literal[index]) {
            return Err(StrptimeError::InvalidInput);
        }
        *pos += 1;
        index += 1;
    }
    Ok(())
}

/// DuckDB が時間文字列の空白として扱う ASCII の空白かを返す。
fn is_time_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r')
}

/// 指定した最大幅まで十進数を読み、値を返す。
fn parse_strptime_number(
    input: &[u8],
    pos: &mut usize,
    width: usize,
) -> Result<i64, StrptimeError> {
    let start = *pos;
    let limit = (*pos + width).min(input.len());
    let mut value = 0i64;
    while *pos < limit && input[*pos].is_ascii_digit() {
        value = value * 10 + i64::from(input[*pos] - b'0');
        *pos += 1;
    }
    if *pos == start {
        return Err(StrptimeError::InvalidInput);
    }
    Ok(value)
}

/// 小数秒を指定した幅まで読み、右側を 0 で埋めてマイクロ秒にする。
fn parse_strptime_fraction(
    input: &[u8],
    pos: &mut usize,
    width: usize,
    scale: i64,
) -> Result<i64, StrptimeError> {
    let start = *pos;
    let limit = (*pos + width).min(input.len());
    let mut value = 0i64;
    while *pos < limit && input[*pos].is_ascii_digit() {
        value = value * 10 + i64::from(input[*pos] - b'0');
        *pos += 1;
    }
    let digits = *pos - start;
    if digits == 0 {
        return Err(StrptimeError::InvalidInput);
    }
    for _ in digits..width {
        value *= 10;
    }
    Ok(value * scale)
}

/// 英語名のいずれかが入力に一致するか調べ、その添字を返す。
fn parse_strptime_collection(
    input: &[u8],
    pos: &mut usize,
    names: &[&'static str],
    abbreviated: bool,
) -> Result<usize, StrptimeError> {
    for (index, name) in names.iter().enumerate() {
        let candidate = if abbreviated { abbreviate(name) } else { *name };
        let candidate = candidate.as_bytes();
        let end = *pos + candidate.len();
        if end <= input.len() && input[*pos..end].eq_ignore_ascii_case(candidate) {
            *pos = end;
            return Ok(index);
        }
    }
    Err(StrptimeError::InvalidInput)
}

/// 午前または午後を読む。
fn parse_strptime_ampm(input: &[u8], pos: &mut usize) -> Result<StrptimeAmPm, StrptimeError> {
    let end = *pos + 2;
    if end > input.len() {
        return Err(StrptimeError::InvalidInput);
    }
    let pair = &input[*pos..end];
    let ampm = if pair.eq_ignore_ascii_case(b"am") {
        StrptimeAmPm::Am
    } else if pair.eq_ignore_ascii_case(b"pm") {
        StrptimeAmPm::Pm
    } else {
        return Err(StrptimeError::InvalidInput);
    };
    *pos = end;
    Ok(ampm)
}

/// UTC オフセットを読み、東側を正とする秒数を返す。
///
/// `+HH`、`+HHMM`、`+HH:MM`、`+HH:MM:SS` と、それぞれの負号を受け付ける。
/// `Z` やタイムゾーン名は受け付けない。
fn parse_strptime_offset(input: &[u8], pos: &mut usize) -> Result<i64, StrptimeError> {
    let Some(&sign_byte) = input.get(*pos) else {
        return Err(StrptimeError::InvalidInput);
    };
    let sign = match sign_byte {
        b'+' => 1i64,
        b'-' => -1i64,
        _ => return Err(StrptimeError::InvalidInput),
    };
    *pos += 1;
    let hours = parse_fixed_digits(input, pos, 2).map_err(|_| StrptimeError::InvalidInput)?;
    let mut minutes = 0i64;
    let mut seconds = 0i64;
    if input.get(*pos) == Some(&b':') {
        *pos += 1;
        minutes = parse_fixed_digits(input, pos, 2).map_err(|_| StrptimeError::InvalidInput)?;
        if input.get(*pos) == Some(&b':') {
            *pos += 1;
            seconds = parse_fixed_digits(input, pos, 2).map_err(|_| StrptimeError::InvalidInput)?;
        }
    } else if input.get(*pos).is_some_and(|byte| byte.is_ascii_digit()) {
        // コロンなしの HHMM を受け付ける。HHMMSS は DuckDB も拒否する。
        minutes = parse_fixed_digits(input, pos, 2).map_err(|_| StrptimeError::InvalidInput)?;
    }
    Ok(sign * (hours * 3600 + minutes * 60 + seconds))
}

/// 1 つの指定子を解析して状態へ反映する。
fn parse_strptime_specifier(
    state: &mut StrptimeState,
    input: &[u8],
    pos: &mut usize,
    specifier: TimeFormatSpecifier,
) -> Result<(), StrptimeError> {
    match specifier {
        TimeFormatSpecifier::AbbreviatedWeekdayName => {
            // 曜日名は解析するが、日付の計算には使わない。
            parse_strptime_collection(input, pos, &WEEKDAY_NAMES, true)?;
        }
        TimeFormatSpecifier::FullWeekdayName => {
            parse_strptime_collection(input, pos, &WEEKDAY_NAMES, false)?;
        }
        TimeFormatSpecifier::AbbreviatedMonthName => {
            let month = parse_strptime_collection(input, pos, &MONTH_NAMES, true)?;
            state.month = (month as i64) + 1;
        }
        TimeFormatSpecifier::FullMonthName => {
            let month = parse_strptime_collection(input, pos, &MONTH_NAMES, false)?;
            state.month = (month as i64) + 1;
        }
        TimeFormatSpecifier::DayOfMonth => {
            let number = parse_strptime_number(input, pos, 2)?;
            if !(1..=31).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.day = number;
            state.offset_source = StrptimeOffsetSource::DateFields;
        }
        TimeFormatSpecifier::Microsecond => {
            state.micro = parse_strptime_fraction(input, pos, 6, 1)?;
        }
        TimeFormatSpecifier::Millisecond => {
            state.micro = parse_strptime_fraction(input, pos, 3, 1_000)?;
        }
        TimeFormatSpecifier::IsoYear => {
            let number = parse_strptime_number(input, pos, 4)?;
            if number > 9_999 {
                return Err(StrptimeError::InvalidInput);
            }
            match state.offset_source {
                StrptimeOffsetSource::DateFields | StrptimeOffsetSource::Year => {
                    // 年と月日がすでにある場合は検証だけして使わない。
                }
                StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::IsoWeek;
                }
                StrptimeOffsetSource::IsoWeek => {
                    if state.iso_year <= 9_999 {
                        return Err(StrptimeError::InvalidInput);
                    }
                }
                StrptimeOffsetSource::WeekSunday
                | StrptimeOffsetSource::WeekMonday
                | StrptimeOffsetSource::DayOfYear => {
                    return Err(StrptimeError::InvalidInput);
                }
            }
            state.iso_year = number;
        }
        TimeFormatSpecifier::Hour24 => {
            let number = parse_strptime_number(input, pos, 2)?;
            if number >= 24 {
                return Err(StrptimeError::InvalidInput);
            }
            state.hour = number;
        }
        TimeFormatSpecifier::Hour12 => {
            let number = parse_strptime_number(input, pos, 2)?;
            if !(1..=12).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.hour = number;
        }
        TimeFormatSpecifier::DayOfYear => {
            let number = parse_strptime_number(input, pos, 3)?;
            match state.offset_source {
                StrptimeOffsetSource::DateFields => {
                    // 月日がすでにある場合は検証だけして使わない。
                }
                StrptimeOffsetSource::Year | StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::DayOfYear;
                }
                _ => return Err(StrptimeError::InvalidInput),
            }
            if !(1..=366).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.yearday = number;
        }
        TimeFormatSpecifier::Month => {
            let number = parse_strptime_number(input, pos, 2)?;
            if !(1..=12).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.month = number;
            state.offset_source = StrptimeOffsetSource::DateFields;
        }
        TimeFormatSpecifier::Minute => {
            let number = parse_strptime_number(input, pos, 2)?;
            if number >= 60 {
                return Err(StrptimeError::InvalidInput);
            }
            state.minute = number;
        }
        TimeFormatSpecifier::Nanosecond | TimeFormatSpecifier::TimeZoneName => {
            return Err(StrptimeError::Unsupported);
        }
        TimeFormatSpecifier::AmPm => {
            state.ampm = parse_strptime_ampm(input, pos)?;
        }
        TimeFormatSpecifier::Second => {
            let number = parse_strptime_number(input, pos, 2)?;
            if number >= 60 {
                return Err(StrptimeError::InvalidInput);
            }
            state.second = number;
        }
        TimeFormatSpecifier::IsoWeekday => {
            let number = parse_strptime_number(input, pos, 1)?;
            if state.iso_weekday <= 7 {
                return Err(StrptimeError::InvalidInput);
            }
            if !(1..=7).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.iso_weekday = number;
        }
        TimeFormatSpecifier::WeekNumberSunday => {
            let number = parse_strptime_number(input, pos, 2)?;
            match state.offset_source {
                StrptimeOffsetSource::DateFields => {}
                StrptimeOffsetSource::Year | StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::WeekSunday;
                }
                _ => return Err(StrptimeError::InvalidInput),
            }
            if number > 53 {
                return Err(StrptimeError::InvalidInput);
            }
            state.weekno = number;
        }
        TimeFormatSpecifier::IsoWeek => {
            let number = parse_strptime_number(input, pos, 2)?;
            match state.offset_source {
                StrptimeOffsetSource::Year => return Err(StrptimeError::InvalidInput),
                StrptimeOffsetSource::DateFields => {}
                StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::IsoWeek;
                }
                StrptimeOffsetSource::IsoWeek => {
                    if state.iso_week <= 53 {
                        return Err(StrptimeError::InvalidInput);
                    }
                }
                _ => return Err(StrptimeError::InvalidInput),
            }
            if !(1..=53).contains(&number) {
                return Err(StrptimeError::InvalidInput);
            }
            state.iso_week = number;
        }
        TimeFormatSpecifier::SundayWeekday => {
            let number = parse_strptime_number(input, pos, 1)?;
            if number > 6 {
                return Err(StrptimeError::InvalidInput);
            }
            state.has_weekday = true;
            state.weekday = number;
        }
        TimeFormatSpecifier::WeekNumberMonday => {
            let number = parse_strptime_number(input, pos, 2)?;
            match state.offset_source {
                StrptimeOffsetSource::DateFields => {}
                StrptimeOffsetSource::Year | StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::WeekMonday;
                }
                _ => return Err(StrptimeError::InvalidInput),
            }
            if number > 53 {
                return Err(StrptimeError::InvalidInput);
            }
            state.weekno = number;
        }
        TimeFormatSpecifier::YearWithoutCentury => {
            let number = parse_strptime_number(input, pos, 2)?;
            if number > 99 {
                return Err(StrptimeError::InvalidInput);
            }
            match state.offset_source {
                StrptimeOffsetSource::IsoWeek | StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::Year;
                }
                _ => {}
            }
            state.year = if number >= 69 {
                1900 + number
            } else {
                2000 + number
            };
        }
        TimeFormatSpecifier::Year => {
            let number = parse_strptime_number(input, pos, 4)?;
            if number > 9_999 {
                return Err(StrptimeError::InvalidInput);
            }
            match state.offset_source {
                StrptimeOffsetSource::IsoWeek | StrptimeOffsetSource::None => {
                    state.offset_source = StrptimeOffsetSource::Year;
                }
                _ => {}
            }
            state.year = number;
        }
        TimeFormatSpecifier::UtcOffset => {
            state.offset_seconds = parse_strptime_offset(input, pos)?;
        }
    }
    Ok(())
}

/// `strftime` の年を結果へ追加する。
///
/// 0 から 9999 までは 4 桁に 0 詰めし、それ以外は符号付きの十進数にする。DuckDB は
/// 年 0 を `0000`、紀元前を負の年として表す。
fn push_strftime_year(result: &mut String, year: i64) {
    if (0..=9999).contains(&year) {
        result.push_str(&format!("{year:04}"));
    } else {
        result.push_str(&format!("{year}"));
    }
}

/// 英語名の先頭 3 文字を返す。
fn abbreviate(name: &'static str) -> &'static str {
    match name.get(..3) {
        Some(abbreviated) => abbreviated,
        None => name,
    }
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
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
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
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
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
pub(crate) fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// 年月の日数を返す。月が 1〜12 でなければ `None` を返す。
pub(crate) fn days_in_month(year: i64, month: i64) -> Option<i64> {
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

/// 年、月、日から DATE の 1970-01-01 からの日数を作る。
///
/// DuckDB 2.0.1 の `make_date(year, month, day)` に合わせ、暦にない日付を拒否する。
/// DATE は i32 の日数で表すため、表せない日付は OutOfRange になる。
pub(crate) fn make_date(year: i64, month: i64, day: i64) -> Result<i32, TimeError> {
    // 暦の計算で `i64` があふれないよう、年を先に制限する。DATE で表せる年は
    // この範囲より狭く、最後の `i32` への変換でも範囲外を判定する。
    if !(-6_000_000..=6_000_000).contains(&year) {
        return Err(TimeError::OutOfRange);
    }
    let max_day = days_in_month(year, month).ok_or(TimeError::InvalidDate)?;
    if day < 1 || day > max_day {
        return Err(TimeError::InvalidDate);
    }
    let days = days_from_civil(year, month, day);
    date_days_from_i64(days)
}

/// 時、分、秒から TIME の真夜中からのマイクロ秒を作る。
///
/// DuckDB 2.0.1 の `make_time(hour, minute, seconds)` に合わせる。時は 24 時ちょうど
/// だけを 24:00:00 として受け付け、分は 0〜59、秒は 0〜60、マイクロ秒は
/// 0〜1,000,000 まで許す。秒の整数部は切り捨て、小数部は 0.5 を 0 から遠い方へ
/// 丸めてマイクロ秒にする。
pub(crate) fn make_time(hour: i64, minute: i64, seconds: f64) -> Result<i64, TimeError> {
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(TimeError::InvalidDate);
    }
    // DuckDB は秒の整数部を 0〜60 に制限し、小数部を丸めた結果が 1,000,000 に
    // なっても許す。その場合は次の分へ繰り上がる。
    let second = seconds as i64;
    if second > 60 {
        return Err(TimeError::InvalidDate);
    }
    // 0 以上 61 未満の秒は、0 方向へ切り捨てた値がそのまま整数部になる。
    // 小数部は 0.5 を 0 から遠い方へ丸める。正の値なので、0.5 を足して
    // 0 方向へ切り捨てるだけで同じ結果になる。
    let fraction = seconds - second as f64;
    let micros = (fraction * 1_000_000.0 + 0.5) as i64;
    if (0..24).contains(&hour) {
        if !(0..60).contains(&minute) {
            return Err(TimeError::InvalidDate);
        }
        if !(0..=60).contains(&second) {
            return Err(TimeError::InvalidDate);
        }
        if !(0..=1_000_000).contains(&micros) {
            return Err(TimeError::InvalidDate);
        }
    } else if !(hour == 24 && minute == 0 && second == 0 && micros == 0) {
        return Err(TimeError::InvalidDate);
    }
    let time_micros = ((i128::from(hour) * 60 + i128::from(minute)) * 60 + i128::from(second))
        * i128::from(MICROS_PER_SECOND)
        + i128::from(micros);
    if time_micros > i128::from(MICROS_PER_DAY) {
        return Err(TimeError::InvalidDate);
    }
    i64::try_from(time_micros).map_err(|_| TimeError::OutOfRange)
}

/// 1970-01-01 からの日数で表した日付の、その月の末日を返す。
pub(crate) fn last_day_of_month(days: i32) -> Result<i32, TimeError> {
    date_days_from_i64(i64::from(days))?;
    let (year, month, _) = civil_from_days(i64::from(days));
    let last = days_in_month(year, month).ok_or(TimeError::InvalidDate)?;
    let last_days = days_from_civil(year, month, last);
    date_days_from_i64(last_days)
}

/// TIMESTAMP に INTERVAL を足す。
///
/// 暦月を加えて月末に切り詰め、そのあと日数とマイクロ秒を足す。DuckDB の
/// TIMESTAMP + INTERVAL と同じ順序で、フィールドを正規化してから計算はしない。
pub(crate) fn add_interval_to_timestamp(
    micros: i64,
    interval: &Interval,
) -> Result<i64, TimeError> {
    let (year, month, day, time_of_day) = add_months_fields(micros, i64::from(interval.months()));
    let days = days_from_civil(year, month, day);
    let total = i128::from(days) * i128::from(MICROS_PER_DAY)
        + i128::from(time_of_day)
        + i128::from(interval.days()) * i128::from(MICROS_PER_DAY)
        + i128::from(interval.micros());
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// TIMESTAMP から INTERVAL を引く。
///
/// 暦月を引くときも月末に切り詰める。日数とマイクロ秒はそのまま引く。
pub(crate) fn sub_interval_from_timestamp(
    micros: i64,
    interval: &Interval,
) -> Result<i64, TimeError> {
    let (year, month, day, time_of_day) = add_months_fields(micros, -i64::from(interval.months()));
    let days = days_from_civil(year, month, day);
    let total = i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(time_of_day)
        - i128::from(interval.days()) * i128::from(MICROS_PER_DAY)
        - i128::from(interval.micros());
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// 2 つの TIMESTAMP の差を INTERVAL で返す。
///
/// 総マイクロ秒の差を 24 時間で割り、0 方向へ切り捨てた日数と、被除数と同じ符号の
/// マイクロ秒の余りに分ける。月は使わない。
pub(crate) fn interval_between_timestamps(later: i64, earlier: i64) -> Result<Interval, TimeError> {
    let total = i128::from(later) - i128::from(earlier);
    let day_micros = i128::from(MICROS_PER_DAY);
    let days = i32::try_from(total / day_micros).map_err(|_| TimeError::OutOfRange)?;
    let micros = i64::try_from(total % day_micros).map_err(|_| TimeError::OutOfRange)?;
    Ok(Interval::new(0, days, micros))
}

/// TIMESTAMP に時刻を足す。
///
/// DATE + TIME のように、日付を真夜中の TIMESTAMP とみなして時刻を足す計算に使う。
pub(crate) fn add_time_to_timestamp(micros: i64, time_micros: i64) -> Result<i64, TimeError> {
    let total = i128::from(micros) + i128::from(time_micros);
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// TIME に INTERVAL のマイクロ秒だけを足す。
///
/// 月と日は無視し、24 時間で折り返す。DuckDB の TIME + INTERVAL と同じである。
pub(crate) fn add_interval_to_time(
    time_micros: i64,
    interval: &Interval,
) -> Result<i64, TimeError> {
    wrap_time_shift(time_micros, i128::from(interval.micros()))
}

/// TIME から INTERVAL のマイクロ秒だけを引く。
///
/// 月と日は無視し、24 時間で折り返す。
pub(crate) fn sub_interval_from_time(
    time_micros: i64,
    interval: &Interval,
) -> Result<i64, TimeError> {
    wrap_time_shift(time_micros, -i128::from(interval.micros()))
}

/// 時刻を 24 時間の範囲へ折り返す。
fn wrap_time_shift(time_micros: i64, delta: i128) -> Result<i64, TimeError> {
    let total = i128::from(time_micros) + delta;
    let wrapped = total.rem_euclid(i128::from(MICROS_PER_DAY));
    i64::try_from(wrapped).map_err(|_| TimeError::OutOfRange)
}

/// DATE に日数を足す。
pub(crate) fn add_days_to_date(days: i32, delta: i32) -> Result<i32, TimeError> {
    date_days_from_i64(i64::from(days) + i64::from(delta))
}

/// DATE から日数を引く。
pub(crate) fn subtract_days_from_date(days: i32, delta: i32) -> Result<i32, TimeError> {
    date_days_from_i64(i64::from(days) - i64::from(delta))
}

/// 日時の成分から 1970-01-01 00:00:00 からのマイクロ秒を作る。
///
/// DuckDB 2.0.1 の `make_timestamp(year, month, day, hour, minute, seconds)` に
/// 合わせる。日付はプロレプティック・グレゴリオ暦で検査し、時は 24 時ちょうどだけを
/// 翌日へ繰り上げ、分は 0〜59、秒は 0〜60、マイクロ秒は 0〜1,000,000 まで許す。
/// 秒の整数部は切り捨て、小数部は 0.5 を 0 から遠い方へ丸めてマイクロ秒にする。
pub(crate) fn make_timestamp(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    seconds: f64,
) -> Result<i64, TimeError> {
    // 暦の計算で `i64` があふれないよう、年を先に制限する。TIMESTAMP で表せる年は
    // この範囲より狭く、最後の `i64` への変換でも範囲外を判定する。
    if !(-1_000_000..=1_000_000).contains(&year) {
        return Err(TimeError::OutOfRange);
    }
    let max_day = days_in_month(year, month).ok_or(TimeError::InvalidDate)?;
    if day < 1 || day > max_day {
        return Err(TimeError::InvalidDate);
    }
    let time_micros = make_time(hour, minute, seconds)?;
    let days = days_from_civil(year, month, day);
    let total = i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(time_micros);
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// 浮動小数点を最近傍への偶数丸めで `i64` にする。
///
/// `no_std` では `f64::round_ties_even` が使えないため、0 方向への切り捨てと小数部の
/// 比較で同じ結果を求める。NaN と無限大と範囲外はエラーにする。
pub(crate) fn round_ties_even(value: f64) -> Result<i64, TimeError> {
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

    /// INTERVAL をこの単位で切り捨てる。
    ///
    /// 暦月と暦日は 0 方向へ切り捨て、マイクロ秒は 1 日の中の時刻ではなく
    /// INTERVAL のマイクロ秒フィールド全体を 0 方向へ切り捨てる。月の単位では
    /// 日とマイクロ秒を落とし、週の単位ではマイクロ秒も落とす。DuckDB 2.0.1 の
    /// `date_trunc(part, INTERVAL)` と同じ挙動にする。
    pub(crate) fn truncate_interval(self, interval: Interval) -> Interval {
        let truncate_i32 = |value: i32, width: i32| value - value % width;
        let truncate_i64 = |value: i64, width: i64| value - value % width;
        let months = interval.months();
        let days = interval.days();
        let micros = interval.micros();
        match self {
            Self::Millennium => Interval::new(truncate_i32(months, 12_000), 0, 0),
            Self::Century => Interval::new(truncate_i32(months, 1_200), 0, 0),
            Self::Decade => Interval::new(truncate_i32(months, 120), 0, 0),
            Self::Year => Interval::new(truncate_i32(months, 12), 0, 0),
            Self::Quarter => Interval::new(truncate_i32(months, 3), 0, 0),
            Self::Month => Interval::new(months, 0, 0),
            Self::Week => Interval::new(months, truncate_i32(days, 7), 0),
            Self::Day => Interval::new(months, days, 0),
            Self::Hour => Interval::new(months, days, truncate_i64(micros, MICROS_PER_HOUR)),
            Self::Minute => Interval::new(months, days, truncate_i64(micros, MICROS_PER_MINUTE)),
            Self::Second => Interval::new(months, days, truncate_i64(micros, MICROS_PER_SECOND)),
            Self::Millisecond => Interval::new(months, days, truncate_i64(micros, 1_000)),
            Self::Microsecond => interval,
        }
    }
}

/// `date_part` が取り出す日時の成分。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DatePartSpec {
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
    /// ISO 週。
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
    /// エポックからの秒数。小数部を含む。
    Epoch,
    /// 曜日。日曜を 0 とする。
    DayOfWeek,
    /// ISO の曜日。月曜を 1 とする。
    IsoDayOfWeek,
    /// 年初からの日数。1 から始まる。
    DayOfYear,
    /// ISO の年。
    IsoYear,
    /// ISO の年と週をまとめた整数。
    YearWeek,
    /// 紀元前かどうか。紀元後は 1、紀元前は 0。
    Era,
    /// タイムゾーンのオフセット (秒)。UTC 固定なので 0。
    Timezone,
    /// タイムゾーンのオフセットの時。UTC 固定なので 0。
    TimezoneHour,
    /// タイムゾーンのオフセットの分。UTC 固定なので 0。
    TimezoneMinute,
    /// ユリウス日。小数部を含む。
    Julian,
}

/// DuckDB 2.0.1 が `date_part` の単位として受理する別名。
const DATE_PART_ALIASES: &[(&str, DatePartSpec)] = &[
    ("millennium", DatePartSpec::Millennium),
    ("millennia", DatePartSpec::Millennium),
    ("mil", DatePartSpec::Millennium),
    ("millenium", DatePartSpec::Millennium),
    ("century", DatePartSpec::Century),
    ("centuries", DatePartSpec::Century),
    ("c", DatePartSpec::Century),
    ("cent", DatePartSpec::Century),
    ("decade", DatePartSpec::Decade),
    ("decades", DatePartSpec::Decade),
    ("dec", DatePartSpec::Decade),
    ("decs", DatePartSpec::Decade),
    ("year", DatePartSpec::Year),
    ("years", DatePartSpec::Year),
    ("y", DatePartSpec::Year),
    ("yr", DatePartSpec::Year),
    ("yrs", DatePartSpec::Year),
    ("quarter", DatePartSpec::Quarter),
    ("quarters", DatePartSpec::Quarter),
    ("month", DatePartSpec::Month),
    ("months", DatePartSpec::Month),
    ("mon", DatePartSpec::Month),
    ("mons", DatePartSpec::Month),
    ("week", DatePartSpec::Week),
    ("weeks", DatePartSpec::Week),
    ("w", DatePartSpec::Week),
    ("weekofyear", DatePartSpec::Week),
    ("day", DatePartSpec::Day),
    ("days", DatePartSpec::Day),
    ("d", DatePartSpec::Day),
    ("dayofweek", DatePartSpec::DayOfWeek),
    ("dow", DatePartSpec::DayOfWeek),
    ("weekday", DatePartSpec::DayOfWeek),
    ("isodow", DatePartSpec::IsoDayOfWeek),
    ("doy", DatePartSpec::DayOfYear),
    ("dayofyear", DatePartSpec::DayOfYear),
    ("isoyear", DatePartSpec::IsoYear),
    ("yearweek", DatePartSpec::YearWeek),
    ("hour", DatePartSpec::Hour),
    ("hours", DatePartSpec::Hour),
    ("h", DatePartSpec::Hour),
    ("hr", DatePartSpec::Hour),
    ("hrs", DatePartSpec::Hour),
    ("minute", DatePartSpec::Minute),
    ("minutes", DatePartSpec::Minute),
    ("min", DatePartSpec::Minute),
    ("mins", DatePartSpec::Minute),
    ("m", DatePartSpec::Minute),
    ("second", DatePartSpec::Second),
    ("seconds", DatePartSpec::Second),
    ("s", DatePartSpec::Second),
    ("sec", DatePartSpec::Second),
    ("secs", DatePartSpec::Second),
    ("millisecond", DatePartSpec::Millisecond),
    ("milliseconds", DatePartSpec::Millisecond),
    ("ms", DatePartSpec::Millisecond),
    ("msec", DatePartSpec::Millisecond),
    ("msecs", DatePartSpec::Millisecond),
    ("microsecond", DatePartSpec::Microsecond),
    ("microseconds", DatePartSpec::Microsecond),
    ("us", DatePartSpec::Microsecond),
    ("usec", DatePartSpec::Microsecond),
    ("usecs", DatePartSpec::Microsecond),
    ("epoch", DatePartSpec::Epoch),
    ("era", DatePartSpec::Era),
    ("timezone", DatePartSpec::Timezone),
    ("timezone_hour", DatePartSpec::TimezoneHour),
    ("timezone_minute", DatePartSpec::TimezoneMinute),
    ("julian", DatePartSpec::Julian),
];

impl DatePartSpec {
    /// 単位名から成分を返す。
    ///
    /// 大文字小文字を無視し、DuckDB 2.0.1 の別名を受け付ける。該当しなければ
    /// `None` を返す。
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        DATE_PART_ALIASES
            .iter()
            .find_map(|(alias, spec)| alias.eq_ignore_ascii_case(name).then_some(*spec))
    }

    /// 文字列リテラルの part で整数を返す単位かどうかを返す。
    ///
    /// `epoch` と `julian` は小数を含むため `DOUBLE` を返す。それ以外の有効な単位は
    /// `BIGINT` を返す。
    pub(crate) fn returns_integer(self) -> bool {
        !matches!(self, Self::Epoch | Self::Julian)
    }

    /// マイクロ秒から成分の値を取り出す。
    ///
    /// `epoch` と `julian` は小数を含むため `f64` で計算する。それ以外の単位は
    /// 整数を `f64` にして返す。`date_part` の結果型は、この値を束縛側で必要に応じて
    /// `BIGINT` へ変換する。
    pub(crate) fn extract(self, micros: i64) -> f64 {
        match self {
            Self::Epoch => micros as f64 / 1_000_000.0,
            Self::Julian => {
                let (days, time_of_day) = split_micros(micros);
                // DuckDB の julian は正午を 0.0 とするユリウス日で、1970-01-01 00:00 は
                // 2440588.0 になる。
                days as f64 + 2_440_588.0 + time_of_day as f64 / 86_400_000_000.0
            }
            _ => self.extract_integer(micros) as f64,
        }
    }

    /// 整数で表せる成分を取り出す。
    pub(crate) fn extract_integer(self, micros: i64) -> i64 {
        let (days, time_of_day) = split_micros(micros);
        if let Some(value) = self.extract_date_integer(days) {
            return value;
        }
        let hour = time_of_day / MICROS_PER_HOUR;
        let minute = (time_of_day / MICROS_PER_MINUTE) % 60;
        let second = (time_of_day / MICROS_PER_SECOND) % 60;
        let micro = time_of_day % MICROS_PER_SECOND;
        match self {
            Self::Hour => hour,
            Self::Minute => minute,
            Self::Second => second,
            Self::Millisecond => second * 1_000 + micro / 1_000,
            Self::Microsecond => second * 1_000_000 + micro,
            Self::Timezone | Self::TimezoneHour | Self::TimezoneMinute => 0,
            Self::Epoch | Self::Julian => 0,
            _ => 0,
        }
    }

    /// 日付系の成分を、1970-01-01 からの日数から取り出す。
    ///
    /// 日付系でない単位なら `None` を返す。
    pub(crate) fn extract_date_integer(self, days: i64) -> Option<i64> {
        let (year, month, day) = civil_from_days(days);
        Some(match self {
            Self::Year => year,
            Self::Quarter => (month - 1) / 3 + 1,
            Self::Month => month,
            Self::Week => iso_week(days).1,
            Self::Day => day,
            Self::DayOfWeek => (weekday_from_days(days) + 1) % 7,
            Self::IsoDayOfWeek => weekday_from_days(days) + 1,
            Self::DayOfYear => days - days_from_civil(year, 1, 1) + 1,
            Self::IsoYear => iso_week(days).0,
            Self::YearWeek => year_week_from_days(days),
            Self::Century => year_part(year, 100),
            Self::Decade => year / 10,
            Self::Millennium => year_part(year, 1_000),
            Self::Era => i64::from(year > 0),
            _ => return None,
        })
    }

    /// DATE から成分を取り出す。
    ///
    /// 日付系の単位は日数から直接計算する。時刻系の単位は 0 を返す。DATE では
    /// 扱えないタイムゾーンの単位は `None` を返す。極端な DATE でも TIMESTAMP へ
    /// 変換せずに計算できる。
    pub(crate) fn extract_date(self, days: i32) -> Option<f64> {
        let days = i64::from(days);
        if let Some(value) = self.extract_date_integer(days) {
            return Some(value as f64);
        }
        match self {
            Self::Hour | Self::Minute | Self::Second | Self::Millisecond | Self::Microsecond => {
                Some(0.0)
            }
            Self::Epoch => Some(days as f64 * 86_400.0),
            Self::Julian => Some(days as f64 + 2_440_588.0),
            _ => None,
        }
    }

    /// TIME から成分を取り出す。
    ///
    /// TIME は 24:00:00 を表せるため、日付へ変換せずに時刻のマイクロ秒から直接
    /// 計算する。DATE/TIMESTAMP 系の単位は `None` を返す。
    pub(crate) fn extract_time(self, time_micros: i64) -> Option<f64> {
        let second = (time_micros / MICROS_PER_SECOND) % 60;
        let micro = time_micros % MICROS_PER_SECOND;
        let value = match self {
            Self::Hour => time_micros / MICROS_PER_HOUR,
            Self::Minute => (time_micros / MICROS_PER_MINUTE) % 60,
            Self::Second => second,
            Self::Millisecond => second * 1_000 + micro / 1_000,
            Self::Microsecond => second * 1_000_000 + micro,
            Self::Epoch => return Some(time_micros as f64 / 1_000_000.0),
            Self::Timezone | Self::TimezoneHour | Self::TimezoneMinute => 0,
            _ => return None,
        };
        Some(value as f64)
    }

    /// INTERVAL から成分を取り出す。
    ///
    /// DuckDB 2.0.1 と同じく、年は月を 12 で割った商、月は余りを使う。
    /// `quarter` は年の部分を無視し、月の余りから計算する。`epoch` は 1 年を
    /// 365.25 日、1 月を 30 日として換算する。
    pub(crate) fn extract_interval(self, interval: &Interval) -> Option<f64> {
        let months = i64::from(interval.months());
        let days = i64::from(interval.days());
        let micros = interval.micros();
        let year = months / 12;
        let month = months % 12;
        let second = (micros / MICROS_PER_SECOND) % 60;
        let micro = micros % MICROS_PER_SECOND;
        let value = match self {
            Self::Millennium => year / 1_000,
            Self::Century => year / 100,
            Self::Decade => year / 10,
            Self::Year => year,
            Self::Quarter => month / 3 + 1,
            Self::Month => month,
            Self::Day => days,
            Self::Hour => micros / MICROS_PER_HOUR,
            Self::Minute => (micros / MICROS_PER_MINUTE) % 60,
            Self::Second => second,
            Self::Millisecond => second * 1_000 + micro / 1_000,
            Self::Microsecond => second * 1_000_000 + micro,
            Self::Epoch => {
                let total_days = year as f64 * 365.25 + month as f64 * 30.0 + days as f64;
                return Some(total_days * 86_400.0 + micros as f64 / 1_000_000.0);
            }
            _ => return None,
        };
        Some(value as f64)
    }
}

/// `date_diff` と `date_sub` が使う差の単位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateDiffUnit {
    /// 千年紀。
    Millennium,
    /// 世紀。
    Century,
    /// 十年。
    Decade,
    /// 年。
    Year,
    /// ISO の年。
    IsoYear,
    /// 四半期。
    Quarter,
    /// 月。
    Month,
    /// 週。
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

/// DuckDB 2.0.1 が `date_diff` と `date_sub` の単位として受理する別名。
///
/// `date_part` と異なり、`dow` や `doy` などは日の差、`epoch` は秒の差、
/// `julian` は日の差として扱う。`era`、`timezone`、`nanosecond` は受理しない。
const DATE_DIFF_ALIASES: &[(&str, DateDiffUnit)] = &[
    ("millennium", DateDiffUnit::Millennium),
    ("millennia", DateDiffUnit::Millennium),
    ("mil", DateDiffUnit::Millennium),
    ("millenium", DateDiffUnit::Millennium),
    ("century", DateDiffUnit::Century),
    ("centuries", DateDiffUnit::Century),
    ("c", DateDiffUnit::Century),
    ("cent", DateDiffUnit::Century),
    ("decade", DateDiffUnit::Decade),
    ("decades", DateDiffUnit::Decade),
    ("dec", DateDiffUnit::Decade),
    ("decs", DateDiffUnit::Decade),
    ("year", DateDiffUnit::Year),
    ("years", DateDiffUnit::Year),
    ("y", DateDiffUnit::Year),
    ("yr", DateDiffUnit::Year),
    ("yrs", DateDiffUnit::Year),
    ("isoyear", DateDiffUnit::IsoYear),
    ("quarter", DateDiffUnit::Quarter),
    ("quarters", DateDiffUnit::Quarter),
    ("month", DateDiffUnit::Month),
    ("months", DateDiffUnit::Month),
    ("mon", DateDiffUnit::Month),
    ("mons", DateDiffUnit::Month),
    ("week", DateDiffUnit::Week),
    ("weeks", DateDiffUnit::Week),
    ("w", DateDiffUnit::Week),
    ("weekofyear", DateDiffUnit::Week),
    ("day", DateDiffUnit::Day),
    ("days", DateDiffUnit::Day),
    ("d", DateDiffUnit::Day),
    ("dayofweek", DateDiffUnit::Day),
    ("dow", DateDiffUnit::Day),
    ("weekday", DateDiffUnit::Day),
    ("isodow", DateDiffUnit::Day),
    ("doy", DateDiffUnit::Day),
    ("dayofyear", DateDiffUnit::Day),
    ("dayofmonth", DateDiffUnit::Day),
    ("julian", DateDiffUnit::Day),
    ("hour", DateDiffUnit::Hour),
    ("hours", DateDiffUnit::Hour),
    ("h", DateDiffUnit::Hour),
    ("hr", DateDiffUnit::Hour),
    ("hrs", DateDiffUnit::Hour),
    ("minute", DateDiffUnit::Minute),
    ("minutes", DateDiffUnit::Minute),
    ("min", DateDiffUnit::Minute),
    ("mins", DateDiffUnit::Minute),
    ("m", DateDiffUnit::Minute),
    ("second", DateDiffUnit::Second),
    ("seconds", DateDiffUnit::Second),
    ("s", DateDiffUnit::Second),
    ("sec", DateDiffUnit::Second),
    ("secs", DateDiffUnit::Second),
    ("epoch", DateDiffUnit::Second),
    ("millisecond", DateDiffUnit::Millisecond),
    ("milliseconds", DateDiffUnit::Millisecond),
    ("ms", DateDiffUnit::Millisecond),
    ("msec", DateDiffUnit::Millisecond),
    ("msecs", DateDiffUnit::Millisecond),
    ("microsecond", DateDiffUnit::Microsecond),
    ("microseconds", DateDiffUnit::Microsecond),
    ("us", DateDiffUnit::Microsecond),
    ("usec", DateDiffUnit::Microsecond),
    ("usecs", DateDiffUnit::Microsecond),
];

impl DateDiffUnit {
    /// 単位名から差の単位を返す。大文字小文字を無視する。
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        DATE_DIFF_ALIASES
            .iter()
            .find_map(|(alias, unit)| alias.eq_ignore_ascii_case(name).then_some(*unit))
    }

    /// TIME と TIME の差に使える単位かどうかを返す。
    ///
    /// DuckDB の `date_diff` と `date_sub` は TIME に対して時刻の単位だけを受け付け、
    /// 日以上の単位は実行時エラーにする。
    pub(crate) fn supports_time(self) -> bool {
        matches!(
            self,
            Self::Microsecond | Self::Millisecond | Self::Second | Self::Minute | Self::Hour
        )
    }

    /// `date_diff` と同じく、開始から終了までにまたいだ単位の境界の数を返す。
    ///
    /// マイクロ秒から日までは、両方の日時を単位の境界へ切り捨ててから引く。
    /// 週は日の差を 7 で切り捨てる。月は年月の通し番号の差、四半期は通し番号を
    /// 3 で割った値の差、年は年の差、ISO 年は ISO 週の年の差を取る。十年と世紀と
    /// 千年紀は年を 10、100、1,000 で割った値の差を取る。DuckDB 2.0.1 と同じく、
    /// マイクロ秒から日の境界は床方向へ、四半期と十年と世紀と千年紀の割り算は
    /// 0 方向へ切り捨てる。
    pub(crate) fn boundary_difference(self, start: i64, end: i64) -> Result<i64, TimeError> {
        match self {
            Self::Microsecond => end.checked_sub(start).ok_or(TimeError::OutOfRange),
            Self::Millisecond | Self::Second | Self::Minute | Self::Hour => {
                let width = match self {
                    Self::Millisecond => 1_000,
                    Self::Second => MICROS_PER_SECOND,
                    Self::Minute => MICROS_PER_MINUTE,
                    Self::Hour => MICROS_PER_HOUR,
                    _ => unreachable!("単位の幅を持つ分岐だけを通る"),
                };
                Ok(end.div_euclid(width) - start.div_euclid(width))
            }
            Self::Day => Ok(split_micros(end).0 - split_micros(start).0),
            Self::Week => Ok((split_micros(end).0 - split_micros(start).0) / 7),
            Self::Month
            | Self::Quarter
            | Self::Year
            | Self::IsoYear
            | Self::Decade
            | Self::Century
            | Self::Millennium => {
                let (start_year, start_month, _, _) = date_time_fields(start);
                let (end_year, end_month, _, _) = date_time_fields(end);
                Ok(calendar_boundary_difference(
                    self,
                    split_micros(start).0,
                    start_year,
                    start_month,
                    split_micros(end).0,
                    end_year,
                    end_month,
                ))
            }
        }
    }

    /// `date_diff` の DATE 版。両方の値を日数として扱う。
    ///
    /// DuckDB と同じく、マイクロ秒から時の差は両方の DATE をマイクロ秒へ変換して
    /// から計算するため、TIMESTAMP で表せない DATE では実行時エラーになる。日の差は
    /// 日数のまま計算し、月以上の単位は暦の成分から計算する。
    pub(crate) fn boundary_difference_date(
        self,
        start_days: i64,
        end_days: i64,
    ) -> Result<i64, TimeError> {
        match self {
            Self::Microsecond | Self::Millisecond | Self::Second | Self::Minute | Self::Hour => {
                self.boundary_difference(days_to_micros(start_days)?, days_to_micros(end_days)?)
            }
            Self::Day => end_days
                .checked_sub(start_days)
                .ok_or(TimeError::OutOfRange),
            Self::Week => end_days
                .checked_sub(start_days)
                .ok_or(TimeError::OutOfRange)
                .map(|days| days / 7),
            Self::Month
            | Self::Quarter
            | Self::Year
            | Self::IsoYear
            | Self::Decade
            | Self::Century
            | Self::Millennium => {
                let (start_year, start_month, _) = civil_from_days(start_days);
                let (end_year, end_month, _) = civil_from_days(end_days);
                Ok(calendar_boundary_difference(
                    self,
                    start_days,
                    start_year,
                    start_month,
                    end_days,
                    end_year,
                    end_month,
                ))
            }
        }
    }

    /// `date_sub` と同じく、開始から終了までに収まる完了した単位の数を返す。
    ///
    /// 向きが逆の場合は符号を反転する。マイクロ秒から週までは経過したマイクロ秒を
    /// 単位の幅で割り、0 方向へ切り捨てる。月は暦の月、四半期、年、ISO 年、十年、
    /// 世紀、千年紀は完了した月の数を 3、12、12、120、1,200、12,000 で割る。
    pub(crate) fn complete_difference(self, start: i64, end: i64) -> Result<i64, TimeError> {
        match self {
            Self::Month
            | Self::Quarter
            | Self::Year
            | Self::IsoYear
            | Self::Decade
            | Self::Century
            | Self::Millennium => {
                let months = complete_months(start, end);
                let divisor = match self {
                    Self::Month => 1,
                    Self::Quarter => 3,
                    Self::Year | Self::IsoYear => 12,
                    Self::Decade => 120,
                    Self::Century => 1_200,
                    Self::Millennium => 12_000,
                    _ => unreachable!("完了した月の数を使う分岐だけを通る"),
                };
                Ok(months / divisor)
            }
            Self::Week
            | Self::Day
            | Self::Hour
            | Self::Minute
            | Self::Second
            | Self::Millisecond
            | Self::Microsecond => {
                let width: i128 = match self {
                    Self::Week => 7 * i128::from(MICROS_PER_DAY),
                    Self::Day => i128::from(MICROS_PER_DAY),
                    Self::Hour => i128::from(MICROS_PER_HOUR),
                    Self::Minute => i128::from(MICROS_PER_MINUTE),
                    Self::Second => i128::from(MICROS_PER_SECOND),
                    Self::Millisecond => 1_000,
                    Self::Microsecond => 1,
                    _ => unreachable!("経過時間を割る分岐だけを通る"),
                };
                let count = (i128::from(end) - i128::from(start)) / width;
                i64::try_from(count).map_err(|_| TimeError::OutOfRange)
            }
        }
    }
}

/// 暦の成分から、月以上の単位でまたいだ境界の数を返す。
///
/// 日数は ISO 週の年を求めるために使う。月と四半期の割り算は 0 方向へ切り捨てる。
fn calendar_boundary_difference(
    unit: DateDiffUnit,
    start_days: i64,
    start_year: i64,
    start_month: i64,
    end_days: i64,
    end_year: i64,
    end_month: i64,
) -> i64 {
    match unit {
        DateDiffUnit::Month => {
            (end_year * 12 + end_month - 1) - (start_year * 12 + start_month - 1)
        }
        DateDiffUnit::Quarter => {
            // DuckDB は月の通し番号を 3 で 0 方向へ割った差を使う。
            // 紀元前では単純な四半期番号の差と一致しない。
            (end_year * 12 + end_month - 1) / 3 - (start_year * 12 + start_month - 1) / 3
        }
        DateDiffUnit::Year => end_year - start_year,
        DateDiffUnit::IsoYear => iso_week(end_days).0 - iso_week(start_days).0,
        DateDiffUnit::Decade => end_year / 10 - start_year / 10,
        DateDiffUnit::Century => end_year / 100 - start_year / 100,
        DateDiffUnit::Millennium => end_year / 1_000 - start_year / 1_000,
        _ => unreachable!("暦の成分を使う単位だけを通る"),
    }
}

/// 2 つの日時の間に完了した暦の月の数を返す。
///
/// DuckDB の `date_sub` と同じく、向きが逆なら符号を反転する。開始に月を足した
/// 日時が終了を超える場合は 1 か月少なくする。月を足すときは、足した先の月に
/// ない日をその月の最終日へ切り詰める。
fn complete_months(start: i64, end: i64) -> i64 {
    if start == end {
        return 0;
    }
    if start > end {
        return -complete_months(end, start);
    }
    let (start_year, start_month, _, _) = date_time_fields(start);
    let (end_year, end_month, end_day, end_time) = date_time_fields(end);
    let months = (end_year * 12 + end_month - 1) - (start_year * 12 + start_month - 1);
    let candidate = add_months_fields(start, months);
    if candidate <= (end_year, end_month, end_day, end_time) {
        months
    } else {
        months - 1
    }
}

/// 日時に月を足し、月末に切り詰めた年月日と時刻を返す。
fn add_months_fields(micros: i64, months: i64) -> (i64, i64, i64, i64) {
    let (year, month, day, time_of_day) = date_time_fields(micros);
    let total_months = year * 12 + month - 1 + months;
    let new_year = total_months.div_euclid(12);
    let new_month = total_months.rem_euclid(12) + 1;
    let new_day = day.min(days_in_month(new_year, new_month).expect("月は 1 から 12 の範囲にある"));
    (new_year, new_month, new_day, time_of_day)
}

/// マイクロ秒から年、月、日、1 日の中の時刻を取り出す。
fn date_time_fields(micros: i64) -> (i64, i64, i64, i64) {
    let (days, time_of_day) = split_micros(micros);
    let (year, month, day) = civil_from_days(days);
    (year, month, day, time_of_day)
}

/// 年を指定した幅の世紀や千年紀へ切り捨てる。
///
/// 紀元後は年 1 から数えるため、年 2024 の世紀は 21 になる。紀元前と年 0 は年を
/// 0 方向へ寄せて数える。年 0 の世紀は -1、年 -1 の世紀は -1 になる。
fn year_part(year: i64, width: i64) -> i64 {
    let base = (year - 1).div_euclid(width);
    base + i64::from(year > 0)
}

/// 日数の ISO 週の年と週番号を返す。
///
/// その週の木曜日が属する年を ISO の年とし、木曜日の年初からの日数から週番号を求める。
fn iso_week(days: i64) -> (i64, i64) {
    let weekday = weekday_from_days(days);
    // 月曜を 0 とする曜日から、その週の木曜日の日数へ直す。
    let thursday = days - weekday + 3;
    let (iso_year, _, _) = civil_from_days(thursday);
    let day_of_year = thursday - days_from_civil(iso_year, 1, 1) + 1;
    (iso_year, (day_of_year - 1) / 7 + 1)
}

#[cfg(test)]
mod tests {
    use super::{
        DateDiffUnit, DatePartSpec, DateTruncPart, StrftimeError, StrptimeError, TimeError,
        civil_from_days, date_from_micros, date_to_micros, day_name, days_from_civil, format_date,
        format_strftime, format_time, format_timestamp, format_timestamptz, last_day_of_month,
        make_date, make_time, make_timestamp, month_name, nanosecond, parse_date, parse_strptime,
        parse_time, parse_timestamp, parse_timestamptz, seconds_to_micros,
        strptime_format_is_timestamptz, time_from_micros, weekday_from_days, year_week,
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
        // コロンの直後に数字がなければ、分と秒を 0 として受け付ける
        for (text, expected) in [
            ("2024-01-01 12:", "2024-01-01 12:00:00"),
            ("2024-01-01 12:34:", "2024-01-01 12:34:00"),
        ] {
            assert_eq!(
                parse_timestamp(text),
                parse_timestamp(expected),
                "省略した分と秒: {text}"
            );
        }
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

    #[test]
    fn date_part_extracts_timestamp_components() {
        // DuckDB 2.0.1 の CLI で確認した値を固定する
        let micros = parse_timestamp("2024-05-19 12:34:56.789123").expect("解析できる");
        let cases = [
            (DatePartSpec::Year, 2024.0),
            (DatePartSpec::Quarter, 2.0),
            (DatePartSpec::Month, 5.0),
            (DatePartSpec::Week, 20.0),
            (DatePartSpec::Day, 19.0),
            (DatePartSpec::Hour, 12.0),
            (DatePartSpec::Minute, 34.0),
            (DatePartSpec::Second, 56.0),
            (DatePartSpec::Millisecond, 56_789.0),
            (DatePartSpec::Microsecond, 56_789_123.0),
            (DatePartSpec::Epoch, 1_716_122_096.789_123),
            (DatePartSpec::DayOfWeek, 0.0),
            (DatePartSpec::IsoDayOfWeek, 7.0),
            (DatePartSpec::DayOfYear, 140.0),
            (DatePartSpec::IsoYear, 2024.0),
            (DatePartSpec::Century, 21.0),
            (DatePartSpec::Decade, 202.0),
            (DatePartSpec::Millennium, 3.0),
            (DatePartSpec::Era, 1.0),
            (DatePartSpec::Timezone, 0.0),
            (DatePartSpec::TimezoneHour, 0.0),
            (DatePartSpec::TimezoneMinute, 0.0),
            (DatePartSpec::Julian, 2_460_450.524_268_392_5),
        ];
        for (spec, expected) in cases {
            assert_eq!(spec.extract(micros), expected, "成分の値: {spec:?}");
        }
    }

    #[test]
    fn date_part_uses_iso_weeks() {
        // 年初と年末で ISO 週の年が前後の年にまたがる
        let cases = [
            ("2023-01-01", 52, 2022),
            ("2023-12-31", 52, 2023),
            ("2024-01-01", 1, 2024),
            ("2024-12-31", 1, 2025),
            ("1970-01-01", 1, 1970),
            ("1969-12-31", 1, 1970),
        ];
        for (text, week, iso_year) in cases {
            let micros = parse_timestamp(text).expect("解析できる");
            assert_eq!(
                DatePartSpec::Week.extract(micros),
                f64::from(week),
                "ISO 週: {text}"
            );
            assert_eq!(
                DatePartSpec::IsoYear.extract(micros),
                f64::from(iso_year),
                "ISO 年: {text}"
            );
        }
    }

    #[test]
    fn date_part_handles_bc_years() {
        // 紀元前と年 0 の世紀、十年、千年紀、紀元、ISO 週は DuckDB と同じ値になる
        let cases = [
            ("0001-01-01 (BC)", (0.0, -1.0, 0.0, -1.0, 0.0, 52.0, -1.0)),
            ("0002-01-01 (BC)", (-1.0, -1.0, 0.0, -1.0, 0.0, 53.0, -2.0)),
        ];
        for (text, expected) in cases {
            let micros = parse_timestamp(text).expect("解析できる");
            let (year, century, decade, millennium, era, week, iso_year) = expected;
            assert_eq!(DatePartSpec::Year.extract(micros), year, "年: {text}");
            assert_eq!(
                DatePartSpec::Century.extract(micros),
                century,
                "世紀: {text}"
            );
            assert_eq!(DatePartSpec::Decade.extract(micros), decade, "十年: {text}");
            assert_eq!(
                DatePartSpec::Millennium.extract(micros),
                millennium,
                "千年紀: {text}"
            );
            assert_eq!(DatePartSpec::Era.extract(micros), era, "紀元: {text}");
            assert_eq!(DatePartSpec::Week.extract(micros), week, "週: {text}");
            assert_eq!(
                DatePartSpec::IsoYear.extract(micros),
                iso_year,
                "ISO 年: {text}"
            );
        }
        // 紀元前の曜日と年初からの日数
        let micros = parse_timestamp("0001-12-31 (BC)").expect("解析できる");
        assert_eq!(DatePartSpec::Week.extract(micros), 52.0, "1 BC の年末の週");
        assert_eq!(
            DatePartSpec::IsoYear.extract(micros),
            0.0,
            "1 BC の年末の ISO 年"
        );
        assert_eq!(
            DatePartSpec::DayOfWeek.extract(micros),
            0.0,
            "1 BC の年末の曜日"
        );
        assert_eq!(
            DatePartSpec::IsoDayOfWeek.extract(micros),
            7.0,
            "1 BC の年末の ISO 曜日"
        );
        assert_eq!(
            DatePartSpec::DayOfYear.extract(micros),
            366.0,
            "1 BC は閏年"
        );
        let micros = parse_timestamp("0002-01-01 (BC)").expect("解析できる");
        assert_eq!(DatePartSpec::DayOfWeek.extract(micros), 5.0, "2 BC の曜日");
        assert_eq!(
            DatePartSpec::IsoDayOfWeek.extract(micros),
            5.0,
            "2 BC の ISO 曜日"
        );
    }

    #[test]
    fn date_part_epoch_and_julian_keep_fractions() {
        // エポック直前のマイクロ秒を欠落させない
        let micros = parse_timestamp("1969-12-31 23:59:59.999999").expect("解析できる");
        assert_eq!(DatePartSpec::Epoch.extract(micros), -0.000_001, "epoch");
        assert_eq!(DatePartSpec::Julian.extract(micros), 2_440_588.0, "julian");
    }

    #[test]
    fn component_helpers_match_duckdb() {
        // DuckDB 2.0.1 の CLI で確認した英語名、ナノ秒、ISO 年週
        let micros = parse_timestamp("2024-05-19 12:34:56.789123").expect("解析できる");
        assert_eq!(day_name(micros), "Sunday", "曜日名");
        assert_eq!(month_name(micros), "May", "月名");
        assert_eq!(nanosecond(micros), 56_789_123_000, "ナノ秒");
        assert_eq!(year_week(micros), 202_420, "ISO 年週");
        let bc = parse_timestamp("0002-01-01 (BC)").expect("解析できる");
        assert_eq!(day_name(bc), "Friday", "紀元前の曜日名");
        assert_eq!(month_name(bc), "January", "紀元前の月名");
        let tiny = parse_timestamp("1969-12-31 23:59:59.999999").expect("解析できる");
        assert_eq!(nanosecond(tiny), 59_999_999_000, "負の値に近いナノ秒");
        assert_eq!(day_name(tiny), "Wednesday", "1969-12-31 の曜日名");
        assert_eq!(month_name(tiny), "December", "1969-12-31 の月名");

        // ISO 週の年が負や 0 のときは、年週を 0 方向へ符号を付けた整数にする
        for (text, expected) in [
            ("2023-01-01", 202_252),
            ("2024-12-31", 202_501),
            ("1970-01-01", 197_001),
            ("1969-12-31", 197_001),
            ("0001-01-01 (BC)", -152),
            ("0002-01-01 (BC)", -253),
            ("0004-01-01 (BC)", -301),
            ("0001-12-31 (BC)", -52),
            ("0002-12-31 (BC)", -152),
        ] {
            let micros = parse_timestamp(text).expect("解析できる");
            assert_eq!(year_week(micros), expected, "yearweek: {text}");
        }
    }

    #[test]
    fn date_part_aliases_and_integer_types() {
        // 大文字小文字を区別せず、DuckDB の別名を受理する
        assert_eq!(DatePartSpec::from_name("YEAR"), Some(DatePartSpec::Year));
        assert_eq!(DatePartSpec::from_name("m"), Some(DatePartSpec::Minute));
        assert_eq!(
            DatePartSpec::from_name("dow"),
            Some(DatePartSpec::DayOfWeek)
        );
        assert_eq!(
            DatePartSpec::from_name("weekday"),
            Some(DatePartSpec::DayOfWeek)
        );
        assert_eq!(
            DatePartSpec::from_name("weekofyear"),
            Some(DatePartSpec::Week)
        );
        assert_eq!(
            DatePartSpec::from_name("isoyear"),
            Some(DatePartSpec::IsoYear)
        );
        assert_eq!(
            DatePartSpec::from_name("julian"),
            Some(DatePartSpec::Julian)
        );
        assert_eq!(DatePartSpec::from_name("bogus"), None);
        // epoch と julian だけが DOUBLE を返す
        for spec in [
            DatePartSpec::Millennium,
            DatePartSpec::Century,
            DatePartSpec::Decade,
            DatePartSpec::Year,
            DatePartSpec::Quarter,
            DatePartSpec::Month,
            DatePartSpec::Week,
            DatePartSpec::Day,
            DatePartSpec::Hour,
            DatePartSpec::Minute,
            DatePartSpec::Second,
            DatePartSpec::Millisecond,
            DatePartSpec::Microsecond,
            DatePartSpec::DayOfWeek,
            DatePartSpec::IsoDayOfWeek,
            DatePartSpec::DayOfYear,
            DatePartSpec::IsoYear,
            DatePartSpec::Era,
            DatePartSpec::Timezone,
            DatePartSpec::TimezoneHour,
            DatePartSpec::TimezoneMinute,
        ] {
            assert!(spec.returns_integer(), "整数を返す: {spec:?}");
        }
        assert!(!DatePartSpec::Epoch.returns_integer(), "epoch は小数を返す");
        assert!(
            !DatePartSpec::Julian.returns_integer(),
            "julian は小数を返す"
        );
    }

    #[test]
    fn date_diff_and_date_sub_aliases_match_duckdb() {
        // DuckDB 2.0.1 の date_diff と date_sub が受理する単位と別名
        for (name, unit) in [
            ("YEAR", DateDiffUnit::Year),
            ("years", DateDiffUnit::Year),
            ("isoyear", DateDiffUnit::IsoYear),
            ("quarter", DateDiffUnit::Quarter),
            ("mon", DateDiffUnit::Month),
            ("weekofyear", DateDiffUnit::Week),
            ("dow", DateDiffUnit::Day),
            ("weekday", DateDiffUnit::Day),
            ("dayofyear", DateDiffUnit::Day),
            ("dayofmonth", DateDiffUnit::Day),
            ("julian", DateDiffUnit::Day),
            ("epoch", DateDiffUnit::Second),
            ("sec", DateDiffUnit::Second),
            ("ms", DateDiffUnit::Millisecond),
            ("usec", DateDiffUnit::Microsecond),
            ("decs", DateDiffUnit::Decade),
            ("cent", DateDiffUnit::Century),
            ("millenium", DateDiffUnit::Millennium),
        ] {
            assert_eq!(
                DateDiffUnit::from_name(name),
                Some(unit),
                "date_diff の別名: {name}"
            );
        }
        // date_diff が扱わない単位
        for name in ["era", "timezone", "timezone_hour", "nanosecond", "bogus"] {
            assert_eq!(
                DateDiffUnit::from_name(name),
                None,
                "date_diff の未対応の単位: {name}"
            );
        }
    }

    #[test]
    fn date_diff_counts_boundaries_and_components() {
        let micros = |text: &str| parse_timestamp(text).expect("解析できる");
        // 日以下は単位の境界をまたいだ回数になる
        for (unit, start, end, expected) in [
            (
                DateDiffUnit::Day,
                "2024-01-01 23:00:00",
                "2024-01-02 01:00:00",
                1,
            ),
            (
                DateDiffUnit::Hour,
                "2024-01-01 00:59:59",
                "2024-01-01 01:00:00",
                1,
            ),
            (
                DateDiffUnit::Second,
                "1970-01-01 00:00:00.5",
                "1970-01-01 00:00:01.4",
                1,
            ),
            (
                DateDiffUnit::Second,
                "1970-01-01 00:00:00.1",
                "1970-01-01 00:00:00.9",
                0,
            ),
            (
                DateDiffUnit::Second,
                "1969-12-31 23:59:59.5",
                "1970-01-01 00:00:00.1",
                1,
            ),
            (
                DateDiffUnit::Millisecond,
                "1970-01-01 00:00:00.0005",
                "1970-01-01 00:00:00.0014",
                1,
            ),
            (
                DateDiffUnit::Microsecond,
                "1970-01-01 00:00:00.000001",
                "1970-01-01 00:00:00.000003",
                2,
            ),
            (
                DateDiffUnit::Microsecond,
                "1969-12-31 23:59:59.999999",
                "1970-01-01 00:00:00",
                1,
            ),
        ] {
            assert_eq!(
                unit.boundary_difference(micros(start), micros(end)),
                Ok(expected),
                "境界の差: {unit:?} {start} -> {end}"
            );
        }
        // 逆向きの差は符号が反対になる
        assert_eq!(
            DateDiffUnit::Day
                .boundary_difference(micros("2024-01-02 01:00:00"), micros("2024-01-01 23:00:00")),
            Ok(-1),
            "日を戻る"
        );
        assert_eq!(
            DateDiffUnit::Second.boundary_difference(
                micros("1970-01-01 00:00:01.4"),
                micros("1970-01-01 00:00:00.5")
            ),
            Ok(-1),
            "秒を戻る"
        );

        // 週は日の差を 7 で切り捨てる。ISO 週の境界では数えない。
        for (start, end, expected) in [
            ("2024-01-01", "2024-01-07", 0),
            ("2024-01-01", "2024-01-08", 1),
            ("2024-01-01", "2024-01-09", 1),
            ("2024-01-01", "2024-01-14", 1),
            ("2024-01-01", "2024-01-15", 2),
            ("2024-01-07", "2024-01-08", 0),
            ("2024-01-08", "2024-01-01", -1),
            ("2024-01-09", "2024-01-01", -1),
        ] {
            assert_eq!(
                DateDiffUnit::Week.boundary_difference(micros(start), micros(end)),
                Ok(expected),
                "週の差: {start} -> {end}"
            );
        }

        // 月、四半期、年、ISO 年、十年、世紀、千年紀は成分の差を取る
        for (unit, start, end, expected) in [
            (DateDiffUnit::Month, "2024-01-31", "2024-02-01", 1),
            (DateDiffUnit::Month, "2024-01-31", "2024-03-01", 2),
            (DateDiffUnit::Month, "2024-02-01", "2024-01-31", -1),
            (DateDiffUnit::Quarter, "2024-02-01", "2024-04-01", 1),
            (DateDiffUnit::Quarter, "2024-03-31", "2024-04-01", 1),
            (DateDiffUnit::Quarter, "2023-12-31", "2024-01-01", 1),
            (DateDiffUnit::Year, "2023-12-31", "2024-01-01", 1),
            (DateDiffUnit::Year, "2024-01-01", "2023-12-31", -1),
            (DateDiffUnit::IsoYear, "2023-01-01", "2023-01-02", 1),
            (DateDiffUnit::IsoYear, "2022-12-31", "2023-01-01", 0),
            (DateDiffUnit::Decade, "2019-01-01", "2028-01-01", 1),
            (DateDiffUnit::Decade, "2019-12-31", "2020-01-01", 1),
            (DateDiffUnit::Century, "2000-12-31", "2001-01-01", 0),
            (DateDiffUnit::Century, "2001-01-01", "2100-01-01", 1),
            (DateDiffUnit::Millennium, "2000-12-31", "2001-01-01", 0),
            (DateDiffUnit::Millennium, "2001-01-01", "3001-01-01", 1),
        ] {
            assert_eq!(
                unit.boundary_difference(micros(start), micros(end)),
                Ok(expected),
                "成分の差: {unit:?} {start} -> {end}"
            );
        }

        // 紀元前と年 0 の差
        for (unit, start, end, expected) in [
            (
                DateDiffUnit::Month,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -23,
            ),
            (
                DateDiffUnit::Quarter,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -7,
            ),
            (DateDiffUnit::Quarter, "0002-02-28 (BC)", "2024-01-01", 8099),
            (
                DateDiffUnit::Quarter,
                "0002-01-01 (BC)",
                "0002-02-28 (BC)",
                1,
            ),
            (
                DateDiffUnit::Quarter,
                "0002-12-01 (BC)",
                "0001-01-01 (BC)",
                0,
            ),
            (DateDiffUnit::Year, "0001-12-31 (BC)", "0002-01-01 (BC)", -1),
            (
                DateDiffUnit::IsoYear,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -2,
            ),
            (
                DateDiffUnit::Week,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -104,
            ),
            (
                DateDiffUnit::Day,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -730,
            ),
            (
                DateDiffUnit::Decade,
                "0009-01-01 (BC)",
                "0010-01-01 (BC)",
                0,
            ),
            (
                DateDiffUnit::Century,
                "0001-01-01 (BC)",
                "0101-01-01 (BC)",
                -1,
            ),
            (
                DateDiffUnit::Millennium,
                "0001-01-01 (BC)",
                "1001-01-01 (BC)",
                -1,
            ),
        ] {
            assert_eq!(
                unit.boundary_difference(micros(start), micros(end)),
                Ok(expected),
                "紀元前の差: {unit:?} {start} -> {end}"
            );
        }

        // マイクロ秒の差が i64 の範囲を超える場合はエラーになる
        assert_eq!(
            DateDiffUnit::Microsecond.boundary_difference(i64::MIN, i64::MAX),
            Err(TimeError::OutOfRange),
            "マイクロ秒の差のオーバーフロー"
        );
    }

    #[test]
    fn date_sub_counts_complete_units() {
        let micros = |text: &str| parse_timestamp(text).expect("解析できる");
        // マイクロ秒から週までは経過した時間のうち、完了した単位だけを数える
        for (unit, start, end, expected) in [
            (
                DateDiffUnit::Hour,
                "2024-01-01 00:59:59",
                "2024-01-01 01:00:00",
                0,
            ),
            (
                DateDiffUnit::Hour,
                "2024-01-01 01:00:00",
                "2024-01-01 02:30:00",
                1,
            ),
            (
                DateDiffUnit::Day,
                "2024-01-01 00:00:00",
                "2024-01-02 01:00:00",
                1,
            ),
            (
                DateDiffUnit::Day,
                "2024-01-01 00:00:00",
                "2024-01-01 23:00:00",
                0,
            ),
            (
                DateDiffUnit::Second,
                "1970-01-01 00:00:00.5",
                "1970-01-01 00:00:01.4",
                0,
            ),
            (
                DateDiffUnit::Week,
                "2024-01-01 23:00:00",
                "2024-01-08 01:00:00",
                0,
            ),
            (
                DateDiffUnit::Week,
                "2024-01-01 23:00:00",
                "2024-01-08 23:00:00",
                1,
            ),
            (DateDiffUnit::Week, "2024-01-01", "2024-01-15", 2),
            (
                DateDiffUnit::Day,
                "2024-01-03 01:00:00",
                "2024-01-01 00:00:00",
                -2,
            ),
        ] {
            assert_eq!(
                unit.complete_difference(micros(start), micros(end)),
                Ok(expected),
                "完了した時間: {unit:?} {start} -> {end}"
            );
        }

        // 月は暦の月で数え、月末の日を短い月へ切り詰める
        for (unit, start, end, expected) in [
            (DateDiffUnit::Month, "2024-01-31", "2024-02-28", 0),
            (DateDiffUnit::Month, "2024-01-31", "2024-02-29", 1),
            (DateDiffUnit::Month, "2025-01-31", "2025-02-28", 1),
            (DateDiffUnit::Month, "2025-01-30", "2025-02-28", 1),
            (DateDiffUnit::Month, "2025-01-31", "2025-02-27", 0),
            (DateDiffUnit::Month, "2024-01-31", "2024-03-01", 1),
            (
                DateDiffUnit::Month,
                "2024-01-31 12:00:00",
                "2024-02-29 11:00:00",
                0,
            ),
            (
                DateDiffUnit::Month,
                "2024-01-31 12:00:00",
                "2024-02-29 12:00:00",
                1,
            ),
            (DateDiffUnit::Month, "2024-02-29", "2024-01-31", -1),
            (
                DateDiffUnit::Month,
                "0001-12-31 (BC)",
                "0002-01-01 (BC)",
                -23,
            ),
        ] {
            assert_eq!(
                unit.complete_difference(micros(start), micros(end)),
                Ok(expected),
                "完了した月: {unit:?} {start} -> {end}"
            );
        }

        // 四半期、年、ISO 年、十年、世紀、千年紀は完了した月の数から求める
        for (unit, start, end, expected) in [
            (DateDiffUnit::Quarter, "2024-01-31", "2024-07-30", 1),
            (DateDiffUnit::Quarter, "2024-01-31", "2024-07-31", 2),
            (DateDiffUnit::Quarter, "2024-01-31", "2024-04-29", 0),
            (DateDiffUnit::Quarter, "2024-01-31", "2024-04-30", 1),
            (DateDiffUnit::Quarter, "2024-02-01", "2024-05-01", 1),
            (DateDiffUnit::Quarter, "2024-02-01", "2024-04-01", 0),
            (DateDiffUnit::Year, "2024-02-29", "2025-02-28", 1),
            (DateDiffUnit::Year, "2024-02-29", "2025-02-27", 0),
            (DateDiffUnit::Year, "2024-02-29", "2028-02-28", 3),
            (DateDiffUnit::Year, "2024-02-29", "2028-02-29", 4),
            (DateDiffUnit::Year, "2024-02-29", "2032-02-28", 7),
            (DateDiffUnit::Year, "2024-02-29", "2032-02-29", 8),
            (DateDiffUnit::IsoYear, "2023-01-01", "2023-12-31", 0),
            (DateDiffUnit::IsoYear, "2022-12-31", "2024-12-31", 2),
            (DateDiffUnit::Decade, "2000-06-01", "2010-06-01", 1),
            (DateDiffUnit::Decade, "2000-06-01", "2009-06-01", 0),
            (DateDiffUnit::Decade, "2000-12-31", "2010-01-01", 0),
            (DateDiffUnit::Decade, "2000-01-01", "2010-01-01", 1),
            (DateDiffUnit::Century, "2000-02-29", "2100-02-28", 1),
            (DateDiffUnit::Century, "2000-02-29", "2100-02-27", 0),
            (DateDiffUnit::Millennium, "2000-02-29", "3000-02-28", 1),
            (DateDiffUnit::Millennium, "0002-01-01 (BC)", "0999-01-01", 1),
            (DateDiffUnit::Millennium, "0001-01-01 (BC)", "0999-01-01", 0),
            (DateDiffUnit::Year, "0002-01-01 (BC)", "0009-01-01", 10),
            (DateDiffUnit::Decade, "0002-01-01 (BC)", "0009-01-01", 1),
            (DateDiffUnit::Century, "0002-01-01 (BC)", "0099-01-01", 1),
            (DateDiffUnit::Century, "0001-01-01 (BC)", "0099-01-01", 0),
        ] {
            assert_eq!(
                unit.complete_difference(micros(start), micros(end)),
                Ok(expected),
                "完了した暦の単位: {unit:?} {start} -> {end}"
            );
        }

        // 終了と開始が同じ場合は 0、向きが逆なら符号が反対になる
        assert_eq!(
            DateDiffUnit::Month.complete_difference(micros("2024-01-31"), micros("2024-01-31")),
            Ok(0),
            "同じ日時"
        );
        assert_eq!(
            DateDiffUnit::Year.complete_difference(micros("2025-02-28"), micros("2024-02-29")),
            Ok(-1),
            "年を戻る"
        );

        // マイクロ秒の差がオーバーフローしても、ミリ秒なら i128 で数えられる
        assert_eq!(
            DateDiffUnit::Microsecond.complete_difference(i64::MIN, i64::MAX),
            Err(TimeError::OutOfRange),
            "マイクロ秒の完了数のオーバーフロー"
        );
        assert_eq!(
            DateDiffUnit::Millisecond.complete_difference(i64::MIN, i64::MAX),
            Ok(18_446_744_073_709_551),
            "ミリ秒の完了数は i64 に収まる"
        );
    }

    #[test]
    fn strftime_formats_duckdb_specifiers() {
        // 2024-05-19 は日曜、通算日は 140、ISO 週は 20 である
        let micros = parse_timestamp("2024-05-19 12:34:56.789123").expect("解析できる");
        for (format, expected) in [
            ("%a", "Sun"),
            ("%A", "Sunday"),
            ("%b", "May"),
            ("%B", "May"),
            ("%h", "May"),
            ("%c", "2024-05-19 12:34:56"),
            ("%d", "19"),
            ("%-d", "19"),
            ("%f", "789123"),
            ("%g", "789"),
            ("%G", "2024"),
            ("%H", "12"),
            ("%-H", "12"),
            ("%I", "12"),
            ("%-I", "12"),
            ("%j", "140"),
            ("%-j", "140"),
            ("%m", "05"),
            ("%-m", "5"),
            ("%M", "34"),
            ("%-M", "34"),
            ("%n", "789123000"),
            ("%p", "PM"),
            ("%S", "56"),
            ("%-S", "56"),
            ("%T", "12:34:56"),
            ("%u", "7"),
            ("%U", "20"),
            ("%V", "20"),
            ("%w", "0"),
            ("%W", "20"),
            ("%x", "2024-05-19"),
            ("%X", "12:34:56"),
            ("%y", "24"),
            ("%-y", "24"),
            ("%Y", "2024"),
            ("%z", "+00"),
        ] {
            let actual = format_strftime(micros, false, format).expect("整形できる");
            assert_eq!(actual, expected, "書式: {format}");
        }
        // %Z は TIMESTAMP では空、TIMESTAMPTZ では UTC になる
        assert_eq!(
            format_strftime(micros, false, "%Z").expect("整形できる"),
            "",
            "TIMESTAMP の %Z"
        );
        assert_eq!(
            format_strftime(micros, true, "%Z").expect("整形できる"),
            "UTC",
            "TIMESTAMPTZ の %Z"
        );
        assert_eq!(
            format_strftime(micros, true, "%z").expect("整形できる"),
            "+00",
            "TIMESTAMPTZ の %z"
        );
        // 指定子以外の文字と %%
        assert_eq!(
            format_strftime(micros, false, "%%").expect("整形できる"),
            "%",
            "パーセント"
        );
        assert_eq!(
            format_strftime(micros, false, "%A, %-d %B %Y - %I:%M:%S %p").expect("整形できる"),
            "Sunday, 19 May 2024 - 12:34:56 PM",
            "書式を組み合わせる"
        );
        assert_eq!(
            format_strftime(micros, false, "年月日 %Y-%m-%d").expect("整形できる"),
            "年月日 2024-05-19",
            "日本語をそのまま残す"
        );
    }

    #[test]
    fn strftime_formats_week_and_year_boundaries() {
        for (text, format, expected) in [
            (
                "2024-01-01 00:05:09.000001",
                "%Y-%m-%d %H:%M:%S.%f",
                "2024-01-01 00:05:09.000001",
            ),
            ("2024-01-01 00:05:09.000001", "%I %p", "12 AM"),
            ("2024-01-01 00:05:09.000001", "%U %W %V %G", "00 01 01 2024"),
            (
                "2024-01-01 00:05:09.000001",
                "%j %g %n",
                "001 000 000001000",
            ),
            ("2023-01-01 00:00:00", "%G %V %U %W", "2022 52 01 00"),
            ("2024-12-31 00:00:00", "%G %V %U %W", "2025 01 52 53"),
            ("2021-01-01 00:00:00", "%G %V %U %W", "2020 53 00 00"),
            (
                "0001-01-01 (BC) 00:00:00",
                "%Y %y %-y %G %V %U %W",
                "0000 00 0 -1 52 00 00",
            ),
            ("0001-01-01 (BC) 00:00:00", "%x", "0000-01-01"),
            ("0001-01-01 (BC) 00:00:00", "%c", "0000-01-01 00:00:00"),
            ("0001-01-01 (BC) 00:00:00", "%a %u %w", "Sat 6 6"),
            (
                "0001-12-31 (BC) 00:00:00",
                "%Y %j %U %W %V %G %u %w %x",
                "0000 366 53 52 52 0000 7 0 0000-12-31",
            ),
            (
                "0002-12-31 (BC) 00:00:00",
                "%Y %j %U %W %V %G %u %w %x",
                "-1 365 52 52 52 -1 5 5 -1-12-31",
            ),
            (
                "0002-01-01 (BC) 00:00:00",
                "%Y %y %-y %G %V %x",
                "-1 01 1 -2 53 -1-01-01",
            ),
            (
                "10000-01-01 00:00:00",
                "%Y %G %y %x",
                "10000 9999 00 10000-01-01",
            ),
            (
                "100000-01-01 00:00:00",
                "%Y %G %y %x",
                "100000 99999 00 100000-01-01",
            ),
            (
                "100000-01-01 00:00:00",
                "%j %U %W %V %G %u %w",
                "001 00 00 52 99999 6 6",
            ),
            (
                "1969-12-31 23:59:59.999999",
                "%f %g %n %S %p",
                "999999 999 999999000 59 PM",
            ),
        ] {
            let micros = parse_timestamp(text).expect("解析できる");
            let actual = format_strftime(micros, false, format).expect("整形できる");
            assert_eq!(actual, expected, "書式: {text} {format}");
        }
    }

    #[test]
    fn strftime_rejects_unsupported_formats() {
        let micros = parse_timestamp("2024-05-19 12:34:56").expect("解析できる");
        for format in [
            "", "%Q", "abc%", "%-", "%-Q", "%-Y", "%-%", "%C", "%e", "%F", "%s", "%t",
        ] {
            assert_eq!(
                format_strftime(micros, false, format),
                Err(StrftimeError),
                "未対応の書式: {format}"
            );
        }
    }

    #[test]
    fn strptime_uses_duckdb_defaults_and_component_fields() {
        // 指定しなかった成分は、DuckDB と同じく 1900-01-01 00:00:00 の既定値になる。
        for (input, format, expected) in [
            (
                "2024-05-19 12:34:56.789123",
                "%Y-%m-%d %H:%M:%S.%f",
                "2024-05-19 12:34:56.789123",
            ),
            ("2024-05-19", "%Y-%m-%d", "2024-05-19 00:00:00"),
            ("2024", "%Y", "2024-01-01 00:00:00"),
            ("12:34:56", "%H:%M:%S", "1900-01-01 12:34:56"),
            ("05", "%m", "1900-05-01 00:00:00"),
            ("15", "%d", "1900-01-15 00:00:00"),
            ("2024-05", "%Y-%m", "2024-05-01 00:00:00"),
            ("05-15", "%m-%d", "1900-05-15 00:00:00"),
            ("123", "%j", "1900-05-03 00:00:00"),
            ("5", "%y", "2005-01-01 00:00:00"),
            ("69", "%y", "1969-01-01 00:00:00"),
            ("00", "%y", "2000-01-01 00:00:00"),
            ("24", "%y", "2024-01-01 00:00:00"),
            ("12", "%I", "1900-01-01 12:00:00"),
            ("12 AM", "%I %p", "1900-01-01 00:00:00"),
            ("12 PM", "%I %p", "1900-01-01 12:00:00"),
            ("11 PM", "%I %p", "1900-01-01 23:00:00"),
            ("PM", "%p", "1900-01-01 12:00:00"),
            ("12 PM", "%H %p", "1900-01-01 12:00:00"),
            ("11 PM", "%H %p", "1900-01-01 23:00:00"),
            ("0 PM", "%H %p", "1900-01-01 12:00:00"),
            ("Jan", "%b", "1900-01-01 00:00:00"),
            ("January", "%B", "1900-01-01 00:00:00"),
            ("january", "%B", "1900-01-01 00:00:00"),
            ("Mon", "%a", "1900-01-01 00:00:00"),
            ("Monday", "%A", "1900-01-01 00:00:00"),
            ("2024 May 19", "%Y %B %d", "2024-05-19 00:00:00"),
            ("2024 Jan 19", "%Y %b %d", "2024-01-19 00:00:00"),
            ("2024-05-19 Monday", "%Y-%m-%d %A", "2024-05-19 00:00:00"),
            ("  2024  ", "%Y", "2024-01-01 00:00:00"),
            (
                "2024-05-19   12:00:00",
                "%Y-%m-%d %H:%M:%S",
                "2024-05-19 12:00:00",
            ),
            ("2024\t05", "%Y %m", "2024-05-01 00:00:00"),
            (
                "2024-01-01 00:00:00.1",
                "%Y-%m-%d %H:%M:%S.%f",
                "2024-01-01 00:00:00.1",
            ),
            (
                "2024-01-01 00:00:00.789",
                "%Y-%m-%d %H:%M:%S.%g",
                "2024-01-01 00:00:00.789",
            ),
            (
                "2024-01-01 00:00:00.123456.789",
                "%Y-%m-%d %H:%M:%S.%f.%g",
                "2024-01-01 00:00:00.789",
            ),
            (
                "2024-01-01 00:00:00.123.456789",
                "%Y-%m-%d %H:%M:%S.%g.%f",
                "2024-01-01 00:00:00.456789",
            ),
            ("2024-05-19 12:34:56", "%c", "2024-05-19 12:34:56"),
            ("2024-05-19", "%x", "2024-05-19 00:00:00"),
            ("12:34:56", "%X", "1900-01-01 12:34:56"),
            ("2024 05-19 100", "%Y %m-%d %j", "2024-05-19 00:00:00"),
            ("abc", "abc", "1900-01-01 00:00:00"),
            ("2024 20 2024", "%G %V %Y", "2024-01-01 00:00:00"),
            ("2024 20 05-19", "%G %V %m-%d", "1900-05-19 00:00:00"),
            ("2024 20 05-19", "%Y %U %m-%d", "2024-05-19 00:00:00"),
            ("2024 05-19 20", "%Y %m-%d %U", "2024-05-19 00:00:00"),
        ] {
            let parsed = parse_strptime(input, format).expect("解析できる");
            assert!(!parsed.is_timestamptz, "TIMESTAMP の書式: {format}");
            assert_eq!(
                format_timestamp(parsed.micros),
                expected,
                "解析結果: {input} {format}"
            );
        }
    }

    #[test]
    fn strptime_reconstructs_iso_and_calendar_weeks() {
        for (input, format, expected) in [
            ("2024 20", "%G %V", "2024-05-13 00:00:00"),
            ("2024 7", "%G %u", "2024-01-07 00:00:00"),
            ("2024 20", "%Y %U", "2024-05-19 00:00:00"),
            ("2024 20", "%Y %W", "2024-05-13 00:00:00"),
            ("2024 0", "%Y %U", "2023-12-31 00:00:00"),
            ("2024 53", "%Y %U", "2025-01-05 00:00:00"),
            ("2024 0", "%Y %W", "2023-12-25 00:00:00"),
            ("2024 53", "%Y %W", "2024-12-30 00:00:00"),
            ("2024 20 6", "%Y %U %w", "2024-05-25 00:00:00"),
            ("2024 20 6", "%Y %W %w", "2024-05-18 00:00:00"),
            ("2024 20 0", "%Y %U %w", "2024-05-19 00:00:00"),
            ("2024 20 0", "%Y %W %w", "2024-05-19 00:00:00"),
            ("2024 20 1", "%Y %U %w", "2024-05-20 00:00:00"),
            ("2024 20 1", "%Y %W %w", "2024-05-13 00:00:00"),
            ("2024 20 7", "%G %V %u", "2024-05-19 00:00:00"),
            ("2024 20 3", "%G %V %u", "2024-05-15 00:00:00"),
            ("20 2024", "%V %Y", "2024-01-01 00:00:00"),
            ("20 2024", "%U %Y", "2024-05-19 00:00:00"),
            ("20 2024", "%W %Y", "2024-05-13 00:00:00"),
            ("123 2024", "%j %Y", "2024-05-02 00:00:00"),
            ("20 2024", "%V %G", "2024-05-13 00:00:00"),
            ("05-19 2024", "%m-%d %Y", "2024-05-19 00:00:00"),
            ("05-19 2024", "%m-%d %G", "1900-05-19 00:00:00"),
            // 週から計算した日付は年をまたぐことがある。
            ("9999 53 1", "%G %V %u", "10000-01-03 00:00:00"),
            ("9999 53", "%Y %U", "10000-01-02 00:00:00"),
            ("9999 53", "%Y %W", "10000-01-03 00:00:00"),
        ] {
            let parsed = parse_strptime(input, format).expect("解析できる");
            assert_eq!(
                format_timestamp(parsed.micros),
                expected,
                "週の解析結果: {input} {format}"
            );
        }
    }

    #[test]
    fn strptime_handles_utc_offsets_and_epoch() {
        for (input, format, expected) in [
            (
                "2024-05-19 12:34:56+02:00",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 10:34:56+00",
            ),
            (
                "2024-05-19 12:34:56+0200",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 10:34:56+00",
            ),
            (
                "2024-05-19 12:34:56+02",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 10:34:56+00",
            ),
            (
                "2024-05-19 12:34:56+02:00:00",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 10:34:56+00",
            ),
            (
                "2024-05-19 12:34:56-05:30",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 18:04:56+00",
            ),
            (
                "2024-05-19 12:34:56+02:60",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 09:34:56+00",
            ),
            (
                "2024-05-19 12:34:56+02:00:60",
                "%Y-%m-%d %H:%M:%S%z",
                "2024-05-19 10:33:56+00",
            ),
            ("+02", "%z", "1899-12-31 22:00:00+00"),
            ("epoch", "%Y", "1970-01-01 00:00:00"),
            ("EPOCH", "%Y", "1970-01-01 00:00:00"),
            (" epoch ", "%Y", "1970-01-01 00:00:00"),
            ("epoch", "%z", "1970-01-01 00:00:00+00"),
        ] {
            let parsed = parse_strptime(input, format).expect("解析できる");
            let actual = if parsed.is_timestamptz {
                format_timestamptz(parsed.micros)
            } else {
                format_timestamp(parsed.micros)
            };
            assert_eq!(actual, expected, "オフセットの解析結果: {input} {format}");
        }
    }

    #[test]
    fn strptime_selects_timestamptz_from_the_format() {
        assert_eq!(
            strptime_format_is_timestamptz("%z"),
            Ok(true),
            "書式に %z がある"
        );
        assert_eq!(
            strptime_format_is_timestamptz("%Y %Z"),
            Ok(true),
            "書式に %Z がある"
        );
        assert_eq!(
            strptime_format_is_timestamptz("%Y-%m-%d"),
            Ok(false),
            "書式にオフセットがない"
        );
        assert_eq!(
            strptime_format_is_timestamptz("%c"),
            Ok(false),
            "合成指定子を展開する"
        );
        for format in ["", "%Q", "abc%"] {
            assert_eq!(
                strptime_format_is_timestamptz(format),
                Err(StrptimeError::InvalidFormat),
                "不正な書式: {format}"
            );
        }
    }

    #[test]
    fn strptime_rejects_invalid_values_and_formats() {
        for format in ["", "%Q", "abc%", "%-", "%-Y", "%-c"] {
            assert_eq!(
                parse_strptime("2024", format),
                Err(StrptimeError::InvalidFormat),
                "不正な書式: {format}"
            );
        }
        for (input, format) in [
            ("2024-05-19x", "%Y-%m-%d"),
            ("2024", "%Y-%m-%d"),
            ("2024-05-19", "%Y - %m - %d"),
            ("005", "%m"),
            ("01234", "%Y"),
            ("2024-01-01 00:00:00.1234567", "%Y-%m-%d %H:%M:%S.%f"),
            ("24:00:00", "%H:%M:%S"),
            ("12:60:00", "%H:%M:%S"),
            ("12:00:60", "%H:%M:%S"),
            ("20 PM", "%H %p"),
            ("0", "%I"),
            ("13", "%I"),
            ("2024-02-30", "%Y-%m-%d"),
            ("2023-02-29", "%Y-%m-%d"),
            ("2024-04-31", "%Y-%m-%d"),
            ("2023 366", "%Y %j"),
            ("2024 367", "%Y %j"),
            ("2024 54", "%Y %U"),
            ("2024 54", "%Y %W"),
            ("2024 0", "%G %V"),
            ("2024 8", "%G %u"),
            ("2024 20", "%Y %V"),
            ("2024 20", "%G %U"),
            ("2024 20", "%j %U"),
            ("2024 20", "%U %W"),
            ("2024-05-19 12:34:56Z", "%Y-%m-%d %H:%M:%S%z"),
            ("2024-05-19 12:34:56+2", "%Y-%m-%d %H:%M:%S%z"),
            ("2024-05-19 12:34:56+023015", "%Y-%m-%d %H:%M:%S%z"),
            ("2024-05-19 12:34:56+02:3", "%Y-%m-%d %H:%M:%S%z"),
            ("epochX", "epochX"),
            ("infinityX", "%Y"),
            ("-infinityX", "%Y"),
        ] {
            assert_eq!(
                parse_strptime(input, format),
                Err(StrptimeError::InvalidInput),
                "不正な入力: {input} {format}"
            );
        }
        for (input, format) in [
            ("2024-01-01 00:00:00.123456789", "%Y-%m-%d %H:%M:%S.%n"),
            ("2024-01-01 00:00:00 UTC", "%Y-%m-%d %H:%M:%S %Z"),
            ("infinity", "%Y"),
            ("-infinity", "%Y"),
            (" Infinity ", "%Y"),
        ] {
            assert_eq!(
                parse_strptime(input, format),
                Err(StrptimeError::Unsupported),
                "未対応の指定子: {input} {format}"
            );
        }
    }

    #[test]
    fn make_timestamp_uses_duckdb_rules() {
        for (parts, expected) in [
            ((2024, 5, 19, 12, 34, 56.0), "2024-05-19 12:34:56"),
            (
                (2024, 5, 19, 12, 34, 56.789_123),
                "2024-05-19 12:34:56.789123",
            ),
            (
                (2024, 5, 19, 12, 34, 56.789_123_5),
                "2024-05-19 12:34:56.789124",
            ),
            (
                (2024, 1, 1, 0, 0, 0.000_000_5),
                "2024-01-01 00:00:00.000001",
            ),
            (
                (2024, 1, 1, 0, 0, 0.000_001_5),
                "2024-01-01 00:00:00.000002",
            ),
            (
                (2024, 1, 1, 0, 0, 0.000_002_5),
                "2024-01-01 00:00:00.000003",
            ),
            ((2024, 1, 1, 24, 0, 0.0), "2024-01-02 00:00:00"),
            ((2024, 1, 1, 24, 0, 0.000_000_4), "2024-01-02 00:00:00"),
            ((2024, 1, 1, 0, 0, 60.0), "2024-01-01 00:01:00"),
            ((2024, 1, 1, 0, 0, 60.5), "2024-01-01 00:01:00.5"),
            ((2024, 1, 1, 0, 0, 60.999_999_9), "2024-01-01 00:01:01"),
            (
                (2024, 1, 1, 0, 59, 60.999_999),
                "2024-01-01 01:00:00.999999",
            ),
            (
                (2024, 1, 1, 0, 0, 59.999_999_4),
                "2024-01-01 00:00:59.999999",
            ),
            ((2024, 1, 1, 0, 0, 59.999_999_5), "2024-01-01 00:01:00"),
            ((-1, 1, 1, 0, 0, 0.0), "0002-01-01 (BC) 00:00:00"),
            ((0, 1, 1, 0, 0, 0.0), "0001-01-01 (BC) 00:00:00"),
            ((10_000, 1, 1, 0, 0, 0.0), "10000-01-01 00:00:00"),
            ((294_247, 1, 1, 0, 0, 0.0), "294247-01-01 00:00:00"),
        ] {
            let (year, month, day, hour, minute, seconds) = parts;
            let micros =
                make_timestamp(year, month, day, hour, minute, seconds).expect("作成できる");
            assert_eq!(format_timestamp(micros), expected, "日時の成分: {parts:?}");
        }
        for (year, month, day, hour, minute, seconds) in [
            (2024, 0, 1, 0, 0, 0.0),
            (2024, 13, 1, 0, 0, 0.0),
            (2024, 1, 0, 0, 0, 0.0),
            (2024, 1, 32, 0, 0, 0.0),
            (2024, 2, 30, 0, 0, 0.0),
            (2023, 2, 29, 0, 0, 0.0),
            (2024, 1, 1, 25, 0, 0.0),
            (2024, 1, 1, -1, 0, 0.0),
            (2024, 1, 1, 0, 60, 0.0),
            (2024, 1, 1, 0, -1, 0.0),
            (2024, 1, 1, 0, 0, 61.0),
            (2024, 1, 1, 0, 0, -0.5),
            (2024, 1, 1, 23, 59, 60.999_999),
            (2024, 1, 1, 24, 1, 0.0),
            (2024, 1, 1, 24, 0, 0.5),
            (2024, 1, 1, 24, 0, 0.000_000_5),
            (2024, 1, 1, 23, 59, 60.999_999_9),
            (2024, 1, 1, 0, 0, f64::NAN),
            (2024, 1, 1, 0, 0, f64::INFINITY),
            (2024, 1, 1, 0, 0, f64::NEG_INFINITY),
        ] {
            assert_eq!(
                make_timestamp(year, month, day, hour, minute, seconds),
                Err(TimeError::InvalidDate),
                "不正な日時の成分: {year}-{month}-{day} {hour}:{minute}:{seconds}"
            );
        }
        for year in [300_000, 294_248, -300_000] {
            assert_eq!(
                make_timestamp(year, 1, 1, 0, 0, 0.0),
                Err(TimeError::OutOfRange),
                "範囲外の年: {year}"
            );
        }
    }

    #[test]
    fn date_and_time_parsing_and_formatting_match_duckdb() {
        for (text, expected) in [
            ("2024-05-19", 19_862),
            ("2024-5-9", 19_852),
            (" 2024-05-19 ", 19_862),
            // 時刻が付いていても、DATE は 24 時の繰り上げを適用せず日付だけを使う。
            ("2024-05-19 24:00:00", 19_862),
            ("2024-05-19 23:59:59+02:00", 19_862),
            ("0001-01-01 (BC)", -719_528),
            ("0000-01-01", -719_528),
            ("10000-01-01", 2_932_897),
        ] {
            assert_eq!(parse_date(text), Ok(expected), "DATE の解析: {text}");
        }
        // DATE は 7 桁の年も受け付け、DuckDB の範囲の端まで扱える。
        for (text, expected) in [
            ("1000000-01-01", make_date(1_000_000, 1, 1)),
            ("-1000000-01-01", make_date(-1_000_000, 1, 1)),
            ("5881580-07-10", make_date(5_881_580, 7, 10)),
        ] {
            assert_eq!(parse_date(text), expected, "7 桁の年の DATE: {text}");
        }
        assert_eq!(
            parse_date("5881580-07-11"),
            Err(TimeError::OutOfRange),
            "DATE の範囲より後の 7 桁の年"
        );
        assert_eq!(
            parse_timestamp("1000000-01-01"),
            Err(TimeError::OutOfRange),
            "TIMESTAMP で表せない 7 桁の年"
        );
        for (text, expected) in [
            ("2024-05-19", "2024-05-19"),
            ("1970-01-01", "1970-01-01"),
            ("0001-01-01 (BC)", "0001-01-01 (BC)"),
            ("10000-01-01", "10000-01-01"),
        ] {
            let days = parse_date(text).expect("解析できる");
            assert_eq!(format_date(days), expected, "DATE の整形: {text}");
        }

        for (text, expected) in [
            ("12:34:56.789123", 45_296_789_123),
            ("12:34", 45_240_000_000),
            ("1:2:3", 3_723_000_000),
            ("12:", 43_200_000_000),
            ("12:3", 43_380_000_000),
            ("12:34:", 45_240_000_000),
            ("12:34:5.", 45_245_000_000),
            ("12:34:56.1234567", 45_296_123_456),
            ("24:00:00", 86_400_000_000),
            ("24:00:00.000000", 86_400_000_000),
            ("2024-05-19 12:34:56", 45_296_000_000),
            ("2024-05-19T12:34:56", 45_296_000_000),
            ("2024-05-19", 0),
            ("12:34:56+02:00", 45_296_000_000),
            ("12:34:56Z", 45_296_000_000),
            (" 12:34:56 ", 45_296_000_000),
        ] {
            assert_eq!(parse_time(text), Ok(expected), "TIME の解析: {text}");
        }
        for (micros, expected) in [
            (0, "00:00:00"),
            (45_296_789_123, "12:34:56.789123"),
            (45_296_000_000, "12:34:56"),
            (86_400_000_000, "24:00:00"),
            (1, "00:00:00.000001"),
            (86_399_999_999, "23:59:59.999999"),
        ] {
            assert_eq!(format_time(micros), expected, "TIME の整形: {micros}");
        }

        assert_eq!(date_to_micros(0), Ok(0), "1970-01-01");
        assert_eq!(date_to_micros(1), Ok(86_400_000_000), "1970-01-02");
        assert_eq!(
            date_to_micros(i32::MAX),
            Err(TimeError::OutOfRange),
            "TIMESTAMP で表せない DATE"
        );
        assert_eq!(date_from_micros(-1), Ok(-1), "負の時刻は前日");
        assert_eq!(date_from_micros(0), Ok(0), "エポック");
        assert_eq!(date_from_micros(86_400_000_000), Ok(1), "翌日");
        assert_eq!(time_from_micros(-1), 86_399_999_999, "負の時刻の時刻部分");
    }

    #[test]
    fn date_and_time_parsing_rejects_invalid_values() {
        for text in [
            "2024-02-30",
            "2024-05-19 25:00:00",
            "2024-05-19.5",
            "12:00:00",
            "",
        ] {
            assert_eq!(
                parse_date(text),
                Err(TimeError::InvalidFormat),
                "不正な DATE: {text}"
            );
        }
        for text in [
            "12",
            "12::34",
            "25:00:00",
            "24:00:00.000001",
            "23:59:60",
            "-1:00:00",
            "2024-05-19 25:00:00",
            "2024-05-19 12:34:56x",
            "",
        ] {
            assert_eq!(
                parse_time(text),
                Err(TimeError::InvalidFormat),
                "不正な TIME: {text}"
            );
        }
    }

    #[test]
    fn make_date_builds_dates_and_validates_components() {
        assert_eq!(make_date(2024, 5, 19), Ok(19_862), "2024-05-19");
        assert_eq!(make_date(2024, 2, 29), Ok(19_782), "閏年の 2 月 29 日");
        assert_eq!(make_date(2023, 2, 28), Ok(19_416), "平年の 2 月 28 日");
        assert_eq!(make_date(-1, 1, 1), Ok(-719_893), "0002-01-01 (BC)");
        assert_eq!(
            format_date(make_date(1_000_000, 1, 1).expect("DATE で表せる")),
            "1000000-01-01",
            "7 桁の年"
        );
        // DuckDB は DATE の 32 bit の両端を予約値に使い、その日付を受け付けない。
        assert_eq!(
            format_date(make_date(-5_877_641, 6, 25).expect("DATE の最小日")),
            "5877642-06-25 (BC)",
            "DATE の最小日"
        );
        assert_eq!(
            format_date(make_date(5_881_580, 7, 10).expect("DATE の最大日")),
            "5881580-07-10",
            "DATE の最大日"
        );
        assert_eq!(
            make_date(-5_877_641, 6, 24),
            Err(TimeError::OutOfRange),
            "DATE の範囲より前"
        );
        assert_eq!(
            make_date(5_881_580, 7, 11),
            Err(TimeError::OutOfRange),
            "DATE の範囲より後"
        );
        assert_eq!(
            make_date(6_000_001, 1, 1),
            Err(TimeError::OutOfRange),
            "暦の計算の範囲外の年"
        );
        for (year, month, day) in [
            (2024, 0, 1),
            (2024, 13, 1),
            (2024, 1, 0),
            (2024, 2, 30),
            (2023, 2, 29),
            (2024, 4, 31),
        ] {
            assert_eq!(
                make_date(year, month, day),
                Err(TimeError::InvalidDate),
                "暦にない日付: {year}-{month}-{day}"
            );
        }
    }

    #[test]
    fn make_time_builds_times_and_validates_components() {
        for (hour, minute, seconds, expected) in [
            (12, 34, 56.789_123, 45_296_789_123),
            (24, 0, 0.0, 86_400_000_000),
            (0, 0, 60.5, 60_500_000),
            (0, 0, 60.999_999_9, 61_000_000),
            (12, 34, 59.999_999_9, 45_300_000_000),
            (23, 59, 59.999_999_9, 86_400_000_000),
            (23, 59, 60.0, 86_400_000_000),
            (24, 0, 0.000_000_1, 86_400_000_000),
        ] {
            assert_eq!(
                make_time(hour, minute, seconds),
                Ok(expected),
                "TIME の値: {hour}:{minute}:{seconds}"
            );
        }
        for (hour, minute, seconds) in [
            (24, 1, 0.0),
            (25, 0, 0.0),
            (12, 60, 0.0),
            (12, 34, 61.0),
            (-1, 0, 0.0),
            (12, -1, 0.0),
            (0, 0, -0.000_000_1),
            (24, 0, 0.000_000_9),
            (23, 59, 60.999_999_9),
            (0, 0, f64::NAN),
            (0, 0, f64::INFINITY),
        ] {
            assert_eq!(
                make_time(hour, minute, seconds),
                Err(TimeError::InvalidDate),
                "不正な TIME: {hour}:{minute}:{seconds}"
            );
        }
    }

    #[test]
    fn last_day_finds_the_end_of_the_month() {
        for (input, expected) in [
            ("2024-02-15", "2024-02-29"),
            ("2023-02-15", "2023-02-28"),
            ("2024-12-15", "2024-12-31"),
            ("0001-01-01 (BC)", "0001-01-31 (BC)"),
            ("0000-02-15", "0001-02-29 (BC)"),
            ("999999-12-15", "999999-12-31"),
        ] {
            let days = parse_date(input).expect("解析できる");
            let last = last_day_of_month(days).expect("月末を返す");
            assert_eq!(format_date(last), expected, "月末: input={input}");
        }
        assert_eq!(
            last_day_of_month(i32::MAX),
            Err(TimeError::OutOfRange),
            "DATE の最大値の翌月"
        );
        assert_eq!(
            last_day_of_month(i32::MIN),
            Err(TimeError::OutOfRange),
            "DATE の最小値"
        );
    }
}

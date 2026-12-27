//! `time_bucket` のバケット計算。
//!
//! DuckDB 2.0.1 の core 実装 (`time_bucket.cpp`) と ICU 拡張の実装
//! (`icu-timebucket.cpp`) に合わせる。DATE / TIME / TIMESTAMP は core の暦計算を、
//! TIMESTAMPTZ は UTC または指定した IANA タイムゾーンの暦で計算する。
//!
//! このモジュールは非 NULL の値だけを扱う。NULL の束縛と評価は呼び出し側で行う。

use alloc::string::String;
use core::fmt;

use crate::interval::Interval;
use crate::time::{self, TimeError};
use crate::timezone;

/// 1 秒のマイクロ秒数。
const MICROS_PER_SECOND: i64 = 1_000_000;
/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;
/// マイクロ秒幅と日幅の既定 origin (2000-01-03 00:00:00、10959 日)。
const DEFAULT_ORIGIN_MICROS_1: i64 = 10_959 * MICROS_PER_DAY;
/// 月幅の既定 origin (2000-01-01 00:00:00、10957 日)。
const DEFAULT_ORIGIN_MICROS_2: i64 = 10_957 * MICROS_PER_DAY;
/// 月幅の既定 origin (1970-01 からの通算 360 か月)。
const DEFAULT_ORIGIN_MONTHS: i32 = 360;
/// 1 日の秒数。
const SECONDS_PER_DAY: i64 = 86_400;
/// 既定 origin のずれを探すときの探索幅 (日)。
const DAY_SEARCH_RADIUS: i32 = 4;
/// 既定 origin のずれを探すときの探索幅 (月)。
const MONTH_SEARCH_RADIUS: i32 = 2;

/// `time_bucket` の計算で起きたエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimeBucketError {
    /// 幅が 0 以下。
    InvalidPeriod,
    /// 月幅に日や時刻が混ざっている。
    MixedMonthWidth,
    /// 日幅に時刻が混ざっている (TIMESTAMPTZ の ICU 実装)。
    MixedDayWidth,
    /// バケット計算の結果が範囲外。
    OutOfRange,
    /// 時間型の変換で起きたエラー。
    Time(TimeError),
}

impl fmt::Display for TimeBucketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPeriod => f.write_str("period must be greater than 0"),
            Self::MixedMonthWidth => {
                f.write_str("month intervals cannot have day or time component")
            }
            Self::MixedDayWidth => f.write_str("day intervals cannot have time component"),
            Self::OutOfRange => f.write_str("time bucket is out of range"),
            Self::Time(error) => write!(f, "{error}"),
        }
    }
}

impl core::error::Error for TimeBucketError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Time(error) => Some(error),
            _ => None,
        }
    }
}

impl From<TimeError> for TimeBucketError {
    fn from(error: TimeError) -> Self {
        Self::Time(error)
    }
}

/// DATE 用の修飾。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateModifier {
    /// 修飾なし。
    None,
    /// offset を引いてバケットし、offset を足す。
    Offset(Interval),
    /// 指定した DATE を origin にする。
    Origin(i32),
}

/// TIME 用の修飾。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimeModifier {
    /// 修飾なし。
    None,
    /// offset を引いてバケットし、offset を足す。
    Offset(Interval),
    /// 指定した TIME を origin にする。
    Origin(i64),
}

/// TIMESTAMP 用の修飾。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimestampModifier {
    /// 修飾なし。
    None,
    /// offset を引いてバケットし、offset を足す。
    Offset(Interval),
    /// 指定した TIMESTAMP を origin にする。
    Origin(i64),
}

/// TIMESTAMPTZ 用の修飾。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TimestamptzModifier {
    /// 修飾なし。UTC で計算する。
    None,
    /// offset を引いてバケットし、offset を足す。UTC で計算する。
    Offset(Interval),
    /// 指定した TIMESTAMPTZ を origin にする。UTC で計算する。
    Origin(i64),
    /// 指定した IANA タイムゾーンの暦で計算する。
    TimeZone(String),
}

/// DATE のバケットを計算する。
pub(crate) fn bucket_date(
    width: Interval,
    ts: i32,
    modifier: DateModifier,
) -> Result<i32, TimeBucketError> {
    match classify_core_width(&width)? {
        CoreWidth::Micros(width_micros) => {
            let ts_micros = time::date_to_micros(ts)?;
            let result = match modifier {
                DateModifier::None => {
                    bucket_micros_core(ts_micros, width_micros, DEFAULT_ORIGIN_MICROS_1)?
                }
                DateModifier::Offset(offset) => {
                    let shifted = time::sub_interval_from_timestamp(ts_micros, &offset)?;
                    let bucketed =
                        bucket_micros_core(shifted, width_micros, DEFAULT_ORIGIN_MICROS_1)?;
                    time::add_interval_to_timestamp(bucketed, &offset)?
                }
                DateModifier::Origin(origin) => {
                    let origin_micros = time::date_to_micros(origin)?;
                    bucket_micros_core(ts_micros, width_micros, origin_micros)?
                }
            };
            Ok(time::date_from_micros(result)?)
        }
        CoreWidth::Months(width_months) => match modifier {
            DateModifier::None => {
                let ts_months = time::epoch_months_from_date(ts)?;
                let result_months =
                    bucket_months_core(ts_months, width_months, DEFAULT_ORIGIN_MONTHS)?;
                Ok(time::date_from_epoch_months(result_months)?)
            }
            DateModifier::Offset(offset) => {
                let ts_micros = time::date_to_micros(ts)?;
                let shifted = time::sub_interval_from_timestamp(ts_micros, &offset)?;
                let ts_months = time::epoch_months_from_micros(shifted)?;
                let result_months =
                    bucket_months_core(ts_months, width_months, DEFAULT_ORIGIN_MONTHS)?;
                let result_date = time::date_from_epoch_months(result_months)?;
                let result_micros = time::date_to_micros(result_date)?;
                let added = time::add_interval_to_timestamp(result_micros, &offset)?;
                Ok(time::date_from_micros(added)?)
            }
            DateModifier::Origin(origin) => {
                let ts_months = time::epoch_months_from_date(ts)?;
                let origin_months = time::epoch_months_from_date(origin)?;
                let result_months = bucket_months_core(ts_months, width_months, origin_months)?;
                Ok(time::date_from_epoch_months(result_months)?)
            }
        },
    }
}

/// TIME のバケットを計算する。
pub(crate) fn bucket_time(
    width: Interval,
    ts: i64,
    modifier: TimeModifier,
) -> Result<i64, TimeBucketError> {
    match classify_core_width(&width)? {
        CoreWidth::Micros(width_micros) => {
            let result = match modifier {
                TimeModifier::None => {
                    bucket_micros_core(ts, width_micros, DEFAULT_ORIGIN_MICROS_1)?
                }
                TimeModifier::Offset(offset) => {
                    let shifted = time::sub_interval_from_timestamp(ts, &offset)?;
                    let bucketed =
                        bucket_micros_core(shifted, width_micros, DEFAULT_ORIGIN_MICROS_1)?;
                    time::add_interval_to_timestamp(bucketed, &offset)?
                }
                TimeModifier::Origin(origin) => bucket_micros_core(ts, width_micros, origin)?,
            };
            Ok(time::time_from_micros(result))
        }
        CoreWidth::Months(width_months) => match modifier {
            TimeModifier::None => {
                // TIME を DATE へ変換すると 1970-01-01 になり、結果の TIME は 00:00:00 になる。
                Ok(0)
            }
            TimeModifier::Offset(offset) => {
                let shifted = time::sub_interval_from_timestamp(ts, &offset)?;
                let ts_months = time::epoch_months_from_micros(shifted)?;
                let result_months =
                    bucket_months_core(ts_months, width_months, DEFAULT_ORIGIN_MONTHS)?;
                let result_date = time::date_from_epoch_months(result_months)?;
                let result_micros = time::date_to_micros(result_date)?;
                let added = time::add_interval_to_timestamp(result_micros, &offset)?;
                Ok(time::time_from_micros(added))
            }
            TimeModifier::Origin(_) => {
                // origin の TIME を DATE へ変換すると 1970-01-01 になり、結果は 00:00:00 になる。
                Ok(0)
            }
        },
    }
}

/// TIMESTAMP のバケットを計算する。
pub(crate) fn bucket_timestamp(
    width: Interval,
    ts: i64,
    modifier: TimestampModifier,
) -> Result<i64, TimeBucketError> {
    match classify_core_width(&width)? {
        CoreWidth::Micros(width_micros) => match modifier {
            TimestampModifier::None => {
                bucket_micros_core(ts, width_micros, DEFAULT_ORIGIN_MICROS_1)
            }
            TimestampModifier::Offset(offset) => {
                let shifted = time::sub_interval_from_timestamp(ts, &offset)?;
                let bucketed = bucket_micros_core(shifted, width_micros, DEFAULT_ORIGIN_MICROS_1)?;
                Ok(time::add_interval_to_timestamp(bucketed, &offset)?)
            }
            TimestampModifier::Origin(origin) => bucket_micros_core(ts, width_micros, origin),
        },
        CoreWidth::Months(width_months) => match modifier {
            TimestampModifier::None => {
                let ts_months = time::epoch_months_from_micros(ts)?;
                let result_months =
                    bucket_months_core(ts_months, width_months, DEFAULT_ORIGIN_MONTHS)?;
                let result_date = time::date_from_epoch_months(result_months)?;
                Ok(time::date_to_micros(result_date)?)
            }
            TimestampModifier::Offset(offset) => {
                let shifted = time::sub_interval_from_timestamp(ts, &offset)?;
                let ts_months = time::epoch_months_from_micros(shifted)?;
                let result_months =
                    bucket_months_core(ts_months, width_months, DEFAULT_ORIGIN_MONTHS)?;
                let result_date = time::date_from_epoch_months(result_months)?;
                let result_micros = time::date_to_micros(result_date)?;
                Ok(time::add_interval_to_timestamp(result_micros, &offset)?)
            }
            TimestampModifier::Origin(origin) => {
                let ts_months = time::epoch_months_from_micros(ts)?;
                let origin_months = time::epoch_months_from_micros(origin)?;
                let result_months = bucket_months_core(ts_months, width_months, origin_months)?;
                let result_date = time::date_from_epoch_months(result_months)?;
                Ok(time::date_to_micros(result_date)?)
            }
        },
    }
}

/// TIMESTAMPTZ のバケットを計算する。
pub(crate) fn bucket_timestamptz(
    width: Interval,
    ts: i64,
    modifier: TimestamptzModifier,
) -> Result<i64, TimeBucketError> {
    let width = classify_icu_width(&width)?;
    match modifier {
        TimestamptzModifier::None => bucket_icu(width, ts, None, None),
        TimestamptzModifier::Offset(offset) => {
            let negated = offset.neg()?;
            let shifted = icu_add_utc(ts, &negated)?;
            let bucketed = bucket_icu(width, shifted, None, None)?;
            icu_add_utc(bucketed, &offset)
        }
        TimestamptzModifier::Origin(origin) => bucket_icu(width, ts, None, Some(origin)),
        TimestamptzModifier::TimeZone(zone) => {
            if !timezone::exists(&zone) {
                return Err(TimeBucketError::Time(TimeError::InvalidFormat));
            }
            bucket_icu(width, ts, Some(zone.as_str()), None)
        }
    }
}

/// core 実装の幅。
#[derive(Debug, Clone, Copy)]
enum CoreWidth {
    /// マイクロ秒に変換できる幅。
    Micros(i64),
    /// 月幅。
    Months(i32),
}

/// ICU 実装の幅。
#[derive(Debug, Clone, Copy)]
enum IcuWidth {
    /// マイクロ秒幅。
    Micros(i64),
    /// 日幅。
    Days(i32),
    /// 月幅。
    Months(i32),
}

/// INTERVAL をマイクロ秒へ変換する。
fn interval_micros(width: &Interval) -> Result<i64, TimeBucketError> {
    i64::from(width.days())
        .checked_mul(MICROS_PER_DAY)
        .and_then(|value| value.checked_add(width.micros()))
        .ok_or(TimeBucketError::OutOfRange)
}

/// core 実装の幅を分類する。
fn classify_core_width(width: &Interval) -> Result<CoreWidth, TimeBucketError> {
    if width.months() == 0 {
        let micros = interval_micros(width)?;
        if micros <= 0 {
            return Err(TimeBucketError::InvalidPeriod);
        }
        return Ok(CoreWidth::Micros(micros));
    }
    if width.days() == 0 && width.micros() == 0 {
        if width.months() < 0 {
            return Err(TimeBucketError::InvalidPeriod);
        }
        return Ok(CoreWidth::Months(width.months()));
    }
    Err(TimeBucketError::MixedMonthWidth)
}

/// ICU 実装の幅を分類する。
fn classify_icu_width(width: &Interval) -> Result<IcuWidth, TimeBucketError> {
    let months = width.months();
    let days = width.days();
    let micros = width.micros();
    if months == 0 && days == 0 {
        if micros <= 0 {
            return Err(TimeBucketError::InvalidPeriod);
        }
        return Ok(IcuWidth::Micros(micros));
    }
    if months == 0 && micros == 0 {
        if days <= 0 {
            return Err(TimeBucketError::InvalidPeriod);
        }
        return Ok(IcuWidth::Days(days));
    }
    if days == 0 && micros == 0 {
        if months <= 0 {
            return Err(TimeBucketError::InvalidPeriod);
        }
        return Ok(IcuWidth::Months(months));
    }
    if months == 0 {
        return Err(TimeBucketError::MixedDayWidth);
    }
    Err(TimeBucketError::MixedMonthWidth)
}

/// core 実装のマイクロ秒幅でバケットする。
fn bucket_micros_core(
    ts_micros: i64,
    width_micros: i64,
    origin_micros: i64,
) -> Result<i64, TimeBucketError> {
    let origin = origin_micros % width_micros;
    let shifted = ts_micros
        .checked_sub(origin)
        .ok_or(TimeBucketError::OutOfRange)?;
    let mut result = (shifted / width_micros)
        .checked_mul(width_micros)
        .ok_or(TimeBucketError::OutOfRange)?;
    if shifted < 0 && shifted % width_micros != 0 {
        result = result
            .checked_sub(width_micros)
            .ok_or(TimeBucketError::OutOfRange)?;
    }
    result
        .checked_add(origin)
        .ok_or(TimeBucketError::OutOfRange)
}

/// core 実装の月幅でバケットする。
fn bucket_months_core(
    ts_months: i32,
    width_months: i32,
    origin_months: i32,
) -> Result<i32, TimeBucketError> {
    let origin = origin_months % width_months;
    let shifted = ts_months
        .checked_sub(origin)
        .ok_or(TimeBucketError::OutOfRange)?;
    let mut result = (shifted / width_months)
        .checked_mul(width_months)
        .ok_or(TimeBucketError::OutOfRange)?;
    if shifted < 0 && shifted % width_months != 0 {
        result = result
            .checked_sub(width_months)
            .ok_or(TimeBucketError::OutOfRange)?;
    }
    result
        .checked_add(origin)
        .ok_or(TimeBucketError::OutOfRange)
}

/// ICU 実装のマイクロ秒幅で、指定した origin からバケットする。
fn bucket_micros_origin(
    ts_micros: i64,
    width_micros: i64,
    origin_micros: i64,
) -> Result<i64, TimeBucketError> {
    let shifted = ts_micros
        .checked_sub(origin_micros)
        .ok_or(TimeBucketError::OutOfRange)?;
    let mut result = (shifted / width_micros)
        .checked_mul(width_micros)
        .ok_or(TimeBucketError::OutOfRange)?;
    if shifted < 0 && shifted % width_micros != 0 {
        result = result
            .checked_sub(width_micros)
            .ok_or(TimeBucketError::OutOfRange)?;
    }
    origin_micros
        .checked_add(result)
        .ok_or(TimeBucketError::OutOfRange)
}

/// ICU 実装の UTC での INTERVAL 加算。
///
/// 負のフィールドが一つでもある場合は時刻を先に足し、そのあと月と日を足す。
/// それ以外は月、日、時刻の順に足す。DuckDB の `ICUCalendarAdd` に合わせる。
fn icu_add_utc(ts: i64, interval: &Interval) -> Result<i64, TimeBucketError> {
    let months = interval.months();
    let days = interval.days();
    let micros = interval.micros();
    let negative = months < 0 || days < 0 || micros < 0;
    let mut result = ts;
    if negative {
        result = result
            .checked_add(micros)
            .ok_or(TimeBucketError::OutOfRange)?;
        result = time::add_interval_to_timestamp(result, &Interval::new(months, 0, 0))?;
        result = time::add_interval_to_timestamp(result, &Interval::new(0, days, 0))?;
    } else {
        result = time::add_interval_to_timestamp(result, &Interval::new(months, 0, 0))?;
        result = time::add_interval_to_timestamp(result, &Interval::new(0, days, 0))?;
        result = result
            .checked_add(micros)
            .ok_or(TimeBucketError::OutOfRange)?;
    }
    Ok(result)
}

/// UTC の instant を、指定したゾーンのローカル時刻へ変換する。
fn to_local(zone: Option<&str>, utc: i64) -> Result<i64, TimeBucketError> {
    match zone {
        Some(name) => Ok(timezone::utc_to_local(utc, name)?),
        None => Ok(utc),
    }
}

/// 指定したゾーンのローカル時刻を、UTC の instant へ変換する。
fn from_local(zone: Option<&str>, local: i64) -> Result<i64, TimeBucketError> {
    match zone {
        Some(name) => Ok(timezone::local_to_utc(local, name)?),
        None => Ok(local),
    }
}

/// ローカル時刻の日付 (1970-01-01 からの日数) を返す。
fn local_date_days(zone: Option<&str>, utc: i64) -> Result<i64, TimeBucketError> {
    let local = to_local(zone, utc)?;
    Ok(i64::from(time::date_from_micros(local)?))
}

/// ローカル時刻の通算月数を返す。
fn local_month_index(zone: Option<&str>, utc: i64) -> Result<i32, TimeBucketError> {
    let local = to_local(zone, utc)?;
    Ok(time::epoch_months_from_micros(local)?)
}

/// 既定の origin を、ゾーンのローカル時刻から instant へ変換する。
fn default_origin(zone: Option<&str>, local_micros: i64) -> Result<i64, TimeBucketError> {
    match zone {
        Some(name) => Ok(timezone::local_to_utc(local_micros, name)?),
        None => Ok(local_micros),
    }
}

/// ICU 実装の日付加算。壁時計を保つ補正を行う。
///
/// DuckDB の `FieldCalendar::Add(CAL_DATE, ...)` に合わせる。
fn add_days_icu(zone: Option<&str>, ts: i64, days: i32) -> Result<i64, TimeBucketError> {
    let delta = i64::from(days)
        .checked_mul(MICROS_PER_DAY)
        .ok_or(TimeBucketError::OutOfRange)?;
    let target = ts.checked_add(delta).ok_or(TimeBucketError::OutOfRange)?;
    let Some(name) = zone else {
        return Ok(target);
    };
    let previous_offset = timezone::offset_at_utc(ts, name)?;
    let new_offset = timezone::offset_at_utc(target, name)?;
    let previous_wall = timezone::utc_to_local(ts, name)?.rem_euclid(MICROS_PER_DAY);
    let new_wall = timezone::utc_to_local(target, name)?.rem_euclid(MICROS_PER_DAY);
    if new_wall == previous_wall || new_offset == previous_offset {
        return Ok(target);
    }
    let mut adjustment = i64::from(previous_offset) - i64::from(new_offset);
    if adjustment >= SECONDS_PER_DAY || adjustment <= -SECONDS_PER_DAY {
        adjustment %= SECONDS_PER_DAY;
    }
    if adjustment == 0 {
        return Ok(target);
    }
    let adjustment_micros = adjustment
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeBucketError::OutOfRange)?;
    let adjusted = target
        .checked_add(adjustment_micros)
        .ok_or(TimeBucketError::OutOfRange)?;
    let adjusted_wall = timezone::utc_to_local(adjusted, name)?.rem_euclid(MICROS_PER_DAY);
    if adjusted_wall != previous_wall && adjustment < 0 {
        return Ok(target);
    }
    Ok(adjusted)
}

/// ICU 実装の月加算。ローカル暦で月を足し、日を月末に切り詰める。
fn add_months_icu(zone: Option<&str>, ts: i64, months: i32) -> Result<i64, TimeBucketError> {
    let local = to_local(zone, ts)?;
    let shifted = time::add_interval_to_timestamp(local, &Interval::new(months, 0, 0))?;
    from_local(zone, shifted)
}

/// ローカル暦で月の初日 00:00:00 に切り捨てる。
fn truncate_month(zone: Option<&str>, utc: i64) -> Result<i64, TimeBucketError> {
    let local = to_local(zone, utc)?;
    let date = time::date_from_micros(local)?;
    let months = time::epoch_months_from_date(date)?;
    let first = time::date_from_epoch_months(months)?;
    let first_micros = time::date_to_micros(first)?;
    from_local(zone, first_micros)
}

/// ICU 実装の日付の差を返す。
///
/// `FieldCalendar::FieldDifference(CAL_DATE, ...)` と同じく、`Add(CAL_DATE, n)` が
/// 対象を超えない最大の n を返す。対象が origin より前なら、n <= 0 の範囲で
/// `Add(CAL_DATE, n)` が対象以上の最大の n を返す。
fn field_difference_days(zone: Option<&str>, origin: i64, ts: i64) -> Result<i32, TimeBucketError> {
    let origin_date = local_date_days(zone, origin)?;
    let ts_date = local_date_days(zone, ts)?;
    let base = ts_date
        .checked_sub(origin_date)
        .ok_or(TimeBucketError::OutOfRange)?;
    let base = i32::try_from(base).map_err(|_| TimeBucketError::OutOfRange)?;
    let upward = ts >= origin;
    let center = if upward { base.max(0) } else { base.min(0) };
    let mut low = center.saturating_sub(DAY_SEARCH_RADIUS);
    let mut high = center.saturating_add(DAY_SEARCH_RADIUS);
    if upward {
        low = low.max(0);
    } else {
        high = high.min(0);
    }
    let mut answer = None;
    for count in low..=high {
        let reached = add_days_icu(zone, origin, count)?;
        let matches = if upward { reached <= ts } else { reached >= ts };
        if matches {
            answer = Some(count);
        }
    }
    answer.ok_or(TimeBucketError::OutOfRange)
}

/// ICU 実装の月の差を返す。
fn field_difference_months(
    zone: Option<&str>,
    origin: i64,
    ts: i64,
) -> Result<i32, TimeBucketError> {
    let origin_month = local_month_index(zone, origin)?;
    let ts_month = local_month_index(zone, ts)?;
    let base = ts_month
        .checked_sub(origin_month)
        .ok_or(TimeBucketError::OutOfRange)?;
    let upward = ts >= origin;
    let center = if upward { base.max(0) } else { base.min(0) };
    let mut low = center.saturating_sub(MONTH_SEARCH_RADIUS);
    let mut high = center.saturating_add(MONTH_SEARCH_RADIUS);
    if upward {
        low = low.max(0);
    } else {
        high = high.min(0);
    }
    let mut answer = None;
    for count in low..=high {
        let reached = add_months_icu(zone, origin, count)?;
        let matches = if upward { reached <= ts } else { reached >= ts };
        if matches {
            answer = Some(count);
        }
    }
    answer.ok_or(TimeBucketError::OutOfRange)
}

/// 曖昧なローカル時刻のうち、前の出現を返す。
///
/// DuckDB の `FormerOccurrence` に合わせる。バケットが後の出現で、ts が
/// 二つの出現の間にある場合は、前の出現を返す。
fn former_occurrence(zone: Option<&str>, bucket: i64, ts: i64) -> Result<i64, TimeBucketError> {
    let Some(name) = zone else {
        return Ok(bucket);
    };
    let ts_offset = timezone::offset_at_utc(ts, name)?;
    let bucket_offset = timezone::offset_at_utc(bucket, name)?;
    if ts_offset <= bucket_offset {
        return Ok(bucket);
    }
    let difference = i64::from(ts_offset) - i64::from(bucket_offset);
    let difference_micros = difference
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeBucketError::OutOfRange)?;
    let former = bucket
        .checked_sub(difference_micros)
        .ok_or(TimeBucketError::OutOfRange)?;
    if ts < former {
        return Ok(bucket);
    }
    if timezone::offset_at_utc(former, name)? != ts_offset {
        return Ok(bucket);
    }
    Ok(former)
}

/// ICU 実装の日幅でバケットする。
fn bucket_days_icu(
    zone: Option<&str>,
    origin: i64,
    ts: i64,
    width_days: i32,
) -> Result<i64, TimeBucketError> {
    let ts_days = field_difference_days(zone, origin, ts)?;
    let width = i64::from(width_days);
    let result_days = (i64::from(ts_days) / width)
        .checked_mul(width)
        .ok_or(TimeBucketError::OutOfRange)?;
    let result_days = i32::try_from(result_days).map_err(|_| TimeBucketError::OutOfRange)?;
    let mut bucket = add_days_icu(zone, origin, result_days)?;
    if ts < bucket {
        bucket = former_occurrence(zone, bucket, ts)?;
    }
    let negative_width = width_days
        .checked_neg()
        .ok_or(TimeBucketError::OutOfRange)?;
    while ts < bucket {
        bucket = add_days_icu(zone, bucket, negative_width)?;
    }
    Ok(bucket)
}

/// ICU 実装の月幅でバケットする。
fn bucket_months_icu(
    zone: Option<&str>,
    origin: i64,
    ts: i64,
    width_months: i32,
) -> Result<i64, TimeBucketError> {
    let truncated_ts = truncate_month(zone, ts)?;
    let truncated_origin = truncate_month(zone, origin)?;
    let ts_months = field_difference_months(zone, truncated_origin, truncated_ts)?;
    let mut result_months = (ts_months / width_months)
        .checked_mul(width_months)
        .ok_or(TimeBucketError::OutOfRange)?;
    if ts_months < 0 && ts_months % width_months != 0 {
        result_months = result_months
            .checked_sub(width_months)
            .ok_or(TimeBucketError::OutOfRange)?;
    }
    let mut bucket = add_months_icu(zone, truncated_origin, result_months)?;
    if ts < bucket {
        bucket = former_occurrence(zone, bucket, ts)?;
    }
    let negative_width = width_months
        .checked_neg()
        .ok_or(TimeBucketError::OutOfRange)?;
    while ts < bucket {
        bucket = add_months_icu(zone, bucket, negative_width)?;
    }
    Ok(bucket)
}

/// ICU 実装のバケットを計算する。
fn bucket_icu(
    width: IcuWidth,
    ts: i64,
    zone: Option<&str>,
    origin: Option<i64>,
) -> Result<i64, TimeBucketError> {
    match width {
        IcuWidth::Micros(width_micros) => {
            let origin = match origin {
                Some(origin) => origin,
                None => default_origin(zone, DEFAULT_ORIGIN_MICROS_1)?,
            };
            bucket_micros_origin(ts, width_micros, origin)
        }
        IcuWidth::Days(width_days) => {
            let origin = match origin {
                Some(origin) => origin,
                None => default_origin(zone, DEFAULT_ORIGIN_MICROS_1)?,
            };
            bucket_days_icu(zone, origin, ts, width_days)
        }
        IcuWidth::Months(width_months) => {
            let origin = match origin {
                Some(origin) => origin,
                None => default_origin(zone, DEFAULT_ORIGIN_MICROS_2)?,
            };
            bucket_months_icu(zone, origin, ts, width_months)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::String;
    use alloc::string::ToString;

    /// 1 分のマイクロ秒数。
    const MINUTE: i64 = 60 * MICROS_PER_SECOND;
    /// 1 時間のマイクロ秒数。
    const HOUR: i64 = 60 * MINUTE;
    /// TIMESTAMP の文字列を解析する。
    fn ts(text: &str) -> i64 {
        time::parse_timestamp(text).expect("TIMESTAMP を解析できる")
    }

    /// TIMESTAMPTZ の文字列を解析する。
    fn tstz(text: &str) -> i64 {
        time::parse_timestamptz(text).expect("TIMESTAMPTZ を解析できる")
    }

    /// DATE の文字列を解析する。
    fn date(text: &str) -> i32 {
        time::parse_date(text).expect("DATE を解析できる")
    }

    /// TIME の文字列を解析する。
    fn time_of_day(text: &str) -> i64 {
        time::parse_time(text).expect("TIME を解析できる")
    }

    /// 月、日、マイクロ秒から INTERVAL を作る。
    fn interval(months: i32, days: i32, micros: i64) -> Interval {
        Interval::new(months, days, micros)
    }

    #[test]
    fn date_buckets_match_duckdb() {
        assert_eq!(
            bucket_date(interval(0, 0, HOUR), date("2024-01-01"), DateModifier::None),
            Ok(date("2024-01-01")),
            "DATE の 1 時間幅は同じ日付になる"
        );
        assert_eq!(
            bucket_date(interval(0, 1, 0), date("2024-01-01"), DateModifier::None),
            Ok(date("2024-01-01")),
            "DATE の 1 日幅は同じ日付になる"
        );
        assert_eq!(
            bucket_date(interval(1, 0, 0), date("2024-01-31"), DateModifier::None),
            Ok(date("2024-01-01")),
            "DATE の 1 か月幅は月初になる"
        );
        assert_eq!(
            bucket_date(interval(3, 0, 0), date("2024-02-15"), DateModifier::None),
            Ok(date("2024-01-01")),
            "DATE の 3 か月幅は 2000-01 基準で 1 月になる"
        );
        assert_eq!(
            bucket_date(interval(13, 0, 0), date("2024-06-15"), DateModifier::None),
            Ok(date("2023-11-01")),
            "DATE の 13 か月幅は 2023-11-01 になる"
        );
        assert_eq!(
            bucket_date(interval(0, 7, 0), date("2024-01-03"), DateModifier::None),
            Ok(date("2024-01-01")),
            "DATE の 1 週間幅は月曜になる"
        );
        assert_eq!(
            bucket_date(
                interval(0, 0, 25 * HOUR),
                date("2024-01-01"),
                DateModifier::None
            ),
            Ok(date("2023-12-31")),
            "DATE の 25 時間幅は前日になる"
        );
        assert_eq!(
            bucket_date(
                interval(0, 0, 23 * HOUR),
                date("2024-01-01"),
                DateModifier::None
            ),
            Ok(date("2023-12-31")),
            "DATE の 23 時間幅は前日になる"
        );
        assert_eq!(
            bucket_date(
                interval(0, 1, 0),
                date("2024-01-01"),
                DateModifier::Offset(interval(0, 0, 12 * HOUR))
            ),
            Ok(date("2023-12-31")),
            "DATE の 12 時間 offset は前日になる"
        );
        assert_eq!(
            bucket_date(
                interval(1, 0, 0),
                date("2024-01-15"),
                DateModifier::Origin(date("2024-01-10"))
            ),
            Ok(date("2024-01-01")),
            "DATE の origin は月の初日になる"
        );
        assert_eq!(
            bucket_date(
                interval(0, 7, 0),
                date("2024-01-10"),
                DateModifier::Origin(date("2024-01-03"))
            ),
            Ok(date("2024-01-10")),
            "DATE の origin は曜日を固定する"
        );
        assert_eq!(
            bucket_date(interval(0, 1, 0), date("1969-12-31"), DateModifier::None),
            Ok(date("1969-12-31")),
            "DATE の負の日付でも同じ日付になる"
        );
        assert_eq!(
            bucket_date(interval(1, 0, 0), date("1969-12-15"), DateModifier::None),
            Ok(date("1969-12-01")),
            "DATE の負の月でも月初になる"
        );
        assert_eq!(
            bucket_date(interval(0, 1, HOUR), date("2024-01-01"), DateModifier::None),
            Ok(date("2023-12-31")),
            "DATE の core 実装は日とマイクロ秒の混在を許す"
        );
    }

    #[test]
    fn time_buckets_match_duckdb() {
        assert_eq!(
            bucket_time(
                interval(0, 0, 15 * MINUTE),
                time_of_day("12:34:56"),
                TimeModifier::None
            ),
            Ok(time_of_day("12:30:00")),
            "TIME の 15 分幅は 12:30 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, HOUR),
                time_of_day("12:34:56"),
                TimeModifier::Offset(interval(0, 0, 15 * MINUTE))
            ),
            Ok(time_of_day("12:15:00")),
            "TIME の 15 分 offset は 12:15 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, HOUR),
                time_of_day("12:34:56"),
                TimeModifier::Origin(time_of_day("00:30:00"))
            ),
            Ok(time_of_day("12:30:00")),
            "TIME の origin は 30 分を基準にする"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, 23 * HOUR),
                time_of_day("12:34:56"),
                TimeModifier::None
            ),
            Ok(time_of_day("11:00:00")),
            "TIME の 23 時間幅は 11:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, 24 * HOUR),
                time_of_day("12:34:56"),
                TimeModifier::None
            ),
            Ok(time_of_day("00:00:00")),
            "TIME の 24 時間幅は 00:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, 25 * HOUR),
                time_of_day("12:34:56"),
                TimeModifier::None
            ),
            Ok(time_of_day("15:00:00")),
            "TIME の 25 時間幅は 15:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 0, HOUR),
                time_of_day("24:00:00"),
                TimeModifier::None
            ),
            Ok(time_of_day("00:00:00")),
            "TIME の 24:00 は 00:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(1, 0, 0),
                time_of_day("12:34:56"),
                TimeModifier::None
            ),
            Ok(time_of_day("00:00:00")),
            "TIME の 1 か月幅は 00:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(1, 0, 0),
                time_of_day("12:34:56"),
                TimeModifier::Origin(time_of_day("12:00:00"))
            ),
            Ok(time_of_day("00:00:00")),
            "TIME の月幅は origin が TIME でも 00:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(0, 1, 0),
                time_of_day("12:34:56"),
                TimeModifier::Offset(interval(0, 0, HOUR))
            ),
            Ok(time_of_day("01:00:00")),
            "TIME の 1 日幅と 1 時間 offset は 01:00 になる"
        );
        assert_eq!(
            bucket_time(
                interval(1, 0, 0),
                time_of_day("12:34:56"),
                TimeModifier::Offset(interval(0, 10, 0))
            ),
            Ok(time_of_day("00:00:00")),
            "TIME の月幅と 10 日 offset は 00:00 になる"
        );
    }

    #[test]
    fn timestamp_buckets_match_duckdb() {
        assert_eq!(
            bucket_timestamp(
                interval(0, 0, HOUR),
                ts("2024-01-01 12:34:56"),
                TimestampModifier::None
            ),
            Ok(ts("2024-01-01 12:00:00")),
            "TIMESTAMP の 1 時間幅は 12:00 になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(1, 0, 0),
                ts("2024-01-31 12:00:00"),
                TimestampModifier::None
            ),
            Ok(ts("2024-01-01 00:00:00")),
            "TIMESTAMP の 1 か月幅は月初になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, 0, HOUR),
                ts("2024-01-01 12:34:56"),
                TimestampModifier::Offset(interval(0, 0, 15 * MINUTE))
            ),
            Ok(ts("2024-01-01 12:15:00")),
            "TIMESTAMP の 15 分 offset は 12:15 になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(1, 0, 0),
                ts("2024-01-15 12:00:00"),
                TimestampModifier::Offset(interval(0, 10, 0))
            ),
            Ok(ts("2024-01-11 00:00:00")),
            "TIMESTAMP の月幅と 10 日 offset は 11 日になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, 0, HOUR),
                ts("2024-01-01 12:34:56"),
                TimestampModifier::Origin(ts("2000-01-01 00:30:00"))
            ),
            Ok(ts("2024-01-01 12:30:00")),
            "TIMESTAMP の origin は 30 分を基準にする"
        );
        assert_eq!(
            bucket_timestamp(
                interval(1, 0, 0),
                ts("2024-01-15 12:00:00"),
                TimestampModifier::Origin(ts("2024-01-10 00:00:00"))
            ),
            Ok(ts("2024-01-01 00:00:00")),
            "TIMESTAMP の月幅の origin は月の初日になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, 0, HOUR),
                ts("1969-12-31 23:30:00"),
                TimestampModifier::None
            ),
            Ok(ts("1969-12-31 23:00:00")),
            "TIMESTAMP の負の時刻は床方向に切り捨てる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(13, 0, 0),
                ts("2024-06-15 00:00:00"),
                TimestampModifier::None
            ),
            Ok(ts("2023-11-01 00:00:00")),
            "TIMESTAMP の 13 か月幅は 2023-11-01 になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, 1, HOUR),
                ts("2024-01-01 12:34:56"),
                TimestampModifier::None
            ),
            Ok(ts("2023-12-31 13:00:00")),
            "TIMESTAMP の core 実装は日とマイクロ秒の混在を許す"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, 1, 0),
                ts("2024-01-01 12:34:56"),
                TimestampModifier::Origin(ts("2024-01-01 18:00:00"))
            ),
            Ok(ts("2023-12-31 18:00:00")),
            "TIMESTAMP の 1 日幅と origin 18:00 は前日 18:00 になる"
        );
    }

    #[test]
    fn timestamptz_utc_buckets_match_duckdb() {
        assert_eq!(
            bucket_timestamptz(
                interval(0, 0, HOUR),
                tstz("2024-01-01 12:34:56+00"),
                TimestamptzModifier::None
            ),
            Ok(tstz("2024-01-01 12:00:00+00")),
            "TIMESTAMPTZ の 1 時間幅は UTC で 12:00 になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-01-01 12:00:00+00"),
                TimestamptzModifier::None
            ),
            Ok(tstz("2024-01-01 00:00:00+00")),
            "TIMESTAMPTZ の 1 日幅は UTC の 00:00 になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-01-31 12:00:00+00"),
                TimestamptzModifier::None
            ),
            Ok(tstz("2024-01-01 00:00:00+00")),
            "TIMESTAMPTZ の 1 か月幅は UTC の月初になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 7, 0),
                tstz("2024-01-10 12:00:00+00"),
                TimestamptzModifier::None
            ),
            Ok(tstz("2024-01-08 00:00:00+00")),
            "TIMESTAMPTZ の 1 週間幅は月曜になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-01-01 12:00:00+00"),
                TimestamptzModifier::Offset(interval(0, 0, 12 * HOUR))
            ),
            Ok(tstz("2024-01-01 12:00:00+00")),
            "TIMESTAMPTZ の 12 時間 offset は 12:00 のままになる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-01-01 12:00:00+00"),
                TimestamptzModifier::Origin(tstz("2024-01-01 18:00:00+00"))
            ),
            Ok(tstz("2023-12-31 18:00:00+00")),
            "TIMESTAMPTZ の origin 18:00 は前日 18:00 になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-01-15 12:00:00+00"),
                TimestamptzModifier::Offset(interval(0, 10, 0))
            ),
            Ok(tstz("2024-01-11 00:00:00+00")),
            "TIMESTAMPTZ の月幅と 10 日 offset は 11 日になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-30 00:00:00+00"),
                TimestamptzModifier::Offset(interval(1, -2, 0))
            ),
            Ok(tstz("2024-03-31 00:00:00+00")),
            "TIMESTAMPTZ の混在した offset は ICU の加算順になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-01-15 12:00:00+00"),
                TimestamptzModifier::Origin(tstz("2024-01-10 00:00:00+00"))
            ),
            Ok(tstz("2024-01-01 00:00:00+00")),
            "TIMESTAMPTZ の月幅の origin は UTC の月初になる"
        );
    }

    #[test]
    fn timestamptz_timezone_buckets_match_duckdb() {
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-10 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2024-03-10 05:00:00+00")),
            "NY の春の日幅はローカル 00:00 の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-11-03 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2024-11-03 04:00:00+00")),
            "NY の秋の日幅はローカル 00:00 の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-01-31 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2024-01-01 05:00:00+00")),
            "NY の月幅はローカル月初の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-03-11 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2040-03-11 05:00:00+00")),
            "2040 年の NY の春の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-11-04 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2040-11-04 04:00:00+00")),
            "2040 年の NY の秋の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2100-03-14 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2100-03-14 05:00:00+00")),
            "2100 年の NY の春の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2100-11-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2100-11-07 04:00:00+00")),
            "2100 年の NY の秋の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2040-03-11 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/New_York"))
            ),
            Ok(tstz("2040-03-01 05:00:00+00")),
            "2040 年の NY の月幅が一致する"
        );

        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-10-27 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2024-10-26 23:00:00+00")),
            "Dublin の日幅はローカル 00:00 の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-10-27 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2024-09-30 23:00:00+00")),
            "Dublin の月幅はローカル月初の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-04-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2024-03-31 23:00:00+00")),
            "Dublin の春の月幅はローカル月初の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-10-28 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2040-10-27 23:00:00+00")),
            "2040 年の Dublin の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2100-10-31 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2100-10-30 23:00:00+00")),
            "2100 年の Dublin の日幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2040-10-28 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Europe/Dublin"))
            ),
            Ok(tstz("2040-09-30 23:00:00+00")),
            "2040 年の Dublin の月幅が一致する"
        );

        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-04-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2024-04-06 13:00:00+00")),
            "Lord Howe の秋の日幅はローカル 00:00 の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-10-06 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2024-10-05 13:30:00+00")),
            "Lord Howe の春の日幅はローカル 00:00 の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-04-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2024-03-31 13:00:00+00")),
            "Lord Howe の秋の月幅はローカル月初の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2024-10-06 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2024-09-30 13:30:00+00")),
            "Lord Howe の春の月幅はローカル月初の instant になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(1, 0, 0),
                tstz("2040-10-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2040-09-30 13:30:00+00")),
            "2040 年の Lord Howe の月幅が一致する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-10-07 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Australia/Lord_Howe"))
            ),
            Ok(tstz("2040-10-06 13:30:00+00")),
            "2040 年の Lord Howe の日幅が一致する"
        );

        assert_eq!(
            bucket_timestamptz(
                interval(0, 0, HOUR),
                tstz("2024-01-01 12:34:56+00"),
                TimestamptzModifier::TimeZone(String::from("Asia/Kolkata"))
            ),
            Ok(tstz("2024-01-01 12:30:00+00")),
            "Kolkata のマイクロ秒幅は origin の +05:30 に合わせる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2018-11-04 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/Sao_Paulo"))
            ),
            Ok(tstz("2018-11-04 03:00:00+00")),
            "Sao Paulo の日幅は存在しないローカル 00:00 を遷移前のオフセットで解釈する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2019-02-17 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/Sao_Paulo"))
            ),
            Ok(tstz("2019-02-17 03:00:00+00")),
            "Sao Paulo の日幅は曖昧なローカル 00:00 を標準時で解釈する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-04-27 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Africa/Cairo"))
            ),
            Ok(tstz("2040-04-26 22:00:00+00")),
            "Cairo の日幅は存在しないローカル 00:00 を遷移前のオフセットで解釈する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2040-10-26 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Africa/Cairo"))
            ),
            Ok(tstz("2040-10-25 22:00:00+00")),
            "Cairo の日幅は曖昧なローカル 00:00 を標準時で解釈する"
        );

        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-11-03 04:30:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/Havana"))
            ),
            Ok(tstz("2024-11-02 04:00:00+00")),
            "Havana の日幅は FieldDifference の結果で前日になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-11-03 05:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/Havana"))
            ),
            Ok(tstz("2024-11-03 05:00:00+00")),
            "Havana の日幅は曖昧なローカル 00:00 の後の出現になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-11-03 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("America/Havana"))
            ),
            Ok(tstz("2024-11-03 05:00:00+00")),
            "Havana の日幅は通常の時刻でもローカル 00:00 の後の出現になる"
        );

        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-10 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("america/new_york"))
            ),
            Ok(tstz("2024-03-10 05:00:00+00")),
            "タイムゾーン名は大文字小文字を無視する"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-10 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("US/Eastern"))
            ),
            Ok(tstz("2024-03-10 05:00:00+00")),
            "タイムゾーンの別名を使える"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-10 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("UTC"))
            ),
            Ok(tstz("2024-03-10 00:00:00+00")),
            "UTC のタイムゾーンは修飾なしと同じになる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 0),
                tstz("2024-03-10 12:00:00+00"),
                TimestamptzModifier::TimeZone(String::from("Invalid/Zone"))
            ),
            Err(TimeBucketError::Time(TimeError::InvalidFormat)),
            "未知のタイムゾーンはエラーになる"
        );
    }

    #[test]
    fn former_occurrence_returns_the_earlier_occurrence() {
        assert_eq!(
            former_occurrence(
                Some("America/Havana"),
                tstz("2024-11-03 05:00:00+00"),
                tstz("2024-11-03 04:30:00+00")
            ),
            Ok(tstz("2024-11-03 04:00:00+00")),
            "曖昧なバケットの前の出現を返す"
        );
        assert_eq!(
            former_occurrence(
                None,
                tstz("2024-11-03 05:00:00+00"),
                tstz("2024-11-03 04:30:00+00")
            ),
            Ok(tstz("2024-11-03 05:00:00+00")),
            "UTC では前の出現の補正をしない"
        );
        assert_eq!(
            former_occurrence(
                Some("America/Havana"),
                tstz("2024-11-03 05:00:00+00"),
                tstz("2024-11-03 05:30:00+00")
            ),
            Ok(tstz("2024-11-03 05:00:00+00")),
            "ts がバケットより後なら補正しない"
        );
    }

    #[test]
    fn rejects_invalid_widths_and_unknown_timezones() {
        let ts_value = ts("2024-01-01 00:00:00");
        let tstz_value = tstz("2024-01-01 00:00:00+00");
        let date_value = date("2024-01-01");
        let time_value = time_of_day("12:00:00");

        for width in [interval(0, 0, 0), interval(0, -1, 0), interval(-1, 0, 0)] {
            assert_eq!(
                bucket_timestamp(width, ts_value, TimestampModifier::None),
                Err(TimeBucketError::InvalidPeriod),
                "TIMESTAMP の幅が 0 以下なら InvalidPeriod になる"
            );
            assert_eq!(
                bucket_date(width, date_value, DateModifier::None),
                Err(TimeBucketError::InvalidPeriod),
                "DATE の幅が 0 以下なら InvalidPeriod になる"
            );
            assert_eq!(
                bucket_time(width, time_value, TimeModifier::None),
                Err(TimeBucketError::InvalidPeriod),
                "TIME の幅が 0 以下なら InvalidPeriod になる"
            );
            assert_eq!(
                bucket_timestamptz(width, tstz_value, TimestamptzModifier::None),
                Err(TimeBucketError::InvalidPeriod),
                "TIMESTAMPTZ の幅が 0 以下なら InvalidPeriod になる"
            );
        }

        for width in [interval(1, 1, 0), interval(1, 0, 1)] {
            assert_eq!(
                bucket_timestamp(width, ts_value, TimestampModifier::None),
                Err(TimeBucketError::MixedMonthWidth),
                "core 実装の月幅に日や時刻が混ざると MixedMonthWidth になる"
            );
            assert_eq!(
                bucket_timestamptz(width, tstz_value, TimestamptzModifier::None),
                Err(TimeBucketError::MixedMonthWidth),
                "ICU 実装の月幅に日や時刻が混ざると MixedMonthWidth になる"
            );
        }
        assert_eq!(
            bucket_timestamptz(interval(0, 1, 1), tstz_value, TimestamptzModifier::None),
            Err(TimeBucketError::MixedDayWidth),
            "ICU 実装の日幅に時刻が混ざると MixedDayWidth になる"
        );
        assert_eq!(
            bucket_timestamptz(
                interval(0, 1, 1),
                tstz_value,
                TimestamptzModifier::TimeZone(String::from("UTC"))
            ),
            Err(TimeBucketError::MixedDayWidth),
            "タイムゾーン付きでも日幅に時刻が混ざれば MixedDayWidth になる"
        );
        assert_eq!(
            bucket_timestamp(
                interval(0, i32::MAX, i64::MAX),
                ts_value,
                TimestampModifier::None
            ),
            Err(TimeBucketError::OutOfRange),
            "マイクロ秒幅の計算が範囲外なら OutOfRange になる"
        );
        assert_eq!(
            TimeBucketError::InvalidPeriod.to_string(),
            "period must be greater than 0",
            "InvalidPeriod の英語メッセージ"
        );
        assert_eq!(
            TimeBucketError::MixedMonthWidth.to_string(),
            "month intervals cannot have day or time component",
            "MixedMonthWidth の英語メッセージ"
        );
        assert_eq!(
            TimeBucketError::MixedDayWidth.to_string(),
            "day intervals cannot have time component",
            "MixedDayWidth の英語メッセージ"
        );
        assert_eq!(
            TimeBucketError::OutOfRange.to_string(),
            "time bucket is out of range",
            "OutOfRange の英語メッセージ"
        );
    }
}

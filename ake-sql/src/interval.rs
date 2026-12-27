//! INTERVAL 型と時間間隔の計算。
//!
//! DuckDB 2.0.1 の INTERVAL と同じく、暦月、暦日、マイクロ秒の 3 つのフィールドで
//! 表す。保存時と表示時はフィールドを正規化せず、比較とハッシュだけ 1 か月を
//! 30 日、1 日を 24 時間として正規化する。
//!
//! 基準:
//! - DuckDB 2.0.1 (コミット 8d78114e90) の INTERVAL の入出力と演算
//! - 文字列パーサは `Interval::FromCString`、表示は `IntervalToStringCast::Format` に合わせる

use alloc::format;
use core::cmp::Ordering;
use core::fmt;

use crate::time::TimeError;

/// 1 秒のマイクロ秒数。
const MICROS_PER_SECOND: i64 = 1_000_000;
/// 1 分のマイクロ秒数。
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
/// 1 時間のマイクロ秒数。
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
/// 比較の正規化で使う 1 か月の日数。
const DAYS_PER_MONTH: i64 = 30;

/// SQL の INTERVAL の値。
///
/// 暦月、暦日、マイクロ秒を別々に保持する。`months` と `days` は `i32`、
/// `micros` は `i64` で、DuckDB の 16 バイト表現と同じ範囲を持つ。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    /// 暦月。
    months: i32,
    /// 暦日。
    days: i32,
    /// マイクロ秒。24 時間を超えることもある。
    micros: i64,
}

impl Interval {
    /// 月、日、マイクロ秒から作る。
    pub const fn new(months: i32, days: i32, micros: i64) -> Self {
        Self {
            months,
            days,
            micros,
        }
    }

    /// 暦月を取り出す。
    pub const fn months(&self) -> i32 {
        self.months
    }

    /// 暦日を取り出す。
    pub const fn days(&self) -> i32 {
        self.days
    }

    /// マイクロ秒を取り出す。
    pub const fn micros(&self) -> i64 {
        self.micros
    }

    /// 比較とハッシュに使う正規化キーを返す。
    ///
    /// 1 か月を 30 日、1 日を 24 時間として繰り上げと借り入れを行い、日を
    /// `0..30`、マイクロ秒を `0..86_400_000_000` に収める。月は `i64` で返す。
    pub fn normalized(&self) -> (i64, i64, i64) {
        // 床除算と非負剰余で借り入れ、DuckDB の `Normalize` と同じ結果にする。
        let mut months = i64::from(self.months);
        let mut days = i64::from(self.days);
        let mut micros = self.micros;
        let carry_days = micros.div_euclid(MICROS_PER_DAY);
        micros = micros.rem_euclid(MICROS_PER_DAY);
        days += carry_days;
        let carry_months = days.div_euclid(DAYS_PER_MONTH);
        days = days.rem_euclid(DAYS_PER_MONTH);
        months += carry_months;
        (months, days, micros)
    }

    /// 正規化ハッシュキーを返す。
    ///
    /// `1 month` と `30 days` のように正規化して等しい値は同じキーになる。
    pub fn normalized_hash_key(&self) -> (i64, i64, i64) {
        self.normalized()
    }

    /// SQL の比較と同じ正規化順序で比較する。
    pub fn cmp_normalized(&self, other: &Self) -> Ordering {
        self.normalized().cmp(&other.normalized())
    }

    /// フィールドごとに加算する。
    ///
    /// 正規化はしない。あふれた場合は `OutOfRange` を返す。
    pub(crate) fn add(self, other: Self) -> Result<Self, TimeError> {
        let months = self
            .months
            .checked_add(other.months)
            .ok_or(TimeError::OutOfRange)?;
        let days = self
            .days
            .checked_add(other.days)
            .ok_or(TimeError::OutOfRange)?;
        let micros = self
            .micros
            .checked_add(other.micros)
            .ok_or(TimeError::OutOfRange)?;
        Ok(Self::new(months, days, micros))
    }

    /// フィールドごとに減算する。
    ///
    /// 正規化はしない。あふれた場合は `OutOfRange` を返す。
    pub(crate) fn sub(self, other: Self) -> Result<Self, TimeError> {
        let months = self
            .months
            .checked_sub(other.months)
            .ok_or(TimeError::OutOfRange)?;
        let days = self
            .days
            .checked_sub(other.days)
            .ok_or(TimeError::OutOfRange)?;
        let micros = self
            .micros
            .checked_sub(other.micros)
            .ok_or(TimeError::OutOfRange)?;
        Ok(Self::new(months, days, micros))
    }

    /// 符号を反転する。
    ///
    /// 各フィールドの最小値は反転できないため `OutOfRange` を返す。
    pub(crate) fn neg(self) -> Result<Self, TimeError> {
        let months = self.months.checked_neg().ok_or(TimeError::OutOfRange)?;
        let days = self.days.checked_neg().ok_or(TimeError::OutOfRange)?;
        let micros = self.micros.checked_neg().ok_or(TimeError::OutOfRange)?;
        Ok(Self::new(months, days, micros))
    }

    /// 整数倍する。
    ///
    /// DuckDB と同じく、係数は `i32` に変換してから使う。フィールドごとに
    /// 掛け算し、あふれた場合は `OutOfRange` を返す。下位単位への繰り下げはしない。
    pub(crate) fn mul_int(self, factor: i64) -> Result<Self, TimeError> {
        let factor = i32::try_from(factor).map_err(|_| TimeError::OutOfRange)?;
        let months = self
            .months
            .checked_mul(factor)
            .ok_or(TimeError::OutOfRange)?;
        let days = self.days.checked_mul(factor).ok_or(TimeError::OutOfRange)?;
        let micros = self
            .micros
            .checked_mul(i64::from(factor))
            .ok_or(TimeError::OutOfRange)?;
        Ok(Self::new(months, days, micros))
    }

    /// 小数倍する。
    ///
    /// DuckDB の `interval_mul` と同じく、月と日の小数部を日とマイクロ秒へ
    /// 繰り下げる。丸めは最近傍の偶数への丸めを使う。あふれた場合は
    /// `OutOfRange` を返す。
    pub(crate) fn mul_float(self, factor: f64) -> Result<Self, TimeError> {
        let months_d = f64::from(self.months) * factor;
        if !months_d.is_finite() || months_d < f64::from(i32::MIN) || months_d > f64::from(i32::MAX)
        {
            return Err(TimeError::OutOfRange);
        }
        let months = months_d as i32;

        let days_d = f64::from(self.days) * factor;
        if !days_d.is_finite() || days_d < f64::from(i32::MIN) || days_d > f64::from(i32::MAX) {
            return Err(TimeError::OutOfRange);
        }
        let mut days = days_d as i32;

        // 月の小数部を日に繰り下げる。DuckDB と同じく、1 日未満の桁は
        // マイクロ秒精度へ丸めてから切り捨てる。
        let mut month_remainder = (f64::from(self.months) * factor - f64::from(months)) * 30.0;
        let rounded = round_ties_even_to_i64(month_remainder * 1_000_000.0)?;
        month_remainder = rounded as f64 / 1_000_000.0;
        let day_remainder = month_remainder as i32;

        // 日の小数部を秒へ繰り下げる。
        let mut sec_remainder = (f64::from(self.days) * factor - f64::from(days) + month_remainder
            - f64::from(day_remainder))
            * 86_400.0;
        let rounded = round_ties_even_to_i64(sec_remainder * 1_000_000.0)?;
        sec_remainder = rounded as f64 / 1_000_000.0;

        // 秒の繰り下げで 1 日を超えた分は日に戻す。
        if sec_remainder >= 86_400.0 || sec_remainder <= -86_400.0 {
            let extra_days = (sec_remainder / 86_400.0) as i32;
            days = days.checked_add(extra_days).ok_or(TimeError::OutOfRange)?;
            sec_remainder -= f64::from(extra_days) * 86_400.0;
        }
        days = days
            .checked_add(day_remainder)
            .ok_or(TimeError::OutOfRange)?;

        let micros_d = self.micros as f64 * factor + sec_remainder * 1_000_000.0;
        let micros = round_ties_even_to_i64(micros_d)?;
        Ok(Self::new(months, days, micros))
    }

    /// 小数で割る。
    ///
    /// DuckDB と同じく、逆数を掛ける。0 除算は呼び出し側で
    /// `DivisionByZero` として扱うこと。ここでは逆数が無限大になるため
    /// `OutOfRange` を返す。
    pub(crate) fn div_float(self, factor: f64) -> Result<Self, TimeError> {
        if factor == 0.0 {
            return Err(TimeError::OutOfRange);
        }
        self.mul_float(1.0 / factor)
    }
}

impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut wrote = false;

        // 月は 12 か月ごとに年へまとめて表示する。0 方向へ切り捨てる。
        if self.months != 0 {
            let years = self.months / 12;
            let months = self.months - years * 12;
            write_field(f, &mut wrote, i64::from(years), "year")?;
            write_field(f, &mut wrote, i64::from(months), "month")?;
        }

        if self.days != 0 {
            write_field(f, &mut wrote, i64::from(self.days), "day")?;
        }

        if self.micros != 0 {
            if wrote {
                f.write_str(" ")?;
            }
            // `i64::MIN` でも符号反転であふれないよう `i128` で扱う。
            let micros = i128::from(self.micros);
            let negative = micros < 0;
            if negative {
                f.write_str("-")?;
            }
            let abs = if negative { -micros } else { micros };
            let hour = abs / i128::from(MICROS_PER_HOUR);
            let rest = abs % i128::from(MICROS_PER_HOUR);
            let minute = rest / i128::from(MICROS_PER_MINUTE);
            let rest = rest % i128::from(MICROS_PER_MINUTE);
            let second = rest / i128::from(MICROS_PER_SECOND);
            let fraction = rest % i128::from(MICROS_PER_SECOND);
            write!(f, "{hour:02}:{minute:02}:{second:02}")?;
            if fraction != 0 {
                let digits = format!("{fraction:06}");
                f.write_str(".")?;
                f.write_str(digits.trim_end_matches('0'))?;
            }
        } else if !wrote {
            // すべて 0 の場合は時刻の既定表記にする。
            f.write_str("00:00:00")?;
        }

        Ok(())
    }
}

/// 年、月、日のフィールドを 1 つ書く。
///
/// 0 なら何も書かない。既に何か書いていれば空白で区切り、1 と -1 以外は
/// 複数形にする。
fn write_field(
    f: &mut fmt::Formatter<'_>,
    wrote: &mut bool,
    value: i64,
    name: &str,
) -> fmt::Result {
    if value == 0 {
        return Ok(());
    }
    if *wrote {
        f.write_str(" ")?;
    }
    write!(f, "{value} {name}")?;
    if value != 1 && value != -1 {
        f.write_str("s")?;
    }
    *wrote = true;
    Ok(())
}

/// SQL の数値構文 `INTERVAL n UNIT` の単位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalUnit {
    /// 年。
    Year,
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
    /// 10 年。
    Decade,
    /// 100 年。
    Century,
    /// 1000 年。
    Millennium,
}

/// SQL の数値構文で受け付ける単位名。
///
/// DuckDB の `INTERVAL n UNIT` はフル名と複数形だけを受け付ける。`yr` や `wk` の
/// ような短縮形は受け付けない。
const NUMERIC_UNIT_NAMES: &[(&str, IntervalUnit)] = &[
    ("year", IntervalUnit::Year),
    ("years", IntervalUnit::Year),
    ("quarter", IntervalUnit::Quarter),
    ("quarters", IntervalUnit::Quarter),
    ("month", IntervalUnit::Month),
    ("months", IntervalUnit::Month),
    ("week", IntervalUnit::Week),
    ("weeks", IntervalUnit::Week),
    ("day", IntervalUnit::Day),
    ("days", IntervalUnit::Day),
    ("hour", IntervalUnit::Hour),
    ("hours", IntervalUnit::Hour),
    ("minute", IntervalUnit::Minute),
    ("minutes", IntervalUnit::Minute),
    ("second", IntervalUnit::Second),
    ("seconds", IntervalUnit::Second),
    ("millisecond", IntervalUnit::Millisecond),
    ("milliseconds", IntervalUnit::Millisecond),
    ("microsecond", IntervalUnit::Microsecond),
    ("microseconds", IntervalUnit::Microsecond),
    ("decade", IntervalUnit::Decade),
    ("decades", IntervalUnit::Decade),
    ("century", IntervalUnit::Century),
    ("centuries", IntervalUnit::Century),
    ("millennium", IntervalUnit::Millennium),
    ("millennia", IntervalUnit::Millennium),
];

impl IntervalUnit {
    /// SQL の数値構文の単位名から単位を返す。
    ///
    /// 大文字小文字を無視し、フル名と複数形を受け付ける。該当しなければ
    /// `None` を返す。
    pub fn from_numeric_name(name: &str) -> Option<Self> {
        NUMERIC_UNIT_NAMES
            .iter()
            .find_map(|(alias, unit)| alias.eq_ignore_ascii_case(name).then_some(*unit))
    }
}

/// 文字列パーサで受け付ける短縮形。
const STRING_UNIT_ALIASES: &[(&str, IntervalUnit)] = &[
    ("y", IntervalUnit::Year),
    ("yr", IntervalUnit::Year),
    ("yrs", IntervalUnit::Year),
    ("mon", IntervalUnit::Month),
    ("mons", IntervalUnit::Month),
    ("w", IntervalUnit::Week),
    ("d", IntervalUnit::Day),
    ("h", IntervalUnit::Hour),
    ("hr", IntervalUnit::Hour),
    ("hrs", IntervalUnit::Hour),
    ("m", IntervalUnit::Minute),
    ("min", IntervalUnit::Minute),
    ("mins", IntervalUnit::Minute),
    ("s", IntervalUnit::Second),
    ("sec", IntervalUnit::Second),
    ("secs", IntervalUnit::Second),
    ("ms", IntervalUnit::Millisecond),
    ("msec", IntervalUnit::Millisecond),
    ("msecs", IntervalUnit::Millisecond),
    ("us", IntervalUnit::Microsecond),
    ("usec", IntervalUnit::Microsecond),
    ("usecs", IntervalUnit::Microsecond),
    ("useconds", IntervalUnit::Microsecond),
];

/// 文字列パーサの単位名から単位を返す。
fn unit_from_text(name: &str) -> Option<IntervalUnit> {
    if let Some(unit) = IntervalUnit::from_numeric_name(name) {
        return Some(unit);
    }
    STRING_UNIT_ALIASES
        .iter()
        .find_map(|(alias, unit)| alias.eq_ignore_ascii_case(name).then_some(*unit))
}

/// DuckDB の文字列形式の INTERVAL を解析する。
///
/// `@` の前置き、`ago`、負符号、小数の下位単位への繰り下げ、単位の短縮形、
/// 時刻形式、重複単位を扱う。DuckDB と同じく、時刻形式の後ろにある文字列は
/// 無視する。形式が不正なら `InvalidFormat`、値があふれたら `OutOfRange` を返す。
pub(crate) fn parse_interval(text: &str) -> Result<Interval, TimeError> {
    let bytes = text.as_bytes();
    let mut index = 0usize;

    // 先頭の `@` は読み飛ばす。
    if bytes.first() == Some(&b'@') {
        index += 1;
    }
    // POSIX 形式は DuckDB も受け付けない。
    if matches!(bytes.get(index), Some(b'P' | b'p')) {
        return Err(TimeError::InvalidFormat);
    }

    let mut result = Interval::new(0, 0, 0);
    let mut found_any = false;

    loop {
        skip_whitespace(bytes, &mut index);
        let Some(&byte) = bytes.get(index) else {
            break;
        };

        // `ago` は末尾にだけ書ける。
        if byte == b'a' || byte == b'A' {
            let word_start = index;
            while let Some(&b) = bytes.get(index) {
                if !b.is_ascii_alphabetic() {
                    break;
                }
                index += 1;
            }
            let word = &text[word_start..index];
            if !word.eq_ignore_ascii_case("ago") {
                return Err(TimeError::InvalidFormat);
            }
            skip_whitespace(bytes, &mut index);
            if index != bytes.len() || !found_any {
                return Err(TimeError::InvalidFormat);
            }
            return result.neg();
        }

        // 数値の符号を読む。`-` の直後は数字でなければならない。
        let negative = byte == b'-';
        if negative {
            index += 1;
        }
        let number_start = index;
        while let Some(&b) = bytes.get(index) {
            if !b.is_ascii_digit() {
                break;
            }
            index += 1;
        }
        if index == number_start {
            return Err(TimeError::InvalidFormat);
        }
        let magnitude = parse_digits(&bytes[number_start..index])?;

        // 数字の直後が `:` なら時刻形式として読む。時刻の後ろは無視する。
        if bytes.get(index) == Some(&b':') {
            let time = parse_time_token(bytes, index, magnitude, negative)?;
            result.micros = result
                .micros
                .checked_add(time)
                .ok_or(TimeError::OutOfRange)?;
            return Ok(result);
        }

        let number = if negative { -magnitude } else { magnitude };

        // 小数部を読む。数字がなければ小数部は 0 として扱う。
        let mut fraction = 0.0f64;
        if bytes.get(index) == Some(&b'.') {
            index += 1;
            let fraction_start = index;
            let mut value = 0.0f64;
            let mut scale = 1.0f64;
            while let Some(&b) = bytes.get(index) {
                if !b.is_ascii_digit() {
                    break;
                }
                value = value * 10.0 + f64::from(b - b'0');
                scale *= 10.0;
                index += 1;
            }
            if index > fraction_start {
                fraction = value / scale;
                if negative {
                    fraction = -fraction;
                }
            }
        }

        // 単位の識別子を読む。
        skip_whitespace(bytes, &mut index);
        let ident_start = index;
        while let Some(&b) = bytes.get(index) {
            if !b.is_ascii_alphabetic() {
                break;
            }
            index += 1;
        }
        let ident = &text[ident_start..index];

        if ident.is_empty() {
            if found_any {
                // 単位のない数値は、最初のトークンだけ秒として扱う。
                return Err(TimeError::InvalidFormat);
            }
            let seconds = number
                .checked_mul(MICROS_PER_SECOND)
                .ok_or(TimeError::OutOfRange)?;
            result.micros = result
                .micros
                .checked_add(seconds)
                .ok_or(TimeError::OutOfRange)?;
            if fraction > 1e-10 || fraction < -1e-10 {
                let extra = round_half_away_to_i64(fraction * MICROS_PER_SECOND as f64)?;
                result.micros = result
                    .micros
                    .checked_add(extra)
                    .ok_or(TimeError::OutOfRange)?;
            }
            skip_whitespace(bytes, &mut index);
            if index != bytes.len() {
                return Err(TimeError::InvalidFormat);
            }
            return Ok(result);
        }

        let unit = unit_from_text(ident).ok_or(TimeError::InvalidFormat)?;
        add_unit(&mut result, number, fraction, unit)?;
        found_any = true;
    }

    if found_any {
        Ok(result)
    } else {
        Err(TimeError::InvalidFormat)
    }
}

/// SQL の数値構文 `INTERVAL value UNIT` の値を解析する。
///
/// DuckDB と同じく、年、四半期、月、週、日は値を `i32` に切り捨ててから
/// フィールドへ入れる。時と分は `i64` に切り捨ててマイクロ秒へ直す。秒と
/// ミリ秒は小数を保ち、最近傍の偶数への丸めでマイクロ秒へ直す。マイクロ秒は
/// 小数を切り捨てる。値があふれた場合は `OutOfRange` を返す。
pub(crate) fn interval_from_number(value: f64, unit: IntervalUnit) -> Result<Interval, TimeError> {
    match unit {
        IntervalUnit::Year => {
            let count = float_to_i32_trunc(value)?;
            let months = count.checked_mul(12).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(months, 0, 0))
        }
        IntervalUnit::Quarter => {
            let count = float_to_i32_trunc(value)?;
            let months = count.checked_mul(3).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(months, 0, 0))
        }
        IntervalUnit::Month => Ok(Interval::new(float_to_i32_trunc(value)?, 0, 0)),
        IntervalUnit::Week => {
            let count = float_to_i32_trunc(value)?;
            let days = count.checked_mul(7).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(0, days, 0))
        }
        IntervalUnit::Day => Ok(Interval::new(0, float_to_i32_trunc(value)?, 0)),
        IntervalUnit::Hour => {
            let count = float_to_i64_trunc(value)?;
            let micros = count
                .checked_mul(MICROS_PER_HOUR)
                .ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(0, 0, micros))
        }
        IntervalUnit::Minute => {
            let count = float_to_i64_trunc(value)?;
            let micros = count
                .checked_mul(MICROS_PER_MINUTE)
                .ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(0, 0, micros))
        }
        IntervalUnit::Second => {
            let micros = round_ties_even_to_i64(value * MICROS_PER_SECOND as f64)?;
            Ok(Interval::new(0, 0, micros))
        }
        IntervalUnit::Millisecond => {
            let micros = round_ties_even_to_i64(value * 1_000.0)?;
            Ok(Interval::new(0, 0, micros))
        }
        IntervalUnit::Microsecond => {
            let micros = float_to_i64_trunc(value)?;
            Ok(Interval::new(0, 0, micros))
        }
        IntervalUnit::Decade => {
            let count = float_to_i32_trunc(value)?;
            let months = count.checked_mul(120).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(months, 0, 0))
        }
        IntervalUnit::Century => {
            let count = float_to_i32_trunc(value)?;
            let months = count.checked_mul(1_200).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(months, 0, 0))
        }
        IntervalUnit::Millennium => {
            let count = float_to_i32_trunc(value)?;
            let months = count.checked_mul(12_000).ok_or(TimeError::OutOfRange)?;
            Ok(Interval::new(months, 0, 0))
        }
    }
}

/// 数値に単位を適用して INTERVAL へ足す。
fn add_unit(
    result: &mut Interval,
    number: i64,
    fraction: f64,
    unit: IntervalUnit,
) -> Result<(), TimeError> {
    match unit {
        IntervalUnit::Millennium => {
            add_months(
                result,
                number.checked_mul(12_000).ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_months(result, fraction, 12_000.0)?;
        }
        IntervalUnit::Century => {
            add_months(
                result,
                number.checked_mul(1_200).ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_months(result, fraction, 1_200.0)?;
        }
        IntervalUnit::Decade => {
            add_months(
                result,
                number.checked_mul(120).ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_months(result, fraction, 120.0)?;
        }
        IntervalUnit::Year => {
            add_months(result, number.checked_mul(12).ok_or(TimeError::OutOfRange)?)?;
            add_fraction_months(result, fraction, 12.0)?;
        }
        IntervalUnit::Quarter => {
            // 四半期の小数部は、まず月に、次に日に繰り下げる。
            add_months(result, number.checked_mul(3).ok_or(TimeError::OutOfRange)?)?;
            let month_fraction = fraction * 3.0;
            let month_part = month_fraction as i64;
            add_months(result, month_part)?;
            let rest = month_fraction - month_part as f64;
            add_days(result, round_half_away_to_i64(rest * 30.0)?)?;
        }
        IntervalUnit::Month => {
            // 月の小数部は、まず日に、次にマイクロ秒へ繰り下げる。
            add_months(result, number)?;
            let day_fraction = fraction * 30.0;
            let day_part = day_fraction as i64;
            add_days(result, day_part)?;
            let rest = day_fraction - day_part as f64;
            add_micros(
                result,
                round_half_away_to_i64(rest * MICROS_PER_DAY as f64)?,
            )?;
        }
        IntervalUnit::Week => {
            // 週の小数部は、まず日に、次にマイクロ秒へ繰り下げる。
            add_days(result, number.checked_mul(7).ok_or(TimeError::OutOfRange)?)?;
            let day_fraction = fraction * 7.0;
            let day_part = day_fraction as i64;
            add_days(result, day_part)?;
            let rest = day_fraction - day_part as f64;
            add_micros(
                result,
                round_half_away_to_i64(rest * MICROS_PER_DAY as f64)?,
            )?;
        }
        IntervalUnit::Day => {
            add_days(result, number)?;
            add_fraction_micros(result, fraction, MICROS_PER_DAY as f64)?;
        }
        IntervalUnit::Hour => {
            add_micros(
                result,
                number
                    .checked_mul(MICROS_PER_HOUR)
                    .ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_micros(result, fraction, MICROS_PER_HOUR as f64)?;
        }
        IntervalUnit::Minute => {
            add_micros(
                result,
                number
                    .checked_mul(MICROS_PER_MINUTE)
                    .ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_micros(result, fraction, MICROS_PER_MINUTE as f64)?;
        }
        IntervalUnit::Second => {
            add_micros(
                result,
                number
                    .checked_mul(MICROS_PER_SECOND)
                    .ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_micros(result, fraction, MICROS_PER_SECOND as f64)?;
        }
        IntervalUnit::Millisecond => {
            add_micros(
                result,
                number.checked_mul(1_000).ok_or(TimeError::OutOfRange)?,
            )?;
            add_fraction_micros(result, fraction, 1_000.0)?;
        }
        IntervalUnit::Microsecond => {
            // マイクロ秒の小数部は DuckDB と同じく切り捨てる。
            add_micros(result, number)?;
        }
    }
    Ok(())
}

/// 月のフィールドへ足す。
fn add_months(result: &mut Interval, months: i64) -> Result<(), TimeError> {
    let months = i32::try_from(months).map_err(|_| TimeError::OutOfRange)?;
    result.months = result
        .months
        .checked_add(months)
        .ok_or(TimeError::OutOfRange)?;
    Ok(())
}

/// 日のフィールドへ足す。
fn add_days(result: &mut Interval, days: i64) -> Result<(), TimeError> {
    let days = i32::try_from(days).map_err(|_| TimeError::OutOfRange)?;
    result.days = result.days.checked_add(days).ok_or(TimeError::OutOfRange)?;
    Ok(())
}

/// マイクロ秒のフィールドへ足す。
fn add_micros(result: &mut Interval, micros: i64) -> Result<(), TimeError> {
    result.micros = result
        .micros
        .checked_add(micros)
        .ok_or(TimeError::OutOfRange)?;
    Ok(())
}

/// 月の小数部を月へ足す。
fn add_fraction_months(
    result: &mut Interval,
    fraction: f64,
    multiplier: f64,
) -> Result<(), TimeError> {
    if fraction > 1e-10 || fraction < -1e-10 {
        add_months(result, round_half_away_to_i64(fraction * multiplier)?)?;
    }
    Ok(())
}

/// マイクロ秒へ換算する単位の小数部を足す。
fn add_fraction_micros(
    result: &mut Interval,
    fraction: f64,
    multiplier: f64,
) -> Result<(), TimeError> {
    if fraction > 1e-10 || fraction < -1e-10 {
        add_micros(result, round_half_away_to_i64(fraction * multiplier)?)?;
    }
    Ok(())
}

/// 空白、タブ、改行を読み飛ばす。
fn skip_whitespace(bytes: &[u8], index: &mut usize) {
    while matches!(bytes.get(*index), Some(b' ' | b'\t' | b'\n')) {
        *index += 1;
    }
}

/// 10 進数字だけの列を `i64` として読む。
fn parse_digits(bytes: &[u8]) -> Result<i64, TimeError> {
    let mut value = 0i64;
    for &byte in bytes {
        let digit = i64::from(byte - b'0');
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(digit))
            .ok_or(TimeError::OutOfRange)?;
    }
    Ok(value)
}

/// 時刻形式 `時:分[:秒[.小数]]` を読む。
///
/// `index` は `:` を指す。時は `hour`、分と秒は 60 未満でなければならない。
/// 秒の小数は 6 桁まで使い、残りは切り捨てる。秒の後ろにある文字列は無視する。
fn parse_time_token(
    bytes: &[u8],
    mut index: usize,
    hour: i64,
    negative: bool,
) -> Result<i64, TimeError> {
    // `:` を読み飛ばして分を読む。
    index += 1;
    let minute = parse_time_field(bytes, &mut index)?;
    let mut second = 0i64;
    let mut fraction_micros = 0i64;

    if bytes.get(index) == Some(&b':') {
        index += 1;
        second = parse_time_field(bytes, &mut index)?;
        if bytes.get(index) == Some(&b'.') {
            index += 1;
            let mut digits = 0usize;
            let mut value = 0i64;
            while let Some(&b) = bytes.get(index) {
                if !b.is_ascii_digit() {
                    break;
                }
                if digits < 6 {
                    value = value * 10 + i64::from(b - b'0');
                    digits += 1;
                }
                index += 1;
            }
            // 6 桁に満たない分は 10 のべき乗を掛ける。
            for _ in digits..6 {
                value *= 10;
            }
            fraction_micros = value;
        }
    } else if bytes.get(index) == Some(&b'.') {
        // 分の直後の小数は DuckDB も受け付けない。
        return Err(TimeError::InvalidFormat);
    }

    if minute >= 60 || second >= 60 {
        return Err(TimeError::InvalidFormat);
    }

    let total = i128::from(hour) * i128::from(MICROS_PER_HOUR)
        + i128::from(minute) * i128::from(MICROS_PER_MINUTE)
        + i128::from(second) * i128::from(MICROS_PER_SECOND)
        + i128::from(fraction_micros);
    let total = if negative { -total } else { total };
    i64::try_from(total).map_err(|_| TimeError::OutOfRange)
}

/// 時刻の分または秒の数字列を読む。
fn parse_time_field(bytes: &[u8], index: &mut usize) -> Result<i64, TimeError> {
    let start = *index;
    while let Some(&b) = bytes.get(*index) {
        if !b.is_ascii_digit() {
            break;
        }
        *index += 1;
    }
    if *index == start {
        return Err(TimeError::InvalidFormat);
    }
    parse_digits(&bytes[start..*index])
}

/// 浮動小数点を `i64` へ切り捨てる。
///
/// NaN、無限大、範囲外は `OutOfRange` を返す。
fn float_to_i64_trunc(value: f64) -> Result<i64, TimeError> {
    if !value.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    // `i64::MAX` を `f64` にすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if value < i64::MIN as f64 || value >= 9_223_372_036_854_775_808.0 {
        return Err(TimeError::OutOfRange);
    }
    Ok(value as i64)
}

/// 浮動小数点を `i32` へ切り捨てる。
///
/// NaN、無限大、範囲外は `OutOfRange` を返す。
fn float_to_i32_trunc(value: f64) -> Result<i32, TimeError> {
    if !value.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    // DuckDB は 0 方向へ切り捨ててから i32 の範囲を判定する。
    // 2147483647.9 は切り捨てると 2147483647 なので受け付ける。
    if value <= -2_147_483_649.0 || value >= 2_147_483_648.0 {
        return Err(TimeError::OutOfRange);
    }
    Ok(value as i32)
}

/// 浮動小数点を最近傍の偶数へ丸めて `i64` にする。
///
/// `no_std` では `f64::round_ties_even` が使えないため、0 方向への切り捨てと
/// 小数部の比較で同じ結果を求める。NaN、無限大、範囲外は `OutOfRange` を返す。
fn round_ties_even_to_i64(value: f64) -> Result<i64, TimeError> {
    if !value.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    // `i64::MAX` を `f64` にすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if value < i64::MIN as f64 || value >= 9_223_372_036_854_775_808.0 {
        return Err(TimeError::OutOfRange);
    }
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

/// 浮動小数点を 0 から遠い方へ丸めて `i64` にする。
///
/// 文字列パーサの小数部は DuckDB と同じく `std::round` 相当で丸める。
/// NaN、無限大、範囲外は `OutOfRange` を返す。
fn round_half_away_to_i64(value: f64) -> Result<i64, TimeError> {
    if !value.is_finite() {
        return Err(TimeError::OutOfRange);
    }
    // `i64::MAX` を `f64` にすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if value < i64::MIN as f64 || value >= 9_223_372_036_854_775_808.0 {
        return Err(TimeError::OutOfRange);
    }
    let truncated = value as i64;
    let fraction = value - truncated as f64;
    let rounded = if fraction >= 0.5 {
        truncated.checked_add(1)
    } else if fraction <= -0.5 {
        truncated.checked_sub(1)
    } else {
        Some(truncated)
    };
    rounded.ok_or(TimeError::OutOfRange)
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use core::cmp::Ordering;

    use super::{Interval, IntervalUnit, interval_from_number, parse_interval};
    use crate::time::TimeError;

    #[test]
    fn interval_new_and_accessors_keep_fields() {
        // 月、日、マイクロ秒をそのまま保持する
        let value = Interval::new(1, 2, 3);
        assert_eq!(value.months(), 1, "月を取り出せる");
        assert_eq!(value.days(), 2, "日を取り出せる");
        assert_eq!(value.micros(), 3, "マイクロ秒を取り出せる");
    }

    #[test]
    fn interval_display_matches_duckdb() {
        // DuckDB の INTERVAL 表記と一致することを確認する
        let cases = [
            (Interval::new(0, 0, 0), "00:00:00"),
            (Interval::new(0, 1, 0), "1 day"),
            (Interval::new(0, 0, 25 * 3_600_000_000), "25:00:00"),
            (Interval::new(0, 1, 24 * 3_600_000_000), "1 day 24:00:00"),
            (Interval::new(1, 31, 0), "1 month 31 days"),
            (Interval::new(1, 0, -1), "1 month -00:00:00.000001"),
            (Interval::new(0, -1, 2 * 3_600_000_000), "-1 day 02:00:00"),
            (Interval::new(-13, 0, 0), "-1 year -1 month"),
            (
                Interval::new(14, 3, (4 * 3_600 + 5 * 60 + 6) * 1_000_000),
                "1 year 2 months 3 days 04:05:06",
            ),
            (
                Interval::new(0, 1, (2 * 3_600 + 3 * 60 + 4) * 1_000_000 + 5_000 + 6),
                "1 day 02:03:04.005006",
            ),
            (Interval::new(0, 0, 100), "00:00:00.0001"),
            (Interval::new(0, 0, 100_000), "00:00:00.1"),
            (Interval::new(0, 0, -1), "-00:00:00.000001"),
        ];
        for (value, expected) in cases {
            assert_eq!(
                format!("{value}"),
                expected,
                "INTERVAL の表示が一致する: {expected}"
            );
        }
    }

    #[test]
    fn interval_display_handles_field_minimums() {
        // フィールドの最小値でも表示が破綻しないことを確認する
        assert_eq!(
            format!("{}", Interval::new(i32::MIN, 0, 0)),
            "-178956970 years -8 months",
            "月の最小値を表示できる"
        );
        assert_eq!(
            format!("{}", Interval::new(0, i32::MIN, 0)),
            "-2147483648 days",
            "日の最小値を表示できる"
        );
        assert_eq!(
            format!("{}", Interval::new(0, 0, i64::MIN)),
            "-2562047788:00:54.775808",
            "マイクロ秒の最小値を表示できる"
        );
    }

    #[test]
    fn parse_interval_matches_duckdb_basic_units() {
        // 単位のフル名、短縮形、複数形を解析できることを確認する
        let cases = [
            ("1 day", Interval::new(0, 1, 0)),
            ("1 days", Interval::new(0, 1, 0)),
            ("1 d", Interval::new(0, 1, 0)),
            ("1 week", Interval::new(0, 7, 0)),
            ("1 w", Interval::new(0, 7, 0)),
            ("1 month", Interval::new(1, 0, 0)),
            ("1 mon", Interval::new(1, 0, 0)),
            ("1 year", Interval::new(12, 0, 0)),
            ("1 yr", Interval::new(12, 0, 0)),
            ("1 y", Interval::new(12, 0, 0)),
            ("1 hour", Interval::new(0, 0, 3_600_000_000)),
            ("1 h", Interval::new(0, 0, 3_600_000_000)),
            ("1 minute", Interval::new(0, 0, 60_000_000)),
            ("1 m", Interval::new(0, 0, 60_000_000)),
            ("1 second", Interval::new(0, 0, 1_000_000)),
            ("1 s", Interval::new(0, 0, 1_000_000)),
            ("1 millisecond", Interval::new(0, 0, 1_000)),
            ("1 ms", Interval::new(0, 0, 1_000)),
            ("1 microsecond", Interval::new(0, 0, 1)),
            ("1 us", Interval::new(0, 0, 1)),
            ("1 quarter", Interval::new(3, 0, 0)),
            ("1 decade", Interval::new(120, 0, 0)),
            ("1 century", Interval::new(1_200, 0, 0)),
            ("1 millennium", Interval::new(12_000, 0, 0)),
            ("1day", Interval::new(0, 1, 0)),
            ("1 day 2 day", Interval::new(0, 3, 0)),
        ];
        for (text, expected) in cases {
            let value = parse_interval(text).expect("INTERVAL として解析できる");
            assert_eq!(value, expected, "解析結果が一致する: {text}");
        }
    }

    #[test]
    fn parse_interval_matches_duckdb_fraction_cascade() {
        // 小数部が下位単位へ繰り下げられることを確認する
        let cases = [
            ("1.5 hours", Interval::new(0, 0, 5_400_000_000)),
            ("1.5 minutes", Interval::new(0, 0, 90_000_000)),
            ("1.5 seconds", Interval::new(0, 0, 1_500_000)),
            ("1.5 milliseconds", Interval::new(0, 0, 1_500)),
            ("1.5 microseconds", Interval::new(0, 0, 1)),
            ("1.5 days", Interval::new(0, 1, 43_200_000_000)),
            ("1.5 weeks", Interval::new(0, 10, 43_200_000_000)),
            ("1.5 months", Interval::new(1, 15, 0)),
            ("1.5 years", Interval::new(18, 0, 0)),
            ("1.5 quarters", Interval::new(4, 15, 0)),
            ("0.5 quarters", Interval::new(1, 15, 0)),
            ("0.05 years", Interval::new(1, 0, 0)),
            ("0.04 years", Interval::new(0, 0, 0)),
            ("0.05 months", Interval::new(0, 1, 43_200_000_000)),
            ("0.04 months", Interval::new(0, 1, 17_280_000_000)),
            ("0.0000000005 days", Interval::new(0, 0, 43)),
            ("0.0000000004 days", Interval::new(0, 0, 35)),
            ("0.0000000005 hours", Interval::new(0, 0, 2)),
            ("0.0000000004 hours", Interval::new(0, 0, 1)),
            ("0.00000005 minutes", Interval::new(0, 0, 3)),
            ("0.00000004 minutes", Interval::new(0, 0, 2)),
            ("0.000005 seconds", Interval::new(0, 0, 5)),
            ("0.000004 seconds", Interval::new(0, 0, 4)),
            ("0.005 milliseconds", Interval::new(0, 0, 5)),
            ("0.5 microseconds", Interval::new(0, 0, 0)),
        ];
        for (text, expected) in cases {
            let value = parse_interval(text).expect("INTERVAL として解析できる");
            assert_eq!(value, expected, "小数の繰り下げが一致する: {text}");
        }
    }

    #[test]
    fn parse_interval_handles_signs_and_ago() {
        // 負符号、`ago`、`@` の前置きを確認する
        let cases = [
            ("-1 day", Interval::new(0, -1, 0)),
            ("-1 year 2 months", Interval::new(-10, 0, 0)),
            ("-1 day 2 hours", Interval::new(0, -1, 7_200_000_000)),
            ("1 day -2 hours", Interval::new(0, 1, -7_200_000_000)),
            ("1 day ago", Interval::new(0, -1, 0)),
            ("1 year 2 months ago", Interval::new(-14, 0, 0)),
            ("@1 day", Interval::new(0, 1, 0)),
            ("@ 1 day", Interval::new(0, 1, 0)),
        ];
        for (text, expected) in cases {
            let value = parse_interval(text).expect("INTERVAL として解析できる");
            assert_eq!(value, expected, "符号と ago の結果が一致する: {text}");
        }
    }

    #[test]
    fn parse_interval_handles_time_format() {
        // 時刻形式と、その後に続く文字列を無視する DuckDB のクセを確認する
        let cases = [
            ("01:02:03", Interval::new(0, 0, 3_723_000_000)),
            ("1:2", Interval::new(0, 0, 3_720_000_000)),
            ("1:2:3", Interval::new(0, 0, 3_723_000_000)),
            ("1:2:3.5", Interval::new(0, 0, 3_723_500_000)),
            ("25:00:00", Interval::new(0, 0, 90_000_000_000)),
            ("-02:03:04", Interval::new(0, 0, -7_384_000_000)),
            ("1 day 02:03:04", Interval::new(0, 1, 7_384_000_000)),
            ("1 day 02:03", Interval::new(0, 1, 7_380_000_000)),
            ("1 day -02:03:04", Interval::new(0, 1, -7_384_000_000)),
            ("1 day 02:03:04.1234567", Interval::new(0, 1, 7_384_123_456)),
            ("1:2:3:4", Interval::new(0, 0, 3_723_000_000)),
            ("02:03:04 1 day", Interval::new(0, 0, 7_384_000_000)),
            (
                "1 day 02:03:04 5 seconds",
                Interval::new(0, 1, 7_384_000_000),
            ),
        ];
        for (text, expected) in cases {
            let value = parse_interval(text).expect("INTERVAL として解析できる");
            assert_eq!(value, expected, "時刻形式の結果が一致する: {text}");
        }
    }

    #[test]
    fn parse_interval_handles_bare_numbers_and_non_normalized_fields() {
        // 裸の数値は秒として扱い、フィールドを正規化しないことを確認する
        assert_eq!(
            parse_interval("1").expect("裸の数値を秒として解析できる"),
            Interval::new(0, 0, 1_000_000),
            "裸の 1 は 1 秒"
        );
        assert_eq!(
            parse_interval("1.5").expect("裸の小数を秒として解析できる"),
            Interval::new(0, 0, 1_500_000),
            "裸の 1.5 は 1.5 秒"
        );
        assert_eq!(
            parse_interval("1 day 24 hours").expect("重複した単位を解析できる"),
            Interval::new(0, 1, 86_400_000_000),
            "1 日と 24 時間は正規化されない"
        );
        assert_eq!(
            parse_interval("1 year 12 months").expect("重複した月を解析できる"),
            Interval::new(24, 0, 0),
            "1 年と 12 か月は 24 か月のまま"
        );
        assert_eq!(
            parse_interval("1 month 31 days").expect("月と日を解析できる"),
            Interval::new(1, 31, 0),
            "1 か月と 31 日は正規化されない"
        );
        assert_eq!(
            parse_interval("1 month -1 microsecond").expect("月と負のマイクロ秒を解析できる"),
            Interval::new(1, 0, -1),
            "月と負のマイクロ秒を保持する"
        );
        assert_eq!(
            parse_interval("1 year 2 months 3 days 4 hours 5 minutes 6 seconds")
                .expect("すべての単位を解析できる"),
            Interval::new(14, 3, (4 * 3_600 + 5 * 60 + 6) * 1_000_000),
            "すべての単位を足し合わせる"
        );
    }

    #[test]
    fn parse_interval_rejects_invalid_text() {
        // DuckDB が拒否する形式を拒否することを確認する
        for text in [
            "abc",
            "",
            " ",
            "P1D",
            "+1 day",
            "1 day, 2 hours",
            "1 day +02:03:04",
            "1 foo",
            "1 day foo",
            "1-2",
            "2024-01-01",
            "1 02:03:04",
            "1 day 02",
            "1:2.5",
            "1:60",
            "1:00:60",
            "1 day - 2 hours",
            "1 day 2 ago",
        ] {
            let error = parse_interval(text).expect_err("不正な形式として拒否する");
            assert_eq!(
                error,
                TimeError::InvalidFormat,
                "不正な形式を拒否する: {text}"
            );
        }
    }

    #[test]
    fn parse_interval_reports_overflow() {
        // フィールドやマイクロ秒のあふれを OutOfRange として返すことを確認する
        for text in [
            "2147483648 months",
            "2147483648 days",
            "9223372036854775807 seconds",
            "1 day 2147483647 days",
            "1 day 2147483647 days",
            "1000000000 years",
        ] {
            let error = parse_interval(text).expect_err("あふれとして拒否する");
            assert_eq!(
                error,
                TimeError::OutOfRange,
                "あふれを OutOfRange として返す: {text}"
            );
        }
    }

    #[test]
    fn interval_normalization_matches_duckdb() {
        // 1 か月を 30 日、1 日を 24 時間として正規化することを確認する
        assert_eq!(
            Interval::new(1, 0, 0).normalized(),
            Interval::new(0, 30, 0).normalized(),
            "1 か月と 30 日は正規化して等しい"
        );
        assert_eq!(
            Interval::new(12, 0, 0).normalized(),
            Interval::new(0, 360, 0).normalized(),
            "1 年と 360 日は正規化して等しい"
        );
        assert_eq!(
            Interval::new(0, 0, 25 * 3_600_000_000).normalized(),
            Interval::new(0, 1, 3_600_000_000).normalized(),
            "25 時間と 1 日 1 時間は正規化して等しい"
        );
        assert_eq!(
            Interval::new(1, -1, 0).normalized(),
            Interval::new(0, 29, 0).normalized(),
            "1 か月 -1 日と 29 日は正規化して等しい"
        );
        assert_eq!(
            Interval::new(-1, 30, 0).normalized(),
            (0, 0, 0),
            "-1 か月 30 日は正規化して 0 になる"
        );
        assert_eq!(
            Interval::new(0, 0, -1).normalized(),
            (-1, 29, 86_400_000_000 - 1),
            "-1 マイクロ秒は負の月と日へ借り入れる"
        );
        assert_eq!(
            Interval::new(0, -1, 25 * 3_600_000_000).normalized(),
            Interval::new(0, 0, 3_600_000_000).normalized(),
            "-1 日 25 時間は 1 時間に等しい"
        );
    }

    #[test]
    fn interval_normalized_comparison_matches_duckdb() {
        // 正規化比較とハッシュキーが DuckDB と同じ順序になることを確認する
        let month = Interval::new(1, 0, 0);
        let thirty_days = Interval::new(0, 30, 0);
        assert_eq!(
            month.cmp_normalized(&thirty_days),
            Ordering::Equal,
            "1 か月と 30 日は等しい"
        );
        assert_eq!(
            month.normalized_hash_key(),
            thirty_days.normalized_hash_key(),
            "等しい値のハッシュキーは同じ"
        );
        assert_eq!(
            month.cmp_normalized(&Interval::new(0, 29, 0)),
            Ordering::Greater,
            "1 か月は 29 日より大きい"
        );
        assert_eq!(
            month.cmp_normalized(&Interval::new(0, 31, 0)),
            Ordering::Less,
            "1 か月は 31 日より小さい"
        );
        assert_eq!(
            Interval::new(12, 0, 0).cmp_normalized(&Interval::new(0, 365, 0)),
            Ordering::Less,
            "1 年は 365 日より小さい"
        );
        assert_eq!(
            Interval::new(0, 1, 0).cmp_normalized(&Interval::new(0, 0, 25 * 3_600_000_000)),
            Ordering::Less,
            "1 日は 25 時間より小さい"
        );
    }

    #[test]
    fn interval_arithmetic_matches_duckdb() {
        // フィールド単位の加減算と、正規化しないことを確認する
        assert_eq!(
            Interval::new(1, 0, 0)
                .add(Interval::new(0, 30, 0))
                .expect("加算できる"),
            Interval::new(1, 30, 0),
            "1 か月と 30 日は正規化せずに足す"
        );
        assert_eq!(
            Interval::new(0, 0, 25 * 3_600_000_000)
                .add(Interval::new(0, 0, 25 * 3_600_000_000))
                .expect("加算できる"),
            Interval::new(0, 0, 50 * 3_600_000_000),
            "25 時間と 25 時間は 50 時間になる"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .sub(Interval::new(0, 0, 2 * 3_600_000_000))
                .expect("減算できる"),
            Interval::new(0, 1, -2 * 3_600_000_000),
            "1 日から 2 時間を引く"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .sub(Interval::new(0, 1, 0))
                .expect("減算できる"),
            Interval::new(0, 0, 0),
            "同じ値の差は 0"
        );
    }

    #[test]
    fn interval_arithmetic_reports_overflow() {
        // 加算、減算、符号反転のあふれを OutOfRange として返すことを確認する
        assert_eq!(
            Interval::new(i32::MAX, 0, 0)
                .add(Interval::new(1, 0, 0))
                .expect_err("月の加算であふれる"),
            TimeError::OutOfRange,
            "月の加算のあふれ"
        );
        assert_eq!(
            Interval::new(0, i32::MAX, 0)
                .add(Interval::new(0, 1, 0))
                .expect_err("日の加算であふれる"),
            TimeError::OutOfRange,
            "日の加算のあふれ"
        );
        assert_eq!(
            Interval::new(0, 0, i64::MAX)
                .add(Interval::new(0, 0, 1))
                .expect_err("マイクロ秒の加算であふれる"),
            TimeError::OutOfRange,
            "マイクロ秒の加算のあふれ"
        );
        assert_eq!(
            Interval::new(0, i32::MIN, 0)
                .sub(Interval::new(0, 1, 0))
                .expect_err("日の減算であふれる"),
            TimeError::OutOfRange,
            "日の減算のあふれ"
        );
        assert_eq!(
            Interval::new(i32::MIN, 0, 0)
                .neg()
                .expect_err("月の符号反転であふれる"),
            TimeError::OutOfRange,
            "月の符号反転のあふれ"
        );
        assert_eq!(
            Interval::new(0, 0, i64::MIN)
                .neg()
                .expect_err("マイクロ秒の符号反転であふれる"),
            TimeError::OutOfRange,
            "マイクロ秒の符号反転のあふれ"
        );
    }

    #[test]
    fn interval_integer_multiplication_matches_duckdb() {
        // 整数倍は係数を i32 に変換してフィールドごとに掛けることを確認する
        assert_eq!(
            Interval::new(0, 1, 0).mul_int(2).expect("整数倍できる"),
            Interval::new(0, 2, 0),
            "1 日の 2 倍は 2 日"
        );
        assert_eq!(
            Interval::new(1, 0, 0).mul_int(2).expect("整数倍できる"),
            Interval::new(2, 0, 0),
            "1 か月の 2 倍は 2 か月"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .mul_int(-2_147_483_648)
                .expect("i32 の最小値で整数倍できる"),
            Interval::new(0, i32::MIN, 0),
            "1 日を i32 の最小値倍すると日の最小値になる"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .mul_int(2_147_483_648)
                .expect_err("係数が i32 に収まらない"),
            TimeError::OutOfRange,
            "係数が i32 を超えると OutOfRange"
        );
        assert_eq!(
            Interval::new(0, -1, 0)
                .mul_int(-2_147_483_648)
                .expect_err("積が i32 であふれる"),
            TimeError::OutOfRange,
            "積が i32 を超えると OutOfRange"
        );
        assert_eq!(
            Interval::new(0, 0, i64::MAX)
                .mul_int(2)
                .expect_err("マイクロ秒の積が i64 であふれる"),
            TimeError::OutOfRange,
            "マイクロ秒の積のあふれ"
        );
    }

    #[test]
    fn interval_float_multiplication_matches_duckdb() {
        // 小数倍の繰り下げと、最近傍の偶数への丸めを確認する
        assert_eq!(
            Interval::new(0, 1, 0).mul_float(2.5).expect("小数倍できる"),
            Interval::new(0, 2, 12 * 3_600_000_000),
            "1 日の 2.5 倍は 2 日 12 時間"
        );
        assert_eq!(
            Interval::new(1, 0, 0).mul_float(0.5).expect("小数倍できる"),
            Interval::new(0, 15, 0),
            "1 か月の 0.5 倍は 15 日"
        );
        assert_eq!(
            Interval::new(1, 0, 0).mul_float(2.5).expect("小数倍できる"),
            Interval::new(2, 15, 0),
            "1 か月の 2.5 倍は 2 か月 15 日"
        );
        assert_eq!(
            Interval::new(12, 0, 0)
                .mul_float(0.1)
                .expect("小数倍できる"),
            Interval::new(1, 6, 0),
            "1 年の 0.1 倍は 1 か月 6 日"
        );
        assert_eq!(
            Interval::new(0, 0, 1).mul_float(1.5).expect("小数倍できる"),
            Interval::new(0, 0, 2),
            "1 マイクロ秒の 1.5 倍は 2 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 0, 1).mul_float(0.5).expect("小数倍できる"),
            Interval::new(0, 0, 0),
            "1 マイクロ秒の 0.5 倍は 0 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 0, 1).mul_float(2.5).expect("小数倍できる"),
            Interval::new(0, 0, 2),
            "1 マイクロ秒の 2.5 倍は 2 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 0, 1).mul_float(3.5).expect("小数倍できる"),
            Interval::new(0, 0, 4),
            "1 マイクロ秒の 3.5 倍は 4 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 0, 1)
                .mul_float(-1.5)
                .expect("小数倍できる"),
            Interval::new(0, 0, -2),
            "1 マイクロ秒の -1.5 倍は -2 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 0, 1)
                .mul_float(-2.5)
                .expect("小数倍できる"),
            Interval::new(0, 0, -2),
            "1 マイクロ秒の -2.5 倍は -2 マイクロ秒"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .mul_float(1e10)
                .expect_err("日の小数倍であふれる"),
            TimeError::OutOfRange,
            "日の小数倍のあふれ"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .mul_float(f64::NAN)
                .expect_err("NaN は拒否する"),
            TimeError::OutOfRange,
            "NaN の小数倍を拒否する"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .mul_float(f64::INFINITY)
                .expect_err("無限大は拒否する"),
            TimeError::OutOfRange,
            "無限大の小数倍を拒否する"
        );
    }

    #[test]
    fn interval_float_division_matches_duckdb() {
        // 除算が逆数倍で実装されていることと、0 除算の扱いを確認する
        assert_eq!(
            Interval::new(0, 1, 0).div_float(2.0).expect("除算できる"),
            Interval::new(0, 0, 12 * 3_600_000_000),
            "1 日の 2 除算は 12 時間"
        );
        assert_eq!(
            Interval::new(1, 0, 0).div_float(2.0).expect("除算できる"),
            Interval::new(0, 15, 0),
            "1 か月の 2 除算は 15 日"
        );
        assert_eq!(
            Interval::new(1, 0, 0).div_float(4.0).expect("除算できる"),
            Interval::new(0, 7, 12 * 3_600_000_000),
            "1 か月の 4 除算は 7 日 12 時間"
        );
        assert_eq!(
            Interval::new(1, 0, 0).div_float(7.0).expect("除算できる"),
            Interval::new(0, 4, 24_685_689_600),
            "1 か月の 7 除算は逆数倍の丸めを含む"
        );
        assert_eq!(
            Interval::new(0, 30, 0).div_float(7.0).expect("除算できる"),
            Interval::new(0, 4, 24_685_714_286),
            "30 日の 7 除算は 1 か月ではなく 30 日を割る"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .div_float(0.0)
                .expect_err("0 除算は拒否する"),
            TimeError::OutOfRange,
            "0 除算は OutOfRange"
        );
        assert_eq!(
            Interval::new(0, 1, 0)
                .div_float(1e-308)
                .expect_err("逆数のあふれを拒否する"),
            TimeError::OutOfRange,
            "逆数が無限大になる除算は OutOfRange"
        );
    }

    #[test]
    fn numeric_interval_from_number_matches_duckdb_truncation() {
        // SQL の数値構文は、秒とミリ秒以外の小数を切り捨てることを確認する
        let cases = [
            (1.5, IntervalUnit::Year, Interval::new(12, 0, 0)),
            (1.5, IntervalUnit::Quarter, Interval::new(3, 0, 0)),
            (1.5, IntervalUnit::Month, Interval::new(1, 0, 0)),
            (1.5, IntervalUnit::Week, Interval::new(0, 7, 0)),
            (1.5, IntervalUnit::Day, Interval::new(0, 1, 0)),
            (1.5, IntervalUnit::Hour, Interval::new(0, 0, 3_600_000_000)),
            (1.5, IntervalUnit::Minute, Interval::new(0, 0, 60_000_000)),
            (1.5, IntervalUnit::Second, Interval::new(0, 0, 1_500_000)),
            (1.5, IntervalUnit::Millisecond, Interval::new(0, 0, 1_500)),
            (1.5, IntervalUnit::Microsecond, Interval::new(0, 0, 1)),
            (
                -1.5,
                IntervalUnit::Hour,
                Interval::new(0, 0, -3_600_000_000),
            ),
            (-1.5, IntervalUnit::Second, Interval::new(0, 0, -1_500_000)),
            (1.5, IntervalUnit::Decade, Interval::new(120, 0, 0)),
            (1.5, IntervalUnit::Century, Interval::new(1_200, 0, 0)),
            (1.5, IntervalUnit::Millennium, Interval::new(12_000, 0, 0)),
        ];
        for (value, unit, expected) in cases {
            let result = interval_from_number(value, unit).expect("数値から INTERVAL を作れる");
            assert_eq!(
                result, expected,
                "数値構文の切り捨てが一致する: {value} {unit:?}"
            );
        }
        // i32 の境界では、切り捨てた結果が収まるかどうかで判定する。
        assert_eq!(
            interval_from_number(2_147_483_647.9, IntervalUnit::Day)
                .expect("切り捨てると i32 の最大値に収まる"),
            Interval::new(0, i32::MAX, 0),
            "2147483647.9 日は 2147483647 日になる"
        );
        assert_eq!(
            interval_from_number(-2_147_483_648.9, IntervalUnit::Day)
                .expect("切り捨てると i32 の最小値に収まる"),
            Interval::new(0, i32::MIN, 0),
            "-2147483648.9 日は -2147483648 日になる"
        );
        assert_eq!(
            interval_from_number(2_147_483_648.9, IntervalUnit::Day)
                .expect_err("切り捨てても i32 の最大値を超える"),
            TimeError::OutOfRange,
            "2147483648.9 日は OutOfRange"
        );
        assert_eq!(
            interval_from_number(-2_147_483_649.0, IntervalUnit::Day)
                .expect_err("切り捨てても i32 の最小値を下回る"),
            TimeError::OutOfRange,
            "-2147483649.0 日は OutOfRange"
        );
    }

    #[test]
    fn numeric_interval_from_number_rounds_seconds_with_ties_to_even() {
        // 秒とミリ秒は小数を保ち、ちょうど半分は偶数側へ丸めることを確認する
        let cases = [
            (0.0000005, IntervalUnit::Second, 0),
            (0.0000015, IntervalUnit::Second, 2),
            (0.0000025, IntervalUnit::Second, 2),
            (0.0000035, IntervalUnit::Second, 4),
            (-0.0000025, IntervalUnit::Second, -2),
            (-0.0000035, IntervalUnit::Second, -4),
            (1.0005, IntervalUnit::Millisecond, 1_000),
        ];
        for (value, unit, expected) in cases {
            let result = interval_from_number(value, unit).expect("数値から INTERVAL を作れる");
            assert_eq!(
                result,
                Interval::new(0, 0, expected),
                "最近傍の偶数への丸めが一致する: {value} {unit:?}"
            );
        }
    }

    #[test]
    fn numeric_interval_from_number_reports_overflow() {
        // 数値構文のあふれを OutOfRange として返すことを確認する
        let cases = [
            (2_147_483_648.0, IntervalUnit::Day),
            (1e9, IntervalUnit::Year),
            (1e10, IntervalUnit::Hour),
            (1e13, IntervalUnit::Second),
            (1e30, IntervalUnit::Day),
            (f64::NAN, IntervalUnit::Day),
            (f64::INFINITY, IntervalUnit::Second),
        ];
        for (value, unit) in cases {
            let error = interval_from_number(value, unit).expect_err("あふれとして拒否する");
            assert_eq!(
                error,
                TimeError::OutOfRange,
                "数値構文のあふれを OutOfRange として返す: {value} {unit:?}"
            );
        }
        assert_eq!(
            interval_from_number(2_147_483_648.0, IntervalUnit::Hour).expect("時は i64 で扱う"),
            Interval::new(0, 0, 2_147_483_648 * 3_600_000_000),
            "時は i32 に収まらなくても扱える"
        );
        assert_eq!(
            interval_from_number(100_000_000.0, IntervalUnit::Year)
                .expect("年は i32 の範囲で扱える"),
            Interval::new(1_200_000_000, 0, 0),
            "1 億年は 12 億か月として扱える"
        );
    }

    #[test]
    fn interval_unit_numeric_names_match_duckdb() {
        // SQL の数値構文の単位名はフル名と複数形だけを受け付けることを確認する
        let cases = [
            ("year", IntervalUnit::Year),
            ("YEARS", IntervalUnit::Year),
            ("quarter", IntervalUnit::Quarter),
            ("quarters", IntervalUnit::Quarter),
            ("month", IntervalUnit::Month),
            ("months", IntervalUnit::Month),
            ("week", IntervalUnit::Week),
            ("weeks", IntervalUnit::Week),
            ("day", IntervalUnit::Day),
            ("days", IntervalUnit::Day),
            ("hour", IntervalUnit::Hour),
            ("hours", IntervalUnit::Hour),
            ("minute", IntervalUnit::Minute),
            ("minutes", IntervalUnit::Minute),
            ("second", IntervalUnit::Second),
            ("seconds", IntervalUnit::Second),
            ("millisecond", IntervalUnit::Millisecond),
            ("milliseconds", IntervalUnit::Millisecond),
            ("microsecond", IntervalUnit::Microsecond),
            ("microseconds", IntervalUnit::Microsecond),
            ("decade", IntervalUnit::Decade),
            ("decades", IntervalUnit::Decade),
            ("century", IntervalUnit::Century),
            ("centuries", IntervalUnit::Century),
            ("millennium", IntervalUnit::Millennium),
            ("millennia", IntervalUnit::Millennium),
        ];
        for (name, expected) in cases {
            assert_eq!(
                IntervalUnit::from_numeric_name(name),
                Some(expected),
                "数値構文の単位名を解析できる: {name}"
            );
        }
        for name in ["yr", "wk", "qtr", "nanosecond", "microsec", "millisec"] {
            assert_eq!(
                IntervalUnit::from_numeric_name(name),
                None,
                "数値構文の短縮形は受け付けない: {name}"
            );
        }
    }
}

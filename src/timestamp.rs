//! 時刻の表記を、UTC の 1970-01-01T00:00:00 からのマイクロ秒へ変換する。
//!
//! 結果は `crate::parquet::schema::DataType::Timestamp` のカラムへそのまま追加できる。
//!
//! 浮動小数点数を経由せず、原文の文字列から直接変換する。`1764547200123.456` のような
//! 小数つきのミリ秒を浮動小数点数として解釈すると、マイクロ秒の桁が丸められるためである。
//!
//! マイクロ秒より細かい桁は、負の無限大の方向へ切り捨てる。つまり結果は、元の時刻を
//! 超えない最大のマイクロ秒である。1970 年より前の時刻 (負の値) でも同じ規則に従う。

/// 1 日の秒数。
const SECONDS_PER_DAY: i64 = 86_400;

/// 1 秒のマイクロ秒数。
const MICROS_PER_SECOND: i64 = 1_000_000;

/// マイクロ秒として保存する、秒より下の桁数。
const MICROS_DIGITS: usize = 6;

/// RFC 3339 の日時の文字列を、UTC の 1970-01-01T00:00:00 からのマイクロ秒にする。
///
/// 受け付けるのは `2026-12-01T09:00:00.123456+09:00` の形だけである。
///
/// - 日付と時刻の区切りは `T`、UTC を表す記号は `Z` である。どちらも小文字でもよい
/// - 秒より下の桁は省略できる。7 桁目以降は切り捨てる
/// - オフセットは `Z` または `+HH:MM` / `-HH:MM` であり、省略できない
/// - 年は 4 桁 (0000 から 9999) である
///
/// オフセットつきの時刻は UTC に直す。`-00:00` (オフセットが不明な UTC) は `Z` と同じに扱う。
///
/// 形式に合わない場合、存在しない日付や時刻の場合は `None` を返す。うるう秒 (`23:59:60`) も
/// `None` を返す。保存先の型がうるう秒を表現できないためである。
///
/// 根拠: RFC 3339 (Date and Time on the Internet: Timestamps) の 5.6 節
/// (Internet Date/Time Format)、5.7 節 (Restrictions)、4.3 節 (Unknown Local Offset
/// Convention)。この RFC が将来改訂された場合は見直す必要がある。
pub fn from_rfc3339(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();

    // full-date = date-fullyear "-" date-month "-" date-mday
    let year = number(bytes, 0, 4)?;
    literal(bytes, 4, b'-')?;
    let month = number(bytes, 5, 2)?;
    literal(bytes, 7, b'-')?;
    let day = number(bytes, 8, 2)?;

    // 5.6 節の注記のとおり、"T" と "Z" は小文字でもよい (ABNF の文字列は大文字と小文字を
    // 区別しない)。空白で区切る表記は文法に含まれないため受け付けない
    if !matches!(bytes.get(10)?, b'T' | b't') {
        return None;
    }

    // partial-time = time-hour ":" time-minute ":" time-second [time-secfrac]
    let hour = number(bytes, 11, 2)?;
    literal(bytes, 13, b':')?;
    let minute = number(bytes, 14, 2)?;
    literal(bytes, 16, b':')?;
    let second = number(bytes, 17, 2)?;
    let mut index = 19;

    // time-secfrac = "." 1*DIGIT
    let mut fraction_micros = 0;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while let Some(digit) = bytes.get(index).filter(|byte| byte.is_ascii_digit()) {
            // マイクロ秒より細かい桁は切り捨てる
            if index - start < MICROS_DIGITS {
                fraction_micros = fraction_micros * 10 + i64::from(digit - b'0');
            }
            index += 1;
        }
        let digits = index - start;
        if digits == 0 {
            return None;
        }
        // 6 桁に満たない場合は、マイクロ秒の桁に揃える
        for _ in digits..MICROS_DIGITS {
            fraction_micros *= 10;
        }
    }

    // time-offset = "Z" / time-numoffset
    // time-numoffset = ("+" / "-") time-hour ":" time-minute
    let offset_seconds = match *bytes.get(index)? {
        b'Z' | b'z' => {
            index += 1;
            0
        }
        sign @ (b'+' | b'-') => {
            let offset_hour = number(bytes, index + 1, 2)?;
            literal(bytes, index + 3, b':')?;
            let offset_minute = number(bytes, index + 4, 2)?;
            if offset_hour > 23 || offset_minute > 59 {
                return None;
            }
            index += 6;
            let seconds = offset_hour * 3600 + offset_minute * 60;
            if sign == b'+' { seconds } else { -seconds }
        }
        _ => return None,
    };
    if index != bytes.len() {
        return None;
    }

    // 5.7 節の範囲。秒の 60 (うるう秒) は受け付けない
    if !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month)).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }

    // 年が 4 桁であるため、秒数もマイクロ秒も 64 bit にあふれずに収まる
    let seconds =
        days_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second
            - offset_seconds;
    Some(seconds * MICROS_PER_SECOND + fraction_micros)
}

/// 1970-01-01T00:00:00 (UTC) からの秒数を表す 10 進数の文字列を、マイクロ秒にする。
///
/// `number` は JSON の数値の形 (`1764547200`、`1764547200.123456`、`1.7645472e9` など) で
/// なければならない。マイクロ秒より細かい桁は、負の無限大の方向へ切り捨てる。
///
/// 数値の形でない場合、結果が符号付き 64 bit に収まらない場合は `None` を返す。
///
/// 根拠: RFC 8259 (The JavaScript Object Notation (JSON) Data Interchange Format) の
/// 6 節 (Numbers)。この RFC が将来改訂された場合は見直す必要がある。
pub fn from_unix_seconds(number: &str) -> Option<i64> {
    from_decimal(number, 6)
}

/// 1970-01-01T00:00:00 (UTC) からのミリ秒数を表す 10 進数の文字列を、マイクロ秒にする。
///
/// 引数の形と結果の扱いは [`from_unix_seconds`] と同じである。
pub fn from_unix_millis(number: &str) -> Option<i64> {
    from_decimal(number, 3)
}

/// `start` から `len` バイトが ASCII の数字の並びであれば、その値を返す。
fn number(bytes: &[u8], start: usize, len: usize) -> Option<i64> {
    let digits = bytes.get(start..start.checked_add(len)?)?;
    let mut value = 0;
    for digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value * 10 + i64::from(digit - b'0');
    }
    Some(value)
}

/// `index` のバイトが `expected` であることを確かめる。
fn literal(bytes: &[u8], index: usize, expected: u8) -> Option<()> {
    (*bytes.get(index)? == expected).then_some(())
}

/// グレゴリオ暦のうるう年かどうかを返す。
fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// グレゴリオ暦の月の日数を返す。`month` は 1 から 12 でなければならない。
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 31,
    }
}

/// グレゴリオ暦の日付を、1970-01-01 からの日数にする。
///
/// 3 月を年の始まりとして数えることで、うるう日を年の最後に置いて扱う。
///
/// 根拠: Howard Hinnant "chrono-Compatible Low-Level Date Algorithms" の `days_from_civil`。
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    // 1 月と 2 月は、前の年の 11 番目と 12 番目の月として扱う
    let shifted_year = if month <= 2 { year - 1 } else { year };
    // 400 年を 1 周期として数える。年 0 の 1 月と 2 月では負になるため、切り捨ての除算を使う
    let era = shifted_year.div_euclid(400);
    let year_of_era = shifted_year.rem_euclid(400);
    let shifted_month = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    // 719468 は、0000-03-01 から 1970-01-01 までの日数である
    era * 146_097 + day_of_era - 719_468
}

/// 10 進数の文字列が表す値に 10 の `scale` 乗を掛け、整数へ切り捨てた結果を返す。
///
/// 文字列を数字の並びとして扱い、小数点の位置をずらすだけで求める。桁数の多い値や
/// 指数の大きな値でも、途中で精度を失わない。
fn from_decimal(text: &str, scale: i128) -> Option<i64> {
    let bytes = text.as_bytes();
    let mut index = 0;

    // number = [ minus ] int [ frac ] [ exp ]
    let negative = bytes.first() == Some(&b'-');
    if negative {
        index += 1;
    }

    // int = zero / ( digit1-9 *DIGIT )
    let integer_start = index;
    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
    }
    let integer_digits = &bytes[integer_start..index];
    match integer_digits {
        [] => return None,
        [b'0', _, ..] => return None,
        _ => {}
    }

    // frac = decimal-point 1*DIGIT
    let mut fraction_digits: &[u8] = &[];
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        fraction_digits = &bytes[start..index];
        if fraction_digits.is_empty() {
            return None;
        }
    }

    // exp = e [ minus / plus ] 1*DIGIT
    let mut exponent: i128 = 0;
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        let exponent_negative = match bytes.get(index) {
            Some(b'-') => {
                index += 1;
                true
            }
            Some(b'+') => {
                index += 1;
                false
            }
            _ => false,
        };
        let start = index;
        while let Some(digit) = bytes.get(index).filter(|byte| byte.is_ascii_digit()) {
            // 桁数の多い指数であふれないよう、上限で頭打ちにする。頭打ちになるほど大きな
            // 指数では、結果は 0 か範囲外のどちらかであり、指数の正確な値には依存しない
            exponent = exponent
                .saturating_mul(10)
                .saturating_add(i128::from(digit - b'0'));
            index += 1;
        }
        if index == start {
            return None;
        }
        if exponent_negative {
            exponent = -exponent;
        }
    }
    if index != bytes.len() {
        return None;
    }

    // 整数部と小数部の数字を続けて並べたときに、先頭から何桁が結果の整数部になるか。
    // 文字列の長さは符号付き 64 bit に収まるため、128 bit の加算はあふれない
    let digit_count = integer_digits.len() + fraction_digits.len();
    let point = (integer_digits.len() as i128)
        .saturating_add(exponent)
        .saturating_add(scale);

    let mut magnitude: u64 = 0;
    // 切り捨てる桁に 0 以外があるかどうか
    let mut truncated = false;
    for (position, digit) in integer_digits.iter().chain(fraction_digits).enumerate() {
        let digit = digit - b'0';
        if (position as i128) < point {
            magnitude = magnitude.checked_mul(10)?.checked_add(u64::from(digit))?;
        } else if digit != 0 {
            truncated = true;
        }
    }
    // 数字の並びより右に小数点がある場合は、足りない桁を 0 で埋める。値が 0 でなければ
    // 20 回以内にあふれるため、指数がどれだけ大きくても繰り返しは長くならない
    if magnitude != 0 {
        let mut missing = point - digit_count as i128;
        while missing > 0 {
            magnitude = magnitude.checked_mul(10)?;
            missing -= 1;
        }
    }

    // 負の値で切り捨てた桁がある場合は、負の無限大の方向へ 1 つ進める
    let value = if negative {
        -i128::from(magnitude) - i128::from(truncated)
    } else {
        i128::from(magnitude)
    };
    i64::try_from(value).ok()
}

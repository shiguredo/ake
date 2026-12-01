//! `ake` の `timestamp` モジュールの Property-Based Testing。
//!
//! 時刻の表記を生成し、変換の結果を、別の方法で求めた値と突き合わせる。
//! 日数は暦を 1 年ずつ数えて求め、10 進数は 128 bit 整数の乗除算で求める。

use std::cell::Cell as Counter;
use std::fmt::Write as _;

use ake::timestamp;

/// グレゴリオ暦のうるう年かどうかを返す。
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// 月ごとの日数を返す。
fn month_lengths(year: i64) -> [i64; 12] {
    let february = if is_leap_year(year) { 29 } else { 28 };
    [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
}

/// 1970-01-01 からの日数を、暦を 1 年ずつ、1 か月ずつ数えて求める。
///
/// 変換の実装は 400 年周期の式で日数を求める。それとは別の方法で求めるためのものである。
fn reference_days(year: i64, month: i64, day: i64) -> i64 {
    let year_length = |year: i64| if is_leap_year(year) { 366 } else { 365 };
    let mut days: i64 = if year >= 1970 {
        (1970..year).map(year_length).sum()
    } else {
        -(year..1970).map(year_length).sum::<i64>()
    };
    days += month_lengths(year)[..(month - 1) as usize]
        .iter()
        .sum::<i64>();
    days + day - 1
}

/// RFC 3339 の文字列を変換すると、暦を数えて求めた時刻と一致する。
///
/// - 年は 0000 から 9999 まで、日は月とうるう年に応じた範囲の全体
/// - 秒より下の桁は 0 桁から 12 桁まで。7 桁目以降は切り捨てられる
/// - オフセットは UTC と、正負の時差。時差の分だけ UTC に直される
/// - 区切りの `T` と UTC の `Z` は、大文字でも小文字でもよい
#[test]
fn prop_rfc3339_matches_calendar_counting() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let leap_days = Counter::new(0usize);
    let before_epoch = Counter::new(0usize);
    let truncated = Counter::new(0usize);
    let offsets = Counter::new(0usize);

    runner.run(512, |ctx| {
        // うるう年の 2 月 29 日は、年・月・日を別々に選ぶと 1 ケースあたり 1/130 程度でしか
        // 現れない。512 ケースで一度も現れないシードが 2% ほどあるため、1/16 の割合で直接選ぶ。
        // 見逃しは (15/16)^512 ≈ 4e-15
        let (year, month, day) = if noprop::sample_weighted_index(ctx, &[1, 15]) == 0 {
            // 4 で割り切れる年と、400 で割り切れる年
            let year = noprop::sample_choice(ctx, &[0i64, 4, 1968, 1972, 2000, 2024, 9996]);
            (year, 2, 29)
        } else {
            let year = i64::from(noprop::sample_with_boundaries(
                ctx,
                // 年の両端、基準の年の前後、うるう年の規則の境目
                &[0, 9999, 1969, 1970, 1900, 2000, 2024, 2100],
                noprop::Ratio::one_nth(3),
                |ctx| noprop::sample_u16_in(ctx, 0..=9999),
            ));
            let month = i64::from(noprop::sample_with_boundaries(
                ctx,
                &[1, 2, 3, 12],
                noprop::Ratio::one_nth(3),
                |ctx| noprop::sample_u8_in(ctx, 1..=12),
            ));
            let last_day = month_lengths(year)[(month - 1) as usize];
            let day = i64::from(noprop::sample_with_boundaries(
                ctx,
                &[1, last_day as u8],
                noprop::Ratio::one_nth(3),
                |ctx| noprop::sample_u8_in(ctx, 1..=last_day as u8),
            ));
            (year, month, day)
        };
        let hour = i64::from(noprop::sample_u8_in(ctx, 0..=23));
        let minute = i64::from(noprop::sample_u8_in(ctx, 0..=59));
        let second = i64::from(noprop::sample_u8_in(ctx, 0..=59));

        let mut text = format!("{year:04}-{month:02}-{day:02}");
        text.push(noprop::sample_choice(ctx, &['T', 't']));
        write!(text, "{hour:02}:{minute:02}:{second:02}").expect("String への書き込みは失敗しない");

        // 秒より下の桁。7 桁目以降は切り捨てられるため、期待値には先頭の 6 桁だけを使う
        let fraction_len = noprop::sample_usize_in(ctx, 0..=12);
        let mut fraction_micros = 0i64;
        if fraction_len > 0 {
            text.push('.');
            for position in 0..fraction_len {
                let digit = noprop::sample_u8_in(ctx, 0..=9);
                text.push(char::from(b'0' + digit));
                if position < 6 {
                    fraction_micros = fraction_micros * 10 + i64::from(digit);
                } else if digit != 0 {
                    truncated.set(truncated.get() + 1);
                }
            }
            for _ in fraction_len..6 {
                fraction_micros *= 10;
            }
        }

        let offset_seconds = match noprop::sample_weighted_index(ctx, &[2, 1, 4]) {
            0 => {
                text.push('Z');
                0
            }
            1 => {
                text.push('z');
                0
            }
            _ => {
                let offset_hour = i64::from(noprop::sample_u8_in(ctx, 0..=23));
                let offset_minute = i64::from(noprop::sample_u8_in(ctx, 0..=59));
                let positive = noprop::sample_bool(ctx);
                let sign = if positive { '+' } else { '-' };
                write!(text, "{sign}{offset_hour:02}:{offset_minute:02}")
                    .expect("String への書き込みは失敗しない");
                offsets.set(offsets.get() + 1);
                let seconds = offset_hour * 3600 + offset_minute * 60;
                if positive { seconds } else { -seconds }
            }
        };

        // 時差が正の地域の時刻は、UTC ではその分だけ前の時刻である
        let seconds =
            reference_days(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
                - offset_seconds;
        let expected = seconds * 1_000_000 + fraction_micros;
        assert_eq!(
            timestamp::from_rfc3339(&text),
            Some(expected),
            "入力: {text}"
        );

        if month == 2 && day == 29 {
            leap_days.set(leap_days.get() + 1);
        }
        if expected < 0 {
            before_epoch.set(before_epoch.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        ("うるう年の 2 月 29 日", &leap_days),
        ("1970 年より前の時刻", &before_epoch),
        ("切り捨てのある秒より下の桁", &truncated),
        ("UTC 以外のオフセット", &offsets),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 10 進数の文字列が表す値に 10 の `scale` 乗を掛け、負の無限大の方向へ切り捨てた値を、
/// 128 bit 整数の乗除算で求める。
///
/// 値は `(-1)^negative * mantissa * 10^exponent` である。結果が符号付き 64 bit に
/// 収まらない場合は `None` を返す。
fn reference_floor(negative: bool, mantissa: u128, exponent: i32, scale: i32) -> Option<i64> {
    let shift = exponent + scale;
    let (magnitude, truncated) = if shift >= 0 {
        if mantissa == 0 {
            (0, false)
        } else {
            // 128 bit に収まらない値は、64 bit にも収まらない
            let power = 10u128.checked_pow(shift as u32)?;
            (mantissa.checked_mul(power)?, false)
        }
    } else {
        match 10u128.checked_pow(shift.unsigned_abs()) {
            Some(power) => (mantissa / power, !mantissa.is_multiple_of(power)),
            // 128 bit に収まらない数で割ると、商は 0 になる
            None => (0, mantissa != 0),
        }
    };
    let magnitude = i128::try_from(magnitude).ok()?;
    let value = if negative {
        -magnitude - i128::from(truncated)
    } else {
        magnitude
    };
    i64::try_from(value).ok()
}

/// 秒またはミリ秒を表す 10 進数の文字列を変換すると、整数の乗除算で求めた値と一致する。
///
/// - 整数部は 1 桁から 20 桁、小数部は 0 桁から 12 桁
/// - 指数は省略するか、`e` / `E` と符号 (省略・`+`・`-`) を付けて書く
/// - マイクロ秒より細かい桁は、負の値でも負の無限大の方向へ切り捨てられる
/// - 符号付き 64 bit のマイクロ秒に収まらない値は拒否される
#[test]
fn prop_decimal_matches_integer_arithmetic() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let negative_truncated = Counter::new(0usize);
    let out_of_range = Counter::new(0usize);
    let exponents = Counter::new(0usize);
    let in_range = Counter::new(0usize);

    runner.run(1024, |ctx| {
        let negative = noprop::sample_bool(ctx);
        let mut text = String::new();
        if negative {
            text.push('-');
        }

        // 整数部。先頭のゼロは書けないため、2 桁以上の場合は先頭を 1 から 9 にする
        let integer_len = noprop::sample_usize_in(ctx, 1..=20);
        let mut mantissa: u128 = 0;
        for position in 0..integer_len {
            let lowest = u8::from(position == 0 && integer_len > 1);
            let digit = noprop::sample_u8_in(ctx, lowest..=9);
            text.push(char::from(b'0' + digit));
            mantissa = mantissa * 10 + u128::from(digit);
        }
        // 小数部。ゼロだけの並びも、末尾がゼロの並びも含む
        let fraction_len = noprop::sample_usize_in(ctx, 0..=12);
        if fraction_len > 0 {
            text.push('.');
            for _ in 0..fraction_len {
                let digit = noprop::sample_weighted_index(ctx, &[4, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
                text.push(char::from(b'0' + digit as u8));
                mantissa = mantissa * 10 + digit as u128;
            }
        }
        // 指数
        let mut exponent = 0i32;
        if noprop::sample_bool(ctx) {
            exponent = i32::from(noprop::sample_i8_in(ctx, -30..=30));
            text.push(noprop::sample_choice(ctx, &['e', 'E']));
            if exponent < 0 {
                text.push('-');
            } else if noprop::sample_bool(ctx) {
                text.push('+');
            }
            // 指数の先頭のゼロは許される
            if noprop::sample_bool(ctx) {
                text.push('0');
            }
            write!(text, "{}", exponent.unsigned_abs()).expect("String への書き込みは失敗しない");
            exponents.set(exponents.get() + 1);
        }

        let value_exponent = exponent - fraction_len as i32;
        let seconds = reference_floor(negative, mantissa, value_exponent, 6);
        let millis = reference_floor(negative, mantissa, value_exponent, 3);
        assert_eq!(timestamp::from_unix_seconds(&text), seconds, "秒: {text}");
        assert_eq!(timestamp::from_unix_millis(&text), millis, "ミリ秒: {text}");

        if seconds.is_none() {
            out_of_range.set(out_of_range.get() + 1);
        } else {
            in_range.set(in_range.get() + 1);
        }
        // 切り捨てによって、負の無限大の方向へ 1 つ進んだ場合
        let toward_zero = reference_floor(false, mantissa, value_exponent, 6);
        if negative && seconds.is_some() && seconds != toward_zero.map(|value| -value) {
            negative_truncated.set(negative_truncated.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        ("切り捨てのある負の値", &negative_truncated),
        ("範囲を超える値", &out_of_range),
        ("範囲に収まる値", &in_range),
        ("指数つきの表記", &exponents),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

//! 固定小数点の値。
//!
//! DuckDB と同じく、i128 の非スケール値と桁数、スケールを持つ。
//! 加減算・乗算・剰余は、結果型の桁数とスケールに合わせてここで計算する。

use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};

/// 固定小数点の値。
#[derive(Debug, Clone, Copy)]
pub struct Decimal {
    /// スケールを掛けた整数値。
    value: i128,
    /// 全体の桁数。
    precision: u8,
    /// 小数部の桁数。
    scale: u8,
}

/// 固定小数点の値を作るときのエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalError {
    /// 文字列が小数として解釈できない。
    InvalidFormat,
    /// 桁数が範囲外。
    PrecisionOutOfRange,
    /// スケールが範囲外。
    ScaleOutOfRange,
    /// 値が桁数に収まらない。
    ValueOutOfRange,
    /// 0 で割った。
    DivisionByZero,
}

impl Decimal {
    /// 扱える最大の桁数。
    pub const MAX_PRECISION: u8 = 38;

    /// 値と桁数とスケールから作る。
    ///
    /// 桁数は 1 から 38 まで、スケールは桁数以下でなければならない。値が桁数に
    /// 収まらない場合はエラーを返す。
    pub fn new(value: i128, precision: u8, scale: u8) -> Result<Self, DecimalError> {
        if precision == 0 || precision > Self::MAX_PRECISION {
            return Err(DecimalError::PrecisionOutOfRange);
        }
        if scale > precision {
            return Err(DecimalError::ScaleOutOfRange);
        }
        if decimal_digits(value) > usize::from(precision) {
            return Err(DecimalError::ValueOutOfRange);
        }
        Ok(Self {
            value,
            precision,
            scale,
        })
    }

    /// 小数の文字列から作る。
    ///
    /// 指数表記と小数点のない整数は受け付けない。指数表記は DOUBLE、整数は
    /// 整数リテラルとして扱う。
    pub fn from_text(text: &str) -> Result<Self, DecimalError> {
        let bytes = text.as_bytes();
        let mut index = 0usize;
        let negative = match bytes.first() {
            Some(b'-') => {
                index = 1;
                true
            }
            Some(b'+') => {
                index = 1;
                false
            }
            _ => false,
        };
        let start = index;
        let mut digits = 0usize;
        let mut scale = 0u8;
        let mut seen_point = false;
        let mut value = 0i128;
        while index < bytes.len() {
            match bytes[index] {
                b'0'..=b'9' => {
                    let digit = i128::from(bytes[index] - b'0');
                    value = value.checked_mul(10).ok_or(DecimalError::ValueOutOfRange)?;
                    value = value
                        .checked_add(digit)
                        .ok_or(DecimalError::ValueOutOfRange)?;
                    digits += 1;
                    if seen_point {
                        scale = scale.checked_add(1).ok_or(DecimalError::ScaleOutOfRange)?;
                    }
                }
                b'.' => {
                    if seen_point {
                        return Err(DecimalError::InvalidFormat);
                    }
                    seen_point = true;
                }
                _ => return Err(DecimalError::InvalidFormat),
            }
            index += 1;
        }
        if !seen_point || digits == 0 || index == start {
            return Err(DecimalError::InvalidFormat);
        }
        let precision = u8::try_from(digits).map_err(|_| DecimalError::PrecisionOutOfRange)?;
        if precision > Self::MAX_PRECISION {
            return Err(DecimalError::PrecisionOutOfRange);
        }
        if negative {
            value = value.checked_neg().ok_or(DecimalError::ValueOutOfRange)?;
        }
        Self::new(value, precision, scale)
    }

    /// スケールを掛けた整数値を返す。
    pub fn value(self) -> i128 {
        self.value
    }

    /// 桁数を返す。
    pub fn precision(self) -> u8 {
        self.precision
    }

    /// 小数部の桁数を返す。
    pub fn scale(self) -> u8 {
        self.scale
    }

    /// f64 に変換する。
    pub fn to_f64(self) -> f64 {
        let mut divisor = 1.0f64;
        for _ in 0..self.scale {
            divisor *= 10.0;
        }
        self.value as f64 / divisor
    }

    /// f32 に変換する。
    pub fn to_f32(self) -> f32 {
        self.to_f64() as f32
    }

    /// 加算する。
    ///
    /// 結果のスケールは 2 つのスケールの大きい方になる。桁数は呼び出し側が
    /// 型規則で決めた値を渡す。値が結果の桁数に収まらない場合はエラーにする。
    pub fn add(self, other: Self, precision: u8) -> Result<Self, DecimalError> {
        let scale = self.scale.max(other.scale);
        let left = self.aligned_value(scale)?;
        let right = other.aligned_value(scale)?;
        let value = left
            .checked_add(right)
            .ok_or(DecimalError::ValueOutOfRange)?;
        Self::new(value, precision, scale)
    }

    /// 減算する。
    ///
    /// 結果のスケールは 2 つのスケールの大きい方になる。桁数は呼び出し側が
    /// 型規則で決めた値を渡す。値が結果の桁数に収まらない場合はエラーにする。
    pub fn sub(self, other: Self, precision: u8) -> Result<Self, DecimalError> {
        let scale = self.scale.max(other.scale);
        let left = self.aligned_value(scale)?;
        let right = other.aligned_value(scale)?;
        let value = left
            .checked_sub(right)
            .ok_or(DecimalError::ValueOutOfRange)?;
        Self::new(value, precision, scale)
    }

    /// 乗算する。
    ///
    /// 結果のスケールは 2 つのスケールの和になる。桁数は呼び出し側が型規則で
    /// 決めた値を渡す。スケールの和が 38 を超える場合や、値が結果の桁数に
    /// 収まらない場合はエラーにする。
    pub fn mul(self, other: Self, precision: u8) -> Result<Self, DecimalError> {
        let scale = self
            .scale
            .checked_add(other.scale)
            .ok_or(DecimalError::ScaleOutOfRange)?;
        let value = self
            .value
            .checked_mul(other.value)
            .ok_or(DecimalError::ValueOutOfRange)?;
        Self::new(value, precision, scale)
    }

    /// 剰余を計算する。
    ///
    /// 結果のスケールは 2 つのスケールの大きい方になる。桁数は呼び出し側が
    /// 型規則で決めた値を渡す。除数が 0 の場合は `DivisionByZero` を返す。
    pub fn rem(self, other: Self, precision: u8) -> Result<Self, DecimalError> {
        let scale = self.scale.max(other.scale);
        let left = self.aligned_value(scale)?;
        let right = other.aligned_value(scale)?;
        if right == 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let value = left
            .checked_rem(right)
            .ok_or(DecimalError::ValueOutOfRange)?;
        Self::new(value, precision, scale)
    }

    /// 指定したスケールへそろえた非スケール値を返す。
    ///
    /// スケールを狭めることはできない。10 の累乗が i128 に収まらず、かつ値が
    /// 0 でない場合は、結果が桁あふれになるためエラーにする。
    fn aligned_value(self, scale: u8) -> Result<i128, DecimalError> {
        if scale < self.scale {
            return Err(DecimalError::ScaleOutOfRange);
        }
        if self.value == 0 {
            return Ok(0);
        }
        let factor = i128::try_from(power_of_ten(scale - self.scale))
            .map_err(|_| DecimalError::ValueOutOfRange)?;
        self.value
            .checked_mul(factor)
            .ok_or(DecimalError::ValueOutOfRange)
    }

    /// 数値として比較する。
    ///
    /// スケールが違っても同じ数値なら等しいとみなす。整数部と小数部を分けて
    /// 比較するため、桁数が大きくてもオーバーフローしない。
    pub fn cmp_exact(self, other: Self) -> Ordering {
        let left_negative = self.value < 0;
        let right_negative = other.value < 0;
        if left_negative != right_negative {
            return if left_negative {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let left = self.value.unsigned_abs();
        let right = other.value.unsigned_abs();
        let ordering = compare_magnitude(left, self.scale, right, other.scale);
        if left_negative {
            ordering.reverse()
        } else {
            ordering
        }
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_exact(*other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_exact(*other)
    }
}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // スケールの違いを無視するため、末尾の 0 を落としてからハッシュする
        let mut value = self.value;
        let mut scale = self.scale;
        while scale > 0 && value % 10 == 0 {
            value /= 10;
            scale -= 1;
        }
        value.hash(state);
        scale.hash(state);
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 符号、整数部、小数部をスケールに合わせて表示する
        let negative = self.value < 0;
        let magnitude = self.value.unsigned_abs();
        let divisor = power_of_ten(self.scale);
        let integer = magnitude / divisor;
        let fraction = magnitude % divisor;
        if negative {
            f.write_str("-")?;
        }
        write!(f, "{integer}")?;
        if self.scale > 0 {
            f.write_str(".")?;
            let digits = usize::from(self.scale);
            let mut buffer = [b'0'; 38];
            let mut value = fraction;
            let mut index = digits;
            while index > 0 {
                index -= 1;
                buffer[index] = b'0' + (value % 10) as u8;
                value /= 10;
            }
            let text = core::str::from_utf8(&buffer[..digits]).map_err(|_| fmt::Error)?;
            f.write_str(text)?;
        }
        Ok(())
    }
}

impl fmt::Display for DecimalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => f.write_str("invalid decimal literal"),
            Self::PrecisionOutOfRange => f.write_str("decimal precision is out of range"),
            Self::ScaleOutOfRange => f.write_str("decimal scale is out of range"),
            Self::ValueOutOfRange => f.write_str("decimal value is out of range"),
            Self::DivisionByZero => f.write_str("decimal division by zero"),
        }
    }
}

impl core::error::Error for DecimalError {}

/// 10 の累乗を返す。
///
/// スケールは 38 以下なので、u128 に収まる。
fn power_of_ten(scale: u8) -> u128 {
    let mut value = 1u128;
    for _ in 0..scale {
        value *= 10;
    }
    value
}

/// 正の非スケール値を数値として比較する。
fn compare_magnitude(left: u128, left_scale: u8, right: u128, right_scale: u8) -> Ordering {
    let left_divisor = power_of_ten(left_scale);
    let right_divisor = power_of_ten(right_scale);
    let left_integer = left / left_divisor;
    let right_integer = right / right_divisor;
    match left_integer.cmp(&right_integer) {
        Ordering::Equal => {}
        ordering => return ordering,
    }
    let max_scale = left_scale.max(right_scale);
    let left_fraction = left % left_divisor;
    let right_fraction = right % right_divisor;
    let left_aligned = left_fraction * power_of_ten(max_scale - left_scale);
    let right_aligned = right_fraction * power_of_ten(max_scale - right_scale);
    left_aligned.cmp(&right_aligned)
}

/// 値の十進の桁数を返す。0 は 1 桁とする。
fn decimal_digits(value: i128) -> usize {
    let mut value = value.unsigned_abs();
    if value == 0 {
        return 1;
    }
    let mut digits = 0usize;
    while value > 0 {
        value /= 10;
        digits += 1;
    }
    digits
}

#[cfg(test)]
mod tests {
    use alloc::string::ToString;
    use core::cmp::Ordering;
    use core::hash::Hasher;

    use super::{Decimal, DecimalError};

    #[test]
    fn decimal_from_text_matches_duckdb_literal_types() {
        // 小数リテラルの桁数とスケールは DuckDB に合わせる
        let cases = [
            ("0.1", 1, 2, 1),
            ("1.23", 123, 3, 2),
            ("123.456", 123456, 6, 3),
            ("7.50", 750, 3, 2),
            ("-0.5", -5, 2, 1),
            (".5", 5, 1, 1),
            ("1.", 1, 1, 0),
        ];
        for (text, value, precision, scale) in cases {
            let decimal = Decimal::from_text(text).expect("小数として解釈できる");
            assert_eq!(decimal.value(), value, "非スケール値が一致する: {text}");
            assert_eq!(decimal.precision(), precision, "桁数が一致する: {text}");
            assert_eq!(decimal.scale(), scale, "スケールが一致する: {text}");
        }
    }

    #[test]
    fn decimal_from_text_rejects_non_decimal_forms() {
        // 指数表記、整数、不正な形は受け付けない
        for text in ["1e3", "1", "1.2.3", ".", "", "abc", "1.2x"] {
            let error = Decimal::from_text(text).expect_err("小数として解釈できない");
            assert_eq!(
                error,
                DecimalError::InvalidFormat,
                "不正な形を拒否する: {text}"
            );
        }
    }

    #[test]
    fn decimal_new_validates_precision_and_scale() {
        // 桁数とスケールの範囲を検証する
        assert_eq!(
            Decimal::new(1, 0, 0).expect_err("桁数 0 は不正"),
            DecimalError::PrecisionOutOfRange,
            "桁数 0 を拒否する"
        );
        assert_eq!(
            Decimal::new(1, 39, 0).expect_err("桁数 39 は不正"),
            DecimalError::PrecisionOutOfRange,
            "桁数 39 を拒否する"
        );
        assert_eq!(
            Decimal::new(1, 1, 2).expect_err("スケールが桁数を超える"),
            DecimalError::ScaleOutOfRange,
            "スケールが桁数を超えるものを拒否する"
        );
        assert_eq!(
            Decimal::new(100, 2, 0).expect_err("値が桁数に収まらない"),
            DecimalError::ValueOutOfRange,
            "値が桁数に収まらないものを拒否する"
        );
    }

    #[test]
    fn decimal_comparison_ignores_scale_and_handles_signs() {
        // スケールが違っても数値として比較する
        let half = Decimal::from_text("0.5").expect("小数として解釈できる");
        let half_long = Decimal::from_text("0.50").expect("小数として解釈できる");
        assert_eq!(
            half.cmp(&half_long),
            Ordering::Equal,
            "0.5 と 0.50 は等しい"
        );
        assert_eq!(
            Decimal::from_text("1.05")
                .expect("小数として解釈できる")
                .cmp(&Decimal::from_text("1.5").expect("小数として解釈できる")),
            Ordering::Less,
            "1.05 は 1.5 より小さい"
        );
        assert_eq!(
            Decimal::from_text("-2.0")
                .expect("小数として解釈できる")
                .cmp(&Decimal::from_text("-1.5").expect("小数として解釈できる")),
            Ordering::Less,
            "-2.0 は -1.5 より小さい"
        );
        assert_eq!(
            Decimal::from_text("-0.5")
                .expect("小数として解釈できる")
                .cmp(&Decimal::from_text("0.0").expect("小数として解釈できる")),
            Ordering::Less,
            "-0.5 は 0.0 より小さい"
        );
        assert_eq!(
            Decimal::from_text("10.0")
                .expect("小数として解釈できる")
                .cmp(&Decimal::from_text("9.99").expect("小数として解釈できる")),
            Ordering::Greater,
            "10.0 は 9.99 より大きい"
        );
    }

    #[test]
    fn decimal_converts_to_float() {
        // f64 と f32 に変換できる
        let decimal = Decimal::from_text("1.25").expect("小数として解釈できる");
        assert_eq!(decimal.to_f64(), 1.25, "f64 に変換できる");
        assert_eq!(decimal.to_f32(), 1.25f32, "f32 に変換できる");
    }

    #[test]
    fn decimal_display_preserves_scale() {
        // 表示ではスケールの桁数を保つ
        assert_eq!(
            Decimal::from_text("1.50")
                .expect("小数として解釈できる")
                .to_string(),
            "1.50",
            "末尾の 0 を保って表示する"
        );
        assert_eq!(
            Decimal::from_text("-0.05")
                .expect("小数として解釈できる")
                .to_string(),
            "-0.05",
            "負の小数を表示する"
        );
    }

    #[test]
    fn decimal_hash_matches_numeric_equality() {
        // 数値として等しい DECIMAL は同じハッシュになる
        let half = Decimal::from_text("0.5").expect("小数として解釈できる");
        let half_long = Decimal::from_text("0.50").expect("小数として解釈できる");
        assert_eq!(half, half_long, "0.5 と 0.50 は等しい");
        assert_eq!(
            test_hash(half),
            test_hash(half_long),
            "等しい値は同じハッシュ"
        );
        let zero = Decimal::from_text("0.0").expect("小数として解釈できる");
        let zero_long = Decimal::from_text("0.00").expect("小数として解釈できる");
        assert_eq!(zero, zero_long, "0.0 と 0.00 は等しい");
        assert_eq!(
            test_hash(zero),
            test_hash(zero_long),
            "等しい値は同じハッシュ"
        );
    }

    #[test]
    fn decimal_add_and_sub_align_scales() {
        // 加算と減算はスケールの大きい方へそろえる
        let left = Decimal::from_text("1.50").expect("小数として解釈できる");
        let right = Decimal::from_text("2.5").expect("小数として解釈できる");
        let sum = left.add(right, 4).expect("加算できる");
        assert_eq!(sum.to_string(), "4.00", "1.50 + 2.5 は 4.00");
        assert_eq!(sum.precision(), 4, "結果の桁数は呼び出し側が決める");
        assert_eq!(sum.scale(), 2, "結果のスケールは大きい方になる");
        let difference = left.sub(right, 4).expect("減算できる");
        assert_eq!(difference.to_string(), "-1.00", "1.50 - 2.5 は -1.00");
    }

    #[test]
    fn decimal_mul_adds_scales() {
        // 乗算はスケールを足し合わせる
        let left = Decimal::from_text("1.5").expect("小数として解釈できる");
        let right = Decimal::from_text("2.5").expect("小数として解釈できる");
        let product = left.mul(right, 4).expect("乗算できる");
        assert_eq!(product.to_string(), "3.75", "1.5 * 2.5 は 3.75");
        assert_eq!(product.precision(), 4, "結果の桁数は呼び出し側が決める");
        assert_eq!(product.scale(), 2, "結果のスケールは和になる");
    }

    #[test]
    fn decimal_rem_keeps_dividend_sign_and_rejects_zero() {
        // 剰余は被除数の符号を保ち、0 除算を拒否する
        let dividend = Decimal::from_text("-7.5").expect("小数として解釈できる");
        let divisor = Decimal::from_text("2.0").expect("小数として解釈できる");
        let remainder = dividend.rem(divisor, 2).expect("剰余を計算できる");
        assert_eq!(remainder.to_string(), "-1.5", "-7.5 % 2.0 は -1.5");
        let zero = Decimal::from_text("0.0").expect("小数として解釈できる");
        assert_eq!(
            dividend.rem(zero, 2).expect_err("0 除算はエラー"),
            DecimalError::DivisionByZero,
            "0 での剰余は DivisionByZero"
        );
    }

    #[test]
    fn decimal_arithmetic_reports_overflow_and_scale_errors() {
        // 桁あふれとスケールの範囲外をエラーにする
        let long = Decimal::from_text("9999999999999999999999999999999999999.9")
            .expect("38 桁の小数として解釈できる");
        assert_eq!(
            long.add(long, 38).expect_err("加算が桁あふれする"),
            DecimalError::ValueOutOfRange,
            "38 桁どうしの加算は桁あふれ"
        );
        assert_eq!(
            long.mul(long, 38).expect_err("乗算が桁あふれする"),
            DecimalError::ValueOutOfRange,
            "38 桁どうしの乗算は桁あふれ"
        );
        let tiny = Decimal::from_text("0.00000000000000000001")
            .expect("スケール 20 の小数として解釈できる");
        assert_eq!(
            tiny.mul(tiny, 38).expect_err("スケールの和が 38 を超える"),
            DecimalError::ScaleOutOfRange,
            "スケールの和が範囲を超える乗算はエラー"
        );
    }

    /// テスト用のハッシュを計算する。
    fn test_hash(decimal: Decimal) -> u64 {
        let mut hasher = TestHasher::default();
        core::hash::Hash::hash(&decimal, &mut hasher);
        hasher.finish()
    }

    /// テスト用のハッシャー。
    #[derive(Default)]
    struct TestHasher {
        /// 計算中の値。
        value: u64,
    }

    impl core::hash::Hasher for TestHasher {
        fn finish(&self) -> u64 {
            self.value
        }

        fn write(&mut self, bytes: &[u8]) {
            for byte in bytes {
                self.value = self.value.wrapping_mul(31).wrapping_add(u64::from(*byte));
            }
        }
    }
}

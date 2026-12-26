//! SQL のリテラル。

use alloc::string::String;
use core::fmt;

use crate::decimal::{Decimal, DecimalError};
use crate::interval::Interval;
use crate::types::Type;

/// SQL のリテラル。
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /// NULL。
    Null,
    /// 真偽値。
    Boolean(bool),
    /// 整数。値と、その値が収まる最小の整数型を持つ。
    Integer {
        /// 値。
        value: i128,
        /// 値が収まる最小の整数型。
        natural: Type,
    },
    /// 固定小数点。
    Decimal(Decimal),
    /// 浮動小数点。
    Float(f64),
    /// 文字列。
    String(String),
    /// タイムゾーンを持たない日時。1970-01-01 00:00:00 からのマイクロ秒。
    Timestamp(i64),
    /// タイムゾーン付きの日時。UTC の 1970-01-01 00:00:00 からのマイクロ秒。
    Timestamptz(i64),
    /// 日付。1970-01-01 からの日数。
    Date(i32),
    /// 時刻。真夜中からのマイクロ秒。
    Time(i64),
    /// 時間間隔。
    Interval(Interval),
}

/// リテラルを作るときのエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiteralError {
    /// 数値として解釈できない。
    InvalidNumber,
    /// 整数が i128 に収まらない。
    IntegerOutOfRange,
    /// 小数として解釈できない。
    Decimal(DecimalError),
}

impl fmt::Display for LiteralError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNumber => f.write_str("invalid number literal"),
            Self::IntegerOutOfRange => f.write_str("integer literal is out of range"),
            Self::Decimal(error) => write!(f, "invalid decimal literal: {error}"),
        }
    }
}

impl core::error::Error for LiteralError {}

impl From<DecimalError> for LiteralError {
    fn from(error: DecimalError) -> Self {
        Self::Decimal(error)
    }
}

impl Literal {
    /// 整数の値から作る。
    ///
    /// 値が収まる最小の整数型を `natural` に記録する。
    pub fn integer(value: i128) -> Self {
        Self::Integer {
            value,
            natural: integer_natural_type(value),
        }
    }

    /// 数値の文字列から作る。
    ///
    /// 指数表記は `DOUBLE`、小数点を含むものは `DECIMAL`、それ以外は整数として
    /// 解釈する。符号は文字列に含める。
    pub fn parse_number(text: &str) -> Result<Self, LiteralError> {
        if text.contains('e') || text.contains('E') {
            let value = text
                .parse::<f64>()
                .map_err(|_| LiteralError::InvalidNumber)?;
            return Ok(Self::Float(value));
        }
        if text.contains('.') {
            let decimal = Decimal::from_text(text)?;
            return Ok(Self::Decimal(decimal));
        }
        match text.parse::<i128>() {
            Ok(value) => Ok(Self::integer(value)),
            Err(error) => match error.kind() {
                core::num::IntErrorKind::PosOverflow | core::num::IntErrorKind::NegOverflow => {
                    Err(LiteralError::IntegerOutOfRange)
                }
                _ => Err(LiteralError::InvalidNumber),
            },
        }
    }

    /// リテラルの型を返す。
    pub fn data_type(&self) -> Type {
        match self {
            Self::Null => Type::Null,
            Self::Boolean(_) => Type::Boolean,
            Self::Integer { natural, .. } => *natural,
            Self::Decimal(decimal) => Type::Decimal {
                precision: decimal.precision(),
                scale: decimal.scale(),
            },
            Self::Float(_) => Type::Float64,
            Self::String(_) => Type::Varchar,
            Self::Timestamp(_) => Type::Timestamp,
            Self::Timestamptz(_) => Type::Timestamptz,
            Self::Date(_) => Type::Date,
            Self::Time(_) => Type::Time,
            Self::Interval(_) => Type::Interval,
        }
    }
}

/// 整数が収まる最小の整数型を返す。
fn integer_natural_type(value: i128) -> Type {
    if value >= i128::from(i32::MIN) && value <= i128::from(i32::MAX) {
        Type::Int32
    } else if value >= i128::from(i64::MIN) && value <= i128::from(i64::MAX) {
        Type::Int64
    } else {
        Type::Int128
    }
}

#[cfg(test)]
mod tests {
    use super::{Literal, LiteralError};
    use crate::decimal::{Decimal, DecimalError};
    use crate::interval::Interval;
    use crate::types::Type;

    #[test]
    fn integer_literals_use_the_smallest_fitting_type() {
        // 整数リテラルは収まる最小の整数型になる
        assert_eq!(
            Literal::parse_number("1"),
            Ok(Literal::integer(1)),
            "1 は INTEGER"
        );
        assert_eq!(
            Literal::parse_number("2147483648"),
            Ok(Literal::integer(2_147_483_648)),
            "INTEGER を超える値は BIGINT"
        );
        assert_eq!(
            Literal::parse_number("9223372036854775808"),
            Ok(Literal::integer(9_223_372_036_854_775_808)),
            "BIGINT を超える値は HUGEINT"
        );
        assert_eq!(
            Literal::parse_number("-9223372036854775808"),
            Ok(Literal::integer(-9_223_372_036_854_775_808)),
            "BIGINT の最小値は BIGINT"
        );
        assert_eq!(
            Literal::integer(1).data_type(),
            Type::Int32,
            "1 の型は INTEGER"
        );
        assert_eq!(
            Literal::integer(2_147_483_648).data_type(),
            Type::Int64,
            "INTEGER を超える値の型は BIGINT"
        );
        assert_eq!(
            Literal::integer(9_223_372_036_854_775_808).data_type(),
            Type::Int128,
            "BIGINT を超える値の型は HUGEINT"
        );
    }

    #[test]
    fn decimal_and_float_literals_are_distinguished() {
        // 小数点は DECIMAL、指数表記は DOUBLE になる
        let decimal = Decimal::from_text("1.23").expect("小数として解釈できる");
        assert_eq!(
            Literal::parse_number("1.23"),
            Ok(Literal::Decimal(decimal)),
            "1.23 は DECIMAL"
        );
        assert_eq!(
            Literal::parse_number("1e3"),
            Ok(Literal::Float(1000.0)),
            "1e3 は DOUBLE"
        );
        assert_eq!(
            Literal::parse_number("1.5e3"),
            Ok(Literal::Float(1500.0)),
            "1.5e3 は DOUBLE"
        );
        assert_eq!(
            Literal::parse_number("1.23")
                .expect("小数として解釈できる")
                .data_type(),
            Type::Decimal {
                precision: 3,
                scale: 2,
            },
            "DECIMAL の型は桁数とスケールを持つ"
        );
        assert_eq!(
            Literal::parse_number("1e3")
                .expect("数値として解釈できる")
                .data_type(),
            Type::Float64,
            "指数表記の型は DOUBLE"
        );
    }

    #[test]
    fn invalid_and_overflowing_numbers_are_rejected() {
        // 数値でないものと i128 を超える整数を拒否する
        assert_eq!(
            Literal::parse_number("abc"),
            Err(LiteralError::InvalidNumber),
            "abc は数値ではない"
        );
        assert_eq!(
            Literal::parse_number("1.2.3"),
            Err(LiteralError::Decimal(DecimalError::InvalidFormat)),
            "1.2.3 は小数として不正"
        );
        assert_eq!(
            Literal::parse_number("999999999999999999999999999999999999999"),
            Err(LiteralError::IntegerOutOfRange),
            "i128 を超える整数を拒否する"
        );
    }

    #[test]
    fn other_literal_types() {
        // 真偽値、文字列、NULL の型
        assert_eq!(
            Literal::Boolean(true).data_type(),
            Type::Boolean,
            "真偽値の型"
        );
        assert_eq!(
            Literal::String(alloc::string::String::from("a")).data_type(),
            Type::Varchar,
            "文字列の型"
        );
        assert_eq!(
            Literal::Timestamp(1).data_type(),
            Type::Timestamp,
            "Timestamp の型"
        );
        assert_eq!(
            Literal::Timestamptz(1).data_type(),
            Type::Timestamptz,
            "Timestamptz の型"
        );
        assert_eq!(Literal::Date(1).data_type(), Type::Date, "Date の型");
        assert_eq!(Literal::Time(1).data_type(), Type::Time, "Time の型");
        assert_eq!(
            Literal::Interval(Interval::new(1, 0, 0)).data_type(),
            Type::Interval,
            "Interval の型"
        );
        assert_eq!(Literal::Null.data_type(), Type::Null, "NULL の型");
    }
}

//! SQL の値。

use alloc::string::String;
use alloc::vec::Vec;

use crate::decimal::Decimal;
use crate::interval::Interval;
use crate::types::Type;

/// SQL の値。
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// NULL。
    Null,
    /// 真偽値。
    Boolean(bool),
    /// 32 bit の符号付き整数。
    Int32(i32),
    /// 64 bit の符号付き整数。
    Int64(i64),
    /// 128 bit の符号付き整数 (HUGEINT)。
    Int128(i128),
    /// 32 bit の浮動小数点。
    Float32(f32),
    /// 64 bit の浮動小数点。
    Float64(f64),
    /// 固定小数点。
    Decimal(Decimal),
    /// 文字列。
    Varchar(String),
    /// バイト列。
    Binary(Vec<u8>),
    /// タイムゾーンを持たない日時。1970-01-01 00:00:00 からのマイクロ秒。
    Timestamp(i64),
    /// タイムゾーン付きの日時。UTC の 1970-01-01 00:00:00 からのマイクロ秒。
    Timestamptz(i64),
    /// 日付。1970-01-01 からの日数。
    Date(i32),
    /// 時刻。真夜中からのマイクロ秒。
    Time(i64),
    /// 時間間隔。暦月、暦日、マイクロ秒を別々に持つ。
    Interval(Interval),
}

impl Value {
    /// 値の型を返す。NULL は `Type::Null` を返す。
    pub fn data_type(&self) -> Type {
        match self {
            Self::Null => Type::Null,
            Self::Boolean(_) => Type::Boolean,
            Self::Int32(_) => Type::Int32,
            Self::Int64(_) => Type::Int64,
            Self::Int128(_) => Type::Int128,
            Self::Float32(_) => Type::Float32,
            Self::Float64(_) => Type::Float64,
            Self::Decimal(decimal) => Type::Decimal {
                precision: decimal.precision(),
                scale: decimal.scale(),
            },
            Self::Varchar(_) => Type::Varchar,
            Self::Binary(_) => Type::Binary,
            Self::Timestamp(_) => Type::Timestamp,
            Self::Timestamptz(_) => Type::Timestamptz,
            Self::Date(_) => Type::Date,
            Self::Time(_) => Type::Time,
            Self::Interval(_) => Type::Interval,
        }
    }

    /// NULL かどうかを返す。
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec::Vec;

    use super::Value;
    use crate::decimal::Decimal;
    use crate::types::Type;

    #[test]
    fn data_type_matches_the_value_variant() {
        // 値の種類と型が対応する
        assert_eq!(Value::Null.data_type(), Type::Null, "NULL の型は NULL");
        assert_eq!(
            Value::Boolean(true).data_type(),
            Type::Boolean,
            "真偽値の型は BOOLEAN"
        );
        assert_eq!(
            Value::Int32(1).data_type(),
            Type::Int32,
            "Int32 の型は INTEGER"
        );
        assert_eq!(
            Value::Int64(1).data_type(),
            Type::Int64,
            "Int64 の型は BIGINT"
        );
        assert_eq!(
            Value::Int128(1).data_type(),
            Type::Int128,
            "Int128 の型は HUGEINT"
        );
        assert_eq!(
            Value::Float32(1.0).data_type(),
            Type::Float32,
            "Float32 の型は FLOAT"
        );
        assert_eq!(
            Value::Float64(1.0).data_type(),
            Type::Float64,
            "Float64 の型は DOUBLE"
        );
        let decimal = Decimal::from_text("1.23").expect("小数として解釈できる");
        assert_eq!(
            Value::Decimal(decimal).data_type(),
            Type::Decimal {
                precision: 3,
                scale: 2,
            },
            "Decimal の型は桁数とスケールを持つ"
        );
        assert_eq!(
            Value::Varchar(String::from("a")).data_type(),
            Type::Varchar,
            "文字列の型は VARCHAR"
        );
        assert_eq!(
            Value::Binary(Vec::from([1u8, 2])).data_type(),
            Type::Binary,
            "バイト列の型は BINARY"
        );
        assert_eq!(
            Value::Timestamp(1).data_type(),
            Type::Timestamp,
            "Timestamp の型は TIMESTAMP"
        );
        assert_eq!(
            Value::Timestamptz(1).data_type(),
            Type::Timestamptz,
            "Timestamptz の型は TIMESTAMP WITH TIME ZONE"
        );
        assert_eq!(Value::Date(1).data_type(), Type::Date, "Date の型は DATE");
        assert_eq!(Value::Time(1).data_type(), Type::Time, "Time の型は TIME");
        assert_eq!(
            Value::Interval(crate::interval::Interval::new(1, 2, 3)).data_type(),
            Type::Interval,
            "Interval の型は INTERVAL"
        );
    }

    #[test]
    fn is_null_is_true_only_for_null() {
        // NULL だけが NULL と判定される
        assert!(Value::Null.is_null(), "NULL は NULL と判定される");
        assert!(!Value::Int32(0).is_null(), "整数 0 は NULL ではない");
        assert!(
            !Value::Varchar(String::new()).is_null(),
            "空文字列は NULL ではない"
        );
    }
}

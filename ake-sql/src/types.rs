//! SQL の型。

use core::fmt;

/// リストの要素型。
///
/// Ake の型は `Copy` を保つため、リストの要素はネストしないスカラー型に限る。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListElement {
    /// 型のない NULL。
    Null,
    /// 真偽値。
    Boolean,
    /// 32 bit の符号付き整数。
    Int32,
    /// 64 bit の符号付き整数。
    Int64,
    /// 128 bit の符号付き整数 (HUGEINT)。
    Int128,
    /// 32 bit の浮動小数点。
    Float32,
    /// 64 bit の浮動小数点。
    Float64,
    /// 固定小数点。
    Decimal {
        /// 全体の桁数。
        precision: u8,
        /// 小数部の桁数。
        scale: u8,
    },
    /// 可変長の文字列。
    Varchar,
    /// バイト列。
    Binary,
    /// タイムゾーンを持たない日時。
    Timestamp,
    /// タイムゾーン付きの日時。
    Timestamptz,
    /// 日付。
    Date,
    /// 時刻。
    Time,
    /// 時間間隔。
    Interval,
}

impl ListElement {
    /// 要素型を通常の型へ戻す。
    pub fn to_type(self) -> Type {
        match self {
            Self::Null => Type::Null,
            Self::Boolean => Type::Boolean,
            Self::Int32 => Type::Int32,
            Self::Int64 => Type::Int64,
            Self::Int128 => Type::Int128,
            Self::Float32 => Type::Float32,
            Self::Float64 => Type::Float64,
            Self::Decimal { precision, scale } => Type::Decimal { precision, scale },
            Self::Varchar => Type::Varchar,
            Self::Binary => Type::Binary,
            Self::Timestamp => Type::Timestamp,
            Self::Timestamptz => Type::Timestamptz,
            Self::Date => Type::Date,
            Self::Time => Type::Time,
            Self::Interval => Type::Interval,
        }
    }

    /// 通常の型から要素型を作る。リストの要素にできない型は `None` を返す。
    pub fn from_type(ty: Type) -> Option<Self> {
        match ty {
            Type::Null => Some(Self::Null),
            Type::Boolean => Some(Self::Boolean),
            Type::Int32 => Some(Self::Int32),
            Type::Int64 => Some(Self::Int64),
            Type::Int128 => Some(Self::Int128),
            Type::Float32 => Some(Self::Float32),
            Type::Float64 => Some(Self::Float64),
            Type::Decimal { precision, scale } => Some(Self::Decimal { precision, scale }),
            Type::Varchar => Some(Self::Varchar),
            Type::Binary => Some(Self::Binary),
            Type::Timestamp => Some(Self::Timestamp),
            Type::Timestamptz => Some(Self::Timestamptz),
            Type::Date => Some(Self::Date),
            Type::Time => Some(Self::Time),
            Type::Interval => Some(Self::Interval),
            Type::List(_) => None,
        }
    }
}

impl fmt::Display for ListElement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_type())
    }
}

/// SQL の式と列の型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    /// 真偽値。
    Boolean,
    /// 32 bit の符号付き整数。
    Int32,
    /// 64 bit の符号付き整数。
    Int64,
    /// 128 bit の符号付き整数 (HUGEINT)。
    Int128,
    /// 32 bit の浮動小数点。
    Float32,
    /// 64 bit の浮動小数点。
    Float64,
    /// 固定小数点。
    Decimal {
        /// 全体の桁数。
        precision: u8,
        /// 小数部の桁数。
        scale: u8,
    },
    /// 可変長の文字列。
    Varchar,
    /// バイト列。
    Binary,
    /// タイムゾーンを持たない日時。1970-01-01 00:00:00 からのマイクロ秒。
    Timestamp,
    /// タイムゾーン付きの日時。UTC の 1970-01-01 00:00:00 からのマイクロ秒。
    Timestamptz,
    /// 日付。1970-01-01 からの日数。
    Date,
    /// 時刻。真夜中からのマイクロ秒。
    Time,
    /// 時間間隔。暦月、暦日、マイクロ秒を別々に持つ。
    Interval,
    /// リスト。要素型はネストしないスカラー型。
    List(ListElement),
    /// 型のない NULL。
    Null,
}

impl Type {
    /// 数値型かどうかを返す。
    pub fn is_numeric(self) -> bool {
        matches!(
            self,
            Self::Int32
                | Self::Int64
                | Self::Int128
                | Self::Float32
                | Self::Float64
                | Self::Decimal { .. }
        )
    }

    /// 整数型かどうかを返す。
    pub fn is_integer(self) -> bool {
        matches!(self, Self::Int32 | Self::Int64 | Self::Int128)
    }

    /// 浮動小数点型かどうかを返す。
    pub fn is_float(self) -> bool {
        matches!(self, Self::Float32 | Self::Float64)
    }

    /// 固定小数点型かどうかを返す。
    pub fn is_decimal(self) -> bool {
        matches!(self, Self::Decimal { .. })
    }

    /// 型のない NULL かどうかを返す。
    pub fn is_null(self) -> bool {
        matches!(self, Self::Null)
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boolean => f.write_str("BOOLEAN"),
            Self::Int32 => f.write_str("INTEGER"),
            Self::Int64 => f.write_str("BIGINT"),
            Self::Int128 => f.write_str("HUGEINT"),
            Self::Float32 => f.write_str("FLOAT"),
            Self::Float64 => f.write_str("DOUBLE"),
            Self::Decimal { precision, scale } => write!(f, "DECIMAL({precision}, {scale})"),
            Self::Varchar => f.write_str("VARCHAR"),
            Self::Binary => f.write_str("BLOB"),
            Self::Timestamp => f.write_str("TIMESTAMP"),
            Self::Timestamptz => f.write_str("TIMESTAMP WITH TIME ZONE"),
            Self::Date => f.write_str("DATE"),
            Self::Time => f.write_str("TIME"),
            Self::Interval => f.write_str("INTERVAL"),
            Self::List(element) => write!(f, "{element}[]"),
            Self::Null => f.write_str("NULL"),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::ToString;

    use super::{ListElement, Type};

    #[test]
    fn numeric_predicates_match_the_type_family() {
        // 数値型だけが数値と判定される
        let numeric = [
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            Type::Decimal {
                precision: 18,
                scale: 3,
            },
        ];
        for ty in numeric {
            assert!(ty.is_numeric(), "数値型と判定される: {ty}");
        }
        assert!(!Type::Boolean.is_numeric(), "真偽値は数値ではない");
        assert!(!Type::Varchar.is_numeric(), "文字列は数値ではない");
        assert!(!Type::Binary.is_numeric(), "バイト列は数値ではない");
        assert!(!Type::Null.is_numeric(), "NULL は数値ではない");
    }

    #[test]
    fn integer_and_float_predicates_are_disjoint() {
        // 整数型と浮動小数点型は重ならない
        for ty in [Type::Int32, Type::Int64, Type::Int128] {
            assert!(ty.is_integer(), "整数型と判定される: {ty}");
            assert!(!ty.is_float(), "整数型は浮動小数点ではない: {ty}");
        }
        for ty in [Type::Float32, Type::Float64] {
            assert!(ty.is_float(), "浮動小数点型と判定される: {ty}");
            assert!(!ty.is_integer(), "浮動小数点型は整数ではない: {ty}");
        }
    }

    #[test]
    fn display_uses_duckdb_type_names() {
        // DuckDB の型名で表示する
        assert_eq!(Type::Int32.to_string(), "INTEGER", "INTEGER と表示する");
        assert_eq!(Type::Int64.to_string(), "BIGINT", "BIGINT と表示する");
        assert_eq!(Type::Int128.to_string(), "HUGEINT", "HUGEINT と表示する");
        assert_eq!(Type::Float32.to_string(), "FLOAT", "FLOAT と表示する");
        assert_eq!(Type::Float64.to_string(), "DOUBLE", "DOUBLE と表示する");
        assert_eq!(
            Type::Decimal {
                precision: 18,
                scale: 3,
            }
            .to_string(),
            "DECIMAL(18, 3)",
            "桁数とスケールを含めて表示する"
        );
        assert_eq!(Type::Varchar.to_string(), "VARCHAR", "VARCHAR と表示する");
        assert_eq!(Type::Binary.to_string(), "BLOB", "BLOB と表示する");
        assert_eq!(
            Type::Timestamp.to_string(),
            "TIMESTAMP",
            "TIMESTAMP と表示する"
        );
        assert_eq!(
            Type::Timestamptz.to_string(),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMP WITH TIME ZONE と表示する"
        );
        assert_eq!(Type::Date.to_string(), "DATE", "DATE と表示する");
        assert_eq!(Type::Time.to_string(), "TIME", "TIME と表示する");
        assert_eq!(
            Type::Interval.to_string(),
            "INTERVAL",
            "INTERVAL と表示する"
        );
        assert_eq!(Type::Boolean.to_string(), "BOOLEAN", "BOOLEAN と表示する");
        assert_eq!(Type::Null.to_string(), "NULL", "NULL と表示する");
        assert_eq!(
            Type::List(ListElement::Int32).to_string(),
            "INTEGER[]",
            "リストは要素型に [] を付けて表示する"
        );
    }
}

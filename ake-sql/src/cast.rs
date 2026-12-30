//! 型の変換と演算子の結果型。

use core::fmt;

use crate::decimal::Decimal;
use crate::operator::{BinaryOp, UnaryOp};
use crate::types::{ListElement, Type};

/// 型の検査で発生するエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeError {
    /// 共通の型がない。
    NoCommonType {
        /// 左の型。
        left: Type,
        /// 右の型。
        right: Type,
    },
    /// 数値型が必要なところに数値型でない型がある。
    NotNumeric {
        /// 問題の型。
        ty: Type,
    },
    /// 真偽値型が必要なところに真偽値型でない型がある。
    NotBoolean {
        /// 問題の型。
        ty: Type,
    },
    /// 結果型が未対応。
    UnsupportedResultType {
        /// 未対応の結果型。
        ty: Type,
    },
    /// DECIMAL のスケールが範囲外。
    DecimalScaleOutOfRange {
        /// 必要なスケール。
        scale: u16,
    },
    /// 連結できないオペランドの組み合わせ。
    UnsupportedConcatOperands {
        /// 左のオペランドの型。
        left: Type,
        /// 右のオペランドの型。
        right: Type,
    },
    /// 集計の引数型が未対応。
    UnsupportedAggregateArgument {
        /// 集計関数の名前。
        function: &'static str,
        /// 引数の型。
        ty: Type,
    },
    /// 集計の引数の数が合わない。
    InvalidAggregateArgumentCount {
        /// 関数の名前。
        function: &'static str,
        /// 期待する引数の数。
        expected: usize,
        /// 実際の引数の数。
        actual: usize,
    },
    /// スカラー関数の引数の数が合わない。
    InvalidScalarArgumentCount {
        /// 関数の名前。
        function: &'static str,
        /// 引数の最小の数。
        minimum: usize,
        /// 引数の最大の数。
        maximum: usize,
        /// 実際の引数の数。
        actual: usize,
    },
    /// スカラー関数の引数型が未対応。
    UnsupportedScalarArgument {
        /// 関数の名前。
        function: &'static str,
        /// 引数の位置。
        index: usize,
        /// 引数の型。
        ty: Type,
    },
    /// 暗黙変換が未対応。
    UnsupportedCast {
        /// 変換元の型。
        from: Type,
        /// 変換先の型。
        to: Type,
    },
    /// 明示変換が未対応。
    UnsupportedExplicitCast {
        /// 変換元の型。
        from: Type,
        /// 変換先の型。
        to: Type,
    },
}

impl fmt::Display for TypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoCommonType { left, right } => {
                write!(f, "no common type: left={left}, right={right}")
            }
            Self::NotNumeric { ty } => write!(f, "not a numeric type: ty={ty}"),
            Self::NotBoolean { ty } => write!(f, "not a boolean type: ty={ty}"),
            Self::UnsupportedResultType { ty } => {
                write!(f, "unsupported result type: ty={ty}")
            }
            Self::DecimalScaleOutOfRange { scale } => {
                write!(
                    f,
                    "decimal scale is out of range: scale={scale}, maximum={}",
                    Decimal::MAX_PRECISION
                )
            }
            Self::UnsupportedConcatOperands { left, right } => {
                write!(
                    f,
                    "unsupported concatenation operands: left={left}, right={right}"
                )
            }
            Self::UnsupportedAggregateArgument { function, ty } => {
                write!(
                    f,
                    "unsupported aggregate argument: function={function}, ty={ty}"
                )
            }
            Self::InvalidAggregateArgumentCount {
                function,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "invalid aggregate argument count: function={function}, expected={expected}, actual={actual}"
                )
            }
            Self::InvalidScalarArgumentCount {
                function,
                minimum,
                maximum,
                actual,
            } => {
                write!(
                    f,
                    "invalid argument count: function={function}, minimum={minimum}, maximum={maximum}, actual={actual}"
                )
            }
            Self::UnsupportedScalarArgument {
                function,
                index,
                ty,
            } => {
                write!(
                    f,
                    "unsupported scalar argument: function={function}, index={index}, ty={ty}"
                )
            }
            Self::UnsupportedCast { from, to } => {
                write!(f, "unsupported implicit cast: from={from}, to={to}")
            }
            Self::UnsupportedExplicitCast { from, to } => {
                write!(f, "unsupported cast: from={from}, to={to}")
            }
        }
    }
}

impl core::error::Error for TypeError {}

/// 暗黙変換できるかどうかを返す。
///
/// Ake の SQL が扱う組み合わせだけを許可する。DuckDB が暗黙に変換する組み合わせでも、
/// ここにないものは未対応として拒否する。
pub fn implicit_cast(from: Type, to: Type) -> bool {
    if from == to {
        return true;
    }
    if from == Type::Null {
        return true;
    }
    match (from, to) {
        (
            Type::Int32,
            Type::Int64 | Type::Int128 | Type::Float32 | Type::Float64 | Type::Decimal { .. },
        ) => true,
        (Type::Int64, Type::Int128 | Type::Float32 | Type::Float64 | Type::Decimal { .. }) => true,
        (Type::Int128, Type::Float32 | Type::Float64 | Type::Decimal { .. }) => true,
        (Type::Float32, Type::Float64) => true,
        (
            Type::Decimal {
                precision: from_precision,
                scale: from_scale,
            },
            Type::Decimal {
                precision: to_precision,
                scale: to_scale,
            },
        ) => {
            // スケールを広げても桁数に収まる場合だけ変換できる
            to_scale >= from_scale && to_precision >= from_precision + (to_scale - from_scale)
        }
        (Type::Decimal { .. }, Type::Float32 | Type::Float64) => true,
        (Type::List(from), Type::List(to)) => implicit_cast(from.to_type(), to.to_type()),
        // タイムゾーンなしの日時は UTC 固定のタイムゾーン付き日時へ変換できる。
        // DATE は真夜中の TIMESTAMP として扱う。
        (Type::Timestamp, Type::Timestamptz)
        | (Type::Date, Type::Timestamp)
        | (Type::Date, Type::Timestamptz) => true,
        _ => false,
    }
}

/// 明示変換できるかどうかを返す。
///
/// `CAST` で使う。Ake の型で表せる範囲だけを許可する。`TINYINT` や `DECIMAL` など、
/// Ake の型にない変換先は構文の段階で拒否する。
pub fn explicit_cast(from: Type, to: Type) -> bool {
    if from == to || from == Type::Null {
        return true;
    }
    matches!(
        (from, to),
        (
            Type::Boolean,
            Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64
                | Type::Varchar,
        ) | (
            Type::Int32 | Type::Int64 | Type::Int128,
            Type::Boolean
                | Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64
                | Type::Varchar,
        ) | (
            Type::Float32 | Type::Float64,
            Type::Int32 | Type::Int64 | Type::Int128 | Type::Float32 | Type::Float64,
        ) | (
            Type::Varchar,
            Type::Boolean
                | Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64,
        ) | (
            Type::Decimal { .. },
            Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64
                | Type::Varchar,
        ) | (
            // 文字列と時間型の相互変換は明示変換だけで許可する。
            Type::Varchar,
            Type::Timestamp | Type::Timestamptz | Type::Date | Type::Time | Type::Interval,
        ) | (
            Type::Timestamp | Type::Timestamptz | Type::Date | Type::Time | Type::Interval,
            Type::Varchar,
        )
            | (
                // TIMESTAMP から TIMESTAMPTZ は暗黙でも変換できるが、逆向きは明示だけにする。
                Type::Timestamp,
                Type::Timestamptz,
            )
            | (Type::Timestamptz, Type::Timestamp,)
            // DATE は TIMESTAMP と TIMESTAMPTZ の両方へ変換できる。
            | (Type::Date, Type::Timestamp | Type::Timestamptz)
            | (Type::Timestamp | Type::Timestamptz, Type::Date)
            // TIME は TIMESTAMP からのみ変換できる。TIMESTAMPTZ からは変換できない。
            | (Type::Timestamp, Type::Time)
            // JSON のテキストは配列として解釈でき、リストの要素型へ変換できる。
            | (Type::Varchar, Type::List(_))
            | (Type::List(_), Type::List(_))
    )
}

/// 2 つの型に共通の型があれば返す。
///
/// 比較、IN、BETWEEN で使う。数値どうしは DuckDB の暗黙変換の費用が低い型を
/// 共通型にする。DECIMAL を含む場合は桁数とスケールを計算し、38 桁に収まらない
/// 場合は共通型なしとする。
pub fn common_type(left: Type, right: Type) -> Option<Type> {
    if left == right {
        return Some(left);
    }
    if left == Type::Null {
        return Some(right);
    }
    if right == Type::Null {
        return Some(left);
    }
    if let (Type::List(left_element), Type::List(right_element)) = (left, right) {
        let common = common_type(left_element.to_type(), right_element.to_type())?;
        return ListElement::from_type(common).map(Type::List);
    }
    if left.is_numeric() && right.is_numeric() {
        if left.is_decimal() || right.is_decimal() {
            return common_decimal_type(left, right);
        }
        return common_numeric_type(left, right);
    }
    // TIMESTAMP、TIMESTAMPTZ、DATE を混ぜるときは、DATE を真夜中の TIMESTAMP と
    // みなして共通型を決める。TIMESTAMPTZ が含まれる場合は UTC 固定で TIMESTAMPTZ にする。
    if matches!(
        (left, right),
        (Type::Timestamp, Type::Timestamptz)
            | (Type::Timestamptz, Type::Timestamp)
            | (Type::Date, Type::Timestamp)
            | (Type::Timestamp, Type::Date)
            | (Type::Date, Type::Timestamptz)
            | (Type::Timestamptz, Type::Date)
    ) {
        if left == Type::Timestamptz || right == Type::Timestamptz {
            return Some(Type::Timestamptz);
        }
        return Some(Type::Timestamp);
    }
    None
}

/// 二項演算の結果型を返す。
pub fn binary_result_type(op: BinaryOp, left: Type, right: Type) -> Result<Type, TypeError> {
    Ok(binary_operation_types(op, left, right)?.result)
}

/// 二項演算の各オペランドの変換先と結果型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinaryTypes {
    /// 左オペランドの変換先。
    pub left: Type,
    /// 右オペランドの変換先。
    pub right: Type,
    /// 演算の結果型。
    pub result: Type,
}

/// 二項演算の各オペランドの変換先と結果型を返す。
///
/// 時間型の演算は、結果型とオペランドの型が一致しないことがある。たとえば
/// `DATE + INTERVAL` は DATE を TIMESTAMP へ変換してから加算し、結果は
/// TIMESTAMP になる。`DATE - DATE` はどちらも DATE のまま BIGINT を返す。
pub fn binary_operation_types(
    op: BinaryOp,
    left: Type,
    right: Type,
) -> Result<BinaryTypes, TypeError> {
    match op {
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::Lte
        | BinaryOp::Gt
        | BinaryOp::Gte
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => {
            let common = common_type(left, right).ok_or(TypeError::NoCommonType { left, right })?;
            Ok(BinaryTypes {
                left: common,
                right: common,
                result: Type::Boolean,
            })
        }
        BinaryOp::And | BinaryOp::Or => {
            for ty in [left, right] {
                if !matches!(ty, Type::Boolean | Type::Null) {
                    return Err(TypeError::NotBoolean { ty });
                }
            }
            Ok(BinaryTypes {
                left: Type::Boolean,
                right: Type::Boolean,
                result: Type::Boolean,
            })
        }
        BinaryOp::Add | BinaryOp::Sub => {
            if let Some(types) = temporal_add_sub_types(op, left, right)? {
                return Ok(types);
            }
            arithmetic_operation_types(op, left, right)
        }
        BinaryOp::Mul => {
            if let Some(types) = interval_multiplication_types(left, right)? {
                return Ok(types);
            }
            arithmetic_operation_types(op, left, right)
        }
        BinaryOp::Div => {
            if let Some(types) = interval_division_types(left, right)? {
                return Ok(types);
            }
            let result = division_result_type(left, right)?;
            Ok(BinaryTypes {
                left: result,
                right: result,
                result,
            })
        }
        BinaryOp::Mod => arithmetic_operation_types(op, left, right),
        BinaryOp::IntDiv => {
            let result = integer_division_result_type(left, right)?;
            Ok(BinaryTypes {
                left: result,
                right: result,
                result,
            })
        }
        BinaryOp::Concat => Ok(BinaryTypes {
            left,
            right,
            result: concat_result_type(left, right)?,
        }),
    }
}

/// 時間型かどうかを返す。
fn is_temporal(ty: Type) -> bool {
    matches!(
        ty,
        Type::Date | Type::Time | Type::Timestamp | Type::Timestamptz | Type::Interval
    )
}

/// 加算と減算の、時間型を含む場合の変換先と結果型を返す。
///
/// 時間型を含まなければ `None` を返す。含む場合は、DuckDB の演算子解決の結果を
/// `Some` で返す。型なし NULL との組み合わせも、DuckDB の束縛結果に合わせる。
fn temporal_add_sub_types(
    op: BinaryOp,
    left: Type,
    right: Type,
) -> Result<Option<BinaryTypes>, TypeError> {
    if !is_temporal(left) && !is_temporal(right) {
        return Ok(None);
    }
    let result = match (op, left, right) {
        // INTERVAL どうしの加算と減算。
        (BinaryOp::Add | BinaryOp::Sub, Type::Interval, Type::Interval) => BinaryTypes {
            left: Type::Interval,
            right: Type::Interval,
            result: Type::Interval,
        },
        // DATE と INTERVAL。加算の結果は TIMESTAMP になる。
        (BinaryOp::Add, Type::Date, Type::Interval)
        | (BinaryOp::Add, Type::Interval, Type::Date)
        | (BinaryOp::Sub, Type::Date, Type::Interval) => BinaryTypes {
            left: if left == Type::Date {
                Type::Timestamp
            } else {
                left
            },
            right: if right == Type::Date {
                Type::Timestamp
            } else {
                right
            },
            result: Type::Timestamp,
        },
        // TIME と INTERVAL。月と日は無視し、時刻の部分だけを足し引きする。
        (BinaryOp::Add, Type::Time, Type::Interval)
        | (BinaryOp::Add, Type::Interval, Type::Time)
        | (BinaryOp::Sub, Type::Time, Type::Interval) => BinaryTypes {
            left,
            right,
            result: Type::Time,
        },
        // TIMESTAMP と INTERVAL。
        (BinaryOp::Add, Type::Timestamp, Type::Interval)
        | (BinaryOp::Add, Type::Interval, Type::Timestamp)
        | (BinaryOp::Sub, Type::Timestamp, Type::Interval) => BinaryTypes {
            left,
            right,
            result: Type::Timestamp,
        },
        // TIMESTAMPTZ と INTERVAL。
        (BinaryOp::Add, Type::Timestamptz, Type::Interval)
        | (BinaryOp::Add, Type::Interval, Type::Timestamptz)
        | (BinaryOp::Sub, Type::Timestamptz, Type::Interval) => BinaryTypes {
            left,
            right,
            result: Type::Timestamptz,
        },
        // DATE と INTEGER。INTEGER に暗黙変換できる型は INTEGER だけである。
        (BinaryOp::Add | BinaryOp::Sub, Type::Date, Type::Int32)
        | (BinaryOp::Add, Type::Int32, Type::Date) => BinaryTypes {
            left,
            right,
            result: Type::Date,
        },
        // DATE と TIME。日付を真夜中の TIMESTAMP として足す。
        (BinaryOp::Add, Type::Date, Type::Time) => BinaryTypes {
            left: Type::Timestamp,
            right: Type::Time,
            result: Type::Timestamp,
        },
        (BinaryOp::Add, Type::Time, Type::Date) => BinaryTypes {
            left: Type::Time,
            right: Type::Timestamp,
            result: Type::Timestamp,
        },
        // DATE どうしの差は INTEGER ではなく BIGINT の日数になる。
        (BinaryOp::Sub, Type::Date, Type::Date) => BinaryTypes {
            left: Type::Date,
            right: Type::Date,
            result: Type::Int64,
        },
        // DATE と TIMESTAMP 系の差。DATE を TIMESTAMP 系へ変換してから引く。
        (BinaryOp::Sub, Type::Date, Type::Timestamp)
        | (BinaryOp::Sub, Type::Timestamp, Type::Date) => BinaryTypes {
            left: if left == Type::Date {
                Type::Timestamp
            } else {
                left
            },
            right: if right == Type::Date {
                Type::Timestamp
            } else {
                right
            },
            result: Type::Interval,
        },
        (BinaryOp::Sub, Type::Date, Type::Timestamptz)
        | (BinaryOp::Sub, Type::Timestamptz, Type::Date) => BinaryTypes {
            left: if left == Type::Date {
                Type::Timestamptz
            } else {
                left
            },
            right: if right == Type::Date {
                Type::Timestamptz
            } else {
                right
            },
            result: Type::Interval,
        },
        // TIMESTAMP と TIMESTAMPTZ の差。TIMESTAMP を UTC として TIMESTAMPTZ へ直す。
        (BinaryOp::Sub, Type::Timestamp, Type::Timestamp) => BinaryTypes {
            left: Type::Timestamp,
            right: Type::Timestamp,
            result: Type::Interval,
        },
        (BinaryOp::Sub, Type::Timestamptz, Type::Timestamptz) => BinaryTypes {
            left: Type::Timestamptz,
            right: Type::Timestamptz,
            result: Type::Interval,
        },
        (BinaryOp::Sub, Type::Timestamp, Type::Timestamptz)
        | (BinaryOp::Sub, Type::Timestamptz, Type::Timestamp) => BinaryTypes {
            left: Type::Timestamptz,
            right: Type::Timestamptz,
            result: Type::Interval,
        },
        // 型なし NULL と時間型の組み合わせ。DuckDB の束縛結果に合わせる。
        (BinaryOp::Add, Type::Date, Type::Null)
        | (BinaryOp::Add, Type::Null, Type::Date)
        | (BinaryOp::Sub, Type::Date, Type::Null) => BinaryTypes {
            left: Type::Date,
            right: Type::Date,
            result: Type::Date,
        },
        (BinaryOp::Sub, Type::Null, Type::Date) => BinaryTypes {
            left: Type::Date,
            right: Type::Date,
            result: Type::Int64,
        },
        (BinaryOp::Add, Type::Timestamp, Type::Null)
        | (BinaryOp::Add, Type::Null, Type::Timestamp)
        | (BinaryOp::Sub, Type::Timestamp, Type::Null) => BinaryTypes {
            left: Type::Timestamp,
            right: Type::Timestamp,
            result: Type::Timestamp,
        },
        (BinaryOp::Sub, Type::Null, Type::Timestamp) => BinaryTypes {
            left: Type::Timestamp,
            right: Type::Timestamp,
            result: Type::Interval,
        },
        (BinaryOp::Add, Type::Timestamptz, Type::Null)
        | (BinaryOp::Add, Type::Null, Type::Timestamptz)
        | (BinaryOp::Sub, Type::Timestamptz, Type::Null) => BinaryTypes {
            left: Type::Timestamptz,
            right: Type::Timestamptz,
            result: Type::Timestamptz,
        },
        (BinaryOp::Sub, Type::Null, Type::Timestamptz) => BinaryTypes {
            left: Type::Timestamptz,
            right: Type::Timestamptz,
            result: Type::Interval,
        },
        (BinaryOp::Sub, Type::Time, Type::Null) => BinaryTypes {
            left: Type::Time,
            right: Type::Time,
            result: Type::Time,
        },
        (BinaryOp::Sub, Type::Interval, Type::Null) => BinaryTypes {
            left: Type::Interval,
            right: Type::Interval,
            result: Type::Interval,
        },
        _ => {
            // 以前と同じエラーの種類を保つため、通常の算術の型検査へ任せる。
            return Ok(Some(arithmetic_operation_types(op, left, right)?));
        }
    };
    Ok(Some(result))
}

/// INTERVAL の乗算の変換先と結果型を返す。
///
/// INTERVAL を含まなければ `None` を返す。INTERVAL と数値の乗算だけを許可し、
/// 結果は常に INTERVAL になる。型なし NULL は DuckDB と同じく INTERVAL とみなす。
fn interval_multiplication_types(
    left: Type,
    right: Type,
) -> Result<Option<BinaryTypes>, TypeError> {
    if left != Type::Interval && right != Type::Interval {
        return Ok(None);
    }
    let allowed = |ty: Type| ty == Type::Interval || ty.is_numeric() || ty == Type::Null;
    if !allowed(left) || !allowed(right) {
        return Ok(Some(arithmetic_operation_types(
            BinaryOp::Mul,
            left,
            right,
        )?));
    }
    if left == Type::Interval && right == Type::Interval {
        return Ok(Some(arithmetic_operation_types(
            BinaryOp::Mul,
            left,
            right,
        )?));
    }
    Ok(Some(BinaryTypes {
        left: if left == Type::Null {
            Type::Interval
        } else {
            left
        },
        right: if right == Type::Null {
            Type::Interval
        } else {
            right
        },
        result: Type::Interval,
    }))
}

/// INTERVAL の除算の変換先と結果型を返す。
///
/// INTERVAL を含まなければ `None` を返す。INTERVAL を数値で割る形だけを許可する。
/// 型なし NULL は右側だけ INTERVAL とみなす。左側が型なし NULL の場合は DuckDB も
/// 束縛できない。
fn interval_division_types(left: Type, right: Type) -> Result<Option<BinaryTypes>, TypeError> {
    if left != Type::Interval && right != Type::Interval {
        return Ok(None);
    }
    if left != Type::Interval {
        let result = division_result_type(left, right)?;
        return Ok(Some(BinaryTypes {
            left: result,
            right: result,
            result,
        }));
    }
    let divisor_ok = right.is_numeric() || right == Type::Null;
    if !divisor_ok {
        let result = division_result_type(left, right)?;
        return Ok(Some(BinaryTypes {
            left: result,
            right: result,
            result,
        }));
    }
    Ok(Some(BinaryTypes {
        left: Type::Interval,
        right: if right == Type::Null {
            Type::Interval
        } else {
            right
        },
        result: Type::Interval,
    }))
}

/// 連結演算子 `||` の結果型を返す。
///
/// 両方がバイト列ならバイト列、それ以外は文字列を返す。DuckDB は数値や真偽値も
/// 文字列へ変換して連結するが、Ake が扱えるのは文字列・真偽値・整数・DECIMAL と
/// バイト列だけである。浮動小数点と、バイト列と文字列などの混在は拒否する。
pub fn concat_result_type(left: Type, right: Type) -> Result<Type, TypeError> {
    if left == Type::Binary && right == Type::Binary {
        return Ok(Type::Binary);
    }
    let stringable = |ty: Type| {
        matches!(
            ty,
            Type::Null
                | Type::Varchar
                | Type::Boolean
                | Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Decimal { .. }
        )
    };
    if left == Type::Binary || right == Type::Binary {
        // NULL とバイト列の連結は、DuckDB では文字列になる
        if (left == Type::Binary && right == Type::Null)
            || (left == Type::Null && right == Type::Binary)
        {
            return Ok(Type::Varchar);
        }
        return Err(TypeError::UnsupportedConcatOperands { left, right });
    }
    if !stringable(left) || !stringable(right) {
        return Err(TypeError::UnsupportedConcatOperands { left, right });
    }
    Ok(Type::Varchar)
}

/// 単項演算の結果型を返す。
pub fn unary_result_type(op: UnaryOp, operand: Type) -> Result<Type, TypeError> {
    match op {
        UnaryOp::Not => {
            if matches!(operand, Type::Boolean | Type::Null) {
                Ok(Type::Boolean)
            } else {
                Err(TypeError::NotBoolean { ty: operand })
            }
        }
        UnaryOp::Neg | UnaryOp::Plus => {
            if operand == Type::Interval {
                // INTERVAL の符号反転はできるが、単項プラスは DuckDB にない。
                if op == UnaryOp::Neg {
                    Ok(Type::Interval)
                } else {
                    Err(TypeError::NotNumeric { ty: operand })
                }
            } else if operand.is_numeric() || operand == Type::Null {
                Ok(operand)
            } else {
                Err(TypeError::NotNumeric { ty: operand })
            }
        }
    }
}

/// 加算、減算、乗算、剰余のオペランドの変換先と結果型を返す。
///
/// DECIMAL と整数の組み合わせは、共通型の規則とは別に DuckDB の DECIMAL
/// 算術の規則で型を決める。整数は DECIMAL(10, 0)、DECIMAL(19, 0)、
/// DECIMAL(38, 0) として扱う。
fn arithmetic_operation_types(
    op: BinaryOp,
    left: Type,
    right: Type,
) -> Result<BinaryTypes, TypeError> {
    if left == Type::Null && right == Type::Null {
        return Ok(BinaryTypes {
            left: Type::Null,
            right: Type::Null,
            result: Type::Null,
        });
    }
    if left == Type::Null {
        let result = arithmetic_operand_type(right)?;
        return Ok(BinaryTypes {
            left: result,
            right: result,
            result,
        });
    }
    if right == Type::Null {
        let result = arithmetic_operand_type(left)?;
        return Ok(BinaryTypes {
            left: result,
            right: result,
            result,
        });
    }
    if (left.is_decimal() && (right.is_decimal() || right.is_integer()))
        || (right.is_decimal() && left.is_integer())
    {
        return decimal_arithmetic_types(op, left, right);
    }
    let common = common_type(left, right).ok_or(TypeError::NoCommonType { left, right })?;
    if !common.is_numeric() {
        return Err(TypeError::NotNumeric { ty: common });
    }
    Ok(BinaryTypes {
        left: common,
        right: common,
        result: common,
    })
}

/// NULL と組み合わせたときの算術の型を返す。
fn arithmetic_operand_type(ty: Type) -> Result<Type, TypeError> {
    if !ty.is_numeric() {
        return Err(TypeError::NotNumeric { ty });
    }
    Ok(ty)
}

/// DECIMAL を含む算術のオペランドの変換先と結果型を返す。
fn decimal_arithmetic_types(
    op: BinaryOp,
    left: Type,
    right: Type,
) -> Result<BinaryTypes, TypeError> {
    let (left_width, left_scale) =
        decimal_dimensions(left).ok_or(TypeError::NoCommonType { left, right })?;
    let (right_width, right_scale) =
        decimal_dimensions(right).ok_or(TypeError::NoCommonType { left, right })?;
    // 整数は DECIMAL(幅, 0) へ変換し、DECIMAL はそのまま使う。
    let left_type = if left.is_decimal() {
        left
    } else {
        Type::Decimal {
            precision: left_width,
            scale: 0,
        }
    };
    let right_type = if right.is_decimal() {
        right
    } else {
        Type::Decimal {
            precision: right_width,
            scale: 0,
        }
    };
    let max_precision = u16::from(Decimal::MAX_PRECISION);
    match op {
        BinaryOp::Add | BinaryOp::Sub => {
            // 整数部は大きい方、小数部も大きい方にそろえ、桁あふれの 1 桁を足す。
            let scale = left_scale.max(right_scale);
            let integer_digits = (left_width - left_scale).max(right_width - right_scale);
            let width = (u16::from(scale) + u16::from(integer_digits) + 1).min(max_precision);
            Ok(BinaryTypes {
                left: left_type,
                right: right_type,
                result: Type::Decimal {
                    precision: width as u8,
                    scale,
                },
            })
        }
        BinaryOp::Mul => {
            // スケールの和が最大を超えると正確に表せないため、束縛時に拒否する。
            let scale = u16::from(left_scale) + u16::from(right_scale);
            if scale > max_precision {
                return Err(TypeError::DecimalScaleOutOfRange { scale });
            }
            let mut width = u16::from(left_width) + u16::from(right_width);
            // DuckDB は INT64 の範囲に収まる場合は HUGEINT への昇格を避ける。
            if width > 18 && u16::from(left_width.max(right_width)) <= 18 && scale < 18 {
                width = 18;
            }
            let width = width.min(max_precision);
            Ok(BinaryTypes {
                left: left_type,
                right: right_type,
                result: Type::Decimal {
                    precision: width as u8,
                    scale: scale as u8,
                },
            })
        }
        BinaryOp::Mod => {
            // 桁数が最大を超える場合は、DuckDB と同じく DOUBLE で計算する。
            let scale = left_scale.max(right_scale);
            let integer_digits = (left_width - left_scale).max(right_width - right_scale);
            let width = u16::from(scale) + u16::from(integer_digits);
            if width > max_precision {
                return Ok(BinaryTypes {
                    left: Type::Float64,
                    right: Type::Float64,
                    result: Type::Float64,
                });
            }
            Ok(BinaryTypes {
                left: left_type,
                right: right_type,
                result: Type::Decimal {
                    precision: width as u8,
                    scale,
                },
            })
        }
        _ => Err(TypeError::UnsupportedResultType { ty: left }),
    }
}

/// DECIMAL 算術でオペランドを DECIMAL として扱うときの幅とスケールを返す。
///
/// 整数は DuckDB と同じく、INTEGER を 10 桁、BIGINT を 19 桁、HUGEINT を
/// 38 桁のスケール 0 として扱う。
fn decimal_dimensions(ty: Type) -> Option<(u8, u8)> {
    match ty {
        Type::Decimal { precision, scale } => Some((precision, scale)),
        Type::Int32 => Some((10, 0)),
        Type::Int64 => Some((19, 0)),
        Type::Int128 => Some((38, 0)),
        _ => None,
    }
}

/// 浮動小数点の除算の結果型を返す。
fn division_result_type(left: Type, right: Type) -> Result<Type, TypeError> {
    if left == Type::Null && right == Type::Null {
        return Ok(Type::Float64);
    }
    if left == Type::Null {
        return division_result_type(right, right);
    }
    if right == Type::Null {
        return division_result_type(left, left);
    }
    if !left.is_numeric() {
        return Err(TypeError::NotNumeric { ty: left });
    }
    if !right.is_numeric() {
        return Err(TypeError::NotNumeric { ty: right });
    }
    if left == Type::Float32 && right == Type::Float32 {
        Ok(Type::Float32)
    } else {
        Ok(Type::Float64)
    }
}

/// 整数の除算の結果型を返す。
fn integer_division_result_type(left: Type, right: Type) -> Result<Type, TypeError> {
    if left == Type::Null && right == Type::Null {
        return Ok(Type::Null);
    }
    // NULL は相手の型に合わせる
    let (left, right) = match (left, right) {
        (Type::Null, other) => (other, other),
        (other, Type::Null) => (other, other),
        (left, right) => (left, right),
    };
    if left.is_integer() && right.is_integer() {
        return common_type(left, right).ok_or(TypeError::NoCommonType { left, right });
    }
    division_result_type(left, right)
}

/// DECIMAL を含む共通型を返す。
fn common_decimal_type(left: Type, right: Type) -> Option<Type> {
    match (left, right) {
        (
            Type::Decimal {
                precision: left_precision,
                scale: left_scale,
            },
            Type::Decimal {
                precision: right_precision,
                scale: right_scale,
            },
        ) => {
            let scale = left_scale.max(right_scale);
            let integer_digits = left_precision
                .saturating_sub(left_scale)
                .max(right_precision.saturating_sub(right_scale));
            let precision = u16::from(integer_digits) + u16::from(scale);
            if precision > u16::from(Decimal::MAX_PRECISION) {
                return None;
            }
            Some(Type::Decimal {
                precision: precision as u8,
                scale,
            })
        }
        (Type::Decimal { precision, scale }, Type::Int32 | Type::Int64)
        | (Type::Int32 | Type::Int64, Type::Decimal { precision, scale }) => {
            let integer_digits = match left {
                Type::Int32 | Type::Int64 => integer_digits_of(left),
                _ => integer_digits_of(right),
            };
            decimal_with_integer(precision, scale, integer_digits)
        }
        (Type::Decimal { .. }, Type::Int128) | (Type::Int128, Type::Decimal { .. }) => {
            // HUGEINT は 39 桁で DECIMAL の最大 38 桁に収まらない
            None
        }
        (Type::Decimal { .. }, Type::Float32 | Type::Float64)
        | (Type::Float32 | Type::Float64, Type::Decimal { .. }) => Some(Type::Float64),
        _ => None,
    }
}

/// 整数型の最大桁数を返す。
fn integer_digits_of(ty: Type) -> u16 {
    match ty {
        Type::Int32 => 10,
        Type::Int64 => 19,
        _ => 0,
    }
}

/// DECIMAL と整数の共通型を返す。
fn decimal_with_integer(precision: u8, scale: u8, integer_digits: u16) -> Option<Type> {
    let required = integer_digits + u16::from(scale);
    let precision = u16::from(precision).max(required);
    if precision > u16::from(Decimal::MAX_PRECISION) {
        return None;
    }
    Some(Type::Decimal {
        precision: precision as u8,
        scale,
    })
}

/// DECIMAL を含まない数値の共通型を返す。
fn common_numeric_type(left: Type, right: Type) -> Option<Type> {
    let mut best: Option<(u8, Type)> = None;
    for candidate in [
        Type::Int32,
        Type::Int64,
        Type::Int128,
        Type::Float32,
        Type::Float64,
    ] {
        let (Some(left_cost), Some(right_cost)) = (
            implicit_cast_cost(left, candidate),
            implicit_cast_cost(right, candidate),
        ) else {
            continue;
        };
        let cost = left_cost.max(right_cost);
        match best {
            Some((best_cost, _)) if best_cost <= cost => {}
            _ => best = Some((cost, candidate)),
        }
    }
    best.map(|(_, ty)| ty)
}

/// 数値型どうしの暗黙変換の費用を返す。
///
/// DuckDB の暗黙変換の費用を写す。変換できない場合は `None` を返す。
fn implicit_cast_cost(from: Type, to: Type) -> Option<u8> {
    if from == to {
        return Some(0);
    }
    match (from, to) {
        (Type::Int32, Type::Int64) => Some(101),
        (Type::Int32, Type::Int128) => Some(103),
        (Type::Int32, Type::Float32) => Some(110),
        (Type::Int32, Type::Float64) => Some(104),
        (Type::Int64, Type::Int128) => Some(103),
        (Type::Int64, Type::Float32) => Some(110),
        (Type::Int64, Type::Float64) => Some(104),
        (Type::Int128, Type::Float32) => Some(110),
        (Type::Int128, Type::Float64) => Some(104),
        (Type::Float32, Type::Float64) => Some(104),
        (Type::Null, _) => Some(0),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        TypeError, binary_operation_types, binary_result_type, common_type, explicit_cast,
        implicit_cast, unary_result_type,
    };
    use crate::operator::{BinaryOp, UnaryOp};
    use crate::types::Type;

    fn decimal(precision: u8, scale: u8) -> Type {
        Type::Decimal { precision, scale }
    }

    #[test]
    fn implicit_cast_allows_numeric_widening_and_float_promotion() {
        // 数値の拡大と浮動小数点への昇格を許可する
        for to in [
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            decimal(18, 3),
        ] {
            assert!(
                implicit_cast(Type::Int32, to),
                "INTEGER から変換できる: {to}"
            );
        }
        for to in [Type::Int128, Type::Float32, Type::Float64, decimal(18, 3)] {
            assert!(
                implicit_cast(Type::Int64, to),
                "BIGINT から変換できる: {to}"
            );
        }
        for to in [Type::Float32, Type::Float64, decimal(18, 3)] {
            assert!(
                implicit_cast(Type::Int128, to),
                "HUGEINT から変換できる: {to}"
            );
        }
        assert!(
            implicit_cast(Type::Float32, Type::Float64),
            "FLOAT は DOUBLE へ変換できる"
        );
        assert!(
            implicit_cast(decimal(2, 1), Type::Float32),
            "DECIMAL は FLOAT へ変換できる"
        );
        assert!(
            implicit_cast(decimal(2, 1), Type::Float64),
            "DECIMAL は DOUBLE へ変換できる"
        );
        assert!(
            implicit_cast(decimal(2, 1), decimal(3, 2)),
            "DECIMAL を広げられる"
        );
        assert!(
            implicit_cast(Type::Null, Type::Int32),
            "NULL は任意の型へ変換できる"
        );
    }

    #[test]
    fn implicit_cast_rejects_narrowing_and_cross_family_casts() {
        // 縮小と型の種類をまたぐ変換を拒否する
        assert!(
            !implicit_cast(Type::Int64, Type::Int32),
            "BIGINT を INTEGER へ縮小できない"
        );
        assert!(
            !implicit_cast(Type::Float64, Type::Float32),
            "DOUBLE を FLOAT へ縮小できない"
        );
        assert!(
            !implicit_cast(Type::Float64, Type::Int64),
            "DOUBLE を BIGINT へ変換できない"
        );
        assert!(
            !implicit_cast(decimal(2, 1), Type::Int32),
            "DECIMAL を INTEGER へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Varchar, Type::Int32),
            "文字列を INTEGER へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Boolean, Type::Int32),
            "真偽値を INTEGER へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Int32, Type::Varchar),
            "INTEGER を文字列へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Int32, Type::Boolean),
            "INTEGER を真偽値へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Binary, Type::Varchar),
            "バイト列を文字列へ変換できない"
        );
        assert!(
            !implicit_cast(Type::Int32, Type::Null),
            "非 NULL を NULL へ変換できない"
        );
    }

    #[test]
    fn common_type_prefers_integer_widening() {
        // 整数どうしは広い型を共通型にする
        assert_eq!(
            common_type(Type::Int32, Type::Int64),
            Some(Type::Int64),
            "INTEGER と BIGINT の共通型は BIGINT"
        );
        assert_eq!(
            common_type(Type::Int32, Type::Int128),
            Some(Type::Int128),
            "INTEGER と HUGEINT の共通型は HUGEINT"
        );
        assert_eq!(
            common_type(Type::Int64, Type::Int128),
            Some(Type::Int128),
            "BIGINT と HUGEINT の共通型は HUGEINT"
        );
    }

    #[test]
    fn common_type_promotes_integer_and_float_to_double() {
        // 整数と FLOAT の共通型は DOUBLE になる
        for integer in [Type::Int32, Type::Int64, Type::Int128] {
            assert_eq!(
                common_type(integer, Type::Float32),
                Some(Type::Float64),
                "整数と FLOAT の共通型は DOUBLE: {integer}"
            );
        }
        assert_eq!(
            common_type(Type::Float32, Type::Float64),
            Some(Type::Float64),
            "FLOAT と DOUBLE の共通型は DOUBLE"
        );
        assert_eq!(
            common_type(Type::Int32, Type::Float64),
            Some(Type::Float64),
            "INTEGER と DOUBLE の共通型は DOUBLE"
        );
    }

    #[test]
    fn common_type_handles_decimal() {
        // DECIMAL を含む共通型を桁数とスケールから決める
        assert_eq!(
            common_type(decimal(2, 1), Type::Int32),
            Some(decimal(11, 1)),
            "DECIMAL(2, 1) と INTEGER の共通型"
        );
        assert_eq!(
            common_type(decimal(2, 1), Type::Int64),
            Some(decimal(20, 1)),
            "DECIMAL(2, 1) と BIGINT の共通型"
        );
        assert_eq!(
            common_type(decimal(2, 1), Type::Float32),
            Some(Type::Float64),
            "DECIMAL と FLOAT の共通型は DOUBLE"
        );
        assert_eq!(
            common_type(decimal(2, 1), decimal(3, 2)),
            Some(decimal(3, 2)),
            "DECIMAL どうしの共通型"
        );
        assert_eq!(
            common_type(decimal(30, 20), Type::Int64),
            None,
            "38 桁を超える共通型は作らない"
        );
        assert_eq!(
            common_type(decimal(30, 20), Type::Int128),
            None,
            "HUGEINT と DECIMAL の共通型は作らない"
        );
    }

    #[test]
    fn common_type_rejects_incompatible_families() {
        // 型の種類が違う組み合わせは共通型がない
        assert_eq!(
            common_type(Type::Varchar, Type::Int32),
            None,
            "文字列と INTEGER の共通型はない"
        );
        assert_eq!(
            common_type(Type::Boolean, Type::Int32),
            None,
            "真偽値と INTEGER の共通型はない"
        );
        assert_eq!(
            common_type(Type::Binary, Type::Varchar),
            None,
            "バイト列と文字列の共通型はない"
        );
    }

    #[test]
    fn common_type_handles_null_and_same_types() {
        // NULL と同型の扱い
        assert_eq!(
            common_type(Type::Null, Type::Int32),
            Some(Type::Int32),
            "NULL と INTEGER"
        );
        assert_eq!(
            common_type(Type::Int32, Type::Null),
            Some(Type::Int32),
            "INTEGER と NULL"
        );
        assert_eq!(
            common_type(Type::Null, Type::Null),
            Some(Type::Null),
            "NULL と NULL"
        );
        assert_eq!(
            common_type(Type::Varchar, Type::Varchar),
            Some(Type::Varchar),
            "文字列どうし"
        );
        assert_eq!(
            common_type(Type::Boolean, Type::Boolean),
            Some(Type::Boolean),
            "真偽値どうし"
        );
    }

    #[test]
    fn comparison_returns_boolean() {
        // 比較の結果は BOOLEAN になる
        assert_eq!(
            binary_result_type(BinaryOp::Eq, Type::Int32, Type::Int64),
            Ok(Type::Boolean),
            "INTEGER と BIGINT の比較"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Lt, decimal(2, 1), Type::Int32),
            Ok(Type::Boolean),
            "DECIMAL と INTEGER の比較"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Gt, Type::Varchar, Type::Varchar),
            Ok(Type::Boolean),
            "文字列の比較"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Eq, Type::Null, Type::Null),
            Ok(Type::Boolean),
            "NULL と NULL の比較"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Eq, Type::Boolean, Type::Int32),
            Err(TypeError::NoCommonType {
                left: Type::Boolean,
                right: Type::Int32,
            }),
            "真偽値と INTEGER は比較できない"
        );
    }

    #[test]
    fn logical_operators_require_boolean() {
        // 論理演算子は真偽値と NULL だけを受け付ける
        assert_eq!(
            binary_result_type(BinaryOp::And, Type::Boolean, Type::Boolean),
            Ok(Type::Boolean),
            "真偽値どうしの論理積"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Or, Type::Boolean, Type::Null),
            Ok(Type::Boolean),
            "真偽値と NULL の論理和"
        );
        assert_eq!(
            binary_result_type(BinaryOp::And, Type::Boolean, Type::Int32),
            Err(TypeError::NotBoolean { ty: Type::Int32 }),
            "INTEGER は論理演算に使えない"
        );
    }

    #[test]
    fn arithmetic_promotes_types() {
        // 算術の型昇格
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Int32, Type::Int32),
            Ok(Type::Int32),
            "INTEGER と INTEGER の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Int32, Type::Int64),
            Ok(Type::Int64),
            "INTEGER と BIGINT の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Int32, Type::Float32),
            Ok(Type::Float64),
            "INTEGER と FLOAT の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Float32, Type::Float32),
            Ok(Type::Float32),
            "FLOAT と FLOAT の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Int32, Type::Null),
            Ok(Type::Int32),
            "INTEGER と NULL の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Null, Type::Null),
            Ok(Type::Null),
            "NULL と NULL の加算"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Int32, decimal(2, 1)),
            Ok(decimal(12, 1)),
            "INTEGER と DECIMAL の加算は DECIMAL"
        );
    }

    #[test]
    fn decimal_arithmetic_uses_duckdb_rules() {
        // DECIMAL の算術は DuckDB 2.0.1 の桁数とスケールの規則に合わせる
        assert_eq!(
            binary_result_type(BinaryOp::Add, decimal(10, 2), Type::Int64),
            Ok(decimal(22, 2)),
            "DECIMAL と BIGINT の加算は整数部の大きい方に 1 桁足す"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, decimal(10, 2), Type::Int128),
            Ok(decimal(38, 2)),
            "DECIMAL と HUGEINT の加算は 38 桁に収める"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, decimal(18, 3), decimal(10, 3)),
            Ok(decimal(19, 3)),
            "DECIMAL どうしの加算は整数部とスケールをそろえて 1 桁足す"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mul, decimal(10, 2), decimal(10, 2)),
            Ok(decimal(18, 4)),
            "DECIMAL どうしの乗算は 18 桁クランプ"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mul, decimal(18, 0), decimal(18, 0)),
            Ok(decimal(18, 0)),
            "スケール 0 の乗算は 18 桁クランプ"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mul, decimal(10, 2), Type::Int128),
            Ok(decimal(38, 2)),
            "DECIMAL と HUGEINT の乗算は 38 桁に収める"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mul, decimal(38, 20), decimal(38, 20)),
            Err(TypeError::DecimalScaleOutOfRange { scale: 40 }),
            "スケールの和が 38 を超える乗算は束縛時に拒否する"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mod, decimal(10, 2), Type::Int64),
            Ok(decimal(21, 2)),
            "DECIMAL と BIGINT の剰余"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mod, decimal(38, 20), Type::Int128),
            Ok(Type::Float64),
            "桁数が 38 を超える剰余は DOUBLE にする"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Add, decimal(2, 1), Type::Null),
            Ok(decimal(2, 1)),
            "DECIMAL と NULL の加算は DECIMAL の型を保つ"
        );
        // 乗算ではオペランドのスケールを保つ。結果型へ変換すると値がずれるため。
        assert_eq!(
            binary_operation_types(BinaryOp::Mul, decimal(2, 1), decimal(2, 1)),
            Ok(super::BinaryTypes {
                left: decimal(2, 1),
                right: decimal(2, 1),
                result: decimal(4, 2),
            }),
            "乗算のオペランドは元のスケールのまま"
        );
        assert_eq!(
            binary_operation_types(BinaryOp::Mul, Type::Int64, decimal(2, 1)),
            Ok(super::BinaryTypes {
                left: decimal(19, 0),
                right: decimal(2, 1),
                result: decimal(21, 1),
            }),
            "整数は DECIMAL(幅, 0) へ変換する"
        );
    }

    #[test]
    fn division_returns_floating_point() {
        // 除算の結果型
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Int32, Type::Int32),
            Ok(Type::Float64),
            "INTEGER と INTEGER の除算は DOUBLE"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Float32, Type::Float32),
            Ok(Type::Float32),
            "FLOAT と FLOAT の除算は FLOAT"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Float32, Type::Int32),
            Ok(Type::Float64),
            "FLOAT と INTEGER の除算は DOUBLE"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, decimal(2, 1), Type::Int32),
            Ok(Type::Float64),
            "DECIMAL と INTEGER の除算は DOUBLE"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Int32, Type::Null),
            Ok(Type::Float64),
            "INTEGER と NULL の除算は DOUBLE"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Null, Type::Float32),
            Ok(Type::Float32),
            "NULL と FLOAT の除算は FLOAT"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Div, Type::Null, Type::Null),
            Ok(Type::Float64),
            "NULL と NULL の除算は DOUBLE"
        );
    }

    #[test]
    fn integer_division_keeps_integer_type() {
        // 整数除算の結果型
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Int32, Type::Int32),
            Ok(Type::Int32),
            "INTEGER と INTEGER の整数除算は INTEGER"
        );
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Int32, Type::Int64),
            Ok(Type::Int64),
            "INTEGER と BIGINT の整数除算は BIGINT"
        );
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Float32, Type::Float32),
            Ok(Type::Float32),
            "FLOAT と FLOAT の整数除算は FLOAT"
        );
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Int32, Type::Float32),
            Ok(Type::Float64),
            "INTEGER と FLOAT の整数除算は DOUBLE"
        );
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Int32, Type::Null),
            Ok(Type::Int32),
            "INTEGER と NULL の整数除算は INTEGER"
        );
        assert_eq!(
            binary_result_type(BinaryOp::IntDiv, Type::Null, Type::Null),
            Ok(Type::Null),
            "NULL と NULL の整数除算は NULL"
        );
    }

    #[test]
    fn modulo_follows_arithmetic_and_supports_decimal() {
        // 剰余の型
        assert_eq!(
            binary_result_type(BinaryOp::Mod, Type::Int32, Type::Int32),
            Ok(Type::Int32),
            "INTEGER と INTEGER の剰余"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mod, Type::Int32, Type::Float32),
            Ok(Type::Float64),
            "INTEGER と FLOAT の剰余"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Mod, Type::Int32, decimal(2, 1)),
            Ok(decimal(11, 1)),
            "INTEGER と DECIMAL の剰余は DECIMAL"
        );
    }

    #[test]
    fn unary_operators() {
        // 単項演算の型
        assert_eq!(
            unary_result_type(UnaryOp::Not, Type::Boolean),
            Ok(Type::Boolean),
            "真偽値の否定"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Not, Type::Null),
            Ok(Type::Boolean),
            "NULL の否定"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Not, Type::Int32),
            Err(TypeError::NotBoolean { ty: Type::Int32 }),
            "INTEGER は否定できない"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Neg, Type::Int32),
            Ok(Type::Int32),
            "INTEGER の符号反転"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Neg, decimal(2, 1)),
            Ok(decimal(2, 1)),
            "DECIMAL の符号反転"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Neg, Type::Varchar),
            Err(TypeError::NotNumeric { ty: Type::Varchar }),
            "文字列の符号反転は拒否する"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Plus, Type::Float64),
            Ok(Type::Float64),
            "DOUBLE の単項加算"
        );
        assert_eq!(
            unary_result_type(UnaryOp::Plus, Type::Null),
            Ok(Type::Null),
            "NULL の単項加算"
        );
    }

    #[test]
    fn temporal_casts_follow_duckdb_rules() {
        // TIMESTAMP から TIMESTAMPTZ は暗黙に変換でき、逆向きは明示変換だけにする
        assert!(
            implicit_cast(Type::Timestamp, Type::Timestamptz),
            "TIMESTAMP は TIMESTAMPTZ へ暗黙に変換できる"
        );
        assert!(
            !implicit_cast(Type::Timestamptz, Type::Timestamp),
            "TIMESTAMPTZ は TIMESTAMP へ暗黙に変換できない"
        );
        // DATE は真夜中の TIMESTAMP として暗黙に変換できる。逆向きと TIME は変換しない
        assert!(
            implicit_cast(Type::Date, Type::Timestamp),
            "DATE は TIMESTAMP へ暗黙に変換できる"
        );
        assert!(
            implicit_cast(Type::Date, Type::Timestamptz),
            "DATE は TIMESTAMPTZ へ暗黙に変換できる"
        );
        assert!(
            !implicit_cast(Type::Timestamp, Type::Date),
            "TIMESTAMP は DATE へ暗黙に変換できない"
        );
        assert!(
            !implicit_cast(Type::Time, Type::Timestamp),
            "TIME は TIMESTAMP へ暗黙に変換できない"
        );
        // 文字列と時間型の暗黙変換は追加しない
        for (from, to) in [
            (Type::Varchar, Type::Timestamp),
            (Type::Timestamp, Type::Varchar),
            (Type::Varchar, Type::Timestamptz),
            (Type::Timestamptz, Type::Varchar),
        ] {
            assert!(
                !implicit_cast(from, to),
                "文字列と時間型は暗黙に変換できない: {from} -> {to}"
            );
        }
        // 文字列と時間型の相互変換と、時間型どうしの変換は明示変換で許可する
        for (from, to) in [
            (Type::Varchar, Type::Timestamp),
            (Type::Timestamp, Type::Varchar),
            (Type::Varchar, Type::Timestamptz),
            (Type::Timestamptz, Type::Varchar),
            (Type::Timestamp, Type::Timestamptz),
            (Type::Timestamptz, Type::Timestamp),
            (Type::Varchar, Type::Date),
            (Type::Date, Type::Varchar),
            (Type::Varchar, Type::Time),
            (Type::Time, Type::Varchar),
            (Type::Date, Type::Timestamp),
            (Type::Date, Type::Timestamptz),
            (Type::Timestamp, Type::Date),
            (Type::Timestamptz, Type::Date),
            (Type::Timestamp, Type::Time),
        ] {
            assert!(explicit_cast(from, to), "明示変換できる: {from} -> {to}");
        }
        for (from, to) in [
            (Type::Timestamptz, Type::Time),
            (Type::Time, Type::Timestamp),
            (Type::Date, Type::Time),
            (Type::Time, Type::Date),
        ] {
            assert!(!explicit_cast(from, to), "明示変換できない: {from} -> {to}");
        }
        // 共通型は TIMESTAMPTZ にそろえる
        assert_eq!(
            common_type(Type::Timestamp, Type::Timestamptz),
            Some(Type::Timestamptz),
            "TIMESTAMP と TIMESTAMPTZ の共通型は TIMESTAMPTZ"
        );
        assert_eq!(
            common_type(Type::Timestamptz, Type::Timestamp),
            Some(Type::Timestamptz),
            "TIMESTAMPTZ と TIMESTAMP の共通型は TIMESTAMPTZ"
        );
        assert_eq!(
            common_type(Type::Date, Type::Timestamp),
            Some(Type::Timestamp),
            "DATE と TIMESTAMP の共通型は TIMESTAMP"
        );
        assert_eq!(
            common_type(Type::Date, Type::Timestamptz),
            Some(Type::Timestamptz),
            "DATE と TIMESTAMPTZ の共通型は TIMESTAMPTZ"
        );
        assert_eq!(
            common_type(Type::Date, Type::Time),
            None,
            "DATE と TIME の共通型はない"
        );
        assert_eq!(
            common_type(Type::Time, Type::Timestamp),
            None,
            "TIME と TIMESTAMP の共通型はない"
        );
        assert_eq!(
            common_type(Type::Timestamp, Type::Int64),
            None,
            "時間型と整数の共通型はない"
        );
        assert_eq!(
            common_type(Type::Timestamptz, Type::Varchar),
            None,
            "時間型と文字列の共通型はない"
        );
        // 混在した比較は TIMESTAMPTZ へ CAST される
        assert_eq!(
            binary_result_type(BinaryOp::Lt, Type::Timestamp, Type::Timestamptz),
            Ok(Type::Boolean),
            "TIMESTAMP と TIMESTAMPTZ を比較できる"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Lt, Type::Date, Type::Timestamp),
            Ok(Type::Boolean),
            "DATE と TIMESTAMP を比較できる"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Lt, Type::Date, Type::Timestamptz),
            Ok(Type::Boolean),
            "DATE と TIMESTAMPTZ を比較できる"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Lt, Type::Time, Type::Time),
            Ok(Type::Boolean),
            "TIME どうしを比較できる"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Lt, Type::Date, Type::Time),
            Err(TypeError::NoCommonType {
                left: Type::Date,
                right: Type::Time,
            }),
            "DATE と TIME は比較できない"
        );
        // 時間型の算術演算と連結は未対応のまま拒否する
        assert_eq!(
            binary_result_type(BinaryOp::Add, Type::Timestamp, Type::Timestamp),
            Err(TypeError::NotNumeric {
                ty: Type::Timestamp,
            }),
            "時間型の加算は拒否する"
        );
        assert_eq!(
            binary_result_type(BinaryOp::Concat, Type::Timestamp, Type::Varchar),
            Err(TypeError::UnsupportedConcatOperands {
                left: Type::Timestamp,
                right: Type::Varchar,
            }),
            "時間型の連結は拒否する"
        );
    }
}

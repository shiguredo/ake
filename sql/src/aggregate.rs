//! SQL の集計関数。

use core::fmt;

use crate::cast::TypeError;
use crate::types::Type;

/// 集計関数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// 行数。
    Count,
    /// 合計。
    Sum,
    /// 最小値。
    Min,
    /// 最大値。
    Max,
    /// 平均。
    Avg,
}

impl AggregateFunction {
    /// 関数名から集計関数を返す。
    ///
    /// 大文字小文字を無視する。`mean` は `avg` の別名として扱う。
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("count") {
            Some(Self::Count)
        } else if name.eq_ignore_ascii_case("sum") {
            Some(Self::Sum)
        } else if name.eq_ignore_ascii_case("min") {
            Some(Self::Min)
        } else if name.eq_ignore_ascii_case("max") {
            Some(Self::Max)
        } else if name.eq_ignore_ascii_case("avg") || name.eq_ignore_ascii_case("mean") {
            Some(Self::Avg)
        } else {
            None
        }
    }

    /// 関数名を返す。
    pub fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
        }
    }

    /// 引数の型から結果型を返す。
    ///
    /// DECIMAL を返す集計は v1 では拒否する。`avg` は DECIMAL でも DOUBLE を
    /// 返すので許可する。
    pub fn return_type(self, argument: Type) -> Result<Type, TypeError> {
        match self {
            Self::Count => Ok(Type::Int64),
            Self::Sum => match argument {
                Type::Boolean | Type::Int32 | Type::Int64 | Type::Int128 | Type::Null => {
                    Ok(Type::Int128)
                }
                Type::Float32 | Type::Float64 => Ok(Type::Float64),
                Type::Decimal { .. } | Type::Varchar | Type::Binary => {
                    Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: argument,
                    })
                }
            },
            Self::Avg => match argument {
                Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64
                | Type::Decimal { .. }
                | Type::Null => Ok(Type::Float64),
                Type::Boolean | Type::Varchar | Type::Binary => {
                    Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: argument,
                    })
                }
            },
            Self::Min | Self::Max => match argument {
                Type::Boolean
                | Type::Int32
                | Type::Int64
                | Type::Int128
                | Type::Float32
                | Type::Float64
                | Type::Varchar
                | Type::Binary
                | Type::Null => Ok(argument),
                Type::Decimal { .. } => Err(TypeError::UnsupportedAggregateArgument {
                    function: self.name(),
                    ty: argument,
                }),
            },
        }
    }
}

impl fmt::Display for AggregateFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::AggregateFunction;
    use crate::cast::TypeError;
    use crate::types::Type;

    fn decimal(precision: u8, scale: u8) -> Type {
        Type::Decimal { precision, scale }
    }

    #[test]
    fn from_name_is_case_insensitive_and_accepts_mean() {
        // 関数名の解決
        assert_eq!(
            AggregateFunction::from_name("count"),
            Some(AggregateFunction::Count),
            "count を解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("SUM"),
            Some(AggregateFunction::Sum),
            "大文字の SUM を解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("mean"),
            Some(AggregateFunction::Avg),
            "mean は avg の別名として解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("median"),
            None,
            "未対応の集計関数は None"
        );
    }

    #[test]
    fn count_returns_bigint() {
        // count は BIGINT を返す
        for ty in [Type::Int32, Type::Varchar, Type::Null, decimal(18, 3)] {
            assert_eq!(
                AggregateFunction::Count.return_type(ty),
                Ok(Type::Int64),
                "count は BIGINT を返す: {ty}"
            );
        }
    }

    #[test]
    fn sum_returns_hugeint_for_integer_and_boolean() {
        // 整数と真偽値の sum は HUGEINT を返す
        for ty in [
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Boolean,
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::Sum.return_type(ty),
                Ok(Type::Int128),
                "sum は HUGEINT を返す: {ty}"
            );
        }
    }

    #[test]
    fn sum_returns_double_for_float_and_rejects_decimal() {
        // 浮動小数点の sum は DOUBLE、DECIMAL の sum は拒否する
        for ty in [Type::Float32, Type::Float64] {
            assert_eq!(
                AggregateFunction::Sum.return_type(ty),
                Ok(Type::Float64),
                "sum は DOUBLE を返す: {ty}"
            );
        }
        assert_eq!(
            AggregateFunction::Sum.return_type(decimal(2, 1)),
            Err(TypeError::UnsupportedAggregateArgument {
                function: "sum",
                ty: decimal(2, 1),
            }),
            "DECIMAL の sum は拒否する"
        );
        assert_eq!(
            AggregateFunction::Sum.return_type(Type::Varchar),
            Err(TypeError::UnsupportedAggregateArgument {
                function: "sum",
                ty: Type::Varchar,
            }),
            "文字列の sum は拒否する"
        );
    }

    #[test]
    fn avg_returns_double_and_rejects_boolean_and_string() {
        // avg は DOUBLE を返し、真偽値と文字列は拒否する
        for ty in [
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            decimal(2, 1),
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::Avg.return_type(ty),
                Ok(Type::Float64),
                "avg は DOUBLE を返す: {ty}"
            );
        }
        for ty in [Type::Boolean, Type::Varchar, Type::Binary] {
            assert_eq!(
                AggregateFunction::Avg.return_type(ty),
                Err(TypeError::UnsupportedAggregateArgument {
                    function: "avg",
                    ty,
                }),
                "avg は引数型を拒否する: {ty}"
            );
        }
    }

    #[test]
    fn min_and_max_keep_the_argument_type_and_reject_decimal() {
        // min と max は引数と同じ型を返し、DECIMAL は拒否する
        for ty in [
            Type::Boolean,
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            Type::Varchar,
            Type::Binary,
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::Min.return_type(ty),
                Ok(ty),
                "min は引数と同じ型を返す: {ty}"
            );
            assert_eq!(
                AggregateFunction::Max.return_type(ty),
                Ok(ty),
                "max は引数と同じ型を返す: {ty}"
            );
        }
        assert_eq!(
            AggregateFunction::Min.return_type(decimal(2, 1)),
            Err(TypeError::UnsupportedAggregateArgument {
                function: "min",
                ty: decimal(2, 1),
            }),
            "DECIMAL の min は拒否する"
        );
    }
}

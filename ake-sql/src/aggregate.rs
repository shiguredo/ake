//! SQL の集計関数。

use core::fmt;

use crate::cast::TypeError;
use crate::decimal::Decimal;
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
    /// 最大の値を持つ行の arg を返す。
    ArgMax,
    /// 最小の値を持つ行の arg を返す。
    ArgMin,
    /// 中央値。
    Median,
    /// 補間ありの分位点。
    QuantileCont,
    /// 補間なしの分位点。
    QuantileDisc,
    /// 文字列の連結。
    StringAgg,
}

impl AggregateFunction {
    /// 関数名から集計関数を返す。
    ///
    /// 大文字小文字を無視する。`mean` は `avg` の別名として扱う。
    /// `argmax` と `max_by` は `arg_max`、`argmin` と `min_by` は
    /// `arg_min` の別名として扱う。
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
        } else if name.eq_ignore_ascii_case("arg_max")
            || name.eq_ignore_ascii_case("argmax")
            || name.eq_ignore_ascii_case("max_by")
        {
            Some(Self::ArgMax)
        } else if name.eq_ignore_ascii_case("arg_min")
            || name.eq_ignore_ascii_case("argmin")
            || name.eq_ignore_ascii_case("min_by")
        {
            Some(Self::ArgMin)
        } else if name.eq_ignore_ascii_case("median") {
            Some(Self::Median)
        } else if name.eq_ignore_ascii_case("quantile_cont") {
            Some(Self::QuantileCont)
        } else if name.eq_ignore_ascii_case("quantile_disc")
            || name.eq_ignore_ascii_case("quantile")
        {
            Some(Self::QuantileDisc)
        } else if name.eq_ignore_ascii_case("string_agg") {
            Some(Self::StringAgg)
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
            Self::ArgMax => "arg_max",
            Self::ArgMin => "arg_min",
            Self::Median => "median",
            Self::QuantileCont => "quantile_cont",
            Self::QuantileDisc => "quantile_disc",
            Self::StringAgg => "string_agg",
        }
    }

    /// 式の引数の数を返す。
    ///
    /// `count(*)` の `*` は式の引数として扱わない。呼び出し側は `*` を
    /// 別に判定する。
    pub fn argument_count(self) -> usize {
        match self {
            Self::ArgMax
            | Self::ArgMin
            | Self::QuantileCont
            | Self::QuantileDisc
            | Self::StringAgg => 2,
            Self::Count | Self::Sum | Self::Min | Self::Max | Self::Avg | Self::Median => 1,
        }
    }

    /// 引数の型から結果型を返す。
    ///
    /// `sum` は DECIMAL を `DECIMAL(38, スケール)` で返す。`avg` は DECIMAL でも
    /// DOUBLE を返す。`arg_max` と `arg_min` は `arg` の型を返す。`val` は
    /// `min` と `max` と同じ順序付け可能な型だけを許可する。`count(*)` は
    /// 引数なしで表す。
    pub fn return_type(self, arguments: &[Type]) -> Result<Type, TypeError> {
        let expected = self.argument_count();
        let actual = arguments.len();
        let valid_count = if self == Self::Count {
            actual == 0 || actual == expected
        } else {
            actual == expected
        };
        if !valid_count {
            return Err(TypeError::InvalidAggregateArgumentCount {
                function: self.name(),
                expected,
                actual,
            });
        }
        match self {
            Self::Count => Ok(Type::Int64),
            Self::Sum => {
                let argument = arguments[0];
                match argument {
                    Type::Boolean | Type::Int32 | Type::Int64 | Type::Int128 | Type::Null => {
                        Ok(Type::Int128)
                    }
                    Type::Float32 | Type::Float64 => Ok(Type::Float64),
                    Type::Decimal { scale, .. } => Ok(Type::Decimal {
                        precision: Decimal::MAX_PRECISION,
                        scale,
                    }),
                    Type::Varchar
                    | Type::Binary
                    | Type::Timestamp
                    | Type::Timestamptz
                    | Type::Date
                    | Type::Time
                    | Type::Interval
                    | Type::List(_) => Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: argument,
                    }),
                }
            }
            Self::Avg => {
                let argument = arguments[0];
                match argument {
                    Type::Int32
                    | Type::Int64
                    | Type::Int128
                    | Type::Float32
                    | Type::Float64
                    | Type::Decimal { .. }
                    | Type::Null => Ok(Type::Float64),
                    Type::Interval => Ok(Type::Interval),
                    Type::Boolean
                    | Type::Varchar
                    | Type::Binary
                    | Type::Timestamp
                    | Type::Timestamptz
                    | Type::Date
                    | Type::Time
                    | Type::List(_) => Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: argument,
                    }),
                }
            }
            Self::Min | Self::Max => {
                let argument = arguments[0];
                if is_orderable(argument) {
                    Ok(argument)
                } else {
                    Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: argument,
                    })
                }
            }
            Self::ArgMax | Self::ArgMin => {
                let arg = arguments[0];
                let value = arguments[1];
                if !is_orderable(value) {
                    return Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: value,
                    });
                }
                Ok(arg)
            }
            Self::Median => {
                let argument = arguments[0];
                match argument {
                    Type::Int32 | Type::Int64 | Type::Int128 | Type::Float64 | Type::Null => {
                        Ok(Type::Float64)
                    }
                    Type::Float32 => Ok(Type::Float32),
                    other => Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: other,
                    }),
                }
            }
            Self::QuantileCont | Self::QuantileDisc => {
                let argument = arguments[0];
                let position = arguments[1];
                if !(position.is_numeric() || position == Type::Null) {
                    return Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: position,
                    });
                }
                match argument {
                    Type::Int32 | Type::Int64 | Type::Int128 | Type::Float64 | Type::Null => {
                        Ok(if self == Self::QuantileDisc {
                            argument
                        } else {
                            Type::Float64
                        })
                    }
                    Type::Float32 => Ok(Type::Float32),
                    other => Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: other,
                    }),
                }
            }
            Self::StringAgg => {
                let separator = arguments[1];
                if !matches!(separator, Type::Varchar | Type::Null) {
                    return Err(TypeError::UnsupportedAggregateArgument {
                        function: self.name(),
                        ty: separator,
                    });
                }
                Ok(Type::Varchar)
            }
        }
    }
}

/// 並び替えに使える型かどうかを返す。
fn is_orderable(ty: Type) -> bool {
    matches!(
        ty,
        Type::Boolean
            | Type::Int32
            | Type::Int64
            | Type::Int128
            | Type::Float32
            | Type::Float64
            | Type::Decimal { .. }
            | Type::Varchar
            | Type::Binary
            | Type::Timestamp
            | Type::Timestamptz
            | Type::Date
            | Type::Time
            | Type::Interval
            | Type::Null
    )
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
            Some(AggregateFunction::Median),
            "median を解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("quantile_cont"),
            Some(AggregateFunction::QuantileCont),
            "quantile_cont を解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("quantile_disc"),
            Some(AggregateFunction::QuantileDisc),
            "quantile_disc を解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("quantile"),
            Some(AggregateFunction::QuantileDisc),
            "quantile は quantile_disc の別名として解決する"
        );
        assert_eq!(
            AggregateFunction::from_name("unknown_aggregate"),
            None,
            "未対応の集計関数は None"
        );
    }

    #[test]
    fn count_returns_bigint() {
        // count は BIGINT を返す
        for ty in [Type::Int32, Type::Varchar, Type::Null, decimal(18, 3)] {
            assert_eq!(
                AggregateFunction::Count.return_type(&[ty]),
                Ok(Type::Int64),
                "count は BIGINT を返す: {ty}"
            );
        }
        assert_eq!(
            AggregateFunction::Count.return_type(&[]),
            Ok(Type::Int64),
            "count(*) は引数なしで BIGINT を返す"
        );
    }

    #[test]
    fn from_name_accepts_arg_extreme_aliases() {
        // arg_max と arg_min の別名を解決する
        for name in ["arg_max", "ARGMAX", "max_by", "Max_By"] {
            assert_eq!(
                AggregateFunction::from_name(name),
                Some(AggregateFunction::ArgMax),
                "arg_max の別名として解決する: {name}"
            );
        }
        for name in ["arg_min", "ARGMIN", "min_by", "Min_By"] {
            assert_eq!(
                AggregateFunction::from_name(name),
                Some(AggregateFunction::ArgMin),
                "arg_min の別名として解決する: {name}"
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
                AggregateFunction::Sum.return_type(&[ty]),
                Ok(Type::Int128),
                "sum は HUGEINT を返す: {ty}"
            );
        }
    }

    #[test]
    fn sum_returns_double_for_float_and_decimal_for_decimal() {
        // 浮動小数点の sum は DOUBLE、DECIMAL の sum は DECIMAL(38, スケール)
        for ty in [Type::Float32, Type::Float64] {
            assert_eq!(
                AggregateFunction::Sum.return_type(&[ty]),
                Ok(Type::Float64),
                "sum は DOUBLE を返す: {ty}"
            );
        }
        assert_eq!(
            AggregateFunction::Sum.return_type(&[decimal(2, 1)]),
            Ok(decimal(38, 1)),
            "DECIMAL の sum は 38 桁の DECIMAL を返す"
        );
        assert_eq!(
            AggregateFunction::Sum.return_type(&[Type::Varchar]),
            Err(TypeError::UnsupportedAggregateArgument {
                function: "sum",
                ty: Type::Varchar,
            }),
            "文字列の sum は拒否する"
        );
        for ty in [Type::Timestamp, Type::Timestamptz, Type::Date, Type::Time] {
            assert_eq!(
                AggregateFunction::Sum.return_type(&[ty]),
                Err(TypeError::UnsupportedAggregateArgument {
                    function: "sum",
                    ty,
                }),
                "時間型の sum は拒否する: {ty}"
            );
        }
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
                AggregateFunction::Avg.return_type(&[ty]),
                Ok(Type::Float64),
                "avg は DOUBLE を返す: {ty}"
            );
        }
        for ty in [
            Type::Boolean,
            Type::Varchar,
            Type::Binary,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Date,
            Type::Time,
        ] {
            assert_eq!(
                AggregateFunction::Avg.return_type(&[ty]),
                Err(TypeError::UnsupportedAggregateArgument {
                    function: "avg",
                    ty,
                }),
                "avg は引数型を拒否する: {ty}"
            );
        }
    }

    #[test]
    fn min_and_max_keep_the_argument_type() {
        // min と max は引数と同じ型を返す
        for ty in [
            Type::Boolean,
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            Type::Varchar,
            Type::Binary,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Date,
            Type::Time,
            decimal(2, 1),
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::Min.return_type(&[ty]),
                Ok(ty),
                "min は引数と同じ型を返す: {ty}"
            );
            assert_eq!(
                AggregateFunction::Max.return_type(&[ty]),
                Ok(ty),
                "max は引数と同じ型を返す: {ty}"
            );
        }
    }

    #[test]
    fn arg_max_and_arg_min_return_the_arg_type() {
        // arg_max と arg_min は arg と同じ型を返す
        for ty in [
            Type::Boolean,
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            Type::Varchar,
            Type::Binary,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Date,
            Type::Time,
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::ArgMax.return_type(&[ty, Type::Int32]),
                Ok(ty),
                "arg_max は arg と同じ型を返す: {ty}"
            );
            assert_eq!(
                AggregateFunction::ArgMin.return_type(&[ty, Type::Int32]),
                Ok(ty),
                "arg_min は arg と同じ型を返す: {ty}"
            );
        }
    }

    #[test]
    fn arg_max_and_arg_min_accept_orderable_values() {
        // val には min と max と同じ順序付け可能な型を許可する
        for ty in [
            Type::Boolean,
            Type::Int32,
            Type::Int64,
            Type::Int128,
            Type::Float32,
            Type::Float64,
            Type::Varchar,
            Type::Binary,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Date,
            Type::Time,
            Type::Null,
        ] {
            assert_eq!(
                AggregateFunction::ArgMax.return_type(&[Type::Varchar, ty]),
                Ok(Type::Varchar),
                "arg_max は val の型を許可する: {ty}"
            );
            assert_eq!(
                AggregateFunction::ArgMin.return_type(&[Type::Varchar, ty]),
                Ok(Type::Varchar),
                "arg_min は val の型を許可する: {ty}"
            );
        }
    }

    #[test]
    fn arg_max_and_arg_min_accept_decimal() {
        // arg と val に DECIMAL も使える
        for function in [AggregateFunction::ArgMax, AggregateFunction::ArgMin] {
            assert_eq!(
                function.return_type(&[decimal(2, 1), Type::Int32]),
                Ok(decimal(2, 1)),
                "DECIMAL の arg を返す: {}",
                function.name()
            );
            assert_eq!(
                function.return_type(&[Type::Varchar, decimal(2, 1)]),
                Ok(Type::Varchar),
                "DECIMAL の val を並び順に使える: {}",
                function.name()
            );
        }
    }

    #[test]
    fn return_type_checks_argument_count() {
        // 集計ごとの引数の数を確かめる
        assert_eq!(
            AggregateFunction::Count.return_type(&[Type::Int32, Type::Int32]),
            Err(TypeError::InvalidAggregateArgumentCount {
                function: "count",
                expected: 1,
                actual: 2,
            }),
            "count は 2 引数を拒否する"
        );
        assert_eq!(
            AggregateFunction::Sum.return_type(&[]),
            Err(TypeError::InvalidAggregateArgumentCount {
                function: "sum",
                expected: 1,
                actual: 0,
            }),
            "sum は引数なしを拒否する"
        );
        assert_eq!(
            AggregateFunction::ArgMax.return_type(&[Type::Varchar]),
            Err(TypeError::InvalidAggregateArgumentCount {
                function: "arg_max",
                expected: 2,
                actual: 1,
            }),
            "arg_max は 1 引数を拒否する"
        );
        assert_eq!(
            AggregateFunction::ArgMin.return_type(&[Type::Varchar, Type::Int32, Type::Int32]),
            Err(TypeError::InvalidAggregateArgumentCount {
                function: "arg_min",
                expected: 2,
                actual: 3,
            }),
            "arg_min は 3 引数を拒否する"
        );
    }
}

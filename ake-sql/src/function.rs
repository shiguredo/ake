//! スカラー関数の定義と評価。

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt;

use crate::cast::TypeError;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::json_functions;
use crate::regex_functions;
use crate::time;
use crate::types::Type;
use crate::value::Value;

/// スカラー関数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunction {
    /// 文字列を小文字にする。
    Lower,
    /// 文字列を大文字にする。
    Upper,
    /// 文字列の文字数を返す。
    Length,
    /// 区切り文字で分割した指定位置の文字列を返す。
    SplitPart,
    /// JSON からパスで選んだ値を JSON 表記で返す。
    JsonExtract,
    /// JSON からパスで選んだ値を文字列で返す。
    JsonExtractString,
    /// 正規表現が入力のどこかに一致するかどうかを返す。
    RegexpMatches,
    /// 正規表現が入力全体に一致するかどうかを返す。
    RegexpFullMatch,
    /// 正規表現のキャプチャグループを取り出す。
    RegexpExtract,
    /// マイクロ秒のエポック値と日時を相互に変換する。
    EpochMs,
    /// 秒を TIMESTAMPTZ へ変換する。
    ToTimestamp,
    /// 年、月、日、時、分、秒、またはマイクロ秒から TIMESTAMP を作る。
    MakeTimestamp,
    /// 年、月、日から DATE を作る。
    MakeDate,
    /// 時、分、秒から TIME を作る。
    MakeTime,
    /// 日時の月の末日を DATE で返す。
    LastDay,
    /// 日時を指定した単位で切り捨てる。
    DateTrunc,
    /// 日時から指定した成分を取り出す。
    DatePart,
    /// 2 つの日時の差を単位ごとに数える。
    DateDiff,
    /// 2 つの日時の間に完了した単位の数を数える。
    DateSub,
    /// 日時を書式に従って文字列へ整形する。
    Strftime,
    /// 文字列を書式に従って日時へ解析する。
    Strptime,
    /// 文字列を書式に従って日時へ解析し、失敗時は NULL を返す。
    TryStrptime,
    /// 日時から 1 つの成分を取り出す関数。
    DateComponent(DateComponent),
}

/// 日時から 1 つの成分を取り出す関数。
///
/// DuckDB の `year`、`month`、`dayname` などをまとめる。`date_part` のように
/// 単位を文字列で渡すのではなく、関数名そのものが単位を表す。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateComponent {
    /// 年。
    Year,
    /// 四半期。
    Quarter,
    /// 月。
    Month,
    /// ISO 週。
    Week,
    /// ISO 週 (`week` の別名)。
    WeekOfYear,
    /// 日。
    Day,
    /// 日 (`day` の別名)。
    DayOfMonth,
    /// 時。
    Hour,
    /// 分。
    Minute,
    /// 秒。
    Second,
    /// 秒の分を含むミリ秒。
    Millisecond,
    /// 秒の分を含むマイクロ秒。
    Microsecond,
    /// 秒の分を含むナノ秒。
    Nanosecond,
    /// 曜日。日曜を 0 とする。
    DayOfWeek,
    /// 曜日 (`dayofweek` の別名)。
    Weekday,
    /// 年初からの日数。
    DayOfYear,
    /// ISO の曜日。月曜を 1 とする。
    IsoDayOfWeek,
    /// ISO の年。
    IsoYear,
    /// 世紀。
    Century,
    /// 十年。
    Decade,
    /// 千年紀。
    Millennium,
    /// 紀元後は 1、紀元前は 0。
    Era,
    /// 1970-01-01 00:00:00 からの秒数。小数を含む。
    Epoch,
    /// 1970-01-01 00:00:00 からのマイクロ秒数。
    EpochUs,
    /// 1970-01-01 00:00:00 からのナノ秒数。範囲を超える場合は実行時エラーになる。
    EpochNs,
    /// タイムゾーンのオフセット (秒)。UTC 固定なので常に 0。
    Timezone,
    /// タイムゾーンのオフセットの時。UTC 固定なので常に 0。
    TimezoneHour,
    /// タイムゾーンのオフセットの分。UTC 固定なので常に 0。
    TimezoneMinute,
    /// ISO の年と週をまとめた整数。
    YearWeek,
    /// 曜日の英語名。
    DayName,
    /// 月の英語名。
    MonthName,
    /// ユリウス日。
    Julian,
    /// 有限の日時かどうか。Ake は無限の日時を持たないため常に true。
    IsFinite,
}

/// `DateComponent` の関数名。表示と名前からの解決に使う。
const DATE_COMPONENT_NAMES: &[(&str, DateComponent)] = &[
    ("year", DateComponent::Year),
    ("quarter", DateComponent::Quarter),
    ("month", DateComponent::Month),
    ("week", DateComponent::Week),
    ("weekofyear", DateComponent::WeekOfYear),
    ("day", DateComponent::Day),
    ("dayofmonth", DateComponent::DayOfMonth),
    ("hour", DateComponent::Hour),
    ("minute", DateComponent::Minute),
    ("second", DateComponent::Second),
    ("millisecond", DateComponent::Millisecond),
    ("microsecond", DateComponent::Microsecond),
    ("nanosecond", DateComponent::Nanosecond),
    ("dayofweek", DateComponent::DayOfWeek),
    ("weekday", DateComponent::Weekday),
    ("dayofyear", DateComponent::DayOfYear),
    ("isodow", DateComponent::IsoDayOfWeek),
    ("isoyear", DateComponent::IsoYear),
    ("century", DateComponent::Century),
    ("decade", DateComponent::Decade),
    ("millennium", DateComponent::Millennium),
    ("era", DateComponent::Era),
    ("epoch", DateComponent::Epoch),
    ("epoch_us", DateComponent::EpochUs),
    ("epoch_ns", DateComponent::EpochNs),
    ("timezone", DateComponent::Timezone),
    ("timezone_hour", DateComponent::TimezoneHour),
    ("timezone_minute", DateComponent::TimezoneMinute),
    ("yearweek", DateComponent::YearWeek),
    ("dayname", DateComponent::DayName),
    ("monthname", DateComponent::MonthName),
    ("julian", DateComponent::Julian),
    ("isfinite", DateComponent::IsFinite),
];

impl DateComponent {
    /// 関数名から成分を返す。大文字小文字を無視する。
    fn from_name(name: &str) -> Option<Self> {
        DATE_COMPONENT_NAMES
            .iter()
            .find_map(|(candidate, component)| {
                candidate.eq_ignore_ascii_case(name).then_some(*component)
            })
    }

    /// 関数名を返す。
    fn name(self) -> &'static str {
        DATE_COMPONENT_NAMES
            .iter()
            .find_map(|(name, component)| (*component == self).then_some(*name))
            .expect("すべての DateComponent は名前を持つ")
    }

    /// 戻り値の型を返す。
    fn return_type(self) -> Type {
        match self {
            Self::Epoch | Self::Julian => Type::Float64,
            Self::DayName | Self::MonthName => Type::Varchar,
            Self::IsFinite => Type::Boolean,
            _ => Type::Int64,
        }
    }

    /// 型なしの NULL を引数として受け付けるかどうかを返す。
    ///
    /// DuckDB は `dayname(NULL)`、`monthname(NULL)`、`julian(NULL)`、
    /// `isfinite(NULL)` を解決できる。それ以外の成分関数は型なしの NULL を
    /// 受け付けない。
    fn accepts_untyped_null(self) -> bool {
        matches!(
            self,
            Self::DayName | Self::MonthName | Self::Julian | Self::IsFinite
        )
    }

    /// 整数として取り出す成分に対応する `date_part` の単位を返す。
    fn part_spec(self) -> Option<time::DatePartSpec> {
        use time::DatePartSpec;

        match self {
            Self::Year => Some(DatePartSpec::Year),
            Self::Quarter => Some(DatePartSpec::Quarter),
            Self::Month => Some(DatePartSpec::Month),
            Self::Week | Self::WeekOfYear => Some(DatePartSpec::Week),
            Self::Day | Self::DayOfMonth => Some(DatePartSpec::Day),
            Self::Hour => Some(DatePartSpec::Hour),
            Self::Minute => Some(DatePartSpec::Minute),
            Self::Second => Some(DatePartSpec::Second),
            Self::Millisecond => Some(DatePartSpec::Millisecond),
            Self::Microsecond => Some(DatePartSpec::Microsecond),
            Self::DayOfWeek | Self::Weekday => Some(DatePartSpec::DayOfWeek),
            Self::DayOfYear => Some(DatePartSpec::DayOfYear),
            Self::IsoDayOfWeek => Some(DatePartSpec::IsoDayOfWeek),
            Self::IsoYear => Some(DatePartSpec::IsoYear),
            Self::Century => Some(DatePartSpec::Century),
            Self::Decade => Some(DatePartSpec::Decade),
            Self::Millennium => Some(DatePartSpec::Millennium),
            Self::Era => Some(DatePartSpec::Era),
            Self::Timezone => Some(DatePartSpec::Timezone),
            Self::TimezoneHour => Some(DatePartSpec::TimezoneHour),
            Self::TimezoneMinute => Some(DatePartSpec::TimezoneMinute),
            Self::Nanosecond
            | Self::Epoch
            | Self::EpochUs
            | Self::EpochNs
            | Self::YearWeek
            | Self::DayName
            | Self::MonthName
            | Self::Julian
            | Self::IsFinite => None,
        }
    }

    /// マイクロ秒の値から関数の結果を作る。
    fn evaluate(self, micros: i64) -> Result<Value, ExecError> {
        match self {
            Self::Epoch => Ok(Value::Float64(time::DatePartSpec::Epoch.extract(micros))),
            Self::Julian => Ok(Value::Float64(time::DatePartSpec::Julian.extract(micros))),
            Self::EpochUs => Ok(Value::Int64(micros)),
            Self::EpochNs => micros.checked_mul(1_000).map(Value::Int64).ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::Overflow,
                    "epoch_ns is out of range for BIGINT",
                )
            }),
            Self::Nanosecond => Ok(Value::Int64(time::nanosecond(micros))),
            Self::YearWeek => Ok(Value::Int64(time::year_week(micros))),
            Self::DayName => Ok(Value::Varchar(String::from(time::day_name(micros)))),
            Self::MonthName => Ok(Value::Varchar(String::from(time::month_name(micros)))),
            Self::IsFinite => Ok(Value::Boolean(true)),
            _ => {
                let spec = self
                    .part_spec()
                    .expect("整数の成分は date_part の単位を持つ");
                Ok(Value::Int64(spec.extract_integer(micros)))
            }
        }
    }
}

impl ScalarFunction {
    /// 関数名からスカラー関数を返す。
    ///
    /// 大文字小文字を無視する。DuckDB の別名も受け付ける。
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("lower") || name.eq_ignore_ascii_case("lcase") {
            Some(Self::Lower)
        } else if name.eq_ignore_ascii_case("upper") || name.eq_ignore_ascii_case("ucase") {
            Some(Self::Upper)
        } else if name.eq_ignore_ascii_case("length")
            || name.eq_ignore_ascii_case("char_length")
            || name.eq_ignore_ascii_case("character_length")
            || name.eq_ignore_ascii_case("len")
        {
            Some(Self::Length)
        } else if name.eq_ignore_ascii_case("split_part") {
            Some(Self::SplitPart)
        } else if name.eq_ignore_ascii_case("json_extract")
            || name.eq_ignore_ascii_case("json_extract_path")
        {
            Some(Self::JsonExtract)
        } else if name.eq_ignore_ascii_case("json_extract_string")
            || name.eq_ignore_ascii_case("json_extract_path_text")
        {
            Some(Self::JsonExtractString)
        } else if name.eq_ignore_ascii_case("regexp_matches") {
            Some(Self::RegexpMatches)
        } else if name.eq_ignore_ascii_case("regexp_full_match") {
            Some(Self::RegexpFullMatch)
        } else if name.eq_ignore_ascii_case("regexp_extract") {
            Some(Self::RegexpExtract)
        } else if name.eq_ignore_ascii_case("epoch_ms") {
            Some(Self::EpochMs)
        } else if name.eq_ignore_ascii_case("to_timestamp") {
            Some(Self::ToTimestamp)
        } else if name.eq_ignore_ascii_case("make_timestamp") {
            Some(Self::MakeTimestamp)
        } else if name.eq_ignore_ascii_case("make_date") {
            Some(Self::MakeDate)
        } else if name.eq_ignore_ascii_case("make_time") {
            Some(Self::MakeTime)
        } else if name.eq_ignore_ascii_case("last_day") {
            Some(Self::LastDay)
        } else if name.eq_ignore_ascii_case("date_trunc") {
            Some(Self::DateTrunc)
        } else if name.eq_ignore_ascii_case("date_part") || name.eq_ignore_ascii_case("datepart") {
            Some(Self::DatePart)
        } else if name.eq_ignore_ascii_case("date_diff") || name.eq_ignore_ascii_case("datediff") {
            Some(Self::DateDiff)
        } else if name.eq_ignore_ascii_case("date_sub") || name.eq_ignore_ascii_case("datesub") {
            Some(Self::DateSub)
        } else if name.eq_ignore_ascii_case("strftime") {
            Some(Self::Strftime)
        } else if name.eq_ignore_ascii_case("strptime") {
            Some(Self::Strptime)
        } else if name.eq_ignore_ascii_case("try_strptime") {
            Some(Self::TryStrptime)
        } else {
            DateComponent::from_name(name).map(Self::DateComponent)
        }
    }

    /// 関数名を返す。
    pub fn name(self) -> &'static str {
        match self {
            Self::Lower => "lower",
            Self::Upper => "upper",
            Self::Length => "length",
            Self::SplitPart => "split_part",
            Self::JsonExtract => "json_extract",
            Self::JsonExtractString => "json_extract_string",
            Self::RegexpMatches => "regexp_matches",
            Self::RegexpFullMatch => "regexp_full_match",
            Self::RegexpExtract => "regexp_extract",
            Self::EpochMs => "epoch_ms",
            Self::ToTimestamp => "to_timestamp",
            Self::MakeTimestamp => "make_timestamp",
            Self::MakeDate => "make_date",
            Self::MakeTime => "make_time",
            Self::LastDay => "last_day",
            Self::DateTrunc => "date_trunc",
            Self::DatePart => "date_part",
            Self::DateDiff => "date_diff",
            Self::DateSub => "date_sub",
            Self::Strftime => "strftime",
            Self::Strptime => "strptime",
            Self::TryStrptime => "try_strptime",
            Self::DateComponent(component) => component.name(),
        }
    }

    /// 引数の数の範囲を返す。
    pub fn argument_count(self) -> (usize, usize) {
        match self {
            Self::Lower | Self::Upper | Self::Length => (1, 1),
            Self::SplitPart => (3, 3),
            Self::JsonExtract | Self::JsonExtractString => (2, 2),
            Self::RegexpMatches | Self::RegexpFullMatch => (2, 3),
            Self::RegexpExtract => (2, 4),
            Self::EpochMs | Self::ToTimestamp => (1, 1),
            Self::MakeTimestamp => (1, 6),
            Self::MakeDate => (3, 3),
            Self::MakeTime => (3, 3),
            Self::LastDay => (1, 1),
            Self::DateTrunc => (2, 2),
            Self::DatePart => (2, 2),
            Self::DateDiff | Self::DateSub => (3, 3),
            Self::Strftime => (2, 2),
            Self::Strptime | Self::TryStrptime => (2, 2),
            Self::DateComponent(_) => (1, 1),
        }
    }

    /// 引数の型から結果型を返す。
    pub fn return_type(self, arguments: &[Type]) -> Result<Type, TypeError> {
        let (minimum, maximum) = self.argument_count();
        let actual = arguments.len();
        if actual < minimum || actual > maximum {
            return Err(TypeError::InvalidScalarArgumentCount {
                function: self.name(),
                minimum,
                maximum,
                actual,
            });
        }
        match self {
            Self::Lower | Self::Upper => {
                require_string_argument(self, arguments, 0)?;
                Ok(Type::Varchar)
            }
            Self::Length => {
                require_string_argument(self, arguments, 0)?;
                Ok(Type::Int64)
            }
            Self::SplitPart => {
                require_string_argument(self, arguments, 0)?;
                require_string_argument(self, arguments, 1)?;
                let index_type = arguments[2];
                if !matches!(
                    index_type,
                    Type::Null | Type::Int32 | Type::Int64 | Type::Int128
                ) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 2,
                        ty: index_type,
                    });
                }
                Ok(Type::Varchar)
            }
            Self::JsonExtract | Self::JsonExtractString => {
                require_string_argument(self, arguments, 0)?;
                let path_type = arguments[1];
                if !matches!(
                    path_type,
                    Type::Null | Type::Varchar | Type::Int32 | Type::Int64 | Type::Int128
                ) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: path_type,
                    });
                }
                Ok(Type::Varchar)
            }
            Self::RegexpMatches | Self::RegexpFullMatch => {
                require_string_argument(self, arguments, 0)?;
                require_string_argument(self, arguments, 1)?;
                if let Some(options_type) = arguments.get(2)
                    && !matches!(options_type, Type::Null | Type::Varchar)
                {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 2,
                        ty: *options_type,
                    });
                }
                Ok(Type::Boolean)
            }
            Self::RegexpExtract => {
                require_string_argument(self, arguments, 0)?;
                require_string_argument(self, arguments, 1)?;
                match arguments.len() {
                    2 => {}
                    3 => {
                        let third = arguments[2];
                        if !matches!(
                            third,
                            Type::Null | Type::Varchar | Type::Int32 | Type::Int64 | Type::Int128
                        ) {
                            return Err(TypeError::UnsupportedScalarArgument {
                                function: self.name(),
                                index: 2,
                                ty: third,
                            });
                        }
                    }
                    4 => {
                        let group_type = arguments[2];
                        if !matches!(
                            group_type,
                            Type::Null | Type::Int32 | Type::Int64 | Type::Int128
                        ) {
                            return Err(TypeError::UnsupportedScalarArgument {
                                function: self.name(),
                                index: 2,
                                ty: group_type,
                            });
                        }
                        let options_type = arguments[3];
                        if !matches!(options_type, Type::Null | Type::Varchar) {
                            return Err(TypeError::UnsupportedScalarArgument {
                                function: self.name(),
                                index: 3,
                                ty: options_type,
                            });
                        }
                    }
                    _ => {}
                }
                Ok(Type::Varchar)
            }
            Self::EpochMs => {
                // 日時を渡すとマイクロ秒のエポック値を返し、整数を渡すとミリ秒として
                // TIMESTAMP を返す。NULL は DuckDB と同じく TIMESTAMP を返す。
                let argument = arguments[0];
                match argument {
                    Type::Timestamp | Type::Timestamptz => Ok(Type::Int64),
                    Type::Int32 | Type::Int64 | Type::Null => Ok(Type::Timestamp),
                    _ => Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: argument,
                    }),
                }
            }
            Self::ToTimestamp => {
                // DuckDB は DOUBLE シグネチャだが、暗黙変換される数値型と数値文字列を
                // 関数側でも受け付ける。
                let argument = arguments[0];
                if matches!(
                    argument,
                    Type::Int32
                        | Type::Int64
                        | Type::Int128
                        | Type::Float32
                        | Type::Float64
                        | Type::Decimal { .. }
                        | Type::Varchar
                        | Type::Null
                ) {
                    Ok(Type::Timestamptz)
                } else {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: argument,
                    })
                }
            }
            Self::MakeTimestamp => {
                // DuckDB と同じく、マイクロ秒 1 つの版と 6 つの成分版がある。
                match arguments.len() {
                    1 => {
                        let argument = arguments[0];
                        if matches!(
                            argument,
                            Type::Int32 | Type::Int64 | Type::Varchar | Type::Null
                        ) {
                            Ok(Type::Timestamp)
                        } else {
                            Err(TypeError::UnsupportedScalarArgument {
                                function: self.name(),
                                index: 0,
                                ty: argument,
                            })
                        }
                    }
                    6 => {
                        for (index, argument) in arguments[..5].iter().enumerate() {
                            if !matches!(
                                argument,
                                Type::Int32 | Type::Int64 | Type::Varchar | Type::Null
                            ) {
                                return Err(TypeError::UnsupportedScalarArgument {
                                    function: self.name(),
                                    index,
                                    ty: *argument,
                                });
                            }
                        }
                        let seconds = arguments[5];
                        if matches!(
                            seconds,
                            Type::Int32
                                | Type::Int64
                                | Type::Int128
                                | Type::Float32
                                | Type::Float64
                                | Type::Decimal { .. }
                                | Type::Varchar
                                | Type::Null
                        ) {
                            Ok(Type::Timestamp)
                        } else {
                            Err(TypeError::UnsupportedScalarArgument {
                                function: self.name(),
                                index: 5,
                                ty: seconds,
                            })
                        }
                    }
                    actual => Err(TypeError::InvalidScalarArgumentCount {
                        function: self.name(),
                        minimum: 1,
                        maximum: 6,
                        actual,
                    }),
                }
            }
            Self::MakeDate => {
                // DuckDB の make_date は BIGINT と数値文字列を受け付ける。
                for (index, argument) in arguments.iter().enumerate() {
                    if !matches!(
                        argument,
                        Type::Int32 | Type::Int64 | Type::Varchar | Type::Null
                    ) {
                        return Err(TypeError::UnsupportedScalarArgument {
                            function: self.name(),
                            index,
                            ty: *argument,
                        });
                    }
                }
                Ok(Type::Date)
            }
            Self::MakeTime => {
                // DuckDB の make_time は時と分に整数型を、秒に数値型を受け付ける。
                for (index, argument) in arguments[..2].iter().enumerate() {
                    if !matches!(
                        argument,
                        Type::Int32 | Type::Int64 | Type::Varchar | Type::Null
                    ) {
                        return Err(TypeError::UnsupportedScalarArgument {
                            function: self.name(),
                            index,
                            ty: *argument,
                        });
                    }
                }
                let seconds = arguments[2];
                if matches!(
                    seconds,
                    Type::Int32
                        | Type::Int64
                        | Type::Int128
                        | Type::Float32
                        | Type::Float64
                        | Type::Decimal { .. }
                        | Type::Varchar
                        | Type::Null
                ) {
                    Ok(Type::Time)
                } else {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 2,
                        ty: seconds,
                    })
                }
            }
            Self::LastDay => {
                let argument = arguments[0];
                if matches!(
                    argument,
                    Type::Date | Type::Timestamp | Type::Timestamptz | Type::Null
                ) {
                    Ok(Type::Date)
                } else {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: argument,
                    })
                }
            }
            Self::DateTrunc => {
                let part = arguments[0];
                if !matches!(part, Type::Varchar | Type::Null) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: part,
                    });
                }
                // 2 つ目の引数は型付きの TIMESTAMP または TIMESTAMPTZ だけを受け付ける。
                // 型なしの NULL は DuckDB と同じく束縛エラーにする。
                let timestamp = arguments[1];
                match timestamp {
                    Type::Timestamp | Type::Timestamptz => Ok(timestamp),
                    _ => Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: timestamp,
                    }),
                }
            }
            Self::DatePart => {
                let part = arguments[0];
                if !matches!(part, Type::Varchar | Type::Null) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: part,
                    });
                }
                // `date_part` は型付きの TIMESTAMP または TIMESTAMPTZ だけを受け付ける。
                // 型なしの NULL は DuckDB と同じく束縛エラーにする。
                let timestamp = arguments[1];
                match timestamp {
                    Type::Timestamp | Type::Timestamptz => Ok(Type::Float64),
                    _ => Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: timestamp,
                    }),
                }
            }
            Self::DateDiff | Self::DateSub => {
                let part = arguments[0];
                if !matches!(part, Type::Varchar | Type::Null) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: part,
                    });
                }
                let start = arguments[1];
                let end = arguments[2];
                // 片方が型なしの NULL でも、もう片方が TIMESTAMP なら DuckDB のように
                // 解決できる。両方が型なしの NULL の場合は、DuckDB でも型を決められない。
                if matches!(start, Type::Null) && matches!(end, Type::Null) {
                    return Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: start,
                    });
                }
                for (index, timestamp) in [(1, start), (2, end)] {
                    if !matches!(timestamp, Type::Timestamp | Type::Timestamptz | Type::Null) {
                        return Err(TypeError::UnsupportedScalarArgument {
                            function: self.name(),
                            index,
                            ty: timestamp,
                        });
                    }
                }
                Ok(Type::Int64)
            }
            Self::Strftime => {
                let first = arguments[0];
                let second = arguments[1];
                let first_is_timestamp = matches!(first, Type::Timestamp | Type::Timestamptz);
                let second_is_timestamp = matches!(second, Type::Timestamp | Type::Timestamptz);
                if (first_is_timestamp && matches!(second, Type::Varchar | Type::Null))
                    || (second_is_timestamp && matches!(first, Type::Varchar | Type::Null))
                {
                    Ok(Type::Varchar)
                } else if first_is_timestamp {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: second,
                    })
                } else if second_is_timestamp {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: first,
                    })
                } else if matches!(first, Type::Varchar | Type::Null) {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 1,
                        ty: second,
                    })
                } else {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: first,
                    })
                }
            }
            Self::Strptime | Self::TryStrptime => {
                // シグネチャは strptime(VARCHAR, VARCHAR) で、型なしの NULL も受け付ける。
                for (index, argument) in arguments.iter().enumerate() {
                    if !matches!(argument, Type::Varchar | Type::Null) {
                        return Err(TypeError::UnsupportedScalarArgument {
                            function: self.name(),
                            index,
                            ty: *argument,
                        });
                    }
                }
                Ok(Type::Timestamp)
            }
            Self::DateComponent(component) => {
                let argument = arguments[0];
                let accepted = match argument {
                    Type::Timestamp | Type::Timestamptz => true,
                    Type::Null => component.accepts_untyped_null(),
                    _ => false,
                };
                if accepted {
                    Ok(component.return_type())
                } else {
                    Err(TypeError::UnsupportedScalarArgument {
                        function: self.name(),
                        index: 0,
                        ty: argument,
                    })
                }
            }
        }
    }

    /// 1 行分の値で関数を評価する。
    pub fn evaluate(self, arguments: &[Value]) -> Result<Value, ExecError> {
        let (minimum, maximum) = self.argument_count();
        if arguments.len() < minimum || arguments.len() > maximum {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "scalar function argument count mismatch: function={}, actual={}",
                    self.name(),
                    arguments.len()
                ),
            ));
        }
        match self {
            Self::Lower => {
                let text = string_argument(self, arguments, 0)?;
                Ok(match text {
                    None => Value::Null,
                    Some(text) => Value::Varchar(text.to_lowercase()),
                })
            }
            Self::Upper => {
                let text = string_argument(self, arguments, 0)?;
                Ok(match text {
                    None => Value::Null,
                    Some(text) => Value::Varchar(text.to_uppercase()),
                })
            }
            Self::Length => {
                let text = string_argument(self, arguments, 0)?;
                let Some(text) = text else {
                    return Ok(Value::Null);
                };
                let count = text.chars().count();
                let count = i64::try_from(count).map_err(|_| {
                    ExecError::new(ExecErrorKind::Overflow, "string length overflow")
                })?;
                Ok(Value::Int64(count))
            }
            Self::SplitPart => {
                let text = string_argument(self, arguments, 0)?;
                let delimiter = string_argument(self, arguments, 1)?;
                let index = match arguments.get(2) {
                    Some(Value::Null) | None => None,
                    Some(value) => Some(integer_argument(self, value, 2)?),
                };
                let (Some(text), Some(delimiter), Some(index)) = (text, delimiter, index) else {
                    return Ok(Value::Null);
                };
                Ok(Value::Varchar(split_part(text, delimiter, index)))
            }
            Self::JsonExtract | Self::JsonExtractString => {
                let Some(input) = string_argument(self, arguments, 0)? else {
                    return Ok(Value::Null);
                };
                let path = match arguments.get(1) {
                    Some(Value::Null) | None => return Ok(Value::Null),
                    Some(Value::Varchar(path)) => path.clone(),
                    Some(Value::Int32(index)) => format!("$[{index}]"),
                    Some(Value::Int64(index)) => format!("$[{index}]"),
                    Some(Value::Int128(index)) => format!("$[{index}]"),
                    Some(other) => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "invalid JSON path argument: function={}, actual={}",
                                self.name(),
                                other.data_type()
                            ),
                        ));
                    }
                };
                let extracted = if self == Self::JsonExtractString {
                    json_functions::extract_string(input, &path)
                } else {
                    json_functions::extract_json(input, &path)
                };
                match extracted {
                    Ok(Some(value)) => Ok(Value::Varchar(value)),
                    Ok(None) => Ok(Value::Null),
                    Err(error) => Err(ExecError::new(
                        ExecErrorKind::InvalidInput,
                        error.to_string(),
                    )),
                }
            }
            Self::RegexpMatches | Self::RegexpFullMatch => {
                let Some(input) = string_argument(self, arguments, 0)? else {
                    return Ok(Value::Null);
                };
                let Some(pattern) = string_argument(self, arguments, 1)? else {
                    return Ok(Value::Null);
                };
                let options = match arguments.get(2) {
                    None => "",
                    Some(Value::Null) => {
                        return Err(ExecError::new(
                            ExecErrorKind::InvalidInput,
                            "regex options field must not be null",
                        ));
                    }
                    Some(Value::Varchar(options)) => options.as_str(),
                    Some(other) => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "regex options must be a string: function={}, actual={}",
                                self.name(),
                                other.data_type()
                            ),
                        ));
                    }
                };
                let matched = if self == Self::RegexpMatches {
                    regex_functions::regexp_matches(input, pattern, options)
                } else {
                    regex_functions::regexp_full_match(input, pattern, options)
                };
                match matched {
                    Ok(matched) => Ok(Value::Boolean(matched)),
                    Err(error) => Err(ExecError::new(
                        ExecErrorKind::InvalidInput,
                        error.to_string(),
                    )),
                }
            }
            Self::RegexpExtract => {
                let Some(input) = string_argument(self, arguments, 0)? else {
                    return Ok(Value::Null);
                };
                let Some(pattern) = string_argument(self, arguments, 1)? else {
                    return Ok(Value::Null);
                };
                let mut group: i128 = 0;
                let mut options = "";
                match arguments.len() {
                    2 => {}
                    3 => match &arguments[2] {
                        Value::Null => {}
                        Value::Varchar(value) => options = value,
                        value => group = integer_argument(self, value, 2)?,
                    },
                    4 => {
                        group = match &arguments[2] {
                            Value::Null => 0,
                            value => integer_argument(self, value, 2)?,
                        };
                        options = match &arguments[3] {
                            Value::Null => {
                                return Err(ExecError::new(
                                    ExecErrorKind::InvalidInput,
                                    "regex options field must not be null",
                                ));
                            }
                            Value::Varchar(value) => value.as_str(),
                            other => {
                                return Err(ExecError::new(
                                    ExecErrorKind::Type,
                                    format!(
                                        "regex options must be a string: function={}, actual={}",
                                        self.name(),
                                        other.data_type()
                                    ),
                                ));
                            }
                        };
                    }
                    _ => {}
                }
                if !(0..=9).contains(&group) {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidInput,
                        "group index must be between 0 and 9",
                    ));
                }
                match regex_functions::regexp_extract(input, pattern, group as usize, options) {
                    Ok(value) => Ok(Value::Varchar(value)),
                    Err(error) => Err(ExecError::new(
                        ExecErrorKind::InvalidInput,
                        error.to_string(),
                    )),
                }
            }
            Self::EpochMs => {
                match arguments[0] {
                    Value::Null => Ok(Value::Null),
                    // マイクロ秒からミリ秒へは 0 方向へ切り捨てる。Rust の整数除算は
                    // 0 方向への切り捨てなので、DuckDB と同じく負の値も 0 方向になる。
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => {
                        Ok(Value::Int64(micros / 1_000))
                    }
                    Value::Int32(millis) => {
                        let micros =
                            time::millis_to_micros(i64::from(millis)).map_err(time_error)?;
                        Ok(Value::Timestamp(micros))
                    }
                    Value::Int64(millis) => {
                        let micros = time::millis_to_micros(millis).map_err(time_error)?;
                        Ok(Value::Timestamp(micros))
                    }
                    ref other => Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!(
                            "unsupported epoch_ms argument: actual={}",
                            other.data_type()
                        ),
                    )),
                }
            }
            Self::ToTimestamp => {
                let seconds = match arguments[0] {
                    Value::Null => return Ok(Value::Null),
                    Value::Int32(value) => f64::from(value),
                    Value::Int64(value) => value as f64,
                    Value::Int128(value) => value as f64,
                    Value::Float32(value) => f64::from(value),
                    Value::Float64(value) => value,
                    Value::Decimal(decimal) => decimal.to_f64(),
                    Value::Varchar(ref text) => text.trim().parse::<f64>().map_err(|_| {
                        ExecError::new(
                            ExecErrorKind::Type,
                            format!("invalid numeric text: value={text}"),
                        )
                    })?,
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "unsupported to_timestamp argument: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let micros = time::seconds_to_micros(seconds).map_err(time_error)?;
                Ok(Value::Timestamptz(micros))
            }
            Self::MakeTimestamp => match arguments.len() {
                1 => {
                    if matches!(arguments[0], Value::Null) {
                        return Ok(Value::Null);
                    }
                    let micros = component_integer_argument(self, &arguments[0], 0)?;
                    Ok(Value::Timestamp(micros))
                }
                6 => {
                    if arguments.iter().any(|value| matches!(value, Value::Null)) {
                        return Ok(Value::Null);
                    }
                    let year = component_integer_argument(self, &arguments[0], 0)?;
                    let month = component_integer_argument(self, &arguments[1], 1)?;
                    let day = component_integer_argument(self, &arguments[2], 2)?;
                    let hour = component_integer_argument(self, &arguments[3], 3)?;
                    let minute = component_integer_argument(self, &arguments[4], 4)?;
                    let seconds = component_seconds_argument(self, &arguments[5], 5)?;
                    let micros = time::make_timestamp(year, month, day, hour, minute, seconds)
                        .map_err(time_error)?;
                    Ok(Value::Timestamp(micros))
                }
                actual => Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!("make_timestamp argument count is invalid: actual={actual}"),
                )),
            },
            Self::MakeDate => {
                if arguments.iter().any(|value| matches!(value, Value::Null)) {
                    return Ok(Value::Null);
                }
                let year = component_integer_argument(self, &arguments[0], 0)?;
                let month = component_integer_argument(self, &arguments[1], 1)?;
                let day = component_integer_argument(self, &arguments[2], 2)?;
                let days = time::make_date(year, month, day).map_err(time_error)?;
                Ok(Value::Date(days))
            }
            Self::MakeTime => {
                if arguments.iter().any(|value| matches!(value, Value::Null)) {
                    return Ok(Value::Null);
                }
                let hour = component_integer_argument(self, &arguments[0], 0)?;
                let minute = component_integer_argument(self, &arguments[1], 1)?;
                let seconds = component_seconds_argument(self, &arguments[2], 2)?;
                let micros = time::make_time(hour, minute, seconds).map_err(time_error)?;
                Ok(Value::Time(micros))
            }
            Self::LastDay => {
                let days = match &arguments[0] {
                    Value::Null => return Ok(Value::Null),
                    Value::Date(days) => *days,
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => {
                        time::date_from_micros(*micros).map_err(time_error)?
                    }
                    other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "last_day requires a date or timestamp: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let last = time::last_day_of_month(days).map_err(time_error)?;
                Ok(Value::Date(last))
            }
            Self::DateTrunc => {
                // ts が NULL なら part を検証する前に NULL を返す。DuckDB も
                // date_trunc('bogus', CAST(NULL AS TIMESTAMP)) を NULL にする。
                let (micros, with_time_zone) = match arguments[1] {
                    Value::Null => return Ok(Value::Null),
                    Value::Timestamp(micros) => (micros, false),
                    Value::Timestamptz(micros) => (micros, true),
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "date_trunc requires a timestamp: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let part = match arguments[0] {
                    Value::Null => return Ok(Value::Null),
                    Value::Varchar(ref text) => text.as_str(),
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "date_trunc part must be a string: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let part = time::DateTruncPart::from_name(part).ok_or_else(|| {
                    ExecError::new(
                        ExecErrorKind::InvalidInput,
                        format!("invalid date_trunc part: {part}"),
                    )
                })?;
                let truncated = part.truncate(micros).map_err(time_error)?;
                // 結果の型は入力の日時と同じにする。
                if with_time_zone {
                    Ok(Value::Timestamptz(truncated))
                } else {
                    Ok(Value::Timestamp(truncated))
                }
            }
            Self::DatePart => {
                // ts が NULL なら、part が未対応の単位でも NULL を返す。DuckDB と同じ。
                let micros = match arguments[1] {
                    Value::Null => return Ok(Value::Null),
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => micros,
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "date_part requires a timestamp: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let part = match arguments[0] {
                    Value::Null => return Ok(Value::Null),
                    Value::Varchar(ref text) => text.as_str(),
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "date_part specifier must be a string: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let spec = time::DatePartSpec::from_name(part).ok_or_else(|| {
                    ExecError::new(
                        ExecErrorKind::InvalidInput,
                        format!("invalid date_part specifier: {part}"),
                    )
                })?;
                Ok(Value::Float64(spec.extract(micros)))
            }
            Self::DateDiff | Self::DateSub => {
                // どれかの引数が NULL なら、未対応の単位でも NULL を返す。DuckDB と同じ。
                if arguments.iter().any(|value| matches!(value, Value::Null)) {
                    return Ok(Value::Null);
                }
                let function = self.name();
                let part = match arguments[0] {
                    Value::Varchar(ref text) => text.as_str(),
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "{function} specifier must be a string: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let start = match arguments[1] {
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => micros,
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "{function} requires timestamps: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let end = match arguments[2] {
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => micros,
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "{function} requires timestamps: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                let unit = time::DateDiffUnit::from_name(part).ok_or_else(|| {
                    ExecError::new(
                        ExecErrorKind::InvalidInput,
                        format!("invalid {function} specifier: {part}"),
                    )
                })?;
                let difference = if matches!(self, Self::DateSub) {
                    unit.complete_difference(start, end)
                } else {
                    unit.boundary_difference(start, end)
                }
                .map_err(time_error)?;
                Ok(Value::Int64(difference))
            }
            Self::Strftime => {
                // どちらかの引数が NULL なら、書式が未対応でも NULL を返す。DuckDB と同じ。
                if arguments.iter().any(|value| matches!(value, Value::Null)) {
                    return Ok(Value::Null);
                }
                let (micros, is_timestamptz, format) = match (&arguments[0], &arguments[1]) {
                    (Value::Timestamp(micros), Value::Varchar(format)) => {
                        (*micros, false, format.as_str())
                    }
                    (Value::Timestamptz(micros), Value::Varchar(format)) => {
                        (*micros, true, format.as_str())
                    }
                    (Value::Varchar(format), Value::Timestamp(micros)) => {
                        (*micros, false, format.as_str())
                    }
                    (Value::Varchar(format), Value::Timestamptz(micros)) => {
                        (*micros, true, format.as_str())
                    }
                    _ => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "strftime requires a timestamp and a format string: actual=({}, {})",
                                arguments[0].data_type(),
                                arguments[1].data_type()
                            ),
                        ));
                    }
                };
                let formatted =
                    time::format_strftime(micros, is_timestamptz, format).map_err(|error| {
                        ExecError::new(ExecErrorKind::InvalidInput, error.to_string())
                    })?;
                Ok(Value::Varchar(formatted))
            }
            Self::Strptime | Self::TryStrptime => {
                let input = match &arguments[0] {
                    Value::Varchar(input) => Some(input.as_str()),
                    Value::Null => None,
                    other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "{} requires a string input: actual={}",
                                self.name(),
                                other.data_type()
                            ),
                        ));
                    }
                };
                let format = match &arguments[1] {
                    Value::Varchar(format) => Some(format.as_str()),
                    Value::Null => None,
                    other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "{} requires a string format: actual={}",
                                self.name(),
                                other.data_type()
                            ),
                        ));
                    }
                };
                // 書式が NULL なら、入力を解析せずに NULL を返す。
                let Some(format) = format else {
                    return Ok(Value::Null);
                };
                if let Some(input) = input {
                    match time::parse_strptime(input, format) {
                        Ok(parsed) => {
                            return Ok(if parsed.is_timestamptz {
                                Value::Timestamptz(parsed.micros)
                            } else {
                                Value::Timestamp(parsed.micros)
                            });
                        }
                        Err(time::StrptimeError::InvalidInput) if self == Self::TryStrptime => {
                            return Ok(Value::Null);
                        }
                        Err(error) => {
                            let kind = match error {
                                time::StrptimeError::Unsupported => ExecErrorKind::Unsupported,
                                time::StrptimeError::InvalidFormat
                                | time::StrptimeError::InvalidInput => ExecErrorKind::InvalidInput,
                            };
                            return Err(ExecError::new(kind, error.to_string()));
                        }
                    }
                }
                // 入力が NULL でも、書式の構文エラーは返す。DuckDB と同じ。
                time::validate_strptime_format(format).map_err(|error| {
                    ExecError::new(ExecErrorKind::InvalidInput, error.to_string())
                })?;
                Ok(Value::Null)
            }
            Self::DateComponent(component) => {
                let micros = match arguments[0] {
                    Value::Null => return Ok(Value::Null),
                    Value::Timestamp(micros) | Value::Timestamptz(micros) => micros,
                    ref other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "date component requires a timestamp: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                };
                component.evaluate(micros)
            }
        }
    }
}

/// 時間型の変換エラーを実行時エラーへ直す。
fn time_error(error: time::TimeError) -> ExecError {
    let kind = match error {
        time::TimeError::InvalidFormat | time::TimeError::InvalidDate => {
            ExecErrorKind::InvalidInput
        }
        time::TimeError::OutOfRange => ExecErrorKind::Overflow,
    };
    ExecError::new(kind, error.to_string())
}

/// 文字列の引数を取り出す。
///
/// NULL の場合は `None` を返す。
fn string_argument(
    function: ScalarFunction,
    arguments: &[Value],
    index: usize,
) -> Result<Option<&str>, ExecError> {
    match arguments.get(index) {
        Some(Value::Null) => Ok(None),
        Some(Value::Varchar(text)) => Ok(Some(text)),
        Some(other) => Err(ExecError::new(
            ExecErrorKind::Type,
            format!(
                "string argument required: function={}, index={index}, actual={}",
                function.name(),
                other.data_type()
            ),
        )),
        None => Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            format!(
                "scalar function argument is missing: function={}, index={index}",
                function.name()
            ),
        )),
    }
}

/// 整数の引数を取り出す。
fn integer_argument(
    function: ScalarFunction,
    value: &Value,
    index: usize,
) -> Result<i128, ExecError> {
    match value {
        Value::Int32(value) => Ok(i128::from(*value)),
        Value::Int64(value) => Ok(i128::from(*value)),
        Value::Int128(value) => Ok(*value),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!(
                "integer argument required: function={}, index={index}, actual={}",
                function.name(),
                other.data_type()
            ),
        )),
    }
}

/// 日付と時刻の成分の整数を取り出す。
///
/// DuckDB と同じく、整数型と数値文字列を受け付ける。数値文字列の小数部は
/// 0.5 を 0 から遠い方へ丸める。
fn component_integer_argument(
    function: ScalarFunction,
    value: &Value,
    index: usize,
) -> Result<i64, ExecError> {
    match value {
        Value::Int32(value) => Ok(i64::from(*value)),
        Value::Int64(value) => Ok(*value),
        Value::Varchar(text) => parse_rounded_i64_text(text).ok_or_else(|| {
            ExecError::new(
                ExecErrorKind::Type,
                format!("invalid numeric text: value={text}"),
            )
        }),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!(
                "integer argument required: function={}, index={index}, actual={}",
                function.name(),
                other.data_type()
            ),
        )),
    }
}

/// 秒の成分を取り出す。
///
/// 秒は DOUBLE へ暗黙変換できる数値型と数値文字列を受け付ける。
fn component_seconds_argument(
    function: ScalarFunction,
    value: &Value,
    index: usize,
) -> Result<f64, ExecError> {
    match value {
        Value::Int32(value) => Ok(f64::from(*value)),
        Value::Int64(value) => Ok(*value as f64),
        Value::Int128(value) => Ok(*value as f64),
        Value::Float32(value) => Ok(f64::from(*value)),
        Value::Float64(value) => Ok(*value),
        Value::Decimal(decimal) => Ok(decimal.to_f64()),
        Value::Varchar(text) => text.trim().parse::<f64>().map_err(|_| {
            ExecError::new(
                ExecErrorKind::Type,
                format!("invalid numeric text: value={text}"),
            )
        }),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!(
                "numeric argument required: function={}, index={index}, actual={}",
                function.name(),
                other.data_type()
            ),
        )),
    }
}

/// 数値文字列を `i64` へ変換する。
///
/// 整数として読めるときはそのまま使い、小数や指数を含むときは `f64` へ変換して
/// 0.5 を 0 から遠い方へ丸める。DuckDB の VARCHAR から BIGINT への変換に合わせる。
fn parse_rounded_i64_text(text: &str) -> Option<i64> {
    let text = text.trim();
    if let Ok(value) = text.parse::<i64>() {
        return Some(value);
    }
    if let Ok(value) = text.parse::<i128>() {
        return i64::try_from(value).ok();
    }
    let value = text.parse::<f64>().ok()?;
    if !value.is_finite() {
        return None;
    }
    // i64::MAX を f64 へすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if value < i64::MIN as f64 || value >= 9_223_372_036_854_775_808.0 {
        return None;
    }
    // 0 方向へ切り捨てた整数と小数部に分け、0.5 を 0 から遠い方へ丸める。
    let truncated = value as i64;
    let fraction = value - truncated as f64;
    if fraction >= 0.5 {
        truncated.checked_add(1)
    } else if fraction <= -0.5 {
        truncated.checked_sub(1)
    } else {
        Some(truncated)
    }
}

/// 文字列の引数の型を確かめる。
fn require_string_argument(
    function: ScalarFunction,
    arguments: &[Type],
    index: usize,
) -> Result<(), TypeError> {
    let ty = arguments[index];
    if matches!(ty, Type::Null | Type::Varchar) {
        Ok(())
    } else {
        Err(TypeError::UnsupportedScalarArgument {
            function: function.name(),
            index,
            ty,
        })
    }
}

/// 区切り文字で分割した指定位置の文字列を返す。
fn split_part(text: &str, delimiter: &str, index: i128) -> String {
    if index == 0 {
        return String::new();
    }
    if delimiter.is_empty() {
        let parts: Vec<char> = text.chars().collect();
        return segment_position(index, parts.len())
            .map(|position| parts[position].to_string())
            .unwrap_or_default();
    }
    let parts: Vec<&str> = text.split(delimiter).collect();
    segment_position(index, parts.len())
        .map(|position| parts[position].to_string())
        .unwrap_or_default()
}

/// 1 始まりまたは負の添字から 0 始まりの位置を返す。
fn segment_position(index: i128, count: usize) -> Option<usize> {
    if count == 0 {
        return None;
    }
    if index > 0 {
        let position = index.checked_sub(1)?;
        let position = usize::try_from(position).ok()?;
        (position < count).then_some(position)
    } else {
        let back = index.unsigned_abs();
        let position = (count as u128).checked_sub(back)?;
        usize::try_from(position).ok()
    }
}

impl fmt::Display for ScalarFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;

    use super::ScalarFunction;
    use crate::cast::TypeError;
    use crate::exec_error::ExecErrorKind;
    use crate::types::Type;
    use crate::value::Value;

    #[test]
    fn from_name_accepts_duckdb_aliases() {
        // 関数名と別名を解決する
        assert_eq!(
            ScalarFunction::from_name("LOWER"),
            Some(ScalarFunction::Lower),
            "大文字の LOWER を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("lcase"),
            Some(ScalarFunction::Lower),
            "lcase を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("char_length"),
            Some(ScalarFunction::Length),
            "char_length を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("json_extract_path_text"),
            Some(ScalarFunction::JsonExtractString),
            "json_extract_path_text を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("regexp_matches"),
            Some(ScalarFunction::RegexpMatches),
            "regexp_matches を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("make_date"),
            Some(ScalarFunction::MakeDate),
            "make_date を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("make_time"),
            Some(ScalarFunction::MakeTime),
            "make_time を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("last_day"),
            Some(ScalarFunction::LastDay),
            "last_day を解決する"
        );
        assert_eq!(
            ScalarFunction::from_name("regexp_replace"),
            None,
            "未実装の関数は解決しない"
        );
    }

    #[test]
    fn return_type_checks_arguments() {
        // 引数の型と数を確かめる
        assert_eq!(
            ScalarFunction::Lower.return_type(&[Type::Varchar]),
            Ok(Type::Varchar),
            "lower は文字列を返す"
        );
        assert_eq!(
            ScalarFunction::Length.return_type(&[Type::Varchar]),
            Ok(Type::Int64),
            "length は BIGINT を返す"
        );
        assert_eq!(
            ScalarFunction::Lower.return_type(&[Type::Int32]),
            Err(TypeError::UnsupportedScalarArgument {
                function: "lower",
                index: 0,
                ty: Type::Int32,
            }),
            "lower は整数を受け付けない"
        );
        assert_eq!(
            ScalarFunction::SplitPart.return_type(&[Type::Varchar, Type::Varchar, Type::Float64]),
            Err(TypeError::UnsupportedScalarArgument {
                function: "split_part",
                index: 2,
                ty: Type::Float64,
            }),
            "split_part の添字は整数だけ"
        );
        assert_eq!(
            ScalarFunction::Lower.return_type(&[]),
            Err(TypeError::InvalidScalarArgumentCount {
                function: "lower",
                minimum: 1,
                maximum: 1,
                actual: 0,
            }),
            "引数がない lower を拒否する"
        );
        assert_eq!(
            ScalarFunction::MakeDate.return_type(&[Type::Int32, Type::Int64, Type::Varchar]),
            Ok(Type::Date),
            "make_date は DATE を返す"
        );
        assert_eq!(
            ScalarFunction::MakeTime.return_type(&[Type::Int64, Type::Int64, Type::Float64]),
            Ok(Type::Time),
            "make_time は TIME を返す"
        );
        assert_eq!(
            ScalarFunction::LastDay.return_type(&[Type::Date]),
            Ok(Type::Date),
            "last_day は DATE を返す"
        );
        assert_eq!(
            ScalarFunction::LastDay.return_type(&[Type::Time]),
            Err(TypeError::UnsupportedScalarArgument {
                function: "last_day",
                index: 0,
                ty: Type::Time,
            }),
            "last_day は TIME を受け付けない"
        );
    }

    #[test]
    fn lower_and_upper_convert_ascii() {
        // 文字列の大文字小文字を変換する
        let value = ScalarFunction::Lower
            .evaluate(&[Value::Varchar(String::from("AbC"))])
            .expect("評価できる");
        assert_eq!(value, Value::Varchar(String::from("abc")), "小文字になる");
        let value = ScalarFunction::Upper
            .evaluate(&[Value::Varchar(String::from("AbC"))])
            .expect("評価できる");
        assert_eq!(value, Value::Varchar(String::from("ABC")), "大文字になる");
        let value = ScalarFunction::Lower
            .evaluate(&[Value::Null])
            .expect("評価できる");
        assert_eq!(value, Value::Null, "NULL は NULL");
    }

    #[test]
    fn length_counts_unicode_characters() {
        // Unicode の文字数も数える
        let value = ScalarFunction::Length
            .evaluate(&[Value::Varchar(String::from("Hello🦆"))])
            .expect("評価できる");
        assert_eq!(value, Value::Int64(6), "Unicode の文字数");
        let value = ScalarFunction::Length
            .evaluate(&[Value::Null])
            .expect("評価できる");
        assert_eq!(value, Value::Null, "NULL は NULL");
    }

    #[test]
    fn split_part_handles_positive_negative_and_empty_delimiters() {
        // 正負の添字と空の区切り文字を確かめる
        let cases = [
            ("a;b;c", ";", 2, "b"),
            ("a;b;c", ";", -1, "c"),
            ("a;b;c", ";", -3, "a"),
            ("a;b;c", ";", 0, ""),
            ("a;b;c", ";", 4, ""),
            ("a;b;c", ";", -4, ""),
            ("a;b", "", 1, "a"),
            ("a;b", "", -1, "b"),
            ("a;b", "", 2, ";"),
            ("あい", "", 2, "い"),
        ];
        for (text, delimiter, index, expected) in cases {
            let value = ScalarFunction::SplitPart
                .evaluate(&[
                    Value::Varchar(String::from(text)),
                    Value::Varchar(String::from(delimiter)),
                    Value::Int32(index),
                ])
                .expect("評価できる");
            assert_eq!(
                value,
                Value::Varchar(String::from(expected)),
                "split_part の結果: text={text}, delimiter={delimiter}, index={index}"
            );
        }
        let value = ScalarFunction::SplitPart
            .evaluate(&[
                Value::Null,
                Value::Varchar(String::from(",")),
                Value::Int32(1),
            ])
            .expect("評価できる");
        assert_eq!(value, Value::Null, "NULL の入力は NULL");
    }

    #[test]
    fn evaluate_rejects_wrong_types() {
        // 束縛を通らない誤った型は実行時に拒否する
        let error = ScalarFunction::Lower
            .evaluate(&[Value::Int32(1)])
            .expect_err("型エラーになる");
        assert_eq!(error.kind, ExecErrorKind::Type, "型のエラー");
    }
}

//! スカラー関数の定義と評価。

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt;

use crate::cast::TypeError;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::json_functions;
use crate::regex_functions;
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
        } else {
            None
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
        }
    }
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

//! JSON 抽出関数 (`json_extract_string` / `json_extract`) の評価。
//! DuckDB 2.0.1 の JSONPath と JSON Pointer の一部に対応する。

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use nojson::{JsonValueKind, RawJson, RawJsonValue};

/// JSON 抽出関数の評価エラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonFunctionError {
    /// 入力が JSON として解釈できない。
    InvalidJson(String),
    /// パスが対応している構文ではない。
    InvalidPath(String),
}

impl fmt::Display for JsonFunctionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJson(message) => write!(f, "invalid JSON: {message}"),
            Self::InvalidPath(message) => write!(f, "invalid JSON path: {message}"),
        }
    }
}

impl core::error::Error for JsonFunctionError {}

impl From<nojson::JsonParseError> for JsonFunctionError {
    fn from(error: nojson::JsonParseError) -> Self {
        Self::InvalidJson(format!("{error}"))
    }
}

/// パスを構成する要素。
enum PathSegment {
    /// オブジェクトのキー。JSONPath の `.key` と単一キー形式で使う。
    Key(String),
    /// 配列の添字。JSONPath の `[N]` で使う。
    Index(usize),
    /// 配列の末尾からの添字。JSONPath の `[#-N]` と `[-N]` で使う。
    FromEnd(usize),
    /// JSON Pointer のトークン。対象がオブジェクトならキー、配列なら添字として扱う。
    PointerToken(String),
    /// 一致しないことを表す。DuckDB が一致なしとして扱う `$[#]` に使う。
    NeverMatches,
}

/// 解析済みのパス。
enum ParsedPath {
    /// たどるセグメント列。空ならルートを表す。
    Segments(Vec<PathSegment>),
    /// JSON Pointer のエスケープが不正で、どの値にも一致しない。
    NeverMatches,
}

/// JSON 文字列からパスで選んだ値を文字列として取り出す。
///
/// DuckDB の `json_extract_string` に相当する。
///
/// - `input` が JSON として不正な場合は [`JsonFunctionError::InvalidJson`] を返す。
/// - パスが見つからない場合と、選んだ値が JSON の `null` の場合は `Ok(None)` を返す。
/// - JSON 文字列は引用符を外し、エスケープを展開した文字列を返す。
/// - 数値と真偽値は元の JSON 表記を返す。
/// - オブジェクトと配列は空白を含まないコンパクトな JSON 表記に組み立てて返す。
///   文字列トークンは元の表記を保持し、数値の正規化は行わない。
///
/// パスは次の形式に対応する。
///
/// - 空文字列はルートを表す。
/// - `$` で始まる JSONPath。`$.key`、`$."quoted key"`、`$[0]`、`$[#-1]` に対応する。
///   `[#-N]` と `[-N]` は末尾からの添字で、`N` が 0 のときは先頭を選ぶ。
///   `$[#]` は DuckDB と同じく一致なしとして `Ok(None)` を返す。
///   JSONPath 内の空白は許さない。ワイルドカード (`$.*`、`$[*]`)、再帰 (`$..key`)、
///   スライス (`$[0:2]`)、フィルタ、ブラケット内の引用符付きキーには対応せず、
///   [`JsonFunctionError::InvalidPath`] を返す。
/// - `/` で始まる JSON Pointer。`/a/b/0` の形式で、`~1` を `/`、`~0` を `~` に戻す。
///   配列の添字は先頭の 0 を許さない。`~` の後ろが `0` でも `1` でもない場合は
///   一致なしとして `Ok(None)` を返す。
/// - それ以外は単一のオブジェクトキーとして扱う。ドットを含むキー (`a.b`) も
///   1 つのキーとして扱う。
pub fn extract_string(input: &str, path: &str) -> Result<Option<String>, JsonFunctionError> {
    let json = RawJson::parse(input)?;
    let path = parse_path(path)?;
    let Some(value) = resolve_path(json.value(), &path)? else {
        return Ok(None);
    };
    match value.kind() {
        JsonValueKind::Null => Ok(None),
        JsonValueKind::String => Ok(Some(value.to_unquoted_string_str()?.into_owned())),
        _ => Ok(Some(compact_json(value)?)),
    }
}

/// JSON 文字列からパスで選んだ値を JSON 表記として取り出す。
///
/// DuckDB の `json_extract` に相当する。
///
/// - `input` が JSON として不正な場合は [`JsonFunctionError::InvalidJson`] を返す。
/// - パスが見つからない場合は `Ok(None)` を返す。
/// - JSON の `null` は `Ok(Some("null"))` を返す。
/// - JSON 文字列は引用符付きのまま返す。
/// - 数値と真偽値は元の JSON 表記を返す。
/// - オブジェクトと配列は空白を含まないコンパクトな JSON 表記に組み立てて返す。
///   文字列トークンは元の表記を保持し、数値の正規化は行わない。
///
/// パスの対応範囲は [`extract_string`] と同じ。
pub fn extract_json(input: &str, path: &str) -> Result<Option<String>, JsonFunctionError> {
    let json = RawJson::parse(input)?;
    let path = parse_path(path)?;
    let Some(value) = resolve_path(json.value(), &path)? else {
        return Ok(None);
    };
    Ok(Some(compact_json(value)?))
}

/// JSON 配列の要素。
///
/// 配列を SQL のリストへ変換するときに、JSON の値の種類を保って渡す。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonArrayElement {
    /// JSON の `null`。
    Null,
    /// JSON の文字列。引用符を外してエスケープを展開した値。
    String(String),
    /// JSON の数値。元の表記。
    Number(String),
    /// JSON の真偽値。
    Boolean(bool),
    /// JSON のオブジェクトまたは配列。空白を含まない JSON 表記。
    Json(String),
}

/// JSON のテキストから配列の要素を取り出す。
///
/// 入力が配列でない場合と、JSON として解釈できない場合はエラーにする。
pub fn extract_array(input: &str) -> Result<Vec<JsonArrayElement>, JsonFunctionError> {
    let json = RawJson::parse(input)?;
    if !json.value().kind().is_array() {
        return Err(JsonFunctionError::InvalidJson(String::from(
            "expected a JSON array",
        )));
    }
    let mut elements = Vec::new();
    for value in json.value().to_array()? {
        let element = match value.kind() {
            JsonValueKind::Null => JsonArrayElement::Null,
            JsonValueKind::String => {
                JsonArrayElement::String(value.to_unquoted_string_str()?.into_owned())
            }
            JsonValueKind::Boolean => JsonArrayElement::Boolean(compact_json(value)? == "true"),
            JsonValueKind::Integer | JsonValueKind::Float => {
                JsonArrayElement::Number(compact_json(value)?)
            }
            JsonValueKind::Array | JsonValueKind::Object => {
                JsonArrayElement::Json(compact_json(value)?)
            }
        };
        elements.push(element);
    }
    Ok(elements)
}

/// パスを解析する。
///
/// 先頭が `$` なら JSONPath、`/` なら JSON Pointer、それ以外は単一のオブジェクトキーとして
/// 扱う。空文字列はルートを表す。
fn parse_path(path: &str) -> Result<ParsedPath, JsonFunctionError> {
    if path.is_empty() {
        return Ok(ParsedPath::Segments(Vec::new()));
    }
    if path.starts_with('$') {
        return parse_json_path(path).map(ParsedPath::Segments);
    }
    if path.starts_with('/') {
        return parse_json_pointer(path);
    }
    Ok(ParsedPath::Segments(alloc::vec![PathSegment::Key(
        String::from(path)
    )]))
}

/// `$` で始まる JSONPath を解析する。
fn parse_json_path(path: &str) -> Result<Vec<PathSegment>, JsonFunctionError> {
    // 先頭の `$` は呼び出し側で確認済み。
    let bytes = path.as_bytes();
    let mut segments = Vec::new();
    let mut position = 1;
    while position < bytes.len() {
        match bytes[position] {
            b'.' => {
                position += 1;
                if position >= bytes.len() {
                    return Err(invalid_path("JSONPath must not end with a dot"));
                }
                match bytes[position] {
                    b'.' => return Err(invalid_path("recursive descent is not supported")),
                    b'*' => return Err(invalid_path("wildcard is not supported")),
                    b'"' => {
                        let (key, next) = parse_quoted_key(path, position)?;
                        // DuckDB は空のキーを JSONPath で選べないため、空文字列は不正なパスとする。
                        if key.is_empty() {
                            return Err(invalid_path("empty object key is not supported"));
                        }
                        segments.push(PathSegment::Key(key));
                        position = next;
                    }
                    _ => {
                        let (key, next) = parse_unquoted_key(path, position)?;
                        segments.push(PathSegment::Key(String::from(key)));
                        position = next;
                    }
                }
            }
            b'[' => {
                let (segment, next) = parse_bracket(path, position)?;
                segments.push(segment);
                position = next;
            }
            _ => {
                return Err(invalid_path(
                    "JSONPath must continue with a dot or a bracket",
                ));
            }
        }
    }
    Ok(segments)
}

/// JSONPath の引用符で囲まれたキーを解析する。
///
/// 戻り値は展開したキーと、閉じ引用符の直後の位置である。
fn parse_quoted_key(path: &str, quote_start: usize) -> Result<(String, usize), JsonFunctionError> {
    let bytes = path.as_bytes();
    let mut position = quote_start + 1;
    while position < bytes.len() {
        match bytes[position] {
            // バックスラッシュの後ろの 1 バイトを飛ばす。引用符の検出にはこれで十分で、
            // エスケープの妥当性は閉じ引用符を見つけたあとに nojson で検証する。
            b'\\' => position += 2,
            b'"' => {
                let end = position + 1;
                let quoted = &path[quote_start..end];
                let parsed = RawJson::parse(quoted)
                    .map_err(|_| invalid_path("quoted key is not a valid JSON string"))?;
                let key = parsed
                    .value()
                    .to_unquoted_string_str()
                    .map_err(|_| invalid_path("quoted key is not a valid JSON string"))?
                    .into_owned();
                return Ok((key, end));
            }
            _ => position += 1,
        }
    }
    Err(invalid_path("quoted key is not terminated"))
}

/// JSONPath の引用符で囲まれていないキーを解析する。
///
/// 戻り値はキーの切片と、キーの直後の位置である。
fn parse_unquoted_key(path: &str, start: usize) -> Result<(&str, usize), JsonFunctionError> {
    let mut end = path.len();
    for (offset, character) in path[start..].char_indices() {
        if character == '.' || character == '[' {
            end = start + offset;
            break;
        }
        if character.is_whitespace() {
            return Err(invalid_path("whitespace is not allowed in JSONPath"));
        }
    }
    let key = &path[start..end];
    if key.is_empty() {
        return Err(invalid_path("object key must not be empty"));
    }
    // `$.*` はワイルドカードだが、`$.a*` は DuckDB と同じくリテラルのキーとして扱う。
    if key.starts_with('*') {
        return Err(invalid_path("wildcard is not supported"));
    }
    Ok((key, end))
}

/// JSONPath の角括弧で囲まれた添字を解析する。
///
/// 戻り値は添字のセグメントと、閉じ角括弧の直後の位置である。
fn parse_bracket(
    path: &str,
    bracket_start: usize,
) -> Result<(PathSegment, usize), JsonFunctionError> {
    let bytes = path.as_bytes();
    let mut position = bracket_start + 1;
    if position >= bytes.len() {
        return Err(invalid_path("unterminated bracket"));
    }
    match bytes[position] {
        b'*' => Err(invalid_path("wildcard is not supported")),
        b'?' => Err(invalid_path("filter is not supported")),
        b'"' | b'\'' => Err(invalid_path("quoted key in brackets is not supported")),
        b':' => Err(invalid_path("slice is not supported")),
        b'#' => {
            position += 1;
            if position < bytes.len() && bytes[position] == b']' {
                // DuckDB は `$[#]` を一致なしとして扱う。
                return Ok((PathSegment::NeverMatches, position + 1));
            }
            if position >= bytes.len() || bytes[position] != b'-' {
                return Err(invalid_path("expected #-N in bracket"));
            }
            position += 1;
            let start = position;
            while position < bytes.len() && bytes[position].is_ascii_digit() {
                position += 1;
            }
            if start == position {
                return Err(invalid_path("expected a digit after #- in bracket"));
            }
            let offset = parse_index(&path[start..position])?;
            if position >= bytes.len() || bytes[position] != b']' {
                return Err(invalid_path("expected ] after array index"));
            }
            Ok((PathSegment::FromEnd(offset), position + 1))
        }
        b'-' => {
            position += 1;
            let start = position;
            while position < bytes.len() && bytes[position].is_ascii_digit() {
                position += 1;
            }
            if start == position {
                return Err(invalid_path("expected a digit after - in bracket"));
            }
            let offset = parse_index(&path[start..position])?;
            if position >= bytes.len() || bytes[position] != b']' {
                return Err(invalid_path("expected ] after array index"));
            }
            Ok((PathSegment::FromEnd(offset), position + 1))
        }
        b'0'..=b'9' => {
            let start = position;
            while position < bytes.len() && bytes[position].is_ascii_digit() {
                position += 1;
            }
            let index = parse_index(&path[start..position])?;
            // `[0:2]` のようなスライスは、添字の後ろに `:` が現れることで見分ける。
            if position < bytes.len() && bytes[position] == b':' {
                return Err(invalid_path("slice is not supported"));
            }
            if position >= bytes.len() || bytes[position] != b']' {
                return Err(invalid_path("expected ] after array index"));
            }
            Ok((PathSegment::Index(index), position + 1))
        }
        _ => Err(invalid_path("unsupported bracket expression")),
    }
}

/// 配列の添字を数値に変換する。
fn parse_index(text: &str) -> Result<usize, JsonFunctionError> {
    text.parse::<usize>()
        .map_err(|_| invalid_path("array index is out of range"))
}

/// `/` で始まる JSON Pointer を解析する。
fn parse_json_pointer(path: &str) -> Result<ParsedPath, JsonFunctionError> {
    let mut segments = Vec::new();
    // 先頭の `/` を除いた残りを `/` で区切る。`/` だけのパスは空のキー 1 つになる。
    for token in path[1..].split('/') {
        match unescape_pointer_token(token) {
            Some(token) => segments.push(PathSegment::PointerToken(token)),
            // DuckDB は `~` の後ろが 0 でも 1 でもないポインタを一致なしとして扱う。
            None => return Ok(ParsedPath::NeverMatches),
        }
    }
    Ok(ParsedPath::Segments(segments))
}

/// JSON Pointer のトークンを展開する。
///
/// `~1` を `/`、`~0` を `~` に戻す。`~` の後ろが `0` でも `1` でもない場合は `None` を返す。
fn unescape_pointer_token(token: &str) -> Option<String> {
    let mut result = String::new();
    let mut characters = token.chars();
    while let Some(character) = characters.next() {
        if character != '~' {
            result.push(character);
            continue;
        }
        match characters.next()? {
            '0' => result.push('~'),
            '1' => result.push('/'),
            _ => return None,
        }
    }
    Some(result)
}

/// 解析済みのパスをたどって値を取り出す。
///
/// 途中の値が対象の型でない場合や、キーや添字が見つからない場合は `Ok(None)` を返す。
fn resolve_path<'text, 'raw>(
    root: RawJsonValue<'text, 'raw>,
    path: &ParsedPath,
) -> Result<Option<RawJsonValue<'text, 'raw>>, JsonFunctionError> {
    let segments = match path {
        ParsedPath::Segments(segments) => segments,
        ParsedPath::NeverMatches => return Ok(None),
    };
    let mut current = root;
    for segment in segments {
        match segment {
            PathSegment::Key(key) => {
                if !current.kind().is_object() {
                    return Ok(None);
                }
                match current.to_member(key)?.optional() {
                    Some(value) => current = value,
                    None => return Ok(None),
                }
            }
            PathSegment::Index(index) => {
                if !current.kind().is_array() {
                    return Ok(None);
                }
                match current.to_array()?.nth(*index) {
                    Some(value) => current = value,
                    None => return Ok(None),
                }
            }
            PathSegment::FromEnd(offset) => {
                if !current.kind().is_array() {
                    return Ok(None);
                }
                let length = current.to_array()?.count();
                let index = if *offset == 0 {
                    0
                } else {
                    match length.checked_sub(*offset) {
                        Some(index) => index,
                        None => return Ok(None),
                    }
                };
                match current.to_array()?.nth(index) {
                    Some(value) => current = value,
                    None => return Ok(None),
                }
            }
            PathSegment::PointerToken(token) => match current.kind() {
                JsonValueKind::Object => match current.to_member(token)?.optional() {
                    Some(value) => current = value,
                    None => return Ok(None),
                },
                JsonValueKind::Array => {
                    let Some(index) = parse_pointer_array_index(token) else {
                        return Ok(None);
                    };
                    match current.to_array()?.nth(index) {
                        Some(value) => current = value,
                        None => return Ok(None),
                    }
                }
                _ => return Ok(None),
            },
            PathSegment::NeverMatches => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// JSON Pointer のトークンを配列の添字として解釈する。
///
/// RFC 6901 に従い、`0` 以外の先頭の 0 や数字以外の文字を含むトークンは添字として扱わない。
fn parse_pointer_array_index(token: &str) -> Option<usize> {
    if token.is_empty() {
        return None;
    }
    if token == "0" {
        return Some(0);
    }
    let bytes = token.as_bytes();
    if bytes[0] == b'0' {
        return None;
    }
    if !bytes.iter().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    token.parse::<usize>().ok()
}

/// 値を空白を含まないコンパクトな JSON 表記に組み立てる。
///
/// 文字列、数値、真偽値、`null` は元の JSON 表記をそのまま使う。オブジェクトと配列は
/// 子要素を再帰的に組み立て直し、要素間の空白を除去する。
fn compact_json(value: RawJsonValue<'_, '_>) -> Result<String, JsonFunctionError> {
    match value.kind() {
        JsonValueKind::Object => {
            let mut output = String::new();
            output.push('{');
            let mut first = true;
            for (key, member) in value.to_object()? {
                if !first {
                    output.push(',');
                }
                first = false;
                output.push_str(key.as_raw_str());
                output.push(':');
                output.push_str(&compact_json(member)?);
            }
            output.push('}');
            Ok(output)
        }
        JsonValueKind::Array => {
            let mut output = String::new();
            output.push('[');
            let mut first = true;
            for member in value.to_array()? {
                if !first {
                    output.push(',');
                }
                first = false;
                output.push_str(&compact_json(member)?);
            }
            output.push(']');
            Ok(output)
        }
        _ => Ok(String::from(value.as_raw_str())),
    }
}

/// 不正なパスを作る。
fn invalid_path(reason: &str) -> JsonFunctionError {
    JsonFunctionError::InvalidPath(String::from(reason))
}

#[cfg(test)]
mod tests {
    use super::{JsonFunctionError, extract_json, extract_string};
    use alloc::string::{String, ToString};

    #[test]
    fn extracts_scalar_values() {
        // 文字列、数値、真偽値、null をそれぞれ抽出する
        let json = r#"{"s":"hello","n":42,"b":true,"f":false,"z":null}"#;
        assert_eq!(
            extract_string(json, "$.s").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("hello")),
            "文字列は引用符を外して返る"
        );
        assert_eq!(
            extract_string(json, "$.n").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("42")),
            "数値は元の表記で返る"
        );
        assert_eq!(
            extract_string(json, "$.b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("true")),
            "真偽値は元の表記で返る"
        );
        assert_eq!(
            extract_string(json, "$.f").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("false")),
            "false も元の表記で返る"
        );
        assert_eq!(
            extract_string(json, "$.z").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "null は None になる"
        );
        assert_eq!(
            extract_json(json, "$.s").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("\"hello\"")),
            "extract_json の文字列は引用符付きで返る"
        );
        assert_eq!(
            extract_json(json, "$.n").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("42")),
            "extract_json の数値は元の表記で返る"
        );
        assert_eq!(
            extract_json(json, "$.b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("true")),
            "extract_json の真偽値は元の表記で返る"
        );
        assert_eq!(
            extract_json(json, "$.z").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("null")),
            "extract_json の null は文字列 null で返る"
        );
    }

    #[test]
    fn extracts_objects_and_arrays_without_whitespace() {
        // オブジェクトと配列は要素間の空白を除去してコンパクトに返す
        let json = r#"{"a": { "f" : [10, 20] }, "s": { "k" : "x y" }, "e": []}"#;
        assert_eq!(
            extract_string(json, "$.a").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r#"{"f":[10,20]}"#)),
            "オブジェクトは空白なしで返る"
        );
        assert_eq!(
            extract_string(json, "$.a.f").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("[10,20]")),
            "配列は空白なしで返る"
        );
        assert_eq!(
            extract_string(json, "$.s").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r#"{"k":"x y"}"#)),
            "文字列の中の空白は保持される"
        );
        assert_eq!(
            extract_string(json, "$.e").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("[]")),
            "空の配列は [] になる"
        );
        assert_eq!(
            extract_json(json, "$.a").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r#"{"f":[10,20]}"#)),
            "extract_json でもオブジェクトは空白なしで返る"
        );
    }

    #[test]
    fn returns_none_for_missing_paths() {
        // 見つからないパスは None になる
        let json = r#"{"a":1,"arr":[10,20]}"#;
        assert_eq!(
            extract_string(json, "$.missing").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "存在しないキーは None"
        );
        assert_eq!(
            extract_json(json, "$.missing").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "extract_json でも存在しないキーは None"
        );
        assert_eq!(
            extract_string(json, "$.arr[5]").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "範囲外の添字は None"
        );
        assert_eq!(
            extract_string(json, "$.arr[#-5]").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "末尾からの添字が範囲外なら None"
        );
        assert_eq!(
            extract_string(json, "$.arr.a").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "配列に対するキーは None"
        );
        assert_eq!(
            extract_string(json, "$[0]").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "オブジェクトに対する添字は None"
        );
    }

    #[test]
    fn extracts_root_values() {
        // 空文字列と $ はルートを表す
        let json = r#"{ "a" : 1 }"#;
        assert_eq!(
            extract_string(json, "").expect("正しい JSON なのでルートを抽出できるはず"),
            Some(String::from(r#"{"a":1}"#)),
            "空文字列はルート"
        );
        assert_eq!(
            extract_string(json, "$").expect("正しい JSON なのでルートを抽出できるはず"),
            Some(String::from(r#"{"a":1}"#)),
            "$ はルート"
        );
        assert_eq!(
            extract_json(json, "").expect("正しい JSON なのでルートを抽出できるはず"),
            Some(String::from(r#"{"a":1}"#)),
            "extract_json の空文字列もルート"
        );
        assert_eq!(
            extract_string("null", "").expect("正しい JSON なので評価できるはず"),
            None,
            "ルートが null なら extract_string は None"
        );
        assert_eq!(
            extract_json("null", "").expect("正しい JSON なので評価できるはず"),
            Some(String::from("null")),
            "ルートが null なら extract_json は null を返す"
        );
        assert_eq!(
            extract_string("42", "$").expect("正しい JSON なので評価できるはず"),
            Some(String::from("42")),
            "ルートが数値ならその表記を返す"
        );
        assert_eq!(
            extract_json(r#""hi""#, "$").expect("正しい JSON なので評価できるはず"),
            Some(String::from(r#""hi""#)),
            "ルートが文字列なら引用符付きで返す"
        );
    }

    #[test]
    fn distinguishes_quoted_keys_from_nested_paths() {
        // $."a.b" は 1 つのキー、$.a.b は a の下の b として扱う
        let json = r#"{"a.b":1,"a":{"b":2},"a b":3,"a\"b":4}"#;
        assert_eq!(
            extract_string(json, "$.a.b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("2")),
            "$.a.b は入れ子の b"
        );
        assert_eq!(
            extract_string(json, r#"$."a.b""#).expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("1")),
            r#"$."a.b" はドットを含む 1 つのキー"#
        );
        assert_eq!(
            extract_string(json, r#"$."a b""#).expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("3")),
            "引用符付きキーは空白を含める"
        );
        assert_eq!(
            extract_string(json, r#"$."a\"b""#).expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("4")),
            "引用符付きキーのエスケープは展開される"
        );
        assert_eq!(
            extract_string(r#"{"\u0061":5}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("5")),
            "JSON のキーにある Unicode エスケープは展開される"
        );
    }

    #[test]
    fn follows_array_indices() {
        // 配列の添字と末尾からの添字をたどる
        let json = r#"[10,20,30]"#;
        assert_eq!(
            extract_string(json, "$[0]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("10")),
            "先頭の要素"
        );
        assert_eq!(
            extract_string(json, "$[1]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("20")),
            "2 番目の要素"
        );
        assert_eq!(
            extract_string(json, "$[#-1]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("30")),
            "[#-1] は末尾の要素"
        );
        assert_eq!(
            extract_string(json, "$[#-2]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("20")),
            "[#-2] は末尾から 2 番目の要素"
        );
        assert_eq!(
            extract_string(json, "$[#-0]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("10")),
            "[#-0] は先頭の要素"
        );
        assert_eq!(
            extract_string(json, "$[-1]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("30")),
            "[-1] も末尾の要素"
        );
        assert_eq!(
            extract_string(json, "$[#]").expect("正しい JSON とパスなので評価できるはず"),
            None,
            "$[#] は DuckDB と同じく一致なしとして None"
        );
        let nested = r#"{"a":{"b":[10,20]}}"#;
        assert_eq!(
            extract_string(nested, "$.a.b[1]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("20")),
            "入れ子の配列の添字"
        );
    }

    #[test]
    fn distinguishes_bare_bracket_path_from_json_path() {
        // $ で始まらない [0] は単一のオブジェクトキーとして扱う
        assert_eq!(
            extract_string(r#"{"[0]":"x"}"#, "[0]")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("x")),
            "[0] はキー [0]"
        );
        assert_eq!(
            extract_string("[10,20]", "$[0]").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("10")),
            "$[0] は配列の先頭"
        );
        assert_eq!(
            extract_string(r#"{"0":"x"}"#, "$[0]").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "$[0] はオブジェクトのキー 0 を選ばない"
        );
        assert_eq!(
            extract_string(r#"{"[0]":"x"}"#, r#"$."[0]""#)
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("x")),
            r#"$."[0]" はキー [0] を選ぶ"#
        );
    }

    #[test]
    fn follows_json_pointer() {
        // JSON Pointer のキーと配列の添字をたどる
        let json = r#"{"a":{"b":[10,20]}}"#;
        assert_eq!(
            extract_string(json, "/a/b/0").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("10")),
            "JSON Pointer の配列の添字"
        );
        assert_eq!(
            extract_string(json, "/a/b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("[10,20]")),
            "JSON Pointer で配列そのものを選ぶ"
        );
        assert_eq!(
            extract_string(json, "/a/b/1").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("20")),
            "JSON Pointer の 2 番目の要素"
        );
        assert_eq!(
            extract_string(json, "/a/b/2").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "JSON Pointer の範囲外の添字は None"
        );
        assert_eq!(
            extract_string(json, "/a/b/00").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "JSON Pointer は先頭に 0 がある添字を解釈しない"
        );
        assert_eq!(
            extract_string(r#"{"a/b":{"c~d":5}}"#, "/a~1b/c~0d")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("5")),
            "~1 は /、~0 は ~ に戻る"
        );
        assert_eq!(
            extract_string(r#"{"":1}"#, "/").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("1")),
            "JSON Pointer の / は空のキー"
        );
        assert_eq!(
            extract_string(r#"{"a":1}"#, "/").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "空のキーがなければ / は None"
        );
        assert_eq!(
            extract_string(r#"{"":{"a":1}}"#, "//a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("1")),
            "//a は空のキーの下の a"
        );
        assert_eq!(
            extract_string(r#"{"a~2":1}"#, "/a~2").expect("正しい JSON とパスなので抽出できるはず"),
            None,
            "不正な ~ エスケープは一致なしになる"
        );
    }

    #[test]
    fn treats_other_paths_as_single_object_key() {
        // $ と / で始まらないパスはドットを含んでも単一のキーになる
        assert_eq!(
            extract_string(r#"{"a.b":1}"#, "a.b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("1")),
            "a.b はキー a.b"
        );
        assert_eq!(
            extract_string(r#"{"a b":1}"#, "a b").expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("1")),
            "空白を含む単一のキーも扱える"
        );
        assert_eq!(
            extract_string(r#"{"a":{"b":2}}"#, "a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r#"{"b":2}"#)),
            "単一のキーでオブジェクトを選べる"
        );
    }

    #[test]
    fn unquotes_escaped_strings() {
        // extract_string はエスケープを展開して引用符を外す
        assert_eq!(
            extract_string(r#"{"a":"line\nquote\""}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("line\nquote\"")),
            "改行と引用符のエスケープが展開される"
        );
        assert_eq!(
            extract_string(r#"{"a":"\u0041"}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("A")),
            "Unicode エスケープが展開される"
        );
        assert_eq!(
            extract_string(r#"{"a":"a\\b"}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r"a\b")),
            "バックスラッシュのエスケープが展開される"
        );
        assert_eq!(
            extract_string(r#"{"a":"tab\t"}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from("tab\t")),
            "タブのエスケープが展開される"
        );
        assert_eq!(
            extract_json(r#"{"a":"line\nquote\""}"#, "$.a")
                .expect("正しい JSON とパスなので抽出できるはず"),
            Some(String::from(r#""line\nquote\"""#)),
            "extract_json は元のエスケープ表記を保持する"
        );
    }

    #[test]
    fn rejects_invalid_json() {
        // 不正な JSON は InvalidJson になる
        let error = extract_string("{", "$").expect_err("不正な JSON なのでエラーになるはず");
        assert!(
            matches!(error, JsonFunctionError::InvalidJson(_)),
            "extract_string は InvalidJson を返す"
        );
        let error = extract_json("not json", "$").expect_err("不正な JSON なのでエラーになるはず");
        assert!(
            matches!(error, JsonFunctionError::InvalidJson(_)),
            "extract_json は InvalidJson を返す"
        );
        let error = extract_string("", "").expect_err("空の入力は不正な JSON になるはず");
        assert!(
            matches!(error, JsonFunctionError::InvalidJson(_)),
            "空の入力も InvalidJson を返す"
        );
        let error =
            extract_string("{} x", "$").expect_err("後ろに余分な文字があるのでエラーになるはず");
        assert!(
            matches!(error, JsonFunctionError::InvalidJson(_)),
            "後ろに余分な文字がある JSON は InvalidJson を返す"
        );
    }

    #[test]
    fn rejects_unsupported_paths() {
        // 対応していない構文のパスは InvalidPath になる
        // Ake は JSONPath 内の空白を許さない。DuckDB は `$.a ` や `$.a b` を
        // キー `a ` や `a b` として解釈するが、仕様で空白を禁止しているため
        // ここでは InvalidPath になることを確認する。
        let json = r#"{"a":{"b":1},"arr":[1,2,3]}"#;
        for path in [
            "$.*",
            "$[*]",
            "$..b",
            "$[0:2]",
            "$[?(@.a=1)]",
            r#"$["a"]"#,
            "$foo",
            "$.",
            "$ .a",
            "$.a ",
            "$.a b",
            r#"$."a"#,
            r#"$."""#,
            "$[",
            "$[+1]",
            "$[0",
        ] {
            let error =
                extract_string(json, path).expect_err("対応していないパスなのでエラーになるはず");
            assert!(
                matches!(error, JsonFunctionError::InvalidPath(_)),
                "未対応のパス {path:?} は InvalidPath を返す"
            );
        }
    }

    #[test]
    fn error_display_messages_are_english() {
        // エラーの表示は英語で、種別が分かる接頭辞が付く
        let error = extract_string("{", "$").expect_err("不正な JSON なのでエラーになるはず");
        assert!(
            error.to_string().starts_with("invalid JSON: "),
            "InvalidJson の表示は invalid JSON: で始まる"
        );
        let error =
            extract_string("{}", "$.*").expect_err("ワイルドカードは未対応なのでエラーになるはず");
        assert!(
            error.to_string().starts_with("invalid JSON path: "),
            "InvalidPath の表示は invalid JSON path: で始まる"
        );
    }
}

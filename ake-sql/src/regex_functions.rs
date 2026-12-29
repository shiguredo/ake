//! 正規表現関数の評価。
//!
//! DuckDB 2.0.1 の `regexp_matches` と `regexp_full_match` と同じ結果を返す。

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt;

use regex::{Regex, RegexBuilder};

/// 正規表現関数の評価で起きたエラー。
// エラーの種類を名前で区別するため、同じ接頭辞を保つ。
#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegexFunctionError {
    /// 正規表現のパターンをコンパイルできない。文字列は英語のエラーメッセージ。
    InvalidPattern(String),
    /// オプション文字列に、この関数では使えない文字や解釈できない文字が含まれる。
    /// 文字列は英語のエラーメッセージ。
    InvalidOptions(String),
    /// 置換文字列のエスケープやグループ参照が不正。文字列は英語のエラーメッセージ。
    InvalidReplacement(String),
    /// キャプチャグループの指定が範囲外。文字列は英語のエラーメッセージ。
    InvalidGroup(String),
}

impl fmt::Display for RegexFunctionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPattern(message) => f.write_str(message),
            Self::InvalidOptions(message) => f.write_str(message),
            Self::InvalidReplacement(message) => f.write_str(message),
            Self::InvalidGroup(message) => f.write_str(message),
        }
    }
}

impl core::error::Error for RegexFunctionError {}

/// 正規表現関数のオプションを解釈した結果。
struct RegexOptions {
    /// 大文字小文字を区別しない。
    case_insensitive: bool,
    /// `.` を改行にも一致させる。
    dot_matches_new_line: bool,
    /// パターンを正規表現ではなくリテラル文字列として扱う。
    literal: bool,
    /// 一致したすべての箇所を置換する。
    global: bool,
    /// 一致しない場合は入力をそのまま返す。
    keep: bool,
}

/// オプション文字列を解釈する。
///
/// DuckDB 2.0.1 の `ParseRegexOptions` に合わせる。`c` と `i`、`s` と `m`/`n`/`p` は
/// 後から出た文字の指定が勝つ。`g` は `regexp_replace` 専用、`k` は
/// `regexp_extract` 専用であり、この 2 関数では使えないためエラーにする。
fn parse_options(
    options: &str,
    allow_global: bool,
    allow_keep: bool,
) -> Result<RegexOptions, RegexFunctionError> {
    let mut parsed = RegexOptions {
        case_insensitive: false,
        dot_matches_new_line: false,
        literal: false,
        global: false,
        keep: false,
    };
    for ch in options.chars() {
        match ch {
            // DuckDB と同じく、オプション文字列内の空白は無視する。
            ' ' | '\t' | '\n' => {}
            'c' => parsed.case_insensitive = false,
            'i' => parsed.case_insensitive = true,
            'l' => parsed.literal = true,
            // m / n / p は `.` を改行に一致させない指定で、既定と同じ。
            // 後から s が来た場合に s が勝つよう、ここで false に戻す。
            'm' | 'n' | 'p' => parsed.dot_matches_new_line = false,
            's' => parsed.dot_matches_new_line = true,
            'g' if allow_global => parsed.global = true,
            'g' => {
                return Err(RegexFunctionError::InvalidOptions(String::from(
                    "option 'g' (global replace) is only valid for regexp_replace",
                )));
            }
            'k' if allow_keep => parsed.keep = true,
            'k' => {
                return Err(RegexFunctionError::InvalidOptions(String::from(
                    "option 'k' (keep input on no match) is only valid for regexp_extract",
                )));
            }
            other => {
                return Err(RegexFunctionError::InvalidOptions(format!(
                    "unrecognized regex option {other:?}"
                )));
            }
        }
    }
    Ok(parsed)
}

/// パターンとオプションから正規表現をコンパイルする。
///
/// `full_match` が true のときは、入力全体に一致したときだけ一致するよう
/// `\A(?:...)` と `\z` でパターンを囲む。`^` と `$` は改行の扱いで入力全体の境界と
/// ずれるため使わない。パターンを `(?:...)` で囲むのは、パターン内の `(?i)` などの
/// インラインフラグが外側に漏れないようにするためである。
fn compile(
    pattern: &str,
    options: &RegexOptions,
    full_match: bool,
) -> Result<Regex, RegexFunctionError> {
    // `l` はパターンをリテラル文字列として扱うため、メタ文字をすべてエスケープする。
    let mut pattern = if options.literal {
        Cow::Owned(regex::escape(pattern))
    } else {
        Cow::Borrowed(pattern)
    };
    if full_match {
        pattern = Cow::Owned(format!(r"\A(?:{pattern})\z"));
    }
    RegexBuilder::new(pattern.as_ref())
        .case_insensitive(options.case_insensitive)
        .dot_matches_new_line(options.dot_matches_new_line)
        // DuckDB 2.0.1 の既定と同じく複数行モードにはしない。
        // パターン内の `(?m)` などは regex クレートが解釈する。
        .build()
        .map_err(|error| {
            RegexFunctionError::InvalidPattern(format!(
                "invalid regular expression pattern: {error}"
            ))
        })
}

/// 正規表現が入力のどこかに一致するかを返す。
///
/// DuckDB 2.0.1 の `regexp_matches` と同じく部分一致で判定する。`options` は
/// DuckDB の `ParseRegexOptions` と同じ規則で解釈する。`input` と `pattern` が
/// NULL の場合の扱いは呼び出し側の責務であり、この関数は扱わない。
///
/// オプション文字列が不正な場合、またはパターンをコンパイルできない場合にエラーを
/// 返す。
pub fn regexp_matches(
    input: &str,
    pattern: &str,
    options: &str,
) -> Result<bool, RegexFunctionError> {
    let options = parse_options(options, false, false)?;
    let regex = compile(pattern, &options, false)?;
    Ok(regex.is_match(input))
}

/// 正規表現が入力全体に一致するかを返す。
///
/// DuckDB 2.0.1 の `regexp_full_match` と同じく全体一致で判定する。`options` は
/// DuckDB の `ParseRegexOptions` と同じ規則で解釈する。`input` と `pattern` が
/// NULL の場合の扱いは呼び出し側の責務であり、この関数は扱わない。
///
/// オプション文字列が不正な場合、またはパターンをコンパイルできない場合にエラーを
/// 返す。
pub fn regexp_full_match(
    input: &str,
    pattern: &str,
    options: &str,
) -> Result<bool, RegexFunctionError> {
    let options = parse_options(options, false, false)?;
    let regex = compile(pattern, &options, true)?;
    Ok(regex.is_match(input))
}

/// 正規表現の指定したキャプチャグループを取り出す。
///
/// DuckDB 2.0.1 の `regexp_extract` と同じく、入力に一致しない場合と、指定した
/// グループが存在しない場合は空文字列を返す。`group` が 0 の場合は一致した全体を返す。
/// グループ番号の範囲 (0 から 9) の検証は呼び出し側で行う。
/// `input` と `pattern` が NULL の場合の扱いは呼び出し側の責務であり、この関数は扱わない。
pub fn regexp_extract(
    input: &str,
    pattern: &str,
    group: usize,
    options: &str,
) -> Result<String, RegexFunctionError> {
    let options = parse_options(options, false, true)?;
    let regex = compile(pattern, &options, false)?;
    let Some(captures) = regex.captures(input) else {
        return if options.keep {
            Ok(input.to_string())
        } else {
            Ok(String::new())
        };
    };
    Ok(captures
        .get(group)
        .map(|matched| matched.as_str().to_string())
        .unwrap_or_default())
}

/// 置換文字列の要素。
enum ReplacementPart {
    /// そのまま出力する文字列。
    Text(String),
    /// 指定したキャプチャグループの値。
    Group(usize),
}

/// 置換文字列を解析する。
///
/// DuckDB と同じく、`\0` から `\9` はキャプチャグループ、`\\` はバックスラッシュ
/// 1 個として扱う。`$` はリテラルであり、`\` の後ろが数字でも `\` でもない場合や、
/// 末尾に `\` が残る場合はエラーにする。存在しないグループを参照する場合もエラーにする。
fn parse_replacement(
    replacement: &str,
    captures_len: usize,
) -> Result<Vec<ReplacementPart>, RegexFunctionError> {
    let mut parts = Vec::new();
    let mut text = String::new();
    let mut chars = replacement.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            text.push(ch);
            continue;
        }
        let Some(escaped) = chars.next() else {
            return Err(RegexFunctionError::InvalidReplacement(String::from(
                "replacement string ends with a backslash",
            )));
        };
        if escaped == '\\' {
            text.push('\\');
            continue;
        }
        let Some(digit) = escaped.to_digit(10) else {
            return Err(RegexFunctionError::InvalidReplacement(format!(
                "invalid replacement escape: \\{escaped}"
            )));
        };
        let group = digit as usize;
        if group >= captures_len {
            return Err(RegexFunctionError::InvalidReplacement(format!(
                "replacement references a missing group: group={group}"
            )));
        }
        if !text.is_empty() {
            parts.push(ReplacementPart::Text(core::mem::take(&mut text)));
        }
        parts.push(ReplacementPart::Group(group));
    }
    if !text.is_empty() {
        parts.push(ReplacementPart::Text(text));
    }
    Ok(parts)
}

/// 置換文字列を、一致した範囲に展開する。
fn expand_replacement(
    captures: &regex::Captures<'_>,
    parts: &[ReplacementPart],
    output: &mut String,
) {
    for part in parts {
        match part {
            ReplacementPart::Text(text) => output.push_str(text),
            ReplacementPart::Group(group) => {
                if let Some(matched) = captures.get(*group) {
                    output.push_str(matched.as_str());
                }
            }
        }
    }
}

/// 正規表現の一致を置換する。
///
/// DuckDB 2.0.1 の `regexp_replace` と同じく、`g` オプションがない場合は最初の
/// 一致だけを置換する。置換文字列の `\1` などはキャプチャグループとして展開し、
/// `$1` はリテラルとして扱う。一致しない場合は入力をそのまま返す。
pub fn regexp_replace(
    input: &str,
    pattern: &str,
    replacement: &str,
    options: &str,
) -> Result<String, RegexFunctionError> {
    let options = parse_options(options, true, false)?;
    let regex = compile(pattern, &options, false)?;
    let parts = parse_replacement(replacement, regex.captures_len())?;
    let mut output = String::with_capacity(input.len());
    if options.global {
        let mut last_end = 0usize;
        for captures in regex.captures_iter(input) {
            let Some(matched) = captures.get(0) else {
                continue;
            };
            output.push_str(&input[last_end..matched.start()]);
            expand_replacement(&captures, &parts, &mut output);
            last_end = matched.end();
        }
        output.push_str(&input[last_end..]);
    } else if let Some(captures) = regex.captures(input) {
        let Some(matched) = captures.get(0) else {
            return Ok(input.to_string());
        };
        output.push_str(&input[..matched.start()]);
        expand_replacement(&captures, &parts, &mut output);
        output.push_str(&input[matched.end()..]);
    } else {
        output.push_str(input);
    }
    Ok(output)
}

/// 正規表現に一致したキャプチャグループをすべて取り出す。
///
/// DuckDB 2.0.1 の `regexp_extract_all` と同じく、一致しない場合は空のベクタを返す。
/// 指定したグループが一致に参加しなかった箇所は `None` になる。負のグループは
/// 空のベクタを返す。存在しないグループを指定した場合はエラーにする。
pub fn regexp_extract_all(
    input: &str,
    pattern: &str,
    group: i128,
    options: &str,
) -> Result<Vec<Option<String>>, RegexFunctionError> {
    let options = parse_options(options, false, false)?;
    let regex = compile(pattern, &options, false)?;
    if group < 0 {
        return Ok(Vec::new());
    }
    let group = usize::try_from(group).map_err(|_| {
        RegexFunctionError::InvalidGroup(format!("regex group is out of range: group={group}"))
    })?;
    if group >= regex.captures_len() {
        return Err(RegexFunctionError::InvalidGroup(format!(
            "regex group does not exist: group={group}"
        )));
    }
    let mut output = Vec::new();
    for captures in regex.captures_iter(input) {
        output.push(
            captures
                .get(group)
                .map(|matched| matched.as_str().to_string()),
        );
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::format;
    use alloc::string::String;
    use alloc::vec;

    #[test]
    fn partial_match_differs_from_full_match() {
        // 部分一致は入力のどこかに一致すれば true になる。
        assert_eq!(
            regexp_matches("hello world", "wor", ""),
            Ok(true),
            "部分一致は入力の途中に一致すること"
        );
        assert_eq!(
            regexp_matches("foobar", "foo", ""),
            Ok(true),
            "部分一致は入力の先頭に一致すること"
        );
        // 全体一致は入力の一部にしか一致しない場合は false になる。
        assert_eq!(
            regexp_full_match("hello world", "wor", ""),
            Ok(false),
            "全体一致は入力の途中に一致するだけでは false になること"
        );
        assert_eq!(
            regexp_full_match("foobar", "foo", ""),
            Ok(false),
            "全体一致は入力の先頭に一致するだけでは false になること"
        );
        assert_eq!(
            regexp_full_match("hello world", "hello world", ""),
            Ok(true),
            "全体一致は入力全体に一致するとき true になること"
        );
        // DuckDB 2.0.1 では regexp_full_match('foo', 'o+') は false である。
        assert_eq!(
            regexp_matches("foo", "o+", ""),
            Ok(true),
            "部分一致では o+ が入力の一部に一致すること"
        );
        assert_eq!(
            regexp_full_match("foo", "o+", ""),
            Ok(false),
            "全体一致では o+ が入力全体を覆わないため false になること"
        );
    }

    #[test]
    fn case_insensitive_option_order() {
        // 既定は大文字小文字を区別する。
        assert_eq!(
            regexp_matches("Hello", "hello", ""),
            Ok(false),
            "オプションなしでは大文字小文字を区別すること"
        );
        // `c` は明示的に区別する指定で、既定と同じ。
        assert_eq!(
            regexp_matches("Hello", "hello", "c"),
            Ok(false),
            "オプション c では大文字小文字を区別すること"
        );
        // `i` は区別しない指定。
        assert_eq!(
            regexp_matches("Hello", "hello", "i"),
            Ok(true),
            "オプション i では大文字小文字を区別しないこと"
        );
        // 両方指定した場合は後から出たものが勝つ。
        assert_eq!(
            regexp_matches("Hello", "hello", "ci"),
            Ok(true),
            "オプション ci では後ろの i が勝つこと"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", "ic"),
            Ok(false),
            "オプション ic では後ろの c が勝つこと"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", "iic"),
            Ok(false),
            "オプション iic では最後の c が勝つこと"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", "cii"),
            Ok(true),
            "オプション cii では最後の i が勝つこと"
        );
        // 全体一致でも同じ規則が適用される。
        assert_eq!(
            regexp_full_match("Hello", "hello", "ci"),
            Ok(true),
            "全体一致でも後ろの i が勝つこと"
        );
        assert_eq!(
            regexp_full_match("Hello", "hello", "ic"),
            Ok(false),
            "全体一致でも後ろの c が勝つこと"
        );
    }

    #[test]
    fn literal_option_treats_pattern_as_text() {
        // `l` を付けると `.` は任意の 1 文字ではなく文字として扱われる。
        assert_eq!(
            regexp_matches("a.b", "a.b", "l"),
            Ok(true),
            "リテラル指定では . が文字として一致すること"
        );
        assert_eq!(
            regexp_matches("axb", "a.b", "l"),
            Ok(false),
            "リテラル指定では . が任意の文字に一致しないこと"
        );
        // エスケープ済みのパターンはバックスラッシュごと文字として扱われる。
        assert_eq!(
            regexp_matches("a.b", r"a\.b", "l"),
            Ok(false),
            "リテラル指定ではバックスラッシュも文字として扱うこと"
        );
        assert_eq!(
            regexp_full_match("a.b", "a.b", "l"),
            Ok(true),
            "全体一致でもリテラル指定では . が文字として一致すること"
        );
        assert_eq!(
            regexp_full_match("axb", "a.b", "l"),
            Ok(false),
            "全体一致でもリテラル指定では . が任意の文字に一致しないこと"
        );
        // リテラル指定では正規表現のインラインフラグもただの文字列になる。
        assert_eq!(
            regexp_matches("(?i)abc", "(?i)abc", "l"),
            Ok(true),
            "リテラル指定では (?i) も文字として一致すること"
        );
        // リテラル指定では不正な正規表現になる文字も文字として扱える。
        assert_eq!(
            regexp_matches("[", "[", "l"),
            Ok(true),
            "リテラル指定では [ も文字として一致すること"
        );
        // リテラル指定でも大文字小文字の指定は有効で、後から出たものが勝つ。
        assert_eq!(
            regexp_matches("A", "a", "li"),
            Ok(true),
            "リテラル指定と i の組み合わせでは大文字小文字を区別しないこと"
        );
        assert_eq!(
            regexp_matches("A", "a", "lc"),
            Ok(false),
            "リテラル指定と c の組み合わせでは大文字小文字を区別すること"
        );
        assert_eq!(
            regexp_matches("A", "a", "lic"),
            Ok(false),
            "リテラル指定でも後ろの c が勝つこと"
        );
        // リテラル指定でも改行を含む文字列はそのまま一致する。
        assert_eq!(
            regexp_matches("a\nb", "a\nb", "l"),
            Ok(true),
            "リテラル指定では改行も文字として一致すること"
        );
    }

    #[test]
    fn dot_option_s_allows_newline() {
        // 既定では `.` は改行に一致しない。
        assert_eq!(
            regexp_matches("a\nb", "a.b", ""),
            Ok(false),
            "既定では . が改行に一致しないこと"
        );
        // `s` を付けると `.` が改行にも一致する。
        assert_eq!(
            regexp_matches("a\nb", "a.b", "s"),
            Ok(true),
            "オプション s では . が改行に一致すること"
        );
        assert_eq!(
            regexp_full_match("a\nb", "a.b", "s"),
            Ok(true),
            "全体一致でもオプション s では . が改行に一致すること"
        );
        assert_eq!(
            regexp_full_match("a\nb", "a.b", ""),
            Ok(false),
            "全体一致でも既定では . が改行に一致しないこと"
        );
        // `s` と `m`/`n`/`p` は後から出たものが勝つ。
        assert_eq!(
            regexp_matches("a\nb", "a.b", "sm"),
            Ok(false),
            "オプション sm では後ろの m が勝つこと"
        );
        assert_eq!(
            regexp_matches("a\nb", "a.b", "ms"),
            Ok(true),
            "オプション ms では後ろの s が勝つこと"
        );
        assert_eq!(
            regexp_matches("a\nb", "a.b", "ns"),
            Ok(true),
            "オプション ns では後ろの s が勝つこと"
        );
        assert_eq!(
            regexp_matches("a\nb", "a.b", "sn"),
            Ok(false),
            "オプション sn では後ろの n が勝つこと"
        );
        // パターン内の `(?s)` はオプション `m` より優先される。
        assert_eq!(
            regexp_matches("a\nb", "(?s)a.b", "m"),
            Ok(true),
            "パターン内の (?s) がオプション m より優先されること"
        );
        assert_eq!(
            regexp_full_match("a\nb", "(?s)a.b", "m"),
            Ok(true),
            "全体一致でもパターン内の (?s) がオプション m より優先されること"
        );
    }

    #[test]
    fn dot_options_m_n_p_keep_default() {
        // DuckDB 2.0.1 の m / n / p は `.` を改行に一致させない指定で、既定と同じ。
        for option in ["m", "n", "p"] {
            assert_eq!(
                regexp_matches("a\nb", "a.b", option),
                Ok(false),
                "オプション {option} では . が改行に一致しないこと"
            );
            assert_eq!(
                regexp_matches("axb", "a.b", option),
                Ok(true),
                "オプション {option} でも . が改行以外の文字に一致すること"
            );
            assert_eq!(
                regexp_full_match("a\nb", "a.b", option),
                Ok(false),
                "全体一致でもオプション {option} では . が改行に一致しないこと"
            );
            assert_eq!(
                regexp_full_match("axb", "a.b", option),
                Ok(true),
                "全体一致でもオプション {option} では . が改行以外の文字に一致すること"
            );
        }
    }

    #[test]
    fn inline_multiline_flag_is_left_to_regex_crate() {
        // DuckDB 2.0.1 のオプション m は複数行モードではないため、`^` は行頭に一致しない。
        assert_eq!(
            regexp_matches("abc\ndef", "^def", ""),
            Ok(false),
            "オプションなしでは ^ が行頭に一致しないこと"
        );
        assert_eq!(
            regexp_matches("abc\ndef", "^def", "m"),
            Ok(false),
            "オプション m は複数行モードではないこと"
        );
        // パターン内の `(?m)` は複数行モードを有効にする。
        assert_eq!(
            regexp_matches("abc\ndef", "(?m)^def", ""),
            Ok(true),
            "パターン内の (?m) では ^ が行頭に一致すること"
        );
        assert_eq!(
            regexp_matches("abc\ndef", "(?m)^def", "m"),
            Ok(true),
            "オプション m とパターン内の (?m) を併用しても複数行モードになること"
        );
    }

    #[test]
    fn full_match_anchors_whole_input() {
        // 全体一致は入力全体を囲むため、入力末尾の改行も残さず一致させる必要がある。
        assert_eq!(
            regexp_full_match("abc\n", "abc", ""),
            Ok(false),
            "全体一致では入力末尾の改行が残るため false になること"
        );
        // `^` と `$` は既定では入力全体の先頭と末尾に一致する。
        assert_eq!(
            regexp_full_match("a\nb", "^a\nb$", ""),
            Ok(true),
            "全体一致で既定の ^ と $ が入力全体の境界に一致すること"
        );
        // パターン内の `(?i)` などのインラインフラグが全体一致の囲みに漏れない。
        assert_eq!(
            regexp_full_match("ABC", "(?i)abc", ""),
            Ok(true),
            "パターン内の (?i) が全体一致でも有効なこと"
        );
        assert_eq!(
            regexp_full_match("abc\ndef", "(?m)abc$", ""),
            Ok(false),
            "パターン内の (?m) の $ が入力の途中で一致しても全体一致にならないこと"
        );
        assert_eq!(
            regexp_full_match("a\nb", "(?m)^a\nb$", ""),
            Ok(true),
            "パターン内の (?m) で全体が一致するとき true になること"
        );
        assert_eq!(
            regexp_full_match("a\nb\n", "(?m)^a\nb$", ""),
            Ok(false),
            "パターン内の (?m) でも末尾の改行が残れば false になること"
        );
    }

    #[test]
    fn options_ignore_whitespace() {
        // DuckDB 2.0.1 はオプション文字列内の空白、タブ、改行を無視する。
        assert_eq!(
            regexp_matches("Hello", "hello", " i "),
            Ok(true),
            "オプション内の空白を無視すること"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", "i\t "),
            Ok(true),
            "オプション内のタブと空白を無視すること"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", "i\n"),
            Ok(true),
            "オプション内の改行を無視すること"
        );
        assert_eq!(
            regexp_matches("Hello", "hello", " \t\n "),
            Ok(false),
            "空白だけのオプションは既定の指定として扱うこと"
        );
        assert_eq!(
            regexp_matches("a", "a", ""),
            Ok(true),
            "空のオプションは有効であること"
        );
    }

    #[test]
    fn invalid_options_are_rejected() {
        // DuckDB 2.0.1 は `g` と `k` をこの 2 関数では受け付けない。
        let global_replace = RegexFunctionError::InvalidOptions(String::from(
            "option 'g' (global replace) is only valid for regexp_replace",
        ));
        assert_eq!(
            regexp_matches("a", "a", "g"),
            Err(global_replace.clone()),
            "regexp_matches はオプション g をエラーにすること"
        );
        assert_eq!(
            regexp_full_match("a", "a", "g"),
            Err(global_replace),
            "regexp_full_match はオプション g をエラーにすること"
        );
        let keep_on_no_match = RegexFunctionError::InvalidOptions(String::from(
            "option 'k' (keep input on no match) is only valid for regexp_extract",
        ));
        assert_eq!(
            regexp_matches("a", "a", "k"),
            Err(keep_on_no_match.clone()),
            "regexp_matches はオプション k をエラーにすること"
        );
        assert_eq!(
            regexp_full_match("a", "a", "k"),
            Err(keep_on_no_match),
            "regexp_full_match はオプション k をエラーにすること"
        );
        // 未知のオプション文字はエラーになる。
        assert_eq!(
            regexp_matches("a", "a", "x"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "unrecognized regex option 'x'"
            ))),
            "未知のオプション x をエラーにすること"
        );
        assert_eq!(
            regexp_full_match("a", "a", "x"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "unrecognized regex option 'x'"
            ))),
            "regexp_full_match も未知のオプション x をエラーにすること"
        );
        // DuckDB 2.0.1 は大文字のオプションを受け付けない。
        assert_eq!(
            regexp_matches("a", "a", "I"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "unrecognized regex option 'I'"
            ))),
            "大文字のオプション I をエラーにすること"
        );
        // DuckDB 2.0.1 は空白として扱わない復帰文字もエラーにする。
        assert_eq!(
            regexp_matches("a", "a", "\r"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "unrecognized regex option '\\r'"
            ))),
            "オプション内の復帰文字をエラーにすること"
        );
        // DuckDB 2.0.1 はパターンを検査するより先にオプションを検査する。
        assert_eq!(
            regexp_matches("a", "[", "g"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "option 'g' (global replace) is only valid for regexp_replace"
            ))),
            "不正なパターンと不正なオプションが同時にある場合はオプションのエラーを返すこと"
        );
    }

    #[test]
    fn invalid_pattern_is_rejected() {
        // 閉じていない文字クラスはパターンとして受け付けない。
        let error =
            regexp_matches("a", "[", "").expect_err("閉じていない文字クラスはエラーになること");
        match error {
            RegexFunctionError::InvalidPattern(message) => {
                assert!(
                    message.starts_with("invalid regular expression pattern: "),
                    "エラーメッセージは英語の説明で始まること: {message}"
                );
            }
            other => panic!("InvalidPattern を期待したが {other:?} だった"),
        }
        // regexp_full_match もパターンをコンパイルするため同じくエラーになる。
        let error =
            regexp_full_match("a", "(", "").expect_err("閉じていないグループはエラーになること");
        assert!(
            matches!(error, RegexFunctionError::InvalidPattern(_)),
            "regexp_full_match は不正なパターンを InvalidPattern として返すこと"
        );
    }

    #[test]
    fn error_display_shows_message() {
        // Display は保持している英語のエラーメッセージをそのまま返す。
        let pattern = RegexFunctionError::InvalidPattern(String::from(
            "invalid regular expression pattern: test",
        ));
        assert_eq!(
            format!("{pattern}"),
            "invalid regular expression pattern: test",
            "InvalidPattern の Display がメッセージを返すこと"
        );
        let options =
            RegexFunctionError::InvalidOptions(String::from("unrecognized regex option 'x'"));
        assert_eq!(
            format!("{options}"),
            "unrecognized regex option 'x'",
            "InvalidOptions の Display がメッセージを返すこと"
        );
    }

    #[test]
    fn unicode_case_insensitive_matching() {
        // 大文字小文字の指定は Unicode の単純な大文字小文字変換に従う。
        assert_eq!(
            regexp_matches("Ä", "ä", "i"),
            Ok(true),
            "i で Ä が ä に一致すること"
        );
        assert_eq!(
            regexp_matches("ä", "Ä", "i"),
            Ok(true),
            "i で ä が Ä に一致すること"
        );
        assert_eq!(
            regexp_matches("Ä", "ä", ""),
            Ok(false),
            "オプションなしでは Ä が ä に一致しないこと"
        );
        assert_eq!(
            regexp_matches("Σ", "σ", "i"),
            Ok(true),
            "i で Σ が σ に一致すること"
        );
        assert_eq!(
            regexp_full_match("Ä", "ä", "i"),
            Ok(true),
            "全体一致でも i で Ä が ä に一致すること"
        );
        // DuckDB 2.0.1 と同じく、ß と SS や İ と i のような複数文字への展開は扱わない。
        assert_eq!(
            regexp_matches("ß", "SS", "i"),
            Ok(false),
            "i でも ß が SS に一致しないこと"
        );
        assert_eq!(
            regexp_matches("İ", "i", "i"),
            Ok(false),
            "i でも İ が i に一致しないこと"
        );
    }

    #[test]
    fn unicode_character_classes() {
        // Unicode のスクリプトと一般カテゴリのクラスが使える。
        assert_eq!(
            regexp_matches("α", r"\p{Greek}", ""),
            Ok(true),
            "\\p{{Greek}} がギリシャ文字の α に一致すること"
        );
        assert_eq!(
            regexp_matches("a", r"\p{Greek}", ""),
            Ok(false),
            "\\p{{Greek}} がラテン文字の a に一致しないこと"
        );
        assert_eq!(
            regexp_matches("é", r"\p{L}", ""),
            Ok(true),
            "\\p{{L}} がアクセント付きのラテン文字 é に一致すること"
        );
        assert_eq!(
            regexp_matches("1", r"\p{L}", ""),
            Ok(false),
            "\\p{{L}} が数字に一致しないこと"
        );
        assert_eq!(
            regexp_matches("١", r"\p{Nd}", ""),
            Ok(true),
            "\\p{{Nd}} がアラビア・インド数字に一致すること"
        );
        assert_eq!(
            regexp_matches("١", r"\p{Greek}", ""),
            Ok(false),
            "\\p{{Greek}} がアラビア・インド数字に一致しないこと"
        );
    }

    #[test]
    fn empty_strings_are_matched() {
        // 空の文字列は NULL とは別の値であり、このモジュールは文字列として扱う。
        assert_eq!(
            regexp_matches("", "", ""),
            Ok(true),
            "空のパターンは空の入力に一致すること"
        );
        assert_eq!(
            regexp_full_match("", "", ""),
            Ok(true),
            "空のパターンは空の入力に全体一致すること"
        );
        assert_eq!(
            regexp_full_match("", "a*", ""),
            Ok(true),
            "a* は空の入力に全体一致すること"
        );
        assert_eq!(
            regexp_matches("", "a", ""),
            Ok(false),
            "a は空の入力に一致しないこと"
        );
        assert_eq!(
            regexp_full_match("abc", "", ""),
            Ok(false),
            "空のパターンは空でない入力に全体一致しないこと"
        );
        assert_eq!(
            regexp_matches("abc", "^$", ""),
            Ok(false),
            "^$ は空でない入力に一致しないこと"
        );
        assert_eq!(
            regexp_full_match("", "^$", ""),
            Ok(true),
            "^$ は空の入力に全体一致すること"
        );
    }

    #[test]
    fn perl_classes_are_unicode_aware() {
        // DuckDB 2.0.1 の RE2 は \w、\s、\d、\b を ASCII の範囲で解釈する。
        // 一方、regex クレートの unicode-perl feature ではこれらが Unicode 対応になる。
        // ここでは DuckDB との既知の差分として、この構成での挙動を固定する。
        assert_eq!(
            regexp_matches("é", r"\w", ""),
            Ok(true),
            "この構成の \\w は Unicode の文字にも一致すること"
        );
        assert_eq!(
            regexp_matches("a", r"\w", ""),
            Ok(true),
            "この構成の \\w は ASCII の文字にも一致すること"
        );
        assert_eq!(
            regexp_matches("é", r"\s", ""),
            Ok(false),
            "この構成の \\s は文字に一致しないこと"
        );
        assert_eq!(
            regexp_matches("a", r"\b", ""),
            Ok(true),
            "この構成の \\b が単語境界に一致すること"
        );
        // \d は unicode-perl が有効なため、DuckDB と違い非 ASCII の数字にも一致する。
        assert_eq!(
            regexp_matches("١", r"\d", ""),
            Ok(true),
            "この構成の \\d はアラビア・インド数字にも一致すること"
        );
        assert_eq!(
            regexp_matches("1", r"\d", ""),
            Ok(true),
            "この構成の \\d は ASCII の数字にも一致すること"
        );
    }

    #[test]
    fn regexp_extract_returns_groups() {
        // キャプチャグループの取り出し
        assert_eq!(
            regexp_extract("offer-123", "offer-([0-9]+)", 1, ""),
            Ok(String::from("123")),
            "グループ 1 を取り出すこと"
        );
        assert_eq!(
            regexp_extract("offer-123", "offer-([0-9]+)", 0, ""),
            Ok(String::from("offer-123")),
            "グループ 0 は一致した全体を返すこと"
        );
        assert_eq!(
            regexp_extract("no", "offer-([0-9]+)", 1, ""),
            Ok(String::new()),
            "一致しない場合は空文字列を返すこと"
        );
        assert_eq!(
            regexp_extract("offer-123", "offer-([0-9]+)", 2, ""),
            Ok(String::new()),
            "存在しないグループは空文字列を返すこと"
        );
        assert_eq!(
            regexp_extract("ABC", "abc", 0, "i"),
            Ok(String::from("ABC")),
            "オプション i で大文字小文字を無視すること"
        );
        assert_eq!(
            regexp_extract("a.c", "a.c", 0, "l"),
            Ok(String::from("a.c")),
            "オプション l でリテラルとして扱うこと"
        );
        assert_eq!(
            regexp_extract("abc", "(a)(b)", 2, ""),
            Ok(String::from("b")),
            "2 番目のグループを取り出すこと"
        );
        assert_eq!(
            regexp_extract("abc", "z", 0, "k"),
            Ok(String::from("abc")),
            "オプション k は一致しない場合に入力を返すこと"
        );
        assert_eq!(
            regexp_extract("abc", "b", 0, "k"),
            Ok(String::from("b")),
            "オプション k は一致する場合は一致した値を返すこと"
        );
    }

    #[test]
    fn regexp_replace_replaces_first_match_by_default() {
        // 既定では最初の 1 件だけを置換し、g で全件を置換する
        assert_eq!(
            regexp_replace("hello", "[lo]", "-", ""),
            Ok(String::from("he-lo")),
            "最初の 1 件だけを置換すること"
        );
        assert_eq!(
            regexp_replace("hello", "[lo]", "-", "g"),
            Ok(String::from("he---")),
            "g で全件を置換すること"
        );
        assert_eq!(
            regexp_replace("hello", "z", "-", "g"),
            Ok(String::from("hello")),
            "一致しない場合は入力をそのまま返すこと"
        );
        assert_eq!(
            regexp_replace("abc", "", "-", "g"),
            Ok(String::from("-a-b-c-")),
            "空パターンの全置換で各位置を置換すること"
        );
        assert_eq!(
            regexp_replace("ABC", "abc", "x", "i"),
            Ok(String::from("x")),
            "オプション i で大文字小文字を無視すること"
        );
    }

    #[test]
    fn regexp_replace_expands_duckdb_style_groups() {
        // 置換文字列の \0 から \9 をグループとして展開し、$ はリテラルとして扱う
        assert_eq!(
            regexp_replace("abc", "(a)(b)", r"\2\1", ""),
            Ok(String::from("bac")),
            "グループを並べ替えて展開すること"
        );
        assert_eq!(
            regexp_replace("abc", "(a)?b", r"\1", ""),
            Ok(String::from("ac")),
            "参加しなかったグループは空文字列になること"
        );
        assert_eq!(
            regexp_replace("abc", "b", r"\0", ""),
            Ok(String::from("abc")),
            "グループ 0 は一致した全体になること"
        );
        assert_eq!(
            regexp_replace("abc", "b", "$1", ""),
            Ok(String::from("a$1c")),
            "$1 は展開せずリテラルとして扱うこと"
        );
        assert_eq!(
            regexp_replace("abc", "(b)", r"\10", ""),
            Ok(String::from("ab0c")),
            "\\10 はグループ 1 と文字 0 になること"
        );
        assert_eq!(
            regexp_replace("abc", "b", r"\\", ""),
            Ok(String::from("a\\c")),
            "\\\\ はバックスラッシュ 1 個になること"
        );
    }

    #[test]
    fn regexp_replace_rejects_invalid_replacements() {
        // 不正な置換文字列と、存在しないグループへの参照を拒否する
        for (input, pattern, replacement) in [
            ("abc", "b", r"x\"),
            ("abc", "b", r"\x"),
            ("abc", "(b)", r"\2"),
        ] {
            let error =
                regexp_replace(input, pattern, replacement, "").expect_err("置換文字列が不正");
            assert!(
                matches!(error, RegexFunctionError::InvalidReplacement(_)),
                "InvalidReplacement を返す: input={input}, pattern={pattern}, replacement={replacement}"
            );
        }
        // 一致しない入力でも、存在しないグループへの参照は検証する
        assert!(
            matches!(
                regexp_replace("zzz", "b", r"\1", ""),
                Err(RegexFunctionError::InvalidReplacement(_))
            ),
            "一致しない入力でも参照を検証すること"
        );
        // g は regexp_replace だけで使い、k は使えない
        assert_eq!(
            regexp_replace("abc", "b", "x", "k"),
            Err(RegexFunctionError::InvalidOptions(String::from(
                "option 'k' (keep input on no match) is only valid for regexp_extract"
            ))),
            "k を拒否すること"
        );
    }

    #[test]
    fn regexp_extract_all_returns_all_matches() {
        // 一致したグループをすべて取り出し、参加しないグループは None にする
        assert_eq!(
            regexp_extract_all("Peter: 33, Paul:14", r"(\w+):\s*(\d+)", 2, ""),
            Ok(vec![Some(String::from("33")), Some(String::from("14"))]),
            "グループ 2 をすべて取り出すこと"
        );
        assert_eq!(
            regexp_extract_all("abc", r"[0-9]", 0, ""),
            Ok(Vec::new()),
            "一致しない場合は空になること"
        );
        assert_eq!(
            regexp_extract_all("42", r"(\d)?", 1, ""),
            Ok(vec![Some(String::from("4")), Some(String::from("2"))]),
            "連続する数字をすべて取り出すこと"
        );
        assert_eq!(
            regexp_extract_all("4", r"(x)?(4)", 1, ""),
            Ok(vec![None]),
            "参加しなかったグループは None になること"
        );
        assert_eq!(
            regexp_extract_all("abc", "a", -1, ""),
            Ok(Vec::new()),
            "負のグループは空になること"
        );
        assert!(
            matches!(
                regexp_extract_all("abc", "a", 10, ""),
                Err(RegexFunctionError::InvalidGroup(_))
            ),
            "存在しないグループはエラーになること"
        );
    }
}

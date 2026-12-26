//! 正規表現関数の評価。
//!
//! DuckDB 2.0.1 の `regexp_matches` と `regexp_full_match` と同じ結果を返す。

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::{String, ToString};
use core::fmt;

use regex::{Regex, RegexBuilder};

/// 正規表現関数の評価で起きたエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegexFunctionError {
    /// 正規表現のパターンをコンパイルできない。文字列は英語のエラーメッセージ。
    InvalidPattern(String),
    /// オプション文字列に、この関数では使えない文字や解釈できない文字が含まれる。
    /// 文字列は英語のエラーメッセージ。
    InvalidOptions(String),
}

impl fmt::Display for RegexFunctionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPattern(message) => f.write_str(message),
            Self::InvalidOptions(message) => f.write_str(message),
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
}

/// オプション文字列を解釈する。
///
/// DuckDB 2.0.1 の `ParseRegexOptions` に合わせる。`c` と `i`、`s` と `m`/`n`/`p` は
/// 後から出た文字の指定が勝つ。`g` は `regexp_replace` 専用、`k` は
/// `regexp_extract` 専用であり、この 2 関数では使えないためエラーにする。
fn parse_options(options: &str) -> Result<RegexOptions, RegexFunctionError> {
    let mut parsed = RegexOptions {
        case_insensitive: false,
        dot_matches_new_line: false,
        literal: false,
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
            'g' => {
                return Err(RegexFunctionError::InvalidOptions(String::from(
                    "option 'g' (global replace) is only valid for regexp_replace",
                )));
            }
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
    let options = parse_options(options)?;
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
    let options = parse_options(options)?;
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
    let options = parse_options(options)?;
    let regex = compile(pattern, &options, false)?;
    let Some(captures) = regex.captures(input) else {
        return Ok(String::new());
    };
    Ok(captures
        .get(group)
        .map(|matched| matched.as_str().to_string())
        .unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::format;
    use alloc::string::String;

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
    }
}

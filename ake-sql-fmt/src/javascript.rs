//! JavaScript に埋め込まれた SQL の整形。
//!
//! JavaScript と TypeScript のソースを走査し、テンプレートリテラルの中身が SQL の
//! 場合だけを整形する。テンプレートリテラルの `${...}` は SQL の字句として解釈せず、
//! 元の文字列をそのまま戻す。JSX と TSX のテキスト部分は解釈しない。

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use ake_sql::syntax::lexer::SyntaxKind;

use crate::format::FormatError;
use crate::formatter;
use crate::options::FormatOptions;
use crate::token::{Token, tokenize};

/// テンプレートリテラルの入れ子の上限。
const MAX_TEMPLATE_DEPTH: usize = 64;

/// 整形の対象にするテンプレートリテラル。
#[derive(Debug)]
struct TemplateLiteral {
    /// 開きのバッククォートの位置。
    start: usize,
    /// 閉じのバッククォートの直後の位置。
    end: usize,
    /// 中身の先頭。
    content_start: usize,
    /// 中身の末尾。
    content_end: usize,
    /// `${...}` の範囲。開始と終了を含む。
    interpolations: Vec<(usize, usize)>,
}

/// JavaScript のソースに埋め込まれた SQL を整形する。
pub(crate) fn format_source(source: &str, options: &FormatOptions) -> Result<String, FormatError> {
    let templates = find_templates(source)?;
    if templates.is_empty() {
        return Ok(String::from(source));
    }

    let mut edits = Vec::new();
    for template in &templates {
        if let Some(replacement) = format_template(source, template, options)
            && replacement != source[template.start..template.end]
        {
            edits.push((template.start, template.end, replacement));
        }
    }
    if edits.is_empty() {
        return Ok(String::from(source));
    }

    let mut output = String::with_capacity(source.len());
    let mut cursor = 0;
    for (start, end, replacement) in edits {
        output.push_str(&source[cursor..start]);
        output.push_str(&replacement);
        cursor = end;
    }
    output.push_str(&source[cursor..]);
    Ok(output)
}

/// 1 つのテンプレートリテラルを SQL として整形する。
///
/// SQL として扱わない場合、字句解析できない場合、整形すると文字列の中身が
/// 変わってしまう場合は `None` を返す。
fn format_template(
    source: &str,
    template: &TemplateLiteral,
    options: &FormatOptions,
) -> Option<String> {
    let content = &source[template.content_start..template.content_end];
    if content.is_empty() {
        return None;
    }
    if template
        .interpolations
        .iter()
        .any(|(start, end)| source[*start..*end].contains(['\n', '\r']))
    {
        return None;
    }

    // 補間のマーカーは識別子として SQL の字句解析に渡す。補間が数値や別の補間に
    // 隙間なく隣接していると、マーカーが数値の一部になったり、マーカーの間に空白が
    // 入ったりして元の SQL が変わる。そのようなテンプレートは触らない。
    let mut literal_start = template.content_start;
    for (start, end) in &template.interpolations {
        let before = &source[literal_start..*start];
        if before.is_empty()
            || before.ends_with("0x")
            || before.ends_with("0X")
            || before
                .chars()
                .next_back()
                .is_some_and(|ch| ch.is_ascii_digit())
        {
            return None;
        }
        let after = &source[*end..template.content_end];
        if after.chars().next().is_some_and(|ch| ch.is_ascii_digit()) {
            return None;
        }
        literal_start = *end;
    }

    let prefix = marker_prefix(content);
    let mut substituted = String::new();
    let mut replacements: Vec<(String, &str)> = Vec::new();
    let mut cursor = template.content_start;
    for (index, (start, end)) in template.interpolations.iter().enumerate() {
        substituted.push_str(&source[cursor..*start]);
        let marker = format!("{prefix}{index}");
        substituted.push_str(&marker);
        replacements.push((marker, &source[*start..*end]));
        cursor = *end;
    }
    substituted.push_str(&source[cursor..template.content_end]);

    // バッククォートのエスケープや `\n` などの JS のエスケープを SQL の整形で
    // 壊さないよう、バックスラッシュを含むテンプレートは触らない。
    if substituted.contains('\\') {
        return None;
    }

    let tokens = tokenize(&substituted).ok()?;
    if !looks_like_sql(&tokens) {
        return None;
    }
    // 文字列やコメントの中に改行があると、テンプレートへ戻すときの行頭の
    // インデントがその中身に入ってしまう。その場合は整形しない。
    if tokens
        .iter()
        .any(|token| token.text.contains('\n') || token.text.contains('\r'))
    {
        return None;
    }

    let mut restored = formatter::format_source(&substituted, options).ok()?;
    for (marker, original) in replacements {
        restored = restored.replace(marker.as_str(), original);
    }
    if restored.is_empty() {
        return None;
    }

    let was_multiline = content.contains('\n') || content.contains('\r');
    let sql_has_newline = restored.contains('\n');
    if !was_multiline && !sql_has_newline {
        let mut output = String::new();
        output.push('`');
        output.push_str(&restored);
        output.push('`');
        return Some(output);
    }

    let base_indent = line_indent(source, template.start);
    let spaces = " ".repeat(options.indent_width);
    let mut output = String::new();
    output.push('`');
    output.push('\n');
    for line in restored.split('\n') {
        if !line.is_empty() {
            output.push_str(base_indent);
            output.push_str(&spaces);
            output.push_str(line);
        }
        output.push('\n');
    }
    output.push_str(base_indent);
    output.push('`');
    Some(output)
}

/// テンプレートリテラルの中身に現れないマーカーの接頭辞を返す。
fn marker_prefix(content: &str) -> String {
    let mut prefix = String::from("AKEINTERP");
    while content.contains(prefix.as_str()) {
        prefix.push('X');
    }
    prefix
}

/// トークン列が Ake の SQL かどうかを返す。
///
/// 先頭のコメントを除いた最初のトークンが SELECT または WITH で、FROM を含むものを
/// SQL とみなす。テンプレートリテラルの中の英語の文章を SQL と誤認しにくくするため、
/// 単に SELECT で始まるだけの文字列は対象にしない。
fn looks_like_sql(tokens: &[Token<'_>]) -> bool {
    let Some(first) = tokens.iter().find(|token| !token.is_comment()) else {
        return false;
    };
    let select = if first.is_keyword("SELECT") {
        *first
    } else if first.is_keyword("WITH") {
        let Some(select) = tokens.iter().find(|token| token.is_keyword("SELECT")) else {
            return false;
        };
        *select
    } else {
        return false;
    };
    let Some(from) = tokens.iter().find(|token| token.is_keyword("FROM")) else {
        return false;
    };
    if keyword_case_matches(select.text, from.text) {
        return true;
    }
    has_strong_sql_signal(tokens)
}

/// 2 つのキーワードがどちらも大文字か、どちらも小文字かどうかを返す。
fn keyword_case_matches(left: &str, right: &str) -> bool {
    let left_upper = left.bytes().all(|byte| byte.is_ascii_uppercase());
    let left_lower = left.bytes().all(|byte| byte.is_ascii_lowercase());
    let right_upper = right.bytes().all(|byte| byte.is_ascii_uppercase());
    let right_lower = right.bytes().all(|byte| byte.is_ascii_lowercase());
    (left_upper && right_upper) || (left_lower && right_lower)
}

/// SQL らしい記号やリテラルを含むかどうかを返す。
///
/// 英語の文章を SQL と取り違えないための補助である。`SELECT` と `FROM` の
/// 大文字小文字がそろっていない場合は、カンマや括弧、演算子、文字列リテラル、
/// 数値などの記号があるときだけ SQL とみなす。
fn has_strong_sql_signal(tokens: &[Token<'_>]) -> bool {
    tokens.iter().any(|token| {
        matches!(
            token.kind,
            SyntaxKind::Comma
                | SyntaxKind::LParen
                | SyntaxKind::RParen
                | SyntaxKind::LBracket
                | SyntaxKind::RBracket
                | SyntaxKind::LBrace
                | SyntaxKind::RBrace
                | SyntaxKind::Semicolon
                | SyntaxKind::Dot
                | SyntaxKind::Number
                | SyntaxKind::StringLiteral
                | SyntaxKind::QuotedIdentifier
                | SyntaxKind::Placeholder
                | SyntaxKind::Operator
        )
    })
}

/// 指定した位置を含む行の先頭の空白を返す。
fn line_indent(source: &str, position: usize) -> &str {
    let bytes = source.as_bytes();
    let mut line_start = position;
    while line_start > 0 && bytes[line_start - 1] != b'\n' {
        line_start -= 1;
    }
    let mut end = line_start;
    while end < position && (bytes[end] == b' ' || bytes[end] == b'\t') {
        end += 1;
    }
    &source[line_start..end]
}

/// ソース全体からトップレベルのテンプレートリテラルを集める。
fn find_templates(source: &str) -> Result<Vec<TemplateLiteral>, FormatError> {
    let mut templates = Vec::new();
    let mut cursor = JsCursor::new(source, 0, 0);
    while let Some(token) = cursor.next()? {
        if let JsToken::Template(template) = token {
            templates.push(template);
        }
    }
    Ok(templates)
}

/// JavaScript を走査したときに見つけるもの。
enum JsToken {
    /// テンプレートリテラル。
    Template(TemplateLiteral),
    /// `{`。
    OpenBrace,
    /// `}`。
    CloseBrace,
}

/// JavaScript を 1 トークンずつ読む走査器。
struct JsCursor<'source> {
    /// 入力全体。
    source: &'source str,
    /// 入力のバイト列。
    bytes: &'source [u8],
    /// 現在の位置。
    pos: usize,
    /// 囲んでいるテンプレートリテラルの数。
    depth: usize,
    /// 次に `/` が正規表現リテラルの先頭になりうるかどうか。
    regex_allowed: bool,
}

impl<'source> JsCursor<'source> {
    /// 走査器を作る。
    fn new(source: &'source str, pos: usize, depth: usize) -> Self {
        Self {
            source,
            bytes: source.as_bytes(),
            pos,
            depth,
            regex_allowed: true,
        }
    }

    /// 次のテンプレートリテラルまたは波括弧まで進む。
    ///
    /// コメント、文字列、正規表現リテラルは読み飛ばす。波括弧は、テンプレートの
    /// 補間の中での対応を取るために返す。
    fn next(&mut self) -> Result<Option<JsToken>, FormatError> {
        while self.pos < self.bytes.len() {
            let byte = self.bytes[self.pos];
            match byte {
                b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => self.advance_char(),
                b'/' if self.bytes.get(self.pos + 1) == Some(&b'/') => self.skip_line_comment(),
                b'/' if self.bytes.get(self.pos + 1) == Some(&b'*') => self.skip_block_comment()?,
                b'/' => {
                    if self.regex_allowed
                        && let Some(end) = scan_regex(self.source, self.pos)
                    {
                        self.pos = end;
                        self.regex_allowed = false;
                        continue;
                    }
                    // 正規表現として閉じない場合は除算として扱う。
                    self.pos += 1;
                    self.regex_allowed = true;
                }
                b'\'' => {
                    self.skip_string(b'\'')?;
                    self.regex_allowed = false;
                }
                b'"' => {
                    self.skip_string(b'"')?;
                    self.regex_allowed = false;
                }
                b'`' => {
                    let template = parse_template(self.source, self.pos, self.depth)?;
                    self.pos = template.end;
                    self.regex_allowed = false;
                    return Ok(Some(JsToken::Template(template)));
                }
                b'{' => {
                    self.pos += 1;
                    self.regex_allowed = true;
                    return Ok(Some(JsToken::OpenBrace));
                }
                b'}' => {
                    self.pos += 1;
                    self.regex_allowed = true;
                    return Ok(Some(JsToken::CloseBrace));
                }
                b'(' | b'[' => {
                    self.pos += 1;
                    self.regex_allowed = true;
                }
                b')' | b']' => {
                    self.pos += 1;
                    self.regex_allowed = false;
                }
                b'.' => {
                    self.pos += 1;
                    self.regex_allowed = false;
                }
                b'0'..=b'9' => {
                    self.scan_number();
                    self.regex_allowed = false;
                }
                b';' | b',' | b':' | b'?' | b'=' | b'+' | b'-' | b'*' | b'%' | b'!' | b'~'
                | b'&' | b'|' | b'^' | b'<' | b'>' => {
                    self.pos += 1;
                    self.regex_allowed = true;
                }
                b'#' => {
                    self.pos += 1;
                    self.regex_allowed = false;
                }
                _ => {
                    let ch = self
                        .source
                        .get(self.pos..)
                        .and_then(|rest| rest.chars().next())
                        .expect("the position is at a character boundary");
                    if ch.is_whitespace() {
                        self.advance_char();
                    } else if is_js_identifier_start(ch) {
                        self.scan_identifier();
                    } else {
                        self.advance_char();
                        self.regex_allowed = true;
                    }
                }
            }
        }
        Ok(None)
    }

    /// 現在の位置から 1 文字進める。
    fn advance_char(&mut self) {
        if let Some(ch) = self
            .source
            .get(self.pos..)
            .and_then(|rest| rest.chars().next())
        {
            self.pos += ch.len_utf8();
        }
    }

    /// 行コメントを読み飛ばす。
    fn skip_line_comment(&mut self) {
        self.pos += 2;
        while self.pos < self.bytes.len() {
            let byte = self.bytes[self.pos];
            if byte == b'\n' || byte == b'\r' {
                break;
            }
            self.advance_char();
        }
    }

    /// ブロックコメントを読み飛ばす。
    fn skip_block_comment(&mut self) -> Result<(), FormatError> {
        let start = self.pos;
        self.pos += 2;
        while self.pos < self.bytes.len() {
            if self.bytes[self.pos] == b'*' && self.bytes.get(self.pos + 1) == Some(&b'/') {
                self.pos += 2;
                return Ok(());
            }
            self.advance_char();
        }
        Err(format_error(start, "unterminated block comment"))
    }

    /// 文字列リテラルを読み飛ばす。
    fn skip_string(&mut self, quote: u8) -> Result<(), FormatError> {
        let start = self.pos;
        self.pos += 1;
        while self.pos < self.bytes.len() {
            let byte = self.bytes[self.pos];
            if byte == b'\\' {
                self.pos += 1;
                if self.pos < self.bytes.len() {
                    self.advance_char();
                }
                continue;
            }
            if byte == quote {
                self.pos += 1;
                return Ok(());
            }
            if byte == b'\n' || byte == b'\r' {
                break;
            }
            self.advance_char();
        }
        Err(format_error(start, "unterminated string literal"))
    }

    /// 数値リテラルを読み飛ばす。
    fn scan_number(&mut self) {
        while self.pos < self.bytes.len() {
            let byte = self.bytes[self.pos];
            if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'.' {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    /// 識別子を読み、正規表現リテラルを次に置けるかどうかを更新する。
    fn scan_identifier(&mut self) {
        let start = self.pos;
        while let Some(ch) = self
            .source
            .get(self.pos..)
            .and_then(|rest| rest.chars().next())
        {
            if !is_js_identifier_continue(ch) {
                break;
            }
            self.pos += ch.len_utf8();
        }
        let word = &self.source[start..self.pos];
        self.regex_allowed = keyword_expects_expression(word);
    }
}

/// テンプレートリテラルを読む。
///
/// `depth` はこのテンプレートを囲むテンプレートの数。
fn parse_template(
    source: &str,
    start: usize,
    depth: usize,
) -> Result<TemplateLiteral, FormatError> {
    if depth >= MAX_TEMPLATE_DEPTH {
        return Err(format_error(start, "template literal nesting is too deep"));
    }
    let bytes = source.as_bytes();
    let content_start = start + 1;
    let mut pos = content_start;
    let mut interpolations = Vec::new();
    while pos < bytes.len() {
        let byte = bytes[pos];
        if byte == b'\\' {
            pos += 1;
            if pos < bytes.len() {
                pos += char_len(source, pos);
            }
            continue;
        }
        if byte == b'`' {
            let content_end = pos;
            pos += 1;
            return Ok(TemplateLiteral {
                start,
                end: pos,
                content_start,
                content_end,
                interpolations,
            });
        }
        if byte == b'$' && bytes.get(pos + 1) == Some(&b'{') {
            let interpolation_start = pos;
            let expression_end = find_expression_end(source, pos + 2, depth + 1)?;
            interpolations.push((interpolation_start, expression_end));
            pos = expression_end;
            continue;
        }
        pos += char_len(source, pos);
    }
    Err(format_error(start, "unterminated template literal"))
}

/// テンプレートの補間の `}` の直後の位置を返す。
fn find_expression_end(
    source: &str,
    start: usize,
    cursor_depth: usize,
) -> Result<usize, FormatError> {
    let mut cursor = JsCursor::new(source, start, cursor_depth);
    let mut brace_depth = 1usize;
    loop {
        match cursor.next()? {
            Some(JsToken::OpenBrace) => brace_depth += 1,
            Some(JsToken::CloseBrace) => {
                brace_depth -= 1;
                if brace_depth == 0 {
                    return Ok(cursor.pos);
                }
            }
            Some(JsToken::Template(_)) => {}
            None => return Err(format_error(start, "unterminated template expression")),
        }
    }
}

/// 正規表現リテラルの直後の位置を返す。
///
/// 閉じられていない場合は `None` を返す。改行までに閉じない場合は、除算として
/// 扱うために呼び出し側が位置を戻せるようにする。
fn scan_regex(source: &str, start: usize) -> Option<usize> {
    let bytes = source.as_bytes();
    let mut pos = start + 1;
    let mut in_class = false;
    while pos < bytes.len() {
        let byte = bytes[pos];
        if byte == b'\n' || byte == b'\r' {
            return None;
        }
        if byte == b'\\' {
            pos += 1;
            if pos < bytes.len() {
                pos += char_len(source, pos);
            }
            continue;
        }
        if byte == b'[' {
            in_class = true;
            pos += 1;
            continue;
        }
        if byte == b']' {
            in_class = false;
            pos += 1;
            continue;
        }
        if byte == b'/' && !in_class {
            pos += 1;
            while pos < bytes.len() && bytes[pos].is_ascii_alphabetic() {
                pos += 1;
            }
            return Some(pos);
        }
        pos += char_len(source, pos);
    }
    None
}

/// 正規表現リテラルを次に置けるキーワードかどうかを返す。
fn keyword_expects_expression(word: &str) -> bool {
    matches!(
        word,
        "return"
            | "typeof"
            | "instanceof"
            | "in"
            | "of"
            | "new"
            | "delete"
            | "void"
            | "throw"
            | "case"
            | "do"
            | "else"
            | "yield"
            | "await"
            | "extends"
            | "default"
    )
}

/// 指定した位置の文字のバイト長を返す。
fn char_len(source: &str, position: usize) -> usize {
    source
        .get(position..)
        .and_then(|rest| rest.chars().next())
        .map_or(1, char::len_utf8)
}

/// JavaScript の識別子の先頭になれる文字かどうかを返す。
fn is_js_identifier_start(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphabetic()
}

/// JavaScript の識別子の続きになれる文字かどうかを返す。
fn is_js_identifier_continue(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphanumeric()
}

/// 整形のエラーを作る。
fn format_error(offset: usize, message: &str) -> FormatError {
    FormatError {
        offset,
        message: String::from(message),
    }
}

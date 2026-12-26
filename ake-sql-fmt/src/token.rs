//! フォーマッタが扱うトークン。
//!
//! `ake-sql` の lossless lexer が返すトークンから空白を除き、コメントを残す。
//! コメントの前後に改行があったかどうかを保持して、フォーマット時に配置を決める。

use alloc::vec::Vec;

use ake_sql::span::Span;
use ake_sql::syntax::lexer::{LexError, LexErrorKind, SyntaxKind, lex};

use crate::format::FormatError;

/// 空白を除いたトークン。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Token<'a> {
    /// トークンの種類。
    pub(crate) kind: SyntaxKind,
    /// ソース上の範囲。
    pub(crate) span: Span,
    /// トークンの文字列。
    pub(crate) text: &'a str,
    /// 直前の空白に改行が含まれるかどうか。
    pub(crate) preceded_by_newline: bool,
    /// 直後の空白に改行が含まれるかどうか。
    pub(crate) followed_by_newline: bool,
}

impl<'a> Token<'a> {
    /// コメントかどうかを返す。
    pub(crate) fn is_comment(self) -> bool {
        matches!(
            self.kind,
            SyntaxKind::LineComment | SyntaxKind::BlockComment
        )
    }

    /// 行コメントかどうかを返す。
    pub(crate) fn is_line_comment(self) -> bool {
        self.kind == SyntaxKind::LineComment
    }

    /// 識別子またはキーワードかどうかを返す。
    pub(crate) fn is_word(self) -> bool {
        self.kind == SyntaxKind::Word
    }

    /// 指定したキーワードかどうかを返す。
    ///
    /// ASCII の大文字小文字を区別しない。
    pub(crate) fn is_keyword(self, keyword: &str) -> bool {
        self.kind == SyntaxKind::Word && self.text.eq_ignore_ascii_case(keyword)
    }

    /// 指定したキーワードのどれかかどうかを返す。
    pub(crate) fn is_any_keyword(self, keywords: &[&str]) -> bool {
        self.kind == SyntaxKind::Word
            && keywords
                .iter()
                .any(|keyword| self.text.eq_ignore_ascii_case(keyword))
    }

    /// 開き括弧かどうかを返す。
    pub(crate) fn is_open_delimiter(self) -> bool {
        matches!(
            self.kind,
            SyntaxKind::LParen | SyntaxKind::LBracket | SyntaxKind::LBrace
        )
    }

    /// 閉じ括弧かどうかを返す。
    pub(crate) fn is_close_delimiter(self) -> bool {
        matches!(
            self.kind,
            SyntaxKind::RParen | SyntaxKind::RBracket | SyntaxKind::RBrace
        )
    }

    /// 演算子かどうかを返す。
    pub(crate) fn is_operator(self) -> bool {
        self.kind == SyntaxKind::Operator
    }

    /// 値や識別子のように、そのまま並べて意味を持つトークンかどうかを返す。
    pub(crate) fn is_atom(self) -> bool {
        matches!(
            self.kind,
            SyntaxKind::Word
                | SyntaxKind::QuotedIdentifier
                | SyntaxKind::StringLiteral
                | SyntaxKind::Number
                | SyntaxKind::Placeholder
        )
    }

    /// 前のトークンと隙間なく続いているかどうかを返す。
    pub(crate) fn is_adjacent_to(self, previous: Self) -> bool {
        previous.span.end() == self.span.start()
    }
}

/// SQL をトークンに分ける。
///
/// 空白を除き、コメントとそれ以外のトークンを返す。字句解析のエラーがあれば
/// 最初のエラーを返す。
pub(crate) fn tokenize<'a>(source: &'a str) -> Result<Vec<Token<'a>>, FormatError> {
    let result = lex(source);
    if let Some(error) = result.errors.first() {
        return Err(format_error(*error));
    }

    let mut tokens: Vec<Token<'a>> = Vec::new();
    let mut pending_newline = false;
    for raw in result.tokens {
        let text = &source[raw.span.start()..raw.span.end()];
        if raw.kind == SyntaxKind::Whitespace {
            pending_newline |= text.contains('\n') || text.contains('\r');
            continue;
        }
        let token = Token {
            kind: raw.kind,
            span: raw.span,
            text,
            preceded_by_newline: pending_newline,
            followed_by_newline: false,
        };
        if let Some(previous) = tokens.last_mut() {
            previous.followed_by_newline = pending_newline;
        }
        tokens.push(token);
        pending_newline = false;
    }
    if let Some(last) = tokens.last_mut() {
        last.followed_by_newline = true;
    }
    Ok(tokens)
}

/// 字句解析のエラーを整形のエラーにする。
fn format_error(error: LexError) -> FormatError {
    let message = match error.kind {
        LexErrorKind::UnterminatedString => "unterminated string literal",
        LexErrorKind::UnterminatedQuotedIdentifier => "unterminated quoted identifier",
        LexErrorKind::UnterminatedComment => "unterminated block comment",
    };
    FormatError {
        offset: error.span.start(),
        message: message.into(),
    }
}

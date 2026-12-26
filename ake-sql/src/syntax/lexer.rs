//! 空白とコメントを捨てない SQL の字句解析。
//!
//! 入力のすべてのバイトをトークンで覆う。文字列リテラルやコメントが閉じていない
//! 場合も、その終端までのトークンとエラーを返す。フォーマッタと将来の CST
//! パーサーで共有する。

use alloc::vec::Vec;

use crate::span::Span;

/// トークンの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyntaxKind {
    /// 空白。
    Whitespace,
    /// `--` から行末までのコメント。
    LineComment,
    /// `/* ... */` のコメント。入れ子を許す。
    BlockComment,
    /// 識別子またはキーワード。
    Word,
    /// 二重引用符で囲んだ識別子。
    QuotedIdentifier,
    /// 単一引用符で囲んだ文字列リテラル。
    StringLiteral,
    /// 数値リテラル。
    Number,
    /// 演算子。
    Operator,
    /// `(`。
    LParen,
    /// `)`。
    RParen,
    /// `[`。
    LBracket,
    /// `]`。
    RBracket,
    /// `{`。
    LBrace,
    /// `}`。
    RBrace,
    /// `,`。
    Comma,
    /// `.`。
    Dot,
    /// `;`。
    Semicolon,
    /// プレースホルダ。
    Placeholder,
    /// 上記以外の文字。
    Other,
}

/// トークン。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyntaxToken {
    /// 種類。
    pub kind: SyntaxKind,
    /// ソース上の範囲。
    pub span: Span,
}

/// 字句解析のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LexErrorKind {
    /// 文字列リテラルが閉じていない。
    UnterminatedString,
    /// 引用符付き識別子が閉じていない。
    UnterminatedQuotedIdentifier,
    /// ブロックコメントが閉じていない。
    UnterminatedComment,
}

/// 字句解析のエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LexError {
    /// 種類。
    pub kind: LexErrorKind,
    /// エラーの範囲。
    pub span: Span,
}

/// 字句解析の結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LexResult {
    /// 入力を隙間なく覆うトークン。
    pub tokens: Vec<SyntaxToken>,
    /// 閉じていない文字列やコメントのエラー。
    pub errors: Vec<LexError>,
}

/// 複数文字の演算子。長いものから先に並べる。
///
/// 演算子の分類はトークンの文字列で行うため、ここにない組み合わせは 1 文字ずつに
/// 分かれる。`::` や `->` のように前後の空白を詰める演算子を一つのトークンに
/// まとめるために必要である。
const MULTI_CHAR_OPERATORS: &[&str] = &[
    "!~~*", "!~~", "~~*", "!~*", "->>", "#>>", "::", "!=", "==", "<=", ">=", "<>", "->", "=>",
    "||", "//", "**", ":=", "<<", ">>", "@>", "<@", "?|", "?&", "#>", "~*", "!~",
];

/// SQL をトークンに分ける。
///
/// 空白とコメントもトークンとして返す。入力が空ならトークンもエラーも空になる。
/// 解釈できない文字は [`SyntaxKind::Other`] としてまとめる。この関数は字句解析の
/// 途中で止まらず、閉じていない文字列やコメントも入力の末尾までのトークンにする。
pub fn lex(source: &str) -> LexResult {
    let mut lexer = Lexer {
        source,
        bytes: source.as_bytes(),
        pos: 0,
        tokens: Vec::new(),
        errors: Vec::new(),
    };
    lexer.run();
    LexResult {
        tokens: lexer.tokens,
        errors: lexer.errors,
    }
}

/// 字句解析の状態。
struct Lexer<'src> {
    /// 入力全体。
    source: &'src str,
    /// 入力のバイト列。
    bytes: &'src [u8],
    /// 現在の位置。
    pos: usize,
    /// 作ったトークン。
    tokens: Vec<SyntaxToken>,
    /// 見つけたエラー。
    errors: Vec<LexError>,
}

impl<'src> Lexer<'src> {
    /// 入力を最後まで読む。
    fn run(&mut self) {
        while self.pos < self.bytes.len() {
            let start = self.pos;
            let kind = self.scan_token();
            self.tokens.push(SyntaxToken {
                kind,
                span: Span::new(start, self.pos),
            });
        }
    }

    /// 現在のバイトを返す。
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    /// 現在の位置から数えたバイトを返す。
    fn peek_at(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.pos + offset).copied()
    }

    /// 現在の文字を返す。
    fn current_char(&self) -> Option<char> {
        self.source[self.pos..].chars().next()
    }

    /// 現在の位置から 1 文字進める。
    fn advance_char(&mut self) {
        if let Some(ch) = self.current_char() {
            self.pos += ch.len_utf8();
        }
    }

    /// 1 つのトークンを読む。
    ///
    /// 呼び出し側は必ず 1 文字以上進める必要がある。すべての分岐が位置を進める。
    fn scan_token(&mut self) -> SyntaxKind {
        let byte = self
            .peek()
            .expect("the caller ensures the input is not exhausted");
        match byte {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => self.scan_whitespace(),
            b'-' if self.peek_at(1) == Some(b'-') => self.scan_line_comment(),
            b'/' if self.peek_at(1) == Some(b'*') => self.scan_block_comment(),
            b'\'' => self.scan_quoted(
                b'\'',
                SyntaxKind::StringLiteral,
                LexErrorKind::UnterminatedString,
            ),
            b'"' => self.scan_quoted(
                b'"',
                SyntaxKind::QuotedIdentifier,
                LexErrorKind::UnterminatedQuotedIdentifier,
            ),
            b'(' => self.scan_single(SyntaxKind::LParen),
            b')' => self.scan_single(SyntaxKind::RParen),
            b'[' => self.scan_single(SyntaxKind::LBracket),
            b']' => self.scan_single(SyntaxKind::RBracket),
            b'{' => self.scan_single(SyntaxKind::LBrace),
            b'}' => self.scan_single(SyntaxKind::RBrace),
            b',' => self.scan_single(SyntaxKind::Comma),
            b';' => self.scan_single(SyntaxKind::Semicolon),
            b'.' => {
                if matches!(self.peek_at(1), Some(b'0'..=b'9')) {
                    self.scan_number()
                } else {
                    self.scan_single(SyntaxKind::Dot)
                }
            }
            b'0'..=b'9' => self.scan_number(),
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => self.scan_word(),
            _ => {
                let ch = self
                    .current_char()
                    .expect("the caller ensures the input is not exhausted");
                if ch.is_whitespace() {
                    self.scan_whitespace()
                } else if is_word_start(ch) {
                    self.scan_word()
                } else if self.try_scan_multi_char_operator() {
                    SyntaxKind::Operator
                } else if self.try_scan_placeholder() {
                    SyntaxKind::Placeholder
                } else if is_single_char_operator(byte) {
                    self.scan_single(SyntaxKind::Operator)
                } else {
                    self.scan_other()
                }
            }
        }
    }

    /// 1 文字だけ読んでトークンにする。
    fn scan_single(&mut self, kind: SyntaxKind) -> SyntaxKind {
        self.advance_char();
        kind
    }

    /// 空白を読む。
    fn scan_whitespace(&mut self) -> SyntaxKind {
        while let Some(ch) = self.current_char() {
            if !ch.is_whitespace() {
                break;
            }
            self.advance_char();
        }
        SyntaxKind::Whitespace
    }

    /// 行コメントを読む。
    fn scan_line_comment(&mut self) -> SyntaxKind {
        // `--` を読み飛ばす。
        self.pos += 2;
        while let Some(ch) = self.current_char() {
            if ch == '\n' || ch == '\r' {
                break;
            }
            self.advance_char();
        }
        SyntaxKind::LineComment
    }

    /// 入れ子を許すブロックコメントを読む。
    fn scan_block_comment(&mut self) -> SyntaxKind {
        let start = self.pos;
        self.pos += 2;
        let mut depth = 1usize;
        while depth > 0 {
            if self.pos >= self.bytes.len() {
                self.errors.push(LexError {
                    kind: LexErrorKind::UnterminatedComment,
                    span: Span::new(start, self.pos),
                });
                break;
            }
            if self.peek() == Some(b'/') && self.peek_at(1) == Some(b'*') {
                depth += 1;
                self.pos += 2;
            } else if self.peek() == Some(b'*') && self.peek_at(1) == Some(b'/') {
                depth -= 1;
                self.pos += 2;
            } else {
                self.advance_char();
            }
        }
        SyntaxKind::BlockComment
    }

    /// 引用符で囲んだ文字列リテラルまたは識別子を読む。
    ///
    /// 同じ引用符を 2 つ続けた場合は、引用符そのものを表すエスケープとして扱う。
    fn scan_quoted(&mut self, quote: u8, kind: SyntaxKind, error_kind: LexErrorKind) -> SyntaxKind {
        let start = self.pos;
        self.pos += 1;
        loop {
            if self.pos >= self.bytes.len() {
                self.errors.push(LexError {
                    kind: error_kind,
                    span: Span::new(start, self.pos),
                });
                break;
            }
            if self.peek() == Some(quote) {
                if self.peek_at(1) == Some(quote) {
                    self.pos += 2;
                } else {
                    self.pos += 1;
                    break;
                }
            } else {
                self.advance_char();
            }
        }
        kind
    }

    /// 数値リテラルを読む。
    fn scan_number(&mut self) -> SyntaxKind {
        // 16 進数は `0x` の後ろに桁がある場合だけ数値として読む。
        if self.peek() == Some(b'0') && matches!(self.peek_at(1), Some(b'x' | b'X')) {
            let mut lookahead = self.pos + 2;
            let mut has_digit = false;
            while let Some(byte) = self.bytes.get(lookahead).copied() {
                if byte.is_ascii_hexdigit() {
                    has_digit = true;
                    lookahead += 1;
                } else if byte == b'_' {
                    lookahead += 1;
                } else {
                    break;
                }
            }
            if has_digit {
                self.pos = lookahead;
                return SyntaxKind::Number;
            }
        }
        if self.peek() == Some(b'.') {
            // 先頭が `.` の小数。
            self.pos += 1;
            self.consume_decimal_digits();
        } else {
            self.consume_decimal_digits();
            if self.peek() == Some(b'.') && matches!(self.peek_at(1), Some(b'0'..=b'9')) {
                self.pos += 1;
                self.consume_decimal_digits();
            }
        }
        // 指数部は数字が続く場合だけ数値の一部として読む。
        if matches!(self.peek(), Some(b'e' | b'E')) {
            let mut lookahead = self.pos + 1;
            if matches!(self.bytes.get(lookahead), Some(b'+' | b'-')) {
                lookahead += 1;
            }
            let exponent_start = lookahead;
            while matches!(self.bytes.get(lookahead), Some(b'0'..=b'9')) {
                lookahead += 1;
            }
            if lookahead > exponent_start {
                self.pos = lookahead;
            }
        }
        SyntaxKind::Number
    }

    /// 10 進数の数字を読む。
    fn consume_decimal_digits(&mut self) {
        while matches!(self.peek(), Some(b'0'..=b'9' | b'_')) {
            self.pos += 1;
        }
    }

    /// 識別子またはキーワードを読む。
    fn scan_word(&mut self) -> SyntaxKind {
        while let Some(ch) = self.current_char() {
            if !is_word_continue(ch) {
                break;
            }
            self.advance_char();
        }
        SyntaxKind::Word
    }

    /// 複数文字の演算子を読む。
    fn try_scan_multi_char_operator(&mut self) -> bool {
        let rest = &self.source[self.pos..];
        for operator in MULTI_CHAR_OPERATORS {
            if rest.starts_with(operator) {
                self.pos += operator.len();
                return true;
            }
        }
        false
    }

    /// プレースホルダを読む。
    ///
    /// `$1`、`$name`、`?`、`?1`、`@name`、`:name` を 1 つのトークンにする。
    /// 該当しなければ位置を進めずに `false` を返す。
    fn try_scan_placeholder(&mut self) -> bool {
        let byte = match self.peek() {
            Some(byte) => byte,
            None => return false,
        };
        match byte {
            b'$' => {
                if !matches!(
                    self.peek_at(1),
                    Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')
                ) {
                    return false;
                }
                self.pos += 1;
                self.consume_ascii_word();
                true
            }
            b'@' | b':' => {
                if !self.next_byte_is_word_start() {
                    return false;
                }
                self.pos += 1;
                self.consume_ascii_word();
                true
            }
            b'?' => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
                true
            }
            _ => false,
        }
    }

    /// 次のバイトが ASCII の識別子の先頭かどうかを返す。
    fn next_byte_is_word_start(&self) -> bool {
        matches!(self.peek_at(1), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
    }

    /// ASCII の識別子の続きを読む。
    fn consume_ascii_word(&mut self) {
        while matches!(
            self.peek(),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')
        ) {
            self.pos += 1;
        }
    }

    /// 解釈できない文字をまとめて読む。
    fn scan_other(&mut self) -> SyntaxKind {
        self.advance_char();
        while let Some(ch) = self.current_char() {
            if !is_unrecognized_char(ch) {
                break;
            }
            self.advance_char();
        }
        SyntaxKind::Other
    }
}

/// 識別子の先頭になれる文字かどうかを返す。
fn is_word_start(ch: char) -> bool {
    ch == '_' || ch.is_alphabetic()
}

/// 識別子の続きになれる文字かどうかを返す。
fn is_word_continue(ch: char) -> bool {
    ch == '_' || ch.is_alphanumeric()
}

/// 1 文字で演算子になるバイトかどうかを返す。
fn is_single_char_operator(byte: u8) -> bool {
    matches!(
        byte,
        b'+' | b'-'
            | b'*'
            | b'/'
            | b'%'
            | b'='
            | b'<'
            | b'>'
            | b'!'
            | b'~'
            | b'&'
            | b'|'
            | b'^'
            | b':'
            | b'@'
            | b'$'
            | b'?'
            | b'#'
    )
}

/// どのトークンの先頭にもならない文字かどうかを返す。
fn is_unrecognized_char(ch: char) -> bool {
    !ch.is_whitespace()
        && !is_word_continue(ch)
        && !matches!(
            ch,
            '\'' | '"'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | ','
                | '.'
                | ';'
                | '+'
                | '-'
                | '*'
                | '/'
                | '%'
                | '='
                | '<'
                | '>'
                | '!'
                | '~'
                | '&'
                | '|'
                | '^'
                | ':'
                | '@'
                | '$'
                | '?'
                | '#'
        )
}

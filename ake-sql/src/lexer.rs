//! SQL の字句解析。
//!
//! 空白とコメントは読み飛ばし、トークンとソース上の範囲だけを返す。トークンの
//! 文字列はソースから借用するため、このモジュールは文字列を確保しない。

use core::fmt;

use alloc::vec::Vec;

use crate::keyword_lists::{self, KeywordInfo};
use crate::span::Span;

/// トークンの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
    /// 引用符なしの識別子。
    Identifier,
    /// 引用符付きの識別子。
    QuotedIdentifier,
    /// キーワード。
    Keyword(KeywordInfo),
    /// 整数リテラル。
    Integer,
    /// 小数リテラル。
    Decimal,
    /// 指数表記のリテラル。
    Float,
    /// 文字列リテラル。
    String,
    /// `+`。
    Plus,
    /// `-`。
    Minus,
    /// `->`。
    Arrow,
    /// `->>`。
    ArrowText,
    /// `*`。
    Star,
    /// `/`。
    Slash,
    /// `//`。
    SlashSlash,
    /// `%`。
    Percent,
    /// `||`。
    PipePipe,
    /// `~`。
    Tilde,
    /// `~*`。
    TildeStar,
    /// `!~`。
    NotTilde,
    /// `!~*`。
    NotTildeStar,
    /// `=` または `==`。
    Eq,
    /// `!=` または `<>`。
    NotEq,
    /// `<`。
    Lt,
    /// `<=`。
    Lte,
    /// `>`。
    Gt,
    /// `>=`。
    Gte,
    /// `(`。
    LParen,
    /// `)`。
    RParen,
    /// `[`。
    LBracket,
    /// `]`。
    RBracket,
    /// `,`。
    Comma,
    /// `.`。
    Dot,
    /// `;`。
    Semicolon,
}

/// トークン。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Token {
    /// 種類。
    pub(crate) kind: TokenKind,
    /// ソース上の範囲。
    pub(crate) span: Span,
}

/// 字句解析のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LexErrorKind {
    /// 文字列リテラルが閉じていない。
    UnterminatedString,
    /// 引用符付きの識別子が閉じていない。
    UnterminatedQuotedIdentifier,
    /// ブロックコメントが閉じていない。
    UnterminatedComment,
    /// DuckDB では使えるが Ake の SQL では未対応の記号。
    UnsupportedCharacter,
    /// SQL として解釈できない文字。
    UnexpectedCharacter,
}

/// 字句解析のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LexError {
    /// エラーの種類。
    pub(crate) kind: LexErrorKind,
    /// エラーの範囲。
    pub(crate) span: Span,
}

impl LexError {
    /// エラーを作る。
    fn new(kind: LexErrorKind, span: Span) -> Self {
        Self { kind, span }
    }
}

impl fmt::Display for LexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            LexErrorKind::UnterminatedString => f.write_str("unterminated string literal"),
            LexErrorKind::UnterminatedQuotedIdentifier => {
                f.write_str("unterminated quoted identifier")
            }
            LexErrorKind::UnterminatedComment => f.write_str("unterminated block comment"),
            LexErrorKind::UnsupportedCharacter => f.write_str("unsupported SQL syntax"),
            LexErrorKind::UnexpectedCharacter => f.write_str("unexpected character"),
        }
    }
}

impl core::error::Error for LexError {}

/// 入力をトークンの列にする。
pub(crate) fn lex(source: &str) -> Result<Vec<Token>, LexError> {
    let mut lexer = Lexer {
        source,
        bytes: source.as_bytes(),
        pos: 0,
        tokens: Vec::new(),
    };
    lexer.run()?;
    Ok(lexer.tokens)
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
    tokens: Vec<Token>,
}

impl<'src> Lexer<'src> {
    /// 入力を最後まで読む。
    fn run(&mut self) -> Result<(), LexError> {
        while self.pos < self.bytes.len() {
            self.skip_whitespace_and_comments()?;
            if self.pos >= self.bytes.len() {
                break;
            }
            self.lex_token()?;
        }
        Ok(())
    }

    /// 現在のバイトを返す。
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    /// 現在の位置から 1 文字進める。
    fn advance_char(&mut self) {
        if let Some(ch) = self.source[self.pos..].chars().next() {
            self.pos += ch.len_utf8();
        }
    }

    /// トークンを追加する。
    fn push(&mut self, kind: TokenKind, start: usize) {
        self.tokens.push(Token {
            kind,
            span: Span::new(start, self.pos),
        });
    }

    /// 空白とコメントを読み飛ばす。
    fn skip_whitespace_and_comments(&mut self) -> Result<(), LexError> {
        loop {
            match self.peek() {
                Some(b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c) => {
                    self.pos += 1;
                }
                Some(b'-') if self.bytes.get(self.pos + 1) == Some(&b'-') => {
                    // 行コメントは改行まで
                    self.pos += 2;
                    while let Some(byte) = self.peek() {
                        if byte == b'\n' || byte == b'\r' {
                            break;
                        }
                        self.advance_char();
                    }
                }
                Some(b'/') if self.bytes.get(self.pos + 1) == Some(&b'*') => {
                    self.skip_block_comment()?;
                }
                Some(byte) if byte >= 0x80 => {
                    // Unicode の空白も読み飛ばす
                    match self.source[self.pos..].chars().next() {
                        Some(ch) if ch.is_whitespace() => self.pos += ch.len_utf8(),
                        _ => break,
                    }
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// 入れ子を許すブロックコメントを読み飛ばす。
    fn skip_block_comment(&mut self) -> Result<(), LexError> {
        let start = self.pos;
        self.pos += 2;
        let mut depth = 1usize;
        while depth > 0 {
            if self.pos >= self.bytes.len() {
                return Err(LexError::new(
                    LexErrorKind::UnterminatedComment,
                    Span::new(start, self.pos),
                ));
            }
            if self.bytes[self.pos] == b'/' && self.bytes.get(self.pos + 1) == Some(&b'*') {
                depth += 1;
                self.pos += 2;
            } else if self.bytes[self.pos] == b'*' && self.bytes.get(self.pos + 1) == Some(&b'/') {
                depth -= 1;
                self.pos += 2;
            } else {
                self.advance_char();
            }
        }
        Ok(())
    }

    /// 1 つのトークンを読む。
    fn lex_token(&mut self) -> Result<(), LexError> {
        let start = self.pos;
        match self.bytes[self.pos] {
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                self.scan_identifier();
                Ok(())
            }
            b'0'..=b'9' => {
                self.scan_number();
                Ok(())
            }
            b'.' if matches!(self.bytes.get(self.pos + 1), Some(b'0'..=b'9')) => {
                self.scan_number();
                Ok(())
            }
            b'\'' => self.scan_string(),
            b'"' => self.scan_quoted_identifier(),
            b'.' => {
                self.pos += 1;
                self.push(TokenKind::Dot, start);
                Ok(())
            }
            b',' => {
                self.pos += 1;
                self.push(TokenKind::Comma, start);
                Ok(())
            }
            b';' => {
                self.pos += 1;
                self.push(TokenKind::Semicolon, start);
                Ok(())
            }
            b'(' => {
                self.pos += 1;
                self.push(TokenKind::LParen, start);
                Ok(())
            }
            b')' => {
                self.pos += 1;
                self.push(TokenKind::RParen, start);
                Ok(())
            }
            b'[' => {
                self.pos += 1;
                self.push(TokenKind::LBracket, start);
                Ok(())
            }
            b']' => {
                self.pos += 1;
                self.push(TokenKind::RBracket, start);
                Ok(())
            }
            b'+' => {
                self.pos += 1;
                self.push(TokenKind::Plus, start);
                Ok(())
            }
            b'-' => {
                if self.bytes.get(self.pos + 1) == Some(&b'>') {
                    if self.bytes.get(self.pos + 2) == Some(&b'>') {
                        self.pos += 3;
                        self.push(TokenKind::ArrowText, start);
                    } else {
                        self.pos += 2;
                        self.push(TokenKind::Arrow, start);
                    }
                    Ok(())
                } else {
                    self.pos += 1;
                    self.push(TokenKind::Minus, start);
                    Ok(())
                }
            }
            b'*' => {
                if self.bytes.get(self.pos + 1) == Some(&b'*') {
                    // ** は未対応
                    self.pos += 2;
                    return Err(LexError::new(
                        LexErrorKind::UnsupportedCharacter,
                        Span::new(start, self.pos),
                    ));
                }
                self.pos += 1;
                self.push(TokenKind::Star, start);
                Ok(())
            }
            b'/' => {
                if self.bytes.get(self.pos + 1) == Some(&b'/') {
                    self.pos += 2;
                    self.push(TokenKind::SlashSlash, start);
                } else {
                    self.pos += 1;
                    self.push(TokenKind::Slash, start);
                }
                Ok(())
            }
            b'%' => {
                self.pos += 1;
                self.push(TokenKind::Percent, start);
                Ok(())
            }
            b'|' => {
                if self.bytes.get(self.pos + 1) == Some(&b'|') {
                    self.pos += 2;
                    self.push(TokenKind::PipePipe, start);
                    Ok(())
                } else {
                    // `|` はビット演算で未対応
                    self.pos += 1;
                    Err(LexError::new(
                        LexErrorKind::UnsupportedCharacter,
                        Span::new(start, self.pos),
                    ))
                }
            }
            b'~' => {
                if self.bytes.get(self.pos + 1) == Some(&b'*') {
                    self.pos += 2;
                    self.push(TokenKind::TildeStar, start);
                } else {
                    self.pos += 1;
                    self.push(TokenKind::Tilde, start);
                }
                Ok(())
            }
            b'=' => {
                if self.bytes.get(self.pos + 1) == Some(&b'=') {
                    self.pos += 2;
                    self.push(TokenKind::Eq, start);
                } else if self.bytes.get(self.pos + 1) == Some(&b'>') {
                    // => は名前付き引数で未対応
                    self.pos += 2;
                    return Err(LexError::new(
                        LexErrorKind::UnsupportedCharacter,
                        Span::new(start, self.pos),
                    ));
                } else {
                    self.pos += 1;
                    self.push(TokenKind::Eq, start);
                }
                Ok(())
            }
            b'!' => {
                if self.bytes.get(self.pos + 1) == Some(&b'=') {
                    self.pos += 2;
                    self.push(TokenKind::NotEq, start);
                    Ok(())
                } else if self.bytes.get(self.pos + 1) == Some(&b'~') {
                    if self.bytes.get(self.pos + 2) == Some(&b'*') {
                        self.pos += 3;
                        self.push(TokenKind::NotTildeStar, start);
                    } else {
                        self.pos += 2;
                        self.push(TokenKind::NotTilde, start);
                    }
                    Ok(())
                } else {
                    // ! は階乗や正規表現の否定で未対応
                    self.pos += 1;
                    Err(LexError::new(
                        LexErrorKind::UnsupportedCharacter,
                        Span::new(start, self.pos),
                    ))
                }
            }
            b'<' => {
                match self.bytes.get(self.pos + 1) {
                    Some(b'=') => {
                        self.pos += 2;
                        self.push(TokenKind::Lte, start);
                    }
                    Some(b'>') => {
                        self.pos += 2;
                        self.push(TokenKind::NotEq, start);
                    }
                    Some(b'<') => {
                        // << はビット演算で未対応
                        self.pos += 2;
                        return Err(LexError::new(
                            LexErrorKind::UnsupportedCharacter,
                            Span::new(start, self.pos),
                        ));
                    }
                    _ => {
                        self.pos += 1;
                        self.push(TokenKind::Lt, start);
                    }
                }
                Ok(())
            }
            b'>' => {
                match self.bytes.get(self.pos + 1) {
                    Some(b'=') => {
                        self.pos += 2;
                        self.push(TokenKind::Gte, start);
                    }
                    Some(b'>') => {
                        // >> はビット演算で未対応
                        self.pos += 2;
                        return Err(LexError::new(
                            LexErrorKind::UnsupportedCharacter,
                            Span::new(start, self.pos),
                        ));
                    }
                    _ => {
                        self.pos += 1;
                        self.push(TokenKind::Gt, start);
                    }
                }
                Ok(())
            }
            b'&' | b'^' | b'{' | b'}' | b'?' | b'$' | b'#' | b'@' | b':' => {
                // DuckDB では使えるが未対応の記号
                self.advance_char();
                Err(LexError::new(
                    LexErrorKind::UnsupportedCharacter,
                    Span::new(start, self.pos),
                ))
            }
            _ => {
                // 制御文字や非 ASCII の文字は SQL として解釈できない
                self.advance_char();
                Err(LexError::new(
                    LexErrorKind::UnexpectedCharacter,
                    Span::new(start, self.pos),
                ))
            }
        }
    }

    /// 識別子またはキーワードを読む。
    fn scan_identifier(&mut self) {
        let start = self.pos;
        while matches!(
            self.peek(),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')
        ) {
            self.pos += 1;
        }
        let word = &self.source[start..self.pos];
        let kind = match keyword_lists::classify(word) {
            Some(info) => TokenKind::Keyword(info),
            None => TokenKind::Identifier,
        };
        self.push(kind, start);
    }

    /// 数値リテラルを読む。
    fn scan_number(&mut self) {
        let start = self.pos;
        let mut has_decimal = false;
        let mut has_exponent = false;
        if self.peek() == Some(b'.') {
            has_decimal = true;
            self.pos += 1;
        }
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if !has_decimal && self.peek() == Some(b'.') {
            has_decimal = true;
            self.pos += 1;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            // 指数部が続く場合だけ数値の一部として読む
            let mut lookahead = self.pos + 1;
            if matches!(self.bytes.get(lookahead), Some(b'+' | b'-')) {
                lookahead += 1;
            }
            let exponent_start = lookahead;
            while matches!(self.bytes.get(lookahead), Some(b'0'..=b'9')) {
                lookahead += 1;
            }
            if lookahead > exponent_start {
                has_exponent = true;
                self.pos = lookahead;
            }
        }
        let kind = if has_exponent {
            TokenKind::Float
        } else if has_decimal {
            TokenKind::Decimal
        } else {
            TokenKind::Integer
        };
        self.push(kind, start);
    }

    /// 文字列リテラルを読む。
    fn scan_string(&mut self) -> Result<(), LexError> {
        let start = self.pos;
        self.pos += 1;
        loop {
            match self.peek() {
                None => {
                    return Err(LexError::new(
                        LexErrorKind::UnterminatedString,
                        Span::new(start, self.pos),
                    ));
                }
                Some(b'\'') => {
                    if self.bytes.get(self.pos + 1) == Some(&b'\'') {
                        self.pos += 2;
                    } else {
                        self.pos += 1;
                        break;
                    }
                }
                Some(_) => self.advance_char(),
            }
        }
        self.push(TokenKind::String, start);
        Ok(())
    }

    /// 引用符付きの識別子を読む。
    fn scan_quoted_identifier(&mut self) -> Result<(), LexError> {
        let start = self.pos;
        self.pos += 1;
        loop {
            match self.peek() {
                None => {
                    return Err(LexError::new(
                        LexErrorKind::UnterminatedQuotedIdentifier,
                        Span::new(start, self.pos),
                    ));
                }
                Some(b'"') => {
                    if self.bytes.get(self.pos + 1) == Some(&b'"') {
                        self.pos += 2;
                    } else {
                        self.pos += 1;
                        break;
                    }
                }
                Some(_) => self.advance_char(),
            }
        }
        self.push(TokenKind::QuotedIdentifier, start);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use super::{LexErrorKind, Token, TokenKind, lex};
    use crate::span::Span;

    fn kinds(source: &str) -> Vec<TokenKind> {
        lex(source)
            .expect("字句解析できる")
            .into_iter()
            .map(|token| token.kind)
            .collect()
    }

    fn tokens(source: &str) -> Vec<Token> {
        lex(source).expect("字句解析できる")
    }

    #[test]
    fn keywords_are_classified_case_insensitively() {
        // キーワードは大文字小文字を区別せずに分類される
        for source in ["SELECT", "select", "Select"] {
            let tokens = kinds(source);
            assert!(
                matches!(tokens.as_slice(), [TokenKind::Keyword(info)] if info.reserved),
                "SELECT は予約語: {source}"
            );
        }
        assert!(
            matches!(
                kinds("between").as_slice(),
                [TokenKind::Keyword(info)] if info.column_name && info.bare_label
            ),
            "BETWEEN はカラム名と AS なしの別名に使える"
        );
        assert!(
            matches!(
                kinds("is").as_slice(),
                [TokenKind::Keyword(info)] if info.func_name && info.type_name
            ),
            "IS は関数名と型名の分類を持つ"
        );
        assert_eq!(
            kinds("count"),
            vec![TokenKind::Identifier],
            "count は識別子"
        );
    }

    #[test]
    fn spans_point_to_the_source() {
        // トークンの範囲がソースの位置を指す
        let tokens = tokens("SELECT 1");
        assert_eq!(tokens[0].span, Span::new(0, 6), "SELECT の範囲");
        assert_eq!(tokens[1].span, Span::new(7, 8), "1 の範囲");
    }

    #[test]
    fn identifiers_and_quoted_identifiers_are_tokenized() {
        // 識別子と引用符付きの識別子を読む
        assert_eq!(kinds("foo_bar1"), vec![TokenKind::Identifier], "識別子");
        assert_eq!(
            kinds("_x"),
            vec![TokenKind::Identifier],
            "下線で始まる識別子"
        );
        assert_eq!(
            kinds("\"a b\""),
            vec![TokenKind::QuotedIdentifier],
            "空白を含む引用符付きの識別子"
        );
        assert_eq!(
            kinds("\"a\"\"b\""),
            vec![TokenKind::QuotedIdentifier],
            "二重の引用符を含む識別子"
        );
        assert_eq!(
            kinds("\"\""),
            vec![TokenKind::QuotedIdentifier],
            "空の引用符付きの識別子"
        );
    }

    #[test]
    fn strings_handle_escaped_quotes() {
        // 文字列は '' をエスケープとして読む
        assert_eq!(kinds("'abc'"), vec![TokenKind::String], "文字列");
        assert_eq!(
            kinds("'a''b'"),
            vec![TokenKind::String],
            "エスケープした引用符"
        );
        assert_eq!(kinds("''"), vec![TokenKind::String], "空文字列");
    }

    #[test]
    fn numbers_are_classified_by_form() {
        // 数値は形によって分類される
        assert_eq!(kinds("1"), vec![TokenKind::Integer], "整数");
        assert_eq!(kinds("1.23"), vec![TokenKind::Decimal], "小数");
        assert_eq!(kinds(".5"), vec![TokenKind::Decimal], "小数点で始まる小数");
        assert_eq!(kinds("1."), vec![TokenKind::Decimal], "小数点で終わる小数");
        assert_eq!(kinds("1e3"), vec![TokenKind::Float], "指数表記");
        assert_eq!(
            kinds("1.5e-3"),
            vec![TokenKind::Float],
            "符号つきの指数表記"
        );
        assert_eq!(
            kinds("1e"),
            vec![TokenKind::Integer, TokenKind::Identifier],
            "指数部が続かない e は識別子"
        );
        assert_eq!(
            kinds("0x10"),
            vec![TokenKind::Integer, TokenKind::Identifier],
            "16 進数は整数と識別子に分かれる"
        );
        assert_eq!(
            kinds("1..2"),
            vec![TokenKind::Decimal, TokenKind::Decimal],
            "連続する小数点は別の小数になる"
        );
    }

    #[test]
    fn operators_and_punctuation_are_tokenized() {
        // 演算子と記号を読む
        let expected = [
            (TokenKind::Plus, "+"),
            (TokenKind::Minus, "-"),
            (TokenKind::Arrow, "->"),
            (TokenKind::ArrowText, "->>"),
            (TokenKind::Star, "*"),
            (TokenKind::Slash, "/"),
            (TokenKind::SlashSlash, "//"),
            (TokenKind::Percent, "%"),
            (TokenKind::PipePipe, "||"),
            (TokenKind::Tilde, "~"),
            (TokenKind::TildeStar, "~*"),
            (TokenKind::NotTilde, "!~"),
            (TokenKind::NotTildeStar, "!~*"),
            (TokenKind::Eq, "="),
            (TokenKind::Eq, "=="),
            (TokenKind::NotEq, "!="),
            (TokenKind::NotEq, "<>"),
            (TokenKind::Lt, "<"),
            (TokenKind::Lte, "<="),
            (TokenKind::Gt, ">"),
            (TokenKind::Gte, ">="),
            (TokenKind::LParen, "("),
            (TokenKind::RParen, ")"),
            (TokenKind::Comma, ","),
            (TokenKind::Dot, "."),
            (TokenKind::Semicolon, ";"),
        ];
        for (kind, source) in expected {
            assert_eq!(kinds(source), vec![kind], "演算子を読む: {source}");
        }
    }

    #[test]
    fn comments_and_whitespace_are_skipped() {
        // 空白とコメントは読み飛ばす
        assert_eq!(
            kinds("SELECT -- comment\n1"),
            vec![
                TokenKind::Keyword(
                    crate::keyword_lists::classify("select").expect("キーワードである")
                ),
                TokenKind::Integer,
            ],
            "行コメント"
        );
        assert_eq!(
            kinds("SELECT /* comment */ 1"),
            vec![
                TokenKind::Keyword(
                    crate::keyword_lists::classify("select").expect("キーワードである")
                ),
                TokenKind::Integer,
            ],
            "ブロックコメント"
        );
        assert_eq!(
            kinds("SELECT /* a /* b */ c */ 1"),
            vec![
                TokenKind::Keyword(
                    crate::keyword_lists::classify("select").expect("キーワードである")
                ),
                TokenKind::Integer,
            ],
            "入れ子のブロックコメント"
        );
        assert_eq!(
            kinds("SELECT -- comment"),
            vec![TokenKind::Keyword(
                crate::keyword_lists::classify("select").expect("キーワードである")
            )],
            "末尾の行コメント"
        );
        assert_eq!(
            kinds("1--2"),
            vec![TokenKind::Integer],
            "数値の直後の行コメント"
        );
    }

    #[test]
    fn unterminated_literals_and_comments_are_errors() {
        // 閉じていないものはエラーになる
        let error = lex("'abc").expect_err("閉じていない文字列");
        assert_eq!(
            error.kind,
            LexErrorKind::UnterminatedString,
            "文字列が閉じていない"
        );
        let error = lex("\"abc").expect_err("閉じていない識別子");
        assert_eq!(
            error.kind,
            LexErrorKind::UnterminatedQuotedIdentifier,
            "引用符付きの識別子が閉じていない"
        );
        let error = lex("/* abc").expect_err("閉じていないコメント");
        assert_eq!(
            error.kind,
            LexErrorKind::UnterminatedComment,
            "コメントが閉じていない"
        );
    }

    #[test]
    fn unsupported_and_unexpected_characters_are_rejected() {
        // 未対応の記号と解釈できない文字を拒否する
        for source in [
            "::", "**", "<<", ">>", "=>", "&", "|", "^", "{", "}", "?", "$", "#", "@", ":",
        ] {
            let error = lex(source).expect_err("未対応の記号");
            assert_eq!(
                error.kind,
                LexErrorKind::UnsupportedCharacter,
                "未対応の記号を拒否する: {source}"
            );
        }
        for source in ["\\", "あ"] {
            let error = lex(source).expect_err("解釈できない文字");
            assert_eq!(
                error.kind,
                LexErrorKind::UnexpectedCharacter,
                "解釈できない文字を拒否する: {source}"
            );
        }
    }
}

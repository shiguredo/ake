//! SQL の構文解析。
//!
//! DuckDB v2.0.1 の PEG 文法のうち、Ake の SQL が扱う SELECT 文と式だけを解析する。
//! 受理する SQL は DuckDB が受理する SQL の部分集合にする。DuckDB の構文でも
//! Ake の SQL が扱わないものは `Unsupported` として拒否する。

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

use crate::aggregate::AggregateFunction;
use crate::ast::{
    AggregateArgument, Alias, Cte, CurrentTimeKind, Expr, Ident, Join, JoinKind, OrderByAll,
    OrderByExpr, PivotAggregate, PivotValue, SelectExpr, SelectItem, SelectStatement, SetOperation,
    SetOperationKind, Statement, TableFactor, TableRef, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunction,
};
use crate::function::{DateComponent, ScalarFunction};
use crate::interval::IntervalUnit;
use crate::keyword_lists::KeywordInfo;
use crate::lexer::{self, LexError, LexErrorKind, Token, TokenKind};
use crate::literal::Literal;
use crate::operator::{BinaryOp, UnaryOp};
use crate::span::Span;
use crate::types::{ListElement, Type};

/// 入力の最大バイト数。
const MAX_INPUT_BYTES: usize = 1024 * 1024;

/// トークンの最大数。
const MAX_TOKENS: usize = 100_000;

/// 式の入れ子の最大数。
const MAX_EXPRESSION_DEPTH: usize = 128;

/// 単項演算子の最大数。
const MAX_PREFIX_OPERATORS: usize = 64;

/// 構文解析のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseErrorKind {
    /// SQL として解釈できない。
    Syntax,
    /// DuckDB では使えるが Ake の SQL では未対応。
    Unsupported,
    /// 式や括弧の入れ子が深すぎる。
    RecursionLimit,
    /// 入力が長すぎる。
    InputTooLong,
}

/// 構文解析のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    /// エラーの種類。
    pub kind: ParseErrorKind,
    /// エラーの範囲。
    pub span: Span,
    /// エラーの説明。
    pub message: String,
}

impl ParseError {
    /// エラーを作る。
    fn new(kind: ParseErrorKind, span: Span, message: String) -> Self {
        Self {
            kind,
            span,
            message,
        }
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for ParseError {}

/// SQL を解析する。
///
/// SELECT 文だけを受け付ける。DuckDB の構文でも Ake の SQL が扱わないものは
/// `ParseErrorKind::Unsupported` を返す。
pub fn parse(source: &str) -> Result<Statement, ParseError> {
    if source.len() > MAX_INPUT_BYTES {
        return Err(ParseError::new(
            ParseErrorKind::InputTooLong,
            Span::new(0, source.len()),
            format!("query is too long: bytes={}", source.len()),
        ));
    }
    let tokens = lexer::lex(source).map_err(|error| map_lex_error(source, error))?;
    if tokens.len() > MAX_TOKENS {
        return Err(ParseError::new(
            ParseErrorKind::InputTooLong,
            Span::new(0, source.len()),
            format!("query has too many tokens: tokens={}", tokens.len()),
        ));
    }
    let mut parser = Parser {
        source,
        tokens,
        pos: 0,
        last_end: 0,
        depth: 0,
    };
    let statement = parser.parse_statement()?;
    parser.finish()?;
    Ok(statement)
}

/// 字句解析のエラーを構文解析のエラーに変換する。
fn map_lex_error(source: &str, error: LexError) -> ParseError {
    let text = source
        .get(error.span.start()..error.span.end())
        .unwrap_or("");
    let (kind, message) = match error.kind {
        LexErrorKind::UnterminatedString => (
            ParseErrorKind::Syntax,
            "unterminated string literal".to_string(),
        ),
        LexErrorKind::UnterminatedQuotedIdentifier => (
            ParseErrorKind::Syntax,
            "unterminated quoted identifier".to_string(),
        ),
        LexErrorKind::UnterminatedComment => (
            ParseErrorKind::Syntax,
            "unterminated block comment".to_string(),
        ),
        LexErrorKind::UnsupportedCharacter => (
            ParseErrorKind::Unsupported,
            format!("unsupported SQL syntax: {text}"),
        ),
        LexErrorKind::UnexpectedCharacter => (
            ParseErrorKind::Syntax,
            format!("unexpected character: {text}"),
        ),
    };
    ParseError::new(kind, error.span, message)
}

/// INTERVAL の文字列解析のエラーを構文エラーへ変換する。
fn interval_parse_error(error: crate::time::TimeError, span: Span) -> ParseError {
    let message = match error {
        crate::time::TimeError::InvalidFormat => "invalid interval format",
        crate::time::TimeError::InvalidDate => "invalid interval date",
        crate::time::TimeError::OutOfRange => "interval is out of range",
    };
    ParseError::new(ParseErrorKind::Syntax, span, message.to_string())
}

/// 字句解析の位置の記憶。
#[derive(Debug, Clone, Copy)]
struct Checkpoint {
    /// トークンの位置。
    pos: usize,
    /// 最後に読んだトークンの終了位置。
    last_end: usize,
}

/// OVER の中の指定。
struct WindowSpec {
    /// PARTITION BY の式。
    partition_by: Vec<Expr>,
    /// ORDER BY の並び。
    order_by: Vec<OrderByExpr>,
    /// フレームの指定。
    frame: Option<WindowFrame>,
}

/// 構文解析の状態。
struct Parser<'src> {
    /// 入力全体。
    source: &'src str,
    /// トークンの列。
    tokens: Vec<Token>,
    /// 現在のトークンの位置。
    pos: usize,
    /// 最後に読んだトークンの終了位置。
    last_end: usize,
    /// 式の入れ子の深さ。
    depth: usize,
}

impl<'src> Parser<'src> {
    /// 現在のトークンを返す。
    fn current(&self) -> Option<Token> {
        self.tokens.get(self.pos).copied()
    }

    /// 現在から n 個先のトークンを返す。
    fn peek_n(&self, n: usize) -> Option<Token> {
        self.tokens.get(self.pos + n).copied()
    }

    /// 現在のトークンを消費して返す。
    fn advance(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).copied()?;
        self.pos += 1;
        self.last_end = token.span.end();
        Some(token)
    }

    /// 入力の終わりにいるかどうかを返す。
    fn at_end(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    /// 現在の位置の範囲を返す。
    fn current_span(&self) -> Span {
        match self.current() {
            Some(token) => token.span,
            None => Span::new(self.source.len(), self.source.len()),
        }
    }

    /// 範囲の文字列を返す。
    fn text(&self, span: Span) -> &'src str {
        self.source.get(span.start()..span.end()).unwrap_or("")
    }

    /// 位置を記憶する。
    fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            pos: self.pos,
            last_end: self.last_end,
        }
    }

    /// 位置を戻す。
    fn restore(&mut self, checkpoint: Checkpoint) {
        self.pos = checkpoint.pos;
        self.last_end = checkpoint.last_end;
    }

    /// 現在のトークンがキーワードかどうかを返す。
    fn at_keyword(&self, keyword: &str) -> bool {
        match self.current() {
            Some(token) => {
                matches!(token.kind, TokenKind::Keyword(_))
                    && self.text(token.span).eq_ignore_ascii_case(keyword)
            }
            None => false,
        }
    }

    /// 現在のトークンがいずれかのキーワードかどうかを返す。
    fn at_any_keyword(&self, keywords: &[&str]) -> bool {
        keywords.iter().any(|keyword| self.at_keyword(keyword))
    }

    /// 現在のトークンが指定した語かどうかを返す。
    ///
    /// キーワード表にない構文語 (ASCENDING など) も扱うため、識別子とキーワードの
    /// 両方を対象にする。
    fn at_word(&self, word: &str) -> bool {
        match self.current() {
            Some(token) => {
                matches!(token.kind, TokenKind::Identifier | TokenKind::Keyword(_))
                    && self.text(token.span).eq_ignore_ascii_case(word)
            }
            None => false,
        }
    }

    /// 現在から n 個先のトークンが指定した語かどうかを返す。
    ///
    /// `AT TIME ZONE` のように、キーワード表にない語とある語が混在する構文を
    /// 先読みするために使う。
    fn word_at(&self, n: usize, word: &str) -> bool {
        match self.peek_n(n) {
            Some(token) => {
                matches!(token.kind, TokenKind::Identifier | TokenKind::Keyword(_))
                    && self.text(token.span).eq_ignore_ascii_case(word)
            }
            None => false,
        }
    }

    /// 現在の位置が `AT TIME ZONE` の始まりかどうかを返す。
    fn at_time_zone_start(&self) -> bool {
        self.at_word("AT") && self.word_at(1, "TIME") && self.word_at(2, "ZONE")
    }

    /// 次のトークンがキーワードかどうかを返す。
    fn next_keyword_is(&self, keyword: &str) -> bool {
        match self.peek_n(1) {
            Some(token) => {
                matches!(token.kind, TokenKind::Keyword(_))
                    && self.text(token.span).eq_ignore_ascii_case(keyword)
            }
            None => false,
        }
    }

    /// 現在から n 個先のトークンが指定したキーワードかどうかを返す。
    fn keyword_at(&self, n: usize, keyword: &str) -> bool {
        match self.peek_n(n) {
            Some(token) => {
                matches!(token.kind, TokenKind::Keyword(_))
                    && self.text(token.span).eq_ignore_ascii_case(keyword)
            }
            None => false,
        }
    }

    /// 次のトークンがいずれかのキーワードかどうかを返す。
    fn next_keyword_is_any(&self, keywords: &[&str]) -> bool {
        keywords.iter().any(|keyword| self.next_keyword_is(keyword))
    }

    /// キーワードを消費する。
    fn eat_keyword(&mut self, keyword: &str) -> Option<Span> {
        if self.at_keyword(keyword) {
            self.advance().map(|token| token.span)
        } else {
            None
        }
    }

    /// キーワードを期待する。
    fn expect_keyword(&mut self, keyword: &str) -> Result<Span, ParseError> {
        if let Some(span) = self.eat_keyword(keyword) {
            Ok(span)
        } else {
            let span = self.current_span();
            let message = format!("expected {keyword}, found {}", self.describe_current());
            self.syntax(span, message)
        }
    }

    /// 現在のトークンの種類を返す。
    fn at_kind(&self, kind: TokenKind) -> bool {
        self.current()
            .map(|token| token.kind == kind)
            .unwrap_or(false)
    }

    /// 種類を消費する。
    fn eat_kind(&mut self, kind: TokenKind) -> Option<Span> {
        if self.at_kind(kind) {
            self.advance().map(|token| token.span)
        } else {
            None
        }
    }

    /// 種類を期待する。
    fn expect_kind(&mut self, kind: TokenKind, expected: &str) -> Result<Span, ParseError> {
        if let Some(span) = self.eat_kind(kind) {
            Ok(span)
        } else {
            let span = self.current_span();
            let message = format!("expected {expected}, found {}", self.describe_current());
            self.syntax(span, message)
        }
    }

    /// 現在のトークンの説明を返す。
    fn describe_current(&self) -> String {
        if self.at_end() {
            "end of input".to_string()
        } else {
            format!("`{}`", self.text(self.current_span()))
        }
    }

    /// 構文エラーを作る。
    fn syntax<T>(&self, span: Span, message: impl Into<String>) -> Result<T, ParseError> {
        Err(ParseError::new(
            ParseErrorKind::Syntax,
            span,
            message.into(),
        ))
    }

    /// 未対応のエラーを作る。
    fn unsupported<T>(&self, span: Span, message: impl Into<String>) -> Result<T, ParseError> {
        Err(ParseError::new(
            ParseErrorKind::Unsupported,
            span,
            message.into(),
        ))
    }

    /// 現在のトークンを未対応として拒否する。
    fn unsupported_current<T>(&self, feature: &str) -> Result<T, ParseError> {
        let span = self.current_span();
        let message = format!(
            "unsupported SQL feature: {feature}: {}",
            self.describe_current()
        );
        self.unsupported(span, message)
    }

    /// 識別子を読む。
    ///
    /// 引用符なしの識別子、引用符付きの識別子、許可されたキーワードを受け付ける。
    fn parse_ident_with(
        &mut self,
        allow_keyword: fn(KeywordInfo) -> bool,
    ) -> Result<Ident, ParseError> {
        let token = match self.current() {
            Some(token) => token,
            None => return self.syntax(self.current_span(), "expected identifier"),
        };
        let (value, quoted) = match token.kind {
            TokenKind::Identifier => (self.text(token.span).to_string(), false),
            TokenKind::QuotedIdentifier => {
                (unescape_quoted_identifier(self.text(token.span)), true)
            }
            TokenKind::Keyword(info) if allow_keyword(info) => {
                (self.text(token.span).to_string(), false)
            }
            _ => return self.syntax(token.span, "expected identifier"),
        };
        self.advance();
        Ok(Ident {
            value,
            quoted,
            span: token.span,
        })
    }

    /// 文字列リテラルの値を読む。
    fn parse_string_literal_value(&mut self) -> Result<String, ParseError> {
        let token = match self.current() {
            Some(token) if token.kind == TokenKind::String => token,
            Some(token) => return self.syntax(token.span, "expected string literal"),
            None => return self.syntax(self.current_span(), "expected string literal"),
        };
        let value = unescape_string_literal(self.text(token.span));
        self.advance();
        Ok(value)
    }

    /// 数値リテラルを読む。
    fn parse_number_literal_span(&self, span: Span) -> Result<Literal, ParseError> {
        Literal::parse_number(self.text(span))
            .map_err(|error| ParseError::new(ParseErrorKind::Syntax, span, error.to_string()))
    }

    /// 現在のトークンが名前かどうかを返す。
    fn at_name_token(&self) -> bool {
        match self.current() {
            Some(token) => matches!(
                token.kind,
                TokenKind::Identifier | TokenKind::QuotedIdentifier | TokenKind::Keyword(_)
            ),
            None => false,
        }
    }

    /// 現在のトークンがテーブル名として使えるかどうかを返す。
    fn at_table_name_token(&self) -> bool {
        match self.current() {
            Some(token) => match token.kind {
                TokenKind::Identifier | TokenKind::QuotedIdentifier => true,
                TokenKind::Keyword(info) => info.can_be_table_name(),
                _ => false,
            },
            None => false,
        }
    }

    /// 現在のトークンが AS なしの別名として使えるかどうかを返す。
    fn at_bare_alias_token(&self) -> bool {
        match self.current() {
            Some(token) => match token.kind {
                TokenKind::Identifier | TokenKind::QuotedIdentifier => true,
                TokenKind::Keyword(info) => info.can_be_bare_alias(),
                _ => false,
            },
            None => false,
        }
    }

    /// 現在のトークンが関数呼び出しの始まりかどうかを返す。
    fn at_function_call_start(&self) -> bool {
        if !self.at_name_token() {
            return false;
        }
        matches!(
            self.peek_n(1).map(|token| token.kind),
            Some(TokenKind::LParen)
        )
    }

    /// 現在のトークンが型リテラルの始まりかどうかを返す。
    fn at_type_literal_start(&self) -> bool {
        if !self.at_name_token() {
            return false;
        }
        matches!(
            self.peek_n(1).map(|token| token.kind),
            Some(TokenKind::String)
        )
    }

    /// 現在の TIMESTAMP が型リテラルの始まりかどうかを返す。
    ///
    /// `TIMESTAMP '...'` と `TIMESTAMP WITH TIME ZONE '...'`、`TIMESTAMP WITHOUT TIME ZONE '...'`
    /// を受け付ける。`TIMESTAMP` はカラム名にも使えるキーワードなので、直後が文字列か
    /// 型の修飾でない場合は型リテラルとして扱わない。
    fn at_timestamp_literal_start(&self) -> bool {
        if matches!(
            self.peek_n(1).map(|token| token.kind),
            Some(TokenKind::String)
        ) {
            return true;
        }
        self.next_keyword_is_any(&["WITH", "WITHOUT"])
            && self.keyword_at(2, "TIME")
            && self.keyword_at(3, "ZONE")
            && matches!(
                self.peek_n(4).map(|token| token.kind),
                Some(TokenKind::String)
            )
    }

    /// 現在のトークンが `()` かどうかを返す。
    fn at_empty_parens(&self) -> bool {
        self.at_kind(TokenKind::LParen)
            && matches!(
                self.peek_n(1).map(|token| token.kind),
                Some(TokenKind::RParen)
            )
    }

    /// 現在のトークンが `t.*` の始まりかどうかを返す。
    fn at_qualified_wildcard(&self) -> bool {
        let Some(first) = self.current() else {
            return false;
        };
        let first_ok = match first.kind {
            TokenKind::Identifier | TokenKind::QuotedIdentifier => true,
            TokenKind::Keyword(info) => info.can_be_column_name() || info.can_be_table_name(),
            _ => false,
        };
        if !first_ok {
            return false;
        }
        let Some(second) = self.peek_n(1) else {
            return false;
        };
        if second.kind != TokenKind::Dot {
            return false;
        }
        matches!(
            self.peek_n(2).map(|token| token.kind),
            Some(TokenKind::Star)
        )
    }

    /// 次のトークンが式の始まりになりうるかどうかを返す。
    ///
    /// `%` が剰余演算子かパーセント指定かを区別するために使う。次が式で始まらない
    /// 場合は `%` を消費せず、呼び出し側に任せる。
    fn next_token_can_start_expression(&self) -> bool {
        let Some(token) = self.peek_n(1) else {
            return false;
        };
        match token.kind {
            TokenKind::Integer
            | TokenKind::Decimal
            | TokenKind::Float
            | TokenKind::String
            | TokenKind::Identifier
            | TokenKind::QuotedIdentifier
            | TokenKind::LParen
            | TokenKind::Plus
            | TokenKind::Minus => true,
            TokenKind::Keyword(info) => {
                if info.can_be_column_name() {
                    return true;
                }
                let text = self.text(token.span);
                [
                    "NULL", "TRUE", "FALSE", "CASE", "CAST", "DEFAULT", "ARRAY", "LAMBDA",
                    "INTERVAL",
                ]
                .iter()
                .any(|word| text.eq_ignore_ascii_case(word))
            }
            _ => false,
        }
    }

    /// 現在のトークンが節の終わりかどうかを返す。
    fn at_clause_end(&self) -> bool {
        self.at_end()
            || self.at_any_keyword(&[
                "HAVING",
                "ORDER",
                "LIMIT",
                "OFFSET",
                "FETCH",
                "QUALIFY",
                "WINDOW",
                "UNION",
                "EXCEPT",
                "INTERSECT",
            ])
    }

    /// 現在のトークンが AS なしのテーブル別名にできない語かどうかを返す。
    fn at_bare_table_alias_blocker(&self) -> bool {
        self.at_any_keyword(&[
            "AT",
            "TABLESAMPLE",
            "USING",
            "PIVOT",
            "UNPIVOT",
            "MATCH_RECOGNIZE",
            "LATERAL",
            "POSITIONAL",
            "JOIN",
            "LEFT",
            "RIGHT",
            "FULL",
            "INNER",
            "CROSS",
            "NATURAL",
            "ASOF",
            "SEMI",
            "ANTI",
            "NEAREST",
            "ON",
            "WITH",
            "REPEATABLE",
            "SAMPLE",
            "WHERE",
            "GROUP",
            "HAVING",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "UNION",
            "EXCEPT",
            "INTERSECT",
            "FETCH",
            "QUALIFY",
            "WINDOW",
        ]) || self.at_word("MATCH_RECOGNIZE")
    }

    /// 現在のトークンが未対応のテーブル参照の続きかどうかを返す。
    fn at_unsupported_table_ref_continuation(&self) -> bool {
        self.at_any_keyword(&[
            "AT",
            "TABLESAMPLE",
            "USING",
            "PIVOT",
            "UNPIVOT",
            "MATCH_RECOGNIZE",
            "LATERAL",
            "POSITIONAL",
            "JOIN",
            "LEFT",
            "RIGHT",
            "FULL",
            "INNER",
            "CROSS",
            "NATURAL",
            "ASOF",
            "SEMI",
            "ANTI",
            "NEAREST",
            "ON",
            "WITH",
            "REPEATABLE",
            "SAMPLE",
        ]) || self.at_word("MATCH_RECOGNIZE")
    }

    /// 文を解析する。
    fn parse_statement(&mut self) -> Result<Statement, ParseError> {
        if self.at_end() {
            return self.syntax(self.current_span(), "empty query");
        }
        if self.at_keyword("SELECT") || self.at_keyword("VALUES") {
            return self.parse_select_statement();
        }
        if self.at_keyword("WITH") {
            return self.parse_with_statement();
        }
        if self.at_keyword("UNPIVOT") {
            return self.parse_unpivot_statement();
        }
        if self.at_keyword("PIVOT") {
            return self.parse_pivot_statement();
        }
        if self.at_any_keyword(&[
            "WITH",
            "FROM",
            "VALUES",
            "TABLE",
            "EXPLAIN",
            "DESCRIBE",
            "DESC",
            "PRAGMA",
            "SET",
            "CALL",
            "INSERT",
            "UPDATE",
            "DELETE",
            "CREATE",
            "DROP",
            "ALTER",
            "COPY",
            "SHOW",
            "USE",
            "ATTACH",
            "DETACH",
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "PREPARE",
            "EXECUTE",
            "DEALLOCATE",
            "LOAD",
            "INSTALL",
            "CHECKPOINT",
            "VACUUM",
            "ANALYZE",
            "COMMENT",
            "EXPORT",
            "IMPORT",
            "TRUNCATE",
            "MERGE",
            "RESET",
            "CONNECT",
            "DISCONNECT",
            "START",
            "SAVEPOINT",
            "RELEASE",
        ]) {
            let span = self.current_span();
            let text = self.text(span);
            return self.unsupported(span, format!("unsupported statement: {text}"));
        }
        self.syntax(self.current_span(), "expected SELECT")
    }

    /// SELECT 文を解析する。
    fn parse_select_statement(&mut self) -> Result<Statement, ParseError> {
        let mut select = self.parse_union_except()?;
        let (order_by, order_by_all) = self.parse_order_by_clause()?;
        let (limit, offset) = self.parse_limit_offset()?;
        select.order_by = order_by;
        select.order_by_all = order_by_all;
        select.limit = limit;
        select.offset = offset;
        select.span = Span::new(select.span.start(), self.last_end);
        Ok(Statement::Select(select))
    }

    /// 簡易 UNPIVOT 文を解析する。
    ///
    /// `UNPIVOT 数据集 ON カラム, ... INTO NAME 名前 VALUE 値 [ORDER BY ...] [LIMIT ...] [OFFSET ...]`
    /// を、UNPIVOT のテーブル参照を持つ SELECT 文に変換する。末尾の ORDER BY と
    /// LIMIT は変換後の SELECT の節として扱う。
    fn parse_unpivot_statement(&mut self) -> Result<Statement, ParseError> {
        let start = self.expect_keyword("UNPIVOT")?;
        let source = self.parse_table_factor()?;
        self.expect_keyword("ON")?;
        let on = self.parse_unpivot_columns()?;
        self.expect_keyword("INTO")?;
        self.expect_keyword("NAME")?;
        let name_column = self.parse_ident_with(allow_column_name)?;
        self.expect_keyword("VALUE")?;
        let value_column = self.parse_ident_with(allow_column_name)?;
        let from_end = self.last_end;
        let (order_by, order_by_all) = self.parse_order_by_clause()?;
        let (limit, offset) = self.parse_limit_offset()?;
        let span = Span::new(start.start(), self.last_end);
        let from = TableFactor::Unpivot {
            source: Box::new(source),
            on,
            name_column,
            value_column,
            span: Span::new(start.start(), from_end),
        };
        let select = SelectStatement {
            distinct: false,
            distinct_on: Vec::new(),
            select_list: vec![SelectItem {
                expr: SelectExpr::Wildcard,
                alias: None,
                span: start,
            }],
            from,
            joins: Vec::new(),
            ctes: Vec::new(),
            set_operations: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_all: false,
            having: None,
            qualify: None,
            order_by,
            order_by_all,
            limit,
            offset,
            span,
        };
        Ok(Statement::Select(select))
    }

    /// UNPIVOT の ON に並べるカラム名を解析する。
    fn parse_unpivot_columns(&mut self) -> Result<Vec<Ident>, ParseError> {
        let mut columns = Vec::new();
        loop {
            if self.at_keyword("INTO") {
                return self.syntax(self.current_span(), "expected UNPIVOT column");
            }
            columns.push(self.parse_ident_with(allow_column_name)?);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        Ok(columns)
    }

    /// 簡易 PIVOT 文を解析する。
    ///
    /// `PIVOT dataset ON column IN (value, ...) USING aggregate, ... [GROUP BY ...]
    /// [ORDER BY ...] [LIMIT ...] [OFFSET ...]` を、PIVOT のテーブル参照を持つ
    /// SELECT 文に変換する。IN を明示しない自動列検出は未対応とする。
    fn parse_pivot_statement(&mut self) -> Result<Statement, ParseError> {
        let start = self.expect_keyword("PIVOT")?;
        let source = self.parse_table_factor()?;
        self.expect_keyword("ON")?;
        let on = self.parse_ident_with(allow_column_name)?;
        if self.at_kind(TokenKind::Comma) {
            return self.unsupported_current("PIVOT with multiple ON columns");
        }
        if !self.at_keyword("IN") {
            return self.unsupported_current("PIVOT without IN");
        }
        self.expect_keyword("IN")?;
        let values = self.parse_pivot_values()?;
        self.expect_keyword("USING")?;
        let aggregates = self.parse_pivot_aggregates()?;
        let group_by = if self.at_keyword("GROUP") {
            self.advance();
            self.expect_keyword("BY")?;
            self.parse_group_by_list()?
        } else {
            Vec::new()
        };
        let from_end = self.last_end;
        let (order_by, order_by_all) = self.parse_order_by_clause()?;
        let (limit, offset) = self.parse_limit_offset()?;
        let span = Span::new(start.start(), self.last_end);
        let from = TableFactor::Pivot {
            source: Box::new(source),
            on,
            values,
            aggregates,
            group_by,
            alias: None,
            span: Span::new(start.start(), from_end),
        };
        let select = SelectStatement {
            distinct: false,
            distinct_on: Vec::new(),
            select_list: vec![SelectItem {
                expr: SelectExpr::Wildcard,
                alias: None,
                span: start,
            }],
            from,
            joins: Vec::new(),
            ctes: Vec::new(),
            set_operations: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_all: false,
            having: None,
            qualify: None,
            order_by,
            order_by_all,
            limit,
            offset,
            span,
        };
        Ok(Statement::Select(select))
    }

    /// PIVOT の値の一覧を解析する。
    fn parse_pivot_values(&mut self) -> Result<Vec<PivotValue>, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        if self.at_kind(TokenKind::RParen) {
            return self.syntax(self.current_span(), "empty PIVOT value list");
        }
        let mut values = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = if self.eat_keyword("AS").is_some() {
                Some(self.parse_alias_after_as()?)
            } else {
                None
            };
            let span = Span::new(
                expr.span().start(),
                alias
                    .as_ref()
                    .map(|alias| alias.span.end())
                    .unwrap_or(expr.span().end()),
            );
            values.push(PivotValue { expr, alias, span });
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        self.expect_kind(TokenKind::RParen, ")")?;
        Ok(values)
    }

    /// PIVOT の集計の一覧を解析する。
    fn parse_pivot_aggregates(&mut self) -> Result<Vec<PivotAggregate>, ParseError> {
        let mut aggregates = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = if self.eat_keyword("AS").is_some() {
                Some(self.parse_alias_after_as()?)
            } else {
                None
            };
            let span = Span::new(
                expr.span().start(),
                alias
                    .as_ref()
                    .map(|alias| alias.span.end())
                    .unwrap_or(expr.span().end()),
            );
            aggregates.push(PivotAggregate { expr, alias, span });
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        Ok(aggregates)
    }

    /// FROM のテーブル参照を、PIVOT のテーブル節も含めて解析する。
    fn parse_table_factor_with_pivot(&mut self) -> Result<TableFactor, ParseError> {
        let mut factor = self.parse_table_factor()?;
        while self.at_keyword("PIVOT") {
            factor = self.parse_pivot_table_factor(factor)?;
        }
        Ok(factor)
    }

    /// FROM のテーブル参照に続く PIVOT のテーブル節を解析する。
    fn parse_pivot_table_factor(&mut self, source: TableFactor) -> Result<TableFactor, ParseError> {
        let start = self.current_span().start();
        self.expect_keyword("PIVOT")?;
        self.expect_kind(TokenKind::LParen, "(")?;
        let aggregates = self.parse_pivot_aggregates()?;
        self.expect_keyword("FOR")?;
        let on = self.parse_ident_with(allow_column_name)?;
        if self.at_kind(TokenKind::Comma) {
            return self.unsupported_current("PIVOT with multiple FOR columns");
        }
        self.expect_keyword("IN")?;
        let values = self.parse_pivot_values()?;
        let _close = self.expect_kind(TokenKind::RParen, ")")?;
        let alias = self.parse_table_alias()?;
        let span = Span::new(start, self.last_end);
        Ok(TableFactor::Pivot {
            source: Box::new(source),
            on,
            values,
            aggregates,
            group_by: Vec::new(),
            alias,
            span,
        })
    }

    /// トップレベルの VALUES を SELECT 文として解析する。
    ///
    /// 選択リストをワイルドカードにした SELECT に変換し、ORDER BY や LIMIT と
    /// 集合演算を既存の SELECT の処理へ乗せる。
    fn parse_values_core(&mut self) -> Result<SelectStatement, ParseError> {
        let start = self.current_span().start();
        let rows = self.parse_values_rows()?;
        let span = Span::new(start, self.last_end);
        Ok(SelectStatement {
            distinct: false,
            distinct_on: Vec::new(),
            select_list: vec![SelectItem {
                expr: SelectExpr::Wildcard,
                alias: None,
                span,
            }],
            from: TableFactor::Values {
                rows,
                alias: None,
                columns: Vec::new(),
                span,
            },
            joins: Vec::new(),
            ctes: Vec::new(),
            set_operations: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_all: false,
            having: None,
            qualify: None,
            order_by: Vec::new(),
            order_by_all: None,
            limit: None,
            offset: None,
            span,
        })
    }

    /// VALUES の行を解析する。
    ///
    /// 呼び出し側は、先頭の VALUES がまだ残っている状態で呼ぶ。
    fn parse_values_rows(&mut self) -> Result<Vec<Vec<Expr>>, ParseError> {
        self.expect_keyword("VALUES")?;
        let mut rows = Vec::new();
        loop {
            self.expect_kind(TokenKind::LParen, "(")?;
            if self.at_kind(TokenKind::RParen) {
                return self.syntax(self.current_span(), "empty VALUES row");
            }
            let mut row = Vec::new();
            loop {
                row.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
            }
            self.expect_kind(TokenKind::RParen, ")")?;
            rows.push(row);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        Ok(rows)
    }

    /// VALUES のテーブル別名とカラム別名を解析する。
    fn parse_values_alias(&mut self) -> Result<(Option<Alias>, Vec<Ident>), ParseError> {
        let alias = if self.eat_keyword("AS").is_some() {
            Some(self.parse_alias_after_as()?)
        } else if self.at_table_name_token() && !self.at_bare_table_alias_blocker() {
            let ident = self.parse_ident_with(allow_table_name)?;
            Some(Alias {
                value: ident.value,
                span: ident.span,
            })
        } else {
            None
        };
        let mut columns = Vec::new();
        if self.at_kind(TokenKind::LParen) {
            self.advance();
            if self.at_kind(TokenKind::RParen) {
                return self.syntax(self.current_span(), "empty VALUES column alias list");
            }
            loop {
                columns.push(self.parse_ident_with(allow_column_name)?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
            }
            self.expect_kind(TokenKind::RParen, ")")?;
        }
        Ok((alias, columns))
    }

    /// WITH 句付きの SELECT 文を解析する。
    fn parse_with_statement(&mut self) -> Result<Statement, ParseError> {
        let start = self.expect_keyword("WITH")?;
        if self.at_keyword("RECURSIVE") {
            return self.unsupported_current("WITH RECURSIVE");
        }
        let mut ctes = Vec::new();
        loop {
            let name = self.parse_ident_with(allow_table_name)?;
            let cte_start = name.span.start();
            let mut columns = Vec::new();
            if self.eat_kind(TokenKind::LParen).is_some() {
                if self.at_kind(TokenKind::RParen) {
                    return self.syntax(self.current_span(), "empty CTE column list");
                }
                loop {
                    columns.push(self.parse_ident_with(allow_column_name)?);
                    if self.eat_kind(TokenKind::Comma).is_none() {
                        break;
                    }
                    if self.at_kind(TokenKind::RParen) {
                        break;
                    }
                }
                self.expect_kind(TokenKind::RParen, ")")?;
            }
            self.expect_keyword("AS")?;
            if self.at_keyword("MATERIALIZED")
                || (self.at_keyword("NOT") && self.next_keyword_is("MATERIALIZED"))
            {
                return self.unsupported_current("MATERIALIZED CTE");
            }
            self.expect_kind(TokenKind::LParen, "(")?;
            let select = self.parse_select_statement()?;
            let Statement::Select(select) = select;
            let close = self.expect_kind(TokenKind::RParen, ")")?;
            ctes.push(Cte {
                name,
                columns,
                select: Box::new(select),
                span: Span::new(cte_start, close.end()),
            });
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        let select = self.parse_select_statement()?;
        let Statement::Select(mut select) = select;
        select.ctes = ctes;
        select.span = Span::new(start.start(), self.last_end);
        Ok(Statement::Select(select))
    }

    /// UNION と EXCEPT の連鎖を解析する。
    ///
    /// INTERSECT より優先順位が低く、左から順に適用する。
    fn parse_union_except(&mut self) -> Result<SelectStatement, ParseError> {
        let mut left = self.parse_intersect()?;
        loop {
            let operator = if self.at_keyword("UNION") {
                self.advance();
                SetOperationKind::Union
            } else if self.at_keyword("EXCEPT") {
                self.advance();
                SetOperationKind::Except
            } else {
                break;
            };
            let all = self.parse_set_operation_all();
            let right = self.parse_intersect()?;
            let span = Span::new(left.span.start(), right.span.end());
            left.set_operations.push(SetOperation {
                operator,
                all,
                select: Box::new(right),
                span,
            });
            left.span = span;
        }
        Ok(left)
    }

    /// INTERSECT の連鎖を解析する。
    fn parse_intersect(&mut self) -> Result<SelectStatement, ParseError> {
        let mut left = self.parse_select_core()?;
        while self.at_keyword("INTERSECT") {
            self.advance();
            let all = self.parse_set_operation_all();
            let right = self.parse_select_core()?;
            let span = Span::new(left.span.start(), right.span.end());
            left.set_operations.push(SetOperation {
                operator: SetOperationKind::Intersect,
                all,
                select: Box::new(right),
                span,
            });
            left.span = span;
        }
        Ok(left)
    }

    /// 集合演算の ALL または DISTINCT を解析する。
    fn parse_set_operation_all(&mut self) -> bool {
        if self.eat_keyword("ALL").is_some() {
            true
        } else {
            // DISTINCT は既定
            self.eat_keyword("DISTINCT");
            false
        }
    }

    /// SELECT の本体を解析する。
    ///
    /// 集合演算と ORDER BY と LIMIT は含めない。
    fn parse_select_core(&mut self) -> Result<SelectStatement, ParseError> {
        if self.at_keyword("VALUES") {
            return self.parse_values_core();
        }
        let select_span = self.expect_keyword("SELECT")?;
        let start = select_span.start();
        let mut distinct = false;
        let mut distinct_on = Vec::new();
        if self.eat_keyword("ALL").is_some() {
            // ALL は既定
        } else if self.eat_keyword("DISTINCT").is_some() {
            if self.eat_keyword("ON").is_some() {
                // DISTINCT ON は指定した式だけで重複を判定する
                self.expect_kind(TokenKind::LParen, "(")?;
                if self.at_kind(TokenKind::RParen) {
                    return self.syntax(self.current_span(), "empty DISTINCT ON list");
                }
                loop {
                    distinct_on.push(self.parse_expr()?);
                    if self.eat_kind(TokenKind::Comma).is_none() {
                        break;
                    }
                    if self.at_kind(TokenKind::RParen) {
                        break;
                    }
                }
                self.expect_kind(TokenKind::RParen, ")")?;
            } else {
                distinct = true;
            }
        }
        let select_list = self.parse_select_list()?;
        let (from, joins) = if self.at_keyword("FROM") {
            self.advance();
            let from = self.parse_table_factor_with_pivot()?;
            let joins = self.parse_joins()?;
            (from, joins)
        } else {
            (
                TableFactor::SingleRow {
                    span: Span::new(start, self.last_end),
                },
                Vec::new(),
            )
        };
        let where_clause = if self.eat_keyword("WHERE").is_some() {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let (group_by, group_by_all) = if self.at_keyword("GROUP") {
            self.advance();
            self.expect_keyword("BY")?;
            if self.at_keyword("ALL") {
                self.advance();
                if self.at_kind(TokenKind::Comma) {
                    return self.syntax(
                        self.current_span(),
                        "GROUP BY ALL cannot be combined with other expressions",
                    );
                }
                (Vec::new(), true)
            } else {
                (self.parse_group_by_list()?, false)
            }
        } else {
            (Vec::new(), false)
        };
        let having = if self.eat_keyword("HAVING").is_some() {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let qualify = if self.eat_keyword("QUALIFY").is_some() {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if self.at_keyword("WINDOW") {
            return self.unsupported_current("WINDOW");
        }
        let span = Span::new(start, self.last_end);
        Ok(SelectStatement {
            distinct,
            distinct_on,
            select_list,
            from,
            joins,
            ctes: Vec::new(),
            set_operations: Vec::new(),
            where_clause,
            group_by,
            group_by_all,
            having,
            qualify,
            order_by: Vec::new(),
            order_by_all: None,
            limit: None,
            offset: None,
            span,
        })
    }

    /// 選択リストを解析する。
    fn parse_select_list(&mut self) -> Result<Vec<SelectItem>, ParseError> {
        let mut items = Vec::new();
        loop {
            if self.at_keyword("FROM") || self.at_end() {
                break;
            }
            items.push(self.parse_select_item()?);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        if items.is_empty() {
            if self.at_keyword("FROM") {
                return self.unsupported_current("empty select list");
            }
            return self.syntax(self.current_span(), "expected select item");
        }
        Ok(items)
    }

    /// 選択リストの要素を解析する。
    fn parse_select_item(&mut self) -> Result<SelectItem, ParseError> {
        if let Some(token) = self.current()
            && token.kind == TokenKind::Star
        {
            self.advance();
            return Ok(SelectItem {
                expr: SelectExpr::Wildcard,
                alias: None,
                span: token.span,
            });
        }
        if self.at_qualified_wildcard() {
            let qualifier = self.parse_ident_with(allow_column_name)?;
            self.expect_kind(TokenKind::Dot, ".")?;
            let star = self.expect_kind(TokenKind::Star, "*")?;
            let span = Span::new(qualifier.span.start(), star.end());
            return Ok(SelectItem {
                expr: SelectExpr::QualifiedWildcard(qualifier),
                alias: None,
                span,
            });
        }
        let expr = self.parse_expr()?;
        let alias = if self.eat_keyword("AS").is_some() {
            Some(self.parse_alias_after_as()?)
        } else if self.at_bare_alias_token() {
            let ident = self.parse_ident_with(allow_bare_alias)?;
            Some(Alias {
                value: ident.value,
                span: ident.span,
            })
        } else {
            None
        };
        let start = expr.span().start();
        let end = alias
            .as_ref()
            .map(|alias| alias.span.end())
            .unwrap_or(expr.span().end());
        Ok(SelectItem {
            expr: SelectExpr::Expr(expr),
            alias,
            span: Span::new(start, end),
        })
    }

    /// AS の後の別名を解析する。
    fn parse_alias_after_as(&mut self) -> Result<Alias, ParseError> {
        if let Some(token) = self.current()
            && token.kind == TokenKind::String
        {
            let value = self.parse_string_literal_value()?;
            return Ok(Alias {
                value,
                span: token.span,
            });
        }
        let ident = self.parse_ident_with(allow_table_name)?;
        Ok(Alias {
            value: ident.value,
            span: ident.span,
        })
    }

    /// FROM のテーブル参照を解析する。
    fn parse_table_factor(&mut self) -> Result<TableFactor, ParseError> {
        if self.at_kind(TokenKind::LParen) {
            let start = self.expect_kind(TokenKind::LParen, "(")?;
            if self.at_keyword("VALUES") {
                let rows = self.parse_values_rows()?;
                let _close = self.expect_kind(TokenKind::RParen, ")")?;
                let (alias, columns) = self.parse_values_alias()?;
                let span = Span::new(start.start(), self.last_end);
                return Ok(TableFactor::Values {
                    rows,
                    alias,
                    columns,
                    span,
                });
            }
            if !self.at_keyword("SELECT") {
                return self.unsupported_current("parenthesized table reference");
            }
            let select = self.parse_select_statement()?;
            let Statement::Select(select) = select;
            let _close = self.expect_kind(TokenKind::RParen, ")")?;
            let alias = self.parse_table_alias()?;
            let span = Span::new(start.start(), self.last_end);
            return Ok(TableFactor::Subquery {
                select: Box::new(select),
                alias,
                span,
            });
        }
        if self.at_word("UNNEST")
            && matches!(
                self.peek_n(1).map(|token| token.kind),
                Some(TokenKind::LParen)
            )
        {
            return self.parse_unnest_table_factor();
        }
        Ok(TableFactor::Table(self.parse_table_ref()?))
    }

    /// FROM の UNNEST を解析する。
    fn parse_unnest_table_factor(&mut self) -> Result<TableFactor, ParseError> {
        let name = self.parse_ident_with(allow_any_keyword)?;
        self.expect_kind(TokenKind::LParen, "(")?;
        let expression = self.parse_expr()?;
        self.expect_kind(TokenKind::RParen, ")")?;
        let mut alias = None;
        let mut columns = Vec::new();
        let mut with_ordinality = false;
        loop {
            if !with_ordinality && self.at_keyword("WITH") {
                self.advance();
                self.expect_keyword("ORDINALITY")?;
                with_ordinality = true;
                continue;
            }
            if alias.is_none()
                && (self.at_keyword("AS")
                    || (self.at_table_name_token() && !self.at_bare_table_alias_blocker()))
            {
                let parsed = self.parse_unnest_alias()?;
                alias = parsed.0;
                columns = parsed.1;
                continue;
            }
            break;
        }
        let span = Span::new(name.span.start(), self.last_end);
        Ok(TableFactor::Unnest {
            expression,
            alias,
            columns,
            with_ordinality,
            span,
        })
    }

    /// UNNEST のテーブル別名とカラム別名を解析する。
    fn parse_unnest_alias(&mut self) -> Result<(Option<Alias>, Vec<Ident>), ParseError> {
        let alias = if self.eat_keyword("AS").is_some() {
            Some(self.parse_alias_after_as()?)
        } else {
            let ident = self.parse_ident_with(allow_table_name)?;
            Some(Alias {
                value: ident.value,
                span: ident.span,
            })
        };
        let mut columns = Vec::new();
        if self.at_kind(TokenKind::LParen) {
            self.advance();
            if self.at_kind(TokenKind::RParen) {
                return self.syntax(self.current_span(), "empty UNNEST column alias list");
            }
            loop {
                columns.push(self.parse_ident_with(allow_column_name)?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
            }
            self.expect_kind(TokenKind::RParen, ")")?;
        }
        Ok((alias, columns))
    }

    /// FROM のテーブルを解析する。
    fn parse_table_ref(&mut self) -> Result<TableRef, ParseError> {
        let name = self.parse_ident_with(allow_table_name)?;
        if self.at_kind(TokenKind::Dot) {
            return self.unsupported(self.current_span(), "qualified table name");
        }
        let alias = self.parse_table_alias()?;
        let span = Span::new(name.span.start(), self.last_end);
        Ok(TableRef { name, alias, span })
    }

    /// FROM のテーブル参照の別名を解析する。
    fn parse_table_alias(&mut self) -> Result<Option<Alias>, ParseError> {
        let alias = if self.eat_keyword("AS").is_some() {
            Some(self.parse_alias_after_as()?)
        } else if self.at_table_name_token() && !self.at_bare_table_alias_blocker() {
            let ident = self.parse_ident_with(allow_table_name)?;
            Some(Alias {
                value: ident.value,
                span: ident.span,
            })
        } else {
            None
        };
        if self.at_kind(TokenKind::LParen) {
            return self.unsupported(self.current_span(), "table alias column list");
        }
        Ok(alias)
    }

    /// FROM の結合を解析する。
    ///
    /// カンマ区切りのテーブルは CROSS JOIN として扱う。`JOIN ... ON`、`USING`、
    /// `NATURAL JOIN` を受理する。`ASOF JOIN` など Ake の SQL が扱わない結合は未対応とする。
    fn parse_joins(&mut self) -> Result<Vec<Join>, ParseError> {
        let mut joins = Vec::new();
        loop {
            if self.at_kind(TokenKind::Comma) {
                let start = self.current_span().start();
                self.advance();
                let table = self.parse_table_factor_with_pivot()?;
                let span = Span::new(start, self.last_end);
                joins.push(Join {
                    kind: JoinKind::Cross,
                    table,
                    condition: None,
                    using: Vec::new(),
                    natural: false,
                    asof: false,
                    span,
                });
                continue;
            }
            let start = self.current_span().start();
            let Some((kind, natural, asof)) = self.parse_join_kind()? else {
                break;
            };
            let table = self.parse_table_factor_with_pivot()?;
            let mut condition = None;
            let mut using = Vec::new();
            if natural {
                if self.at_keyword("ON") || self.at_keyword("USING") {
                    return self.unsupported_current("NATURAL JOIN with ON or USING");
                }
            } else if kind == JoinKind::Cross {
                if self.at_keyword("ON") || self.at_keyword("USING") {
                    return self
                        .syntax(self.current_span(), "CROSS JOIN must not have ON or USING");
                }
            } else if self.eat_keyword("ON").is_some() {
                condition = Some(self.parse_expr()?);
            } else if self.at_keyword("USING") {
                self.advance();
                using = self.parse_using_columns()?;
            } else {
                return self.syntax(self.current_span(), "expected ON or USING");
            }
            let span = Span::new(start, self.last_end);
            joins.push(Join {
                kind,
                table,
                condition,
                using,
                natural,
                asof,
                span,
            });
        }
        if self.at_unsupported_table_ref_continuation() {
            return self.unsupported_current("table reference continuation");
        }
        Ok(joins)
    }

    /// JOIN の種類を解析する。結合でなければ何も消費せずに `None` を返す。
    fn parse_join_kind(&mut self) -> Result<Option<(JoinKind, bool, bool)>, ParseError> {
        let asof = if self.at_keyword("ASOF") {
            self.advance();
            true
        } else {
            false
        };
        let natural = if !asof && self.at_keyword("NATURAL") {
            self.advance();
            true
        } else {
            false
        };
        let kind = if self.at_keyword("JOIN") {
            self.advance();
            JoinKind::Inner
        } else if self.at_keyword("INNER") {
            self.advance();
            self.expect_keyword("JOIN")?;
            JoinKind::Inner
        } else if self.at_keyword("LEFT") {
            self.advance();
            let _ = self.eat_keyword("OUTER");
            self.expect_keyword("JOIN")?;
            JoinKind::Left
        } else if self.at_keyword("RIGHT") {
            self.advance();
            let _ = self.eat_keyword("OUTER");
            self.expect_keyword("JOIN")?;
            JoinKind::Right
        } else if self.at_keyword("FULL") {
            self.advance();
            let _ = self.eat_keyword("OUTER");
            self.expect_keyword("JOIN")?;
            JoinKind::Full
        } else if self.at_keyword("CROSS") {
            self.advance();
            self.expect_keyword("JOIN")?;
            if asof {
                return self.unsupported_current("ASOF CROSS JOIN");
            }
            JoinKind::Cross
        } else if natural {
            return self.syntax(self.current_span(), "expected JOIN after NATURAL");
        } else if asof {
            return self.syntax(self.current_span(), "expected JOIN after ASOF");
        } else {
            return Ok(None);
        };
        Ok(Some((kind, natural, asof)))
    }

    /// USING のカラムの並びを解析する。
    fn parse_using_columns(&mut self) -> Result<Vec<Ident>, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        if self.at_kind(TokenKind::RParen) {
            return self.syntax(self.current_span(), "empty USING list");
        }
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_ident_with(allow_column_name)?);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
            if self.at_kind(TokenKind::RParen) {
                break;
            }
        }
        self.expect_kind(TokenKind::RParen, ")")?;
        Ok(columns)
    }

    /// GROUP BY の式の並びを解析する。
    fn parse_group_by_list(&mut self) -> Result<Vec<Expr>, ParseError> {
        let mut expressions = Vec::new();
        loop {
            if self.at_clause_end() {
                break;
            }
            if self.at_keyword("ALL") {
                return self.syntax(
                    self.current_span(),
                    "GROUP BY ALL cannot be combined with other expressions",
                );
            }
            if self.at_any_keyword(&["CUBE", "ROLLUP"]) {
                return self.unsupported_current("grouping sets");
            }
            if self.at_keyword("GROUPING") && self.next_keyword_is("SETS") {
                return self.unsupported_current("grouping sets");
            }
            if self.at_empty_parens() {
                return self.unsupported_current("empty grouping item");
            }
            let expr = self.parse_expr()?;
            expressions.push(expr);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        if expressions.is_empty() {
            return self.syntax(self.current_span(), "expected GROUP BY expression");
        }
        Ok(expressions)
    }

    /// ORDER BY 節を解析する。
    ///
    /// `ORDER BY ALL` は修飾子だけを持ち、式の並びにはならない。式の並びと
    /// ORDER BY ALL は同時に指定できない。
    fn parse_order_by_clause(
        &mut self,
    ) -> Result<(Vec<OrderByExpr>, Option<OrderByAll>), ParseError> {
        if !self.at_keyword("ORDER") {
            return Ok((Vec::new(), None));
        }
        self.advance();
        self.expect_keyword("BY")?;
        if self.at_keyword("ALL") {
            let start = self.current_span();
            self.advance();
            let (descending, nulls_first) = self.parse_order_modifiers()?;
            if self.at_kind(TokenKind::Comma) {
                return self.syntax(
                    self.current_span(),
                    "ORDER BY ALL cannot be combined with other expressions",
                );
            }
            let span = Span::new(start.start(), self.last_end);
            return Ok((
                Vec::new(),
                Some(OrderByAll {
                    descending,
                    nulls_first,
                    span,
                }),
            ));
        }
        Ok((self.parse_order_by_list()?, None))
    }

    /// ORDER BY の ASC / DESC と NULLS の指定を解析する。
    fn parse_order_modifiers(&mut self) -> Result<(bool, Option<bool>), ParseError> {
        let mut descending = false;
        if self.at_word("ASC") || self.at_word("ASCENDING") {
            self.advance();
        } else if self.at_word("DESC") || self.at_word("DESCENDING") {
            self.advance();
            descending = true;
        }
        let mut nulls_first = None;
        if self.at_keyword("NULLS") {
            self.advance();
            if self.at_keyword("FIRST") {
                self.advance();
                nulls_first = Some(true);
            } else if self.at_keyword("LAST") {
                self.advance();
                nulls_first = Some(false);
            } else {
                return self.syntax(self.current_span(), "expected FIRST or LAST after NULLS");
            }
        }
        Ok((descending, nulls_first))
    }

    /// ORDER BY の式の並びを解析する。
    fn parse_order_by_list(&mut self) -> Result<Vec<OrderByExpr>, ParseError> {
        if self.at_keyword("ALL") {
            return self.syntax(
                self.current_span(),
                "ORDER BY ALL cannot be combined with other expressions",
            );
        }
        let mut items = Vec::new();
        loop {
            if self.at_clause_end() {
                break;
            }
            if self.at_keyword("ALL") {
                return self.syntax(
                    self.current_span(),
                    "ORDER BY ALL cannot be combined with other expressions",
                );
            }
            let expr = self.parse_expr()?;
            let (descending, nulls_first) = self.parse_order_modifiers()?;
            let span = Span::new(expr.span().start(), self.last_end);
            items.push(OrderByExpr {
                expr,
                descending,
                nulls_first,
                span,
            });
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        if items.is_empty() {
            return self.syntax(self.current_span(), "expected ORDER BY expression");
        }
        Ok(items)
    }

    /// LIMIT と OFFSET を解析する。
    fn parse_limit_offset(&mut self) -> Result<(Option<Expr>, Option<Expr>), ParseError> {
        let mut limit = None;
        let mut offset = None;
        loop {
            if self.at_keyword("LIMIT") {
                if limit.is_some() {
                    return self.syntax(self.current_span(), "duplicate LIMIT");
                }
                self.advance();
                if self.at_keyword("ALL") {
                    return self.unsupported_current("LIMIT ALL");
                }
                if self.at_keyword("BY") {
                    return self.unsupported_current("LIMIT BY");
                }
                let expr = self.parse_expr()?;
                if self.at_kind(TokenKind::Percent) || self.at_keyword("PERCENT") {
                    return self.unsupported_current("LIMIT percentage");
                }
                if self.at_keyword("BY") {
                    return self.unsupported_current("LIMIT BY");
                }
                if self.at_kind(TokenKind::Comma) {
                    return self.unsupported_current("LIMIT offset, count");
                }
                limit = Some(expr);
            } else if self.at_keyword("OFFSET") {
                if offset.is_some() {
                    return self.syntax(self.current_span(), "duplicate OFFSET");
                }
                self.advance();
                let expr = self.parse_expr()?;
                if self.at_keyword("ROW") || self.at_keyword("ROWS") {
                    self.advance();
                }
                offset = Some(expr);
            } else {
                break;
            }
        }
        Ok((limit, offset))
    }

    /// 文の後ろを確かめる。
    fn finish(&mut self) -> Result<(), ParseError> {
        let mut saw_semicolon = false;
        while self.eat_kind(TokenKind::Semicolon).is_some() {
            saw_semicolon = true;
        }
        if self.at_end() {
            return Ok(());
        }
        if self.at_any_keyword(&["FETCH", "WINDOW"]) {
            return self.unsupported_current("unsupported clause");
        }
        if saw_semicolon {
            return self.unsupported_current("multiple statements");
        }
        let span = self.current_span();
        let message = format!("unexpected token: {}", self.describe_current());
        self.syntax(span, message)
    }

    /// 式を解析する。
    fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        if self.depth >= MAX_EXPRESSION_DEPTH {
            return Err(ParseError::new(
                ParseErrorKind::RecursionLimit,
                self.current_span(),
                "expression is too deeply nested".to_string(),
            ));
        }
        self.depth += 1;
        let result = self.parse_or();
        self.depth -= 1;
        result
    }

    /// OR を解析する。
    fn parse_or(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_and()?;
        while self.at_keyword("OR") {
            self.advance();
            let right = self.parse_and()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// AND を解析する。
    fn parse_and(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_not()?;
        while self.at_keyword("AND") {
            self.advance();
            let right = self.parse_not()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// NOT を解析する。
    fn parse_not(&mut self) -> Result<Expr, ParseError> {
        let mut nots = Vec::new();
        while self.at_keyword("NOT") {
            if nots.len() >= MAX_PREFIX_OPERATORS {
                return Err(ParseError::new(
                    ParseErrorKind::RecursionLimit,
                    self.current_span(),
                    "too many NOT operators".to_string(),
                ));
            }
            if let Some(token) = self.advance() {
                nots.push(token.span);
            }
        }
        let mut expr = self.parse_is()?;
        while let Some(span) = nots.pop() {
            let end = expr.span().end();
            expr = Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
                span: Span::new(span.start(), end),
            };
        }
        Ok(expr)
    }

    /// IS を解析する。
    fn parse_is(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_comparison()?;
        if self.at_keyword("ISNULL") || self.at_keyword("NOTNULL") {
            return self.unsupported_current("ISNULL or NOTNULL");
        }
        if self.at_keyword("IS") {
            self.advance();
            let negated = self.eat_keyword("NOT").is_some();
            if self.at_keyword("NULL") {
                self.advance();
                let span = Span::new(expr.span().start(), self.last_end);
                expr = Expr::IsNull {
                    expr: Box::new(expr),
                    negated,
                    span,
                };
            } else if self.at_any_keyword(&["TRUE", "FALSE", "UNKNOWN"]) {
                return self.unsupported_current("IS TRUE, IS FALSE, or IS UNKNOWN");
            } else if self.at_keyword("DISTINCT") {
                self.advance();
                self.expect_keyword("FROM")?;
                // DuckDB と同じく、右辺は比較式として解析する。
                let right = self.parse_comparison()?;
                let span = Span::new(expr.span().start(), right.span().end());
                let op = if negated {
                    BinaryOp::IsNotDistinctFrom
                } else {
                    BinaryOp::IsDistinctFrom
                };
                expr = Expr::Binary {
                    op,
                    left: Box::new(expr),
                    right: Box::new(right),
                    span,
                };
            } else {
                return self.syntax(self.current_span(), "expected NULL after IS");
            }
        }
        Ok(expr)
    }

    /// 比較を解析する。
    fn parse_comparison(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_in_between()?;
        loop {
            let op = match self.current().map(|token| token.kind) {
                Some(TokenKind::Eq) => Some(BinaryOp::Eq),
                Some(TokenKind::NotEq) => Some(BinaryOp::NotEq),
                Some(TokenKind::Lt) => Some(BinaryOp::Lt),
                Some(TokenKind::Lte) => Some(BinaryOp::Lte),
                Some(TokenKind::Gt) => Some(BinaryOp::Gt),
                Some(TokenKind::Gte) => Some(BinaryOp::Gte),
                _ => None,
            };
            let Some(op) = op else {
                break;
            };
            self.advance();
            if self.at_keyword("NOT") {
                return self.unsupported_current("NOT after comparison operator");
            }
            let right = self.parse_in_between()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// IN と BETWEEN を解析する。
    fn parse_in_between(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_concat()?;
        loop {
            if self.at_keyword("IN") {
                self.advance();
                let start = expr.span().start();
                expr = self.parse_in_operand(expr, false, start)?;
            } else if self.at_keyword("NOT") && self.next_keyword_is("IN") {
                let not_span = self.advance().map(|token| token.span);
                self.advance();
                let start = not_span
                    .map(|span| span.start())
                    .unwrap_or(expr.span().start());
                expr = self.parse_in_operand(expr, true, start)?;
            } else {
                break;
            }
        }
        if self.at_keyword("BETWEEN") {
            if let Some((low, high, span)) = self.try_parse_between() {
                expr = Expr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: false,
                    span,
                };
            }
        } else if self.at_keyword("NOT") && self.next_keyword_is("BETWEEN") {
            let checkpoint = self.checkpoint();
            let not_span = self.advance().map(|token| token.span);
            if let Some((low, high, span)) = self.try_parse_between() {
                let start = not_span.map(|span| span.start()).unwrap_or(span.start());
                expr = Expr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: true,
                    span: Span::new(start, span.end()),
                };
            } else {
                self.restore(checkpoint);
            }
        }
        loop {
            if self.at_keyword("LIKE") || self.at_keyword("ILIKE") {
                let case_insensitive = self.at_keyword("ILIKE");
                self.advance();
                let pattern = self.parse_concat()?;
                if self.at_keyword("ESCAPE") {
                    return self.unsupported_current("LIKE ESCAPE");
                }
                let span = Span::new(expr.span().start(), pattern.span().end());
                expr = Expr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    negated: false,
                    case_insensitive,
                    span,
                };
                continue;
            }
            if self.at_keyword("NOT") && self.next_keyword_is_any(&["LIKE", "ILIKE"]) {
                let not_span = self.advance().map(|token| token.span);
                let case_insensitive = self.at_keyword("ILIKE");
                self.advance();
                let pattern = self.parse_concat()?;
                if self.at_keyword("ESCAPE") {
                    return self.unsupported_current("LIKE ESCAPE");
                }
                let start = not_span
                    .map(|span| span.start())
                    .unwrap_or(expr.span().start());
                let span = Span::new(start, pattern.span().end());
                expr = Expr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    negated: true,
                    case_insensitive,
                    span,
                };
                continue;
            }
            let (negated, case_insensitive) = match self.current().map(|token| token.kind) {
                Some(TokenKind::Tilde) => (false, false),
                Some(TokenKind::TildeStar) => (false, true),
                Some(TokenKind::NotTilde) => (true, false),
                Some(TokenKind::NotTildeStar) => (true, true),
                _ => break,
            };
            self.advance();
            let pattern = self.parse_concat()?;
            let span = Span::new(expr.span().start(), pattern.span().end());
            let mut arguments = Vec::new();
            arguments.push(expr);
            arguments.push(pattern);
            if case_insensitive {
                arguments.push(Expr::Literal {
                    literal: Literal::String(String::from("i")),
                    span,
                });
            }
            let matched = Expr::Function {
                function: ScalarFunction::RegexpMatches,
                arguments,
                span,
            };
            expr = if negated {
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(matched),
                    span,
                }
            } else {
                matched
            };
        }
        if self.at_any_keyword(&["GLOB", "SIMILAR", "REGEXP", "RLIKE"]) {
            return self.unsupported_current("pattern matching");
        }
        if self.at_keyword("NOT")
            && self.next_keyword_is_any(&["GLOB", "SIMILAR", "REGEXP", "RLIKE"])
        {
            return self.unsupported_current("pattern matching");
        }
        Ok(expr)
    }

    /// BETWEEN の本体を試す。
    ///
    /// `BETWEEN` はカラム名にも使える語なので、両端が読めない場合は位置を戻して
    /// 呼び出し側に任せる。DuckDB の PEG の順序付き選択に合わせる。
    fn try_parse_between(&mut self) -> Option<(Expr, Expr, Span)> {
        let checkpoint = self.checkpoint();
        let between_span = self.advance().map(|token| token.span)?;
        let low = match self.parse_concat() {
            Ok(expr) => expr,
            Err(_) => {
                self.restore(checkpoint);
                return None;
            }
        };
        if self.eat_keyword("AND").is_none() {
            self.restore(checkpoint);
            return None;
        }
        let high = match self.parse_concat() {
            Ok(expr) => expr,
            Err(_) => {
                self.restore(checkpoint);
                return None;
            }
        };
        Some((low, high, Span::new(between_span.start(), self.last_end)))
    }

    /// IN のリストを解析する。
    fn parse_in_list(&mut self, start: usize) -> Result<(Vec<Expr>, Span), ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        if self.at_kind(TokenKind::RParen) {
            return self.syntax(self.current_span(), "empty IN list");
        }
        let mut list = Vec::new();
        loop {
            if self.at_kind(TokenKind::RParen) {
                break;
            }
            list.push(self.parse_expr()?);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
        }
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        Ok((list, Span::new(start, end.end())))
    }

    /// IN の右側を解析する。
    fn parse_in_operand(
        &mut self,
        expr: Expr,
        negated: bool,
        start: usize,
    ) -> Result<Expr, ParseError> {
        if self.at_subquery_start() {
            let _open = self.expect_kind(TokenKind::LParen, "(")?;
            let select = self.parse_select_statement()?;
            let Statement::Select(select) = select;
            let close = self.expect_kind(TokenKind::RParen, ")")?;
            return Ok(Expr::InSubquery {
                expr: Box::new(expr),
                select: Box::new(select),
                negated,
                span: Span::new(start, close.end()),
            });
        }
        let (list, span) = self.parse_in_list(expr.span().start())?;
        Ok(Expr::InList {
            expr: Box::new(expr),
            list,
            negated,
            span: Span::new(start, span.end()),
        })
    }

    /// 現在の位置が `(SELECT ...)` の始まりかどうかを返す。
    fn at_subquery_start(&self) -> bool {
        self.at_kind(TokenKind::LParen) && self.next_keyword_is("SELECT")
    }

    /// 加減算を解析する。
    fn parse_additive(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_multiplicative()?;
        loop {
            let op = if self.at_kind(TokenKind::Plus) {
                Some(BinaryOp::Add)
            } else if self.at_kind(TokenKind::Minus) {
                Some(BinaryOp::Sub)
            } else {
                None
            };
            let Some(op) = op else {
                break;
            };
            self.advance();
            let right = self.parse_multiplicative()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// 文字列やバイト列の連結を解析する。
    fn parse_concat(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_arrow()?;
        while self.at_kind(TokenKind::PipePipe) {
            self.advance();
            let right = self.parse_arrow()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op: BinaryOp::Concat,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// JSON の抽出演算子を解析する。
    fn parse_arrow(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_additive()?;
        loop {
            let function = match self.current().map(|token| token.kind) {
                Some(TokenKind::Arrow) => ScalarFunction::JsonExtract,
                Some(TokenKind::ArrowText) => ScalarFunction::JsonExtractString,
                _ => break,
            };
            self.advance();
            let right = self.parse_additive()?;
            let span = Span::new(expr.span().start(), right.span().end());
            let arguments = vec![expr, right];
            expr = Expr::Function {
                function,
                arguments,
                span,
            };
        }
        Ok(expr)
    }

    /// 乗除算を解析する。
    fn parse_multiplicative(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_unary()?;
        loop {
            let op = match self.current().map(|token| token.kind) {
                Some(TokenKind::Star) => Some(BinaryOp::Mul),
                Some(TokenKind::Slash) => Some(BinaryOp::Div),
                Some(TokenKind::SlashSlash) => Some(BinaryOp::IntDiv),
                Some(TokenKind::Percent) => Some(BinaryOp::Mod),
                _ => None,
            };
            let Some(op) = op else {
                break;
            };
            if op == BinaryOp::Mod && !self.next_token_can_start_expression() {
                break;
            }
            self.advance();
            let right = self.parse_unary()?;
            let span = Span::new(expr.span().start(), right.span().end());
            expr = Expr::Binary {
                op,
                left: Box::new(expr),
                right: Box::new(right),
                span,
            };
        }
        Ok(expr)
    }

    /// 単項演算を解析する。
    fn parse_unary(&mut self) -> Result<Expr, ParseError> {
        let mut prefixes: Vec<(UnaryOp, Span)> = Vec::new();
        loop {
            let op = if self.at_kind(TokenKind::Plus) {
                Some(UnaryOp::Plus)
            } else if self.at_kind(TokenKind::Minus) {
                Some(UnaryOp::Neg)
            } else {
                None
            };
            let Some(op) = op else {
                break;
            };
            if prefixes.len() >= MAX_PREFIX_OPERATORS {
                return Err(ParseError::new(
                    ParseErrorKind::RecursionLimit,
                    self.current_span(),
                    "too many unary operators".to_string(),
                ));
            }
            let span = match self.advance() {
                Some(token) => token.span,
                None => break,
            };
            prefixes.push((op, span));
        }
        let mut expr = if let Some((_, sign_span)) = prefixes.last().copied()
            && let Some(token) = self.current()
            && is_number_kind(token.kind)
            && sign_span.end() == token.span.start()
        {
            // 符号と数値が隣り合っている場合は、符号付きリテラルとして読む
            let span = Span::new(sign_span.start(), token.span.end());
            let literal = self.parse_number_literal_span(span)?;
            self.advance();
            prefixes.pop();
            Expr::Literal { literal, span }
        } else {
            self.parse_primary()?
        };
        while let Some((op, span)) = prefixes.pop() {
            let end = expr.span().end();
            expr = Expr::Unary {
                op,
                expr: Box::new(expr),
                span: Span::new(span.start(), end),
            };
        }
        // `AT TIME ZONE` は後置演算子として、加減算や文字列連結より強く結合する。
        // 右側のタイムゾーン名は基本式だけを読み、`'Asia' || '/Tokyo'` のような
        // 連結は外側で行う。DuckDB も同じ構文解析をする。
        while self.at_time_zone_start() {
            self.advance();
            self.advance();
            self.advance();
            let zone = self.parse_primary()?;
            let span = Span::new(expr.span().start(), zone.span().end());
            expr = Expr::Function {
                function: ScalarFunction::DateComponent(DateComponent::Timezone),
                arguments: vec![zone, expr],
                span,
            };
        }
        Ok(expr)
    }

    /// 基本式を解析する。
    fn parse_primary(&mut self) -> Result<Expr, ParseError> {
        let token = match self.current() {
            Some(token) => token,
            None => return self.syntax(self.current_span(), "expected expression"),
        };
        match token.kind {
            TokenKind::Integer | TokenKind::Decimal | TokenKind::Float => {
                let literal = self.parse_number_literal_span(token.span)?;
                self.advance();
                Ok(Expr::Literal {
                    literal,
                    span: token.span,
                })
            }
            TokenKind::String => {
                let value = self.parse_string_literal_value()?;
                Ok(Expr::Literal {
                    literal: Literal::String(value),
                    span: token.span,
                })
            }
            TokenKind::LParen => self.parse_parenthesized(),
            TokenKind::LBracket => self.parse_list_literal(),
            TokenKind::Star => self.syntax(token.span, "unexpected `*`"),
            TokenKind::Identifier | TokenKind::QuotedIdentifier => {
                // DATE はキーワードではないため、引用符なしの識別子で直後が文字列の
                // ときだけ型リテラルとして扱う。カラム名としても使える。
                if token.kind == TokenKind::Identifier
                    && self.text(token.span).eq_ignore_ascii_case("DATE")
                    && matches!(
                        self.peek_n(1).map(|token| token.kind),
                        Some(TokenKind::String)
                    )
                {
                    return self.parse_date_literal();
                }
                // TIMESTAMPTZ はキーワードではないため、引用符なしの識別子で直後が文字列の
                // ときだけ型リテラルとして扱う。カラム名としても使える。
                if token.kind == TokenKind::Identifier
                    && self.text(token.span).eq_ignore_ascii_case("TIMESTAMPTZ")
                    && matches!(
                        self.peek_n(1).map(|token| token.kind),
                        Some(TokenKind::String)
                    )
                {
                    return self.parse_timestamp_literal(true);
                }
                if self.at_type_literal_start() {
                    return self.unsupported_current("type literal");
                }
                if self.at_function_call_start() {
                    return self.parse_function_call();
                }
                self.parse_column_reference()
            }
            TokenKind::Keyword(info) => {
                let text = self.text(token.span);
                if text.eq_ignore_ascii_case("NULL") {
                    self.advance();
                    return Ok(Expr::Literal {
                        literal: Literal::Null,
                        span: token.span,
                    });
                }
                if text.eq_ignore_ascii_case("TRUE") {
                    self.advance();
                    return Ok(Expr::Literal {
                        literal: Literal::Boolean(true),
                        span: token.span,
                    });
                }
                if text.eq_ignore_ascii_case("FALSE") {
                    self.advance();
                    return Ok(Expr::Literal {
                        literal: Literal::Boolean(false),
                        span: token.span,
                    });
                }
                if text.eq_ignore_ascii_case("EXISTS") {
                    return self.parse_exists();
                }
                if text.eq_ignore_ascii_case("CASE") {
                    return self.parse_case();
                }
                if text.eq_ignore_ascii_case("CAST") {
                    return self.parse_cast(false);
                }
                if text.eq_ignore_ascii_case("TRY_CAST") && self.at_function_call_start() {
                    return self.parse_cast(true);
                }
                if text.eq_ignore_ascii_case("DEFAULT") {
                    return self.unsupported(token.span, "DEFAULT expression");
                }
                if text.eq_ignore_ascii_case("ARRAY") {
                    return self.unsupported(token.span, "ARRAY expression");
                }
                if text.eq_ignore_ascii_case("LAMBDA") {
                    return self.unsupported(token.span, "LAMBDA expression");
                }
                if text.eq_ignore_ascii_case("INTERVAL")
                    && let Some(expr) = self.parse_interval_literal()?
                {
                    return Ok(expr);
                }
                // TIME はカラム名にも使えるキーワードなので、直後が文字列のときだけ
                // 型リテラルにする。DATE も将来キーワードになった場合に備えて扱う。
                if (text.eq_ignore_ascii_case("DATE") || text.eq_ignore_ascii_case("TIME"))
                    && matches!(
                        self.peek_n(1).map(|token| token.kind),
                        Some(TokenKind::String)
                    )
                {
                    if text.eq_ignore_ascii_case("DATE") {
                        return self.parse_date_literal();
                    }
                    return self.parse_time_literal();
                }
                // TIMESTAMP はカラム名にも使えるキーワードなので、直後が文字列か
                // WITH/WITHOUT TIME ZONE のときだけ型リテラルにする。
                if text.eq_ignore_ascii_case("TIMESTAMP") && self.at_timestamp_literal_start() {
                    return self.parse_timestamp_literal(false);
                }
                if self.at_type_literal_start() {
                    return self.unsupported_current("type literal");
                }
                if self.at_function_call_start() {
                    return self.parse_function_call();
                }
                if info.can_be_column_name() {
                    self.parse_column_reference()
                } else {
                    self.unsupported_current("expression")
                }
            }
            _ => self.syntax(token.span, "expected expression"),
        }
    }

    /// 括弧で囲まれた式を解析する。
    /// リストのリテラルを解析する。
    fn parse_list_literal(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect_kind(TokenKind::LBracket, "[")?;
        let mut elements = Vec::new();
        if !self.at_kind(TokenKind::RBracket) {
            loop {
                elements.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
                if self.at_kind(TokenKind::RBracket) {
                    return self.syntax(self.current_span(), "trailing comma in list");
                }
            }
        }
        let end = self.expect_kind(TokenKind::RBracket, "]")?;
        Ok(Expr::List {
            elements,
            span: Span::new(start.start(), end.end()),
        })
    }

    fn parse_parenthesized(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect_kind(TokenKind::LParen, "(")?;
        if self.at_kind(TokenKind::RParen) {
            return self.syntax(self.current_span(), "empty parentheses");
        }
        if self.at_keyword("SELECT") {
            let select = self.parse_select_statement()?;
            let Statement::Select(select) = select;
            let end = self.expect_kind(TokenKind::RParen, ")")?;
            return Ok(Expr::Subquery {
                select: Box::new(select),
                span: Span::new(start.start(), end.end()),
            });
        }
        let expr = self.parse_expr()?;
        if self.at_kind(TokenKind::Comma) {
            return self.unsupported_current("tuple");
        }
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::Parenthesized {
            expr: Box::new(expr),
            span: Span::new(start.start(), end.end()),
        })
    }

    /// EXISTS のサブクエリを解析する。
    fn parse_exists(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect_keyword("EXISTS")?;
        let _open = self.expect_kind(TokenKind::LParen, "(")?;
        if !self.at_keyword("SELECT") {
            return self.syntax(self.current_span(), "expected SELECT after EXISTS (");
        }
        let select = self.parse_select_statement()?;
        let Statement::Select(select) = select;
        let close = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::Exists {
            select: Box::new(select),
            span: Span::new(start.start(), close.end()),
        })
    }

    /// TIMESTAMP または TIMESTAMPTZ の型リテラルを解析する。
    ///
    /// `time_zone` が `false` のときは `TIMESTAMP` を読んだ直後で、`WITH TIME ZONE` と
    /// `WITHOUT TIME ZONE` が続くことがある。`true` のときは `TIMESTAMPTZ` を読んだ直後で、
    /// 修飾は受け付けない。どちらも直後に文字列リテラルが続くことを前提にする。
    fn parse_timestamp_literal(&mut self, time_zone: bool) -> Result<Expr, ParseError> {
        let start = self.current_span();
        // 型名そのものを消費する。
        self.advance();
        let mut with_time_zone = time_zone;
        if !time_zone && self.at_any_keyword(&["WITH", "WITHOUT"]) {
            let has_time_zone = self.eat_keyword("WITH").is_some();
            if !has_time_zone {
                self.expect_keyword("WITHOUT")?;
            }
            self.expect_keyword("TIME")?;
            self.expect_keyword("ZONE")?;
            with_time_zone = has_time_zone;
        }
        let text = self.parse_string_literal_value()?;
        let span = Span::new(start.start(), self.last_end);
        let parsed = if with_time_zone {
            crate::time::parse_timestamptz(&text)
        } else {
            crate::time::parse_timestamp(&text)
        };
        let micros = parsed
            .map_err(|error| ParseError::new(ParseErrorKind::Syntax, span, error.to_string()))?;
        let literal = if with_time_zone {
            Literal::Timestamptz(micros)
        } else {
            Literal::Timestamp(micros)
        };
        Ok(Expr::Literal { literal, span })
    }

    /// DATE の型リテラルを解析する。
    fn parse_date_literal(&mut self) -> Result<Expr, ParseError> {
        let start = self.current_span();
        self.advance();
        let text = self.parse_string_literal_value()?;
        let span = Span::new(start.start(), self.last_end);
        let days = crate::time::parse_date(&text)
            .map_err(|error| ParseError::new(ParseErrorKind::Syntax, span, error.to_string()))?;
        Ok(Expr::Literal {
            literal: Literal::Date(days),
            span,
        })
    }

    /// TIME の型リテラルを解析する。
    fn parse_time_literal(&mut self) -> Result<Expr, ParseError> {
        let start = self.current_span();
        self.advance();
        let text = self.parse_string_literal_value()?;
        let span = Span::new(start.start(), self.last_end);
        let micros = crate::time::parse_time(&text)
            .map_err(|error| ParseError::new(ParseErrorKind::Syntax, span, error.to_string()))?;
        Ok(Expr::Literal {
            literal: Literal::Time(micros),
            span,
        })
    }

    /// 現在のトークンが数値構文の INTERVAL の単位かどうかを返す。
    fn current_interval_unit(&self) -> Option<IntervalUnit> {
        let token = self.current()?;
        if !matches!(token.kind, TokenKind::Identifier | TokenKind::Keyword(_)) {
            return None;
        }
        IntervalUnit::from_numeric_name(self.text(token.span))
    }

    /// 数値構文の INTERVAL の単位を読む。
    fn parse_interval_unit(&mut self) -> Result<IntervalUnit, ParseError> {
        let Some(unit) = self.current_interval_unit() else {
            return self.syntax(self.current_span(), "expected interval unit");
        };
        self.advance();
        Ok(unit)
    }

    /// 数値構文の INTERVAL を表す関数呼び出しを作る。
    fn interval_number_expr(&self, start: Span, value: Expr, unit: IntervalUnit) -> Expr {
        Expr::Function {
            function: ScalarFunction::IntervalNumber(unit),
            arguments: vec![value],
            span: Span::new(start.start(), self.last_end),
        }
    }

    /// INTERVAL のリテラルを解析する。
    ///
    /// 直後が文字列、数値、または括弧で始まる場合は INTERVAL として読む。それ以外は
    /// `INTERVAL` という名前のカラム参照になりうるため `None` を返す。
    fn parse_interval_literal(&mut self) -> Result<Option<Expr>, ParseError> {
        let next_kind = match self.peek_n(1) {
            Some(token) => token.kind,
            None => return Ok(None),
        };
        if !matches!(
            next_kind,
            TokenKind::String
                | TokenKind::Integer
                | TokenKind::Decimal
                | TokenKind::Float
                | TokenKind::LParen
        ) {
            return Ok(None);
        }
        let start = self.current_span();
        self.advance();
        match next_kind {
            TokenKind::String => {
                let string_span = self.current_span();
                let text = self.parse_string_literal_value()?;
                if self.current_interval_unit().is_some() {
                    // `INTERVAL '1' DAY` は数値と単位の構文として扱う。
                    let unit = self.parse_interval_unit()?;
                    let value = Expr::Literal {
                        literal: Literal::String(text),
                        span: string_span,
                    };
                    Ok(Some(self.interval_number_expr(start, value, unit)))
                } else {
                    let interval = crate::interval::parse_interval(&text).map_err(|error| {
                        interval_parse_error(error, Span::new(start.start(), self.last_end))
                    })?;
                    Ok(Some(Expr::Literal {
                        literal: Literal::Interval(interval),
                        span: Span::new(start.start(), self.last_end),
                    }))
                }
            }
            TokenKind::Integer | TokenKind::Decimal | TokenKind::Float => {
                let Some(token) = self.current() else {
                    return self.syntax(start, "expected interval value");
                };
                let literal = self.parse_number_literal_span(token.span)?;
                let value = Expr::Literal {
                    literal,
                    span: token.span,
                };
                self.advance();
                let unit = self.parse_interval_unit()?;
                Ok(Some(self.interval_number_expr(start, value, unit)))
            }
            TokenKind::LParen => {
                let value = self.parse_parenthesized()?;
                let unit = self.parse_interval_unit()?;
                Ok(Some(self.interval_number_expr(start, value, unit)))
            }
            _ => Ok(None),
        }
    }

    /// CAST または TRY_CAST の式を解析する。
    fn parse_cast(&mut self, try_cast: bool) -> Result<Expr, ParseError> {
        let keyword = if try_cast { "TRY_CAST" } else { "CAST" };
        let start = self.expect_keyword(keyword)?;
        self.expect_kind(TokenKind::LParen, "(")?;
        let expr = self.parse_expr()?;
        self.expect_keyword("AS")?;
        let data_type = self.parse_cast_type()?;
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::Cast {
            expr: Box::new(expr),
            data_type,
            try_cast,
            span: Span::new(start.start(), end.end()),
        })
    }

    /// CASE の式を解析する。
    fn parse_case(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect_keyword("CASE")?;
        let operand = if self.at_keyword("WHEN") {
            None
        } else {
            Some(Box::new(self.parse_expr()?))
        };
        let mut branches = Vec::new();
        while self.at_keyword("WHEN") {
            self.advance();
            let condition = self.parse_expr()?;
            self.expect_keyword("THEN")?;
            let result = self.parse_expr()?;
            branches.push((condition, result));
        }
        if branches.is_empty() {
            return self.syntax(self.current_span(), "CASE requires at least one WHEN");
        }
        let else_expr = if self.at_keyword("ELSE") {
            self.advance();
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let end = self.expect_keyword("END")?;
        Ok(Expr::Case {
            operand,
            branches,
            else_expr,
            span: Span::new(start.start(), end.end()),
        })
    }

    /// CAST の変換先の型を解析する。
    fn parse_cast_type(&mut self) -> Result<Type, ParseError> {
        let name = self.parse_ident_with(allow_any_keyword)?;
        let data_type = if name.value.eq_ignore_ascii_case("BOOLEAN")
            || name.value.eq_ignore_ascii_case("BOOL")
        {
            Type::Boolean
        } else if name.value.eq_ignore_ascii_case("INT")
            || name.value.eq_ignore_ascii_case("INTEGER")
            || name.value.eq_ignore_ascii_case("INT32")
        {
            Type::Int32
        } else if name.value.eq_ignore_ascii_case("BIGINT")
            || name.value.eq_ignore_ascii_case("INT64")
        {
            Type::Int64
        } else if name.value.eq_ignore_ascii_case("HUGEINT")
            || name.value.eq_ignore_ascii_case("INT128")
        {
            Type::Int128
        } else if name.value.eq_ignore_ascii_case("FLOAT")
            || name.value.eq_ignore_ascii_case("REAL")
            || name.value.eq_ignore_ascii_case("FLOAT32")
        {
            Type::Float32
        } else if name.value.eq_ignore_ascii_case("DOUBLE")
            || name.value.eq_ignore_ascii_case("FLOAT64")
        {
            Type::Float64
        } else if name.value.eq_ignore_ascii_case("VARCHAR")
            || name.value.eq_ignore_ascii_case("TEXT")
            || name.value.eq_ignore_ascii_case("STRING")
        {
            Type::Varchar
        } else if name.value.eq_ignore_ascii_case("TIMESTAMP") {
            // TIMESTAMP [WITH|WITHOUT TIME ZONE] を受け付ける。精度指定は未対応。
            let with_time_zone = if self.eat_keyword("WITH").is_some() {
                self.expect_keyword("TIME")?;
                self.expect_keyword("ZONE")?;
                true
            } else if self.eat_keyword("WITHOUT").is_some() {
                self.expect_keyword("TIME")?;
                self.expect_keyword("ZONE")?;
                false
            } else {
                false
            };
            if with_time_zone {
                Type::Timestamptz
            } else {
                Type::Timestamp
            }
        } else if name.value.eq_ignore_ascii_case("TIMESTAMPTZ") {
            Type::Timestamptz
        } else if name.value.eq_ignore_ascii_case("DATE") {
            Type::Date
        } else if name.value.eq_ignore_ascii_case("TIME") {
            Type::Time
        } else if name.value.eq_ignore_ascii_case("INTERVAL") {
            Type::Interval
        } else {
            return self.unsupported(name.span, format!("cast type: {}", name.value));
        };
        if self.at_kind(TokenKind::LParen) {
            return self.unsupported(self.current_span(), "parameterized cast type");
        }
        if self.at_kind(TokenKind::LBracket) {
            self.advance();
            self.expect_kind(TokenKind::RBracket, "]")?;
            if self.at_kind(TokenKind::LBracket) {
                return self.unsupported(self.current_span(), "nested list type");
            }
            let element = ListElement::from_type(data_type).ok_or_else(|| {
                ParseError::new(
                    ParseErrorKind::Unsupported,
                    name.span,
                    format!("list element type: {data_type}"),
                )
            })?;
            return Ok(Type::List(element));
        }
        Ok(data_type)
    }

    /// 関数呼び出しを解析する。
    fn parse_function_call(&mut self) -> Result<Expr, ParseError> {
        let name = self.parse_ident_with(allow_any_keyword)?;
        if let Some(kind) = CurrentTimeKind::from_function_name(&name.value) {
            return self.parse_current_time_function(name, kind);
        }
        if name.value.eq_ignore_ascii_case("COALESCE") {
            return self.parse_coalesce(name);
        }
        if name.value.eq_ignore_ascii_case("EXTRACT") {
            return self.parse_extract(name);
        }
        if name.value.eq_ignore_ascii_case("LIST_VALUE") {
            return self.parse_list_value_function(name);
        }
        if let Some(function) = ScalarFunction::from_name(&name.value) {
            return self.parse_scalar_function_call(name, function);
        }
        let aggregate = AggregateFunction::from_name(&name.value);
        let window = WindowFunction::from_name(&name.value);
        if aggregate.is_none() && window.is_none() {
            return self.unsupported(name.span, format!("function: {}", name.value));
        }
        self.expect_kind(TokenKind::LParen, "(")?;
        let mut arguments = Vec::new();
        let mut star = false;
        let mut distinct = false;
        if self.at_kind(TokenKind::Star)
            && matches!(
                self.peek_n(1).map(|token| token.kind),
                Some(TokenKind::RParen)
            )
        {
            self.advance();
            self.advance();
            star = true;
        } else if self.at_kind(TokenKind::RParen) {
            self.advance();
        } else {
            if self.at_keyword("DISTINCT") {
                distinct = true;
                self.advance();
            } else if self.at_keyword("ALL") {
                self.advance();
            }
            loop {
                arguments.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
                if self.at_kind(TokenKind::RParen) {
                    break;
                }
            }
            if self.at_any_keyword(&["ORDER", "IGNORE", "RESPECT"]) {
                return self.unsupported_current("function modifier");
            }
            self.expect_kind(TokenKind::RParen, ")")?;
        }
        let mut filter = None;
        if self.at_keyword("FILTER") {
            if aggregate.is_none() {
                return self.unsupported_current("FILTER on a non-aggregate function");
            }
            self.advance();
            self.expect_kind(TokenKind::LParen, "(")?;
            self.expect_keyword("WHERE")?;
            let expr = self.parse_expr()?;
            self.expect_kind(TokenKind::RParen, ")")?;
            filter = Some(Box::new(expr));
        }
        if self.at_keyword("OVER") {
            if distinct {
                return self.unsupported_current("DISTINCT window function");
            }
            if filter.is_some() {
                return self.unsupported_current("window FILTER");
            }
            let function = match (window, aggregate) {
                (Some(function), _) => function,
                (None, Some(function)) => WindowFunction::Aggregate(function),
                (None, None) => {
                    return self.unsupported(name.span, format!("function: {}", name.value));
                }
            };
            let function = if star {
                if function == WindowFunction::Aggregate(AggregateFunction::Count) {
                    WindowFunction::CountStar
                } else {
                    return self.syntax(name.span, "only count(*) accepts *");
                }
            } else {
                function
            };
            self.validate_window_arguments(function, arguments.len(), star, name.span)?;
            self.advance();
            let WindowSpec {
                partition_by,
                order_by,
                frame,
            } = self.parse_window_spec()?;
            let span = Span::new(name.span.start(), self.last_end);
            return Ok(Expr::Window {
                function,
                arguments,
                partition_by,
                order_by,
                frame,
                span,
            });
        }
        if window.is_some() && aggregate.is_none() {
            return self.unsupported(
                name.span,
                format!("window function without OVER: {}", name.value),
            );
        }
        let function = match aggregate {
            Some(function) => function,
            None => return self.unsupported(name.span, format!("function: {}", name.value)),
        };
        let argument = if star {
            if function != AggregateFunction::Count {
                return self.syntax(name.span, "only count(*) accepts *");
            }
            AggregateArgument::Star
        } else {
            let expected = function.argument_count();
            if arguments.len() != expected {
                return self.syntax(
                    name.span,
                    format!("aggregate takes {} arguments: {}", expected, name.value),
                );
            }
            AggregateArgument::Exprs(arguments)
        };
        if self.at_keyword("WITHIN") {
            return self.unsupported_current("aggregate modifier");
        }
        if self.at_word("EXPORT_STATE") {
            return self.unsupported_current("aggregate export state");
        }
        let span = Span::new(name.span.start(), self.last_end);
        Ok(Expr::Aggregate {
            name,
            function,
            argument,
            distinct,
            filter,
            span,
        })
    }

    /// スカラー関数の呼び出しを解析する。
    fn parse_scalar_function_call(
        &mut self,
        name: Ident,
        function: ScalarFunction,
    ) -> Result<Expr, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        let mut arguments = Vec::new();
        if !self.at_kind(TokenKind::RParen) {
            if self.at_keyword("DISTINCT") || self.at_keyword("ALL") {
                return self.unsupported_current("scalar function modifier");
            }
            loop {
                arguments.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
                if self.at_kind(TokenKind::RParen) {
                    return self.syntax(self.current_span(), "expected expression after comma");
                }
            }
        }
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        if self.at_keyword("FILTER") {
            return self.unsupported_current("FILTER on a scalar function");
        }
        if self.at_keyword("OVER") {
            return self.unsupported_current("OVER on a scalar function");
        }
        let (minimum, maximum) = function.argument_count();
        if arguments.len() < minimum || arguments.len() > maximum {
            return self.syntax(
                name.span,
                format!("invalid arguments for function: {}", name.value),
            );
        }
        Ok(Expr::Function {
            function,
            arguments,
            span: Span::new(name.span.start(), end.end()),
        })
    }

    /// 現在時刻を返す関数を解析する。
    ///
    /// `now()` などの現在時刻関数は引数を持たない。DuckDB と同じく、関数の形で
    /// 使えるものだけをここで扱い、裸の識別子はカラム参照として束縛時に解決する。
    fn parse_current_time_function(
        &mut self,
        name: Ident,
        kind: CurrentTimeKind,
    ) -> Result<Expr, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        if !self.at_kind(TokenKind::RParen) {
            return self.syntax(
                self.current_span(),
                "current time function takes no arguments",
            );
        }
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        if self.at_keyword("FILTER") {
            return self.unsupported_current("FILTER on a current time function");
        }
        if self.at_keyword("OVER") {
            return self.unsupported_current("OVER on a current time function");
        }
        Ok(Expr::CurrentTime {
            kind,
            span: Span::new(name.span.start(), end.end()),
        })
    }

    /// COALESCE の式を解析する。
    /// `LIST_VALUE(...)` をリストのリテラルとして解析する。
    fn parse_list_value_function(&mut self, name: Ident) -> Result<Expr, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        let mut elements = Vec::new();
        if !self.at_kind(TokenKind::RParen) {
            loop {
                elements.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
            }
        }
        let close = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::List {
            elements,
            span: Span::new(name.span.start(), close.end()),
        })
    }

    fn parse_coalesce(&mut self, name: Ident) -> Result<Expr, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        if self.at_kind(TokenKind::RParen) {
            return self.syntax(
                self.current_span(),
                "COALESCE requires at least one argument",
            );
        }
        if self.at_keyword("DISTINCT") || self.at_keyword("ALL") {
            return self.unsupported_current("COALESCE modifier");
        }
        let mut arguments = Vec::new();
        loop {
            arguments.push(self.parse_expr()?);
            if self.eat_kind(TokenKind::Comma).is_none() {
                break;
            }
            if self.at_kind(TokenKind::RParen) {
                return self.syntax(self.current_span(), "expected expression after comma");
            }
        }
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::Coalesce {
            arguments,
            span: Span::new(name.span.start(), end.end()),
        })
    }

    /// EXTRACT(part FROM ts) の式を解析する。
    ///
    /// part は識別子または文字列リテラルで、結果は `date_part(part, ts)` と同じ式にする。
    /// 単位の検査は束縛と実行に任せる。
    fn parse_extract(&mut self, name: Ident) -> Result<Expr, ParseError> {
        self.expect_kind(TokenKind::LParen, "(")?;
        let part_span = self.current_span();
        let part = match self.current().map(|token| token.kind) {
            Some(TokenKind::String) => self.parse_string_literal_value()?,
            _ => self.parse_ident_with(allow_any_keyword)?.value,
        };
        self.expect_keyword("FROM")?;
        let timestamp = self.parse_expr()?;
        let end = self.expect_kind(TokenKind::RParen, ")")?;
        Ok(Expr::Function {
            function: ScalarFunction::DatePart,
            arguments: vec![
                Expr::Literal {
                    literal: Literal::String(part),
                    span: part_span,
                },
                timestamp,
            ],
            span: Span::new(name.span.start(), end.end()),
        })
    }

    /// ウィンドウ関数の引数の数を確かめる。
    fn validate_window_arguments(
        &self,
        function: WindowFunction,
        argument_count: usize,
        star: bool,
        span: Span,
    ) -> Result<(), ParseError> {
        let valid = match function {
            WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => {
                !star && argument_count == 0
            }
            WindowFunction::CountStar => star && argument_count == 0,
            WindowFunction::Aggregate(function) => {
                !star && argument_count == function.argument_count()
            }
            WindowFunction::Lag | WindowFunction::Lead => (1..=3).contains(&argument_count),
            WindowFunction::FirstValue | WindowFunction::LastValue => argument_count == 1,
        };
        if valid {
            Ok(())
        } else {
            Err(ParseError::new(
                ParseErrorKind::Syntax,
                span,
                format!("invalid arguments for window function: {}", function.name()),
            ))
        }
    }

    /// OVER の PARTITION BY と ORDER BY とフレームを解析する。
    fn parse_window_spec(&mut self) -> Result<WindowSpec, ParseError> {
        if !self.at_kind(TokenKind::LParen) {
            return self.unsupported_current("named window");
        }
        self.expect_kind(TokenKind::LParen, "(")?;
        let mut partition_by = Vec::new();
        if self.at_keyword("PARTITION") {
            self.advance();
            self.expect_keyword("BY")?;
            loop {
                partition_by.push(self.parse_expr()?);
                if self.eat_kind(TokenKind::Comma).is_none() {
                    break;
                }
            }
        }
        let mut order_by = Vec::new();
        if self.at_keyword("ORDER") {
            self.advance();
            self.expect_keyword("BY")?;
            if self.at_keyword("ALL") {
                return self.syntax(
                    self.current_span(),
                    "ORDER BY ALL is not allowed in a window expression",
                );
            }
            order_by = self.parse_order_by_list()?;
        }
        let frame = if self.at_any_keyword(&["ROWS", "RANGE", "GROUPS"]) {
            Some(self.parse_window_frame()?)
        } else {
            None
        };
        if self.at_keyword("EXCLUDE") {
            return self.unsupported_current("window frame exclusion");
        }
        self.expect_kind(TokenKind::RParen, ")")?;
        Ok(WindowSpec {
            partition_by,
            order_by,
            frame,
        })
    }

    /// ウィンドウのフレームを解析する。
    fn parse_window_frame(&mut self) -> Result<WindowFrame, ParseError> {
        let units = if self.at_keyword("ROWS") {
            WindowFrameUnits::Rows
        } else if self.at_keyword("RANGE") {
            WindowFrameUnits::Range
        } else {
            WindowFrameUnits::Groups
        };
        self.advance();
        let (start, end) = if self.at_keyword("BETWEEN") {
            self.advance();
            let start = self.parse_window_frame_bound()?;
            self.expect_keyword("AND")?;
            let end = self.parse_window_frame_bound()?;
            (start, end)
        } else {
            (
                self.parse_window_frame_bound()?,
                WindowFrameBound::CurrentRow,
            )
        };
        validate_window_frame_bounds(start, end, self.current_span())?;
        Ok(WindowFrame { units, start, end })
    }

    /// ウィンドウのフレームの端を解析する。
    fn parse_window_frame_bound(&mut self) -> Result<WindowFrameBound, ParseError> {
        if self.at_keyword("UNBOUNDED") {
            self.advance();
            if self.eat_keyword("PRECEDING").is_some() {
                return Ok(WindowFrameBound::UnboundedPreceding);
            }
            if self.eat_keyword("FOLLOWING").is_some() {
                return Ok(WindowFrameBound::UnboundedFollowing);
            }
            return self.syntax(
                self.current_span(),
                "expected PRECEDING or FOLLOWING after UNBOUNDED",
            );
        }
        if self.at_keyword("CURRENT") {
            self.advance();
            self.expect_keyword("ROW")?;
            return Ok(WindowFrameBound::CurrentRow);
        }
        let Some(token) = self.current() else {
            return self.syntax(self.current_span(), "expected window frame bound");
        };
        if token.kind != TokenKind::Integer {
            return self.syntax(
                token.span,
                "window frame bound must be an integer, UNBOUNDED, or CURRENT ROW",
            );
        }
        let span = token.span;
        let literal = self.parse_number_literal_span(span)?;
        let Literal::Integer { value, .. } = literal else {
            return self.syntax(span, "window frame offset must be an integer");
        };
        self.advance();
        let offset = u64::try_from(value).map_err(|_| {
            ParseError::new(
                ParseErrorKind::Syntax,
                span,
                "window frame offset must be a non-negative integer".to_string(),
            )
        })?;
        if self.eat_keyword("PRECEDING").is_some() {
            Ok(WindowFrameBound::Preceding(offset))
        } else if self.eat_keyword("FOLLOWING").is_some() {
            Ok(WindowFrameBound::Following(offset))
        } else {
            self.syntax(
                self.current_span(),
                "expected PRECEDING or FOLLOWING after window frame offset",
            )
        }
    }

    /// カラム参照を解析する。
    fn parse_column_reference(&mut self) -> Result<Expr, ParseError> {
        let first = self.parse_ident_with(allow_column_name)?;
        if self.at_kind(TokenKind::Dot) {
            self.advance();
            if self.at_kind(TokenKind::Star) {
                return self.syntax(self.current_span(), "unexpected `*` in expression");
            }
            let name = self.parse_ident_with(allow_column_name)?;
            if self.at_kind(TokenKind::Dot) {
                return self.unsupported(self.current_span(), "nested column reference");
            }
            if self.at_kind(TokenKind::LParen) {
                return self.unsupported(self.current_span(), "method call");
            }
            let span = Span::new(first.span.start(), name.span.end());
            Ok(Expr::Column {
                qualifier: Some(first),
                name,
                span,
            })
        } else {
            let span = first.span;
            Ok(Expr::Column {
                qualifier: None,
                name: first,
                span,
            })
        }
    }
}

/// ウィンドウのフレームの始まりと終わりが正しい順序かどうかを確かめる。
fn validate_window_frame_bounds(
    start: WindowFrameBound,
    end: WindowFrameBound,
    span: Span,
) -> Result<(), ParseError> {
    let invalid = || {
        ParseError::new(
            ParseErrorKind::Syntax,
            span,
            "invalid window frame bounds".to_string(),
        )
    };
    if matches!(start, WindowFrameBound::UnboundedFollowing)
        || matches!(end, WindowFrameBound::UnboundedPreceding)
    {
        return Err(invalid());
    }
    let rank = |bound: WindowFrameBound| match bound {
        WindowFrameBound::UnboundedPreceding => 0,
        WindowFrameBound::Preceding(_) => 1,
        WindowFrameBound::CurrentRow => 2,
        WindowFrameBound::Following(_) => 3,
        WindowFrameBound::UnboundedFollowing => 4,
    };
    let start_rank = rank(start);
    let end_rank = rank(end);
    if start_rank > end_rank {
        return Err(invalid());
    }
    if start_rank == end_rank {
        match (start, end) {
            (WindowFrameBound::Preceding(a), WindowFrameBound::Preceding(b)) if a < b => {
                return Err(invalid());
            }
            (WindowFrameBound::Following(a), WindowFrameBound::Following(b)) if a > b => {
                return Err(invalid());
            }
            _ => {}
        }
    }
    Ok(())
}

/// 数値リテラルの種類かどうかを返す。
fn is_number_kind(kind: TokenKind) -> bool {
    matches!(
        kind,
        TokenKind::Integer | TokenKind::Decimal | TokenKind::Float
    )
}

/// 引用符付きの識別子のエスケープを戻す。
fn unescape_quoted_identifier(text: &str) -> String {
    let inner = text
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(text);
    let mut value = String::new();
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '"' {
            if chars.clone().next() == Some('"') {
                chars.next();
            }
            value.push('"');
        } else {
            value.push(ch);
        }
    }
    value
}

/// 文字列リテラルのエスケープを戻す。
fn unescape_string_literal(text: &str) -> String {
    let inner = text
        .strip_prefix('\'')
        .and_then(|text| text.strip_suffix('\''))
        .unwrap_or(text);
    let mut value = String::new();
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.clone().next() == Some('\'') {
                chars.next();
            }
            value.push('\'');
        } else {
            value.push(ch);
        }
    }
    value
}

/// カラム名としてキーワードを許す。
fn allow_column_name(info: KeywordInfo) -> bool {
    info.can_be_column_name()
}

/// テーブル名としてキーワードを許す。
fn allow_table_name(info: KeywordInfo) -> bool {
    info.can_be_table_name()
}

/// AS なしの別名としてキーワードを許す。
fn allow_bare_alias(info: KeywordInfo) -> bool {
    info.can_be_bare_alias()
}

/// 関数名として任意のキーワードを許す。
fn allow_any_keyword(_info: KeywordInfo) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::{ParseErrorKind, parse};
    use crate::aggregate::AggregateFunction;
    use crate::ast::{
        AggregateArgument, Expr, JoinKind, SelectExpr, SetOperationKind, Statement,
        WindowFrameBound, WindowFrameUnits, WindowFunction,
    };
    use crate::function::ScalarFunction;
    use crate::literal::Literal;
    use crate::operator::{BinaryOp, UnaryOp};
    use crate::types::Type;

    fn select(source: &str) -> crate::ast::SelectStatement {
        match parse(source).expect("解析できる") {
            Statement::Select(statement) => statement,
        }
    }

    fn error_kind(source: &str) -> ParseErrorKind {
        parse(source).expect_err("解析できない").kind
    }

    #[test]
    fn parses_a_full_select() {
        // すべての節を持つ SELECT 文を解析する
        let statement = select(
            "SELECT DISTINCT kind, count(*) AS n FROM rtc_stats WHERE value > 1 GROUP BY kind HAVING count(*) > 1 ORDER BY n DESC LIMIT 10 OFFSET 5",
        );
        assert!(statement.distinct, "DISTINCT が付く");
        assert_eq!(statement.select_list.len(), 2, "選択リストは 2 列");
        let crate::ast::TableFactor::Table(table) = &statement.from else {
            panic!("テーブル参照である");
        };
        assert_eq!(table.name.value, "rtc_stats", "テーブル名");
        assert!(statement.where_clause.is_some(), "WHERE がある");
        assert_eq!(statement.group_by.len(), 1, "GROUP BY は 1 列");
        assert!(statement.having.is_some(), "HAVING がある");
        assert_eq!(statement.order_by.len(), 1, "ORDER BY は 1 列");
        assert!(statement.order_by[0].descending, "ORDER BY は降順");
        assert!(statement.limit.is_some(), "LIMIT がある");
        assert!(statement.offset.is_some(), "OFFSET がある");
    }

    #[test]
    fn parses_star_and_qualified_star() {
        // * と t.* を解析する
        let statement = select("SELECT * FROM t");
        assert_eq!(statement.select_list.len(), 1, "1 列");
        assert_eq!(
            statement.select_list[0].expr,
            SelectExpr::Wildcard,
            "* を選択する"
        );
        let statement = select("SELECT t.* FROM t");
        assert!(
            matches!(&statement.select_list[0].expr, SelectExpr::QualifiedWildcard(ident) if ident.value == "t"),
            "t.* を選択する"
        );
    }

    #[test]
    fn parses_all_and_distinct() {
        // SELECT ALL と SELECT DISTINCT を解析する
        let statement = select("SELECT ALL a FROM t");
        assert!(!statement.distinct, "ALL は DISTINCT ではない");
        assert!(
            statement.distinct_on.is_empty(),
            "ALL は DISTINCT ON ではない"
        );
        let statement = select("SELECT DISTINCT a FROM t");
        assert!(statement.distinct, "DISTINCT が付く");
        assert!(
            statement.distinct_on.is_empty(),
            "DISTINCT は DISTINCT ON ではない"
        );
    }

    #[test]
    fn parses_distinct_on() {
        // DISTINCT ON の式の並びを解析する
        let statement = select("SELECT DISTINCT ON (a, b + 1) a, b FROM t ORDER BY a");
        assert!(
            !statement.distinct,
            "DISTINCT ON は通常の DISTINCT ではない"
        );
        assert_eq!(statement.distinct_on.len(), 2, "DISTINCT ON は 2 式");
        assert!(
            matches!(&statement.distinct_on[0], Expr::Column { name, .. } if name.value == "a"),
            "1 つ目はカラム参照"
        );
        assert!(
            matches!(&statement.distinct_on[1], Expr::Binary { .. }),
            "2 つ目は式"
        );
        assert_eq!(statement.order_by.len(), 1, "ORDER BY がある");
        assert_eq!(
            error_kind("SELECT DISTINCT ON () a FROM t"),
            ParseErrorKind::Syntax,
            "空の DISTINCT ON は構文エラー"
        );
    }

    #[test]
    fn parses_qualify_before_order_by() {
        // QUALIFY は HAVING の後、ORDER BY の前に書く
        let statement = select(
            "SELECT a FROM t HAVING count(*) > 1 QUALIFY row_number() OVER () = 1 ORDER BY a LIMIT 2",
        );
        assert!(statement.having.is_some(), "HAVING がある");
        assert!(statement.qualify.is_some(), "QUALIFY がある");
        assert_eq!(statement.order_by.len(), 1, "ORDER BY がある");
        assert!(statement.limit.is_some(), "LIMIT がある");
        assert_eq!(
            error_kind("SELECT a FROM t ORDER BY a QUALIFY a = 1"),
            ParseErrorKind::Syntax,
            "ORDER BY の後の QUALIFY は構文エラー"
        );
    }

    #[test]
    fn parses_group_by_all() {
        // GROUP BY ALL は式を持たない
        let statement = select("SELECT a, count(*) FROM t GROUP BY ALL");
        assert!(statement.group_by_all, "GROUP BY ALL である");
        assert!(statement.group_by.is_empty(), "GROUP BY の式は空である");
        let statement = select("SELECT a FROM t GROUP BY a");
        assert!(!statement.group_by_all, "通常の GROUP BY である");
    }

    #[test]
    fn parses_order_by_all_with_modifiers() {
        // ORDER BY ALL は式の並びを持たず、方向と NULLS の指定だけを持つ
        let statement = select("SELECT a, b FROM t ORDER BY ALL DESC NULLS FIRST");
        assert!(statement.order_by.is_empty(), "ORDER BY の式は空である");
        let Some(order_by_all) = statement.order_by_all else {
            panic!("ORDER BY ALL がある");
        };
        assert!(order_by_all.descending, "DESC が指定されている");
        assert_eq!(
            order_by_all.nulls_first,
            Some(true),
            "NULLS FIRST が指定されている"
        );
    }

    #[test]
    fn parses_unpivot_statement_into_select() {
        // 簡易 UNPIVOT 文は UNPIVOT のテーブル参照を持つ SELECT 文になる
        let statement =
            select("UNPIVOT sales ON jan, feb INTO NAME month VALUE amount ORDER BY month LIMIT 5");
        assert_eq!(statement.select_list.len(), 1, "選択リストは 1 要素");
        assert!(
            matches!(statement.select_list[0].expr, SelectExpr::Wildcard),
            "選択リストはワイルドカード"
        );
        assert_eq!(statement.order_by.len(), 1, "ORDER BY がある");
        assert!(statement.limit.is_some(), "LIMIT がある");
        let crate::ast::TableFactor::Unpivot {
            source,
            on,
            name_column,
            value_column,
            ..
        } = &statement.from
        else {
            panic!("UNPIVOT のテーブル参照である");
        };
        match source.as_ref() {
            crate::ast::TableFactor::Table(table) => {
                assert_eq!(table.name.value, "sales", "元のテーブル名");
            }
            other => panic!("テーブル参照ではない: {other:?}"),
        }
        assert_eq!(on.len(), 2, "ON のカラムは 2 つ");
        assert_eq!(on[0].value, "jan", "1 つ目の ON カラム");
        assert_eq!(on[1].value, "feb", "2 つ目の ON カラム");
        assert_eq!(name_column.value, "month", "NAME カラムの名前");
        assert_eq!(value_column.value, "amount", "VALUE カラムの名前");
    }

    #[test]
    fn rejects_invalid_all_and_unpivot_forms() {
        // ALL を他の式と併用する場合と、UNPIVOT の形が壊れている場合は構文エラー
        for source in [
            "SELECT a FROM t GROUP BY ALL, a",
            "SELECT a FROM t GROUP BY a, ALL",
            "SELECT a FROM t ORDER BY ALL, a",
            "SELECT a FROM t ORDER BY a, ALL",
            "SELECT row_number() OVER (ORDER BY ALL) FROM t",
            "UNPIVOT t ON a, INTO NAME n VALUE v",
            "UNPIVOT t ON a INTO NAME n",
            "UNPIVOT t ON a INTO NAME n VALUE v ORDER BY ALL, a",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正な ALL または UNPIVOT を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_trailing_commas() {
        // 末尾のカンマを許す
        let statement = select("SELECT a, FROM t");
        assert_eq!(
            statement.select_list.len(),
            1,
            "末尾のカンマの後は要素がない"
        );
        let statement = select("SELECT a FROM t GROUP BY a, HAVING count(*) > 0");
        assert_eq!(statement.group_by.len(), 1, "GROUP BY の末尾のカンマ");
        let statement = select("SELECT a FROM t ORDER BY a, LIMIT 1");
        assert_eq!(statement.order_by.len(), 1, "ORDER BY の末尾のカンマ");
        let statement = select("SELECT a FROM t WHERE a IN (1, 2,)");
        assert!(statement.where_clause.is_some(), "IN の末尾のカンマ");
    }

    #[test]
    fn parses_order_by_modifiers() {
        // ORDER BY の ASC、DESC、NULLS を解析する
        let statement = select("SELECT a FROM t ORDER BY a ASCENDING NULLS FIRST");
        assert!(!statement.order_by[0].descending, "ASCENDING は昇順");
        assert_eq!(statement.order_by[0].nulls_first, Some(true), "NULLS FIRST");
        let statement = select("SELECT a FROM t ORDER BY a DESCENDING NULLS LAST");
        assert!(statement.order_by[0].descending, "DESCENDING は降順");
        assert_eq!(statement.order_by[0].nulls_first, Some(false), "NULLS LAST");
    }

    #[test]
    fn parses_limit_and_offset_in_either_order() {
        // LIMIT と OFFSET の順序を問わない
        let statement = select("SELECT a FROM t LIMIT 10 OFFSET 5");
        assert!(statement.limit.is_some(), "LIMIT がある");
        assert!(statement.offset.is_some(), "OFFSET がある");
        let statement = select("SELECT a FROM t OFFSET 5 ROWS LIMIT 10");
        assert!(statement.limit.is_some(), "LIMIT がある");
        assert!(statement.offset.is_some(), "OFFSET がある");
    }

    #[test]
    fn parses_signed_integer_literals() {
        // 符号付きの整数リテラルは最小の整数型になる
        let statement = select("SELECT -9223372036854775808 FROM t");
        match &statement.select_list[0].expr {
            SelectExpr::Expr(Expr::Literal {
                literal: Literal::Integer { value, natural },
                ..
            }) => {
                assert_eq!(*value, i64::MIN as i128, "BIGINT の最小値");
                assert_eq!(*natural, crate::types::Type::Int64, "BIGINT になる");
            }
            other => panic!("整数リテラルではない: {other:?}"),
        }
    }

    #[test]
    fn parses_expression_precedence() {
        // 式の優先順位を確かめる
        let statement = select("SELECT a FROM t WHERE NOT a = 1 AND b = 2 OR c = 3");
        let Some(Expr::Binary {
            op: BinaryOp::Or,
            left,
            ..
        }) = &statement.where_clause
        else {
            panic!("OR が根になる");
        };
        let Expr::Binary {
            op: BinaryOp::And,
            left,
            ..
        } = left.as_ref()
        else {
            panic!("AND が左に来る");
        };
        assert!(
            matches!(
                left.as_ref(),
                Expr::Unary {
                    op: UnaryOp::Not,
                    ..
                }
            ),
            "NOT が比較より外側になる"
        );
    }

    #[test]
    fn parses_concat_arrow_and_regex_operators() {
        // 連結は加算より弱く、比較より強い
        let statement = select("SELECT 'a' || 1 + 2 FROM t");
        let SelectExpr::Expr(Expr::Binary {
            op, left, right, ..
        }) = &statement.select_list[0].expr
        else {
            panic!("連結が根になる: {:?}", statement.select_list[0].expr);
        };
        assert_eq!(*op, BinaryOp::Concat, "連結の演算子");
        assert!(
            matches!(left.as_ref(), Expr::Literal { .. }),
            "左はリテラル"
        );
        assert!(
            matches!(
                right.as_ref(),
                Expr::Binary {
                    op: BinaryOp::Add,
                    ..
                }
            ),
            "右は加算になる"
        );

        // 矢印は加算より弱く、連結より強い
        let statement = select("SELECT a || b -> 'x' FROM t");
        let SelectExpr::Expr(Expr::Binary { op, right, .. }) = &statement.select_list[0].expr
        else {
            panic!("連結が根になる");
        };
        assert_eq!(*op, BinaryOp::Concat, "連結の演算子");
        assert!(
            matches!(
                right.as_ref(),
                Expr::Function {
                    function: ScalarFunction::JsonExtract,
                    ..
                }
            ),
            "右は JSON の矢印になる"
        );
        let statement = select("SELECT a ->> 'x' + 1 FROM t");
        let SelectExpr::Expr(Expr::Function {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("矢印が根になる");
        };
        assert_eq!(*function, ScalarFunction::JsonExtractString, "矢印の関数");
        assert!(
            matches!(
                &arguments[1],
                Expr::Binary {
                    op: BinaryOp::Add,
                    ..
                }
            ),
            "右オペランドが加算になる"
        );

        // 正規表現演算子は比較より強く、関数に下ろす
        let statement = select("SELECT a ~ 'x' = true FROM t");
        let SelectExpr::Expr(Expr::Binary { op, left, .. }) = &statement.select_list[0].expr else {
            panic!("比較が根になる");
        };
        assert_eq!(*op, BinaryOp::Eq, "比較の演算子");
        assert!(
            matches!(
                left.as_ref(),
                Expr::Function {
                    function: ScalarFunction::RegexpMatches,
                    ..
                }
            ),
            "左は regexp_matches になる"
        );
        let statement = select("SELECT a ~* 'x' FROM t");
        let SelectExpr::Expr(Expr::Function {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("関数が根になる");
        };
        assert_eq!(*function, ScalarFunction::RegexpMatches, "関数");
        assert_eq!(arguments.len(), 3, "大文字小文字のオプションが増える");
        let statement = select("SELECT a !~ 'x' FROM t");
        let SelectExpr::Expr(expr) = &statement.select_list[0].expr else {
            panic!("式がある");
        };
        assert!(
            matches!(
                expr,
                Expr::Unary {
                    op: UnaryOp::Not,
                    ..
                }
            ),
            "!~ は NOT になる"
        );
    }

    #[test]
    fn between_keeps_and_outside_the_bounds() {
        // BETWEEN の AND は外側の AND と区別する
        let statement = select("SELECT a FROM t WHERE a BETWEEN b AND c AND d");
        let Some(Expr::Binary {
            op: BinaryOp::And,
            left,
            ..
        }) = &statement.where_clause
        else {
            panic!("外側の AND がある");
        };
        assert!(
            matches!(left.as_ref(), Expr::Between { .. }),
            "左が BETWEEN"
        );
    }

    #[test]
    fn between_can_be_a_bare_alias() {
        // BETWEEN はカラム名にも使えるので、別名として解釈できる
        let statement = select("SELECT a between FROM t");
        assert_eq!(statement.select_list.len(), 1, "1 列");
        assert_eq!(
            statement.select_list[0]
                .alias
                .as_ref()
                .map(|alias| alias.value.as_str()),
            Some("between"),
            "between が別名になる"
        );
    }

    #[test]
    fn parses_aggregates() {
        // 集計関数を解析する
        let statement =
            select("SELECT count(*), count(a), sum(a), min(a), max(a), avg(a), mean(a) FROM t");
        assert_eq!(statement.select_list.len(), 7, "7 列");
        let functions = [
            AggregateFunction::Count,
            AggregateFunction::Count,
            AggregateFunction::Sum,
            AggregateFunction::Min,
            AggregateFunction::Max,
            AggregateFunction::Avg,
            AggregateFunction::Avg,
        ];
        for (item, expected) in statement.select_list.iter().zip(functions) {
            let SelectExpr::Expr(Expr::Aggregate { function, .. }) = &item.expr else {
                panic!("集計ではない: {:?}", item.expr);
            };
            assert_eq!(*function, expected, "集計関数が一致する");
        }
    }

    #[test]
    fn parses_multi_argument_aggregates_and_aliases() {
        // 2 引数の集計と別名を解析する
        let statement = select(
            "SELECT arg_max(kind, value), arg_min(kind, value), argmax(kind, value), max_by(kind, value), argmin(kind, value), min_by(kind, value) FROM t",
        );
        let functions = [
            AggregateFunction::ArgMax,
            AggregateFunction::ArgMin,
            AggregateFunction::ArgMax,
            AggregateFunction::ArgMax,
            AggregateFunction::ArgMin,
            AggregateFunction::ArgMin,
        ];
        for (item, expected) in statement.select_list.iter().zip(functions) {
            let SelectExpr::Expr(Expr::Aggregate {
                function, argument, ..
            }) = &item.expr
            else {
                panic!("集計ではない: {:?}", item.expr);
            };
            assert_eq!(*function, expected, "集計関数が一致する");
            let AggregateArgument::Exprs(exprs) = argument else {
                panic!("式の引数である: {argument:?}");
            };
            assert_eq!(exprs.len(), 2, "2 引数を持つ");
        }
    }

    #[test]
    fn rejects_invalid_aggregate_argument_counts() {
        // 集計ごとの引数の数に合わない呼び出しを拒否する
        for source in [
            "SELECT arg_max(a) FROM t",
            "SELECT arg_max(a, b, c) FROM t",
            "SELECT arg_min(a) FROM t",
            "SELECT sum(a, b) FROM t",
            "SELECT count() FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "引数の数が合わない集計を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_quoted_identifiers_and_strings() {
        // 引用符付きの識別子と文字列を解析する
        let statement = select("SELECT \"a b\" FROM \"t\"");
        match &statement.select_list[0].expr {
            SelectExpr::Expr(Expr::Column { name, .. }) => {
                assert_eq!(name.value, "a b", "引用符を外した名前");
                assert!(name.quoted, "引用符付きである");
            }
            other => panic!("カラム参照ではない: {other:?}"),
        }
        let statement = select("SELECT a FROM t WHERE a = 'it''s'");
        let Some(Expr::Binary { right, .. }) = &statement.where_clause else {
            panic!("比較がある");
        };
        assert_eq_string(right.as_ref(), "it's");
    }

    fn assert_eq_string(expr: &Expr, expected: &str) {
        match expr {
            Expr::Literal {
                literal: Literal::String(value),
                ..
            } => assert_eq!(value, expected, "文字列が一致する"),
            other => panic!("文字列リテラルではない: {other:?}"),
        }
    }

    #[test]
    fn rejects_unsupported_clauses() {
        // 未対応の節を拒否する
        for source in [
            "SELECT a FROM t WINDOW w AS ()",
            "SELECT a FROM t LIMIT ALL",
            "SELECT a FROM t LIMIT 10%",
            "SELECT a FROM t LIMIT 1, 2",
            "SELECT a FROM t LIMIT BY (a)",
            "SELECT a FROM t FETCH FIRST 1 ROWS ONLY",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の節を拒否する: {source}"
            );
        }
    }

    #[test]
    fn rejects_unsupported_table_references() {
        // 未対応のテーブル参照を拒否する
        for source in [
            "SELECT a FROM t AT (VERSION => 1)",
            "SELECT a FROM t TABLESAMPLE 10%",
            "SELECT a FROM t UNPIVOT (a FOR b IN (c, d))",
            "SELECT a FROM t LATERAL",
            "SELECT a FROM t AS x(a)",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応のテーブル参照を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_joins() {
        // カンマ結合と JOIN を解析する
        let statement = select("SELECT a FROM t, u");
        assert_eq!(statement.joins.len(), 1, "カンマ結合が 1 つ");
        assert_eq!(statement.joins[0].kind, JoinKind::Cross, "CROSS JOIN");
        assert!(statement.joins[0].condition.is_none(), "条件なし");

        let statement = select("SELECT a FROM t JOIN u ON t.a = u.a");
        assert_eq!(statement.joins[0].kind, JoinKind::Inner, "INNER JOIN");
        assert!(statement.joins[0].condition.is_some(), "ON の条件");

        for (source, expected) in [
            ("SELECT a FROM t LEFT JOIN u ON t.a = u.a", JoinKind::Left),
            ("SELECT a FROM t RIGHT JOIN u ON t.a = u.a", JoinKind::Right),
            ("SELECT a FROM t FULL JOIN u ON t.a = u.a", JoinKind::Full),
            ("SELECT a FROM t CROSS JOIN u", JoinKind::Cross),
        ] {
            let statement = select(source);
            assert_eq!(statement.joins[0].kind, expected, "結合の種類: {source}");
        }

        let statement = select("SELECT a FROM t NATURAL JOIN u");
        assert!(statement.joins[0].natural, "NATURAL JOIN");
        assert_eq!(
            statement.joins[0].kind,
            JoinKind::Inner,
            "NATURAL JOIN の既定"
        );

        let statement = select("SELECT a FROM t JOIN u USING (a, b)");
        assert_eq!(statement.joins[0].using.len(), 2, "USING のカラム");
        assert_eq!(statement.joins[0].using[0].value, "a", "1 つ目の USING");

        let statement = select("SELECT a FROM t AS x JOIN u AS y ON x.a = y.a");
        assert_eq!(
            statement.joins[0].table.alias().expect("別名").value,
            "y",
            "結合先の別名"
        );

        for (source, kind) in [
            ("SELECT a FROM t ASOF JOIN u ON t.a = u.a", JoinKind::Inner),
            (
                "SELECT a FROM t ASOF INNER JOIN u ON t.a = u.a",
                JoinKind::Inner,
            ),
            (
                "SELECT a FROM t ASOF LEFT JOIN u ON t.a = u.a",
                JoinKind::Left,
            ),
            (
                "SELECT a FROM t ASOF LEFT OUTER JOIN u ON t.a = u.a",
                JoinKind::Left,
            ),
            (
                "SELECT a FROM t ASOF RIGHT JOIN u ON t.a = u.a",
                JoinKind::Right,
            ),
            (
                "SELECT a FROM t ASOF FULL JOIN u ON t.a = u.a",
                JoinKind::Full,
            ),
        ] {
            let statement = select(source);
            assert!(statement.joins[0].asof, "ASOF JOIN: {source}");
            assert_eq!(statement.joins[0].kind, kind, "ASOF の結合の種類: {source}");
        }
    }

    #[test]
    fn rejects_unsupported_or_invalid_joins() {
        // 未対応または不正な JOIN を拒否する
        for source in [
            "SELECT a FROM t SEMI JOIN u ON t.a = u.a",
            "SELECT a FROM t ANTI JOIN u ON t.a = u.a",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の JOIN を拒否する: {source}"
            );
        }
        for source in [
            "SELECT a FROM t JOIN u",
            "SELECT a FROM t CROSS JOIN u ON t.a = u.a",
            "SELECT a FROM t JOIN u USING ()",
            "SELECT a FROM t LEFT ASOF JOIN u ON t.a = u.a",
            "SELECT a FROM t ASOF JOIN u",
            "SELECT a FROM t ASOF NATURAL JOIN u ON t.a = u.a",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正な JOIN を拒否する: {source}"
            );
        }
        assert_eq!(
            error_kind("SELECT a FROM t ASOF CROSS JOIN u"),
            ParseErrorKind::Unsupported,
            "ASOF CROSS JOIN は未対応"
        );
    }

    #[test]
    fn parses_set_operations() {
        // UNION と INTERSECT と EXCEPT を解析する
        let statement = select("SELECT a FROM t UNION SELECT b FROM u");
        assert_eq!(statement.set_operations.len(), 1, "集合演算が 1 つ");
        assert_eq!(
            statement.set_operations[0].operator,
            SetOperationKind::Union,
            "UNION"
        );
        assert!(!statement.set_operations[0].all, "既定は DISTINCT");
        let crate::ast::TableFactor::Table(table) = &statement.set_operations[0].select.from else {
            panic!("テーブル参照である");
        };
        assert_eq!(table.name.value, "u", "右側のテーブル");

        for (source, expected, all) in [
            (
                "SELECT a FROM t UNION ALL SELECT b FROM u",
                SetOperationKind::Union,
                true,
            ),
            (
                "SELECT a FROM t UNION DISTINCT SELECT b FROM u",
                SetOperationKind::Union,
                false,
            ),
            (
                "SELECT a FROM t INTERSECT ALL SELECT b FROM u",
                SetOperationKind::Intersect,
                true,
            ),
            (
                "SELECT a FROM t EXCEPT ALL SELECT b FROM u",
                SetOperationKind::Except,
                true,
            ),
        ] {
            let statement = select(source);
            assert_eq!(
                statement.set_operations[0].operator, expected,
                "演算の種類: {source}"
            );
            assert_eq!(statement.set_operations[0].all, all, "ALL: {source}");
        }

        // INTERSECT は UNION と EXCEPT より優先順位が高い
        let statement = select("SELECT a FROM t UNION SELECT b FROM u INTERSECT SELECT c FROM v");
        assert_eq!(statement.set_operations.len(), 1, "左側の UNION が 1 つ");
        let union = &statement.set_operations[0];
        assert_eq!(union.operator, SetOperationKind::Union, "左側は UNION");
        assert_eq!(
            union.select.set_operations.len(),
            1,
            "右側に INTERSECT が入る"
        );
        assert_eq!(
            union.select.set_operations[0].operator,
            SetOperationKind::Intersect,
            "右側は INTERSECT"
        );

        // UNION は左から順に適用する
        let statement = select("SELECT a FROM t UNION SELECT b FROM u EXCEPT SELECT c FROM v");
        assert_eq!(statement.set_operations.len(), 2, "演算が 2 つ");
        assert_eq!(
            statement.set_operations[0].operator,
            SetOperationKind::Union,
            "1 つ目は UNION"
        );
        assert_eq!(
            statement.set_operations[1].operator,
            SetOperationKind::Except,
            "2 つ目は EXCEPT"
        );

        // ORDER BY と LIMIT は集合演算全体に掛かる
        let statement =
            select("SELECT a FROM t UNION SELECT b FROM u ORDER BY a DESC LIMIT 3 OFFSET 1");
        assert_eq!(statement.set_operations.len(), 1, "集合演算が 1 つ");
        assert_eq!(statement.order_by.len(), 1, "ORDER BY は全体に掛かる");
        assert!(statement.limit.is_some(), "LIMIT は全体に掛かる");
        assert!(statement.offset.is_some(), "OFFSET は全体に掛かる");
        assert!(
            statement.set_operations[0].select.order_by.is_empty(),
            "右側の SELECT には ORDER BY が付かない"
        );
    }

    #[test]
    fn rejects_invalid_set_operations() {
        // 不正な集合演算を拒否する
        for source in [
            "SELECT a FROM t UNION",
            "SELECT a FROM t UNION ALL",
            "SELECT a FROM t UNION ALL ALL SELECT b FROM u",
            "SELECT a FROM t ORDER BY a UNION SELECT b FROM u",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正な集合演算を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_subqueries() {
        // FROM の派生テーブル、スカラーサブクエリ、IN、EXISTS を解析する
        let statement = select("SELECT a FROM (SELECT b FROM u) AS d");
        let crate::ast::TableFactor::Subquery {
            select: inner,
            alias,
            ..
        } = &statement.from
        else {
            panic!("派生テーブルである");
        };
        assert_eq!(
            alias.as_ref().expect("別名").value,
            "d",
            "派生テーブルの別名"
        );
        let crate::ast::TableFactor::Table(table) = &inner.from else {
            panic!("内側はテーブルである");
        };
        assert_eq!(table.name.value, "u", "内側のテーブル");

        let statement = select("SELECT (SELECT b FROM u) AS x FROM t");
        let SelectExpr::Expr(Expr::Subquery { select: inner, .. }) = &statement.select_list[0].expr
        else {
            panic!("スカラーサブクエリである");
        };
        let crate::ast::TableFactor::Table(table) = &inner.from else {
            panic!("内側はテーブルである");
        };
        assert_eq!(table.name.value, "u", "スカラーサブクエリのテーブル");

        let statement = select("SELECT a FROM t WHERE a IN (SELECT b FROM u)");
        assert!(
            matches!(
                statement.where_clause,
                Some(Expr::InSubquery { negated: false, .. })
            ),
            "IN サブクエリ"
        );
        let statement = select("SELECT a FROM t WHERE a NOT IN (SELECT b FROM u)");
        assert!(
            matches!(
                statement.where_clause,
                Some(Expr::InSubquery { negated: true, .. })
            ),
            "NOT IN サブクエリ"
        );

        let statement = select("SELECT a FROM t WHERE EXISTS (SELECT b FROM u)");
        assert!(
            matches!(statement.where_clause, Some(Expr::Exists { .. })),
            "EXISTS サブクエリ"
        );
        let statement = select("SELECT a FROM t WHERE NOT EXISTS (SELECT b FROM u)");
        assert!(
            matches!(
                statement.where_clause,
                Some(Expr::Unary {
                    op: UnaryOp::Not,
                    ..
                })
            ),
            "NOT EXISTS サブクエリ"
        );

        let statement = select("SELECT a FROM t JOIN (SELECT b FROM u) AS d ON t.a = d.b");
        assert!(
            matches!(
                statement.joins[0].table,
                crate::ast::TableFactor::Subquery { .. }
            ),
            "JOIN の派生テーブル"
        );
    }

    #[test]
    fn parses_ctes() {
        // 複数の CTE とカラム別名を解析する
        let statement =
            select("WITH a AS (SELECT id FROM t), b AS (SELECT id FROM a) SELECT id FROM b");
        assert_eq!(statement.ctes.len(), 2, "CTE が 2 つ");
        assert_eq!(statement.ctes[0].name.value, "a", "1 つ目の CTE");
        let crate::ast::TableFactor::Table(table) = &statement.ctes[1].select.from else {
            panic!("2 つ目の CTE はテーブル参照である");
        };
        assert_eq!(table.name.value, "a", "2 つ目の CTE が 1 つ目を参照する");
        let crate::ast::TableFactor::Table(table) = &statement.from else {
            panic!("本体はテーブル参照である");
        };
        assert_eq!(table.name.value, "b", "本体が CTE を参照する");

        let statement = select("WITH a(x, y) AS (SELECT id, kind FROM t) SELECT x FROM a");
        assert_eq!(statement.ctes[0].columns.len(), 2, "CTE のカラム別名");
        assert_eq!(statement.ctes[0].columns[0].value, "x", "1 つ目の別名");

        // CTE と本体の両方に集合演算を書ける
        let statement = select(
            "WITH a AS (SELECT id FROM t UNION SELECT id FROM u) SELECT id FROM a UNION SELECT id FROM t",
        );
        assert_eq!(
            statement.ctes[0].select.set_operations.len(),
            1,
            "CTE の中の集合演算"
        );
        assert_eq!(statement.set_operations.len(), 1, "本体の集合演算");
    }

    #[test]
    fn rejects_invalid_ctes() {
        // 未対応または不正な CTE を拒否する
        for source in [
            "WITH RECURSIVE a AS (SELECT id FROM t) SELECT id FROM a",
            "WITH a AS MATERIALIZED (SELECT id FROM t) SELECT id FROM a",
            "WITH a AS NOT MATERIALIZED (SELECT id FROM t) SELECT id FROM a",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の CTE を拒否する: {source}"
            );
        }
        assert_eq!(
            error_kind("WITH a() AS (SELECT id FROM t) SELECT id FROM a"),
            ParseErrorKind::Syntax,
            "空の CTE カラム別名を拒否する"
        );
    }

    #[test]
    fn parses_window_functions() {
        // ウィンドウ関数と OVER の PARTITION BY と ORDER BY を解析する
        let statement = select(
            "SELECT row_number() OVER (PARTITION BY kind ORDER BY id DESC NULLS FIRST) AS rn FROM events",
        );
        let SelectExpr::Expr(Expr::Window {
            function,
            partition_by,
            order_by,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("ウィンドウ関数である");
        };
        assert_eq!(*function, WindowFunction::RowNumber, "row_number");
        assert_eq!(partition_by.len(), 1, "PARTITION BY が 1 つ");
        assert_eq!(order_by.len(), 1, "ORDER BY が 1 つ");
        assert!(order_by[0].descending, "降順");
        assert_eq!(order_by[0].nulls_first, Some(true), "NULLS FIRST");

        let statement = select("SELECT sum(value) OVER () AS total FROM events");
        let SelectExpr::Expr(Expr::Window {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("集計のウィンドウ関数である");
        };
        assert_eq!(
            *function,
            WindowFunction::Aggregate(AggregateFunction::Sum),
            "sum"
        );
        assert_eq!(arguments.len(), 1, "sum の引数");

        let statement = select("SELECT count(*) OVER (PARTITION BY kind) AS n FROM events");
        let SelectExpr::Expr(Expr::Window {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("count(*) のウィンドウ関数である");
        };
        assert_eq!(*function, WindowFunction::CountStar, "count(*)");
        assert!(arguments.is_empty(), "count(*) は引数なし");

        let statement = select("SELECT lag(id, 2, 0) OVER (ORDER BY id) AS prev FROM events");
        let SelectExpr::Expr(Expr::Window {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("lag のウィンドウ関数である");
        };
        assert_eq!(*function, WindowFunction::Lag, "lag");
        assert_eq!(arguments.len(), 3, "lag の引数");

        let statement =
            select("SELECT arg_max(kind, value) OVER (PARTITION BY id) AS m FROM events");
        let SelectExpr::Expr(Expr::Window {
            function,
            arguments,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("集計のウィンドウ関数である");
        };
        assert_eq!(
            *function,
            WindowFunction::Aggregate(AggregateFunction::ArgMax),
            "arg_max"
        );
        assert_eq!(arguments.len(), 2, "arg_max の引数");
    }

    #[test]
    fn rejects_invalid_window_functions() {
        // 未対応または不正なウィンドウ関数を拒否する
        for source in [
            "SELECT row_number() FROM t",
            "SELECT sum(a) OVER w FROM t",
            "SELECT sum(DISTINCT a) OVER () FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応のウィンドウ関数を拒否する: {source}"
            );
        }
        for source in [
            "SELECT row_number(1) OVER () FROM t",
            "SELECT sum(a, b) OVER () FROM t",
            "SELECT sum(*) OVER () FROM t",
            "SELECT rank(*) OVER () FROM t",
            "SELECT arg_max(a) OVER () FROM t",
            "SELECT arg_max(a, b, c) OVER () FROM t",
            "SELECT arg_min(a) OVER () FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正なウィンドウ関数を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_window_frames() {
        // ROWS の BETWEEN を解析する
        let statement = select(
            "SELECT sum(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM events",
        );
        let SelectExpr::Expr(Expr::Window { frame, .. }) = &statement.select_list[0].expr else {
            panic!("ウィンドウ関数である");
        };
        let frame = frame.expect("フレームがある");
        assert_eq!(frame.units, WindowFrameUnits::Rows, "ROWS");
        assert_eq!(
            frame.start,
            WindowFrameBound::Preceding(1),
            "始まりは 1 PRECEDING"
        );
        assert_eq!(
            frame.end,
            WindowFrameBound::Following(1),
            "終わりは 1 FOLLOWING"
        );

        // RANGE の UNBOUNDED と CURRENT ROW を解析する
        let statement = select(
            "SELECT sum(value) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM events",
        );
        let SelectExpr::Expr(Expr::Window { frame, .. }) = &statement.select_list[0].expr else {
            panic!("ウィンドウ関数である");
        };
        let frame = frame.expect("フレームがある");
        assert_eq!(frame.units, WindowFrameUnits::Range, "RANGE");
        assert_eq!(
            frame.start,
            WindowFrameBound::UnboundedPreceding,
            "始まりは UNBOUNDED PRECEDING"
        );
        assert_eq!(
            frame.end,
            WindowFrameBound::CurrentRow,
            "終わりは CURRENT ROW"
        );

        // GROUPS の単一の境界は、終わりが CURRENT ROW になる
        let statement =
            select("SELECT sum(value) OVER (ORDER BY id GROUPS 2 PRECEDING) AS s FROM events");
        let SelectExpr::Expr(Expr::Window { frame, .. }) = &statement.select_list[0].expr else {
            panic!("ウィンドウ関数である");
        };
        let frame = frame.expect("フレームがある");
        assert_eq!(frame.units, WindowFrameUnits::Groups, "GROUPS");
        assert_eq!(
            frame.start,
            WindowFrameBound::Preceding(2),
            "始まりは 2 PRECEDING"
        );
        assert_eq!(
            frame.end,
            WindowFrameBound::CurrentRow,
            "終わりは CURRENT ROW"
        );
    }

    #[test]
    fn rejects_invalid_window_frames() {
        // 始まりと終わりの順序が不正なフレームを拒否する
        for source in [
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM t",
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) FROM t",
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM t",
            "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) FROM t",
            "SELECT sum(a) OVER (ORDER BY a ROWS 1 FOLLOWING) FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正なウィンドウフレームを拒否する: {source}"
            );
        }
        // EXCLUDE は未対応である
        assert_eq!(
            error_kind(
                "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM t"
            ),
            ParseErrorKind::Unsupported,
            "ウィンドウフレームの EXCLUDE を拒否する"
        );
    }

    #[test]
    fn rejects_unsupported_expressions() {
        // 未対応の式を拒否する
        for source in [
            "SELECT a FROM t WHERE a GLOB 'x'",
            "SELECT a FROM t WHERE a SIMILAR TO 'x'",
            "SELECT a FROM t WHERE a IS TRUE",
            "SELECT a FROM t WHERE a ISNULL",
            "SELECT a FROM t WHERE a = b.c.d",
            "SELECT a FROM t WHERE a = b.c()",
            "SELECT a FROM t WHERE a = (1, 2)",
            "SELECT a FROM t WHERE a = DEFAULT",
            "SELECT a FROM t WHERE a = ARRAY[1, 2]",
            "SELECT a FROM t WHERE a = b::INT",
            "SELECT a FROM t WHERE a = $1",
            "SELECT a FROM t WHERE a = ?",
            "SELECT a FROM t WHERE a = :name",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の式を拒否する: {source}"
            );
        }
        assert_eq!(
            error_kind("SELECT a FROM t WHERE a = b[1]"),
            ParseErrorKind::Syntax,
            "添字の構文は未対応"
        );
    }

    #[test]
    fn parses_case_coalesce_cast_and_like() {
        // 検索 CASE を解析する
        let statement = select("SELECT CASE WHEN a > 1 THEN 'x' ELSE 'y' END FROM t");
        let SelectExpr::Expr(Expr::Case {
            operand,
            branches,
            else_expr,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("検索 CASE ではない");
        };
        assert!(operand.is_none(), "検索 CASE には対象がない");
        assert_eq!(branches.len(), 1, "WHEN が 1 つ");
        assert!(else_expr.is_some(), "ELSE がある");

        // 単純 CASE を解析する
        let statement = select("SELECT CASE a WHEN 1 THEN 'x' END FROM t");
        let SelectExpr::Expr(Expr::Case {
            operand,
            branches,
            else_expr,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("単純 CASE ではない");
        };
        assert!(operand.is_some(), "単純 CASE には対象がある");
        assert_eq!(branches.len(), 1, "WHEN が 1 つ");
        assert!(else_expr.is_none(), "ELSE がない");

        // COALESCE を解析する
        let statement = select("SELECT COALESCE(a, b, 0) FROM t");
        let SelectExpr::Expr(Expr::Coalesce { arguments, .. }) = &statement.select_list[0].expr
        else {
            panic!("COALESCE ではない");
        };
        assert_eq!(arguments.len(), 3, "COALESCE の引数");

        // CAST の変換先を解析する
        for (source, expected) in [
            ("SELECT CAST(a AS BOOLEAN) FROM t", Type::Boolean),
            ("SELECT CAST(a AS INTEGER) FROM t", Type::Int32),
            ("SELECT CAST(a AS BIGINT) FROM t", Type::Int64),
            ("SELECT CAST(a AS HUGEINT) FROM t", Type::Int128),
            ("SELECT CAST(a AS FLOAT) FROM t", Type::Float32),
            ("SELECT CAST(a AS DOUBLE) FROM t", Type::Float64),
            ("SELECT CAST(a AS VARCHAR) FROM t", Type::Varchar),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Cast {
                data_type,
                try_cast,
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("CAST ではない: {source}");
            };
            assert_eq!(*data_type, expected, "CAST の変換先: {source}");
            assert!(!*try_cast, "CAST は TRY_CAST ではない: {source}");
        }

        // TRY_CAST を解析する
        let statement = select("SELECT TRY_CAST(a AS INTEGER) FROM t");
        let SelectExpr::Expr(Expr::Cast {
            data_type,
            try_cast,
            ..
        }) = &statement.select_list[0].expr
        else {
            panic!("TRY_CAST ではない");
        };
        assert_eq!(*data_type, Type::Int32, "TRY_CAST の変換先");
        assert!(*try_cast, "TRY_CAST のフラグ");

        // TRY_CAST は括弧が続くときだけ型変換として扱い、カラム名にも使える
        let statement = select("SELECT try_cast FROM t");
        assert!(
            matches!(
                &statement.select_list[0].expr,
                SelectExpr::Expr(Expr::Column { .. })
            ),
            "TRY_CAST というカラム名"
        );

        // LIKE と NOT ILIKE を解析する
        let statement = select("SELECT a FROM t WHERE a LIKE 'x%'");
        assert!(
            matches!(
                statement.where_clause,
                Some(Expr::Like {
                    negated: false,
                    case_insensitive: false,
                    ..
                })
            ),
            "LIKE"
        );
        let statement = select("SELECT a FROM t WHERE a NOT ILIKE 'x_'");
        assert!(
            matches!(
                statement.where_clause,
                Some(Expr::Like {
                    negated: true,
                    case_insensitive: true,
                    ..
                })
            ),
            "NOT ILIKE"
        );
    }

    #[test]
    fn parses_timestamp_literals_and_casts() {
        // TIMESTAMP リテラルは naive マイクロ秒になる
        for (source, expected) in [
            (
                "SELECT TIMESTAMP '2024-01-01' FROM t",
                1_704_067_200_000_000,
            ),
            (
                "SELECT TIMESTAMP '2024-01-01 12:00:00' FROM t",
                1_704_110_400_000_000,
            ),
            // TIMESTAMP はオフセットを無視する
            (
                "SELECT TIMESTAMP '2024-01-01 12:00:00+02:00' FROM t",
                1_704_110_400_000_000,
            ),
            // TIMESTAMP WITHOUT TIME ZONE も naive として受け付ける
            (
                "SELECT TIMESTAMP WITHOUT TIME ZONE '2024-01-01' FROM t",
                1_704_067_200_000_000,
            ),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Literal {
                literal: Literal::Timestamp(actual),
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("TIMESTAMP リテラルではない: {source}");
            };
            assert_eq!(*actual, expected, "TIMESTAMP の値: {source}");
        }

        // TIMESTAMPTZ リテラルは UTC のマイクロ秒になる
        for (source, expected) in [
            (
                "SELECT TIMESTAMPTZ '2024-01-01' FROM t",
                1_704_067_200_000_000,
            ),
            (
                "SELECT TIMESTAMPTZ '2024-01-01 12:00:00+02:00' FROM t",
                1_704_103_200_000_000,
            ),
            (
                "SELECT TIMESTAMP WITH TIME ZONE '2024-01-01' FROM t",
                1_704_067_200_000_000,
            ),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Literal {
                literal: Literal::Timestamptz(actual),
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("TIMESTAMPTZ リテラルではない: {source}");
            };
            assert_eq!(*actual, expected, "TIMESTAMPTZ の値: {source}");
        }

        // 直後が文字列でない TIMESTAMP と TIMESTAMPTZ はカラム参照として扱う
        for (source, name) in [
            ("SELECT timestamp FROM t", "timestamp"),
            ("SELECT timestamptz FROM t", "timestamptz"),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Column { name: column, .. }) =
                &statement.select_list[0].expr
            else {
                panic!("カラム参照ではない: {source}");
            };
            assert_eq!(column.value, name, "カラム名: {source}");
        }

        // 不正な時刻文字列は構文エラーになる
        for source in [
            "SELECT TIMESTAMP '2024-02-30' FROM t",
            "SELECT TIMESTAMP '2024-01-01 23:59:60' FROM t",
            "SELECT TIMESTAMPTZ '2024-01-01 12:00:00 Europe/Berlin' FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正な時間リテラルを拒否する: {source}"
            );
        }

        // CAST の変換先に TIMESTAMP と TIMESTAMPTZ を追加する
        for (source, expected) in [
            ("SELECT CAST(a AS TIMESTAMP) FROM t", Type::Timestamp),
            ("SELECT CAST(a AS TIMESTAMPTZ) FROM t", Type::Timestamptz),
            (
                "SELECT CAST(a AS TIMESTAMP WITH TIME ZONE) FROM t",
                Type::Timestamptz,
            ),
            (
                "SELECT CAST(a AS TIMESTAMP WITHOUT TIME ZONE) FROM t",
                Type::Timestamp,
            ),
            (
                "SELECT TRY_CAST(a AS TIMESTAMPTZ) FROM t",
                Type::Timestamptz,
            ),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Cast { data_type, .. }) = &statement.select_list[0].expr
            else {
                panic!("CAST ではない: {source}");
            };
            assert_eq!(*data_type, expected, "CAST の変換先: {source}");
        }
    }

    #[test]
    fn parses_date_and_time_literals_and_casts() {
        // DATE リテラルは 1970-01-01 からの日数になる。時刻が付いていても日付だけを使う。
        for (source, expected) in [
            ("SELECT DATE '2024-05-19' FROM t", 19_862),
            ("SELECT DATE '2024-05-19 24:00:00' FROM t", 19_862),
            ("SELECT DATE '0001-01-01 (BC)' FROM t", -719_528),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Literal {
                literal: Literal::Date(actual),
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("DATE リテラルではない: {source}");
            };
            assert_eq!(*actual, expected, "DATE の値: {source}");
        }

        // TIME リテラルは真夜中からのマイクロ秒になる
        for (source, expected) in [
            ("SELECT TIME '12:34:56.789123' FROM t", 45_296_789_123),
            ("SELECT TIME '12:34' FROM t", 45_240_000_000),
            ("SELECT TIME '24:00:00' FROM t", 86_400_000_000),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Literal {
                literal: Literal::Time(actual),
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("TIME リテラルではない: {source}");
            };
            assert_eq!(*actual, expected, "TIME の値: {source}");
        }

        // 直後が文字列でない DATE と TIME はカラム参照として扱う
        for (source, name) in [
            ("SELECT date FROM t", "date"),
            ("SELECT time FROM t", "time"),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Column { name: column, .. }) =
                &statement.select_list[0].expr
            else {
                panic!("カラム参照ではない: {source}");
            };
            assert_eq!(column.value, name, "カラム名: {source}");
        }

        // 不正な DATE と TIME リテラルは構文エラーになる
        for source in [
            "SELECT DATE '2024-02-30' FROM t",
            "SELECT DATE '2024-05-19 25:00:00' FROM t",
            "SELECT TIME '24:00:00.000001' FROM t",
            "SELECT TIME '23:59:60' FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "不正な DATE と TIME リテラル: {source}"
            );
        }

        // CAST の変換先に DATE と TIME を追加する
        for (source, expected) in [
            ("SELECT CAST(a AS DATE) FROM t", Type::Date),
            ("SELECT CAST(a AS TIME) FROM t", Type::Time),
            ("SELECT TRY_CAST(a AS DATE) FROM t", Type::Date),
            ("SELECT TRY_CAST(a AS TIME) FROM t", Type::Time),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Cast { data_type, .. }) = &statement.select_list[0].expr
            else {
                panic!("CAST ではない: {source}");
            };
            assert_eq!(*data_type, expected, "CAST の変換先: {source}");
        }
    }

    #[test]
    fn parses_extract_and_date_part() {
        // EXTRACT(part FROM ts) は part を文字列リテラルにした date_part へ展開する
        for (source, expected_part) in [
            ("SELECT EXTRACT(year FROM a) FROM t", "year"),
            ("SELECT EXTRACT('epoch' FROM a) FROM t", "epoch"),
            ("SELECT date_part('month', a) FROM t", "month"),
            ("SELECT datepart('day', a) FROM t", "day"),
        ] {
            let statement = select(source);
            let SelectExpr::Expr(Expr::Function {
                function,
                arguments,
                ..
            }) = &statement.select_list[0].expr
            else {
                panic!("関数呼び出しではない: {source}");
            };
            assert_eq!(*function, ScalarFunction::DatePart, "date_part: {source}");
            assert_eq!(arguments.len(), 2, "引数の数: {source}");
            let Expr::Literal {
                literal: Literal::String(part),
                ..
            } = &arguments[0]
            else {
                panic!("part が文字列リテラルではない: {source}");
            };
            assert_eq!(part, expected_part, "part: {source}");
        }

        // FROM のない EXTRACT は構文エラーになる
        for source in [
            "SELECT EXTRACT(year, a) FROM t",
            "SELECT EXTRACT(year FROM) FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "EXTRACT の構文エラー: {source}"
            );
        }
    }

    #[test]
    fn rejects_invalid_cast_case_and_like() {
        // Ake の型にない CAST の変換先と ESCAPE を拒否する
        for source in [
            "SELECT CAST(a AS TINYINT) FROM t",
            "SELECT TRY_CAST(a AS TINYINT) FROM t",
            "SELECT CAST(a AS DECIMAL(10, 2)) FROM t",
            "SELECT CAST(a AS VARCHAR(10)) FROM t",
            "SELECT CAST(a AS TIMESTAMP(3)) FROM t",
            "SELECT CAST(a AS TIMESTAMP WITH TIME ZONE(3)) FROM t",
            "SELECT a FROM t WHERE a LIKE 'x' ESCAPE '\\'",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の CAST または LIKE を拒否する: {source}"
            );
        }
        // CASE と COALESCE の構文エラーを拒否する
        for source in [
            "SELECT CASE a END FROM t",
            "SELECT CASE WHEN a THEN b FROM t",
            "SELECT COALESCE() FROM t",
            "SELECT COALESCE(a,) FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "CASE または COALESCE の構文エラーを拒否する: {source}"
            );
        }
    }

    #[test]
    fn rejects_unsupported_aggregates() {
        // 未対応の集計を拒否する
        for source in [
            "SELECT sum(a ORDER BY b) FROM t",
            "SELECT sum(a) WITHIN GROUP (ORDER BY b) FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の集計を拒否する: {source}"
            );
        }
    }

    #[test]
    fn parses_aggregate_modifiers() {
        // DISTINCT と FILTER を解析する
        let statement = select("SELECT count(DISTINCT a) FROM t");
        let SelectExpr::Expr(Expr::Aggregate {
            distinct, filter, ..
        }) = &statement.select_list[0].expr
        else {
            panic!("集計ではない");
        };
        assert!(*distinct, "DISTINCT がある");
        assert!(filter.is_none(), "FILTER がない");

        let statement = select("SELECT sum(a) FILTER (WHERE a > 1) FROM t");
        let SelectExpr::Expr(Expr::Aggregate {
            distinct, filter, ..
        }) = &statement.select_list[0].expr
        else {
            panic!("集計ではない");
        };
        assert!(!*distinct, "DISTINCT がない");
        assert!(filter.is_some(), "FILTER がある");

        let statement = select("SELECT count(DISTINCT a) FILTER (WHERE a > 1) FROM t");
        let SelectExpr::Expr(Expr::Aggregate {
            distinct, filter, ..
        }) = &statement.select_list[0].expr
        else {
            panic!("集計ではない");
        };
        assert!(*distinct, "DISTINCT がある");
        assert!(filter.is_some(), "FILTER がある");

        let statement = select("SELECT count(*) FILTER (WHERE a > 1) FROM t");
        let SelectExpr::Expr(Expr::Aggregate { filter, .. }) = &statement.select_list[0].expr
        else {
            panic!("集計ではない");
        };
        assert!(filter.is_some(), "count(*) に FILTER がある");
    }

    #[test]
    fn rejects_invalid_aggregate_modifiers() {
        // ウィンドウ関数と組み合わせた DISTINCT と FILTER は未対応である
        for source in [
            "SELECT count(DISTINCT a) OVER () FROM t",
            "SELECT sum(a) FILTER (WHERE a > 1) OVER () FROM t",
            "SELECT row_number(DISTINCT a) OVER () FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "未対応の集計修飾子を拒否する: {source}"
            );
        }
        // 集計修飾子の構文エラーを拒否する
        for source in [
            "SELECT count(DISTINCT *) FROM t",
            "SELECT sum(a) FILTER a FROM t",
            "SELECT sum(a) FILTER (WHERE) FROM t",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "集計修飾子の構文エラーを拒否する: {source}"
            );
        }
    }

    #[test]
    fn rejects_syntax_errors() {
        // 構文エラーを拒否する
        for source in [
            "",
            "SELECT",
            "SELECT a FROM",
            "SELECT a FROM t WHERE",
            "SELECT a FROM t GROUP BY",
            "SELECT a FROM t ORDER BY",
            "SELECT a FROM t LIMIT",
            "SELECT a FROM t OFFSET",
            "SELECT a FROM t WHERE a =",
            "SELECT a FROM t WHERE a +",
            "SELECT a FROM t WHERE a IN",
            "SELECT a FROM t WHERE a IN ()",
            "SELECT a FROM t WHERE a BETWEEN",
            "SELECT a FROM t WHERE a IS",
            "SELECT a FROM t WHERE a IS NOT",
            "SELECT a FROM t WHERE a = ()",
            "SELECT a FROM t WHERE a = 1 AND",
            "SELECT a FROM t WHERE a = 1 OR",
            "SELECT a FROM t ORDER BY a NULLS",
            "SELECT a FROM t ORDER BY a ASC DESC",
            "SELECT a FROM t LIMIT 1 LIMIT 2",
            "SELECT a FROM t OFFSET 1 OFFSET 2",
            "SELECT a FROM t ORDER BY a LIMIT 1 ORDER BY a",
        ] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Syntax,
                "構文エラーを拒否する: {source}"
            );
        }
    }

    #[test]
    fn rejects_valid_duckdb_queries_outside_the_subset() {
        // DuckDB では動くが Ake の SQL の対象外のクエリを拒否する
        for source in ["SELECT FROM t", "SELECT a FROM t WHERE (a, b) = (1, 2)"] {
            assert_eq!(
                error_kind(source),
                ParseErrorKind::Unsupported,
                "対象外のクエリを拒否する: {source}"
            );
        }
    }

    #[test]
    fn rejects_multiple_statements() {
        // 複数の文を拒否する
        assert_eq!(
            error_kind("SELECT a FROM t; SELECT b FROM t"),
            ParseErrorKind::Unsupported,
            "複数の文を拒否する"
        );
        assert!(parse("SELECT a FROM t;").is_ok(), "末尾のセミコロンは許す");
        assert!(
            parse("SELECT a FROM t;;").is_ok(),
            "末尾の複数のセミコロンは許す"
        );
    }
}

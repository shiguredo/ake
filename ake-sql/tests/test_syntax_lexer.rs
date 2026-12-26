//! lossless な SQL 字句解析のテスト。
//!
//! 入力のすべてのバイトがトークンで覆われること、コメントと空白が捨てられないこと、
//! 閉じていない文字列やコメントがエラーになることを確かめる。

use ake_sql::syntax::lexer::{LexErrorKind, SyntaxKind, lex};

/// 入力全体がトークンで隙間なく覆われることを確かめる。
fn assert_lossless(sql: &str) {
    let result = lex(sql);
    let mut position = 0;
    for token in &result.tokens {
        assert_eq!(
            token.span.start(),
            position,
            "トークンが前のトークンの終わりから続く"
        );
        assert!(token.span.end() > position, "空のトークンは作らない");
        position = token.span.end();
    }
    assert_eq!(position, sql.len(), "トークンが入力全体を覆う");
    let joined: String = result
        .tokens
        .iter()
        .map(|token| &sql[token.span.start()..token.span.end()])
        .collect();
    assert_eq!(joined, sql, "トークンを連結すると元の入力に戻る");
}

/// 空白を除いたトークンの種類を返す。
fn kinds(sql: &str) -> Vec<SyntaxKind> {
    lex(sql)
        .tokens
        .into_iter()
        .filter(|token| token.kind != SyntaxKind::Whitespace)
        .map(|token| token.kind)
        .collect()
}

#[test]
fn lexer_covers_all_input() {
    // 空入力、空白だけ、コメント、文字列、識別子、未知の文字を含めて確認する。
    for sql in [
        "",
        "  \n\t ",
        "SELECT 1",
        "SELECT 'a''b', \"c\"\"d\" FROM t",
        "SELECT/* コメント */id -- 行コメント\nFROM events",
        "SELECT 日本語 FROM テーブル",
        "SELECT \\ FROM events",
        "SELECT 😀 FROM events",
    ] {
        assert_lossless(sql);
    }
}

#[test]
fn lexer_keeps_whitespace_and_comments() {
    // 空白、行コメント、ブロックコメントをトークンとして残す。
    let result = lex("SELECT/* c */id-- line\nFROM events");
    let kinds: Vec<SyntaxKind> = result.tokens.iter().map(|token| token.kind).collect();
    assert_eq!(
        kinds,
        vec![
            SyntaxKind::Word,
            SyntaxKind::BlockComment,
            SyntaxKind::Word,
            SyntaxKind::LineComment,
            SyntaxKind::Whitespace,
            SyntaxKind::Word,
            SyntaxKind::Whitespace,
            SyntaxKind::Word,
        ],
        "コメントと空白を残す"
    );
    assert!(result.errors.is_empty(), "エラーはない");
}

#[test]
fn lexer_reads_nested_block_comments() {
    // 入れ子のブロックコメントを 1 つのコメントとして読む。
    let result = lex("/* a /* b */ c */ SELECT");
    assert!(result.errors.is_empty(), "入れ子のコメントはエラーにしない");
    assert_eq!(
        result.tokens[0].kind,
        SyntaxKind::BlockComment,
        "入れ子のコメント全体がブロックコメントになる"
    );
    assert_eq!(
        result.tokens[0].span.end(),
        "/* a /* b */ c */".len(),
        "コメントの終わりまで 1 つのトークン"
    );
}

#[test]
fn lexer_reads_quoted_values() {
    // 文字列リテラルと引用符付き識別子は、2 つ続けた引用符をエスケープとして読む。
    assert_eq!(
        kinds("'it''s'"),
        vec![SyntaxKind::StringLiteral],
        "文字列リテラル"
    );
    assert_eq!(
        kinds("\"a\"\"b\""),
        vec![SyntaxKind::QuotedIdentifier],
        "引用符付き識別子"
    );
}

#[test]
fn lexer_reads_placeholders() {
    // 位置指定と名前付きのプレースホルダを 1 つのトークンにする。
    let kinds = kinds("$1 $name ? ?1 @name :name");
    assert_eq!(
        kinds,
        vec![
            SyntaxKind::Placeholder,
            SyntaxKind::Placeholder,
            SyntaxKind::Placeholder,
            SyntaxKind::Placeholder,
            SyntaxKind::Placeholder,
            SyntaxKind::Placeholder,
        ],
        "すべてプレースホルダ"
    );
}

#[test]
fn lexer_reads_multi_char_operators() {
    // 空白を詰める演算子や複数文字の演算子を 1 つのトークンにする。
    let kinds = kinds(":: ->> -> <= >= <> != || // ** @> ?|");
    assert_eq!(kinds, vec![SyntaxKind::Operator; 12], "すべて 1 つの演算子");
}

#[test]
fn lexer_reads_numbers() {
    // 整数、小数、指数、16 進数を数値として読む。
    let kinds = kinds("1 1.5 .5 1e10 0xFF");
    assert_eq!(kinds, vec![SyntaxKind::Number; 5], "すべて数値");
}

#[test]
fn lexer_reports_unterminated_values() {
    // 閉じていない文字列、識別子、コメントはエラーになる。
    let string = lex("SELECT 'abc");
    assert_eq!(string.errors.len(), 1, "文字列のエラーが 1 つ");
    assert_eq!(
        string.errors[0].kind,
        LexErrorKind::UnterminatedString,
        "閉じていない文字列"
    );
    assert_eq!(
        string.errors[0].span.start(),
        "SELECT ".len(),
        "文字列の開始位置"
    );
    assert_lossless("SELECT 'abc");

    let identifier = lex("SELECT \"abc");
    assert_eq!(
        identifier.errors[0].kind,
        LexErrorKind::UnterminatedQuotedIdentifier,
        "閉じていない引用符付き識別子"
    );
    assert_lossless("SELECT \"abc");

    let comment = lex("SELECT /* abc");
    assert_eq!(
        comment.errors[0].kind,
        LexErrorKind::UnterminatedComment,
        "閉じていないブロックコメント"
    );
    assert_lossless("SELECT /* abc");
}

#[test]
fn lexer_keeps_unknown_characters() {
    // 解釈できない文字も、入力を落とさず Other として返す。
    let result = lex("SELECT \\ FROM events");
    let other = result
        .tokens
        .iter()
        .find(|token| token.kind == SyntaxKind::Other)
        .expect("Other トークンがある");
    assert_eq!(other.span.start(), "SELECT ".len(), "Other の開始位置");
    assert_eq!(other.span.end(), "SELECT \\".len(), "Other の終了位置");
    assert_lossless("SELECT \\ FROM events");
}

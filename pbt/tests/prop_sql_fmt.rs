//! SQL フォーマッタの Property-Based Testing。
//!
//! 任意のトークン列を整形しても、入出力の非空白トークン列が一致し、整形が冪等で
//! あることを確かめる。入力は SQL として正しいとは限らないが、フォーマッタは
//! 字句を変えずに空白と改行だけを組み替えるべきである。

use std::cell::Cell as Counter;

use ake_sql::syntax::lexer::{SyntaxKind, lex};
use ake_sql_fmt::format::{format_javascript, format_sql};
use ake_sql_fmt::options::FormatOptions;

/// 生成に使うトークン。
///
/// 文字列、引用符付き識別子、コメント、演算子、括弧、キーワードを一通り含める。
/// それぞれは単体で完結する字句として書く。隣り合うトークンが空白なしでつながると
/// 別の字句になることもあるため、検証は生成したトークンではなく、生成結果を
/// 字句解析したトークン列に対して行う。
const TOKENS: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP",
    "BY",
    "ORDER",
    "HAVING",
    "LIMIT",
    "OFFSET",
    "AND",
    "OR",
    "NOT",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "BETWEEN",
    "IS",
    "NULL",
    "JOIN",
    "LEFT",
    "ON",
    "AS",
    "DISTINCT",
    "UNION",
    "ALL",
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    ",",
    ".",
    ";",
    "::",
    "->",
    "->>",
    ":",
    "*",
    "+",
    "-",
    "/",
    "=",
    "<",
    ">",
    "<=",
    "||",
    "x",
    "y",
    "count",
    "1",
    "42",
    ".5",
    "'text'",
    "\"quoted\"",
    "/* c */",
    "-- line\n",
];

/// トークン列を文字列にする。トークンの間には任意の空白を入れる。
fn sample_sql(ctx: &mut noprop::TestCaseContext) -> String {
    let count = noprop::sample_usize_in(ctx, 0..=32);
    let mut sql = String::new();
    for _ in 0..count {
        let index = noprop::sample_usize_in(ctx, 0..TOKENS.len());
        sql.push_str(TOKENS[index]);
        match noprop::sample_usize_in(ctx, 0..=5) {
            0 => {}
            1 => sql.push(' '),
            2 => sql.push('\n'),
            3 => sql.push('\t'),
            4 => sql.push_str("  "),
            _ => sql.push_str("\n  "),
        }
    }
    sql
}

/// 空白を除いたトークンの種類と文字列の並びを返す。
fn token_signature(sql: &str) -> Vec<(SyntaxKind, String)> {
    lex(sql)
        .tokens
        .into_iter()
        .filter(|token| token.kind != SyntaxKind::Whitespace)
        .map(|token| {
            let text = &sql[token.span.start()..token.span.end()];
            // 行コメントは行末の空白を取り除く。フォーマッタは行末の空白を残さない。
            let text = if token.kind == SyntaxKind::LineComment {
                text.trim_end_matches([' ', '\t']).to_string()
            } else {
                text.to_string()
            };
            (token.kind, text)
        })
        .collect()
}

/// テンプレートリテラルの中身を切り出す。
fn template_content(source: &str) -> Option<&str> {
    let start = source.find('`')?;
    let end = source.rfind('`')?;
    if start >= end {
        return None;
    }
    Some(&source[start + 1..end])
}

/// 整形してもトークン列が変わらず、2 回整形しても結果が変わらないことを確かめる。
#[test]
fn prop_format_preserves_tokens_and_is_idempotent() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 対象の領域に到達したことを確かめるための計数である
    let non_empty = Counter::new(0usize);
    let with_comment = Counter::new(0usize);
    let with_multiline = Counter::new(0usize);

    runner.run(512, |ctx| {
        let sql = sample_sql(ctx);
        if !lex(&sql).errors.is_empty() {
            // 空白なしでつながったトークンがコメントや閉じていない文字列を作ることがある。
            // 字句解析できない入力は対象外にする。
            return Ok(());
        }

        let options = FormatOptions {
            indent_width: noprop::sample_usize_in(ctx, 0..=8),
            max_width: noprop::sample_usize_in(ctx, 0..=120),
        };
        let formatted = format_sql(&sql, &options).expect("字句解析できる SQL は整形できる");
        let second = format_sql(&formatted, &options).expect("整形結果も整形できる");

        assert_eq!(
            formatted, second,
            "2 回目の整形で結果が変わらない\n入力: {sql:?}\nオプション: {options:?}"
        );
        assert_eq!(
            token_signature(&sql),
            token_signature(&formatted),
            "整形の前後で非空白トークンの並びが変わらない\n入力: {sql:?}\n出力: {formatted:?}\nオプション: {options:?}"
        );
        assert_eq!(
            formatted.trim(),
            formatted,
            "整形結果の前後に空白や改行がない\n出力: {formatted:?}"
        );

        let signature = token_signature(&sql);
        if !signature.is_empty() {
            non_empty.set(non_empty.get() + 1);
        }
        if sql.contains("/*") || sql.contains("--") {
            with_comment.set(with_comment.get() + 1);
        }
        if sql.contains('\n') {
            with_multiline.set(with_multiline.get() + 1);
        }
        Ok(())
    })?;

    assert!(
        non_empty.get() > 0,
        "トークンを含む入力を一度も生成していない\n{runner}"
    );
    assert!(
        with_comment.get() > 0,
        "コメントを含む入力を一度も生成していない\n{runner}"
    );
    assert!(
        with_multiline.get() > 0,
        "改行を含む入力を一度も生成していない\n{runner}"
    );
    Ok(())
}

/// テンプレートリテラルに埋め込んだ SQL が、トークンを保ったまま冪等に整形される
/// ことを確かめる。
#[test]
fn prop_format_javascript_preserves_sql_tokens_and_is_idempotent() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 対象の領域に到達したことを確かめるための計数である
    let changed = Counter::new(0usize);
    let multiline_output = Counter::new(0usize);

    // 大文字小文字をそろえた SQL のトークン列。トークンの間には必ず空白を入れる。
    // 空白なしでつなぐとトークンが 1 つにまとまり、SQL と認識されなくなることがある。
    const QUERY_TOKENS: &[&str] = &[
        "SELECT", "id", ",", "name", "FROM", "events", "WHERE", "id", "=", "1", "ORDER", "BY", "id",
    ];

    runner.run(256, |ctx| {
        let mut sql = String::new();
        for token in QUERY_TOKENS {
            sql.push_str(token);
            match noprop::sample_usize_in(ctx, 0..=4) {
                0 => sql.push(' '),
                1 => sql.push('\n'),
                2 => sql.push('\t'),
                3 => sql.push_str("  "),
                _ => sql.push_str("\n  "),
            }
        }
        let prefix = match noprop::sample_usize_in(ctx, 0..=3) {
            0 => "",
            1 => " ",
            2 => "\n",
            _ => "\n  ",
        };
        let suffix = match noprop::sample_usize_in(ctx, 0..=3) {
            0 => "",
            1 => " ",
            2 => "\n",
            _ => "\n  ",
        };
        let base_indent = "  ".repeat(noprop::sample_usize_in(ctx, 0..=3));
        let source = format!(
            "{base_indent}const sql = `{prefix}{sql}{suffix}`;\n"
        );
        let options = FormatOptions {
            indent_width: noprop::sample_usize_in(ctx, 0..=4),
            max_width: noprop::sample_usize_in(ctx, 0..=120),
        };

        let formatted =
            format_javascript(&source, &options).expect("テンプレートを含む JS は整形できる");
        let second =
            format_javascript(&formatted, &options).expect("整形結果も整形できる");

        assert_eq!(
            formatted, second,
            "2 回目の整形で結果が変わらない\n入力: {source:?}\nオプション: {options:?}"
        );
        if formatted != source {
            changed.set(changed.get() + 1);
        }
        let content = template_content(&formatted).expect("整形結果にテンプレートがある");
        if content.contains('\n') {
            multiline_output.set(multiline_output.get() + 1);
        }
        assert_eq!(
            token_signature(&sql),
            token_signature(content),
            "テンプレートの中の SQL の非空白トークンが変わらない\n入力: {source:?}\n出力: {formatted:?}\nオプション: {options:?}"
        );
        Ok(())
    })?;

    assert!(
        changed.get() > 0,
        "整形結果が変わった入力を一度も生成していない\n{runner}"
    );
    assert!(
        multiline_output.get() > 0,
        "複数行のテンプレートを一度も生成していない\n{runner}"
    );
    Ok(())
}

//! SQL フォーマッタのスナップショットテスト。
//!
//! 入力と期待する出力の組を insta のスナップショットで固定する。改行と
//! インデントの変更を意図的に行うときは、スナップショットを確認してから更新する。

use ake_sql_fmt::format::format_sql;
use ake_sql_fmt::options::FormatOptions;

/// 標準の設定を返す。
fn options() -> FormatOptions {
    FormatOptions::default()
}

#[test]
fn format_simple_select() {
    // 列を 1 行に残せる場合は SELECT の後ろに並べ、節ごとに改行する。
    let formatted = format_sql(
        "SELECT kind, count(*) AS n, sum(value) AS total FROM rtc_stats WHERE value > 10 GROUP BY kind ORDER BY kind",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_joins_and_subquery() {
    // JOIN は FROM と同じ位置に改行し、サブクエリは括弧の中で改行してインデントする。
    let formatted = format_sql(
        "SELECT e.id, l.label FROM (SELECT id FROM events WHERE id > 0) AS e LEFT JOIN labels AS l ON e.id = l.id WHERE l.label IS NOT NULL ORDER BY e.id",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_cte() {
    // WITH 句の本体は括弧の中で改行し、後続の CTE は同じ位置に並べる。
    let formatted = format_sql(
        "WITH recent AS (SELECT id, kind FROM events WHERE id > 3), labels AS (SELECT id, label FROM labels) SELECT recent.id, labels.label FROM recent JOIN labels ON recent.id = labels.id ORDER BY recent.id",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_case() {
    // CASE は WHEN と ELSE を改行し、END で元の位置へ戻す。
    let formatted = format_sql(
        "SELECT id, CASE WHEN value IS NULL THEN 'missing' WHEN value > 30 THEN 'high' ELSE 'low' END AS label FROM events ORDER BY id",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_simple_case() {
    // 単純 CASE は CASE の後ろに対象の式を置き、WHEN を改行する。
    let formatted = format_sql(
        "SELECT id, CASE kind WHEN 'audio' THEN 1 ELSE 0 END AS is_audio FROM events",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_where_boolean_operators() {
    // 長い WHERE は AND と OR の前で改行し、継続行をインデントする。
    let options = FormatOptions {
        indent_width: 2,
        max_width: 60,
    };
    let formatted = format_sql(
        "SELECT id FROM events WHERE value > 10 AND kind = 'audio' AND (label = 'a' OR label = 'b') OR id < 0 ORDER BY id",
        &options,
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_between_keeps_its_and() {
    // BETWEEN の中の AND では改行せず、条件を区切る AND だけを改行する。
    let options = FormatOptions {
        indent_width: 2,
        max_width: 40,
    };
    let formatted = format_sql(
        "SELECT id FROM events WHERE value BETWEEN 1 AND 5 AND kind = 'audio' ORDER BY id",
        &options,
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_comments() {
    // 行コメントとブロックコメントを残す。
    let formatted = format_sql(
        "SELECT id, -- 識別子\n value /* 値 */ FROM events WHERE value > 1 -- 条件\nORDER BY id",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_duckdb_expressions() {
    // :: のキャスト、配列、ウィンドウ関数、文字列リテラルを壊さない。
    let formatted = format_sql(
        "SELECT id, CAST(value AS BIGINT) AS value, payload->>'name' AS name, count(*) OVER (PARTITION BY kind ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM read_parquet(['events.parquet']) WHERE name LIKE 'a%' GROUP BY 1, 2, 3 ORDER BY 1",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_multiple_statements() {
    // セミコロンで区切った文はそれぞれ改行して整形する。
    let formatted = format_sql(
        "SELECT id FROM events; SELECT kind, count(*) AS n FROM events GROUP BY kind;",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_create_view_as_select() {
    // SELECT 以外の文でも、深さ 0 の SELECT 以降は SELECT として整形する。
    let formatted = format_sql(
        "CREATE OR REPLACE VIEW events_view AS SELECT id, kind FROM events WHERE id > 0",
        &options(),
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_select_list_breaks_when_too_long() {
    // 選択リストが最大幅に収まらない場合は列ごとに改行する。
    let options = FormatOptions {
        indent_width: 2,
        max_width: 40,
    };
    let formatted = format_sql(
        "SELECT first_column, second_column, third_column, fourth_column FROM events",
        &options,
    )
    .expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_is_idempotent() {
    // 整形結果をもう一度整形しても変わらない。
    let input = "SELECT kind, count(*) AS n, sum(value) AS total FROM rtc_stats WHERE value > 10 GROUP BY kind ORDER BY kind";
    let once = format_sql(input, &options()).expect("整形できる");
    let twice = format_sql(&once, &options()).expect("整形できる");
    assert_eq!(once, twice, "2 回目の整形で結果が変わらない");
}

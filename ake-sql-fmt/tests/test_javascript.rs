//! JavaScript に埋め込まれた SQL の整形のスナップショットテスト。
//!
//! テンプレートリテラルの中の SQL だけを整形し、JavaScript のコードと `${...}` の
//! 補間は変えないことを確かめる。

use ake_sql_fmt::format::format_javascript;
use ake_sql_fmt::options::FormatOptions;

/// 標準の設定を返す。
fn options() -> FormatOptions {
    FormatOptions::default()
}

#[test]
fn format_query_template() {
    // store.query(`...`) の SQL を整形し、JavaScript のインデントに合わせる。
    let source = "async function load() {\n  const result = await store.query(`SELECT kind, count(*) AS n FROM events WHERE value > 10 GROUP BY kind ORDER BY kind`);\n  return result;\n}\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_sql_property_template() {
    // オブジェクトの sql プロパティに書いたテンプレートも整形する。
    let source =
        "const query = {\n  sql: `SELECT id, name FROM users WHERE id > 1 ORDER BY id`,\n};\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_template_with_interpolation() {
    // ${...} の補間は SQL として解釈せず、元の文字列のまま残す。
    let source = "const sql = `SELECT id, ${column} AS value FROM events WHERE kind = '${kind}' AND id > ${minimum} ORDER BY id`;\nstore.query(sql);\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_tagged_template() {
    // sql`...` のようにタグを付けたテンプレートも対象にする。
    let source = "const query = sql`SELECT kind, count(*) AS n FROM events GROUP BY kind`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_simple_query_without_punctuation() {
    // 記号を含まない短い問い合わせでも、SELECT と FROM の大文字小文字が
    // そろっていれば SQL として整形する。
    let source = "const sql = `SELECT id FROM events`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_lowercase_query_with_punctuation() {
    // 大文字小文字が混ざっていても、カンマなどの SQL らしい記号があれば整形する。
    let source = "const sql = `select id, name from events where id > 1`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_mixed_case_query_with_punctuation() {
    // SELECT と FROM の大文字小文字が混ざっていても、カンマがあれば SQL とみなす。
    let source = "const sql = `select id, name FROM events`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_template_starting_with_comment() {
    // SQL のコメントから始まるテンプレートも、コメントを残して整形する。
    let source = "const sql = `\n  -- 最近のイベント\n  SELECT id FROM events\n`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn skip_glued_interpolation() {
    // 数値に隙間なく続く補間は、マーカーが数値の一部になるため触らない。
    let source = "const sql = `SELECT id FROM events WHERE id = 1${suffix}`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn ignore_template_in_regex() {
    // 正規表現リテラルの中のバッククォートはテンプレートとして扱わない。
    let source = "const pattern = /`SELECT id FROM events`/u;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn keep_non_sql_template() {
    // SQL ではないテンプレートは変更しない。
    let source = "const message = `SELECT the best option from the list`;\nconst html = `<div>select a value from the menu</div>`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn ignore_template_in_string_and_comment() {
    // 文字列とコメントの中のバッククォートはテンプレートとして扱わない。
    let source = "const text = \"`SELECT id FROM events`\";\n// `SELECT id FROM events`\n/* `SELECT id FROM events` */\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn handle_nested_template_in_interpolation() {
    // 補間の中のテンプレートリテラルを壊さない。
    let source = "const sql = `SELECT id, ${label ?? `default`} AS label, count(*) AS n FROM events GROUP BY id, label`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn keep_existing_multiline_style() {
    // もともと複数行のテンプレートは、整形後も複数行のままにする。
    let source = "const sql = `\n  SELECT id\n  FROM events\n`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn skip_template_with_backslash() {
    // JS のエスケープを含むテンプレートは、中身を変えないように触らない。
    let source = "const sql = `SELECT 'line\\n' AS text, id FROM events`;\n";
    let formatted = format_javascript(source, &options()).expect("整形できる");
    insta::assert_snapshot!(formatted);
}

#[test]
fn format_javascript_is_idempotent() {
    // 整形結果をもう一度整形しても変わらない。
    let source = "const sql = `SELECT id, value FROM events WHERE id > 1`;\n";
    let once = format_javascript(source, &options()).expect("整形できる");
    let twice = format_javascript(&once, &options()).expect("整形できる");
    assert_eq!(once, twice, "2 回目の整形で結果が変わらない");
}

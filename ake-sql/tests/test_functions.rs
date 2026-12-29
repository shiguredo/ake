//! スカラー関数の統合テスト。
//!
//! 文字列関数、JSON 抽出関数、正規表現関数、`||` 演算子の結果と型を確かめる。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::QueryResult;
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn schema() -> TableSchema {
    TableSchema {
        name: String::from("events"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("kind"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("payload_json"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("blob"),
                data_type: Type::Binary,
                nullable: true,
            },
        ],
    }
}

fn input() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("Audio")),
                Value::Varchar(String::from(" first ")),
                Value::Varchar(String::from(
                    "{\"signaling\":{\"type\":\"offer\",\"codec\":\"opus\"},\"bytes\":120,\"ok\":true,\"none\":null,\"tags\":[\"a\",\"b\"]}",
                )),
                Value::Int32(10),
                Value::Binary(vec![b'a']),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("VIDEO")),
                Value::Null,
                Value::Varchar(String::from(
                    "{\"signaling\":{\"type\":\"answer\"},\"bytes\":80,\"ok\":false}",
                )),
                Value::Int32(20),
                Value::Binary(vec![b'b']),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("audio")),
                Value::Varchar(String::from("x,y")),
                Value::Varchar(String::from("not json")),
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("video")),
                Value::Varchar(String::from("a,b,c")),
                Value::Null,
                Value::Int32(30),
                Value::Binary(Vec::new()),
            ],
        ],
        &[
            Type::Int64,
            Type::Varchar,
            Type::Varchar,
            Type::Varchar,
            Type::Int32,
            Type::Binary,
        ],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "events", vec![input()], sql).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind(&schema(), &statement).expect_err("束縛できない").kind
}

fn run_error(sql: &str) -> ExecErrorKind {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "events", vec![input()], sql)
        .expect_err("実行できない")
        .kind
}

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
    );
}

#[test]
fn string_functions_handle_values_and_null() {
    // 文字列関数の基本の結果
    let result = run(
        "SELECT lower(kind), upper(kind), length(kind), split_part(label, ',', 2) FROM events ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("AUDIO")),
            Value::Varchar(String::from("VIDEO")),
            Value::Varchar(String::from("AUDIO")),
            Value::Varchar(String::from("VIDEO")),
        ],
    );
    assert_eq!(result.columns[1].data_type, Type::Varchar, "upper の型");
    assert_column(
        &result,
        2,
        &[
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
        ],
    );
    assert_eq!(result.columns[2].data_type, Type::Int64, "length の型");
    assert_column(
        &result,
        3,
        &[
            Value::Varchar(String::new()),
            Value::Null,
            Value::Varchar(String::from("y")),
            Value::Varchar(String::from("b")),
        ],
    );

    // NULL の引数は NULL を返す
    let result = run(
        "SELECT lower(NULL), upper(NULL), length(NULL), split_part(NULL, ',', 1) FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Null]);
    assert_column(&result, 1, &[Value::Null]);
    assert_column(&result, 2, &[Value::Null]);
    assert_column(&result, 3, &[Value::Null]);
}

#[test]
fn string_functions_work_in_group_by() {
    // スカラー関数の結果でグループ化できる
    let result =
        run("SELECT lower(kind) AS k, count(*) AS n FROM events GROUP BY lower(kind) ORDER BY k");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(2)]);
}

#[test]
fn split_part_handles_negative_and_empty_delimiters() {
    // 負の添字と空の区切り文字
    let result = run(
        "SELECT split_part(label, ',', -1), split_part(kind, '', 1), split_part(label, ',', 0) FROM events ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from(" first ")),
            Value::Null,
            Value::Varchar(String::from("y")),
            Value::Varchar(String::from("c")),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("A")),
            Value::Varchar(String::from("V")),
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("v")),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Varchar(String::new()),
            Value::Null,
            Value::Varchar(String::new()),
            Value::Varchar(String::new()),
        ],
    );
}

#[test]
fn string_functions_reject_wrong_argument_types() {
    // 文字列関数は文字列以外の引数を拒否する
    assert_eq!(
        bind_error("SELECT lower(id) FROM events"),
        BindErrorKind::Type,
        "lower に整数を渡す"
    );
    assert_eq!(
        bind_error("SELECT length(id) FROM events"),
        BindErrorKind::Type,
        "length に整数を渡す"
    );
    assert_eq!(
        bind_error("SELECT split_part(kind, ',', 1.5) FROM events"),
        BindErrorKind::Type,
        "split_part の添字に DECIMAL を渡す"
    );
}

#[test]
fn concat_operator_handles_strings_and_scalars() {
    // 文字列とスカラーの連結
    let result = run(
        "SELECT 'a' || 1 + 2, kind || ':' || CAST(id AS VARCHAR), 'a' || value FROM events ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("a3")),
            Value::Varchar(String::from("a3")),
            Value::Varchar(String::from("a3")),
            Value::Varchar(String::from("a3")),
        ],
    );
    assert_eq!(result.columns[0].data_type, Type::Varchar, "連結の型");
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("Audio:1")),
            Value::Varchar(String::from("VIDEO:2")),
            Value::Varchar(String::from("audio:3")),
            Value::Varchar(String::from("video:4")),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Varchar(String::from("a10")),
            Value::Varchar(String::from("a20")),
            Value::Null,
            Value::Varchar(String::from("a30")),
        ],
    );

    // 小数リテラルも文字列として連結できる
    let result = run("SELECT 'a' || 1.5 AS x FROM events WHERE id = 1");
    assert_column(&result, 0, &[Value::Varchar(String::from("a1.5"))]);

    // 比較より連結が強く、加算より連結が弱い
    let result = run("SELECT 'a' || 'b' = 'ab' AS x FROM events WHERE id = 1");
    assert_column(&result, 0, &[Value::Boolean(true)]);
}

#[test]
fn concat_operator_rejects_unsupported_operands() {
    // 浮動小数点は連結に使わない
    assert_eq!(
        bind_error("SELECT 'a' || CAST(1.5 AS DOUBLE) FROM events"),
        BindErrorKind::Type,
        "DOUBLE の連結を拒否する"
    );
    assert_eq!(
        bind_error("SELECT kind || blob FROM events"),
        BindErrorKind::Type,
        "文字列とバイト列の連結を拒否する"
    );
}

#[test]
fn concat_operator_concatenates_binary_values() {
    // バイト列どうしはバイト列として連結する
    let result = run("SELECT blob || blob FROM events WHERE id = 1");
    assert_column(&result, 0, &[Value::Binary(vec![b'a', b'a'])]);
    assert_eq!(
        result.columns[0].data_type,
        Type::Binary,
        "バイト列の連結の型"
    );
}

#[test]
fn json_extract_functions_extract_values() {
    // JSON から文字列と JSON を取り出す
    let result = run(
        "SELECT json_extract_string(payload_json, '$.signaling.type'), json_extract(payload_json, '$.signaling'), json_extract_string(payload_json, '$.bytes'), json_extract_string(payload_json, '$.none'), json_extract(payload_json, '$.none') FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("offer"))]);
    assert_column(
        &result,
        1,
        &[Value::Varchar(String::from(
            "{\"type\":\"offer\",\"codec\":\"opus\"}",
        ))],
    );
    assert_column(&result, 2, &[Value::Varchar(String::from("120"))]);
    assert_column(&result, 3, &[Value::Null]);
    assert_column(&result, 4, &[Value::Varchar(String::from("null"))]);
    assert_eq!(result.columns[0].data_type, Type::Varchar, "JSON 関数の型");

    // 欠けたパスと JSON null の入力
    let result = run(
        "SELECT json_extract_string(payload_json, '$.missing'), json_extract_string(payload_json, '$.signaling.type') FROM events WHERE id = 2",
    );
    assert_column(&result, 0, &[Value::Null]);
    assert_column(&result, 1, &[Value::Varchar(String::from("answer"))]);
}

#[test]
fn json_extract_functions_support_pointer_and_index_paths() {
    // JSON Pointer と配列添字
    let result = run(
        "SELECT json_extract(payload_json, '/signaling/codec'), json_extract_string(payload_json, '$.tags[0]'), json_extract_string(payload_json, '$.tags[#-1]'), json_extract_string(payload_json, '$.tags[-1]') FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("\"opus\""))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 2, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 3, &[Value::Varchar(String::from("b"))]);

    // 整数の添字と JSON の配列のルート
    let result = run(
        "SELECT json_extract_string('[10,20,30]', 1), json_extract_string('[10,20,30]', -1) FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("20"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("30"))]);
}

#[test]
fn json_arrow_operators_extract_values() {
    // JSON の矢印演算子
    let result = run(
        "SELECT payload_json ->> '$.signaling.type', payload_json -> '$.signaling', payload_json -> '$.signaling' ->> '$.type', payload_json ->> '$.bytes' FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("offer"))]);
    assert_column(
        &result,
        1,
        &[Value::Varchar(String::from(
            "{\"type\":\"offer\",\"codec\":\"opus\"}",
        ))],
    );
    assert_column(&result, 2, &[Value::Varchar(String::from("offer"))]);
    assert_column(&result, 3, &[Value::Varchar(String::from("120"))]);
    assert_eq!(result.columns[1].data_type, Type::Varchar, "矢印演算子の型");

    // 連結より矢印が強く、加算より矢印が弱い
    let result = run("SELECT 'a' || payload_json ->> '$.bytes' FROM events WHERE id = 1");
    assert_column(&result, 0, &[Value::Varchar(String::from("a120"))]);
}

#[test]
fn json_extract_functions_report_invalid_input_at_runtime() {
    // 壊れた JSON と未対応のパスは実行時エラー
    assert_eq!(
        run_error("SELECT json_extract_string(payload_json, '$.a') FROM events WHERE id = 3"),
        ExecErrorKind::InvalidInput,
        "壊れた JSON"
    );
    assert_eq!(
        run_error("SELECT json_extract_string(payload_json, '$.tags[*]') FROM events WHERE id = 1"),
        ExecErrorKind::InvalidInput,
        "ワイルドカードのパス"
    );
    assert_eq!(
        bind_error("SELECT json_extract_string(payload_json, true) FROM events"),
        BindErrorKind::Type,
        "真偽値のパスを拒否する"
    );
}

#[test]
fn regexp_functions_and_operators_match_strings() {
    // 正規表現関数と演算子
    let result = run(
        "SELECT regexp_matches(kind, 'audio', 'i'), regexp_full_match(kind, 'audio', 'i'), kind ~ 'audio', kind ~* 'audio', kind !~ 'audio', kind !~* 'audio' FROM events ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
        ],
    );
    assert_eq!(result.columns[0].data_type, Type::Boolean, "正規表現の型");
    assert_column(
        &result,
        2,
        &[
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
        ],
    );
    assert_column(
        &result,
        3,
        &[
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
        ],
    );
    assert_column(
        &result,
        4,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(true),
        ],
    );
    assert_column(
        &result,
        5,
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(true),
        ],
    );
}

#[test]
fn regexp_functions_report_invalid_patterns_and_options() {
    // 不正なパターンとオプションは実行時エラー
    assert_eq!(
        run_error("SELECT regexp_matches(kind, '[') FROM events"),
        ExecErrorKind::InvalidInput,
        "不正なパターン"
    );
    assert_eq!(
        run_error("SELECT regexp_matches(kind, 'a', 'g') FROM events"),
        ExecErrorKind::InvalidInput,
        "regexp_matches で使えないオプション"
    );
    assert_eq!(
        run_error("SELECT regexp_matches(kind, 'a', NULL) FROM events"),
        ExecErrorKind::InvalidInput,
        "NULL のオプション"
    );
    assert_eq!(
        bind_error("SELECT regexp_matches(kind, 'a', 1) FROM events"),
        BindErrorKind::Type,
        "整数のオプションを拒否する"
    );
    assert_eq!(
        bind_error("SELECT regexp_matches(id, 'a') FROM events"),
        BindErrorKind::Type,
        "整数の入力を拒否する"
    );
    assert_eq!(
        bind_error("SELECT regexp_extract(kind, 'audio', id) FROM events"),
        BindErrorKind::Type,
        "定数でないグループ番号を拒否する"
    );
    assert_eq!(
        run_error("SELECT regexp_extract(kind, '(a)', 10) FROM events"),
        ExecErrorKind::InvalidInput,
        "範囲外のグループ番号"
    );
}

#[test]
fn regexp_extract_returns_captured_groups() {
    // グループの指定とオプション
    let result = run(
        "SELECT regexp_extract(kind, 'audio', 'i'), regexp_extract('offer-123', 'offer-([0-9]+)', 1), regexp_extract('offer-123', 'offer-([0-9]+)', 0), regexp_extract('no', 'offer-([0-9]+)', 1), regexp_extract('abc', '(a)(b)', 2) FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("Audio"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("123"))]);
    assert_column(&result, 2, &[Value::Varchar(String::from("offer-123"))]);
    assert_column(&result, 3, &[Value::Varchar(String::new())]);
    assert_column(&result, 4, &[Value::Varchar(String::from("b"))]);
    assert_eq!(
        result.columns[0].data_type,
        Type::Varchar,
        "regexp_extract の型"
    );
}

#[test]
fn regexp_replace_replaces_and_expands_groups() {
    // regexp_replace の既定の置換、g オプション、グループ参照
    let result = run(
        "SELECT regexp_replace(kind, 'a', 'A'), regexp_replace('hello', '[lo]', '-'), regexp_replace('hello', '[lo]', '-', 'g'), regexp_replace('abc', '(a)(b)', '\\2\\1') FROM events WHERE id = 1",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("Audio"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("he-lo"))]);
    assert_column(&result, 2, &[Value::Varchar(String::from("he---"))]);
    assert_column(&result, 3, &[Value::Varchar(String::from("bac"))]);
    assert_eq!(
        result.columns[0].data_type,
        Type::Varchar,
        "regexp_replace の型"
    );
}

#[test]
fn regexp_replace_reports_invalid_replacements_and_options() {
    // 不正な置換文字列とオプションは実行時エラー
    assert_eq!(
        run_error("SELECT regexp_replace(kind, 'a', '\\2') FROM events"),
        ExecErrorKind::InvalidInput,
        "存在しないグループへの参照"
    );
    assert_eq!(
        run_error("SELECT regexp_replace(kind, 'a', '\\') FROM events"),
        ExecErrorKind::InvalidInput,
        "末尾のバックスラッシュ"
    );
    assert_eq!(
        run_error("SELECT regexp_replace(kind, 'a', 'X', 'k') FROM events"),
        ExecErrorKind::InvalidInput,
        "regexp_replace で使えないオプション"
    );
    assert_eq!(
        bind_error("SELECT regexp_replace(kind, 'a', id) FROM events"),
        BindErrorKind::Type,
        "整数の置換文字列を拒否する"
    );
}

#[test]
fn regexp_extract_all_returns_a_list() {
    // 一致したグループを LIST で返し、UNNEST で行へ展開できる
    let result = run(
        "SELECT regexp_extract_all('Peter: 33, Paul:14', '(\\w+):\\s*(\\d+)', 2), regexp_extract_all('4', '(x)?(4)', 1), regexp_extract_all('abc', '[0-9]') FROM events WHERE id = 1",
    );
    assert_eq!(
        result.columns[0].data_type,
        Type::List(ake_sql::types::ListElement::Varchar),
        "regexp_extract_all の型"
    );
    assert_column(
        &result,
        0,
        &[Value::List {
            element_type: ake_sql::types::ListElement::Varchar,
            values: vec![
                Value::Varchar(String::from("33")),
                Value::Varchar(String::from("14")),
            ],
        }],
    );
    assert_column(
        &result,
        1,
        &[Value::List {
            element_type: ake_sql::types::ListElement::Varchar,
            values: vec![Value::Null],
        }],
    );
    assert_column(
        &result,
        2,
        &[Value::List {
            element_type: ake_sql::types::ListElement::Varchar,
            values: Vec::new(),
        }],
    );

    let result = run(
        "SELECT u.value FROM events, UNNEST(regexp_extract_all(kind, '(a)(u)', 2)) AS u(value) ORDER BY u.value",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("u"))]);
}

#[test]
fn regexp_extract_all_reports_invalid_group_and_options() {
    // グループの範囲外と、3 番目に文字列を渡した場合の曖昧さを拒否する
    assert_eq!(
        run_error("SELECT regexp_extract_all(kind, 'a', 10) FROM events"),
        ExecErrorKind::InvalidInput,
        "存在しないグループ"
    );
    assert_eq!(
        run_error("SELECT regexp_extract_all(kind, 'a', 0, 'g') FROM events"),
        ExecErrorKind::InvalidInput,
        "使えないオプション"
    );
    assert_eq!(
        bind_error("SELECT regexp_extract_all(kind, 'a', 'i') FROM events"),
        BindErrorKind::Type,
        "3 番目の文字列は group と options のどちらとも解釈しない"
    );
}

#[test]
fn scalar_functions_work_in_where_and_having() {
    // WHERE と HAVING でスカラー関数を使える
    let result = run("SELECT id FROM events WHERE lower(kind) = 'audio' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    let result = run(
        "SELECT lower(kind) AS k FROM events GROUP BY lower(kind) HAVING length(lower(kind)) = 5 ORDER BY k",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
}

//! 式の統合テスト。
//!
//! CASE、COALESCE、CAST、LIKE の結果と型、集計やウィンドウとの併用を確かめる。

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
                nullable: false,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("score"),
                data_type: Type::Float32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("flag"),
                data_type: Type::Boolean,
                nullable: true,
            },
            ColumnDef {
                name: String::from("big"),
                data_type: Type::Int64,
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
                Value::Varchar(String::from("audio")),
                Value::Int32(10),
                Value::Float32(0.5),
                Value::Boolean(true),
                Value::Int64(100),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("audio")),
                Value::Int32(20),
                Value::Float32(1.5),
                Value::Boolean(false),
                Value::Int64(200),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("video")),
                Value::Int32(30),
                Value::Float32(2.5),
                Value::Boolean(true),
                Value::Int64(300),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("video")),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(400),
            ],
        ],
        &[
            Type::Int64,
            Type::Varchar,
            Type::Int32,
            Type::Float32,
            Type::Boolean,
            Type::Int64,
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
fn case_selects_the_first_matching_branch() {
    // 検索 CASE は条件を上から順に評価し、最初に真になった結果を返す
    let result = run(
        "SELECT id, CASE WHEN value IS NULL THEN 'missing' WHEN value > 20 THEN 'high' ELSE 'low' END AS label FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("low")),
            Value::Varchar(String::from("low")),
            Value::Varchar(String::from("high")),
            Value::Varchar(String::from("missing")),
        ],
    );

    // 単純 CASE は対象と WHEN の値を等値比較する
    let result = run(
        "SELECT id, CASE kind WHEN 'audio' THEN 1 WHEN 'video' THEN 2 ELSE 0 END AS k FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int32(1),
            Value::Int32(1),
            Value::Int32(2),
            Value::Int32(2),
        ],
    );

    // ELSE がない場合は NULL を返す
    let result = run("SELECT id, CASE WHEN id > 3 THEN 'big' END AS label FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Varchar(String::from("big")),
        ],
    );

    // 単純 CASE の対象が NULL の場合はどの WHEN にも一致しない
    let result =
        run("SELECT CASE NULL WHEN NULL THEN 'yes' ELSE 'no' END AS x FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Varchar(String::from("no"))]);
}

#[test]
fn case_and_coalesce_use_a_common_type() {
    // CASE の結果は共通型に揃う
    let result = run(
        "SELECT id, CASE WHEN id > 3 THEN CAST(1 AS BIGINT) ELSE 2 END AS n FROM events ORDER BY id",
    );
    assert_eq!(result.columns[1].data_type, Type::Int64, "CASE の型");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(1),
        ],
    );

    // COALESCE の結果も共通型に揃う
    let result = run("SELECT COALESCE(value, 0) AS v FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Int32, "COALESCE の型");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(10),
            Value::Int32(20),
            Value::Int32(30),
            Value::Int32(0),
        ],
    );

    let result = run("SELECT COALESCE(value, CAST(0 AS BIGINT)) AS v FROM events ORDER BY id");
    assert_eq!(
        result.columns[0].data_type,
        Type::Int64,
        "COALESCE の型は BIGINT"
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(10),
            Value::Int64(20),
            Value::Int64(30),
            Value::Int64(0),
        ],
    );
}

#[test]
fn coalesce_returns_the_first_non_null() {
    // 先頭から評価し、最初の非 NULL を返す
    let result = run("SELECT COALESCE(NULL, kind, 'x') AS k FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
            Value::Varchar(String::from("video")),
        ],
    );

    // すべて NULL の場合は NULL を返す
    let result = run("SELECT COALESCE(NULL, NULL) AS x FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Null, "すべて NULL の型");
    assert_column(
        &result,
        0,
        &[Value::Null, Value::Null, Value::Null, Value::Null],
    );
}

#[test]
fn cast_converts_between_ake_types() {
    // 整数の拡大、文字列化、真偽値化
    let result = run("SELECT CAST(value AS BIGINT) AS v FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Int64, "BIGINT の型");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(10),
            Value::Int64(20),
            Value::Int64(30),
            Value::Null,
        ],
    );

    let result = run("SELECT CAST(id AS VARCHAR) AS v FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Varchar, "VARCHAR の型");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("1")),
            Value::Varchar(String::from("2")),
            Value::Varchar(String::from("3")),
            Value::Varchar(String::from("4")),
        ],
    );

    let result = run("SELECT CAST(flag AS INTEGER) AS v FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Int32, "INTEGER の型");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(1),
            Value::Int32(0),
            Value::Int32(1),
            Value::Null,
        ],
    );

    let result = run("SELECT CAST(big AS BOOLEAN) AS v FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
        ],
    );

    // 文字列からの変換
    let result = run("SELECT CAST('123' AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Int32(123)]);
    let result = run("SELECT CAST('1.5' AS DOUBLE) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Float64(1.5)]);
    let result = run("SELECT CAST('true' AS BOOLEAN) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Boolean(true)]);

    // NULL は型変換しても NULL のまま
    let result = run("SELECT CAST(NULL AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);

    // 小数部分は 0 から遠い方へ丸める
    let result = run(
        "SELECT CAST(1.5 AS INTEGER) AS a, CAST(2.5 AS INTEGER) AS b, CAST(-1.5 AS INTEGER) AS c FROM events LIMIT 1",
    );
    assert_column(&result, 0, &[Value::Int32(2)]);
    assert_column(&result, 1, &[Value::Int32(3)]);
    assert_column(&result, 2, &[Value::Int32(-2)]);
    let result = run("SELECT CAST(score AS INTEGER) AS v FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(0),
            Value::Int32(2),
            Value::Int32(2),
            Value::Null,
        ],
    );

    // 浮動小数点の幅の変換
    let result = run("SELECT CAST(1.5 AS FLOAT) AS v FROM events LIMIT 1");
    assert_eq!(result.columns[0].data_type, Type::Float32, "FLOAT の型");
    assert_column(&result, 0, &[Value::Float32(1.5)]);
}

#[test]
fn cast_reports_invalid_text_and_overflow() {
    // 数値でない文字列は型エラーになる
    assert_eq!(
        run_error("SELECT CAST(kind AS INTEGER) AS v FROM events"),
        ExecErrorKind::Type,
        "数値でない文字列の変換"
    );
    assert_eq!(
        run_error("SELECT CAST('abc' AS BOOLEAN) AS v FROM events LIMIT 1"),
        ExecErrorKind::Type,
        "真偽値でない文字列の変換"
    );
    assert_eq!(
        run_error("SELECT CAST('1.5' AS INTEGER) AS v FROM events LIMIT 1"),
        ExecErrorKind::Type,
        "整数でない文字列の変換"
    );
    // 範囲を超える変換はオーバーフローになる
    assert_eq!(
        run_error("SELECT CAST(3000000000 AS INTEGER) AS v FROM events LIMIT 1"),
        ExecErrorKind::Overflow,
        "INTEGER の範囲を超える変換"
    );
    assert_eq!(
        run_error("SELECT CAST(CAST('inf' AS DOUBLE) AS INTEGER) AS v FROM events LIMIT 1"),
        ExecErrorKind::Overflow,
        "無限大の整数変換"
    );
}

#[test]
fn cast_rejects_unsupported_conversions() {
    // 浮動小数点から文字列への変換は未対応である
    assert_eq!(
        bind_error("SELECT CAST(score AS VARCHAR) FROM events"),
        BindErrorKind::Type,
        "浮動小数点から文字列への変換を拒否する"
    );
}

#[test]
fn try_cast_converts_valid_values_and_returns_null_on_failure() {
    // 変換できる値は CAST と同じく変換する
    let result = run("SELECT TRY_CAST('123' AS INTEGER) AS v FROM events LIMIT 1");
    assert_eq!(result.columns[0].data_type, Type::Int32, "TRY_CAST の型");
    assert_column(&result, 0, &[Value::Int32(123)]);

    let result = run("SELECT TRY_CAST(flag AS INTEGER) AS v FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(1),
            Value::Int32(0),
            Value::Int32(1),
            Value::Null,
        ],
    );

    // 変換できない文字列は NULL になる
    let result = run("SELECT TRY_CAST(kind AS INTEGER) AS v FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Null, Value::Null, Value::Null, Value::Null],
    );
    let result = run("SELECT TRY_CAST('abc' AS BOOLEAN) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);
    let result = run("SELECT TRY_CAST('1.5' AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);

    // 範囲を超える変換も NULL になる
    let result = run("SELECT TRY_CAST(3000000000 AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);
    let result = run("SELECT TRY_CAST(CAST('inf' AS DOUBLE) AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);

    // NULL は NULL のまま
    let result = run("SELECT TRY_CAST(NULL AS INTEGER) AS v FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);

    // 内側の式の評価エラーは TRY_CAST が飲み込まない
    assert_eq!(
        run_error("SELECT TRY_CAST(CAST('abc' AS INTEGER) AS BIGINT) AS v FROM events LIMIT 1"),
        ExecErrorKind::Type,
        "TRY_CAST の内側の変換エラー"
    );

    // 未対応の変換は CAST と同じく束縛時に拒否する
    assert_eq!(
        bind_error("SELECT TRY_CAST(score AS VARCHAR) FROM events"),
        BindErrorKind::Type,
        "TRY_CAST の未対応の変換"
    );
}

#[test]
fn like_matches_percent_and_underscore() {
    // % は任意の長さ、_ は 1 文字に一致する
    let result = run("SELECT id FROM events WHERE kind LIKE 'a%' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);

    let result = run("SELECT id FROM events WHERE kind LIKE 'a___o' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);

    let result = run("SELECT id FROM events WHERE kind LIKE '%u%' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);

    // LIKE は大文字小文字を区別し、ILIKE は区別しない
    let result = run("SELECT id FROM events WHERE kind LIKE 'A%' ORDER BY id");
    assert_eq!(result.row_count, 0, "LIKE は大文字小文字を区別する");
    let result = run("SELECT id FROM events WHERE kind ILIKE 'A%' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);

    // NOT LIKE と NOT ILIKE
    let result = run("SELECT id FROM events WHERE kind NOT LIKE 'a%' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(4)]);
    let result = run("SELECT id FROM events WHERE kind NOT ILIKE 'A%' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(4)]);

    // パターンが NULL の場合は NULL になる
    let result = run("SELECT kind LIKE NULL AS m FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Null, Value::Null, Value::Null, Value::Null],
    );
}

#[test]
fn like_rejects_non_string_operands() {
    // 左辺とパターンは文字列でなければならない
    assert_eq!(
        bind_error("SELECT value LIKE '1%' FROM events"),
        BindErrorKind::Type,
        "数値の LIKE を拒否する"
    );
    assert_eq!(
        bind_error("SELECT kind LIKE 1 FROM events"),
        BindErrorKind::Type,
        "数値のパターンを拒否する"
    );
}

#[test]
fn case_conditions_require_boolean() {
    // 検索 CASE の条件は真偽値でなければならない
    assert_eq!(
        bind_error("SELECT CASE WHEN value THEN 1 ELSE 0 END FROM events"),
        BindErrorKind::Type,
        "数値の条件を拒否する"
    );
}

#[test]
fn case_and_coalesce_reject_incompatible_types() {
    // 共通型がない結果の組は束縛できない
    assert_eq!(
        bind_error("SELECT CASE WHEN id > 1 THEN value ELSE kind END FROM events"),
        BindErrorKind::Type,
        "共通型がない CASE を拒否する"
    );
    assert_eq!(
        bind_error("SELECT COALESCE(value, kind) FROM events"),
        BindErrorKind::Type,
        "共通型がない COALESCE を拒否する"
    );
}

#[test]
fn case_and_coalesce_work_with_aggregates() {
    // 集計の引数に CASE と COALESCE を書ける
    let result = run(
        "SELECT kind, sum(CASE WHEN value > 20 THEN value ELSE 0 END) AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int128(0), Value::Int128(30)]);

    let result = run(
        "SELECT kind, COALESCE(sum(value), 0) AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int128(30), Value::Int128(30)]);
}

#[test]
fn case_works_with_window_functions() {
    // ウィンドウ関数の結果を CASE の条件に使える
    let result = run(
        "SELECT id, CASE WHEN row_number() OVER (ORDER BY id) = 1 THEN 'first' ELSE 'other' END AS label FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("first")),
            Value::Varchar(String::from("other")),
            Value::Varchar(String::from("other")),
            Value::Varchar(String::from("other")),
        ],
    );
}

#[test]
fn is_distinct_from_handles_nulls_and_values() {
    // NULL を含めて値が異なるかを判定する
    let result = run("SELECT value IS DISTINCT FROM 10 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
        ],
    );
    let result = run("SELECT value IS NOT DISTINCT FROM 10 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Boolean(false),
        ],
    );
    let result = run("SELECT value IS DISTINCT FROM NULL FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(false),
        ],
    );
    let result =
        run("SELECT id, NULL IS DISTINCT FROM NULL AS same FROM events ORDER BY id LIMIT 1");
    assert_column(&result, 1, &[Value::Boolean(false)]);
    let result =
        run("SELECT id, NULL IS NOT DISTINCT FROM NULL AS same FROM events ORDER BY id LIMIT 1");
    assert_column(&result, 1, &[Value::Boolean(true)]);
    let result = run("SELECT id, 1 IS DISTINCT FROM 1.0 AS same FROM events ORDER BY id LIMIT 1");
    assert_column(&result, 1, &[Value::Boolean(false)]);

    // WHERE でも NULL を安全に比較できる
    let result = run("SELECT id FROM events WHERE value IS DISTINCT FROM 10 ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Int64(2), Value::Int64(3), Value::Int64(4)],
    );
}

#[test]
fn string_agg_rejects_non_constant_or_non_string_separator() {
    // 区切り文字は VARCHAR の定数式でなければならない
    assert_eq!(
        bind_error("SELECT string_agg(kind, kind) FROM events"),
        BindErrorKind::Type,
        "定数でない区切り文字を拒否する"
    );
    assert_eq!(
        bind_error("SELECT string_agg(kind, 1) FROM events"),
        BindErrorKind::Type,
        "文字列でない区切り文字を拒否する"
    );
}

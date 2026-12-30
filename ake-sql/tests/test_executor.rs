//! executor の統合テスト。
//!
//! パーサー、binder、executor を公開 API でつないで、DuckDB の挙動に合わせた
//! 結果を確かめる。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::bind;
use ake_sql::decimal::Decimal;
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::{QueryResult, StreamingQuery, execute, is_streamable_plan};
use ake_sql::optimize::optimize_plan;
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn column_types() -> [Type; 6] {
    [
        Type::Int64,
        Type::Varchar,
        Type::Int32,
        Type::Float32,
        Type::Boolean,
        Type::Int64,
    ]
}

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

fn rows() -> Vec<Vec<Value>> {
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
    ]
}

fn input() -> Batch {
    Batch::from_rows(rows(), &column_types()).expect("バッチを作れる")
}

fn empty_input() -> Batch {
    Batch::from_rows(Vec::new(), &column_types()).expect("空のバッチを作れる")
}

fn run_with_schema(sql: &str, schema: &TableSchema, batches: Vec<Batch>) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(schema, &statement).expect("束縛できる");
    execute(&plan, batches).expect("実行できる")
}

fn run_with(sql: &str, batches: Vec<Batch>) -> QueryResult {
    run_with_schema(sql, &schema(), batches)
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "events", vec![input()], sql).expect("実行できる")
}

fn run_error(sql: &str) -> ExecErrorKind {
    let schema = schema();
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema, &statement).expect("束縛できる");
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
fn selects_columns_and_filters_rows() {
    // カラムの選択と WHERE の絞り込み
    let result = run("SELECT id, kind FROM events ORDER BY id");
    assert_eq!(result.row_count, 4, "4 行");
    assert_eq!(result.columns[0].name, "id", "1 列目の名前");
    assert_eq!(result.columns[0].data_type, Type::Int64, "1 列目の型");
    assert_eq!(result.columns[1].name, "kind", "2 列目の名前");
    assert_eq!(result.columns[1].data_type, Type::Varchar, "2 列目の型");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events WHERE kind = 'audio' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
    let result = run("SELECT id FROM events WHERE value > 10 ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
    let result = run("SELECT id FROM events WHERE value IS NULL");
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run("SELECT id FROM events WHERE flag ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    let result = run("SELECT id FROM events WHERE NOT flag ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2)]);
    let result = run("SELECT id FROM events WHERE flag IS NULL");
    assert_column(&result, 0, &[Value::Int64(4)]);
}

#[test]
fn evaluates_in_and_between() {
    // IN と BETWEEN の NULL を含む挙動
    let result = run("SELECT id FROM events WHERE value IN (10, 30) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    let result = run("SELECT id FROM events WHERE value NOT IN (10, 30) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2)]);
    let result = run("SELECT id FROM events WHERE value IN (10, NULL) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1)]);
    let result = run("SELECT id FROM events WHERE value NOT IN (10, NULL) ORDER BY id");
    assert_column(&result, 0, &[]);
    let result = run("SELECT id FROM events WHERE value BETWEEN 10 AND 20 ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
    let result = run("SELECT id FROM events WHERE value NOT BETWEEN 10 AND 20 ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(3)]);
}

#[test]
fn evaluates_boolean_logic() {
    // 三値論理
    let result = run("SELECT flag AND value > 10 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Null,
        ],
    );
    let result = run("SELECT flag OR value > 10 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Null,
        ],
    );
    let result = run("SELECT NOT flag FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Null,
        ],
    );
    let result = run("SELECT value IN (10, NULL) FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Boolean(true), Value::Null, Value::Null, Value::Null],
    );
    let result = run("SELECT value NOT IN (10, NULL) FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Boolean(false), Value::Null, Value::Null, Value::Null],
    );
    let result = run("SELECT value BETWEEN 10 AND 20 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Null,
        ],
    );
    let result = run("SELECT value NOT BETWEEN 10 AND 20 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Null,
        ],
    );
}

#[test]
fn evaluates_arithmetic() {
    // 算術の結果
    let result = run("SELECT value + 1 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(11),
            Value::Int32(21),
            Value::Int32(31),
            Value::Null,
        ],
    );
    let result = run("SELECT value + 2147483648 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2_147_483_658),
            Value::Int64(2_147_483_668),
            Value::Int64(2_147_483_678),
            Value::Null,
        ],
    );
    let result = run("SELECT value / 2 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Float64(5.0),
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Null,
        ],
    );
    let result = run("SELECT value // 3 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(3),
            Value::Int32(6),
            Value::Int32(10),
            Value::Null,
        ],
    );
    let result = run("SELECT value % 3 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(1),
            Value::Int32(2),
            Value::Int32(0),
            Value::Null,
        ],
    );
    let result = run("SELECT -value FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(-10),
            Value::Int32(-20),
            Value::Int32(-30),
            Value::Null,
        ],
    );
}

#[test]
fn evaluates_float_arithmetic() {
    // 浮動小数点の算術
    let result = run("SELECT score + 1 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Float32(1.5),
            Value::Float32(2.5),
            Value::Float32(3.5),
            Value::Null,
        ],
    );
    let result = run("SELECT score * 2 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Float32(1.0),
            Value::Float32(3.0),
            Value::Float32(5.0),
            Value::Null,
        ],
    );
    let result = run("SELECT score / 2 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Float32(0.25),
            Value::Float32(0.75),
            Value::Float32(1.25),
            Value::Null,
        ],
    );
}

#[test]
fn evaluates_division_by_zero_and_overflow() {
    // ゼロ除算とオーバーフロー
    let result = run("SELECT value / 0 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::INFINITY),
            Value::Null,
        ],
    );
    assert_eq!(
        run_error("SELECT value // 0 FROM events"),
        ExecErrorKind::DivisionByZero,
        "整数の除算のゼロ除算"
    );
    assert_eq!(
        run_error("SELECT value % 0 FROM events"),
        ExecErrorKind::DivisionByZero,
        "整数の剰余のゼロ除算"
    );
    assert_eq!(
        run_error("SELECT 2147483647 + 1 FROM events"),
        ExecErrorKind::Overflow,
        "INTEGER のオーバーフロー"
    );
    assert_eq!(
        run_error("SELECT 9223372036854775807 + 1 FROM events"),
        ExecErrorKind::Overflow,
        "BIGINT のオーバーフロー"
    );
    let result = run("SELECT 9223372036854775808 + 1 FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Int128(9_223_372_036_854_775_809)]);
}

#[test]
fn evaluates_decimal_comparisons() {
    // DECIMAL リテラルとの比較
    let result = run("SELECT value = 1.5 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Null,
        ],
    );
    let result = run("SELECT value < 20.5 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Null,
        ],
    );
    let result = run("SELECT value BETWEEN 10.5 AND 30.5 FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Null,
        ],
    );
}

#[test]
fn aggregates_without_group_by() {
    // GROUP BY なしの集計
    let result = run(
        "SELECT count(*), count(value), sum(value), sum(score), avg(value), min(value), max(value), sum(flag) FROM events",
    );
    assert_eq!(result.row_count, 1, "1 行");
    assert_eq!(result.columns.len(), 8, "8 列");
    assert_eq!(result.columns[0].data_type, Type::Int64, "count(*) の型");
    assert_eq!(result.columns[2].data_type, Type::Int128, "sum の型");
    assert_eq!(
        result.columns[3].data_type,
        Type::Float64,
        "sum(float) の型"
    );
    assert_eq!(result.columns[4].data_type, Type::Float64, "avg の型");
    assert_column(&result, 0, &[Value::Int64(4)]);
    assert_column(&result, 1, &[Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int128(60)]);
    assert_column(&result, 3, &[Value::Float64(4.5)]);
    assert_column(&result, 4, &[Value::Float64(20.0)]);
    assert_column(&result, 5, &[Value::Int32(10)]);
    assert_column(&result, 6, &[Value::Int32(30)]);
    assert_column(&result, 7, &[Value::Int128(2)]);
}

#[test]
fn aggregates_on_empty_input() {
    // 空の入力に対する集計
    let result = run_with(
        "SELECT count(*), count(value), sum(value), avg(value), min(value), max(value) FROM events",
        vec![empty_input()],
    );
    assert_eq!(result.row_count, 1, "1 行");
    assert_column(&result, 0, &[Value::Int64(0)]);
    assert_column(&result, 1, &[Value::Int64(0)]);
    assert_column(&result, 2, &[Value::Null]);
    assert_column(&result, 3, &[Value::Null]);
    assert_column(&result, 4, &[Value::Null]);
    assert_column(&result, 5, &[Value::Null]);
    let result = run_with(
        "SELECT kind, count(*) FROM events GROUP BY kind",
        vec![empty_input()],
    );
    assert_eq!(result.row_count, 0, "グループはない");
    assert_eq!(result.columns[0].values.len(), 0, "kind は空");
    assert_eq!(result.columns[1].values.len(), 0, "count は空");
    let result = run("SELECT count(*) FROM events WHERE id > 10");
    assert_column(&result, 0, &[Value::Int64(0)]);
    let result = run("SELECT sum(value) FROM events WHERE id > 10");
    assert_column(&result, 0, &[Value::Null]);
}

#[test]
fn string_agg_concatenates_non_null_values() {
    // 非 NULL の値を区切り文字で連結し、値がなければ NULL を返す
    let result = run("SELECT string_agg(kind, ',') FROM events");
    assert_eq!(result.columns[0].data_type, Type::Varchar, "結果型");
    assert_column(
        &result,
        0,
        &[Value::Varchar(String::from("audio,audio,video,video"))],
    );

    // NULL の値は無視する
    let result =
        run("SELECT string_agg(CASE WHEN value IS NULL THEN NULL ELSE kind END, ',') FROM events");
    assert_column(
        &result,
        0,
        &[Value::Varchar(String::from("audio,audio,video"))],
    );

    // 数値は VARCHAR へ変換して連結する
    let result = run("SELECT string_agg(value, ',') FROM events");
    assert_column(&result, 0, &[Value::Varchar(String::from("10,20,30"))]);

    // 区切り文字が NULL なら結果は NULL になる
    let result = run("SELECT string_agg(kind, NULL) FROM events");
    assert_column(&result, 0, &[Value::Null]);

    // 対象の行がなければ NULL を返す
    let result = run("SELECT string_agg(kind, ',') FILTER (WHERE id = 999) FROM events");
    assert_column(&result, 0, &[Value::Null]);

    // DISTINCT と FILTER とウィンドウ関数を併用できる
    let result = run("SELECT string_agg(DISTINCT kind, ',') FROM events");
    assert_column(&result, 0, &[Value::Varchar(String::from("audio,video"))]);
    let result = run("SELECT string_agg(kind, ',') FILTER (WHERE value > 10) FROM events");
    assert_column(&result, 0, &[Value::Varchar(String::from("audio,video"))]);
    let result = run(
        "SELECT id, string_agg(kind, ',') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS kinds FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("audio,audio")),
            Value::Varchar(String::from("audio,video")),
            Value::Varchar(String::from("video,video")),
        ],
    );
}

#[test]
fn groups_by_column() {
    // カラムごとの集計
    let result = run(
        "SELECT kind, count(*), sum(value), avg(value), min(value), max(value), count(value) FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(2)]);
    assert_column(&result, 2, &[Value::Int128(30), Value::Int128(30)]);
    assert_column(&result, 3, &[Value::Float64(15.0), Value::Float64(30.0)]);
    assert_column(&result, 4, &[Value::Int32(10), Value::Int32(30)]);
    assert_column(&result, 5, &[Value::Int32(20), Value::Int32(30)]);
    assert_column(&result, 6, &[Value::Int64(2), Value::Int64(1)]);
}

#[test]
fn groups_by_multiple_columns_and_null() {
    // 複数カラムと NULL のグループ化
    let result =
        run("SELECT kind, value, count(*) FROM events GROUP BY kind, value ORDER BY kind, value");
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
    assert_column(
        &result,
        1,
        &[
            Value::Int32(10),
            Value::Int32(20),
            Value::Int32(30),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
        ],
    );
}

#[test]
fn evaluates_decimal_arithmetic() {
    // DECIMAL を含む算術は DuckDB の結果型と値になる
    let result = run("SELECT value + 1.5 FROM events ORDER BY id");
    assert_eq!(
        result.columns[0].data_type,
        Type::Decimal {
            precision: 12,
            scale: 1,
        },
        "INTEGER と DECIMAL の加算の型"
    );
    let decimal =
        |text: &str| Value::Decimal(Decimal::from_text(text).expect("小数として解釈できる"));
    assert_column(
        &result,
        0,
        &[
            decimal("11.5"),
            decimal("21.5"),
            decimal("31.5"),
            Value::Null,
        ],
    );

    let result = run("SELECT value * 1.5 FROM events ORDER BY id");
    assert_eq!(
        result.columns[0].data_type,
        Type::Decimal {
            precision: 12,
            scale: 1,
        },
        "INTEGER と DECIMAL の乗算の型"
    );
    assert_column(
        &result,
        0,
        &[
            decimal("15.0"),
            decimal("30.0"),
            decimal("45.0"),
            Value::Null,
        ],
    );

    let result = run("SELECT 1.25 + 1.250 FROM events LIMIT 1");
    assert_eq!(
        result.columns[0].data_type,
        Type::Decimal {
            precision: 5,
            scale: 3,
        },
        "スケールの異なる DECIMAL どうしの加算の型"
    );
    assert_column(&result, 0, &[decimal("2.500")]);

    let result = run("SELECT -7.5 % 2 FROM events LIMIT 1");
    assert_eq!(
        result.columns[0].data_type,
        Type::Decimal {
            precision: 11,
            scale: 1,
        },
        "DECIMAL の剰余の型"
    );
    assert_column(&result, 0, &[decimal("-1.5")]);

    // / は DECIMAL を含んでも DOUBLE になる
    let result = run("SELECT value * 8.0 / 1000 FROM events ORDER BY id");
    assert_eq!(result.columns[0].data_type, Type::Float64, "除算は DOUBLE");
    assert_column(
        &result,
        0,
        &[
            Value::Float64(0.08),
            Value::Float64(0.16),
            Value::Float64(0.24),
            Value::Null,
        ],
    );

    assert_eq!(
        run_error("SELECT 9999999999999999999999999999999999999.9 * 2 FROM events LIMIT 1"),
        ExecErrorKind::Overflow,
        "DECIMAL の乗算の桁あふれ"
    );

    let result = run("SELECT CAST(1.50 AS VARCHAR) FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Varchar(String::from("1.50"))]);
}

#[test]
fn aggregates_decimal_values() {
    // DECIMAL を集計の引数と結果にできる
    let result = run(
        "SELECT sum(value * 1.5), min(value * 1.5), max(value * 1.5), arg_max(id, value * 1.5) FROM events",
    );
    let decimal =
        |text: &str| Value::Decimal(Decimal::from_text(text).expect("小数として解釈できる"));
    assert_eq!(
        result.columns[0].data_type,
        Type::Decimal {
            precision: 38,
            scale: 1,
        },
        "DECIMAL の sum は 38 桁"
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::Decimal {
            precision: 12,
            scale: 1,
        },
        "DECIMAL の min は引数の型"
    );
    assert_eq!(
        result.columns[2].data_type,
        Type::Decimal {
            precision: 12,
            scale: 1,
        },
        "DECIMAL の max は引数の型"
    );
    assert_column(&result, 0, &[decimal("90.0")]);
    assert_column(&result, 1, &[decimal("15.0")]);
    assert_column(&result, 2, &[decimal("45.0")]);
    assert_column(&result, 3, &[Value::Int64(3)]);

    let result = run("SELECT avg(value * 1.5) FROM events");
    assert_eq!(
        result.columns[0].data_type,
        Type::Float64,
        "DECIMAL の avg は DOUBLE"
    );
    assert_column(&result, 0, &[Value::Float64(30.0)]);
}

#[test]
fn groups_by_constant_decimal() {
    // DECIMAL をグループキーにしてもハッシュが一貫する
    let result = run("SELECT count(*) FROM events GROUP BY 1.5");
    assert_eq!(result.row_count, 1, "1 グループ");
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run_with(
        "SELECT count(*) FROM events GROUP BY 1.5",
        vec![empty_input()],
    );
    assert_eq!(result.row_count, 0, "空の入力ではグループがない");
}

#[test]
fn filters_groups_with_having() {
    // HAVING でグループを絞り込む
    let result =
        run("SELECT kind, count(*) FROM events GROUP BY kind HAVING count(*) > 1 ORDER BY kind");
    assert_eq!(result.row_count, 2, "2 グループ");
    let result =
        run("SELECT kind, count(*) FROM events GROUP BY kind HAVING count(*) > 2 ORDER BY kind");
    assert_eq!(result.row_count, 0, "条件を満たすグループはない");
    let result = run("SELECT count(*) FROM events HAVING count(*) > 3");
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run("SELECT count(*) FROM events HAVING count(*) > 4");
    assert_eq!(result.row_count, 0, "条件を満たさない");
    let result = run("SELECT count(*) FROM events WHERE id > 10 HAVING count(*) = 0");
    assert_column(&result, 0, &[Value::Int64(0)]);
    let result = run("SELECT sum(value) FROM events HAVING sum(value) > 50");
    assert_column(&result, 0, &[Value::Int128(60)]);
}

#[test]
fn distinct_rows() {
    // DISTINCT
    let result = run("SELECT DISTINCT kind FROM events ORDER BY kind");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    let result = run("SELECT DISTINCT value FROM events ORDER BY value");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(10),
            Value::Int32(20),
            Value::Int32(30),
            Value::Null,
        ],
    );
    let result = run("SELECT DISTINCT flag FROM events ORDER BY flag");
    assert_column(
        &result,
        0,
        &[Value::Boolean(false), Value::Boolean(true), Value::Null],
    );
    let result = run("SELECT DISTINCT kind, flag FROM events ORDER BY kind, flag");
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
    assert_column(
        &result,
        1,
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Null,
        ],
    );
}

#[test]
fn distinct_on_picks_first_row_per_key_following_order_by() {
    // ORDER BY の順で各グループの先頭行を選ぶ
    let result = run(
        "SELECT DISTINCT ON (kind) id, kind, value FROM events ORDER BY kind, value DESC NULLS LAST",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    assert_column(&result, 2, &[Value::Int32(20), Value::Int32(30)]);

    // 並び順を変えると選ばれる行も変わる
    let result =
        run("SELECT DISTINCT ON (kind) id, value FROM events ORDER BY kind, value ASC NULLS FIRST");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(4)]);
    assert_column(&result, 1, &[Value::Int32(10), Value::Null]);
}

#[test]
fn distinct_on_without_order_by_returns_first_input_row() {
    // ORDER BY がなければ入力順で最初の行を選ぶ
    let result = run("SELECT DISTINCT ON (kind) id, kind FROM events");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
}

#[test]
fn distinct_on_accepts_alias_expression_and_ordinal() {
    // 選択リストの別名を ON の式に使える
    let result = run("SELECT DISTINCT ON (k) id, kind AS k FROM events ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );

    // 別名は式の中でも使える
    let result = run("SELECT DISTINCT ON (x = 20) value AS x, id FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[Value::Int32(10), Value::Int32(20), Value::Null],
    );
    assert_column(
        &result,
        1,
        &[Value::Int64(1), Value::Int64(2), Value::Int64(4)],
    );

    // 整数リテラルは選択リストの序数として扱う
    let result = run("SELECT DISTINCT ON (2) id, kind FROM events ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    let result = run("SELECT DISTINCT ON (2) id, kind FROM events ORDER BY kind, id DESC");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(4)]);
}

#[test]
fn distinct_on_allows_order_by_expression_not_in_select_list() {
    // DISTINCT ON では ORDER BY の式が選択リストになくてもよい
    let result =
        run("SELECT DISTINCT ON (kind) id FROM events ORDER BY kind, value DESC NULLS LAST");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
}

#[test]
fn distinct_on_works_in_aggregate_query() {
    // 集計クエリでは ON の式を集計後の式として扱う
    let result = run("SELECT DISTINCT ON (count(*)) kind FROM events GROUP BY kind ORDER BY kind");
    assert_column(&result, 0, &[Value::Varchar(String::from("audio"))]);

    // 集計関数の別名も ON の式に使える
    let result =
        run("SELECT DISTINCT ON (n) kind, count(*) AS n FROM events GROUP BY kind ORDER BY kind");
    assert_column(&result, 0, &[Value::Varchar(String::from("audio"))]);
    assert_column(&result, 1, &[Value::Int64(2)]);
}

#[test]
fn distinct_on_can_use_window_function_as_key() {
    // ON の式にウィンドウ関数を書ける
    let result = run(
        "SELECT DISTINCT ON (row_number() OVER (PARTITION BY kind ORDER BY id)) id FROM events ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
}

#[test]
fn distinct_on_treats_nulls_as_equal() {
    // NULL は ON の式のグループ判定で互いに等しいものとして扱う
    let result = run(
        "SELECT DISTINCT ON (CASE WHEN kind = 'audio' THEN NULL ELSE value END) id FROM events ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
}

#[test]
fn distinct_on_alias_takes_precedence_over_column() {
    // ON の式では同名のテーブルカラムより選択リストの別名を優先する
    let result =
        run("SELECT DISTINCT ON (kind) id AS kind, id AS row_id FROM events ORDER BY row_id");
    assert_eq!(
        result.row_count, 4,
        "別名の id はすべて異なるため 4 行が残る"
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn distinct_on_leaves_plain_distinct_unchanged() {
    // 通常の DISTINCT は全カラムで重複を判定し、DISTINCT ON とは別物である
    let result = run("SELECT DISTINCT kind FROM events ORDER BY kind");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
    );
    let result = run("SELECT DISTINCT kind, id FROM events ORDER BY kind, id");
    assert_eq!(result.row_count, 4, "kind と id の組はすべて異なる");
    let result = run("SELECT DISTINCT ON (kind) id, kind FROM events ORDER BY kind, id");
    assert_eq!(result.row_count, 2, "kind だけで重複を判定する");
}

#[test]
fn orders_rows_with_nulls() {
    // NULL の順序
    let result = run("SELECT id FROM events ORDER BY value");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY value DESC");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY value ASC NULLS FIRST");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(4),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY value DESC NULLS FIRST");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(4),
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(1),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY flag");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY flag DESC");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY flag NULLS FIRST");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(4),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(3),
        ],
    );
}

#[test]
fn orders_rows_by_multiple_keys() {
    // 複数キーの並び替え
    let result = run("SELECT id FROM events ORDER BY kind, value DESC");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY kind DESC, value ASC");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(1),
            Value::Int64(2),
        ],
    );
}

#[test]
fn hidden_order_columns_are_not_returned() {
    // 隠した並び替えカラムは結果に含めない
    let result = run("SELECT value + 1 FROM events ORDER BY id");
    assert_eq!(result.columns.len(), 1, "1 列");
    assert_eq!(result.columns[0].name, "(value + 1)", "式の名前");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(11),
            Value::Int32(21),
            Value::Int32(31),
            Value::Null,
        ],
    );
    let result = run("SELECT kind FROM events ORDER BY id");
    assert_eq!(result.columns.len(), 1, "1 列");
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
}

#[test]
fn applies_limit_and_offset() {
    // LIMIT と OFFSET
    let result = run("SELECT id FROM events ORDER BY id LIMIT 2");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
    let result = run("SELECT id FROM events ORDER BY id LIMIT 2 OFFSET 1");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
    let result = run("SELECT id FROM events ORDER BY id OFFSET 3");
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run("SELECT id FROM events ORDER BY id OFFSET 10");
    assert_column(&result, 0, &[]);
    let result = run("SELECT id FROM events ORDER BY id LIMIT 0");
    assert_column(&result, 0, &[]);
    let result = run("SELECT id FROM events ORDER BY id LIMIT 100");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn concatenates_input_batches() {
    // 複数のバッチをまとめて実行する
    let all_rows = rows();
    let first = Batch::from_rows(all_rows[..2].to_vec(), &column_types()).expect("バッチを作れる");
    let second = Batch::from_rows(all_rows[2..].to_vec(), &column_types()).expect("バッチを作れる");
    let result = run_with(
        "SELECT count(*) FROM events",
        vec![first.clone(), second.clone()],
    );
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run_with("SELECT id FROM events ORDER BY id", vec![first, second]);
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn evaluates_nan_and_zero_order() {
    // NaN と -0.0 のグループ化と並び替え
    let schema = TableSchema {
        name: String::from("t"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("x"),
                data_type: Type::Float64,
                nullable: true,
            },
        ],
    };
    let batch = Batch::from_rows(
        vec![
            vec![Value::Int64(1), Value::Float64(f64::NAN)],
            vec![Value::Int64(2), Value::Float64(1.0)],
            vec![Value::Int64(3), Value::Float64(-0.0)],
            vec![Value::Int64(4), Value::Float64(0.0)],
            vec![Value::Int64(5), Value::Null],
        ],
        &[Type::Int64, Type::Float64],
    )
    .expect("バッチを作れる");
    let result = run_with_schema(
        "SELECT x, count(*) FROM t GROUP BY x ORDER BY x",
        &schema,
        vec![batch.clone()],
    );
    assert_eq!(result.row_count, 4, "0 と NaN と NULL と 1.0 の 4 グループ");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
        ],
    );
    let result = run_with_schema("SELECT id FROM t ORDER BY x", &schema, vec![batch.clone()]);
    assert_column(
        &result,
        0,
        &[
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(5),
        ],
    );
    let result = run_with_schema(
        "SELECT id FROM t ORDER BY x DESC",
        &schema,
        vec![batch.clone()],
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
        ],
    );
    let result = run_with_schema(
        "SELECT count(*) FROM t WHERE x = x",
        &schema,
        vec![batch.clone()],
    );
    assert_column(&result, 0, &[Value::Int64(4)]);
    let result = run_with_schema(
        "SELECT count(*) FROM t WHERE x > 1.0",
        &schema,
        vec![batch.clone()],
    );
    assert_column(&result, 0, &[Value::Int64(1)]);
    let result = run_with_schema("SELECT count(*) FROM t WHERE x < 1.0", &schema, vec![batch]);
    assert_column(&result, 0, &[Value::Int64(2)]);
}

#[test]
fn streaming_query_matches_execute() {
    // 単一テーブルのクエリを、バッチを 1 つずつ渡して実行しても同じ結果になる
    let queries = [
        "SELECT id, value + 1 AS v FROM events ORDER BY id",
        "SELECT kind, count(*) AS n, sum(value) AS s FROM events GROUP BY kind ORDER BY kind",
        "SELECT count(*) FROM events",
        "SELECT DISTINCT kind FROM events ORDER BY kind",
        "SELECT DISTINCT ON (kind) id, kind FROM events ORDER BY kind, id DESC",
        "SELECT DISTINCT ON (flag) id, flag FROM events ORDER BY id",
        "SELECT id FROM events WHERE value IS NOT NULL ORDER BY id LIMIT 2 OFFSET 1",
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events ORDER BY id",
        "SELECT id FROM events QUALIFY row_number() OVER (ORDER BY id) <= 2 ORDER BY id",
        "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS r FROM events QUALIFY r = 1 ORDER BY id",
        "SELECT id FROM events ORDER BY value DESC NULLS LAST, id",
        "SELECT kind, count(*) FROM events GROUP BY kind HAVING count(*) > 1 ORDER BY kind",
        "SELECT id FROM events WHERE value > 15 ORDER BY id LIMIT 1",
        "SELECT id FROM events ORDER BY id LIMIT 0",
    ];
    for sql in queries {
        let statement = parse(sql).expect("解析できる");
        let plan = bind(&schema(), &statement).expect("束縛できる");
        assert!(
            is_streamable_plan(&plan.plan),
            "ストリーミングできる: {sql}"
        );
        let expected = execute(&plan, vec![input()]).expect("実行できる");
        let optimized = optimize_plan(&plan);
        let projection = optimized
            .table_projections
            .get("events")
            .cloned()
            .unwrap_or_default();
        let projected = input().select_columns(&projection).expect("射影できる");
        let empty = projected.slice(0, Some(0)).expect("空のバッチを作れる");
        let mut streaming =
            StreamingQuery::new(&optimized.plan, projection).expect("ストリーミングを作れる");
        streaming.push(projected).expect("バッチを追加できる");
        // スキャン層はファイルがない場合も空のバッチを渡す
        streaming.push(empty).expect("空のバッチを追加できる");
        let actual = streaming.finish().expect("終了できる");
        assert_eq!(actual, expected, "ストリーミングの結果が一致する: {sql}");
    }

    // JOIN と集合演算は単一テーブルのストリーミングの対象外である
    let statement =
        parse("SELECT a.id FROM events AS a JOIN events AS b ON a.id = b.id").expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    assert!(!is_streamable_plan(&plan.plan), "JOIN は対象外");
}

#[test]
fn streaming_query_stops_at_limit() {
    // LIMIT に達したら、残りの入力を読まなくてよい
    let statement = parse("SELECT id FROM events WHERE value > 15 LIMIT 1").expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    let optimized = optimize_plan(&plan);
    let projection = optimized
        .table_projections
        .get("events")
        .cloned()
        .unwrap_or_default();
    let mut streaming =
        StreamingQuery::new(&optimized.plan, projection.clone()).expect("ストリーミングを作れる");
    streaming
        .push(input().select_columns(&projection).expect("射影できる"))
        .expect("バッチを追加できる");
    assert!(streaming.is_done(), "LIMIT に達したら入力を止める");
    let result = streaming.finish().expect("終了できる");
    assert_eq!(result.row_count, 1, "1 行");
}

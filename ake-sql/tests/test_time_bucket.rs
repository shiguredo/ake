//! time_bucket の統合テスト。
//!
//! DuckDB 2.0.1 の core 実装と ICU 拡張の幅、origin、タイムゾーン、夏時間、
//! NULL の短絡、束縛できない引数を確かめる。期待値は DuckDB 2.0.1 の CLI で
//! 確認した。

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

/// 2024-01-15 の 1970-01-01 からの日数。
const DATE_2024_01_15: i32 = 19_737;
/// 2024-03-01 の 1970-01-01 からの日数。
const DATE_2024_03_01: i32 = 19_783;
/// 2024-01-15 00:00:00 の UTC のマイクロ秒。
const TS_2024_01_15: i64 = 1_705_276_800_000_000;
/// 2024-01-15 03:00:00 の UTC のマイクロ秒。
const TS_2024_01_15_03: i64 = 1_705_287_600_000_000;
/// 2024-01-15 12:30:00 の UTC のマイクロ秒。
const TS_2024_01_15_1230: i64 = 1_705_321_800_000_000;
/// 2024-03-01 00:00:00 の UTC のマイクロ秒。
const TS_2024_03_01: i64 = 1_709_251_200_000_000;
/// 2024-01-14 15:00:00 の UTC のマイクロ秒。
const TS_2024_01_14_15: i64 = 1_705_244_400_000_000;
/// 12 時 30 分の TIME のマイクロ秒。
const TIME_1230: i64 = 45_000_000_000;
/// 15 時の TIME のマイクロ秒。
const TIME_15: i64 = 54_000_000_000;

fn schema() -> TableSchema {
    TableSchema {
        name: String::from("events"),
        columns: vec![ColumnDef {
            name: String::from("id"),
            data_type: Type::Int64,
            nullable: false,
        }],
    }
}

fn input() -> Batch {
    Batch::from_rows(vec![vec![Value::Int64(1)]], &[Type::Int64]).expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "events", vec![input()], sql).expect("実行できる")
}

fn select_one(sql: &str) -> (Type, Value) {
    let result = run(sql);
    assert_eq!(result.row_count, 1, "1 行の結果になる: {sql}");
    assert_eq!(result.columns.len(), 1, "1 列の結果になる: {sql}");
    let column = &result.columns[0];
    (column.data_type, column.values[0].clone())
}

fn assert_single(sql: &str, expected_type: Type, expected_value: Value) {
    let (data_type, value) = select_one(sql);
    assert_eq!(data_type, expected_type, "結果の型が一致する: {sql}");
    assert_eq!(value, expected_value, "結果の値が一致する: {sql}");
}

fn assert_varchar(sql: &str, expected: &str) {
    assert_single(sql, Type::Varchar, Value::Varchar(String::from(expected)));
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

#[test]
fn time_bucket_core_matches_duckdb() {
    // 2 引数の基本形は入力と同じ型を返す。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(DATE_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIME '12:34:56') FROM events WHERE id = 1",
        Type::Time,
        Value::Time(0),
    );

    // 月幅は月初へ切り下げる。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 month', DATE '2024-03-15') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(DATE_2024_03_01),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 month', TIMESTAMP '2024-03-15 12:34:56') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_03_01),
    );

    // 1 日を超えるマイクロ秒幅も、その幅で切り下げる。
    assert_single(
        "SELECT time_bucket(INTERVAL '25 hours', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15_03),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day 1 hour', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15_03),
    );

    // TIME は日付を持たないが、幅に日を含む場合も時刻として計算する。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day 1 hour', TIME '12:34:56') FROM events WHERE id = 1",
        Type::Time,
        Value::Time(TIME_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 month', TIME '12:34:56') FROM events WHERE id = 1",
        Type::Time,
        Value::Time(0),
    );

    // offset は既定の原点をずらす。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 hour', TIMESTAMP '2024-01-15 12:34:56', INTERVAL '30 minutes') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15_1230),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', INTERVAL '30 minutes') FROM events WHERE id = 1",
        Type::Time,
        Value::Time(TIME_1230),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '2 days', DATE '2024-01-15', INTERVAL '1 day') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(DATE_2024_01_15 - 1),
    );

    // 幅の文字列リテラルは DuckDB と同じく INTERVAL へ暗黙変換する。
    assert_single(
        "SELECT time_bucket('1 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15),
    );

    // 出力カラム名は DuckDB と同じく入力の式をそのまま並べた形になる。
    let result = run(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
    );
    assert_eq!(
        result.columns[0].name,
        "time_bucket(CAST('1 day' AS INTERVAL), CAST('2024-01-15 12:34:56' AS TIMESTAMP))",
        "INTERVAL リテラルの出力カラム名"
    );
    let result = run(
        "SELECT time_bucket('1 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
    );
    assert_eq!(
        result.columns[0].name, "time_bucket('1 day', CAST('2024-01-15 12:34:56' AS TIMESTAMP))",
        "文字列リテラル幅の出力カラム名"
    );
}

#[test]
fn time_bucket_origin_types_are_coerced() {
    // DATE と TIMESTAMP 系の origin は共通型へ変換する。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', DATE '2024-01-01') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(DATE_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', DATE '2024-01-01') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', DATE '2024-01-01') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', TIME '00:30:00') FROM events WHERE id = 1",
        Type::Time,
        Value::Time(TIME_1230),
    );

    // TIMESTAMP や DATE に VARCHAR の 3 引数目を渡すと、TIMESTAMPTZ へ変換して
    // タイムゾーンを適用する。文字列リテラルではなく CAST で型を付けた場合だけ
    // DuckDB はこのオーバーロードを選ぶ。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', CAST('Asia/Tokyo' AS VARCHAR)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_14_15),
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', CAST('Asia/Tokyo' AS VARCHAR)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_14_15),
    );
}

#[test]
fn time_bucket_timezone_and_dst_matches_duckdb() {
    // タイムゾーン名はローカルの暦でバケットを決める。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', 'Asia/Tokyo') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(TS_2024_01_14_15),
    );
    assert_varchar(
        "SELECT CAST(time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-03-10 12:00:00+00', 'America/New_York') AS VARCHAR) FROM events WHERE id = 1",
        "2024-03-10 05:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-11-03 12:00:00+00', 'America/New_York') AS VARCHAR) FROM events WHERE id = 1",
        "2024-11-03 04:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(time_bucket(INTERVAL '1 month', TIMESTAMPTZ '2024-03-15 12:00:00+00', 'America/New_York') AS VARCHAR) FROM events WHERE id = 1",
        "2024-03-01 05:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', 'US/Eastern') AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-15 05:00:00+00",
    );

    // タイムゾーンが NULL なら NULL を返し、未知名は検査する。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', CAST(NULL AS VARCHAR)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', CAST(NULL AS TIMESTAMPTZ), 'Invalid/Zone') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    assert_eq!(
        run_error(
            "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', 'Invalid/Zone') FROM events WHERE id = 1"
        ),
        ExecErrorKind::InvalidInput,
        "未知名のタイムゾーンは実行時エラーになる"
    );
}

#[test]
fn time_bucket_accepts_varchar_columns_for_timezone() {
    // テーブルの VARCHAR 列を 3 引数目に渡した場合も、TIMESTAMP と DATE は
    // TIMESTAMPTZ へ変換してタイムゾーンとして使う。
    let schema = TableSchema {
        name: String::from("zones"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("zone"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("width"),
                data_type: Type::Varchar,
                nullable: false,
            },
        ],
    };
    let input = || {
        Batch::from_rows(
            vec![vec![
                Value::Int64(1),
                Value::Varchar(String::from("Asia/Tokyo")),
                Value::Varchar(String::from("1 day")),
            ]],
            &[Type::Int64, Type::Varchar, Type::Varchar],
        )
        .expect("バッチを作れる")
    };
    for sql in [
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', zone) FROM zones WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', zone) FROM zones WHERE id = 1",
    ] {
        let statement = parse(sql).expect("解析できる");
        let plan = bind(&schema, &statement).expect("束縛できる");
        let result = single::execute(&plan, "zones", vec![input()], sql).expect("実行できる");
        assert_eq!(result.row_count, 1, "1 行の結果になる: {sql}");
        assert_eq!(
            result.columns[0].data_type,
            Type::Timestamptz,
            "結果の型が TIMESTAMPTZ になる: {sql}"
        );
        assert_eq!(
            result.columns[0].values[0],
            Value::Timestamptz(TS_2024_01_14_15),
            "値が DuckDB と一致する: {sql}"
        );
    }

    // 幅と TIME のタイムゾーンに VARCHAR 列は渡せない。
    for sql in [
        "SELECT time_bucket(width, TIMESTAMP '2024-01-15 12:34:56') FROM zones WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIME '12:34:56', zone) FROM zones WHERE id = 1",
    ] {
        let statement = parse(sql).expect("解析できる");
        assert_eq!(
            bind(&schema, &statement).expect_err("束縛できない").kind,
            BindErrorKind::Type,
            "束縛できない VARCHAR 列: {sql}"
        );
    }
}

#[test]
fn time_bucket_short_circuits_on_null() {
    for sql in [
        "SELECT time_bucket(NULL, TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(CAST(NULL AS INTERVAL), TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', CAST(NULL AS DATE)) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', CAST(NULL AS TIME)) FROM events WHERE id = 1",
    ] {
        let (_, value) = select_one(sql);
        assert_eq!(value, Value::Null, "NULL を返す: {sql}");
    }
    // 幅が 0 でも、どの引数かが NULL なら幅の検証より先に NULL を返す。
    assert_single(
        "SELECT time_bucket(INTERVAL '0 day', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    // TIMESTAMP と TIMESTAMPTZ は、型なし NULL の 3 引数目を型エラーにせず NULL にする。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', NULL) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', NULL) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    // TIMESTAMP の 3 引数目に型付き VARCHAR を渡すと、結果型は TIMESTAMPTZ になる。
    assert_single(
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', CAST(NULL AS VARCHAR)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    // 2 引数目が型なし NULL でも、3 引数目の型から結果型が決まる場合は NULL を返す。
    for (sql, expected_type) in [
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, DATE '2024-01-01') FROM events WHERE id = 1",
            Type::Date,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, TIME '00:00:00') FROM events WHERE id = 1",
            Type::Time,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, 'Asia/Tokyo') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, CAST('Asia/Tokyo' AS VARCHAR)) FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT time_bucket(INTERVAL '1 day', NULL, CAST(NULL AS DATE)) FROM events WHERE id = 1",
            Type::Date,
        ),
    ] {
        assert_single(sql, expected_type, Value::Null);
    }
}

#[test]
fn time_bucket_rejects_invalid_widths_at_runtime() {
    for sql in [
        "SELECT time_bucket(INTERVAL '0 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '-1 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket('0 day', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 month 1 day', TIMESTAMP '2024-03-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 month 1 day', TIMESTAMPTZ '2024-03-15 12:34:56+00') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day 1 hour', TIMESTAMPTZ '2024-01-15 12:34:56+00') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "不正な幅は実行時エラーになる: {sql}"
        );
    }
}

#[test]
fn time_bucket_rejects_unsupported_bindings() {
    for sql in [
        // 幅は INTERVAL か型なし NULL、または INTERVAL として解釈できる文字列リテラルだけである。
        "SELECT time_bucket(1, TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket(CAST('1 day' AS VARCHAR), TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        "SELECT time_bucket('bogus', TIMESTAMP '2024-01-15 12:34:56') FROM events WHERE id = 1",
        // 2 引数目は時刻型でなければならず、型なし NULL も決められない。
        "SELECT time_bucket(INTERVAL '1 day', NULL) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', '2024-01-15') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', 1) FROM events WHERE id = 1",
        // DATE と TIME の 3 引数目に型なし NULL は渡せない。
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', NULL) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', NULL) FROM events WHERE id = 1",
        // DATE と TIMESTAMP に文字列リテラルを渡すと、offset と origin の両方に
        // 解釈できて DuckDB と同じく曖昧になる。
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', 'Asia/Tokyo') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', 'Asia/Tokyo') FROM events WHERE id = 1",
        // TIME にはタイムゾーンも DATE や TIMESTAMP の origin も渡せない。
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', CAST('Asia/Tokyo' AS VARCHAR)) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', DATE '2024-01-01') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 hour', TIME '12:34:56', TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        // 3 引数目に TIME は渡せない。
        "SELECT time_bucket(INTERVAL '1 day', DATE '2024-01-15', TIME '00:00:00') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', TIME '00:00:00') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', TIME '00:00:00') FROM events WHERE id = 1",
        // 2 引数目と 3 引数目がどちらも型なし NULL なら決められない。offset の
        // INTERVAL も TIME と DATE の両方にあるため、この組み合わせでは決められない。
        "SELECT time_bucket(INTERVAL '1 day', NULL, NULL) FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', NULL, INTERVAL '1 day') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', NULL, 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "束縛できない time_bucket の引数: {sql}"
        );
    }

    // 引数の数が 2 と 3 以外なら、スカラー関数の構文エラーになる。
    for sql in [
        "SELECT time_bucket() FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day') FROM events WHERE id = 1",
        "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56', INTERVAL '1 day', 'UTC') FROM events WHERE id = 1",
    ] {
        parse(sql).expect_err("引数の数が合わないので解析できない");
    }
}

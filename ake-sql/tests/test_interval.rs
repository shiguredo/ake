//! INTERVAL と時間型の算術演算の統合テスト。
//!
//! DuckDB 2.0.1 の INTERVAL の入出力、演算子の結果型、比較、集計を確かめる。
//! 期待値は DuckDB 2.0.1 の CLI で確認した。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::QueryResult;
use ake_sql::interval::Interval;
use ake_sql::parser::{ParseErrorKind, parse};
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// 1970-01-01 の日数。
const DAY_2024_01_01: i32 = 19_723;
/// 2024-01-02 00:00:00 のマイクロ秒。
const T_2024_01_02: i64 = 1_704_153_600_000_000;

fn schema() -> TableSchema {
    TableSchema {
        name: String::from("intervals"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("iv"),
                data_type: Type::Interval,
                nullable: true,
            },
        ],
    }
}

fn input() -> Batch {
    // 正規化すると等しくなる組と、正規化しても等しくならない組を混ぜる。
    let rows = vec![
        (1, Some(Interval::new(1, 0, 0))),
        (2, Some(Interval::new(0, 30, 0))),
        (3, Some(Interval::new(0, 1, 0))),
        (4, Some(Interval::new(0, 0, 86_400_000_000))),
        (5, None),
        (6, Some(Interval::new(1, -1, 0))),
        (7, Some(Interval::new(1, 0, 0))),
        (8, Some(Interval::new(2, 0, 0))),
        (9, Some(Interval::new(0, 1, 0))),
        (10, Some(Interval::new(0, 2, 0))),
        (11, Some(Interval::new(0, 0, 1))),
        (12, Some(Interval::new(0, 0, 1))),
        (13, Some(Interval::new(0, 0, 0))),
        (14, Some(Interval::new(0, 0, 0))),
    ];
    let mut values = Vec::new();
    for (id, interval) in rows {
        values.push(vec![
            Value::Int64(id),
            match interval {
                Some(interval) => Value::Interval(interval),
                None => Value::Null,
            },
        ]);
    }
    Batch::from_rows(values, &[Type::Int64, Type::Interval]).expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "intervals", vec![input()], sql).expect("実行できる")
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
    single::execute(&plan, "intervals", vec![input()], sql)
        .expect_err("実行できない")
        .kind
}

fn parse_error_kind(sql: &str) -> ParseErrorKind {
    parse(sql).expect_err("解析できない").kind
}

fn int64_values(result: &QueryResult) -> Vec<i64> {
    result.columns[0]
        .values
        .iter()
        .map(|value| match value {
            Value::Int64(value) => *value,
            other => panic!("Int64 の値だけを期待した: {other:?}"),
        })
        .collect()
}

#[test]
fn interval_literals_and_casts_match_duckdb() {
    assert_single(
        "SELECT INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 year 2 months 3 days 04:05:06.789' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(14, 3, 14_706_789_000)),
    );
    assert_single(
        "SELECT INTERVAL '25 hours' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 90_000_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1.5 hours' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 5_400_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 1_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '-1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, 0)),
    );

    // 文字列とのキャスト
    assert_varchar(
        "SELECT CAST(INTERVAL '1 year 2 months 3 days 04:05:06.789' AS VARCHAR) FROM intervals WHERE id = 1",
        "1 year 2 months 3 days 04:05:06.789",
    );
    assert_varchar(
        "SELECT CAST(INTERVAL '1 month -1 day' AS VARCHAR) FROM intervals WHERE id = 1",
        "1 month -1 day",
    );
    assert_varchar(
        "SELECT CAST(INTERVAL '1 microsecond' AS VARCHAR) FROM intervals WHERE id = 1",
        "00:00:00.000001",
    );
    assert_varchar(
        "SELECT CAST(INTERVAL '0' AS VARCHAR) FROM intervals WHERE id = 1",
        "00:00:00",
    );
    assert_single(
        "SELECT CAST('1 day' AS INTERVAL) FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );
    assert_single(
        "SELECT CAST(NULL AS INTERVAL) FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT TRY_CAST('not an interval' AS INTERVAL) FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );

    // 数値と単位の構文
    assert_single(
        "SELECT INTERVAL 1 DAY FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );
    assert_single(
        "SELECT INTERVAL 1.5 HOUR FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 3_600_000_000)),
    );
    assert_single(
        "SELECT INTERVAL 1.9999999 SECOND FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 2_000_000)),
    );
    assert_single(
        "SELECT INTERVAL (1 + 2) DAY FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 3, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1' HOUR FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 3_600_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1e2' SECOND FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 100_000_000)),
    );
    assert_single(
        "SELECT INTERVAL (TRUE) DAY FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );
    assert_single(
        "SELECT INTERVAL (NULL) DAY FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT INTERVAL 2147483647.9 DAY FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 2_147_483_647, 0)),
    );

    // 数値でない文字列や範囲外の数値は実行時エラーになる。
    assert_eq!(
        run_error("SELECT CAST('bad' AS INTERVAL) FROM intervals WHERE id = 1"),
        ExecErrorKind::Type,
        "数値でない INTERVAL の文字列"
    );
    assert_eq!(
        run_error("SELECT INTERVAL '1 day' DAY FROM intervals WHERE id = 1"),
        ExecErrorKind::InvalidInput,
        "数値として読めない文字列と単位"
    );
    assert_eq!(
        run_error("SELECT INTERVAL 2147483648 DAY FROM intervals WHERE id = 1"),
        ExecErrorKind::Overflow,
        "単位へ収まらない数値"
    );
    assert_eq!(
        parse_error_kind("SELECT INTERVAL 1 FROM intervals WHERE id = 1"),
        ParseErrorKind::Syntax,
        "単位のない数値構文"
    );
    assert_eq!(
        parse_error_kind("SELECT INTERVAL 'bad' FROM intervals WHERE id = 1"),
        ParseErrorKind::Syntax,
        "解釈できない INTERVAL の文字列"
    );

    // 数値と INTERVAL の相互キャストはできない。
    for sql in [
        "SELECT CAST(1 AS INTERVAL) FROM intervals WHERE id = 1",
        "SELECT CAST(INTERVAL '1 day' AS BIGINT) FROM intervals WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "INTERVAL と数値のキャスト: {sql}"
        );
    }
    assert_eq!(
        bind_error("SELECT +INTERVAL '1 day' FROM intervals WHERE id = 1"),
        BindErrorKind::Type,
        "INTERVAL の単項プラス"
    );
}

#[test]
fn date_time_and_timestamp_arithmetic_matches_duckdb() {
    // DATE と INTEGER。INTEGER だけを受け付ける。
    assert_single(
        "SELECT DATE '2024-01-01' + 1 FROM intervals WHERE id = 1",
        Type::Date,
        Value::Date(DAY_2024_01_01 + 1),
    );
    assert_single(
        "SELECT 1 + DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Date,
        Value::Date(DAY_2024_01_01 + 1),
    );
    assert_single(
        "SELECT DATE '2024-01-01' - 1 FROM intervals WHERE id = 1",
        Type::Date,
        Value::Date(DAY_2024_01_01 - 1),
    );
    assert_single(
        "SELECT DATE '2024-01-03' - DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Int64,
        Value::Int64(2),
    );

    // DATE + TIME は TIMESTAMP になる。
    assert_single(
        "SELECT DATE '2024-01-01' + TIME '01:02:03' FROM intervals WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_070_923_000_000),
    );
    assert_single(
        "SELECT TIME '01:02:03' + DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_070_923_000_000),
    );

    // DATE と INTERVAL。加算の結果は TIMESTAMP になる。
    assert_single(
        "SELECT DATE '2024-01-01' + INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_02),
    );
    assert_single(
        "SELECT INTERVAL '1 day' + DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_02),
    );
    assert_varchar(
        "SELECT CAST(DATE '2024-01-31' + INTERVAL '1 month' AS VARCHAR) FROM intervals WHERE id = 1",
        "2024-02-29 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(DATE '2024-01-01' - INTERVAL '1 day' AS VARCHAR) FROM intervals WHERE id = 1",
        "2023-12-31 00:00:00",
    );

    // TIMESTAMP と INTERVAL。月末は切り詰める。
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '1 month' AS VARCHAR) FROM intervals WHERE id = 1",
        "2024-02-29 12:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-03-31 00:00:00' - INTERVAL '1 month' AS VARCHAR) FROM intervals WHERE id = 1",
        "2024-02-29 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 day 2 hours 3 microseconds' AS VARCHAR) FROM intervals WHERE id = 1",
        "2024-01-02 02:00:00.000003",
    );
    assert_single(
        "SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' + INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_02),
    );
    assert_single(
        "SELECT INTERVAL '1 day' + TIMESTAMPTZ '2024-01-01 00:00:00+00' FROM intervals WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_02),
    );

    // TIME と INTERVAL。月と日は無視し、24 時間で折り返す。
    assert_single(
        "SELECT TIME '01:00:00' + INTERVAL '2 hours' FROM intervals WHERE id = 1",
        Type::Time,
        Value::Time(10_800_000_000),
    );
    assert_single(
        "SELECT INTERVAL '2 hours' + TIME '01:00:00' FROM intervals WHERE id = 1",
        Type::Time,
        Value::Time(10_800_000_000),
    );
    assert_single(
        "SELECT TIME '01:00:00' - INTERVAL '2 hours' FROM intervals WHERE id = 1",
        Type::Time,
        Value::Time(82_800_000_000),
    );
    assert_single(
        "SELECT TIME '01:00:00' + INTERVAL '1 month 2 days' FROM intervals WHERE id = 1",
        Type::Time,
        Value::Time(3_600_000_000),
    );

    // TIMESTAMP どうしの差は INTERVAL。日数は 0 方向へ切り捨てる。
    assert_single(
        "SELECT TIMESTAMP '2024-01-02 00:00:01' - TIMESTAMP '2024-01-01 00:00:00' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 1_000_000)),
    );
    assert_single(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' - TIMESTAMP '2024-01-02 00:00:01' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, -1_000_000)),
    );
    assert_single(
        "SELECT DATE '2024-01-01' - TIMESTAMP '2024-01-02 00:00:01' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, -1_000_000)),
    );
    assert_single(
        "SELECT TIMESTAMP '2024-01-02 00:00:01' - DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 1_000_000)),
    );
    assert_single(
        "SELECT TIMESTAMPTZ '2024-01-02 00:00:00+00' - TIMESTAMP '2024-01-01 00:00:00' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );
    assert_single(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' - TIMESTAMPTZ '2024-01-02 00:00:00+00' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, 0)),
    );
    assert_single(
        "SELECT DATE '2024-01-01' - TIMESTAMPTZ '2024-01-02 00:00:00+00' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, 0)),
    );
    assert_single(
        "SELECT TIMESTAMPTZ '2024-01-02 00:00:00+00' - DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 0)),
    );

    // 拒否する組み合わせ
    for sql in [
        "SELECT 1 - DATE '2024-01-01' FROM intervals WHERE id = 1",
        "SELECT DATE '2024-01-01' + CAST(1 AS BIGINT) FROM intervals WHERE id = 1",
        "SELECT DATE '2024-01-01' + DATE '2024-01-02' FROM intervals WHERE id = 1",
        "SELECT DATE '2024-01-01' + TIMESTAMP '2024-01-02 00:00:00' FROM intervals WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 00:00:00' + TIME '01:00:00' FROM intervals WHERE id = 1",
        "SELECT TIME '01:00:00' - TIME '00:30:00' FROM intervals WHERE id = 1",
        "SELECT INTERVAL '1 day' - DATE '2024-01-01' FROM intervals WHERE id = 1",
        "SELECT INTERVAL '1 day' + 1 FROM intervals WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "拒否する時間型の演算: {sql}"
        );
    }
}

#[test]
fn interval_arithmetic_matches_duckdb() {
    // フィールドを正規化せずに足し引きする。
    assert_single(
        "SELECT INTERVAL '1 day' + INTERVAL '2 days' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 3, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 month' - INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(1, -1, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 day' + INTERVAL '24 hours' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 1, 86_400_000_000)),
    );
    assert_single(
        "SELECT -INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, -1, 0)),
    );

    // 整数倍はフィールドごと、小数倍は下位の単位へ繰り下げる。
    assert_single(
        "SELECT INTERVAL '1 day' * 2 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 2, 0)),
    );
    assert_single(
        "SELECT 2 * INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 2, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 day' * 2.5 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 2, 43_200_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1 month' * 0.5 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 15, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 day' / 2 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 43_200_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1 month' / 2 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 15, 0)),
    );
    assert_single(
        "SELECT INTERVAL '1 day' / 3 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 28_800_000_000)),
    );
    assert_single(
        "SELECT INTERVAL '1 microsecond' * 0.5 FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 0)),
    );

    // 0 除算と桁あふれ
    assert_eq!(
        run_error("SELECT INTERVAL '1 day' / 0 FROM intervals WHERE id = 1"),
        ExecErrorKind::DivisionByZero,
        "INTERVAL の 0 除算"
    );
    assert_eq!(
        run_error("SELECT INTERVAL '1 day' / 0.0 FROM intervals WHERE id = 1"),
        ExecErrorKind::DivisionByZero,
        "INTERVAL の小数の 0 除算"
    );
    assert_eq!(
        run_error("SELECT INTERVAL '2147483647 days' * 2 FROM intervals WHERE id = 1"),
        ExecErrorKind::Overflow,
        "INTERVAL の整数倍の桁あふれ"
    );
    assert_eq!(
        run_error(
            "SELECT INTERVAL '1 day' * CAST(2147483648 AS BIGINT) FROM intervals WHERE id = 1"
        ),
        ExecErrorKind::Overflow,
        "INTERVAL の係数が INT32 を超える"
    );

    // 拒否する組み合わせ
    for sql in [
        "SELECT INTERVAL '1 day' * INTERVAL '2 days' FROM intervals WHERE id = 1",
        "SELECT INTERVAL '1 day' / INTERVAL '2 days' FROM intervals WHERE id = 1",
        "SELECT 2 / INTERVAL '1 day' FROM intervals WHERE id = 1",
        "SELECT INTERVAL '1 day' % 2 FROM intervals WHERE id = 1",
        "SELECT INTERVAL '1 day' // 2 FROM intervals WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "拒否する INTERVAL の演算: {sql}"
        );
    }
}

#[test]
fn interval_comparison_and_null_handling_match_duckdb() {
    // 比較は 1 か月 = 30 日、1 日 = 24 時間で正規化する。
    assert_single(
        "SELECT INTERVAL '1 month' = INTERVAL '30 days' FROM intervals WHERE id = 1",
        Type::Boolean,
        Value::Boolean(true),
    );
    assert_single(
        "SELECT INTERVAL '1 day' = INTERVAL '24 hours' FROM intervals WHERE id = 1",
        Type::Boolean,
        Value::Boolean(true),
    );
    assert_single(
        "SELECT INTERVAL '1 month' < INTERVAL '31 days' FROM intervals WHERE id = 1",
        Type::Boolean,
        Value::Boolean(true),
    );
    assert_single(
        "SELECT INTERVAL '1 month' = INTERVAL '31 days' FROM intervals WHERE id = 1",
        Type::Boolean,
        Value::Boolean(false),
    );
    assert_single(
        "SELECT INTERVAL '1 day' = NULL FROM intervals WHERE id = 1",
        Type::Boolean,
        Value::Null,
    );

    // 型なし NULL との組み合わせは DuckDB の束縛結果に合わせる。
    assert_single(
        "SELECT CAST(NULL AS INTERVAL) + INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT INTERVAL '1 day' - NULL FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT INTERVAL '1 day' * NULL FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT NULL * INTERVAL '1 day' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT INTERVAL '1 day' / NULL FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT DATE '2024-01-01' + NULL FROM intervals WHERE id = 1",
        Type::Date,
        Value::Null,
    );
    assert_single(
        "SELECT NULL - DATE '2024-01-01' FROM intervals WHERE id = 1",
        Type::Int64,
        Value::Null,
    );
    assert_single(
        "SELECT NULL - TIMESTAMP '2024-01-01 00:00:00' FROM intervals WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT TIME '01:00:00' - NULL FROM intervals WHERE id = 1",
        Type::Time,
        Value::Null,
    );

    for sql in [
        "SELECT INTERVAL '1 day' + NULL FROM intervals WHERE id = 1",
        "SELECT NULL + INTERVAL '1 day' FROM intervals WHERE id = 1",
        "SELECT NULL - INTERVAL '1 day' FROM intervals WHERE id = 1",
        "SELECT NULL / INTERVAL '1 day' FROM intervals WHERE id = 1",
        "SELECT TIME '01:00:00' + NULL FROM intervals WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "束縛できない NULL との演算: {sql}"
        );
    }
}

#[test]
fn interval_sorting_grouping_and_aggregates_match_duckdb() {
    // 正規化した順序で並べる。等しくなる組は重複を除いて数える。
    let result =
        run("SELECT id, iv FROM intervals WHERE id IN (13, 11, 3, 10, 6, 1, 8) ORDER BY iv, id");
    let ids: Vec<i64> = result.columns[0]
        .values
        .iter()
        .map(|value| match value {
            Value::Int64(value) => *value,
            other => panic!("Int64 の値だけを期待した: {other:?}"),
        })
        .collect();
    assert_eq!(
        ids,
        vec![13, 11, 3, 10, 6, 1, 8],
        "正規化した INTERVAL の順序で並ぶ"
    );

    assert_single(
        "SELECT count(DISTINCT iv) FROM intervals",
        Type::Int64,
        Value::Int64(7),
    );

    let grouped = run("SELECT count(*) AS n FROM intervals GROUP BY iv");
    let mut counts = int64_values(&grouped);
    counts.sort_unstable();
    assert_eq!(
        counts,
        vec![1, 1, 1, 1, 2, 2, 3, 3],
        "正規化して等しい INTERVAL を同じグループにまとめる"
    );

    // min と max は正規化した順序で選ぶ。
    let result = run("SELECT min(iv), max(iv) FROM intervals");
    assert_eq!(
        result.columns[0].data_type,
        Type::Interval,
        "min の結果型は INTERVAL"
    );
    assert_eq!(
        result.columns[0].values[0],
        Value::Interval(Interval::new(0, 0, 0)),
        "min は最小の INTERVAL"
    );
    assert_eq!(
        result.columns[1].values[0],
        Value::Interval(Interval::new(2, 0, 0)),
        "max は最大の INTERVAL"
    );

    // arg_max と arg_min は値の順序で arg を選ぶ。
    assert_single(
        "SELECT arg_max(id, iv) FROM intervals",
        Type::Int64,
        Value::Int64(8),
    );
    assert_single(
        "SELECT arg_min(id, iv) FROM intervals",
        Type::Int64,
        Value::Int64(13),
    );

    // avg は月と日の余りを下位の単位へ配分し、マイクロ秒の余りはそのまま足す。
    assert_single(
        "SELECT avg(iv) FROM intervals WHERE id IN (1, 2)",
        Type::Interval,
        Value::Interval(Interval::new(0, 30, 0)),
    );
    assert_single(
        "SELECT avg(iv) FROM intervals WHERE id IN (3, 4)",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 86_400_000_000)),
    );
    assert_single(
        "SELECT avg(iv) FROM intervals WHERE id IN (11, 12, 13, 14)",
        Type::Interval,
        Value::Interval(Interval::new(0, 0, 2)),
    );
    assert_single(
        "SELECT avg(iv) FROM intervals WHERE id = 5",
        Type::Interval,
        Value::Null,
    );

    // sum(INTERVAL) は DuckDB にもない。
    assert_eq!(
        bind_error("SELECT sum(iv) FROM intervals"),
        BindErrorKind::Type,
        "sum(INTERVAL) は束縛できない"
    );
}

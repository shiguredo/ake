//! DATE、TIME、INTERVAL に対する date_part と EXTRACT の統合テスト。
//!
//! 受理単位、結果型、DuckDB 2.0.1 独特の INTERVAL の計算を確かめる。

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

fn assert_single(sql: &str, expected_type: Type, expected_value: Value) {
    let result = run(sql);
    assert_eq!(result.row_count, 1, "1 行の結果になる: {sql}");
    assert_eq!(result.columns.len(), 1, "1 列の結果になる: {sql}");
    assert_eq!(
        result.columns[0].data_type, expected_type,
        "結果の型が一致する: {sql}"
    );
    assert_eq!(
        result.columns[0].values[0], expected_value,
        "結果の値が一致する: {sql}"
    );
}

fn assert_bigint(sql: &str, expected: i64) {
    assert_single(sql, Type::Int64, Value::Int64(expected));
}

fn assert_double(sql: &str, expected: f64) {
    let result = run(sql);
    assert_eq!(
        result.columns[0].data_type,
        Type::Float64,
        "DOUBLE の結果になる: {sql}"
    );
    let Value::Float64(actual) = result.columns[0].values[0] else {
        panic!("DOUBLE の値だけを期待した: {sql}");
    };
    let scale = actual.abs().max(expected.abs()).max(1.0);
    assert!(
        (actual - expected).abs() <= 1e-12 * scale,
        "結果の値が一致する: sql={sql}, actual={actual}, expected={expected}"
    );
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
fn date_part_on_date_matches_duckdb() {
    assert_bigint(
        "SELECT date_part('year', DATE '2024-03-15') FROM events WHERE id = 1",
        2024,
    );
    assert_bigint(
        "SELECT date_part('quarter', DATE '2024-03-15') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('week', DATE '2024-03-15') FROM events WHERE id = 1",
        11,
    );
    assert_bigint(
        "SELECT date_part('day', DATE '2024-03-15') FROM events WHERE id = 1",
        15,
    );
    assert_bigint(
        "SELECT date_part('hour', DATE '2024-03-15') FROM events WHERE id = 1",
        0,
    );
    assert_bigint(
        "SELECT date_part('yearweek', DATE '2024-03-15') FROM events WHERE id = 1",
        202_411,
    );
    assert_double(
        "SELECT date_part('epoch', DATE '2024-03-15') FROM events WHERE id = 1",
        1_710_460_800.0,
    );
    assert_double(
        "SELECT date_part('julian', DATE '2024-03-15') FROM events WHERE id = 1",
        2_460_385.0,
    );
    assert_bigint(
        "SELECT EXTRACT(YEAR FROM DATE '2024-03-15') FROM events WHERE id = 1",
        2024,
    );
    assert_bigint(
        "SELECT EXTRACT(DOW FROM DATE '2024-03-15') FROM events WHERE id = 1",
        5,
    );

    // 紀元前の年と世紀
    assert_bigint(
        "SELECT date_part('year', DATE '0001-01-01 (BC)') FROM events WHERE id = 1",
        0,
    );
    assert_bigint(
        "SELECT date_part('century', DATE '0001-01-01 (BC)') FROM events WHERE id = 1",
        -1,
    );

    // DATE の極端な値でも、TIMESTAMP の範囲を超えずに計算する。
    assert_double(
        "SELECT date_part('epoch', DATE '999999-12-31') FROM events WHERE id = 1",
        31_494_784_694_400.0,
    );
    assert_double(
        "SELECT date_part('julian', DATE '999999-12-31') FROM events WHERE id = 1",
        366_963_559.0,
    );

    // DATE ではタイムゾーンの単位を扱わない。
    for unit in ["timezone", "timezone_hour", "timezone_minute"] {
        assert_eq!(
            run_error(&format!(
                "SELECT date_part('{unit}', DATE '2024-03-15') FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "DATE のタイムゾーン単位: {unit}"
        );
    }
}

#[test]
fn date_part_on_time_matches_duckdb() {
    assert_bigint(
        "SELECT date_part('hour', TIME '24:00:00') FROM events WHERE id = 1",
        24,
    );
    assert_bigint(
        "SELECT date_part('minute', TIME '24:00:00') FROM events WHERE id = 1",
        0,
    );
    assert_bigint(
        "SELECT date_part('hour', TIME '01:02:03.456789') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('minute', TIME '01:02:03.456789') FROM events WHERE id = 1",
        2,
    );
    assert_bigint(
        "SELECT date_part('second', TIME '01:02:03.456789') FROM events WHERE id = 1",
        3,
    );
    assert_bigint(
        "SELECT date_part('millisecond', TIME '01:02:03.456789') FROM events WHERE id = 1",
        3456,
    );
    assert_bigint(
        "SELECT date_part('microsecond', TIME '01:02:03.456789') FROM events WHERE id = 1",
        3_456_789,
    );
    assert_double(
        "SELECT date_part('epoch', TIME '24:00:00') FROM events WHERE id = 1",
        86_400.0,
    );
    assert_double(
        "SELECT date_part('epoch', TIME '01:02:03.456789') FROM events WHERE id = 1",
        3_723.456_789,
    );
    for unit in ["timezone", "timezone_hour", "timezone_minute"] {
        assert_bigint(
            &format!("SELECT date_part('{unit}', TIME '01:02:03.456789') FROM events WHERE id = 1"),
            0,
        );
    }
    assert_bigint(
        "SELECT EXTRACT(HOUR FROM TIME '24:00:00') FROM events WHERE id = 1",
        24,
    );

    // TIME では日付の単位を扱わない。
    for unit in ["year", "month", "day", "week", "julian"] {
        assert_eq!(
            run_error(&format!(
                "SELECT date_part('{unit}', TIME '01:02:03.456789') FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "TIME の日付単位: {unit}"
        );
    }
}

#[test]
fn date_part_on_interval_matches_duckdb() {
    let value = "INTERVAL '1 year 2 months 3 days 04:05:06.789123'";
    for (unit, expected) in [
        ("year", 1),
        ("quarter", 1),
        ("month", 2),
        ("day", 3),
        ("hour", 4),
        ("minute", 5),
        ("second", 6),
        ("millisecond", 6789),
        ("microsecond", 6_789_123),
        ("century", 0),
        ("decade", 0),
        ("millennium", 0),
    ] {
        assert_bigint(
            &format!("SELECT date_part('{unit}', {value}) FROM events WHERE id = 1"),
            expected,
        );
    }
    assert_double(
        &format!("SELECT date_part('epoch', {value}) FROM events WHERE id = 1"),
        37_015_506.789_123,
    );
    assert_bigint(
        "SELECT EXTRACT(MONTH FROM INTERVAL '1 year 2 months 3 days 04:05:06.789123') FROM events WHERE id = 1",
        2,
    );

    // 負の値では、年と月の余り、時刻の各成分が被除数と同じ符号になる。
    let negative = "INTERVAL '-1 year -2 months -3 days -04:05:06.789123'";
    for (unit, expected) in [
        ("year", -1),
        ("quarter", 1),
        ("month", -2),
        ("day", -3),
        ("hour", -4),
        ("minute", -5),
        ("second", -6),
        ("millisecond", -6789),
        ("microsecond", -6_789_123),
    ] {
        assert_bigint(
            &format!("SELECT date_part('{unit}', {negative}) FROM events WHERE id = 1"),
            expected,
        );
    }
    assert_double(
        &format!("SELECT date_part('epoch', {negative}) FROM events WHERE id = 1"),
        -37_015_506.789_123,
    );

    // 年を無視する quarter と、月の余りを使う month
    assert_bigint(
        "SELECT date_part('year', INTERVAL '14 months') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('quarter', INTERVAL '14 months') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('month', INTERVAL '14 months') FROM events WHERE id = 1",
        2,
    );
    assert_bigint(
        "SELECT date_part('year', INTERVAL '-14 months') FROM events WHERE id = 1",
        -1,
    );
    assert_bigint(
        "SELECT date_part('quarter', INTERVAL '-14 months') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('month', INTERVAL '-14 months') FROM events WHERE id = 1",
        -2,
    );
    assert_bigint(
        "SELECT date_part('quarter', INTERVAL '-3 months') FROM events WHERE id = 1",
        0,
    );
    assert_double(
        "SELECT date_part('epoch', INTERVAL '14 months') FROM events WHERE id = 1",
        36_741_600.0,
    );
    assert_double(
        "SELECT date_part('epoch', INTERVAL '-14 months') FROM events WHERE id = 1",
        -36_741_600.0,
    );

    // 25 時間は日へ繰り上がらず、時刻の成分として 25 になる。
    assert_bigint(
        "SELECT date_part('hour', INTERVAL '25 hours') FROM events WHERE id = 1",
        25,
    );
    assert_bigint(
        "SELECT date_part('quarter', INTERVAL '25 hours') FROM events WHERE id = 1",
        1,
    );
    assert_double(
        "SELECT date_part('epoch', INTERVAL '25 hours') FROM events WHERE id = 1",
        90_000.0,
    );

    // 世紀・十年・千年紀は年の部分から計算する。
    assert_bigint(
        "SELECT date_part('century', INTERVAL '100 years') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('decade', INTERVAL '100 years') FROM events WHERE id = 1",
        10,
    );
    assert_bigint(
        "SELECT date_part('century', INTERVAL '1000 years') FROM events WHERE id = 1",
        10,
    );
    assert_bigint(
        "SELECT date_part('millennium', INTERVAL '1000 years') FROM events WHERE id = 1",
        1,
    );
    assert_bigint(
        "SELECT date_part('century', INTERVAL '-100 years') FROM events WHERE id = 1",
        -1,
    );
    assert_bigint(
        "SELECT date_part('decade', INTERVAL '-100 years') FROM events WHERE id = 1",
        -10,
    );

    // INTERVAL では扱わない単位
    for unit in [
        "week",
        "julian",
        "era",
        "timezone",
        "timezone_hour",
        "timezone_minute",
        "yearweek",
        "dayofweek",
    ] {
        assert_eq!(
            run_error(&format!(
                "SELECT date_part('{unit}', {value}) FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "INTERVAL の未対応単位: {unit}"
        );
    }
}

#[test]
fn date_part_supports_yearweek_and_rejects_unsupported_inputs() {
    // 既存の TIMESTAMP でも yearweek を使える。
    assert_bigint(
        "SELECT date_part('yearweek', TIMESTAMP '2024-03-15 01:02:03.456789') FROM events WHERE id = 1",
        202_411,
    );
    assert_bigint(
        "SELECT EXTRACT(YEARWEEK FROM TIMESTAMP '2024-03-15 01:02:03.456789') FROM events WHERE id = 1",
        202_411,
    );

    // 型付き NULL は結果型を保って NULL を返す。
    assert_single(
        "SELECT date_part('year', CAST(NULL AS DATE)) FROM events WHERE id = 1",
        Type::Int64,
        Value::Null,
    );
    assert_single(
        "SELECT date_part('epoch', CAST(NULL AS TIME)) FROM events WHERE id = 1",
        Type::Float64,
        Value::Null,
    );
    assert_single(
        "SELECT date_part(NULL, DATE '2024-03-15') FROM events WHERE id = 1",
        Type::Float64,
        Value::Null,
    );

    // 入力に使えない型は束縛できない。
    for sql in [
        "SELECT date_part('year', '2024-03-15') FROM events WHERE id = 1",
        "SELECT date_part('year', NULL) FROM events WHERE id = 1",
        "SELECT date_part(1, DATE '2024-03-15') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "date_part の入力型: {sql}"
        );
    }
}

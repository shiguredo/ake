//! DATE、TIME、INTERVAL に対する時間関数の統合テスト。
//!
//! `date_trunc`、`epoch_ms`、`date_diff`、`date_sub`、`strftime`、成分関数が
//! DuckDB 2.0.1 と同じ受理型、戻り値型、結果、エラーになることを確かめる。
//! 期待値は DuckDB 2.0.1 の CLI で確認した。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::QueryResult;
use ake_sql::interval::Interval;
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// 2024-01-15 の 1970-01-01 からの日数。
const DAY_2024_01_15: i32 = 19_737;
/// 2024-06-15 00:00:00 のマイクロ秒。
const T_2024_06_15: i64 = 1_718_409_600_000_000;
/// 2024-06-01 00:00:00 のマイクロ秒。
const T_2024_06_01: i64 = 1_717_200_000_000_000;
/// 2024-01-01 00:00:00 のマイクロ秒。
const T_2024_01_01: i64 = 1_704_067_200_000_000;
/// 2024-06-10 00:00:00 (2024-06-15 を含む週の月曜日) のマイクロ秒。
const T_2024_06_10: i64 = 1_717_977_600_000_000;
/// 12:34:56.123456 の真夜中からのマイクロ秒。
const TIME_12_34_56_123456: i64 = 45_296_123_456;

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
                name: String::from("d"),
                data_type: Type::Date,
                nullable: true,
            },
            ColumnDef {
                name: String::from("t"),
                data_type: Type::Time,
                nullable: true,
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
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Date(DAY_2024_01_15),
                Value::Time(TIME_12_34_56_123456),
                Value::Interval(Interval::new(14, 3, 14_706_789_000)),
            ],
            vec![Value::Int64(2), Value::Null, Value::Null, Value::Null],
        ],
        &[Type::Int64, Type::Date, Type::Time, Type::Interval],
    )
    .expect("バッチを作れる")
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

fn assert_varchar(sql: &str, expected: &str) {
    assert_single(sql, Type::Varchar, Value::Varchar(String::from(expected)));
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
fn date_trunc_accepts_date_and_interval() {
    // DATE は TIMESTAMP へ変換してから切り捨てるため、戻り値も TIMESTAMP になる
    for (part, expected) in [
        ("day", T_2024_06_15),
        ("hour", T_2024_06_15),
        ("microsecond", T_2024_06_15),
        ("month", T_2024_06_01),
        ("year", T_2024_01_01),
        ("week", T_2024_06_10),
    ] {
        assert_single(
            &format!("SELECT date_trunc('{part}', DATE '2024-06-15') FROM events WHERE id = 1"),
            Type::Timestamp,
            Value::Timestamp(expected),
        );
    }
    // 型付き NULL は NULL を返し、part の検証より先に短絡する
    assert_single(
        "SELECT date_trunc('hour', CAST(NULL AS DATE)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT date_trunc('bogus', CAST(NULL AS DATE)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    // TIMESTAMP で表せない DATE は DuckDB と同じく実行時エラーになる
    assert_eq!(
        run_error("SELECT date_trunc('year', DATE '5881580-07-10') FROM events WHERE id = 1"),
        ExecErrorKind::Overflow,
        "TIMESTAMP の範囲を超える DATE の date_trunc"
    );
    // TIME は date_trunc の引数にならない
    assert_eq!(
        bind_error("SELECT date_trunc('day', TIME '12:34:56') FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "TIME の date_trunc は束縛エラー"
    );

    let interval = Interval::new(14, 3, 14_706_789_000);
    // INTERVAL は暦月と暦日とマイクロ秒をそれぞれ切り捨てる
    for (part, expected) in [
        ("millennium", Interval::new(0, 0, 0)),
        ("century", Interval::new(0, 0, 0)),
        ("decade", Interval::new(0, 0, 0)),
        ("year", Interval::new(12, 0, 0)),
        ("quarter", Interval::new(12, 0, 0)),
        ("month", Interval::new(14, 0, 0)),
        ("week", Interval::new(14, 0, 0)),
        ("day", Interval::new(14, 3, 0)),
        ("hour", Interval::new(14, 3, 14_400_000_000)),
        ("minute", Interval::new(14, 3, 14_700_000_000)),
        ("second", Interval::new(14, 3, 14_706_000_000)),
        ("millisecond", Interval::new(14, 3, 14_706_789_000)),
        ("microsecond", interval),
    ] {
        assert_single(
            &format!(
                "SELECT date_trunc('{part}', INTERVAL '1 year 2 months 3 days 04:05:06.789') FROM events WHERE id = 1"
            ),
            Type::Interval,
            Value::Interval(expected),
        );
    }
    // 負の INTERVAL は 0 方向へ切り捨てる
    for (part, expected) in [
        ("year", Interval::new(-12, 0, 0)),
        ("month", Interval::new(-14, 0, 0)),
        ("week", Interval::new(-14, 0, 0)),
        ("day", Interval::new(-14, -3, 0)),
        ("hour", Interval::new(-14, -3, -14_400_000_000)),
        ("second", Interval::new(-14, -3, -14_706_000_000)),
    ] {
        assert_single(
            &format!(
                "SELECT date_trunc('{part}', INTERVAL '-1 year -2 months -3 days -04:05:06.789') FROM events WHERE id = 1"
            ),
            Type::Interval,
            Value::Interval(expected),
        );
    }
    // 週は日を 7 の倍数へ、四半期と十年と世紀と千年紀は月をそれぞれの幅へ切り捨てる
    for (sql, expected) in [
        (
            "SELECT date_trunc('week', INTERVAL '10 days') FROM events WHERE id = 1",
            Interval::new(0, 7, 0),
        ),
        (
            "SELECT date_trunc('week', INTERVAL '-10 days') FROM events WHERE id = 1",
            Interval::new(0, -7, 0),
        ),
        (
            "SELECT date_trunc('week', INTERVAL '20 days 5 hours') FROM events WHERE id = 1",
            Interval::new(0, 14, 0),
        ),
        (
            "SELECT date_trunc('quarter', INTERVAL '5 months') FROM events WHERE id = 1",
            Interval::new(3, 0, 0),
        ),
        (
            "SELECT date_trunc('decade', INTERVAL '25 years') FROM events WHERE id = 1",
            Interval::new(240, 0, 0),
        ),
        (
            "SELECT date_trunc('century', INTERVAL '250 years') FROM events WHERE id = 1",
            Interval::new(2_400, 0, 0),
        ),
        (
            "SELECT date_trunc('millennium', INTERVAL '2500 years') FROM events WHERE id = 1",
            Interval::new(24_000, 0, 0),
        ),
    ] {
        assert_single(sql, Type::Interval, Value::Interval(expected));
    }
    // 型付き NULL の INTERVAL は NULL を返し、part の検証より先に短絡する
    assert_single(
        "SELECT date_trunc('hour', CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_single(
        "SELECT date_trunc('bogus', CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
        Type::Interval,
        Value::Null,
    );
    assert_eq!(
        run_error("SELECT date_trunc('bogus', INTERVAL '1 day') FROM events WHERE id = 1"),
        ExecErrorKind::InvalidInput,
        "未対応の part の date_trunc (INTERVAL)"
    );
}

#[test]
fn epoch_ms_accepts_date_time_and_interval() {
    for (sql, expected) in [
        (
            "SELECT epoch_ms(DATE '2024-01-15') FROM events WHERE id = 1",
            1_705_276_800_000,
        ),
        (
            "SELECT epoch_ms(DATE '1969-12-31') FROM events WHERE id = 1",
            -86_400_000,
        ),
        (
            "SELECT epoch_ms(DATE '5881580-07-10') FROM events WHERE id = 1",
            185_542_587_014_400_000,
        ),
        (
            "SELECT epoch_ms(TIME '12:34:56') FROM events WHERE id = 1",
            45_296_000,
        ),
        (
            "SELECT epoch_ms(TIME '12:34:56.789123') FROM events WHERE id = 1",
            45_296_789,
        ),
        (
            "SELECT epoch_ms(TIME '24:00:00') FROM events WHERE id = 1",
            86_400_000,
        ),
        (
            "SELECT epoch_ms(INTERVAL '1 day') FROM events WHERE id = 1",
            86_400_000,
        ),
        (
            "SELECT epoch_ms(INTERVAL '1 month') FROM events WHERE id = 1",
            2_592_000_000,
        ),
        (
            "SELECT epoch_ms(INTERVAL '1 year') FROM events WHERE id = 1",
            31_104_000_000,
        ),
        (
            "SELECT epoch_ms(INTERVAL '1 year 2 months 3 days 04:05:06.789') FROM events WHERE id = 1",
            36_561_906_789,
        ),
        (
            "SELECT epoch_ms(INTERVAL '1 day 2 hours 3.456 seconds') FROM events WHERE id = 1",
            93_603_456,
        ),
        // マイクロ秒からミリ秒への端数は 0 方向へ切り捨てる
        (
            "SELECT epoch_ms(INTERVAL '0.001999 seconds') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT epoch_ms(INTERVAL '-0.001999 seconds') FROM events WHERE id = 1",
            -1,
        ),
        (
            "SELECT epoch_ms(INTERVAL '-0.000001 seconds') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT epoch_ms(INTERVAL '-1.999 milliseconds') FROM events WHERE id = 1",
            -1,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }
    // 型付き NULL は BIGINT の NULL を返す
    for sql in [
        "SELECT epoch_ms(CAST(NULL AS DATE)) FROM events WHERE id = 1",
        "SELECT epoch_ms(CAST(NULL AS TIME)) FROM events WHERE id = 1",
        "SELECT epoch_ms(CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }
}

#[test]
fn date_diff_and_date_sub_accept_dates() {
    // date_diff はまたいだ単位の境界の数え方で、月と四半期と年も確かめる
    for (part, expected) in [
        ("microsecond", 86_400_000_000),
        ("millisecond", 86_400_000),
        ("second", 86_400),
        ("minute", 1_440),
        ("hour", 24),
        ("day", 1),
        ("week", 0),
        ("month", 1),
        ("quarter", 0),
        ("year", 0),
        ("isoyear", 0),
        ("decade", 0),
        ("century", 0),
        ("millennium", 0),
        ("epoch", 86_400),
        ("dow", 1),
        ("doy", 1),
        ("isodow", 1),
        ("julian", 1),
    ] {
        assert_single(
            &format!(
                "SELECT date_diff('{part}', DATE '2024-01-31', DATE '2024-02-01') FROM events WHERE id = 1"
            ),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    for (sql, expected) in [
        (
            "SELECT date_diff('month', DATE '2024-01-31', DATE '2024-02-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('quarter', DATE '2024-03-31', DATE '2024-04-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('year', DATE '2023-12-31', DATE '2024-01-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('day', DATE '2024-01-01', DATE '5881580-07-10') FROM events WHERE id = 1",
            2_147_463_923,
        ),
        (
            "SELECT date_diff('year', DATE '2024-01-01', DATE '5881580-07-10') FROM events WHERE id = 1",
            5_879_556,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }
    // TIMESTAMP で表せない DATE のマイクロ秒単位は実行時エラーになる
    assert_eq!(
        run_error(
            "SELECT date_diff('microsecond', DATE '2024-01-01', DATE '5881580-07-10') FROM events WHERE id = 1"
        ),
        ExecErrorKind::Overflow,
        "DATE の date_diff のオーバーフロー"
    );
    // NULL は単位の対応より先に NULL を返す
    for sql in [
        "SELECT date_diff('day', DATE '2024-01-01', NULL) FROM events WHERE id = 1",
        "SELECT date_diff('day', NULL, DATE '2024-01-01') FROM events WHERE id = 1",
        "SELECT date_diff('day', CAST(NULL AS DATE), CAST(NULL AS DATE)) FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }
    // DATE と TIMESTAMP と TIMESTAMPTZ は混ぜられる
    for (sql, expected) in [
        (
            "SELECT date_diff('day', DATE '2024-01-01', TIMESTAMP '2024-01-03 12:00:00') FROM events WHERE id = 1",
            2,
        ),
        (
            "SELECT date_diff('hour', DATE '2024-01-01', TIMESTAMP '2024-01-02 01:00:00') FROM events WHERE id = 1",
            25,
        ),
        (
            "SELECT date_diff('microsecond', DATE '2024-01-01', TIMESTAMP '2024-01-02 01:00:00') FROM events WHERE id = 1",
            90_000_000_000,
        ),
        (
            "SELECT date_diff('hour', DATE '2024-01-01', TIMESTAMPTZ '2024-01-02 01:00:00+00') FROM events WHERE id = 1",
            25,
        ),
        (
            "SELECT date_sub('day', DATE '2024-01-01', TIMESTAMPTZ '2024-01-03 00:00:00+00') FROM events WHERE id = 1",
            2,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }
    // DATE と TIME、DATE と INTERVAL は混ぜられない
    for sql in [
        "SELECT date_diff('day', DATE '2024-01-01', TIME '01:00:00') FROM events WHERE id = 1",
        "SELECT date_diff('day', TIME '01:00:00', DATE '2024-01-01') FROM events WHERE id = 1",
        "SELECT date_diff('day', DATE '2024-01-01', INTERVAL '1 day') FROM events WHERE id = 1",
        "SELECT date_diff('day', INTERVAL '1 day', INTERVAL '2 days') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "DATE の date_diff の型: {sql}"
        );
    }

    // date_sub は完了した単位の数で、月末の切り詰めも確かめる
    for (part, expected) in [
        ("microsecond", 2_505_600_000_000),
        ("millisecond", 2_505_600_000),
        ("second", 2_505_600),
        ("minute", 41_760),
        ("hour", 696),
        ("day", 29),
        ("week", 4),
        ("month", 1),
        ("quarter", 0),
        ("year", 0),
        ("isoyear", 0),
        ("decade", 0),
        ("century", 0),
        ("millennium", 0),
        ("epoch", 2_505_600),
        ("dow", 29),
        ("doy", 29),
        ("isodow", 29),
        ("julian", 29),
    ] {
        assert_single(
            &format!(
                "SELECT date_sub('{part}', DATE '2024-01-31', DATE '2024-02-29') FROM events WHERE id = 1"
            ),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    for (sql, expected) in [
        (
            "SELECT date_sub('month', DATE '2024-01-31', DATE '2024-02-28') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_sub('day', DATE '2024-02-29', DATE '2024-01-31') FROM events WHERE id = 1",
            -29,
        ),
        (
            "SELECT date_sub('month', DATE '2024-02-29', DATE '2024-01-31') FROM events WHERE id = 1",
            -1,
        ),
        (
            "SELECT date_sub('year', DATE '2024-02-29', DATE '2023-02-28') FROM events WHERE id = 1",
            -1,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }
    // date_sub は DATE を TIMESTAMP へ変換してから数えるため、極端な DATE は実行時エラーになる
    assert_eq!(
        run_error(
            "SELECT date_sub('day', DATE '2024-01-01', DATE '5881580-07-10') FROM events WHERE id = 1"
        ),
        ExecErrorKind::Overflow,
        "DATE の date_sub のオーバーフロー"
    );
}

#[test]
fn date_diff_and_date_sub_accept_times() {
    // DATE と同じく、date_diff は境界の数、date_sub は完了した単位の数
    for function in ["date_diff", "date_sub"] {
        for (part, expected) in [
            ("microsecond", 8_100_000_000),
            ("millisecond", 8_100_000),
            ("second", 8_100),
            ("minute", 135),
            ("hour", 2),
            ("epoch", 8_100),
        ] {
            assert_single(
                &format!(
                    "SELECT {function}('{part}', TIME '01:30:00', TIME '03:45:00') FROM events WHERE id = 1"
                ),
                Type::Int64,
                Value::Int64(expected),
            );
        }
    }
    for (sql, expected) in [
        (
            "SELECT date_diff('microsecond', TIME '03:45:00', TIME '01:30:00') FROM events WHERE id = 1",
            -8_100_000_000,
        ),
        (
            "SELECT date_diff('hour', TIME '03:45:00', TIME '01:30:00') FROM events WHERE id = 1",
            -2,
        ),
        (
            "SELECT date_diff('hour', TIME '23:00:00', TIME '24:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('hour', TIME '23:00:00', TIME '24:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('microsecond', TIME '03:45:00', TIME '01:30:00') FROM events WHERE id = 1",
            -8_100_000_000,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }
    // NULL は単位の対応より先に NULL を返す
    for sql in [
        "SELECT date_diff('day', TIME '01:30:00', NULL) FROM events WHERE id = 1",
        "SELECT date_diff('day', NULL, TIME '01:30:00') FROM events WHERE id = 1",
        "SELECT date_diff('day', CAST(NULL AS TIME), CAST(NULL AS TIME)) FROM events WHERE id = 1",
        "SELECT date_sub('day', CAST(NULL AS TIME), TIME '01:30:00') FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }
    // TIME に日以上の単位は実行時エラーになる
    for sql in [
        "SELECT date_diff('day', TIME '01:30:00', TIME '03:45:00') FROM events WHERE id = 1",
        "SELECT date_diff('week', TIME '01:30:00', TIME '03:45:00') FROM events WHERE id = 1",
        "SELECT date_sub('day', TIME '01:30:00', TIME '03:45:00') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "TIME に未対応の単位: {sql}"
        );
    }
    // TIME は DATE や TIMESTAMP と混ぜられない
    for sql in [
        "SELECT date_diff('day', TIME '01:30:00', DATE '2024-01-01') FROM events WHERE id = 1",
        "SELECT date_diff('day', DATE '2024-01-01', TIME '01:30:00') FROM events WHERE id = 1",
        "SELECT date_diff('day', TIME '01:30:00', TIMESTAMP '2024-01-01 01:30:00') FROM events WHERE id = 1",
        "SELECT date_diff('day', TIME '01:30:00', TIMESTAMPTZ '2024-01-01 01:30:00+00') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "TIME の date_diff の型: {sql}"
        );
    }
}

#[test]
fn strftime_formats_dates() {
    // DATE は真夜中の日時として整形し、%Z は空、%z は +00 になる
    assert_varchar(
        "SELECT strftime(DATE '2024-01-15', '%Y-%m-%d %H:%M:%S.%f %Z %z') FROM events WHERE id = 1",
        "2024-01-15 00:00:00.000000  +00",
    );
    assert_varchar(
        "SELECT strftime('%Y-%m-%d', DATE '2024-01-15') FROM events WHERE id = 1",
        "2024-01-15",
    );
    assert_varchar(
        "SELECT strftime(DATE '2024-01-15', '%c %x %T') FROM events WHERE id = 1",
        "2024-01-15 00:00:00 2024-01-15 00:00:00",
    );
    // TIMESTAMP で表せない DATE でも、DATE のまま年と曜日名と月名を整形できる
    assert_varchar(
        "SELECT strftime(DATE '5881580-07-10', '%Y-%m-%d %j %V %G %a %A %b %B') FROM events WHERE id = 1",
        "5881580-07-10 192 28 5881580 Thu Thursday Jul July",
    );
    // 書式は定数式ならリテラル以外でもよい
    assert_varchar(
        "SELECT strftime(DATE '2024-01-15', lower('%Y')) FROM events WHERE id = 1",
        "24",
    );
    assert_varchar(
        "SELECT strftime(DATE '2024-01-15', '%Y' || '-%m') FROM events WHERE id = 1",
        "2024-01",
    );

    // どちらかの引数が NULL なら NULL を返す。型なし NULL と書式リテラルの
    // 組み合わせも DATE として解決できる。
    for sql in [
        "SELECT strftime(CAST(NULL AS DATE), '%Y') FROM events WHERE id = 1",
        "SELECT strftime(DATE '2024-01-15', NULL) FROM events WHERE id = 1",
        "SELECT strftime(NULL, DATE '2024-01-15') FROM events WHERE id = 1",
        "SELECT strftime(NULL, '%Y') FROM events WHERE id = 1",
        "SELECT strftime('%Y', NULL) FROM events WHERE id = 1",
        "SELECT strftime(CAST(NULL AS DATE), '%Q') FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Varchar, Value::Null);
    }
    // 引数の型が違う場合と、書式が定数式でない場合は束縛エラーになる
    for sql in [
        "SELECT strftime(DATE '2024-01-15', DATE '2024-01-16') FROM events WHERE id = 1",
        "SELECT strftime(TIME '12:00:00', '%H') FROM events WHERE id = 1",
        "SELECT strftime(INTERVAL '1 day', '%H') FROM events WHERE id = 1",
        "SELECT strftime(NULL, NULL) FROM events WHERE id = 1",
        "SELECT strftime(DATE '2024-01-15', CAST(id AS VARCHAR)) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "strftime の引数の型と書式: {sql}"
        );
    }
    // 未対応の書式は実行時エラーになる
    for format in ["", "%Q", "abc%"] {
        assert_eq!(
            run_error(&format!(
                "SELECT strftime(DATE '2024-01-15', '{format}') FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "DATE の未対応の strftime の書式: {format}"
        );
    }
}

#[test]
fn component_functions_accept_dates() {
    // DATE は日付系の成分と時刻系の成分の両方を取り出せる。時刻系は 0 になる
    for (function, expected) in [
        ("year", 2024),
        ("quarter", 1),
        ("month", 1),
        ("week", 3),
        ("weekofyear", 3),
        ("day", 15),
        ("dayofmonth", 15),
        ("hour", 0),
        ("minute", 0),
        ("second", 0),
        ("millisecond", 0),
        ("microsecond", 0),
        ("nanosecond", 0),
        ("dayofweek", 1),
        ("weekday", 1),
        ("dayofyear", 15),
        ("isodow", 1),
        ("isoyear", 2024),
        ("century", 21),
        ("decade", 202),
        ("millennium", 3),
        ("era", 1),
        ("yearweek", 202_403),
    ] {
        assert_single(
            &format!("SELECT {function}(DATE '2024-01-15') FROM events WHERE id = 1"),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    assert_double(
        "SELECT epoch(DATE '2024-01-15') FROM events WHERE id = 1",
        1_705_276_800.0,
    );
    assert_double(
        "SELECT julian(DATE '2024-01-15') FROM events WHERE id = 1",
        2_460_325.0,
    );
    assert_varchar(
        "SELECT dayname(DATE '2024-01-15') FROM events WHERE id = 1",
        "Monday",
    );
    assert_varchar(
        "SELECT monthname(DATE '2024-01-15') FROM events WHERE id = 1",
        "January",
    );
    assert_single(
        "SELECT isfinite(DATE '2024-01-15') FROM events WHERE id = 1",
        Type::Boolean,
        Value::Boolean(true),
    );
    assert_single(
        "SELECT epoch_us(DATE '2024-01-15') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_705_276_800_000_000),
    );
    assert_single(
        "SELECT epoch_ns(DATE '2024-01-15') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_705_276_800_000_000_000),
    );
    // DATE にタイムゾーンの成分はない
    for sql in [
        "SELECT timezone(DATE '2024-01-15') FROM events WHERE id = 1",
        "SELECT timezone_hour(DATE '2024-01-15') FROM events WHERE id = 1",
        "SELECT timezone_minute(DATE '2024-01-15') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "DATE に未対応の成分: {sql}"
        );
    }
    // TIMESTAMP で表せない DATE でも、日付の成分はそのまま取り出せる
    assert_single(
        "SELECT year(DATE '5881580-07-10') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(5_881_580),
    );
    assert_varchar(
        "SELECT dayname(DATE '5881580-07-10') FROM events WHERE id = 1",
        "Thursday",
    );
    assert_varchar(
        "SELECT monthname(DATE '5881580-07-10') FROM events WHERE id = 1",
        "July",
    );
    // 一方でマイクロ秒とナノ秒のエポック値は BIGINT の範囲を超える
    for sql in [
        "SELECT epoch_us(DATE '5881580-07-10') FROM events WHERE id = 1",
        "SELECT epoch_ns(DATE '5881580-07-10') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Overflow,
            "DATE のエポック値のオーバーフロー: {sql}"
        );
    }
    // 型付き NULL は戻り値型の NULL になる。単位の対応より先に短絡する
    for (sql, data_type) in [
        (
            "SELECT year(CAST(NULL AS DATE)) FROM events WHERE id = 1",
            Type::Int64,
        ),
        (
            "SELECT epoch_us(CAST(NULL AS DATE)) FROM events WHERE id = 1",
            Type::Int64,
        ),
        (
            "SELECT dayname(CAST(NULL AS DATE)) FROM events WHERE id = 1",
            Type::Varchar,
        ),
        (
            "SELECT timezone(CAST(NULL AS DATE)) FROM events WHERE id = 1",
            Type::Int64,
        ),
    ] {
        assert_single(sql, data_type, Value::Null);
    }
}

#[test]
fn component_functions_accept_times() {
    // TIME は時刻の成分とタイムゾーンの成分だけを受け付ける
    for (function, expected) in [
        ("hour", 12),
        ("minute", 34),
        ("second", 56),
        ("millisecond", 56_123),
        ("microsecond", 56_123_456),
        ("nanosecond", 56_123_456_000),
        ("timezone", 0),
        ("timezone_hour", 0),
        ("timezone_minute", 0),
        ("epoch_us", 45_296_123_456),
        ("epoch_ns", 45_296_123_456_000),
    ] {
        assert_single(
            &format!("SELECT {function}(TIME '12:34:56.123456') FROM events WHERE id = 1"),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    assert_double(
        "SELECT epoch(TIME '12:34:56.123456') FROM events WHERE id = 1",
        45_296.123_456,
    );
    // 24:00:00 は翌日へ繰り上げず、24 時として扱う
    for (function, expected) in [
        ("hour", 24),
        ("minute", 0),
        ("second", 0),
        ("millisecond", 0),
        ("microsecond", 0),
        ("nanosecond", 0),
        ("epoch_us", 86_400_000_000),
        ("epoch_ns", 86_400_000_000_000),
    ] {
        assert_single(
            &format!("SELECT {function}(TIME '24:00:00') FROM events WHERE id = 1"),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    assert_double(
        "SELECT epoch(TIME '24:00:00') FROM events WHERE id = 1",
        86_400.0,
    );
    // 日付系の成分関数は TIME を受け付けない
    for function in [
        "year",
        "quarter",
        "month",
        "week",
        "weekofyear",
        "day",
        "dayofmonth",
        "dayofweek",
        "weekday",
        "dayofyear",
        "isodow",
        "isoyear",
        "century",
        "decade",
        "millennium",
        "era",
        "yearweek",
        "dayname",
        "monthname",
        "julian",
        "isfinite",
    ] {
        assert_eq!(
            bind_error(&format!(
                "SELECT {function}(TIME '12:00:00') FROM events WHERE id = 1"
            )),
            BindErrorKind::Type,
            "TIME に日付系の成分: {function}"
        );
    }
    // 型付き NULL は戻り値型の NULL を返す
    assert_single(
        "SELECT hour(CAST(NULL AS TIME)) FROM events WHERE id = 1",
        Type::Int64,
        Value::Null,
    );
    assert_single(
        "SELECT epoch_ns(CAST(NULL AS TIME)) FROM events WHERE id = 1",
        Type::Int64,
        Value::Null,
    );
    assert_eq!(
        bind_error("SELECT year(CAST(NULL AS TIME)) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "TIME に日付系の成分 (型付き NULL)"
    );
}

#[test]
fn component_functions_accept_intervals() {
    let interval = "INTERVAL '1 year 2 months 3 days 04:05:06.789'";
    // INTERVAL の暦月と暦日とマイクロ秒の成分を取り出す
    for (function, expected) in [
        ("year", 1),
        ("quarter", 1),
        ("month", 2),
        ("day", 3),
        ("dayofmonth", 3),
        ("hour", 4),
        ("minute", 5),
        ("second", 6),
        ("millisecond", 6_789),
        ("microsecond", 6_789_000),
        ("nanosecond", 6_789_000_000),
        ("century", 0),
        ("decade", 0),
        ("millennium", 0),
    ] {
        assert_single(
            &format!("SELECT {function}({interval}) FROM events WHERE id = 1"),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    // epoch は年を 365.25 日、月を 30 日とし、epoch_us と epoch_ns は
    // 月をまとめて 30 日として換算する
    assert_double(
        &format!("SELECT epoch({interval}) FROM events WHERE id = 1"),
        37_015_506.789,
    );
    assert_single(
        &format!("SELECT epoch_us({interval}) FROM events WHERE id = 1"),
        Type::Int64,
        Value::Int64(36_561_906_789_000),
    );
    assert_single(
        &format!("SELECT epoch_ns({interval}) FROM events WHERE id = 1"),
        Type::Int64,
        Value::Int64(36_561_906_789_000_000),
    );
    // 負の INTERVAL は各成分も負になる。四半期は月の余りから計算するため正になる
    let negative = "INTERVAL '-1 year -2 months -3 days -04:05:06.789'";
    for (function, expected) in [
        ("year", -1),
        ("quarter", 1),
        ("month", -2),
        ("day", -3),
        ("hour", -4),
        ("minute", -5),
        ("second", -6),
        ("millisecond", -6_789),
        ("microsecond", -6_789_000),
        ("nanosecond", -6_789_000_000),
    ] {
        assert_single(
            &format!("SELECT {function}({negative}) FROM events WHERE id = 1"),
            Type::Int64,
            Value::Int64(expected),
        );
    }
    assert_double(
        &format!("SELECT epoch({negative}) FROM events WHERE id = 1"),
        -37_015_506.789,
    );
    assert_single(
        &format!("SELECT epoch_us({negative}) FROM events WHERE id = 1"),
        Type::Int64,
        Value::Int64(-36_561_906_789_000),
    );
    assert_single(
        &format!("SELECT epoch_ns({negative}) FROM events WHERE id = 1"),
        Type::Int64,
        Value::Int64(-36_561_906_789_000_000),
    );
    // 束縛はできるが INTERVAL では実行時にエラーになる単位
    for function in [
        "week",
        "weekofyear",
        "dayofweek",
        "weekday",
        "dayofyear",
        "isodow",
        "isoyear",
        "era",
        "timezone",
        "timezone_hour",
        "timezone_minute",
        "yearweek",
    ] {
        assert_eq!(
            run_error(&format!(
                "SELECT {function}({interval}) FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "INTERVAL に未対応の成分: {function}"
        );
    }
    // INTERVAL を受け付けない成分関数は束縛エラーになる
    for function in ["dayname", "monthname", "julian", "isfinite"] {
        assert_eq!(
            bind_error(&format!(
                "SELECT {function}({interval}) FROM events WHERE id = 1"
            )),
            BindErrorKind::Type,
            "INTERVAL を受け付けない成分: {function}"
        );
    }
    // 型付き NULL は単位の対応より先に NULL を返す
    for sql in [
        "SELECT year(CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
        "SELECT week(CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
        "SELECT epoch_us(CAST(NULL AS INTERVAL)) FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }
    assert_eq!(
        bind_error("SELECT dayname(CAST(NULL AS INTERVAL)) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "INTERVAL を受け付けない成分 (型付き NULL)"
    );
    // 型なし NULL は複数のオーバーロードがあるため束縛できない
    assert_eq!(
        bind_error("SELECT hour(NULL) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "型なし NULL の時刻成分"
    );
}

#[test]
fn time_functions_accept_date_time_interval_columns() {
    // 列の DATE、TIME、INTERVAL でもリテラルと同じ結果になる
    for (sql, data_type, expected) in [
        (
            "SELECT date_trunc('month', d) FROM events WHERE id = 1",
            Type::Timestamp,
            Value::Timestamp(T_2024_01_01),
        ),
        (
            "SELECT epoch_ms(d) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(1_705_276_800_000),
        ),
        (
            "SELECT epoch_ms(t) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(45_296_123),
        ),
        (
            "SELECT epoch_ms(iv) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(36_561_906_789),
        ),
        (
            "SELECT date_diff('day', d, DATE '2024-02-01') FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(17),
        ),
        (
            "SELECT date_diff('hour', t, TIME '14:00:00') FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(2),
        ),
        (
            "SELECT date_sub('hour', t, TIME '14:00:00') FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(1),
        ),
        (
            "SELECT strftime(d, '%Y-%m-%d') FROM events WHERE id = 1",
            Type::Varchar,
            Value::Varchar(String::from("2024-01-15")),
        ),
        (
            "SELECT year(d) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(2024),
        ),
        (
            "SELECT hour(t) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(12),
        ),
        (
            "SELECT epoch_us(iv) FROM events WHERE id = 1",
            Type::Int64,
            Value::Int64(36_561_906_789_000),
        ),
    ] {
        assert_single(sql, data_type, expected);
    }
    // 列が NULL の行でも、型に対応する NULL を返す
    for (sql, data_type) in [
        (
            "SELECT date_trunc('month', d) FROM events WHERE id = 2",
            Type::Timestamp,
        ),
        ("SELECT epoch_ms(d) FROM events WHERE id = 2", Type::Int64),
        ("SELECT epoch_ms(t) FROM events WHERE id = 2", Type::Int64),
        (
            "SELECT date_diff('day', d, DATE '2024-02-01') FROM events WHERE id = 2",
            Type::Int64,
        ),
        (
            "SELECT date_sub('hour', t, TIME '14:00:00') FROM events WHERE id = 2",
            Type::Int64,
        ),
        (
            "SELECT strftime(d, '%Y') FROM events WHERE id = 2",
            Type::Varchar,
        ),
        ("SELECT year(d) FROM events WHERE id = 2", Type::Int64),
        ("SELECT hour(t) FROM events WHERE id = 2", Type::Int64),
        (
            "SELECT date_trunc('hour', iv) FROM events WHERE id = 2",
            Type::Interval,
        ),
        ("SELECT epoch_us(iv) FROM events WHERE id = 2", Type::Int64),
    ] {
        assert_single(sql, data_type, Value::Null);
    }
}

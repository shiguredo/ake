//! 現在時刻の式と関数の統合テスト。
//!
//! 時計を持たない SQL エンジンへ `bind_with_now` で時刻を注入し、DuckDB 2.0.1 と
//! 同じ型・値・カラム名になることを確かめる。

#[path = "helpers/single.rs"]
mod single;

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind, bind_catalog_with_now, bind_with_now};
use ake_sql::executor::{QueryInput, QueryResult, execute, execute_with_tables};
use ake_sql::parser::{ParseErrorKind, parse};
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// 2024-06-01 12:34:56.789123 のマイクロ秒。
const NOW: i64 = 1_717_245_296_789_123;
/// 2024-06-01 の日数。
const DATE_2024_06_01: i32 = 19_875;
/// 12:34:56.789123 のマイクロ秒。
const TIME_123456: i64 = 45_296_789_123;
/// 2024-05-31 23:59:59.999999 のマイクロ秒。
const NOW_END_OF_MAY: i64 = 1_717_199_999_999_999;

fn plain_schema() -> TableSchema {
    TableSchema {
        name: String::from("events"),
        columns: vec![ColumnDef {
            name: String::from("id"),
            data_type: Type::Int64,
            nullable: false,
        }],
    }
}

fn plain_input() -> Batch {
    Batch::from_rows(vec![vec![Value::Int64(1)]], &[Type::Int64]).expect("バッチを作れる")
}

fn shadow_schema() -> TableSchema {
    TableSchema {
        name: String::from("shadowed"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("current_timestamp"),
                data_type: Type::Int32,
                nullable: false,
            },
            ColumnDef {
                name: String::from("current_date"),
                data_type: Type::Int32,
                nullable: false,
            },
            ColumnDef {
                name: String::from("localtimestamp"),
                data_type: Type::Int32,
                nullable: false,
            },
            ColumnDef {
                name: String::from("localtime"),
                data_type: Type::Int32,
                nullable: false,
            },
        ],
    }
}

fn shadow_input() -> Batch {
    Batch::from_rows(
        vec![vec![
            Value::Int64(1),
            Value::Int32(111),
            Value::Int32(222),
            Value::Int32(333),
            Value::Int32(444),
        ]],
        &[
            Type::Int64,
            Type::Int32,
            Type::Int32,
            Type::Int32,
            Type::Int32,
        ],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind_with_now(&plain_schema(), &statement, Some(NOW)).expect("束縛できる");
    single::execute(&plan, "events", vec![plain_input()], sql).expect("実行できる")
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

fn bind_error(sql: &str, now_micros: Option<i64>) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind_with_now(&plain_schema(), &statement, now_micros)
        .expect_err("束縛できない")
        .kind
}

#[test]
fn current_timestamp_and_aliases_return_injected_time() {
    for sql in [
        "SELECT current_timestamp FROM events WHERE id = 1",
        "SELECT now() FROM events WHERE id = 1",
        "SELECT transaction_timestamp() FROM events WHERE id = 1",
        "SELECT get_current_timestamp() FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Timestamptz, Value::Timestamptz(NOW));
    }

    // 同じクエリの中では、どの書き方でも同じ時刻になる。
    let result = run(
        "SELECT now() = now(), now() = current_timestamp, transaction_timestamp() = now(), get_current_timestamp() = now() FROM events WHERE id = 1",
    );
    for (index, value) in result.columns.iter().enumerate() {
        assert_eq!(
            value.values[0],
            Value::Boolean(true),
            "同じクエリの現在時刻は一致する: {index}"
        );
    }

    // 出力カラム名は DuckDB と同じになる。
    let names = [
        (
            "SELECT current_timestamp FROM events WHERE id = 1",
            "current_timestamp",
        ),
        ("SELECT now() FROM events WHERE id = 1", "now()"),
        (
            "SELECT transaction_timestamp() FROM events WHERE id = 1",
            "transaction_timestamp()",
        ),
        (
            "SELECT get_current_timestamp() FROM events WHERE id = 1",
            "get_current_timestamp()",
        ),
    ];
    for (sql, expected) in names {
        assert_eq!(run(sql).columns[0].name, expected, "出力カラム名: {sql}");
    }
}

#[test]
fn current_date_and_local_time_match_duckdb() {
    for sql in [
        "SELECT current_date FROM events WHERE id = 1",
        "SELECT current_date() FROM events WHERE id = 1",
        "SELECT today() FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Date, Value::Date(DATE_2024_06_01));
    }
    for sql in [
        "SELECT localtimestamp FROM events WHERE id = 1",
        "SELECT current_localtimestamp() FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Timestamp, Value::Timestamp(NOW));
    }
    for sql in [
        "SELECT localtime FROM events WHERE id = 1",
        "SELECT current_localtime() FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Time, Value::Time(TIME_123456));
    }

    // 出力カラム名
    for (sql, expected) in [
        (
            "SELECT current_date FROM events WHERE id = 1",
            "current_date",
        ),
        (
            "SELECT current_date() FROM events WHERE id = 1",
            "current_date()",
        ),
        ("SELECT today() FROM events WHERE id = 1", "today()"),
        (
            "SELECT localtimestamp FROM events WHERE id = 1",
            "localtimestamp",
        ),
        (
            "SELECT current_localtimestamp() FROM events WHERE id = 1",
            "current_localtimestamp()",
        ),
        ("SELECT localtime FROM events WHERE id = 1", "localtime"),
        (
            "SELECT current_localtime() FROM events WHERE id = 1",
            "current_localtime()",
        ),
    ] {
        assert_eq!(run(sql).columns[0].name, expected, "出力カラム名: {sql}");
    }

    // 日付の境界では、注入した時刻の UTC の日付になる。
    let statement = parse("SELECT current_date FROM events WHERE id = 1").expect("解析できる");
    let plan =
        bind_with_now(&plain_schema(), &statement, Some(NOW_END_OF_MAY)).expect("束縛できる");
    let result = execute(&plan, vec![plain_input()]).expect("実行できる");
    assert_eq!(
        result.columns[0].values[0],
        Value::Date(DATE_2024_06_01 - 1),
        "UTC の日付が変わる直前は前日になる"
    );
}

#[test]
fn columns_named_like_current_time_shadow_the_special_names() {
    // 同じ名前のカラムがある場合は、カラム参照が優先される。
    let statement = parse(
        "SELECT current_timestamp, current_date, localtimestamp, localtime FROM shadowed WHERE id = 1",
    )
    .expect("解析できる");
    let plan = bind(&shadow_schema(), &statement).expect("現在時刻なしでも束縛できる");
    let result = execute(&plan, vec![shadow_input()]).expect("実行できる");
    for (index, expected) in [111, 222, 333, 444].into_iter().enumerate() {
        assert_eq!(
            result.columns[index].data_type,
            Type::Int32,
            "カラムの型が優先される: {index}"
        );
        assert_eq!(
            result.columns[index].values[0],
            Value::Int32(expected),
            "カラムの値が優先される: {index}"
        );
    }

    // 外側のカラムは裸の現在時刻より優先しない。内側のサブクエリには同じ名前の
    // カラムがないため、外側の shadowed.current_timestamp ではなく現在時刻になる。
    let statement = parse(
        "SELECT (SELECT current_timestamp FROM events WHERE events.id = shadowed.id) FROM shadowed WHERE shadowed.id = 1",
    )
    .expect("解析できる");
    let catalog = [shadow_schema(), plain_schema()];
    let plan = bind_catalog_with_now(&catalog, &statement, Some(NOW)).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("shadowed"), vec![shadow_input()]);
    tables.insert(String::from("events"), vec![plain_input()]);
    let result = execute_with_tables(&plan, QueryInput::new(tables)).expect("実行できる");
    assert_eq!(
        result.columns[0].data_type,
        Type::Timestamptz,
        "外側の同名カラムではなく現在時刻になる"
    );
    assert_eq!(
        result.columns[0].values[0],
        Value::Timestamptz(NOW),
        "外側の同名カラムではなく現在時刻の値になる"
    );
}

#[test]
fn current_time_requires_injected_time_and_rejects_invalid_forms() {
    // 時計を渡さない場合は現在時刻の式を束縛できない。
    for sql in [
        "SELECT current_timestamp FROM events WHERE id = 1",
        "SELECT now() FROM events WHERE id = 1",
        "SELECT current_date() FROM events WHERE id = 1",
        "SELECT localtimestamp FROM events WHERE id = 1",
        "SELECT localtime FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql, None),
            BindErrorKind::Unsupported,
            "時刻を注入しない現在時刻: {sql}"
        );
    }

    // 引数を受け付ける現在時刻関数はない。
    for sql in [
        "SELECT now(1) FROM events WHERE id = 1",
        "SELECT today(1) FROM events WHERE id = 1",
        "SELECT current_date(1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse(sql).expect_err("解析できない").kind,
            ParseErrorKind::Syntax,
            "現在時刻関数の引数: {sql}"
        );
    }
    // カッコを付けてはいけない裸の現在時刻もある。
    for sql in [
        "SELECT current_timestamp() FROM events WHERE id = 1",
        "SELECT localtimestamp() FROM events WHERE id = 1",
        "SELECT localtime() FROM events WHERE id = 1",
        "SELECT current_time() FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse(sql).expect_err("解析できない").kind,
            ParseErrorKind::Unsupported,
            "カッコを付けない現在時刻: {sql}"
        );
    }
}

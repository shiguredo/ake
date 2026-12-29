//! AT TIME ZONE と timezone 関数の統合テスト。
//!
//! DuckDB 2.0.1 の IANA タイムゾーン名、夏時間の境界、型なし NULL の束縛を
//! 確かめる。期待値は DuckDB 2.0.1 の CLI で確認した。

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
fn at_time_zone_matches_duckdb() {
    // TIMESTAMP と DATE は指定した地域のローカル時刻とみなして UTC へ直す。
    assert_single(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Asia/Tokyo' FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_704_034_800_000_000),
    );
    assert_single(
        "SELECT DATE '2024-01-01' AT TIME ZONE 'Asia/Tokyo' FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_704_034_800_000_000),
    );
    // TIMESTAMPTZ は UTC の instant を指定した地域のローカル時刻へ直す。
    assert_single(
        "SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' AT TIME ZONE 'Asia/Tokyo' FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_099_600_000_000),
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Asia/Tokyo' AS VARCHAR) FROM events WHERE id = 1",
        "2023-12-31 15:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 00:00:00+00' AT TIME ZONE 'Asia/Tokyo' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 09:00:00",
    );

    // 別名と大文字小文字を無視する。
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'america/new_york' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 05:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'US/Eastern' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 05:00:00+00",
    );

    // 夏時間の開始で存在しない時刻は、遷移前のオフセットで解釈する。
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York' AS VARCHAR) FROM events WHERE id = 1",
        "2024-03-10 07:30:00+00",
    );
    // 夏時間の終了で曖昧な時刻は、標準時 (後の instant) を選ぶ。
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York' AS VARCHAR) FROM events WHERE id = 1",
        "2024-11-03 06:30:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-07-01 00:00:00+00' AT TIME ZONE 'America/New_York' AS VARCHAR) FROM events WHERE id = 1",
        "2024-06-30 20:00:00",
    );

    // 連鎖させると左から順に適用する。
    assert_single(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Asia/Tokyo' AT TIME ZONE 'UTC' FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_034_800_000_000),
    );

    // 出力カラム名は DuckDB と同じく timezone(zone, time) の形になる。
    let result = run(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Asia/Tokyo' FROM events WHERE id = 1",
    );
    assert_eq!(
        result.columns[0].name, "timezone('Asia/Tokyo', CAST('2024-01-01 00:00:00' AS TIMESTAMP))",
        "AT TIME ZONE の出力カラム名"
    );
}

#[test]
fn timezone_function_matches_at_time_zone() {
    // 2 引数は AT TIME ZONE と同じ変換になる。
    for sql in [
        "SELECT timezone('Asia/Tokyo', TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        "SELECT timezone('Asia/Tokyo', DATE '2024-01-01') FROM events WHERE id = 1",
    ] {
        assert_single(
            sql,
            Type::Timestamptz,
            Value::Timestamptz(1_704_034_800_000_000),
        );
    }
    assert_single(
        "SELECT timezone('Asia/Tokyo', TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_099_600_000_000),
    );

    // 1 引数は UTC 固定なので常に 0 を返す。
    assert_single(
        "SELECT timezone(TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(0),
    );
    assert_single(
        "SELECT timezone(TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(0),
    );

    // 片方が NULL なら NULL を返す。型はもう一方の時刻型で決まる。
    assert_single(
        "SELECT timezone(NULL, TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    assert_single(
        "SELECT timezone(NULL, TIMESTAMPTZ '2024-01-01 00:00:00+00') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT timezone('UTC', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    assert_single(
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE NULL FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    assert_single(
        "SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' AT TIME ZONE NULL FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );

    // 不正なタイムゾーン名は実行時エラーになる。
    for sql in [
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Invalid/Zone' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Z' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE '+05:30' FROM events WHERE id = 1",
        "SELECT timezone('Invalid/Zone', TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "不正なタイムゾーン名: {sql}"
        );
    }
    // 時刻が NULL の場合はタイムゾーン名を検査しない。
    assert_single(
        "SELECT CAST(NULL AS TIMESTAMP) AT TIME ZONE 'Invalid/Zone' FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );

    // 時刻型と文字列以外の引数は束縛できない。
    for sql in [
        "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 1 FROM events WHERE id = 1",
        "SELECT TIME '01:00:00' AT TIME ZONE 'UTC' FROM events WHERE id = 1",
        "SELECT 1 AT TIME ZONE 'UTC' FROM events WHERE id = 1",
        "SELECT timezone('Asia/Tokyo', TIME '01:00:00') FROM events WHERE id = 1",
        "SELECT timezone(1, TIMESTAMP '2024-01-01 00:00:00') FROM events WHERE id = 1",
        // 型なし NULL の時刻と文字列の組み合わせは DuckDB も束縛できない。
        "SELECT timezone('UTC', NULL) FROM events WHERE id = 1",
        "SELECT NULL AT TIME ZONE 'UTC' FROM events WHERE id = 1",
        // DuckDB は両方 NULL のときに TIME WITH TIME ZONE を選ぶ。Ake はこの型を
        // 持たないため束縛できない。
        "SELECT timezone(NULL, NULL) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "束縛できない timezone の引数: {sql}"
        );
    }
    // 1 引数の timezone は時刻型だけを受け付ける。
    assert_eq!(
        bind_error("SELECT timezone('Asia/Tokyo') FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "1 引数の timezone に文字列は渡せない"
    );
}

#[test]
fn at_time_zone_binds_tighter_than_additive_and_concat() {
    // AT TIME ZONE は右側の INTERVAL に結合するため、DuckDB と同じく束縛できない。
    assert_eq!(
        bind_error(
            "SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 day' AT TIME ZONE 'Asia/Tokyo' FROM events WHERE id = 1"
        ),
        BindErrorKind::Type,
        "加算の右側に AT TIME ZONE が結合する"
    );
    // 括弧で加算を先にすると、TIMESTAMP に AT TIME ZONE を適用できる。
    assert_varchar(
        "SELECT CAST((TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 day') AT TIME ZONE 'Asia/Tokyo' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 15:00:00+00",
    );
    // タイムゾーン名の連結は外側で行う。括弧を付けないと、AT TIME ZONE の結果と
    // 文字列の連結になる。Ake は TIMESTAMPTZ と文字列の連結に対応しないため、
    // 連結の束縛で失敗する。
    assert_eq!(
        bind_error(
            "SELECT TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE 'Asia' || '/Tokyo' FROM events WHERE id = 1"
        ),
        BindErrorKind::Type,
        "タイムゾーン名の連結は AT TIME ZONE の外側になる"
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AT TIME ZONE ('Asia' || '/Tokyo') AS VARCHAR) FROM events WHERE id = 1",
        "2023-12-31 15:00:00+00",
    );
}

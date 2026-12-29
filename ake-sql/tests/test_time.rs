//! 時間型と時間関数の統合テスト。
//!
//! TIMESTAMP と TIMESTAMPTZ のリテラル、キャスト、整形、比較、並び替え、グループ化、
//! 集計、`epoch_ms`、`to_timestamp`、`date_trunc`、`date_part`、`EXTRACT`、成分関数、
//! `date_diff`、`date_sub`、`strftime`、`strptime`、`try_strptime` を DuckDB 2.0.1 の
//! 振る舞いに合わせて確かめる。
//! 期待値は DuckDB 2.0.1 の CLI で確認した。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::QueryResult;
use ake_sql::parser::{ParseErrorKind, parse};
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// 2024-01-01 12:00:00 のマイクロ秒。
const T_2024_01_01_12: i64 = 1_704_110_400_000_000;
/// 2023-06-15 08:30:00.5 のマイクロ秒。
const T_2023_06_15_0830: i64 = 1_686_817_800_500_000;
/// 2024-06-01 00:00:00 のマイクロ秒。
const T_2024_06_01: i64 = 1_717_200_000_000_000;
/// 1969-12-31 23:59:59.999999 のマイクロ秒。
const T_NEG_ONE: i64 = -1;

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
                name: String::from("ts"),
                data_type: Type::Timestamp,
                nullable: true,
            },
            ColumnDef {
                name: String::from("tstz"),
                data_type: Type::Timestamptz,
                nullable: true,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("text_ts"),
                data_type: Type::Varchar,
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
                Value::Timestamp(T_2024_01_01_12),
                Value::Timestamptz(T_2024_01_01_12),
                Value::Varchar(String::from("first")),
                Value::Varchar(String::from("2024-01-01 12:00:00")),
            ],
            vec![
                Value::Int64(2),
                Value::Timestamp(T_2023_06_15_0830),
                Value::Timestamptz(T_2023_06_15_0830),
                Value::Varchar(String::from("second")),
                Value::Varchar(String::from("2023-06-15T08:30:00.5")),
            ],
            vec![
                Value::Int64(3),
                Value::Null,
                Value::Null,
                Value::Varchar(String::from("third")),
                Value::Varchar(String::from("not a timestamp")),
            ],
            vec![
                Value::Int64(4),
                Value::Timestamp(T_NEG_ONE),
                Value::Timestamptz(T_NEG_ONE),
                Value::Varchar(String::from("fourth")),
                Value::Varchar(String::from(" 2024-01-01  ")),
            ],
            vec![
                Value::Int64(5),
                Value::Timestamp(T_2024_01_01_12),
                Value::Timestamptz(T_2024_01_01_12),
                Value::Varchar(String::from("fifth")),
                Value::Varchar(String::from("2024-01-01 12:00:00+02:00")),
            ],
            vec![
                Value::Int64(6),
                Value::Timestamp(T_2024_06_01),
                Value::Timestamptz(T_2024_06_01),
                Value::Varchar(String::from("sixth")),
                Value::Varchar(String::from("2024-06-01 00:00:00")),
            ],
        ],
        &[
            Type::Int64,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Varchar,
            Type::Varchar,
        ],
    )
    .expect("バッチを作れる")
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

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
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

fn parse_error_kind(sql: &str) -> ParseErrorKind {
    parse(sql).expect_err("解析できない").kind
}

#[test]
fn timestamp_literals_parse_and_format() {
    // 日付だけ、空白区切り、T 区切り、時分だけの形を受け付ける
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:34' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:34:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01T12:34:56' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:34:56",
    );
    // 連続する空白も日付と時刻の区切りとして受け付ける
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01  12:34:56' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:34:56",
    );

    // 秒の小数部は 7 桁目以降を切り捨て、末尾の 0 は削る
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:34:56.123456789' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:34:56.123456",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:34:56.100000' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:34:56.1",
    );

    // TIMESTAMP はオフセットを無視する。時は 25 まで受け付ける。
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:00:00+02:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:00:00+25:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00",
    );

    // 24:00:00 は翌日の 00:00:00 になる
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 24:00:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-02 00:00:00",
    );

    // 閏年を 400 年周期で扱う
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2000-02-29' AS VARCHAR) FROM events WHERE id = 1",
        "2000-02-29 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-02-29' AS VARCHAR) FROM events WHERE id = 1",
        "2024-02-29 00:00:00",
    );

    // TIMESTAMPTZ はオフセットを引いて UTC に正規化し、+00 を付けて表示する
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00+02:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 10:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00-05:30' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 17:30:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00Z' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00+00",
    );
    // オフセットがなければ UTC として扱う
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00+00",
    );
    // DuckDB と同じく、各成分は 2 桁で 0〜99 を受け付け、60 分や 60 秒は繰り上げる
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00+00:60' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 11:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00+26:00' AS VARCHAR) FROM events WHERE id = 1",
        "2023-12-31 10:00:00+00",
    );

    // 1 桁の月日時分秒と 5 桁の年も DuckDB と同じく受け付ける
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-1-2 3:4:5' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-02 03:04:05",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '10000-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "10000-01-01 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '24-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "0024-01-01 00:00:00",
    );
    // 紀元前は `(BC)` を日付の後に付け、年は 1 から数える
    assert_varchar(
        "SELECT CAST(TIMESTAMP '0001-01-01 (BC)' AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC) 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '0002-01-01 (BC) 00:00:00' AS VARCHAR) FROM events WHERE id = 1",
        "0002-01-01 (BC) 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP '-1-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "0002-01-01 (BC) 00:00:00",
    );
    // 小数部が空でも 0 として受け付ける
    assert_varchar(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:00:00.' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00",
    );

    // TIMESTAMP WITH TIME ZONE と TIMESTAMP WITHOUT TIME ZONE も受理する
    assert_varchar(
        "SELECT CAST(TIMESTAMP WITH TIME ZONE '2024-01-01 12:00:00+02:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 10:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(TIMESTAMP WITHOUT TIME ZONE '2024-01-01 12:00:00' AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00",
    );

    // 年 0 は紀元前 1 年、年 10000 は 5 桁で表示する
    assert_varchar(
        "SELECT CAST(epoch_ms(-62167219200000) AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC) 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(CAST(epoch_ms(-62167219200000) AS TIMESTAMPTZ) AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC) 00:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(epoch_ms(253402300800000) AS VARCHAR) FROM events WHERE id = 1",
        "10000-01-01 00:00:00",
    );

    // 不正な日付、閏秒、24 時台の不正な値、タイムゾーン名、範囲外のオフセットを拒否する
    for sql in [
        "SELECT TIMESTAMP '2024-02-30' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '1900-02-29' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 23:59:60' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 24:00:00.000001' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 24:00:01' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 12:00:00 Europe/Berlin' FROM events WHERE id = 1",
        "SELECT TIMESTAMPTZ '2024-01-01 12:00:00 Europe/Berlin' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01t12:00:00' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 12:00:00z' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 12:00:00+2' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 12:00:00+02:0' FROM events WHERE id = 1",
        "SELECT TIMESTAMP '2024-01-01 12:00:00+100:00' FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "不正な時間リテラルを構文エラーで拒否する: {sql}"
        );
    }
}

#[test]
fn timestamp_and_timestamptz_casts() {
    // VARCHAR から TIMESTAMP へ変換する
    assert_single(
        "SELECT CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_01_12),
    );
    assert_single(
        "SELECT CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 2",
        Type::Timestamp,
        Value::Timestamp(T_2023_06_15_0830),
    );
    // 前後の空白は無視する
    assert_single(
        "SELECT CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 4",
        Type::Timestamp,
        Value::Timestamp(1_704_067_200_000_000),
    );
    // TIMESTAMP はオフセットを無視する
    assert_single(
        "SELECT CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 5",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_01_12),
    );
    // 不正な文字列は実行時エラーになり、TRY_CAST は NULL を返す
    assert_eq!(
        run_error("SELECT CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 3"),
        ExecErrorKind::Type,
        "不正な文字列の CAST は実行時エラー"
    );
    assert_single(
        "SELECT TRY_CAST(text_ts AS TIMESTAMP) FROM events WHERE id = 3",
        Type::Timestamp,
        Value::Null,
    );

    // VARCHAR から TIMESTAMPTZ へ変換する。オフセットを引いて UTC にする。
    assert_single(
        "SELECT CAST(text_ts AS TIMESTAMPTZ) FROM events WHERE id = 5",
        Type::Timestamptz,
        Value::Timestamptz(1_704_103_200_000_000),
    );
    assert_eq!(
        run_error("SELECT CAST(text_ts AS TIMESTAMPTZ) FROM events WHERE id = 3"),
        ExecErrorKind::Type,
        "不正な文字列の TIMESTAMPTZ への CAST は実行時エラー"
    );
    assert_single(
        "SELECT TRY_CAST(text_ts AS TIMESTAMPTZ) FROM events WHERE id = 3",
        Type::Timestamptz,
        Value::Null,
    );

    // TIMESTAMP と TIMESTAMPTZ の相互変換
    assert_single(
        "SELECT CAST(TIMESTAMP '2024-01-01 12:00:00' AS TIMESTAMPTZ) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_01_12),
    );
    assert_single(
        "SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00+02:00' AS TIMESTAMP) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_103_200_000_000),
    );

    // 文字列への CAST は DuckDB と同じ形式になる
    assert_varchar(
        "SELECT CAST(ts AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00",
    );
    assert_varchar(
        "SELECT CAST(ts AS VARCHAR) FROM events WHERE id = 2",
        "2023-06-15 08:30:00.5",
    );
    assert_varchar(
        "SELECT CAST(ts AS VARCHAR) FROM events WHERE id = 4",
        "1969-12-31 23:59:59.999999",
    );
    assert_varchar(
        "SELECT CAST(tstz AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 12:00:00+00",
    );
    assert_varchar(
        "SELECT CAST(tstz AS VARCHAR) FROM events WHERE id = 4",
        "1969-12-31 23:59:59.999999+00",
    );

    // COALESCE と CASE は TIMESTAMP と TIMESTAMPTZ を混ぜると TIMESTAMPTZ にそろえる
    assert_single(
        "SELECT COALESCE(ts, tstz) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_01_12),
    );
    assert_single(
        "SELECT CASE WHEN id = 1 THEN ts ELSE tstz END FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_01_12),
    );

    // 集合演算も TIMESTAMPTZ にそろえる
    let result = run("SELECT ts AS v FROM events UNION ALL SELECT tstz FROM events");
    assert_eq!(
        result.columns[0].data_type,
        Type::Timestamptz,
        "集合演算の時間型は TIMESTAMPTZ にそろう"
    );
}

#[test]
fn temporal_comparison_ordering_grouping_and_aggregates() {
    // 並び替えはマイクロ秒の大小で行い、NULL は既定で末尾にする
    let result = run("SELECT id FROM events ORDER BY ts, id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(4),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(5),
            Value::Int64(6),
            Value::Int64(3),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY ts DESC, id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(6),
            Value::Int64(1),
            Value::Int64(5),
            Value::Int64(2),
            Value::Int64(4),
            Value::Int64(3),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY ts NULLS FIRST, id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );
    let result = run("SELECT id FROM events ORDER BY tstz DESC, id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(6),
            Value::Int64(1),
            Value::Int64(5),
            Value::Int64(2),
            Value::Int64(4),
            Value::Int64(3),
        ],
    );

    // 比較では TIMESTAMP と TIMESTAMPTZ の混在を TIMESTAMPTZ に CAST してから比べる
    let result =
        run("SELECT id FROM events WHERE ts = TIMESTAMP '2024-01-01 12:00:00' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(5)]);
    let result =
        run("SELECT id FROM events WHERE ts = TIMESTAMPTZ '2024-01-01 12:00:00+00' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(5)]);
    let result =
        run("SELECT id FROM events WHERE tstz < TIMESTAMP '2024-01-01 00:00:00' ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(4)]);
    let result = run("SELECT id FROM events WHERE ts >= tstz ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(4),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );
    let result = run(
        "SELECT id FROM events WHERE ts BETWEEN TIMESTAMP '2023-01-01' AND TIMESTAMP '2024-01-01 00:00:00' ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2)]);
    let result = run(
        "SELECT id FROM events WHERE ts IN (TIMESTAMP '2024-01-01 12:00:00', TIMESTAMP '1969-12-31 23:59:59.999999') ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(4), Value::Int64(5)],
    );

    // GROUP BY と DISTINCT は NULL も 1 つのグループとして扱う
    let result = run("SELECT ts, count(*) FROM events GROUP BY ts ORDER BY ts");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(T_NEG_ONE),
            Value::Timestamp(T_2023_06_15_0830),
            Value::Timestamp(T_2024_01_01_12),
            Value::Timestamp(T_2024_06_01),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(1),
        ],
    );
    let result = run("SELECT DISTINCT ts FROM events ORDER BY ts");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(T_NEG_ONE),
            Value::Timestamp(T_2023_06_15_0830),
            Value::Timestamp(T_2024_01_01_12),
            Value::Timestamp(T_2024_06_01),
            Value::Null,
        ],
    );

    // min と max は時間型を受け付け、NULL を無視する
    let result = run("SELECT min(ts), max(ts), min(tstz), max(tstz) FROM events");
    assert_eq!(result.columns[0].data_type, Type::Timestamp, "min(ts) の型");
    assert_eq!(result.columns[1].data_type, Type::Timestamp, "max(ts) の型");
    assert_eq!(
        result.columns[2].data_type,
        Type::Timestamptz,
        "min(tstz) の型"
    );
    assert_eq!(
        result.columns[3].data_type,
        Type::Timestamptz,
        "max(tstz) の型"
    );
    assert_column(&result, 0, &[Value::Timestamp(T_NEG_ONE)]);
    assert_column(&result, 1, &[Value::Timestamp(T_2024_06_01)]);
    assert_column(&result, 2, &[Value::Timestamptz(T_NEG_ONE)]);
    assert_column(&result, 3, &[Value::Timestamptz(T_2024_06_01)]);
    assert_single(
        "SELECT min(CAST(NULL AS TIMESTAMP)) FROM events",
        Type::Timestamp,
        Value::Null,
    );

    // arg_max と arg_min の val に時間型を使える
    assert_single(
        "SELECT arg_max(label, ts) FROM events",
        Type::Varchar,
        Value::Varchar(String::from("sixth")),
    );
    assert_single(
        "SELECT arg_min(label, ts) FROM events",
        Type::Varchar,
        Value::Varchar(String::from("fourth")),
    );
    assert_single(
        "SELECT arg_max(label, tstz) FROM events",
        Type::Varchar,
        Value::Varchar(String::from("sixth")),
    );

    // sum と avg は時間型を拒否する
    for sql in [
        "SELECT sum(ts) FROM events",
        "SELECT avg(ts) FROM events",
        "SELECT sum(tstz) FROM events",
        "SELECT avg(tstz) FROM events",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "sum と avg は時間型を拒否する: {sql}"
        );
    }

    // JOIN でも TIMESTAMP と TIMESTAMPTZ を混ぜて比べられる
    let result = run(
        "SELECT a.id, b.id FROM events a JOIN events b ON a.ts = b.tstz WHERE a.id < b.id ORDER BY a.id, b.id",
    );
    assert_column(&result, 0, &[Value::Int64(1)]);
    assert_column(&result, 1, &[Value::Int64(5)]);
}

#[test]
fn epoch_ms_function() {
    // 日時からマイクロ秒を 1000 で割った BIGINT を返す
    assert_single(
        "SELECT epoch_ms(ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_704_110_400_000),
    );
    assert_single(
        "SELECT epoch_ms(tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_704_110_400_000),
    );
    assert_single(
        "SELECT epoch_ms(ts) FROM events WHERE id = 4",
        Type::Int64,
        Value::Int64(0),
    );
    // 負の値は 0 方向へ切り捨てる。DuckDB と同じく -1 マイクロ秒は 0 になる。
    assert_single(
        "SELECT epoch_ms(TIMESTAMP '1969-12-31 23:59:59.999999') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(0),
    );
    assert_single(
        "SELECT epoch_ms(TIMESTAMP '2024-01-01 00:00:00.001999') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_704_067_200_001),
    );

    // 整数はミリ秒として TIMESTAMP を返す
    assert_single(
        "SELECT epoch_ms(1) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_000),
    );
    assert_single(
        "SELECT epoch_ms(0) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(0),
    );
    assert_single(
        "SELECT epoch_ms(-1) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(-1_000),
    );
    assert_single(
        "SELECT epoch_ms(CAST(1 AS INT)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_000),
    );
    assert_single(
        "SELECT epoch_ms(2147483648) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(2_147_483_648_000),
    );
    assert_varchar(
        "SELECT CAST(epoch_ms(1) AS VARCHAR) FROM events WHERE id = 1",
        "1970-01-01 00:00:00.001",
    );
    assert_varchar(
        "SELECT CAST(epoch_ms(-1) AS VARCHAR) FROM events WHERE id = 1",
        "1969-12-31 23:59:59.999",
    );

    // NULL は TIMESTAMP 型で NULL を返す
    assert_single(
        "SELECT epoch_ms(NULL) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );

    // ミリ秒からマイクロ秒への変換がオーバーフローする場合は実行時エラー
    assert_eq!(
        run_error("SELECT epoch_ms(9223372036854775807) FROM events WHERE id = 1"),
        ExecErrorKind::Overflow,
        "epoch_ms のオーバーフロー"
    );

    // INT128、DECIMAL、浮動小数点、文字列は拒否する
    for sql in [
        "SELECT epoch_ms(CAST(1 AS HUGEINT)) FROM events WHERE id = 1",
        "SELECT epoch_ms(1.5) FROM events WHERE id = 1",
        "SELECT epoch_ms(1e3) FROM events WHERE id = 1",
        "SELECT epoch_ms('1') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "epoch_ms は未対応の引数型を拒否する: {sql}"
        );
    }
    // 引数は 1 個だけ。数が合わないものは構文エラーになる。
    for sql in [
        "SELECT epoch_ms() FROM events WHERE id = 1",
        "SELECT epoch_ms(1, 2) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "epoch_ms は引数の数を検査する: {sql}"
        );
    }
}

#[test]
fn to_timestamp_function() {
    // 最近傍への偶数丸め。DuckDB で確認した例
    assert_single(
        "SELECT to_timestamp(0.0000005) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(0),
    );
    assert_single(
        "SELECT to_timestamp(0.0000015) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(2),
    );
    assert_single(
        "SELECT to_timestamp(-0.0000015) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(-2),
    );
    assert_varchar(
        "SELECT CAST(to_timestamp(0.0000015) AS VARCHAR) FROM events WHERE id = 1",
        "1970-01-01 00:00:00.000002+00",
    );
    assert_varchar(
        "SELECT CAST(to_timestamp(-0.0000015) AS VARCHAR) FROM events WHERE id = 1",
        "1969-12-31 23:59:59.999998+00",
    );

    // 整数、数値文字列、DECIMAL、HUGEINT、FLOAT、DOUBLE を受け付ける
    assert_single(
        "SELECT to_timestamp(1) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_000_000),
    );
    assert_single(
        "SELECT to_timestamp('123.5') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(123_500_000),
    );
    assert_single(
        "SELECT to_timestamp('123') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(123_000_000),
    );
    assert_single(
        "SELECT to_timestamp(1.5) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_500_000),
    );
    assert_single(
        "SELECT to_timestamp(CAST(1 AS HUGEINT)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_000_000),
    );
    assert_single(
        "SELECT to_timestamp(CAST(1 AS FLOAT)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_000_000),
    );
    assert_single(
        "SELECT to_timestamp(CAST(1.5 AS DOUBLE)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_500_000),
    );
    // 5 桁の年も整形できる
    assert_varchar(
        "SELECT CAST(to_timestamp(1e12) AS VARCHAR) FROM events WHERE id = 1",
        "33658-09-27 01:46:40+00",
    );

    // NULL は TIMESTAMPTZ 型で NULL を返す
    assert_single(
        "SELECT to_timestamp(NULL) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );

    // NaN、無限大、範囲外は実行時エラー
    for sql in [
        "SELECT to_timestamp('nan') FROM events WHERE id = 1",
        "SELECT to_timestamp('inf') FROM events WHERE id = 1",
        "SELECT to_timestamp(1e20) FROM events WHERE id = 1",
        "SELECT to_timestamp(-1e20) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Overflow,
            "to_timestamp は NaN と無限大と範囲外を拒否する: {sql}"
        );
    }
    // 数値でない文字列は実行時エラー
    assert_eq!(
        run_error("SELECT to_timestamp('abc') FROM events WHERE id = 1"),
        ExecErrorKind::Type,
        "数値でない文字列は実行時エラー"
    );

    // 真偽値は束縛で拒否する
    assert_eq!(
        bind_error("SELECT to_timestamp(true) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "to_timestamp は真偽値を拒否する"
    );
    // 引数は 1 個だけ。数が合わないものは構文エラーになる。
    for sql in [
        "SELECT to_timestamp() FROM events WHERE id = 1",
        "SELECT to_timestamp(1, 2) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "to_timestamp は引数の数を検査する: {sql}"
        );
    }
}

#[test]
fn date_trunc_function() {
    // 2024-05-17 13:45:30.123456 を各単位で切り捨てる
    let base = "TIMESTAMP '2024-05-17 13:45:30.123456'";
    // 別名も含めて、同じ結果になる組み合わせを確かめる
    let cases = [
        ("millennium", "millennium"),
        ("millennia", "millennium"),
        ("mil", "millennium"),
        ("millenium", "millennium"),
        ("century", "century"),
        ("centuries", "century"),
        ("c", "century"),
        ("cent", "century"),
        ("decade", "decade"),
        ("decades", "decade"),
        ("dec", "decade"),
        ("decs", "decade"),
        ("year", "year"),
        ("years", "year"),
        ("y", "year"),
        ("yr", "year"),
        ("yrs", "year"),
        ("quarter", "quarter"),
        ("quarters", "quarter"),
        ("month", "month"),
        ("months", "month"),
        ("mon", "month"),
        ("mons", "month"),
        ("week", "week"),
        ("weeks", "week"),
        ("w", "week"),
        ("day", "day"),
        ("days", "day"),
        ("d", "day"),
        ("dayofweek", "day"),
        ("dow", "day"),
        ("hour", "hour"),
        ("hours", "hour"),
        ("h", "hour"),
        ("hr", "hour"),
        ("hrs", "hour"),
        ("minute", "minute"),
        ("minutes", "minute"),
        ("min", "minute"),
        ("mins", "minute"),
        ("m", "minute"),
        ("second", "second"),
        ("seconds", "second"),
        ("s", "second"),
        ("sec", "second"),
        ("secs", "second"),
        ("epoch", "second"),
        ("millisecond", "millisecond"),
        ("milliseconds", "millisecond"),
        ("ms", "millisecond"),
        ("msec", "millisecond"),
        ("msecs", "millisecond"),
        ("microsecond", "microsecond"),
        ("microseconds", "microsecond"),
        ("us", "microsecond"),
        ("usec", "microsecond"),
        ("usecs", "microsecond"),
    ];
    let expected_for = |part: &str| -> i64 {
        match part {
            "millennium" => 946_684_800_000_000,
            "century" => 946_684_800_000_000,
            "decade" => 1_577_836_800_000_000,
            "year" => 1_704_067_200_000_000,
            "quarter" => 1_711_929_600_000_000,
            "month" => 1_714_521_600_000_000,
            "week" => 1_715_558_400_000_000,
            "day" => 1_715_904_000_000_000,
            "hour" => 1_715_950_800_000_000,
            "minute" => 1_715_953_500_000_000,
            "second" => 1_715_953_530_000_000,
            "millisecond" => 1_715_953_530_123_000,
            "microsecond" => 1_715_953_530_123_456,
            _ => panic!("想定外の単位: {part}"),
        }
    };
    for (alias, canonical) in cases {
        let sql = format!("SELECT date_trunc('{alias}', {base}) FROM events WHERE id = 1");
        assert_single(
            &sql,
            Type::Timestamp,
            Value::Timestamp(expected_for(canonical)),
        );
    }

    // 大文字小文字を区別しない
    assert_single(
        "SELECT date_trunc('YEARS', TIMESTAMP '2024-05-17 13:45:30.123456') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_704_067_200_000_000),
    );
    assert_single(
        "SELECT date_trunc('Day', TIMESTAMP '2024-05-17 13:45:30.123456') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_715_904_000_000_000),
    );

    // 年 1 の世紀は年 0 (紀元前 1 年) になる
    assert_varchar(
        "SELECT CAST(date_trunc('century', TIMESTAMP '0001-01-01') AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC) 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(date_trunc('century', TIMESTAMP '0002-01-01 (BC)') AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC) 00:00:00",
    );

    // 週は月曜始まり。日曜日は前の月曜日、月曜日はその日になる。
    assert_single(
        "SELECT date_trunc('week', TIMESTAMP '2024-05-19 13:45:30') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_715_558_400_000_000),
    );
    assert_single(
        "SELECT date_trunc('week', TIMESTAMP '2024-05-20 00:00:00') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(1_716_163_200_000_000),
    );

    // 負の timestamp でも床方向へ切り捨てる
    let negative = "TIMESTAMP '1969-12-31 23:59:59.999999'";
    for (part, expected) in [
        ("day", -86_400_000_000_i64),
        ("week", -259_200_000_000),
        ("month", -2_678_400_000_000),
        ("quarter", -7_948_800_000_000),
        ("year", -31_536_000_000_000),
        ("hour", -3_600_000_000),
        ("minute", -60_000_000),
        ("second", -1_000_000),
        ("millisecond", -1_000),
    ] {
        let sql = format!("SELECT date_trunc('{part}', {negative}) FROM events WHERE id = 1");
        assert_single(&sql, Type::Timestamp, Value::Timestamp(expected));
    }
    assert_single(
        "SELECT date_trunc('microsecond', TIMESTAMP '1969-12-31 23:59:59.999999') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_NEG_ONE),
    );

    // TIMESTAMPTZ は UTC 固定で切り捨て、結果も TIMESTAMPTZ になる
    assert_single(
        "SELECT date_trunc('month', TIMESTAMPTZ '2024-05-17 13:45:30.123456+02:00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_714_521_600_000_000),
    );
    assert_single(
        "SELECT date_trunc('week', TIMESTAMPTZ '2024-05-17 13:45:30.123456+00') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_715_558_400_000_000),
    );
    assert_single(
        "SELECT date_trunc('day', tstz) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(1_704_067_200_000_000),
    );

    // part が NULL なら NULL、ts が型付き NULL なら NULL
    assert_single(
        "SELECT date_trunc(NULL, ts) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT date_trunc('day', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT date_trunc('day', CAST(NULL AS TIMESTAMPTZ)) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
    // ts が型付き NULL なら、part が未対応でも NULL を返す（DuckDB と同じ）
    assert_single(
        "SELECT date_trunc('bogus', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );

    // 未対応の part は実行時エラー
    for sql in [
        "SELECT date_trunc('bogus', ts) FROM events WHERE id = 1",
        "SELECT date_trunc('q', ts) FROM events WHERE id = 1",
        "SELECT date_trunc('', ts) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "date_trunc は未対応の part を拒否する: {sql}"
        );
    }

    // 型なし NULL の ts、文字列でない part、時間型でない ts は束縛で拒否する
    for sql in [
        "SELECT date_trunc('day', NULL) FROM events WHERE id = 1",
        "SELECT date_trunc(1, ts) FROM events WHERE id = 1",
        "SELECT date_trunc('day', id) FROM events WHERE id = 1",
        "SELECT date_trunc('day', label) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "date_trunc は引数の型を検査する: {sql}"
        );
    }
    // 引数は 2 個だけ。数が合わないものは構文エラーになる。
    for sql in [
        "SELECT date_trunc('day') FROM events WHERE id = 1",
        "SELECT date_trunc('day', ts, ts) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "date_trunc は引数の数を検査する: {sql}"
        );
    }
}

#[test]
fn temporal_values_work_with_windows_and_existing_functions() {
    // 時間型の並び替えでウィンドウ関数を使える
    let result =
        run("SELECT id, row_number() OVER (ORDER BY ts, id) AS rn FROM events ORDER BY id");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(6),
            Value::Int64(1),
            Value::Int64(4),
            Value::Int64(5),
        ],
    );

    // lag は時間型の値をそのまま返す
    let result = run("SELECT id, lag(ts) OVER (ORDER BY ts, id) AS prev FROM events ORDER BY id");
    assert_eq!(result.columns[1].data_type, Type::Timestamp, "lag(ts) の型");
    assert_column(
        &result,
        1,
        &[
            Value::Timestamp(T_2023_06_15_0830),
            Value::Timestamp(T_NEG_ONE),
            Value::Timestamp(T_2024_06_01),
            Value::Null,
            Value::Timestamp(T_2024_01_01_12),
            Value::Timestamp(T_2024_01_01_12),
        ],
    );

    // ウィンドウ集計の min も時間型を受け付ける
    assert_single(
        "SELECT min(ts) OVER () FROM events LIMIT 1",
        Type::Timestamp,
        Value::Timestamp(T_NEG_ONE),
    );

    // 既存の文字列関数とウィンドウ関数を時間型の並び替えと組み合わせられる
    let result = run(
        "SELECT id, upper(label) AS u, row_number() OVER (ORDER BY ts, id) AS rn FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("FIRST")),
            Value::Varchar(String::from("SECOND")),
            Value::Varchar(String::from("THIRD")),
            Value::Varchar(String::from("FOURTH")),
            Value::Varchar(String::from("FIFTH")),
            Value::Varchar(String::from("SIXTH")),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(6),
            Value::Int64(1),
            Value::Int64(4),
            Value::Int64(5),
        ],
    );
}

#[test]
fn date_part_and_extract_functions() {
    // part が文字列リテラルなら、epoch と julian を除いて BIGINT を返す
    assert_single(
        "SELECT date_part('year', ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(2024),
    );
    assert_single(
        "SELECT datepart('month', tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1),
    );
    // DuckDB 2.0.1 で確認した単位と別名
    for (unit, expected) in [
        ("year", 2024),
        ("quarter", 1),
        ("month", 1),
        ("week", 1),
        ("day", 1),
        ("hour", 12),
        ("minute", 0),
        ("second", 0),
        ("millisecond", 0),
        ("microsecond", 0),
        ("dow", 1),
        ("dayofweek", 1),
        ("weekday", 1),
        ("isodow", 1),
        ("doy", 1),
        ("dayofyear", 1),
        ("isoyear", 2024),
        ("century", 21),
        ("decade", 202),
        ("millennium", 3),
        ("era", 1),
        ("timezone", 0),
        ("timezone_hour", 0),
        ("timezone_minute", 0),
        ("weekofyear", 1),
    ] {
        let sql = format!("SELECT date_part('{unit}', ts) FROM events WHERE id = 1");
        assert_single(&sql, Type::Int64, Value::Int64(expected));
    }

    // epoch と julian は DOUBLE を返す
    assert_single(
        "SELECT date_part('epoch', ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(1_704_110_400.0),
    );
    assert_single(
        "SELECT date_part('epoch', tstz) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(1_704_110_400.0),
    );
    assert_single(
        "SELECT date_part('julian', ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(2_460_311.5),
    );
    // 負のマイクロ秒でも epoch は小数を保つ
    assert_single(
        "SELECT date_part('epoch', ts) FROM events WHERE id = 4",
        Type::Float64,
        Value::Float64(-0.000_001),
    );

    // EXTRACT(part FROM ts) は date_part と同じ結果になる
    assert_single(
        "SELECT EXTRACT(year FROM ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(2024),
    );
    assert_single(
        "SELECT EXTRACT('month' FROM ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1),
    );
    assert_single(
        "SELECT EXTRACT(epoch FROM ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(1_704_110_400.0),
    );
    assert_single(
        "SELECT EXTRACT(dayofweek FROM ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1),
    );
    assert_single(
        "SELECT EXTRACT(year FROM tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(2024),
    );

    // part が列や式なら DOUBLE を返す
    assert_single(
        "SELECT date_part(CASE WHEN id > 0 THEN 'year' ELSE 'month' END, ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(2024.0),
    );

    // 小数秒を含む列ではミリ秒とマイクロ秒が秒の分も含む
    assert_single(
        "SELECT date_part('millisecond', ts) FROM events WHERE id = 2",
        Type::Int64,
        Value::Int64(500),
    );
    assert_single(
        "SELECT date_part('microsecond', ts) FROM events WHERE id = 2",
        Type::Int64,
        Value::Int64(500_000),
    );

    // 列の値が NULL なら、リテラルの part でも BIGINT と DOUBLE の型を保って NULL を返す
    assert_single(
        "SELECT date_part('year', ts) FROM events WHERE id = 3",
        Type::Int64,
        Value::Null,
    );
    assert_single(
        "SELECT date_part('epoch', ts) FROM events WHERE id = 3",
        Type::Float64,
        Value::Null,
    );
    // part が NULL なら DOUBLE の NULL を返す
    assert_single(
        "SELECT date_part(NULL, ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Null,
    );
    // ts が NULL なら、part が未対応でも NULL を返す
    let (_, value) =
        select_one("SELECT date_part('bogus', CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1");
    assert_eq!(value, Value::Null, "ts が NULL なら part を検査しない");

    // 未対応の part は実行時エラーになる
    for sql in [
        "SELECT date_part('bogus', ts) FROM events WHERE id = 1",
        "SELECT EXTRACT('bogus' FROM ts) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "date_part は未対応の part を拒否する: {sql}"
        );
    }

    // 型が合わない引数は束縛で拒否する
    for sql in [
        "SELECT date_part('year', NULL) FROM events WHERE id = 1",
        "SELECT date_part(1, ts) FROM events WHERE id = 1",
        "SELECT date_part('year', id) FROM events WHERE id = 1",
        "SELECT date_part('year', label) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "date_part は型が合わない引数を拒否する: {sql}"
        );
    }

    // EXTRACT の構文で FROM がなければ構文エラーになる
    for sql in [
        "SELECT EXTRACT(year, ts) FROM events WHERE id = 1",
        "SELECT EXTRACT(year FROM) FROM events WHERE id = 1",
        "SELECT date_part('year') FROM events WHERE id = 1",
        "SELECT date_part('year', ts, 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "EXTRACT の構文エラー: {sql}"
        );
    }
}

#[test]
fn timestamp_component_functions() {
    // part を関数名で指定する成分関数は、2024-01-01 12:00:00 でこの値になる
    for (function, expected) in [
        ("year", 2024),
        ("quarter", 1),
        ("month", 1),
        ("week", 1),
        ("weekofyear", 1),
        ("day", 1),
        ("dayofmonth", 1),
        ("hour", 12),
        ("minute", 0),
        ("second", 0),
        ("millisecond", 0),
        ("microsecond", 0),
        ("nanosecond", 0),
        ("dayofweek", 1),
        ("weekday", 1),
        ("dayofyear", 1),
        ("isodow", 1),
        ("isoyear", 2024),
        ("century", 21),
        ("decade", 202),
        ("millennium", 3),
        ("era", 1),
        ("timezone", 0),
        ("timezone_hour", 0),
        ("timezone_minute", 0),
        ("yearweek", 202_401),
    ] {
        let sql = format!("SELECT {function}(ts) FROM events WHERE id = 1");
        assert_single(&sql, Type::Int64, Value::Int64(expected));
    }

    // 戻り値が BIGINT 以外になる成分関数
    assert_single(
        "SELECT epoch(ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(1_704_110_400.0),
    );
    assert_single(
        "SELECT julian(ts) FROM events WHERE id = 1",
        Type::Float64,
        Value::Float64(2_460_311.5),
    );
    assert_single(
        "SELECT dayname(ts) FROM events WHERE id = 1",
        Type::Varchar,
        Value::Varchar(String::from("Monday")),
    );
    assert_single(
        "SELECT monthname(ts) FROM events WHERE id = 1",
        Type::Varchar,
        Value::Varchar(String::from("January")),
    );
    assert_single(
        "SELECT isfinite(ts) FROM events WHERE id = 1",
        Type::Boolean,
        Value::Boolean(true),
    );

    // マイクロ秒とナノ秒、エポックの各単位
    assert_single(
        "SELECT epoch_us(ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_704_110_400_000_000),
    );
    assert_single(
        "SELECT epoch_ns(ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1_704_110_400_000_000_000),
    );
    assert_single(
        "SELECT nanosecond(ts) FROM events WHERE id = 2",
        Type::Int64,
        Value::Int64(500_000_000),
    );
    assert_single(
        "SELECT epoch_ns(ts) FROM events WHERE id = 2",
        Type::Int64,
        Value::Int64(1_686_817_800_500_000_000),
    );
    assert_single(
        "SELECT epoch(ts) FROM events WHERE id = 2",
        Type::Float64,
        Value::Float64(1_686_817_800.5),
    );

    // エポック直前の負の値でも秒の分を含めて返す
    assert_single(
        "SELECT epoch_us(ts) FROM events WHERE id = 4",
        Type::Int64,
        Value::Int64(-1),
    );
    assert_single(
        "SELECT epoch_ns(ts) FROM events WHERE id = 4",
        Type::Int64,
        Value::Int64(-1_000),
    );
    assert_single(
        "SELECT nanosecond(ts) FROM events WHERE id = 4",
        Type::Int64,
        Value::Int64(59_999_999_000),
    );
    assert_single(
        "SELECT dayname(ts) FROM events WHERE id = 4",
        Type::Varchar,
        Value::Varchar(String::from("Wednesday")),
    );
    assert_single(
        "SELECT monthname(ts) FROM events WHERE id = 4",
        Type::Varchar,
        Value::Varchar(String::from("December")),
    );
    assert_single(
        "SELECT yearweek(ts) FROM events WHERE id = 4",
        Type::Int64,
        Value::Int64(197_001),
    );

    // TIMESTAMPTZ でも同じ値になる
    assert_single(
        "SELECT year(tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(2024),
    );
    assert_single(
        "SELECT dayname(tstz) FROM events WHERE id = 1",
        Type::Varchar,
        Value::Varchar(String::from("Monday")),
    );

    // 型付きの NULL は各関数の戻り値型で NULL を返す
    for (sql, data_type) in [
        (
            "SELECT year(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Int64,
        ),
        (
            "SELECT epoch(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Float64,
        ),
        (
            "SELECT dayname(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Varchar,
        ),
        (
            "SELECT monthname(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Varchar,
        ),
        (
            "SELECT epoch_ns(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Int64,
        ),
        (
            "SELECT julian(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Float64,
        ),
        (
            "SELECT isfinite(CAST(NULL AS TIMESTAMP)) FROM events WHERE id = 1",
            Type::Boolean,
        ),
    ] {
        assert_single(sql, data_type, Value::Null);
    }

    // 型なしの NULL を DuckDB が受け付ける関数だけは、Ake でも NULL を返す
    for (sql, data_type) in [
        (
            "SELECT dayname(NULL) FROM events WHERE id = 1",
            Type::Varchar,
        ),
        (
            "SELECT monthname(NULL) FROM events WHERE id = 1",
            Type::Varchar,
        ),
        (
            "SELECT julian(NULL) FROM events WHERE id = 1",
            Type::Float64,
        ),
        (
            "SELECT isfinite(NULL) FROM events WHERE id = 1",
            Type::Boolean,
        ),
    ] {
        assert_single(sql, data_type, Value::Null);
    }
    // それ以外の成分関数は型なしの NULL を束縛で拒否する
    for sql in [
        "SELECT year(NULL) FROM events WHERE id = 1",
        "SELECT epoch(NULL) FROM events WHERE id = 1",
        "SELECT nanosecond(NULL) FROM events WHERE id = 1",
        "SELECT timezone(NULL) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "成分関数は型なしの NULL を拒否する: {sql}"
        );
    }

    // epoch_ns は i64 の範囲を超えると実行時エラーになる
    assert_eq!(
        run_error(
            "SELECT epoch_ns(TIMESTAMP '294247-01-10 04:00:54.775807') FROM events WHERE id = 1",
        ),
        ExecErrorKind::Overflow,
        "epoch_ns のオーバーフロー"
    );
}

#[test]
fn date_diff_and_aliases() {
    // 単位を文字列で指定し、2 つの日時の差を BIGINT で返す
    for (sql, expected) in [
        (
            "SELECT date_diff('day', ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT datediff('month', ts, TIMESTAMP '2024-03-01') FROM events WHERE id = 1",
            2,
        ),
        (
            "SELECT date_diff('year', ts, TIMESTAMP '2024-01-01') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_diff('isoyear', ts, TIMESTAMP '2025-01-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('quarter', ts, TIMESTAMP '2024-04-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('quarter', TIMESTAMP '0002-02-28 (BC)', TIMESTAMP '2024-01-01') FROM events WHERE id = 1",
            8099,
        ),
        (
            "SELECT date_diff('quarter', TIMESTAMP '0002-12-01 (BC)', TIMESTAMP '0001-01-01 (BC)') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_diff('hour', ts, TIMESTAMP '2024-01-01 13:30:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('minute', ts, TIMESTAMP '2024-01-01 12:00:59') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_diff('second', ts, TIMESTAMP '2024-01-02 12:00:00') FROM events WHERE id = 1",
            86_400,
        ),
        (
            "SELECT date_diff('millisecond', ts, TIMESTAMP '2024-01-01 12:00:01') FROM events WHERE id = 1",
            1_000,
        ),
        (
            "SELECT date_diff('microsecond', ts, TIMESTAMP '2024-01-01 12:00:00.000001') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('epoch', ts, TIMESTAMP '2024-01-01 12:00:01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('julian', ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('dow', ts, TIMESTAMP '2024-01-08') FROM events WHERE id = 1",
            7,
        ),
        (
            "SELECT date_diff('decade', ts, TIMESTAMP '2034-01-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('century', ts, TIMESTAMP '2101-01-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_diff('millennium', ts, TIMESTAMP '3001-01-01') FROM events WHERE id = 1",
            1,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }

    // TIMESTAMPTZ と TIMESTAMP を混ぜても、UTC の値で差を数える
    assert_single(
        "SELECT date_diff('day', tstz, TIMESTAMPTZ '2024-01-02 00:00:00+00') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1),
    );
    assert_single(
        "SELECT date_diff('day', ts, tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(0),
    );
    // 逆向きの差は負になる
    assert_single(
        "SELECT date_diff('day', TIMESTAMP '2024-01-02', ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(-1),
    );
    // 単位は行ごとに変わる式でもよい
    let result = run(
        "SELECT id, date_diff(CASE WHEN id = 1 THEN 'day' ELSE 'month' END, ts, TIMESTAMP '2024-03-01') AS d FROM events WHERE id IN (1, 6) ORDER BY id",
    );
    assert_column(&result, 1, &[Value::Int64(60), Value::Int64(-3)]);

    // どれかの引数が NULL なら、未対応の単位でも NULL を返す
    for sql in [
        "SELECT date_diff('day', ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 3",
        "SELECT date_diff('day', ts, NULL) FROM events WHERE id = 1",
        "SELECT date_diff('day', NULL, ts) FROM events WHERE id = 1",
        "SELECT date_diff(NULL, ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
        "SELECT date_diff(CAST(NULL AS VARCHAR), ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
        "SELECT date_diff('bogus', CAST(NULL AS TIMESTAMP), TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }

    // 未対応の単位は、日時がそろっているときに実行時エラーになる
    for unit in [
        "bogus",
        "nanosecond",
        "era",
        "timezone",
        "timezone_hour",
        "timezone_minute",
    ] {
        assert_eq!(
            run_error(&format!(
                "SELECT date_diff('{unit}', ts, ts) FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "未対応の date_diff の単位: {unit}"
        );
    }

    // 両方の日時が型なしの NULL の場合は、DuckDB と同じく束縛エラーになる
    for sql in [
        "SELECT date_diff('day', NULL, NULL) FROM events WHERE id = 1",
        "SELECT date_diff(NULL, NULL, NULL) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "date_diff の型なし NULL: {sql}"
        );
    }
    // 単位と日時の型が違う場合は束縛エラーになる
    for sql in [
        "SELECT date_diff(1, ts, ts) FROM events WHERE id = 1",
        "SELECT date_diff('day', 1, ts) FROM events WHERE id = 1",
        "SELECT date_diff('day', ts, 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "date_diff の引数の型: {sql}"
        );
    }
    // 引数の数が違う場合は構文エラーになる
    for sql in [
        "SELECT date_diff('day', ts) FROM events WHERE id = 1",
        "SELECT date_diff('day', ts, ts, 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "date_diff の引数の数: {sql}"
        );
    }

    // マイクロ秒の差が i64 の範囲を超える場合は実行時エラーになる
    assert_eq!(
        run_error(
            "SELECT date_diff('microsecond', TIMESTAMP '290309-12-21 (BC) 19:59:05.224192', TIMESTAMP '294247-01-10 04:00:54.775807') FROM events WHERE id = 1",
        ),
        ExecErrorKind::Overflow,
        "date_diff のオーバーフロー"
    );
}

#[test]
fn date_sub_and_aliases() {
    // date_sub は境界ではなく、完了した区間の数を返す
    for (sql, expected) in [
        (
            "SELECT date_sub('day', ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT datesub('day', ts, TIMESTAMP '2024-01-02 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('month', ts, TIMESTAMP '2024-03-01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT datesub('month', ts, TIMESTAMP '2024-03-01 12:00:00') FROM events WHERE id = 1",
            2,
        ),
        (
            "SELECT date_sub('year', ts, TIMESTAMP '2025-01-01') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_sub('year', ts, TIMESTAMP '2025-01-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('isoyear', ts, TIMESTAMP '2024-12-31') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_sub('isoyear', ts, TIMESTAMP '2025-01-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('quarter', ts, TIMESTAMP '2024-04-01') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_sub('quarter', ts, TIMESTAMP '2024-04-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('week', ts, TIMESTAMP '2024-01-15') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('week', ts, TIMESTAMP '2024-01-15 12:00:00') FROM events WHERE id = 1",
            2,
        ),
        (
            "SELECT date_sub('hour', ts, TIMESTAMP '2024-01-01 13:30:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('minute', ts, TIMESTAMP '2024-01-01 12:00:59') FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT date_sub('second', ts, TIMESTAMP '2024-01-02 12:00:00') FROM events WHERE id = 1",
            86_400,
        ),
        (
            "SELECT date_sub('millisecond', ts, TIMESTAMP '2024-01-01 12:00:01') FROM events WHERE id = 1",
            1_000,
        ),
        (
            "SELECT date_sub('microsecond', ts, TIMESTAMP '2024-01-01 12:00:00.000001') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('epoch', ts, TIMESTAMP '2024-01-01 12:00:01') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('julian', ts, TIMESTAMP '2024-01-08') FROM events WHERE id = 1",
            6,
        ),
        (
            "SELECT date_sub('dow', ts, TIMESTAMP '2024-01-08') FROM events WHERE id = 1",
            6,
        ),
        (
            "SELECT date_sub('decade', ts, TIMESTAMP '2034-01-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('century', ts, TIMESTAMP '2124-01-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
        (
            "SELECT date_sub('millennium', ts, TIMESTAMP '3024-01-01 12:00:00') FROM events WHERE id = 1",
            1,
        ),
    ] {
        assert_single(sql, Type::Int64, Value::Int64(expected));
    }

    // TIMESTAMPTZ と TIMESTAMP を混ぜても、UTC の値で差を数える
    assert_single(
        "SELECT date_sub('day', tstz, TIMESTAMPTZ '2024-01-02 12:00:00+00') FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(1),
    );
    assert_single(
        "SELECT date_sub('day', ts, tstz) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(0),
    );
    // 逆向きの差は負になる
    assert_single(
        "SELECT date_sub('month', TIMESTAMP '2024-02-29', ts) FROM events WHERE id = 1",
        Type::Int64,
        Value::Int64(-1),
    );
    // 単位は行ごとに変わる式でもよい
    let result = run(
        "SELECT id, date_sub(CASE WHEN id = 1 THEN 'day' ELSE 'month' END, ts, TIMESTAMP '2024-03-01') AS d FROM events WHERE id IN (1, 6) ORDER BY id",
    );
    assert_column(&result, 1, &[Value::Int64(59), Value::Int64(-3)]);

    // どれかの引数が NULL なら、未対応の単位でも NULL を返す
    for sql in [
        "SELECT date_sub('day', ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 3",
        "SELECT date_sub('day', ts, NULL) FROM events WHERE id = 1",
        "SELECT date_sub('day', NULL, ts) FROM events WHERE id = 1",
        "SELECT date_sub(NULL, ts, TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
        "SELECT date_sub('bogus', CAST(NULL AS TIMESTAMP), TIMESTAMP '2024-01-02') FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Int64, Value::Null);
    }

    // 未対応の単位は、日時がそろっているときに実行時エラーになる
    for unit in ["bogus", "nanosecond", "era", "timezone"] {
        assert_eq!(
            run_error(&format!(
                "SELECT date_sub('{unit}', ts, ts) FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "未対応の date_sub の単位: {unit}"
        );
    }
    // 両方の日時が型なしの NULL の場合は束縛エラーになる
    assert_eq!(
        bind_error("SELECT date_sub('day', NULL, NULL) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "date_sub の型なし NULL"
    );
    assert_eq!(
        bind_error("SELECT date_sub(1, ts, ts) FROM events WHERE id = 1"),
        BindErrorKind::Type,
        "date_sub の単位の型"
    );
    assert_eq!(
        parse_error_kind("SELECT date_sub('day', ts) FROM events WHERE id = 1"),
        ParseErrorKind::Syntax,
        "date_sub の引数の数"
    );
    // マイクロ秒の差が i64 の範囲を超える場合は実行時エラーになる
    assert_eq!(
        run_error(
            "SELECT date_sub('microsecond', TIMESTAMP '290309-12-21 (BC) 19:59:05.224192', TIMESTAMP '294247-01-10 04:00:54.775807') FROM events WHERE id = 1",
        ),
        ExecErrorKind::Overflow,
        "date_sub のオーバーフロー"
    );
}

#[test]
fn strftime_formats_timestamps() {
    // 日時と書式の順、および書式と日時の順の両方を受け付ける
    assert_varchar(
        "SELECT strftime(ts, '%Y-%m-%d %H:%M:%S.%f') FROM events WHERE id = 1",
        "2024-01-01 12:00:00.000000",
    );
    assert_varchar(
        "SELECT strftime('%Y-%m-%d', ts) FROM events WHERE id = 1",
        "2024-01-01",
    );
    assert_varchar(
        "SELECT strftime(ts, '%a %A %b %B %I %p %j %V %G %U %W %u %w') FROM events WHERE id = 1",
        "Mon Monday Jan January 12 PM 001 01 2024 00 01 1 1",
    );
    assert_varchar(
        "SELECT strftime(ts, '%a %A %b %B %I %p %j %V %G %U %W %u %w') FROM events WHERE id = 4",
        "Wed Wednesday Dec December 11 PM 365 01 1970 52 52 3 3",
    );
    assert_varchar(
        "SELECT strftime(ts, '%f %g %n %c %x %T') FROM events WHERE id = 4",
        "999999 999 999999000 1969-12-31 23:59:59 1969-12-31 23:59:59",
    );

    // TIMESTAMPTZ は UTC 固定なので、%Z が UTC、%z が +00 になる。
    // TIMESTAMP の %Z は空になる。
    assert_varchar(
        "SELECT strftime(tstz, '%Z %z') FROM events WHERE id = 1",
        "UTC +00",
    );
    assert_varchar("SELECT strftime(ts, '%Z') FROM events WHERE id = 1", "");

    // 紀元前と大きな年は、DuckDB の年 0 と負の年の表記になる
    assert_varchar(
        "SELECT strftime(TIMESTAMP '0001-01-01 (BC)', '%Y %y %G %x') FROM events WHERE id = 1",
        "0000 00 -1 0000-01-01",
    );
    assert_varchar(
        "SELECT strftime(TIMESTAMP '0002-01-01 (BC)', '%Y %y %-y %G') FROM events WHERE id = 1",
        "-1 01 1 -2",
    );
    assert_varchar(
        "SELECT strftime(TIMESTAMP '10000-01-01', '%Y %G %y') FROM events WHERE id = 1",
        "10000 9999 00",
    );

    // 書式は定数式ならリテラル以外でもよい
    assert_varchar(
        "SELECT strftime(ts, lower('%Y')) FROM events WHERE id = 1",
        "24",
    );
    assert_varchar(
        "SELECT strftime(lower('%Y'), ts) FROM events WHERE id = 1",
        "24",
    );
    assert_varchar(
        "SELECT strftime(ts, '%Y' || '-%m') FROM events WHERE id = 1",
        "2024-01",
    );
    assert_varchar(
        "SELECT strftime(ts, CASE WHEN true THEN '%Y' ELSE '%m' END) FROM events WHERE id = 1",
        "2024",
    );

    // 指定子以外の文字列
    assert_varchar(
        "SELECT strftime(ts, '年 %Y-%m-%d') FROM events WHERE id = 1",
        "年 2024-01-01",
    );

    // どちらかの引数が NULL なら NULL を返す
    for sql in [
        "SELECT strftime(ts, '%Y') FROM events WHERE id = 3",
        "SELECT strftime(ts, NULL) FROM events WHERE id = 1",
        "SELECT strftime(NULL, ts) FROM events WHERE id = 1",
        "SELECT strftime(ts, CAST(NULL AS VARCHAR)) FROM events WHERE id = 1",
        "SELECT strftime(CAST(NULL AS TIMESTAMP), '%Q') FROM events WHERE id = 1",
        "SELECT strftime(CAST(NULL AS TIMESTAMP), '') FROM events WHERE id = 1",
        "SELECT strftime(CAST(NULL AS TIMESTAMPTZ), '') FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Varchar, Value::Null);
    }

    // 書式がカラムを参照する場合は束縛エラーになる
    for sql in [
        "SELECT strftime(ts, text_ts) FROM events WHERE id = 1",
        "SELECT strftime(ts, lower(text_ts)) FROM events WHERE id = 1",
        "SELECT strftime(ts, CASE WHEN id = 1 THEN '%Y' ELSE '%m' END) FROM events WHERE id = 1",
        "SELECT strftime(text_ts, ts) FROM events WHERE id = 1",
        "SELECT strftime(lower(text_ts), ts) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "strftime の書式は定数式: {sql}"
        );
    }
    // 引数の型が違う場合は束縛エラーになる
    for sql in [
        "SELECT strftime(ts, 1) FROM events WHERE id = 1",
        "SELECT strftime(1, ts) FROM events WHERE id = 1",
        "SELECT strftime(ts, ts) FROM events WHERE id = 1",
        "SELECT strftime(NULL, NULL) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "strftime の引数の型: {sql}"
        );
    }
    // 引数の数が違う場合は構文エラーになる
    for sql in [
        "SELECT strftime(ts) FROM events WHERE id = 1",
        "SELECT strftime(ts, '%Y', 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "strftime の引数の数: {sql}"
        );
    }
    // 未対応の書式は、日時が NULL でないときに実行時エラーになる
    for format in ["", "%Q", "abc%", "%-Y", "%-%"] {
        assert_eq!(
            run_error(&format!(
                "SELECT strftime(ts, '{format}') FROM events WHERE id = 1"
            )),
            ExecErrorKind::InvalidInput,
            "未対応の strftime の書式: {format}"
        );
    }
    assert_eq!(
        run_error("SELECT strftime('%Q', ts) FROM events WHERE id = 1"),
        ExecErrorKind::InvalidInput,
        "未対応の strftime の書式 (書式が先)"
    );
}

#[test]
fn strptime_parses_timestamps_and_timestamptz() {
    // 入力はカラムでもよく、書式は文字列リテラルならよい
    assert_single(
        "SELECT strptime(text_ts, '%Y-%m-%d %H:%M:%S') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_01_12),
    );
    assert_single(
        "SELECT try_strptime(text_ts, '%Y-%m-%dT%H:%M:%S.%f') FROM events WHERE id = 2",
        Type::Timestamp,
        Value::Timestamp(T_2023_06_15_0830),
    );
    // %z があると TIMESTAMPTZ になり、UTC へ正規化する
    assert_single(
        "SELECT strptime('2024-01-01 14:00:00+02:00', '%Y-%m-%d %H:%M:%S%z') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(T_2024_01_01_12),
    );
    assert_single(
        "SELECT strptime('2024-01-01 12:00:00', '%Y-%m-%d %H:%M:%S') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(T_2024_01_01_12),
    );
    assert_single(
        "SELECT strptime('epoch', '%Y') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(0),
    );
    // 入力の不一致や範囲外は try_strptime が NULL を返す
    assert_single(
        "SELECT try_strptime('not a timestamp', '%Y-%m-%d') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT try_strptime('2024-02-30', '%Y-%m-%d') FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Null,
    );
    assert_single(
        "SELECT try_strptime('2024-01-01', '%z') FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Null,
    );
}

#[test]
fn strptime_returns_null_for_null_arguments_and_rejects_bad_formats() {
    // どちらかの引数が NULL なら NULL を返す。%z と %Z の書式は TIMESTAMPTZ になる。
    for (sql, expected_type) in [
        (
            "SELECT strptime('2024', NULL) FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT strptime(NULL, '%Y') FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT strptime(NULL, NULL) FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT strptime(CAST(NULL AS VARCHAR), '%Y') FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT strptime('2024', CAST(NULL AS VARCHAR)) FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT try_strptime(NULL, NULL) FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT try_strptime('2024', NULL) FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT strptime(NULL, '%z') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT try_strptime(NULL, '%z') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT strptime(NULL, '%Z') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT strptime(NULL, '%n') FROM events WHERE id = 1",
            Type::Timestamp,
        ),
        (
            "SELECT try_strptime(NULL, '%Z') FROM events WHERE id = 1",
            Type::Timestamptz,
        ),
        (
            "SELECT try_strptime(NULL, '%n') FROM events WHERE id = 1",
            Type::Timestamp,
        ),
    ] {
        assert_single(sql, expected_type, Value::Null);
    }

    // 書式が不正なら、入力が NULL でも実行時エラーになる
    for sql in [
        "SELECT strptime(NULL, '') FROM events WHERE id = 1",
        "SELECT strptime(NULL, '%Q') FROM events WHERE id = 1",
        "SELECT try_strptime(NULL, '') FROM events WHERE id = 1",
        "SELECT try_strptime(NULL, '%Q') FROM events WHERE id = 1",
        "SELECT strptime('2024', '%Q') FROM events WHERE id = 1",
        "SELECT try_strptime('bad', '%Q') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "strptime の書式エラー: {sql}"
        );
    }

    // 入力の不一致や範囲外は strptime がエラーにする
    for sql in [
        "SELECT strptime('bad', '%Y-%m-%d') FROM events WHERE id = 1",
        "SELECT strptime('2024-02-30', '%Y-%m-%d') FROM events WHERE id = 1",
        "SELECT strptime('2024-05-19x', '%Y-%m-%d') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "strptime の入力エラー: {sql}"
        );
    }

    // %n と %Z は非 NULL の入力では未対応としてエラーにする
    for sql in [
        "SELECT strptime('2024-01-01 00:00:00 UTC', '%Y-%m-%d %H:%M:%S %Z') FROM events WHERE id = 1",
        "SELECT try_strptime('2024-01-01 00:00:00.123456789', '%Y-%m-%d %H:%M:%S.%n') FROM events WHERE id = 1",
        "SELECT strptime('infinity', '%Y') FROM events WHERE id = 1",
        "SELECT try_strptime('-infinity', '%Y') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Unsupported,
            "strptime の未対応指定子: {sql}"
        );
    }
}

#[test]
fn strptime_requires_a_literal_format_and_string_arguments() {
    // 書式は文字列リテラルまたは NULL だけを受け付ける
    for sql in [
        "SELECT strptime('2024', text_ts) FROM events WHERE id = 1",
        "SELECT strptime('2024', lower(text_ts)) FROM events WHERE id = 1",
        "SELECT strptime('2024', lower('%Y')) FROM events WHERE id = 1",
        "SELECT strptime('2024', '%Y' || '') FROM events WHERE id = 1",
        "SELECT try_strptime('2024', text_ts) FROM events WHERE id = 1",
        "SELECT try_strptime('2024', lower('%Y')) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "strptime の書式は文字列リテラル: {sql}"
        );
    }

    // 引数の型が違う場合は束縛エラーになる
    for sql in [
        "SELECT strptime('2024', 1) FROM events WHERE id = 1",
        "SELECT strptime(1, '%Y') FROM events WHERE id = 1",
        "SELECT strptime(ts, '%Y') FROM events WHERE id = 1",
        "SELECT strptime(text_ts, ts) FROM events WHERE id = 1",
        "SELECT try_strptime(ts, '%Y') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "strptime の引数の型: {sql}"
        );
    }

    // 引数の数が違う場合は構文エラーになる
    for sql in [
        "SELECT strptime(text_ts) FROM events WHERE id = 1",
        "SELECT strptime(text_ts, '%Y', 1) FROM events WHERE id = 1",
        "SELECT try_strptime(text_ts) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "strptime の引数の数: {sql}"
        );
    }
}

#[test]
fn make_timestamp_creates_timestamps() {
    for (sql, expected) in [
        (
            "SELECT make_timestamp(2024, 1, 1, 12, 0, 0) FROM events WHERE id = 1",
            T_2024_01_01_12,
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 24, 0, 0) FROM events WHERE id = 1",
            T_2024_01_01_12 + 12 * 60 * 60 * 1_000_000,
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 12, 0, 0.7891235) FROM events WHERE id = 1",
            T_2024_01_01_12 + 789_124,
        ),
        (
            "SELECT make_timestamp(1970, 1, 1, 0, 0, 0) FROM events WHERE id = 1",
            0,
        ),
        (
            "SELECT make_timestamp(1000000) FROM events WHERE id = 1",
            1_000_000,
        ),
        ("SELECT make_timestamp(-1) FROM events WHERE id = 1", -1),
        (
            "SELECT make_timestamp('1000000.9') FROM events WHERE id = 1",
            1_000_001,
        ),
        (
            "SELECT make_timestamp('2024', '1', '1', '12', '0', '0') FROM events WHERE id = 1",
            T_2024_01_01_12,
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 12, 0, '0.5') FROM events WHERE id = 1",
            T_2024_01_01_12 + 500_000,
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 12, 0, CAST(1 AS HUGEINT)) FROM events WHERE id = 1",
            T_2024_01_01_12 + 1_000_000,
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 12, 0, CAST(0.5 AS FLOAT)) FROM events WHERE id = 1",
            T_2024_01_01_12 + 500_000,
        ),
    ] {
        assert_single(sql, Type::Timestamp, Value::Timestamp(expected));
    }

    // どれかの引数が NULL なら NULL を返す
    for sql in [
        "SELECT make_timestamp(NULL) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, NULL) FROM events WHERE id = 1",
        "SELECT make_timestamp(NULL, NULL, NULL, NULL, NULL, NULL) FROM events WHERE id = 1",
        "SELECT make_timestamp(CAST(NULL AS INT), 1, 1, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, CAST(NULL AS DOUBLE)) FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Timestamp, Value::Null);
    }

    // 数値文字列の小数部は 0.5 を 0 から遠い方へ丸める
    assert_varchar(
        "SELECT CAST(make_timestamp('2024.5', 1, 1, 0, 0, 0) AS VARCHAR) FROM events WHERE id = 1",
        "2025-01-01 00:00:00",
    );
    assert_varchar(
        "SELECT CAST(make_timestamp('2024.4', 1, 1, 0, 0, 0) AS VARCHAR) FROM events WHERE id = 1",
        "2024-01-01 00:00:00",
    );
}

#[test]
fn make_timestamp_rejects_invalid_arguments() {
    // 引数の型が合わない場合は束縛エラーになる
    for sql in [
        "SELECT make_timestamp(2024.0, 1, 1, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(CAST(2024 AS HUGEINT), 1, 1, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, true) FROM events WHERE id = 1",
        "SELECT make_timestamp(CAST(NULL AS DOUBLE), 1, 1, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(CAST(1 AS DOUBLE)) FROM events WHERE id = 1",
        "SELECT make_timestamp(CAST(1 AS HUGEINT)) FROM events WHERE id = 1",
        "SELECT make_timestamp(true) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "make_timestamp の引数の型: {sql}"
        );
    }

    // 引数が 1 個でも 6 個でもない場合は構文エラーになる
    for sql in [
        "SELECT make_timestamp() FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, 0, 0) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "make_timestamp の引数の数: {sql}"
        );
    }

    // 日付または時刻の成分が範囲外なら実行時エラーになる
    for sql in [
        "SELECT make_timestamp(2024, 2, 30, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2023, 2, 29, 0, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 25, 0, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 60, 0) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, 61) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 23, 59, 60.999999) FROM events WHERE id = 1",
        "SELECT make_timestamp(2024, 1, 1, 0, 0, -0.5) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "make_timestamp の日時の範囲: {sql}"
        );
    }

    // TIMESTAMP で表せない年はオーバーフローになる
    assert_eq!(
        run_error("SELECT make_timestamp(300000, 1, 1, 0, 0, 0) FROM events WHERE id = 1"),
        ExecErrorKind::Overflow,
        "make_timestamp の年が範囲外"
    );
    // 数値でない文字列は実行時エラーになる
    assert_eq!(
        run_error("SELECT make_timestamp('abc', 1, 1, 0, 0, 0) FROM events WHERE id = 1"),
        ExecErrorKind::Type,
        "make_timestamp の数値でない文字列"
    );
}

#[test]
fn date_and_time_literals_and_casts() {
    // DATE は日数、TIME は真夜中からのマイクロ秒で返る
    assert_single(
        "SELECT DATE '2024-05-19' FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT TIME '12:34:56.789123' FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_296_789_123),
    );
    assert_single(
        "SELECT DATE '0001-01-01 (BC)' FROM events WHERE id = 1",
        Type::Date,
        Value::Date(-719_528),
    );
    assert_single(
        "SELECT TIME '24:00:00' FROM events WHERE id = 1",
        Type::Time,
        Value::Time(86_400_000_000),
    );

    // 文字列とのキャスト
    assert_varchar(
        "SELECT CAST(DATE '2024-05-19' AS VARCHAR) FROM events WHERE id = 1",
        "2024-05-19",
    );
    assert_varchar(
        "SELECT CAST(DATE '0001-01-01 (BC)' AS VARCHAR) FROM events WHERE id = 1",
        "0001-01-01 (BC)",
    );
    assert_varchar(
        "SELECT CAST(TIME '12:34:56.789123' AS VARCHAR) FROM events WHERE id = 1",
        "12:34:56.789123",
    );
    assert_varchar(
        "SELECT CAST(TIME '24:00:00' AS VARCHAR) FROM events WHERE id = 1",
        "24:00:00",
    );
    assert_single(
        "SELECT CAST('2024-05-19' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT CAST('2024-05-19 12:00:00' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT CAST('12:34:56.789123' AS TIME) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_296_789_123),
    );
    assert_single(
        "SELECT TRY_CAST('not a date' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Null,
    );
    assert_single(
        "SELECT TRY_CAST('2024-02-30' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Null,
    );
    assert_single(
        "SELECT TRY_CAST('25:00:00' AS TIME) FROM events WHERE id = 1",
        Type::Time,
        Value::Null,
    );

    // DATE と TIMESTAMP、TIMESTAMPTZ、TIME の相互キャスト
    assert_single(
        "SELECT CAST(DATE '2024-05-19' AS TIMESTAMP) FROM events WHERE id = 1",
        Type::Timestamp,
        Value::Timestamp(19_862 * 86_400_000_000),
    );
    assert_single(
        "SELECT CAST(DATE '2024-05-19' AS TIMESTAMPTZ) FROM events WHERE id = 1",
        Type::Timestamptz,
        Value::Timestamptz(19_862 * 86_400_000_000),
    );
    assert_single(
        "SELECT CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT CAST(TIMESTAMPTZ '2024-05-19 23:00:00-02:00' AS DATE) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_863),
    );
    assert_single(
        "SELECT CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS TIME) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_296_789_123),
    );
}

#[test]
fn date_and_time_comparisons_and_aggregates() {
    // DATE は TIMESTAMP と TIMESTAMPTZ の真夜中と比べられる
    for sql in [
        "SELECT DATE '2024-05-19' = TIMESTAMP '2024-05-19 00:00:00' FROM events WHERE id = 1",
        "SELECT DATE '2024-05-19' = TIMESTAMPTZ '2024-05-19 00:00:00+00' FROM events WHERE id = 1",
        "SELECT DATE '2024-05-19' < TIMESTAMP '2024-05-19 00:00:01' FROM events WHERE id = 1",
        "SELECT DATE '2024-05-18' < DATE '2024-05-19' FROM events WHERE id = 1",
        "SELECT TIME '12:00:00' < TIME '13:00:00' FROM events WHERE id = 1",
        "SELECT TIME '24:00:00' > TIME '23:59:59' FROM events WHERE id = 1",
    ] {
        assert_single(sql, Type::Boolean, Value::Boolean(true));
    }

    // GROUP BY と DISTINCT は DATE と TIME をそのままキーにできる
    let grouped =
        run("SELECT DATE '2024-05-19' AS d, count(*) AS n FROM events GROUP BY DATE '2024-05-19'");
    assert_eq!(grouped.row_count, 1, "DATE の GROUP BY は 1 行になる");
    assert_eq!(grouped.columns[0].data_type, Type::Date, "DATE の型");
    assert_column(&grouped, 0, &[Value::Date(19_862)]);
    assert_column(&grouped, 1, &[Value::Int64(6)]);

    let grouped_time =
        run("SELECT TIME '12:34:56' AS t, count(*) AS n FROM events GROUP BY TIME '12:34:56'");
    assert_eq!(grouped_time.row_count, 1, "TIME の GROUP BY は 1 行になる");
    assert_eq!(grouped_time.columns[0].data_type, Type::Time, "TIME の型");
    assert_column(&grouped_time, 0, &[Value::Time(45_296_000_000)]);
    assert_column(&grouped_time, 1, &[Value::Int64(6)]);

    let distinct = run("SELECT DISTINCT DATE '2024-05-19' AS d FROM events");
    assert_eq!(distinct.row_count, 1, "DATE の DISTINCT は 1 行になる");
    assert_eq!(distinct.columns[0].data_type, Type::Date, "DATE の型");
    assert_column(&distinct, 0, &[Value::Date(19_862)]);

    // min、max、arg_max、arg_min は DATE と TIME を並び替えられる
    assert_single(
        "SELECT min(DATE '2024-05-19') FROM events",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT max(TIME '12:34:56') FROM events",
        Type::Time,
        Value::Time(45_296_000_000),
    );
    assert_varchar(
        "SELECT arg_max(label, DATE '2024-05-19') FROM events",
        "first",
    );
    assert_varchar(
        "SELECT arg_min(label, TIME '12:34:56') FROM events",
        "first",
    );
}

#[test]
fn date_and_time_reject_invalid_casts_and_aggregates() {
    // DATE と TIME の組み合わせや、対応していない相互キャストは束縛エラーになる
    for sql in [
        "SELECT DATE '2024-05-19' = TIME '00:00:00' FROM events WHERE id = 1",
        "SELECT TIME '12:00:00' = TIMESTAMP '2024-05-19 12:00:00' FROM events WHERE id = 1",
        "SELECT CAST(TIMESTAMPTZ '2024-05-19 12:00:00+00' AS TIME) FROM events WHERE id = 1",
        "SELECT CAST(TIME '12:00:00' AS TIMESTAMP) FROM events WHERE id = 1",
        "SELECT CAST(DATE '2024-05-19' AS TIME) FROM events WHERE id = 1",
        "SELECT CAST(TIME '12:00:00' AS DATE) FROM events WHERE id = 1",
        "SELECT CAST(DATE '2024-05-19' AS INTEGER) FROM events WHERE id = 1",
        "SELECT CAST(1 AS DATE) FROM events WHERE id = 1",
        "SELECT sum(DATE '2024-05-19') FROM events",
        "SELECT avg(TIME '12:00:00') FROM events",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "DATE と TIME の束縛エラー: {sql}"
        );
    }

    // 文字列の変換失敗は実行時エラーになる
    for sql in [
        "SELECT CAST('not a date' AS DATE) FROM events WHERE id = 1",
        "SELECT CAST('25:00:00' AS TIME) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Type,
            "DATE と TIME の変換エラー: {sql}"
        );
    }
    // TIMESTAMP で表せない DATE はオーバーフローになる
    assert_eq!(
        run_error("SELECT CAST(DATE '999999-01-01' AS TIMESTAMP) FROM events WHERE id = 1"),
        ExecErrorKind::Overflow,
        "DATE から TIMESTAMP への変換オーバーフロー"
    );
}

#[test]
fn make_date_and_make_time_create_values() {
    // make_date は年、月、日から DATE を作る
    assert_single(
        "SELECT make_date(2024, 5, 19) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT make_date(CAST(2024 AS BIGINT), 5, 19) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_862),
    );
    assert_single(
        "SELECT make_date(2024, 2, 29) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_782),
    );
    assert_single(
        "SELECT make_date(-1, 1, 1) FROM events WHERE id = 1",
        Type::Date,
        Value::Date(-719_893),
    );
    assert_single(
        "SELECT make_date(NULL, 1, 1) FROM events WHERE id = 1",
        Type::Date,
        Value::Null,
    );
    assert_varchar(
        "SELECT CAST(make_date('2024.5', '5.9', '19.4') AS VARCHAR) FROM events WHERE id = 1",
        "2025-06-19",
    );
    assert_varchar(
        "SELECT CAST(make_date(1000000, 1, 1) AS VARCHAR) FROM events WHERE id = 1",
        "1000000-01-01",
    );
    assert_varchar(
        "SELECT CAST(make_date(5881580, 7, 10) AS VARCHAR) FROM events WHERE id = 1",
        "5881580-07-10",
    );
    assert_varchar(
        "SELECT CAST(make_date(-5877641, 6, 25) AS VARCHAR) FROM events WHERE id = 1",
        "5877642-06-25 (BC)",
    );
    // DATE リテラルも 7 桁の年を扱える。
    assert_varchar(
        "SELECT CAST(DATE '1000000-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "1000000-01-01",
    );
    assert_varchar(
        "SELECT CAST(DATE '5881580-07-10' AS VARCHAR) FROM events WHERE id = 1",
        "5881580-07-10",
    );
    assert_varchar(
        "SELECT CAST(DATE '-1000000-01-01' AS VARCHAR) FROM events WHERE id = 1",
        "1000001-01-01 (BC)",
    );

    // make_time は時、分、秒から TIME を作る
    assert_single(
        "SELECT make_time(12, 34, 56.789123) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_296_789_123),
    );
    assert_single(
        "SELECT make_time(24, 0, 0) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(86_400_000_000),
    );
    assert_single(
        "SELECT make_time(0, 0, 60.5) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(60_500_000),
    );
    assert_single(
        "SELECT make_time(0, 0, 60.9999999) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(61_000_000),
    );
    assert_single(
        "SELECT make_time(12, 34, 59.9999999) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_300_000_000),
    );
    assert_single(
        "SELECT make_time(23, 59, 59.9999999) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(86_400_000_000),
    );
    assert_single(
        "SELECT make_time(CAST(12 AS BIGINT), CAST(34 AS BIGINT), CAST(56 AS HUGEINT)) FROM events WHERE id = 1",
        Type::Time,
        Value::Time(45_296_000_000),
    );
    assert_single(
        "SELECT make_time(NULL, 1, 1) FROM events WHERE id = 1",
        Type::Time,
        Value::Null,
    );
    assert_varchar(
        "SELECT CAST(make_time('12.6', '34', '56.5') AS VARCHAR) FROM events WHERE id = 1",
        "13:34:56.5",
    );
}

#[test]
fn make_date_and_make_time_reject_invalid_arguments() {
    // 引数の型が合わない場合は束縛エラーになる
    for sql in [
        "SELECT make_date(2024.0, 1, 1) FROM events WHERE id = 1",
        "SELECT make_date(CAST(2024 AS DOUBLE), 1, 1) FROM events WHERE id = 1",
        "SELECT make_date(CAST(2024 AS HUGEINT), 1, 1) FROM events WHERE id = 1",
        "SELECT make_date(true, 1, 1) FROM events WHERE id = 1",
        "SELECT make_time(CAST(12.0 AS DOUBLE), 34, 56) FROM events WHERE id = 1",
        "SELECT make_time(12.0, 34, 56) FROM events WHERE id = 1",
        "SELECT make_time(12, CAST(34 AS HUGEINT), 56) FROM events WHERE id = 1",
        "SELECT make_time(12, 34, true) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "make_date と make_time の引数の型: {sql}"
        );
    }

    // 引数の数が合わない場合は構文エラーになる
    for sql in [
        "SELECT make_date(2024, 1) FROM events WHERE id = 1",
        "SELECT make_date(2024, 1, 1, 1) FROM events WHERE id = 1",
        "SELECT make_time(1, 2) FROM events WHERE id = 1",
        "SELECT make_time(1, 2, 3, 4) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "make_date と make_time の引数の数: {sql}"
        );
    }

    // 暦にない日付は実行時エラーになる
    for sql in [
        "SELECT make_date(2024, 0, 1) FROM events WHERE id = 1",
        "SELECT make_date(2024, 13, 1) FROM events WHERE id = 1",
        "SELECT make_date(2024, 1, 0) FROM events WHERE id = 1",
        "SELECT make_date(2024, 2, 30) FROM events WHERE id = 1",
        "SELECT make_date(2023, 2, 29) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "make_date の日付の範囲: {sql}"
        );
    }
    // 範囲外の年はオーバーフローになる
    for sql in [
        "SELECT make_date(6000000, 1, 1) FROM events WHERE id = 1",
        "SELECT make_date(5881580, 7, 11) FROM events WHERE id = 1",
        "SELECT make_date(-5877641, 6, 24) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Overflow,
            "make_date の年の範囲: {sql}"
        );
    }

    // 時刻の範囲外は実行時エラーになる
    for sql in [
        "SELECT make_time(24, 1, 0) FROM events WHERE id = 1",
        "SELECT make_time(25, 0, 0) FROM events WHERE id = 1",
        "SELECT make_time(12, 60, 0) FROM events WHERE id = 1",
        "SELECT make_time(12, 34, 61) FROM events WHERE id = 1",
        "SELECT make_time(-1, 0, 0) FROM events WHERE id = 1",
        "SELECT make_time(12, -1, 0) FROM events WHERE id = 1",
        "SELECT make_time(0, 0, -0.000001) FROM events WHERE id = 1",
        "SELECT make_time(24, 0, 0.000001) FROM events WHERE id = 1",
        "SELECT make_time(23, 59, 60.000001) FROM events WHERE id = 1",
        "SELECT make_time(0, 0, 'NaN') FROM events WHERE id = 1",
        "SELECT make_time(0, 0, 'Infinity') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::InvalidInput,
            "make_time の時刻の範囲: {sql}"
        );
    }

    // 数値でない文字列は型エラーになる
    for sql in [
        "SELECT make_date('abc', 1, 1) FROM events WHERE id = 1",
        "SELECT make_time('abc', 34, 56) FROM events WHERE id = 1",
        "SELECT make_time(12, 34, 'abc') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            run_error(sql),
            ExecErrorKind::Type,
            "make_date と make_time の数値文字列: {sql}"
        );
    }
}

#[test]
fn last_day_returns_the_end_of_the_month_as_date() {
    assert_single(
        "SELECT last_day(DATE '2024-02-15') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_782),
    );
    assert_single(
        "SELECT last_day(TIMESTAMP '2024-02-15 12:34:56') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_782),
    );
    assert_single(
        "SELECT last_day(TIMESTAMPTZ '2024-02-15 12:34:56+00') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_782),
    );
    assert_single(
        "SELECT last_day(DATE '2023-02-15') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(19_416),
    );
    assert_single(
        "SELECT last_day(DATE '0001-01-01 (BC)') FROM events WHERE id = 1",
        Type::Date,
        Value::Date(-719_498),
    );
    assert_single(
        "SELECT last_day(NULL) FROM events WHERE id = 1",
        Type::Date,
        Value::Null,
    );
    assert_varchar(
        "SELECT CAST(last_day(DATE '999999-12-31') AS VARCHAR) FROM events WHERE id = 1",
        "999999-12-31",
    );
    assert_varchar(
        "SELECT CAST(last_day(make_date(-5877641, 6, 25)) AS VARCHAR) FROM events WHERE id = 1",
        "5877642-06-30 (BC)",
    );

    // TIME と文字列は束縛で拒否する
    for sql in [
        "SELECT last_day(TIME '12:00:00') FROM events WHERE id = 1",
        "SELECT last_day('2024-02-15') FROM events WHERE id = 1",
        "SELECT last_day(1) FROM events WHERE id = 1",
    ] {
        assert_eq!(
            bind_error(sql),
            BindErrorKind::Type,
            "last_day の引数の型: {sql}"
        );
    }
    // 引数の数が合わない場合は構文エラーになる
    for sql in [
        "SELECT last_day() FROM events WHERE id = 1",
        "SELECT last_day(DATE '2024-01-01', DATE '2024-02-01') FROM events WHERE id = 1",
    ] {
        assert_eq!(
            parse_error_kind(sql),
            ParseErrorKind::Syntax,
            "last_day の引数の数: {sql}"
        );
    }
    // 月末が DATE の範囲を超える場合はオーバーフローになる
    assert_eq!(
        run_error("SELECT last_day(make_date(5881580, 7, 10)) FROM events WHERE id = 1"),
        ExecErrorKind::Overflow,
        "last_day の月の末日が DATE の範囲を超える"
    );
}

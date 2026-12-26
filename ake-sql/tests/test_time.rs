//! 時間型と時間関数の統合テスト。
//!
//! TIMESTAMP と TIMESTAMPTZ のリテラル、キャスト、整形、比較、並び替え、グループ化、
//! 集計、`epoch_ms`、`to_timestamp`、`date_trunc` を DuckDB 2.0.1 の振る舞いに合わせて
//! 確かめる。期待値は DuckDB 2.0.1 の CLI で確認した。

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::{QueryResult, execute};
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
    execute(&plan, vec![input()]).expect("実行できる")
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
    execute(&plan, vec![input()])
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

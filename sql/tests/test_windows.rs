//! ウィンドウ関数の統合テスト。
//!
//! 順位、集計、lag / lead、first_value / last_value、既定のフレームを確かめる。

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind_catalog};
use ake_sql::executor::{QueryInput, QueryResult, execute_with_tables};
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
        ],
    }
}

fn input() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("a")),
                Value::Int32(10),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("a")),
                Value::Int32(20),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("b")),
                Value::Int32(30),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("b")),
                Value::Int32(40),
            ],
            vec![
                Value::Int64(5),
                Value::Varchar(String::from("a")),
                Value::Null,
            ],
            vec![
                Value::Int64(6),
                Value::Varchar(String::from("b")),
                Value::Int32(60),
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&[schema()], &statement).expect("束縛できる");
    execute_with_tables(
        &plan,
        QueryInput::single(String::from("events"), vec![input()]),
    )
    .expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind_catalog(&[schema()], &statement)
        .expect_err("束縛できない")
        .kind
}

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
    );
}

#[test]
fn row_number_rank_and_dense_rank() {
    // 順位関数は ORDER BY のピアを同じ順位にする
    let result = run(
        "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS rn, rank() OVER (ORDER BY kind) AS r, dense_rank() OVER (ORDER BY kind) AS d FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(3),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(4),
            Value::Int64(4),
            Value::Int64(1),
            Value::Int64(4),
        ],
    );
    assert_column(
        &result,
        3,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(2),
        ],
    );

    let result =
        run("SELECT id, row_number() OVER (ORDER BY id DESC) AS rn FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(6),
            Value::Int64(5),
            Value::Int64(4),
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(1),
        ],
    );

    // ORDER BY がない場合、すべての行がピアになる
    let result =
        run("SELECT id, rank() OVER () AS r, dense_rank() OVER () AS d FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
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
            Value::Int64(1),
            Value::Int64(1),
        ],
    );
}

#[test]
fn aggregate_windows_use_the_default_frame() {
    // ORDER BY ありの集計は現在行のピアまでを集計する
    let result = run(
        "SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS running FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(30),
            Value::Int128(30),
            Value::Int128(70),
            Value::Int128(30),
            Value::Int128(130),
        ],
    );

    let result =
        run("SELECT id, avg(value) OVER (ORDER BY id) AS running_avg FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(20.0),
            Value::Float64(25.0),
            Value::Float64(25.0),
            Value::Float64(32.0),
        ],
    );

    // ORDER BY のピアは同じ集計結果になる
    let result = run("SELECT id, sum(value) OVER (ORDER BY kind) AS total FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int128(30),
            Value::Int128(30),
            Value::Int128(160),
            Value::Int128(160),
            Value::Int128(30),
            Value::Int128(160),
        ],
    );

    // パーティション全体の count
    let result = run(
        "SELECT id, count(*) OVER (PARTITION BY kind) AS n, count(value) OVER (PARTITION BY kind) AS m FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(3),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(3),
        ],
    );
}

#[test]
fn lag_and_lead_use_offset_and_default() {
    // lag と lead はオフセットと既定値を使う
    let result = run("SELECT id, lag(id) OVER (ORDER BY id) AS prev FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Null,
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
        ],
    );

    let result =
        run("SELECT id, lead(id, 2, 0) OVER (ORDER BY id) AS next FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
            Value::Int64(6),
            Value::Int64(0),
            Value::Int64(0),
        ],
    );

    let result = run(
        "SELECT id, lag(value, 1, -1) OVER (PARTITION BY kind ORDER BY id) AS prev_value FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int32(-1),
            Value::Int32(10),
            Value::Int32(-1),
            Value::Int32(30),
            Value::Int32(20),
            Value::Int32(40),
        ],
    );
}

#[test]
fn first_value_and_last_value_follow_the_frame() {
    // ORDER BY ありの last_value は現在行のピアの最後になる
    let result = run(
        "SELECT id, first_value(id) OVER (PARTITION BY kind ORDER BY id) AS first, last_value(id) OVER (PARTITION BY kind ORDER BY id) AS last FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(1),
            Value::Int64(3),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );

    // ORDER BY なしの last_value はパーティションの最後になる
    let result =
        run("SELECT id, last_value(id) OVER (PARTITION BY kind) AS last FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(6),
            Value::Int64(6),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );

    // ORDER BY のピアでは、last_value はピアの最後の値になる
    let result = run(
        "SELECT id, first_value(id) OVER (ORDER BY kind) AS first, last_value(id) OVER (ORDER BY kind) AS last FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(6),
            Value::Int64(6),
            Value::Int64(5),
            Value::Int64(6),
        ],
    );
}

#[test]
fn windows_combine_with_expressions_and_clauses() {
    // ウィンドウ関数を式の中で使う
    let result =
        run("SELECT id, row_number() OVER (ORDER BY id) + 10 AS rn FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(11),
            Value::Int64(12),
            Value::Int64(13),
            Value::Int64(14),
            Value::Int64(15),
            Value::Int64(16),
        ],
    );

    // WHERE の後にウィンドウ関数を計算する
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id) AS running FROM events WHERE kind = 'a' ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[Value::Int128(10), Value::Int128(30), Value::Int128(30)],
    );

    // DISTINCT と LIMIT を組み合わせる
    let result = run(
        "SELECT DISTINCT kind, count(*) OVER (PARTITION BY kind) AS n FROM events ORDER BY kind",
    );
    assert_eq!(result.row_count, 2, "2 種類の kind");
    let result = run(
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events ORDER BY id LIMIT 2 OFFSET 1",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(3)]);

    // CTE の中でウィンドウ関数を使う
    let result = run(
        "WITH ranked AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events) SELECT id FROM ranked WHERE rn <= 2 ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
}

#[test]
fn rejects_unsupported_window_uses() {
    // GROUP BY とウィンドウ関数は併用できない
    assert_eq!(
        bind_error("SELECT kind, row_number() OVER (ORDER BY kind) FROM events GROUP BY kind"),
        BindErrorKind::Unsupported,
        "GROUP BY とウィンドウ関数"
    );
    assert_eq!(
        bind_error("SELECT sum(value) + row_number() OVER () FROM events"),
        BindErrorKind::Unsupported,
        "集計とウィンドウ関数"
    );
    // WHERE とウィンドウ関数の引数では使えない
    assert_eq!(
        bind_error("SELECT id FROM events WHERE row_number() OVER () = 1"),
        BindErrorKind::Unsupported,
        "WHERE のウィンドウ関数"
    );
    assert_eq!(
        bind_error("SELECT sum(row_number() OVER ()) OVER () FROM events"),
        BindErrorKind::Unsupported,
        "ウィンドウ関数の引数のウィンドウ関数"
    );
    // オフセットは非負の整数リテラルである必要がある
    assert_eq!(
        bind_error("SELECT lag(id, id) OVER (ORDER BY id) FROM events"),
        BindErrorKind::Type,
        "オフセットがリテラルでない"
    );
    assert_eq!(
        bind_error("SELECT lag(id, -1) OVER (ORDER BY id) FROM events"),
        BindErrorKind::Type,
        "オフセットが負"
    );
}

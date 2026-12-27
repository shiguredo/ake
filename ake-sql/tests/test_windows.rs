//! ウィンドウ関数の統合テスト。
//!
//! 順位、集計、lag / lead、first_value / last_value、既定のフレーム、QUALIFY を確かめる。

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
fn arg_max_and_arg_min_work_as_window_aggregates() {
    // パーティション全体の最大値と最小値を持つ行の arg を返す
    let result = run(
        "SELECT id, arg_max(id, value) OVER (PARTITION BY kind) AS max_id, arg_min(id, value) OVER (PARTITION BY kind) AS min_id FROM events ORDER BY id",
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::Int64,
        "arg_max の型は arg の型"
    );
    assert_eq!(
        result.columns[2].data_type,
        Type::Int64,
        "arg_min の型は arg の型"
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(6),
            Value::Int64(6),
            Value::Int64(2),
            Value::Int64(6),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(1),
            Value::Int64(3),
        ],
    );

    // ORDER BY ありの既定フレームでは現在行のピアまでを対象にする
    let result = run(
        "SELECT id, arg_max(id, value) OVER (PARTITION BY kind ORDER BY id) AS running FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(2),
            Value::Int64(6),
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
fn window_functions_work_with_group_by() {
    // GROUP BY の結果に対してウィンドウ関数を計算する
    let result = run(
        "SELECT kind, count(*) AS n, row_number() OVER (ORDER BY kind) AS rn FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(3), Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int64(1), Value::Int64(2)]);

    // ウィンドウ関数の引数に集計関数を書ける
    let result = run(
        "SELECT kind, count(*) AS n, sum(count(*)) OVER () AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(3), Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int128(6), Value::Int128(6)]);

    // グループのカラムでウィンドウを分割できる
    let result = run(
        "SELECT kind, count(*) AS n, sum(count(*)) OVER (PARTITION BY kind) AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 2, &[Value::Int128(3), Value::Int128(3)]);
}

#[test]
fn window_aggregate_arguments_can_contain_aggregate_modifiers() {
    // FILTER と DISTINCT の集計をウィンドウの引数に書ける
    let result = run(
        "SELECT kind, count(*) FILTER (WHERE value > 15) AS n, sum(count(*) FILTER (WHERE value > 15)) OVER () AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(1), Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int128(4), Value::Int128(4)]);

    let result = run(
        "SELECT kind, count(DISTINCT value) AS n, sum(count(DISTINCT value)) OVER () AS total FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int128(5), Value::Int128(5)]);
}

#[test]
fn window_function_can_use_an_aggregate_without_group_by() {
    // GROUP BY がなくても、ウィンドウ関数の引数の集計は 1 つのグループに集約される
    let result = run("SELECT row_number() OVER (ORDER BY sum(value)) AS rn FROM events");
    assert_column(&result, 0, &[Value::Int64(1)]);
}

#[test]
fn group_by_cannot_reference_a_window_function() {
    // ウィンドウ関数の別名や序数で GROUP BY はできない
    assert_eq!(
        bind_error("SELECT row_number() OVER () AS rn FROM events GROUP BY rn"),
        BindErrorKind::Unsupported,
        "ウィンドウ関数の別名で GROUP BY できない"
    );
    assert_eq!(
        bind_error("SELECT row_number() OVER () AS rn FROM events GROUP BY 1"),
        BindErrorKind::Unsupported,
        "ウィンドウ関数の序数で GROUP BY できない"
    );
}

#[test]
fn rows_frames_use_row_offsets() {
    // ROWS のフレームは行数で範囲を決める
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(30),
            Value::Int128(60),
            Value::Int128(90),
            Value::Int128(70),
            Value::Int128(100),
            Value::Int128(60),
        ],
    );

    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(30),
            Value::Int128(60),
            Value::Int128(100),
            Value::Int128(100),
            Value::Int128(160),
        ],
    );

    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(30),
            Value::Int128(50),
            Value::Int128(70),
            Value::Int128(40),
            Value::Int128(60),
        ],
    );

    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(30),
            Value::Int128(50),
            Value::Int128(70),
            Value::Int128(40),
            Value::Int128(60),
            Value::Int128(60),
        ],
    );

    // 一致する行がないフレームでは集計結果が NULL になる
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Null,
            Value::Int128(10),
            Value::Int128(30),
            Value::Int128(50),
            Value::Int128(70),
            Value::Int128(40),
        ],
    );

    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(70),
            Value::Int128(40),
            Value::Int128(60),
            Value::Int128(60),
            Value::Null,
            Value::Null,
        ],
    );

    // フレームが空の count は 0 になる
    let result = run(
        "SELECT id, count(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS n FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(0),
        ],
    );
}

#[test]
fn range_frames_use_value_offsets() {
    // RANGE のフレームは ORDER BY の値の範囲で決める
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY value RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(30),
            Value::Int128(50),
            Value::Int128(70),
            Value::Null,
            Value::Int128(60),
        ],
    );

    // 降順では PRECEDING が大きい値の側になる
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY value DESC RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(30),
            Value::Int128(50),
            Value::Int128(70),
            Value::Int128(40),
            Value::Null,
            Value::Int128(60),
        ],
    );

    // 前後の値を含める
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY value RANGE BETWEEN 15 PRECEDING AND 15 FOLLOWING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(30),
            Value::Int128(60),
            Value::Int128(90),
            Value::Int128(70),
            Value::Null,
            Value::Int128(60),
        ],
    );
}

#[test]
fn groups_frames_use_peer_groups() {
    // GROUPS のフレームはピアグループの数で決める
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY kind GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
    );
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

    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY kind GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(160),
            Value::Int128(160),
            Value::Int128(130),
            Value::Int128(130),
            Value::Int128(160),
            Value::Int128(130),
        ],
    );

    // 先頭グループより前のフレームは空になる
    let result = run(
        "SELECT id, sum(value) OVER (ORDER BY kind GROUPS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Null,
            Value::Null,
            Value::Int128(30),
            Value::Int128(30),
            Value::Null,
            Value::Int128(30),
        ],
    );
}

#[test]
fn first_value_and_last_value_follow_explicit_frames() {
    // first_value と last_value は明示したフレームの端の値になる
    let result = run(
        "SELECT id, first_value(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS f, last_value(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS l FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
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

    // 空のフレームでは NULL を返す
    let result = run(
        "SELECT id, first_value(id) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS f FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
            Value::Int64(6),
            Value::Null,
            Value::Null,
        ],
    );
}

#[test]
fn window_frames_work_with_group_by() {
    // 集計後の結果にフレームを適用する
    let result = run(
        "SELECT kind, count(*) AS n, sum(count(*)) OVER (ORDER BY kind ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS running FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(3), Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int128(3), Value::Int128(6)]);

    let result = run(
        "SELECT kind, count(*) AS n, sum(count(*)) OVER (ORDER BY kind ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS running FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 2, &[Value::Int128(6), Value::Int128(3)]);
}

#[test]
fn rejects_unsupported_range_frames() {
    // RANGE のオフセットは数値の ORDER BY 1 つに対してだけ使える
    assert_eq!(
        bind_error(
            "SELECT sum(value) OVER (ORDER BY kind RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM events"
        ),
        BindErrorKind::Type,
        "文字列の ORDER BY に対する RANGE のオフセット"
    );
    assert_eq!(
        bind_error(
            "SELECT sum(value) OVER (RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM events"
        ),
        BindErrorKind::Type,
        "ORDER BY のない RANGE のオフセット"
    );
    assert_eq!(
        bind_error(
            "SELECT sum(value) OVER (ORDER BY kind, value RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM events"
        ),
        BindErrorKind::Type,
        "複数の ORDER BY に対する RANGE のオフセット"
    );
}

#[test]
fn rejects_unsupported_window_uses() {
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

#[test]
fn qualify_filters_rows_with_window_function() {
    // QUALIFY に直接書いたウィンドウ関数で行を絞り込む
    let result = run(
        "SELECT id FROM events QUALIFY row_number() OVER (PARTITION BY kind ORDER BY id) = 1 ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
}

#[test]
fn qualify_references_select_window_alias() {
    // 選択リストに書いたウィンドウ関数の別名を QUALIFY から参照する
    let result = run(
        "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS r FROM events QUALIFY r + 1 <= 2 ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(3)]);
    assert_column(&result, 1, &[Value::Int64(1), Value::Int64(1)]);

    // 別名だけの条件でも参照できる
    let result = run(
        "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS r FROM events QUALIFY r = 2 ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(4)]);
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(2)]);
}

#[test]
fn qualify_combines_aggregate_having_and_window() {
    // 集計と HAVING の後に QUALIFY を適用する
    let result = run(
        "SELECT kind, count(*) AS n FROM events GROUP BY kind HAVING count(*) > 2 QUALIFY row_number() OVER (ORDER BY kind) = 1 ORDER BY kind",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 1, &[Value::Int64(3)]);

    // 集計関数の別名も QUALIFY で参照できる
    let result = run(
        "SELECT kind, count(*) AS n, row_number() OVER (ORDER BY kind) AS r FROM events GROUP BY kind QUALIFY n > 2 AND r = 1 ORDER BY kind",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 1, &[Value::Int64(3)]);
    assert_column(&result, 2, &[Value::Int64(1)]);

    // 集計関数を QUALIFY に直接書くこともできる
    let result = run(
        "SELECT kind, count(*) AS n FROM events GROUP BY kind QUALIFY count(*) > 2 AND row_number() OVER (ORDER BY kind) = 1 ORDER BY kind",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 1, &[Value::Int64(3)]);

    // GROUP BY のカラムの別名も QUALIFY で参照できる
    let result = run(
        "SELECT kind AS k, count(*) AS n FROM events GROUP BY kind QUALIFY k = 'a' AND row_number() OVER (ORDER BY kind) = 1 ORDER BY k",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 1, &[Value::Int64(3)]);
}

#[test]
fn qualify_runs_before_order_by_and_limit() {
    // QUALIFY は ORDER BY と LIMIT より前に評価する
    let result = run(
        "SELECT id FROM events QUALIFY row_number() OVER (ORDER BY id) <= 3 ORDER BY id DESC LIMIT 1",
    );
    assert_column(&result, 0, &[Value::Int64(3)]);
}

#[test]
fn qualify_column_takes_precedence_over_alias() {
    // QUALIFY では同名の選択リストの別名よりテーブルカラムを優先する
    let result = run(
        "SELECT value AS id, row_number() OVER (ORDER BY value) AS r FROM events QUALIFY id = 2",
    );
    assert_eq!(result.row_count, 1, "カラム id が 2 の行だけが残る");
    assert_column(&result, 0, &[Value::Int32(20)]);
    assert_column(&result, 1, &[Value::Int64(2)]);
}

#[test]
fn qualify_requires_boolean_predicate() {
    // QUALIFY の条件は真偽値でなければならない
    assert_eq!(
        bind_error("SELECT id FROM events QUALIFY row_number() OVER ()"),
        BindErrorKind::Type,
        "QUALIFY の条件が整数"
    );
}

#[test]
fn qualify_requires_a_window_function() {
    // 選択リストにも QUALIFY にもウィンドウ関数がない場合は拒否する
    assert_eq!(
        bind_error("SELECT id FROM events QUALIFY id = 1"),
        BindErrorKind::Unsupported,
        "ウィンドウ関数のない QUALIFY"
    );
    assert_eq!(
        bind_error("SELECT count(*) FROM events QUALIFY count(*) > 1"),
        BindErrorKind::Unsupported,
        "集計関数だけの QUALIFY"
    );
}

#[test]
fn qualify_rejects_ambiguous_alias() {
    // 同じ名前の別名が複数ある場合は曖昧として拒否する
    assert_eq!(
        bind_error("SELECT id AS x, kind AS x FROM events QUALIFY x = 'a'"),
        BindErrorKind::AmbiguousAlias,
        "QUALIFY の曖昧な別名"
    );
}

#[test]
fn qualify_alias_keeps_context_restrictions() {
    // 集計の引数の中ではウィンドウ関数の別名を使えない
    assert_eq!(
        bind_error("SELECT row_number() OVER () AS r FROM events QUALIFY sum(r) > 1"),
        BindErrorKind::Unsupported,
        "集計の引数の中のウィンドウ関数の別名"
    );
    // 集計の引数の中では集計の別名を使えない
    assert_eq!(
        bind_error("SELECT count(*) AS n FROM events QUALIFY sum(n) > 1"),
        BindErrorKind::Aggregate,
        "集計の引数の中の集計の別名"
    );
}

#[test]
fn qualify_rejects_correlated_subquery_in_grouped_expression() {
    // 集計後の式に相関サブクエリは書けない
    assert_eq!(
        bind_error(
            "SELECT kind, count(*) AS n FROM events GROUP BY kind QUALIFY EXISTS (SELECT 1 FROM events AS e2 WHERE e2.kind = events.kind)"
        ),
        BindErrorKind::Unsupported,
        "QUALIFY の相関サブクエリ"
    );
}

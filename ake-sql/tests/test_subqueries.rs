//! サブクエリの統合テスト。
//!
//! 派生テーブル、スカラーサブクエリ、IN、EXISTS、入れ子を確かめる。

#[path = "helpers/batch.rs"]
mod batch;

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind, bind_catalog};
use ake_sql::exec_error::ExecErrorKind;
use ake_sql::executor::QueryResult;
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn events_schema() -> TableSchema {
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
        ],
    }
}

fn labels_schema() -> TableSchema {
    TableSchema {
        name: String::from("labels"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
        ],
    }
}

fn numbers_schema() -> TableSchema {
    TableSchema {
        name: String::from("numbers"),
        columns: vec![ColumnDef {
            name: String::from("n"),
            data_type: Type::Int32,
            nullable: true,
        }],
    }
}

fn events_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int64(1), Value::Varchar(String::from("a"))],
            vec![Value::Int64(2), Value::Varchar(String::from("b"))],
            vec![Value::Int64(3), Value::Varchar(String::from("c"))],
            vec![Value::Int64(4), Value::Varchar(String::from("d"))],
        ],
        &[Type::Int64, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn labels_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int64(2), Value::Varchar(String::from("two"))],
            vec![Value::Int64(3), Value::Varchar(String::from("three"))],
            vec![Value::Int64(5), Value::Varchar(String::from("five"))],
            vec![Value::Int64(2), Value::Varchar(String::from("deux"))],
        ],
        &[Type::Int64, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn numbers_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int32(2)],
            vec![Value::Int32(3)],
            vec![Value::Null],
        ],
        &[Type::Int32],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let catalog = [events_schema(), labels_schema(), numbers_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), vec![events_batch()]);
    tables.insert(String::from("labels"), vec![labels_batch()]);
    tables.insert(String::from("numbers"), vec![numbers_batch()]);
    batch::execute(&plan, tables, sql).expect("実行できる")
}

fn run_single(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&events_schema(), &statement).expect("束縛できる");
    batch::execute(
        &plan,
        BTreeMap::from([(String::from("events"), vec![events_batch()])]),
        sql,
    )
    .expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let catalog = [events_schema(), labels_schema(), numbers_schema()];
    let statement = parse(sql).expect("解析できる");
    bind_catalog(&catalog, &statement)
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
fn derived_table_projects_and_renames() {
    // 派生テーブルのカラムを外側から参照する
    let result = run(
        "SELECT t.id, t.label FROM (SELECT id, label FROM labels WHERE id > 2) AS t ORDER BY t.id",
    );
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(5)]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("three")),
            Value::Varchar(String::from("five")),
        ],
    );

    // 派生テーブルの中に集合演算を書ける
    let result =
        run("SELECT count(*) AS n FROM (SELECT id FROM events UNION SELECT id FROM labels) AS t");
    assert_column(&result, 0, &[Value::Int64(5)]);
}

#[test]
fn scalar_subquery_returns_value_or_null() {
    // スカラーサブクエリの値を選択リストと WHERE で使う
    let result =
        run("SELECT id, (SELECT max(id) FROM labels) AS max_label FROM events ORDER BY id");
    assert_column(
        &result,
        1,
        &[
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
        ],
    );

    let result =
        run("SELECT (SELECT id FROM labels WHERE id = 100) AS missing FROM events LIMIT 1");
    assert_column(&result, 0, &[Value::Null]);

    let result = run("SELECT id FROM events WHERE id = (SELECT min(id) FROM labels)");
    assert_column(&result, 0, &[Value::Int64(2)]);
}

#[test]
fn scalar_subquery_rejects_multiple_rows_and_columns() {
    // スカラーサブクエリが複数行を返すと実行時エラーになる
    let sql = "SELECT (SELECT id FROM labels) AS x FROM events";
    let statement = parse(sql).expect("解析できる");
    let catalog = [events_schema(), labels_schema(), numbers_schema()];
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), vec![events_batch()]);
    tables.insert(String::from("labels"), vec![labels_batch()]);
    tables.insert(String::from("numbers"), vec![numbers_batch()]);
    let error = batch::execute(&plan, tables, sql).expect_err("実行できない");
    assert_eq!(
        error.kind,
        ExecErrorKind::Cardinality,
        "複数行のスカラーサブクエリ"
    );

    // スカラーサブクエリの列数が 1 でない場合は束縛エラーになる
    assert_eq!(
        bind_error("SELECT (SELECT id, label FROM labels) AS x FROM events"),
        BindErrorKind::Type,
        "複数列のスカラーサブクエリ"
    );
    assert_eq!(
        bind_error("SELECT id FROM events WHERE id IN (SELECT id, label FROM labels)"),
        BindErrorKind::Type,
        "複数列の IN サブクエリ"
    );
}

#[test]
fn in_subquery_matches_and_handles_null() {
    // IN と NOT IN は NULL の三値論理に従う
    let result = run("SELECT id FROM events WHERE id IN (SELECT id FROM labels) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    let result = run("SELECT id FROM events WHERE id NOT IN (SELECT id FROM labels) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(4)]);

    // numbers には NULL が含まれるため、一致しない行は NULL になる
    let result = run("SELECT id FROM events WHERE id IN (SELECT n FROM numbers) ORDER BY id");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
    let result = run("SELECT id FROM events WHERE id NOT IN (SELECT n FROM numbers) ORDER BY id");
    assert_eq!(result.row_count, 0, "NULL を含む NOT IN は行を返さない");

    // 空のサブクエリでは IN は偽、NOT IN は真になる
    let result =
        run("SELECT id FROM events WHERE id IN (SELECT id FROM labels WHERE id = 100) ORDER BY id");
    assert_eq!(result.row_count, 0, "空の IN サブクエリ");
    let result = run(
        "SELECT id FROM events WHERE id NOT IN (SELECT id FROM labels WHERE id = 100) ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn exists_and_not_exists() {
    // EXISTS はサブクエリの行の有無だけを見る
    let result =
        run("SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE id = 2) ORDER BY id");
    assert_eq!(result.row_count, 4, "一致する行がある");
    let result =
        run("SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE id = 100) ORDER BY id");
    assert_eq!(result.row_count, 0, "一致する行がない");
    let result = run(
        "SELECT id FROM events WHERE NOT EXISTS (SELECT 1 FROM labels WHERE id = 100) ORDER BY id",
    );
    assert_eq!(result.row_count, 4, "NOT EXISTS が真になる");
}

#[test]
fn subqueries_nest_and_combine_with_joins_and_set_operations() {
    // 入れ子の IN サブクエリ
    let result = run(
        "SELECT id FROM events WHERE id IN (SELECT id FROM labels WHERE id IN (SELECT n FROM numbers)) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    // JOIN の派生テーブル
    let result = run(
        "SELECT events.id FROM events JOIN (SELECT id FROM labels) AS t ON events.id = t.id ORDER BY events.id",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(2), Value::Int64(2), Value::Int64(3)],
    );

    // 集合演算の中のサブクエリ
    let result = run(
        "SELECT id FROM events WHERE id IN (SELECT id FROM labels) UNION SELECT id FROM events WHERE id > 3 ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(2), Value::Int64(3), Value::Int64(4)],
    );
}

#[test]
fn same_table_subquery_uses_execute_single_table() {
    // 同じテーブルを外側とサブクエリで読む
    let result = run_single(
        "SELECT id FROM events WHERE id IN (SELECT id FROM events WHERE id > 2) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(4)]);
}

#[test]
fn correlated_exists_and_scalar_subqueries() {
    // 外側のカラムを参照する EXISTS
    let result = run(
        "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    let result = run(
        "SELECT id FROM events WHERE NOT EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(4)]);

    // 外側のカラムを参照するスカラーサブクエリは行ごとに評価する
    let result = run(
        "SELECT id, (SELECT count(*) FROM labels WHERE labels.id = events.id) AS n FROM events ORDER BY id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(0),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(0),
        ],
    );

    // 外側のテーブルの別名を参照できる
    let result = run(
        "SELECT e.id FROM events AS e WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = e.id) ORDER BY e.id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    // 内側にないカラムは外側から解決する
    let result = run(
        "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM numbers WHERE numbers.n = id) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
}

#[test]
fn correlated_in_subqueries() {
    // 相関 IN は外側の行ごとに値の集合を作る
    let result = run(
        "SELECT id FROM events WHERE id IN (SELECT labels.id FROM labels WHERE labels.id = events.id) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    let result = run(
        "SELECT id FROM events WHERE id NOT IN (SELECT labels.id FROM labels WHERE labels.id = events.id) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(4)]);

    // NULL を含む相関 NOT IN は行を返さない
    let result = run(
        "SELECT id FROM events WHERE id NOT IN (SELECT n FROM numbers WHERE n = events.id OR n IS NULL) ORDER BY id",
    );
    assert_eq!(result.row_count, 0, "NULL を含む相関 NOT IN");
}

#[test]
fn correlated_subqueries_work_with_aggregates() {
    // WHERE の相関サブクエリは集計の前に行を絞る
    let result = run(
        "SELECT kind, count(*) AS n FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) GROUP BY kind ORDER BY kind",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("b")),
            Value::Varchar(String::from("c")),
        ],
    );
    assert_column(&result, 1, &[Value::Int64(1), Value::Int64(1)]);

    // 集計の引数の中の相関サブクエリは行ごとに評価する
    let result = run(
        "SELECT sum((SELECT count(*) FROM labels WHERE labels.id = events.id)) AS total FROM events",
    );
    assert_column(&result, 0, &[Value::Int128(3)]);
}

#[test]
fn nested_correlated_subqueries() {
    // 入れ子のサブクエリから外側の 2 段上のカラムを参照する
    let result = run(
        "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id AND EXISTS (SELECT 1 FROM numbers WHERE numbers.n = labels.id AND numbers.n = events.id)) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
}

#[test]
fn correlated_subqueries_work_in_join_and_order_by() {
    // JOIN の ON に相関サブクエリを書ける
    let result = run(
        "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id AND EXISTS (SELECT 1 FROM numbers WHERE numbers.n = events.id) ORDER BY events.id, labels.label",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(2), Value::Int64(2), Value::Int64(3)],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("deux")),
            Value::Varchar(String::from("two")),
            Value::Varchar(String::from("three")),
        ],
    );

    // ORDER BY に相関サブクエリを書ける
    let result = run(
        "SELECT id FROM events ORDER BY (SELECT count(*) FROM labels WHERE labels.id = events.id), id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(4),
            Value::Int64(3),
            Value::Int64(2),
        ],
    );
}

#[test]
fn correlated_subquery_can_read_the_same_table_as_the_outer_query() {
    // 外側とサブクエリが同じテーブルを読む場合も、テーブルを読み直せる
    let result = run(
        "SELECT labels.id FROM labels WHERE EXISTS (SELECT 1 FROM labels AS l2 WHERE l2.id = labels.id) ORDER BY labels.id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(5),
        ],
    );
}

#[test]
fn derived_tables_cannot_see_the_outer_query() {
    // 派生テーブルは外側のテーブルを参照できない
    assert_eq!(
        bind_error(
            "SELECT id FROM events, (SELECT 1 FROM labels WHERE labels.id = events.id) AS t"
        ),
        BindErrorKind::UnknownTable,
        "派生テーブルから外側のテーブルを参照する"
    );
}

#[test]
fn correlated_subqueries_reject_unsupported_grouped_expressions() {
    // 集計後の式に相関サブクエリは書けない
    assert_eq!(
        bind_error(
            "SELECT count(*), (SELECT max(id) FROM labels WHERE labels.id = events.id) FROM events"
        ),
        BindErrorKind::Unsupported,
        "集計後の式の相関サブクエリ"
    );
    assert_eq!(
        bind_error(
            "SELECT id FROM events GROUP BY id HAVING EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id)"
        ),
        BindErrorKind::Unsupported,
        "HAVING の相関サブクエリ"
    );
}

//! CTE の統合テスト。
//!
//! WITH 句の参照、先行 CTE、複数回利用、サブクエリとの組み合わせを確かめる。

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind_catalog};
use ake_sql::executor::{QueryInput, QueryResult, execute_with_tables};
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

fn run(sql: &str) -> QueryResult {
    let catalog = [events_schema(), labels_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), vec![events_batch()]);
    tables.insert(String::from("labels"), vec![labels_batch()]);
    execute_with_tables(&plan, QueryInput::new(tables)).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let catalog = [events_schema(), labels_schema()];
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
fn cte_binds_and_uses_column_aliases() {
    // CTE を参照してカラムを選ぶ
    let result = run(
        "WITH recent AS (SELECT id, kind FROM events WHERE id > 2) SELECT id, kind FROM recent ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(4)]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("c")),
            Value::Varchar(String::from("d")),
        ],
    );

    // CTE のカラム別名を使う
    let result = run(
        "WITH recent(x) AS (SELECT id FROM events WHERE id > 2) SELECT x FROM recent ORDER BY x",
    );
    assert_eq!(result.columns[0].name, "x", "CTE のカラム別名");
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(4)]);
}

#[test]
fn cte_references_previous_cte() {
    // 後ろの CTE は前の CTE を参照できる
    let result = run(
        "WITH a AS (SELECT id FROM events WHERE id > 1), b AS (SELECT id FROM a WHERE id < 4) SELECT id FROM b ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);
}

#[test]
fn cte_can_be_used_multiple_times() {
    // 同じ CTE を自己結合で 2 回参照する
    let result = run(
        "WITH e AS (SELECT id FROM events) SELECT a.id, b.id FROM e AS a JOIN e AS b ON a.id = b.id ORDER BY a.id",
    );
    assert_eq!(result.row_count, 4, "4 行が結合する");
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
fn cte_is_visible_in_subqueries_and_set_operations() {
    // サブクエリから CTE を参照する
    let result = run(
        "WITH ids AS (SELECT id FROM labels) SELECT id FROM events WHERE id IN (SELECT id FROM ids) ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3)]);

    // 集合演算の両側から CTE を参照する
    let result = run(
        "WITH ids AS (SELECT id FROM labels) SELECT id FROM events UNION SELECT id FROM ids ORDER BY id",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(5),
        ],
    );
}

#[test]
fn cte_shadows_catalog_table() {
    // CTE はカタログのテーブルより優先する
    let result = run(
        "WITH labels AS (SELECT id FROM events WHERE id < 3) SELECT id FROM labels ORDER BY id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
}

#[test]
fn cte_with_order_and_limit_can_be_joined() {
    // CTE の ORDER BY と LIMIT の結果を結合する
    let result = run(
        "WITH l AS (SELECT id FROM labels ORDER BY id LIMIT 2) SELECT events.id FROM events JOIN l ON events.id = l.id ORDER BY events.id",
    );
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(2)]);
}

#[test]
fn unused_cte_is_allowed() {
    // 使わない CTE があっても本体は実行できる
    let result = run("WITH unused AS (SELECT id FROM labels) SELECT id FROM events WHERE id = 1");
    assert_column(&result, 0, &[Value::Int64(1)]);
}

#[test]
fn rejects_invalid_ctes() {
    // CTE の列数、テーブル名、前方参照の誤りを拒否する
    assert_eq!(
        bind_error("WITH a(x, y) AS (SELECT id FROM events) SELECT x FROM a"),
        BindErrorKind::Type,
        "CTE の列数の不一致"
    );
    assert_eq!(
        bind_error("WITH a AS (SELECT id FROM missing) SELECT id FROM a"),
        BindErrorKind::UnknownTable,
        "CTE の未知のテーブル"
    );
    assert_eq!(
        bind_error("WITH a AS (SELECT id FROM b), b AS (SELECT id FROM events) SELECT id FROM a"),
        BindErrorKind::UnknownTable,
        "CTE の前方参照"
    );
}

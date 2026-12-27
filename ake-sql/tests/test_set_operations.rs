//! 集合演算の統合テスト。
//!
//! UNION、INTERSECT、EXCEPT と ALL、型の統一、NULL の扱い、優先順位を確かめる。

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind_catalog};
use ake_sql::executor::{QueryInput, QueryResult, execute_with_tables};
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn left_schema() -> TableSchema {
    TableSchema {
        name: String::from("left_table"),
        columns: vec![
            ColumnDef {
                name: String::from("n"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
        ],
    }
}

fn right_schema() -> TableSchema {
    TableSchema {
        name: String::from("right_table"),
        columns: vec![
            ColumnDef {
                name: String::from("n"),
                data_type: Type::Int64,
                nullable: true,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
        ],
    }
}

fn left_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int32(1), Value::Varchar(String::from("a"))],
            vec![Value::Int32(2), Value::Varchar(String::from("b"))],
            vec![Value::Int32(2), Value::Varchar(String::from("b"))],
            vec![Value::Int32(3), Value::Varchar(String::from("c"))],
            vec![Value::Int32(1), Value::Varchar(String::from("a"))],
            vec![Value::Null, Value::Varchar(String::from("n"))],
        ],
        &[Type::Int32, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn right_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int64(2), Value::Varchar(String::from("b"))],
            vec![Value::Int64(3), Value::Varchar(String::from("c"))],
            vec![Value::Int64(4), Value::Varchar(String::from("d"))],
            vec![Value::Int64(2), Value::Varchar(String::from("b"))],
            vec![Value::Null, Value::Varchar(String::from("n"))],
        ],
        &[Type::Int64, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let catalog = [left_schema(), right_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("left_table"), vec![left_batch()]);
    tables.insert(String::from("right_table"), vec![right_batch()]);
    execute_with_tables(&plan, QueryInput::new(tables)).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let catalog = [left_schema(), right_schema()];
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
fn union_removes_duplicates_and_all_keeps_them() {
    // UNION は重複を除き、UNION ALL は重複を残す
    let result = run("SELECT n FROM left_table UNION SELECT n FROM right_table ORDER BY n");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );
    assert_eq!(result.columns[0].data_type, Type::Int64, "共通型は Int64");
    assert_eq!(result.columns[0].name, "n", "左側のカラム名を使う");

    let result = run("SELECT n FROM left_table UNION ALL SELECT n FROM right_table ORDER BY n");
    assert_eq!(result.row_count, 11, "重複を残す");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
            Value::Null,
        ],
    );
}

#[test]
fn intersect_and_except_respect_all() {
    // INTERSECT と EXCEPT は重複の個数も扱う
    let result = run("SELECT n FROM left_table INTERSECT SELECT n FROM right_table ORDER BY n");
    assert_column(&result, 0, &[Value::Int64(2), Value::Int64(3), Value::Null]);

    let result = run("SELECT n FROM left_table INTERSECT ALL SELECT n FROM right_table ORDER BY n");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(3),
            Value::Null,
        ],
    );

    let result = run("SELECT n FROM left_table EXCEPT SELECT n FROM right_table ORDER BY n");
    assert_column(&result, 0, &[Value::Int64(1)]);

    let result = run("SELECT n FROM left_table EXCEPT ALL SELECT n FROM right_table ORDER BY n");
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(1)]);
}

#[test]
fn intersect_has_higher_precedence_than_union() {
    // INTERSECT は UNION より先に適用する
    let result = run(
        "SELECT n FROM left_table UNION SELECT n FROM right_table INTERSECT SELECT n FROM right_table ORDER BY n",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );

    // UNION と EXCEPT は左から順に適用する
    let result = run(
        "SELECT n FROM left_table UNION SELECT n FROM right_table EXCEPT SELECT n FROM right_table ORDER BY n",
    );
    assert_column(&result, 0, &[Value::Int64(1)]);
}

#[test]
fn set_operation_uses_left_name_and_order_by_name_or_ordinal() {
    // 集合演算の出力名は左側から取り、ORDER BY は名前と序数を受け付ける
    let result =
        run("SELECT n AS value FROM left_table UNION SELECT n FROM right_table ORDER BY value");
    assert_eq!(result.columns[0].name, "value", "左側の別名を使う");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );

    let result = run(
        "SELECT n FROM left_table WHERE n IS NOT NULL UNION SELECT n FROM right_table WHERE n IS NOT NULL ORDER BY 1 DESC LIMIT 2 OFFSET 1",
    );
    assert_column(&result, 0, &[Value::Int64(3), Value::Int64(2)]);
}

#[test]
fn set_operations_can_combine_with_joins() {
    // JOIN と集合演算を組み合わせる
    let result = run(
        "SELECT left_table.n FROM left_table JOIN right_table ON left_table.n = right_table.n UNION SELECT n FROM right_table ORDER BY n",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );
}

#[test]
fn distinct_on_can_be_used_in_set_operation_operands() {
    // DISTINCT ON の隠したカラムは集合演算の出力に含めない
    let result = run(
        "SELECT DISTINCT ON (n) n, label FROM left_table UNION SELECT n, label FROM right_table ORDER BY n",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("b")),
            Value::Varchar(String::from("c")),
            Value::Varchar(String::from("d")),
            Value::Varchar(String::from("n")),
        ],
    );

    // 右側のオペランドでも隠したカラムを出力に含めない
    let result =
        run("SELECT n FROM left_table UNION SELECT DISTINCT ON (n) n FROM right_table ORDER BY n");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
            Value::Null,
        ],
    );
}

#[test]
fn rejects_mismatched_set_operations() {
    // 列数、型、ORDER BY が合わない集合演算を拒否する
    assert_eq!(
        bind_error("SELECT n FROM left_table UNION SELECT n, label FROM right_table"),
        BindErrorKind::Type,
        "列数の不一致"
    );
    assert_eq!(
        bind_error("SELECT n FROM left_table UNION SELECT label FROM right_table"),
        BindErrorKind::Type,
        "共通型がない"
    );
    assert_eq!(
        bind_error("SELECT n FROM left_table UNION SELECT n FROM right_table ORDER BY label"),
        BindErrorKind::UnknownColumn,
        "ORDER BY の未知カラム"
    );
    assert_eq!(
        bind_error("SELECT n FROM left_table UNION SELECT n FROM right_table ORDER BY n + 1"),
        BindErrorKind::Unsupported,
        "ORDER BY の式"
    );
}

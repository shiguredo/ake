//! JOIN の統合テスト。
//!
//! 複数テーブルのスキーマ、名前解決、結合の実行、自己結合を確かめる。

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
            vec![Value::Int64(1), Value::Varchar(String::from("audio"))],
            vec![Value::Int64(2), Value::Varchar(String::from("audio"))],
            vec![Value::Int64(3), Value::Varchar(String::from("video"))],
            vec![Value::Int64(4), Value::Varchar(String::from("video"))],
        ],
        &[Type::Int64, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn labels_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int64(1), Value::Varchar(String::from("one"))],
            vec![Value::Int64(2), Value::Varchar(String::from("two"))],
            vec![Value::Int64(5), Value::Varchar(String::from("five"))],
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
fn inner_join_uses_qualified_columns() {
    // INNER JOIN で修飾したカラムを解決する
    let result = run(
        "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id ORDER BY events.id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("one")),
            Value::Varchar(String::from("two")),
        ],
    );
}

#[test]
fn left_right_and_full_joins_fill_nulls() {
    // LEFT、RIGHT、FULL JOIN で一致しない行を NULL で埋める
    let result = run(
        "SELECT events.id, labels.label FROM events LEFT JOIN labels ON events.id = labels.id ORDER BY events.id",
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
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("one")),
            Value::Varchar(String::from("two")),
            Value::Null,
            Value::Null,
        ],
    );

    let result = run(
        "SELECT events.id, labels.label FROM events RIGHT JOIN labels ON events.id = labels.id ORDER BY labels.id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2), Value::Null]);
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("one")),
            Value::Varchar(String::from("two")),
            Value::Varchar(String::from("five")),
        ],
    );

    let result = run(
        "SELECT events.id, labels.label FROM events FULL JOIN labels ON events.id = labels.id ORDER BY events.id NULLS LAST, labels.id",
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
            Value::Varchar(String::from("one")),
            Value::Varchar(String::from("two")),
            Value::Null,
            Value::Null,
            Value::Varchar(String::from("five")),
        ],
    );
}

#[test]
fn left_smaller_outer_joins_fill_nulls() {
    // 左側が小さい場合も、左側を build 側にして外側結合の NULL を埋める
    let result = run(
        "SELECT labels.id, events.id FROM labels LEFT JOIN events ON labels.id = events.id ORDER BY labels.id",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(2), Value::Int64(5)],
    );
    assert_column(&result, 1, &[Value::Int64(1), Value::Int64(2), Value::Null]);

    let result = run(
        "SELECT labels.id, events.id FROM labels RIGHT JOIN events ON labels.id = events.id ORDER BY events.id",
    );
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(2), Value::Null, Value::Null],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );

    let result = run(
        "SELECT labels.id, events.id FROM labels FULL JOIN events ON labels.id = events.id ORDER BY labels.id NULLS LAST, events.id",
    );
    assert_eq!(result.row_count, 5, "5 行になる");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(5),
            Value::Null,
            Value::Null,
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Null,
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn cross_join_and_comma_join_produce_all_pairs() {
    // CROSS JOIN とカンマ結合はすべての組を作る
    let result = run("SELECT count(*) FROM events CROSS JOIN labels");
    assert_column(&result, 0, &[Value::Int64(12)]);
    let result = run("SELECT count(*) FROM events, labels");
    assert_column(&result, 0, &[Value::Int64(12)]);
}

#[test]
fn self_join_reuses_the_same_table_input() {
    // 自己結合は同じテーブルの入力を 2 回スキャンする
    let result =
        run("SELECT a.id, b.id FROM events AS a JOIN events AS b ON a.id = b.id ORDER BY a.id");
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
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
}

#[test]
fn non_equi_join_uses_nested_loop() {
    // 等値でない条件は入れ子ループで結合する
    let result = run(
        "SELECT events.id, labels.id FROM events JOIN labels ON events.id < labels.id ORDER BY events.id, labels.id",
    );
    assert_eq!(result.row_count, 5, "5 組が一致する");
    assert_column(
        &result,
        0,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(4),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(2),
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(5),
        ],
    );
}

#[test]
fn wildcards_expand_all_tables_and_qualified_tables() {
    // * はすべてのテーブル、table.* は指定したテーブルだけを展開する
    let result =
        run("SELECT * FROM events JOIN labels ON events.id = labels.id ORDER BY events.id");
    assert_eq!(result.columns.len(), 4, "両方のテーブルのカラム");
    let result =
        run("SELECT events.* FROM events JOIN labels ON events.id = labels.id ORDER BY events.id");
    assert_eq!(result.columns.len(), 2, "events のカラムだけ");
}

#[test]
fn unqualified_duplicate_column_is_ambiguous() {
    // 複数のテーブルに同じ名前のカラムがある場合は曖昧になる
    assert_eq!(
        bind_error("SELECT id FROM events JOIN labels ON events.id = labels.id"),
        BindErrorKind::AmbiguousColumn,
        "修飾のない id"
    );
    assert_eq!(
        bind_error("SELECT events.id FROM events JOIN missing ON events.id = missing.id"),
        BindErrorKind::UnknownTable,
        "存在しないテーブル"
    );
}

#[test]
fn rejects_unsupported_join_forms() {
    // USING と NATURAL JOIN は v1 では未対応
    assert_eq!(
        bind_error("SELECT events.id FROM events JOIN labels USING (id)"),
        BindErrorKind::Unsupported,
        "USING"
    );
    assert_eq!(
        bind_error("SELECT events.id FROM events NATURAL JOIN labels"),
        BindErrorKind::Unsupported,
        "NATURAL JOIN"
    );
}

//! LIST 型、JSON 配列のキャスト、UNNEST の統合テスト。

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::executor::{QueryResult, execute};
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::{ListElement, Type};
use ake_sql::value::Value;

fn schema() -> TableSchema {
    TableSchema {
        name: String::from("docs"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("payload"),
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
                Value::Varchar(String::from(
                    r#"{"tags":["a","b"],"nums":[1,2],"objs":[{"x":1},{"x":2}]}"#,
                )),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from(r#"{"tags":[]}"#)),
            ],
            vec![Value::Int64(3), Value::Varchar(String::from(r#"{}"#))],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from(r#"{"tags":["c"]}"#)),
            ],
        ],
        &[Type::Int64, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    execute(&plan, vec![input()]).expect("実行できる")
}

fn bind_error_kind(sql: &str) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind(&schema(), &statement).expect_err("束縛できない").kind
}

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
    );
}

#[test]
fn list_literals_have_element_types() {
    // 配列リテラルと LIST_VALUE は要素型を持つリストになる
    let result = run("SELECT [1, 2, 3], list_value('a', 'b') FROM docs LIMIT 1");
    assert_eq!(
        result.columns[0].data_type,
        Type::List(ListElement::Int32),
        "整数の配列リテラル"
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::List(ListElement::Varchar),
        "文字列の LIST_VALUE"
    );
    assert_column(
        &result,
        0,
        &[Value::List {
            element_type: ListElement::Int32,
            values: vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)],
        }],
    );
    assert_column(
        &result,
        1,
        &[Value::List {
            element_type: ListElement::Varchar,
            values: vec![
                Value::Varchar(String::from("a")),
                Value::Varchar(String::from("b")),
            ],
        }],
    );
    // 空の配列と NULL とのキャスト
    let result = run("SELECT CAST([] AS VARCHAR[]), CAST([1, 2] AS BIGINT[]) FROM docs LIMIT 1");
    assert_eq!(
        result.columns[0].data_type,
        Type::List(ListElement::Varchar),
        "空の配列のキャスト先の型"
    );
    assert_column(
        &result,
        0,
        &[Value::List {
            element_type: ListElement::Varchar,
            values: Vec::new(),
        }],
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::List(ListElement::Int64),
        "整数の配列のキャスト先の型"
    );
    assert_column(
        &result,
        1,
        &[Value::List {
            element_type: ListElement::Int64,
            values: vec![Value::Int64(1), Value::Int64(2)],
        }],
    );
}

#[test]
fn json_arrays_unfold_into_rows() {
    // JSON の配列を LIST へキャストして UNNEST し、行へ展開する
    let result = run("SELECT d.id, u.tag, u.pos \
         FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) WITH ORDINALITY AS u(tag, pos) \
         ORDER BY d.id, u.pos");
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(1), Value::Int64(4)],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("b")),
            Value::Varchar(String::from("c")),
        ],
    );
    assert_column(
        &result,
        2,
        &[Value::Int64(1), Value::Int64(2), Value::Int64(1)],
    );

    // 数値の配列は要素型に合わせて取り出せる
    let result = run("SELECT u.num FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.nums') AS BIGINT[])) AS u(num) \
         WHERE d.id = 1 ORDER BY u.num");
    assert_eq!(
        result.columns[0].data_type,
        Type::Int64,
        "UNNEST の要素カラムの型"
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);

    // オブジェクトの配列は JSON のテキストとして取り出し、抽出関数へ渡せる
    let result = run("SELECT json_extract_string(u.obj, '$.x') AS x \
         FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.objs') AS VARCHAR[])) AS u(obj) \
         WHERE d.id = 1 ORDER BY x");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("1")),
            Value::Varchar(String::from("2")),
        ],
    );
}

#[test]
fn unnest_skips_empty_and_null_lists() {
    // 空のリストと NULL のリストは 0 行を生む
    let result = run("SELECT d.id, u.tag FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) AS u(tag) \
         ORDER BY d.id");
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(1), Value::Int64(4)],
    );
    // WITH ORDINALITY を付けない場合のカラム名と、キャストした NULL の扱い
    let result = run("SELECT unnest FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) \
         WHERE d.id = 3");
    assert_eq!(result.row_count, 0, "NULL のリストは 0 行");

    // 複数の UNNEST は直積になる
    let result = run("SELECT u.tag, v.num FROM docs AS d, \
           UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) AS u(tag), \
           UNNEST(CAST(json_extract_string(d.payload, '$.nums') AS BIGINT[])) AS v(num) \
         WHERE d.id = 1 ORDER BY u.tag, v.num");
    assert_eq!(result.row_count, 4, "2 要素と 2 要素の直積");
    assert_column(
        &result,
        0,
        &[
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("b")),
            Value::Varchar(String::from("b")),
        ],
    );
}

#[test]
fn list_casts_and_unnest_report_errors() {
    // 不正な JSON と、リストでない式の UNNEST を拒否する
    let statement =
        parse("SELECT CAST('[bad' AS VARCHAR[]) FROM docs LIMIT 1").expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    assert_eq!(
        execute(&plan, vec![input()])
            .expect_err("実行できない")
            .kind,
        ake_sql::exec_error::ExecErrorKind::InvalidInput,
        "壊れた JSON は実行時エラー"
    );
    for source in [
        "SELECT d.id FROM docs AS d, UNNEST(d.id) AS u(x)",
        "SELECT d.id FROM docs AS d, UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) AS u(a, b)",
        "SELECT d.id FROM docs AS d LEFT JOIN UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) AS u(x) ON TRUE",
        "SELECT d.id FROM docs AS d JOIN UNNEST(CAST(json_extract_string(d.payload, '$.tags') AS VARCHAR[])) AS u(x) ON TRUE",
        "SELECT [1, [2]] FROM docs",
    ] {
        assert!(
            matches!(
                bind_error_kind(source),
                BindErrorKind::Type | BindErrorKind::Unsupported
            ),
            "不正な LIST の使い方を拒否する: {source}"
        );
    }
    assert_eq!(
        bind_error_kind("SELECT x FROM UNNEST(CAST('[1]' AS INTEGER[]))"),
        BindErrorKind::Unsupported,
        "UNNEST 単独の FROM は拒否する"
    );
}

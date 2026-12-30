//! GROUP BY ALL、ORDER BY ALL、UNPIVOT の統合テスト。
//!
//! 選択リストからのグループキー展開、出力カラム全体の並び替え、行展開と型の統一を
//! 確かめる。

#[path = "helpers/batch.rs"]
mod batch;

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind_catalog};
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
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    }
}

fn letters_schema() -> TableSchema {
    TableSchema {
        name: String::from("letters"),
        columns: vec![
            ColumnDef {
                name: String::from("ch"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("n"),
                data_type: Type::Int32,
                nullable: false,
            },
        ],
    }
}

fn pairs_schema() -> TableSchema {
    TableSchema {
        name: String::from("pairs"),
        columns: vec![
            ColumnDef {
                name: String::from("a"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("b"),
                data_type: Type::Varchar,
                nullable: true,
            },
        ],
    }
}

fn sales_schema() -> TableSchema {
    TableSchema {
        name: String::from("sales"),
        columns: vec![
            ColumnDef {
                name: String::from("empid"),
                data_type: Type::Int32,
                nullable: false,
            },
            ColumnDef {
                name: String::from("dept"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("jan"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("feb"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("mar"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    }
}

fn mixed_schema() -> TableSchema {
    TableSchema {
        name: String::from("mixed"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("small"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("big"),
                data_type: Type::Int64,
                nullable: true,
            },
        ],
    }
}

fn events_input() -> Batch {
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
                Value::Null,
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる")
}

fn letters_input() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Varchar(String::from("A")), Value::Int32(1)],
            vec![Value::Varchar(String::from("a")), Value::Int32(2)],
            vec![Value::Varchar(String::from("B")), Value::Int32(3)],
        ],
        &[Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる")
}

fn pairs_input() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int32(1), Value::Varchar(String::from("b"))],
            vec![Value::Int32(2), Value::Varchar(String::from("a"))],
            vec![Value::Int32(1), Value::Varchar(String::from("a"))],
            vec![Value::Null, Value::Varchar(String::from("c"))],
            vec![Value::Int32(2), Value::Varchar(String::from("c"))],
        ],
        &[Type::Int32, Type::Varchar],
    )
    .expect("バッチを作れる")
}

fn sales_input() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int32(1),
                Value::Varchar(String::from("electronics")),
                Value::Int32(1),
                Value::Int32(2),
                Value::Int32(3),
            ],
            vec![
                Value::Int32(2),
                Value::Varchar(String::from("clothes")),
                Value::Int32(10),
                Value::Int32(20),
                Value::Int32(30),
            ],
            vec![
                Value::Int32(3),
                Value::Varchar(String::from("cars")),
                Value::Int32(100),
                Value::Null,
                Value::Int32(300),
            ],
        ],
        &[
            Type::Int32,
            Type::Varchar,
            Type::Int32,
            Type::Int32,
            Type::Int32,
        ],
    )
    .expect("バッチを作れる")
}

fn mixed_input() -> Batch {
    Batch::from_rows(
        vec![
            vec![Value::Int64(1), Value::Int32(10), Value::Int64(20)],
            vec![Value::Int64(2), Value::Null, Value::Int64(30)],
        ],
        &[Type::Int64, Type::Int32, Type::Int64],
    )
    .expect("バッチを作れる")
}

fn catalog() -> Vec<TableSchema> {
    vec![
        events_schema(),
        letters_schema(),
        pairs_schema(),
        sales_schema(),
        mixed_schema(),
    ]
}

fn tables() -> BTreeMap<String, Vec<Batch>> {
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), vec![events_input()]);
    tables.insert(String::from("letters"), vec![letters_input()]);
    tables.insert(String::from("pairs"), vec![pairs_input()]);
    tables.insert(String::from("sales"), vec![sales_input()]);
    tables.insert(String::from("mixed"), vec![mixed_input()]);
    tables
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog(), &statement).expect("束縛できる");
    batch::execute(&plan, tables(), sql).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind_catalog(&catalog(), &statement)
        .expect_err("束縛できない")
        .kind
}

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
    );
}

fn column_names(result: &QueryResult) -> Vec<&str> {
    result
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect()
}

fn text(value: &str) -> Value {
    Value::Varchar(String::from(value))
}

#[test]
fn group_by_all_uses_select_expressions_as_keys() {
    // 集計の外でカラムを参照する選択リストの式をグループキーにする
    let result =
        run("SELECT lower(ch) AS low, count(*) AS n FROM letters GROUP BY ALL ORDER BY low");
    assert_column(&result, 0, &[text("a"), text("b")]);
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(1)]);
}

#[test]
fn group_by_all_does_not_group_constants_or_aggregates() {
    // 定数式と集計関数はグループキーにしない。キーも集計もなければ全行を返す
    let result = run("SELECT 1 AS c, count(*) AS n FROM letters GROUP BY ALL");
    assert_eq!(result.row_count, 1, "集計で 1 行になる");
    assert_column(&result, 0, &[Value::Int32(1)]);
    assert_column(&result, 1, &[Value::Int64(3)]);

    let result = run("SELECT 1 AS c FROM letters GROUP BY ALL");
    assert_eq!(result.row_count, 3, "キーがないため全行を返す");
    assert_column(
        &result,
        0,
        &[Value::Int32(1), Value::Int32(1), Value::Int32(1)],
    );
}

#[test]
fn group_by_all_with_having_and_no_keys_groups_all_rows() {
    // キーも集計もなくても HAVING があれば 1 つのグループとして集計する
    let result = run("SELECT 1 AS c FROM letters GROUP BY ALL HAVING 1 = 1");
    assert_eq!(result.row_count, 1, "HAVING があるため 1 行になる");
    assert_column(&result, 0, &[Value::Int32(1)]);
}

#[test]
fn group_by_all_combines_constants_columns_and_having() {
    // 定数とカラムが混在する選択リストをグループ化し、HAVING を適用する
    let result = run("SELECT 1 AS c, ch, count(*) AS n FROM letters GROUP BY ALL ORDER BY ch");
    assert_column(
        &result,
        0,
        &[Value::Int32(1), Value::Int32(1), Value::Int32(1)],
    );
    assert_column(&result, 1, &[text("A"), text("B"), text("a")]);
    assert_column(
        &result,
        2,
        &[Value::Int64(1), Value::Int64(1), Value::Int64(1)],
    );

    let result = run(
        "SELECT kind, count(*) AS n FROM events GROUP BY ALL HAVING count(*) > 1 ORDER BY kind",
    );
    assert_column(&result, 0, &[text("a"), text("b")]);
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(2)]);

    // GROUP BY ALL と ORDER BY ALL を組み合わせられる
    let result = run("SELECT kind, count(*) AS n FROM events GROUP BY ALL ORDER BY ALL DESC");
    assert_column(&result, 0, &[text("b"), text("a")]);
    assert_column(&result, 1, &[Value::Int64(2), Value::Int64(2)]);
}

#[test]
fn group_by_all_expands_wildcards_to_all_columns() {
    // ワイルドカードは展開後のカラムすべてをグループキーにする
    let result = run("SELECT * FROM letters GROUP BY ALL ORDER BY ch");
    assert_column(&result, 0, &[text("A"), text("B"), text("a")]);
    assert_column(
        &result,
        1,
        &[Value::Int32(1), Value::Int32(3), Value::Int32(2)],
    );
}

#[test]
fn group_by_all_allows_a_window_without_columns() {
    // カラムを参照しないウィンドウ関数はグループキーにしない
    let result = run(
        "SELECT ch, row_number() OVER () AS r, count(*) AS n FROM letters GROUP BY ALL ORDER BY ch",
    );
    assert_eq!(result.row_count, 3, "3 グループになる");
    assert_column(
        &result,
        2,
        &[Value::Int64(1), Value::Int64(1), Value::Int64(1)],
    );
}

#[test]
fn group_by_all_rejects_mixed_aggregate_and_window() {
    // 集計と非集計のカラムが混在する式は拒否する
    assert_eq!(
        bind_error("SELECT ch, sum(n) + n FROM letters GROUP BY ALL"),
        BindErrorKind::GroupBy,
        "集計と非集計のカラムの混在"
    );
    // カラムを参照するウィンドウ式はグループキーにできない
    assert_eq!(
        bind_error(
            "SELECT row_number() OVER (ORDER BY n) AS r, ch, count(*) FROM letters GROUP BY ALL"
        ),
        BindErrorKind::Unsupported,
        "カラムを参照するウィンドウ式"
    );
}

#[test]
fn order_by_all_sorts_every_output_column() {
    // 出力カラムを左から右へすべて並び替え、既定では NULL を後ろにする
    let result = run("SELECT a, b FROM pairs ORDER BY ALL");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(1),
            Value::Int32(1),
            Value::Int32(2),
            Value::Int32(2),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        1,
        &[text("a"), text("b"), text("a"), text("c"), text("c")],
    );
}

#[test]
fn order_by_all_applies_direction_and_nulls_modifiers() {
    // DESC と NULLS FIRST を指定して全カラムを並び替える
    let result = run("SELECT a, b FROM pairs ORDER BY ALL DESC NULLS FIRST");
    assert_column(
        &result,
        0,
        &[
            Value::Null,
            Value::Int32(2),
            Value::Int32(2),
            Value::Int32(1),
            Value::Int32(1),
        ],
    );
    assert_column(
        &result,
        1,
        &[text("c"), text("c"), text("a"), text("b"), text("a")],
    );
}

#[test]
fn order_by_all_works_with_set_operations_and_distinct() {
    // 集合演算の出力カラム全体を並び替える
    let result =
        run("SELECT kind, id FROM events UNION ALL SELECT kind, id FROM events ORDER BY ALL");
    assert_column(
        &result,
        0,
        &[
            text("a"),
            text("a"),
            text("a"),
            text("a"),
            text("b"),
            text("b"),
            text("b"),
            text("b"),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(4),
        ],
    );

    // DISTINCT の後でも出力カラム全体を並び替える
    let result = run("SELECT DISTINCT kind FROM events ORDER BY ALL");
    assert_column(&result, 0, &[text("a"), text("b")]);
}

#[test]
fn unpivot_expands_columns_and_excludes_null_values() {
    // ON に指定しないカラム、NAME、VALUE の順に出力し、VALUE が NULL の行を除く
    let result =
        run("UNPIVOT sales ON jan, feb, mar INTO NAME month VALUE amount ORDER BY empid, month");
    assert_eq!(
        column_names(&result),
        vec!["empid", "dept", "month", "amount"],
        "出力カラムの並び"
    );
    assert_eq!(result.columns[0].data_type, Type::Int32, "empid の型");
    assert_eq!(result.columns[1].data_type, Type::Varchar, "dept の型");
    assert_eq!(result.columns[2].data_type, Type::Varchar, "month の型");
    assert_eq!(result.columns[3].data_type, Type::Int32, "amount の型");
    assert_column(
        &result,
        0,
        &[
            Value::Int32(1),
            Value::Int32(1),
            Value::Int32(1),
            Value::Int32(2),
            Value::Int32(2),
            Value::Int32(2),
            Value::Int32(3),
            Value::Int32(3),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            text("electronics"),
            text("electronics"),
            text("electronics"),
            text("clothes"),
            text("clothes"),
            text("clothes"),
            text("cars"),
            text("cars"),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            text("feb"),
            text("jan"),
            text("mar"),
            text("feb"),
            text("jan"),
            text("mar"),
            text("jan"),
            text("mar"),
        ],
    );
    assert_column(
        &result,
        3,
        &[
            Value::Int32(2),
            Value::Int32(1),
            Value::Int32(3),
            Value::Int32(20),
            Value::Int32(10),
            Value::Int32(30),
            Value::Int32(100),
            Value::Int32(300),
        ],
    );
}

#[test]
fn unpivot_unifies_value_types() {
    // ON のカラムの型が異なる場合は共通型へ変換する
    let result = run("UNPIVOT mixed ON small, big INTO NAME which VALUE amount ORDER BY id, which");
    assert_eq!(result.columns[2].data_type, Type::Int64, "VALUE カラムの型");
    assert_column(
        &result,
        0,
        &[Value::Int64(1), Value::Int64(1), Value::Int64(2)],
    );
    assert_column(&result, 1, &[text("big"), text("small"), text("big")]);
    assert_column(
        &result,
        2,
        &[Value::Int64(20), Value::Int64(10), Value::Int64(30)],
    );
}

#[test]
fn unpivot_reads_subqueries_and_renames_colliding_columns() {
    // 派生テーブルを展開し、NAME と VALUE が既存のカラムと衝突する場合は連番を付ける
    let result = run(
        "UNPIVOT (SELECT 1 AS id, 10 AS a, 20 AS b FROM sales LIMIT 1) ON a, b INTO NAME id VALUE a ORDER BY id_1",
    );
    assert_eq!(
        column_names(&result),
        vec!["id", "id_1", "a"],
        "衝突したカラム名の解決"
    );
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(1)]);
    assert_column(&result, 1, &[text("a"), text("b")]);
    assert_column(&result, 2, &[Value::Int32(10), Value::Int32(20)]);

    // NAME と VALUE が同じ名前の場合も VALUE に連番を付ける
    let result = run(
        "UNPIVOT (SELECT 10 AS a, 20 AS b FROM sales LIMIT 1) ON a, b INTO NAME x VALUE x ORDER BY x",
    );
    assert_eq!(
        column_names(&result),
        vec!["x", "x_1"],
        "NAME と VALUE の衝突"
    );
    assert_column(&result, 0, &[text("a"), text("b")]);
    assert_column(&result, 1, &[Value::Int32(10), Value::Int32(20)]);
}

#[test]
fn unpivot_supports_order_by_all_limit_and_offset() {
    // UNPIVOT 文の末尾に ORDER BY ALL と LIMIT と OFFSET を書ける
    let result = run(
        "UNPIVOT sales ON jan, feb, mar INTO NAME month VALUE amount ORDER BY ALL LIMIT 2 OFFSET 1",
    );
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(1)]);
    assert_column(&result, 1, &[text("electronics"), text("electronics")]);
    assert_column(&result, 2, &[text("jan"), text("mar")]);
    assert_column(&result, 3, &[Value::Int32(1), Value::Int32(3)]);
}

#[test]
fn unpivot_keeps_duplicate_on_columns() {
    // ON に同じカラムを複数回書いた場合、DuckDB と同じく指定回数だけ行を展開する
    let result = run(
        "UNPIVOT (SELECT 1 AS id, 10 AS a FROM sales LIMIT 1) ON a, a INTO NAME n VALUE v ORDER BY n",
    );
    assert_eq!(result.row_count, 2, "ON の回数だけ行ができる");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(1)]);
    assert_column(&result, 1, &[text("a"), text("a")]);
    assert_column(&result, 2, &[Value::Int32(10), Value::Int32(10)]);
}

#[test]
fn unpivot_accepts_source_alias_but_output_is_unqualified() {
    // 元のテーブル参照には別名を付けられるが、出力カラムは修飾できない
    let result = run("UNPIVOT sales s ON jan INTO NAME month VALUE amount ORDER BY empid, month");
    assert_eq!(result.row_count, 3, "jan の 3 行を展開する");
    assert_column(
        &result,
        0,
        &[Value::Int32(1), Value::Int32(2), Value::Int32(3)],
    );
    assert_column(
        &result,
        1,
        &[text("electronics"), text("clothes"), text("cars")],
    );
    assert_column(&result, 4, &[text("jan"), text("jan"), text("jan")]);
    assert_column(
        &result,
        5,
        &[Value::Int32(1), Value::Int32(10), Value::Int32(100)],
    );
    assert_eq!(
        bind_error("UNPIVOT sales AS s ON jan INTO NAME month VALUE amount ORDER BY s.empid"),
        BindErrorKind::UnknownTable,
        "UNPIVOT の出力カラムは修飾できない"
    );
}

#[test]
fn unpivot_rejects_unknown_columns_and_incompatible_types() {
    // 元のテーブルにないカラムを ON に指定できない
    assert_eq!(
        bind_error("UNPIVOT sales ON unknown INTO NAME month VALUE amount"),
        BindErrorKind::UnknownColumn,
        "存在しない ON カラム"
    );
    // 共通型を持たないカラムどうしは ON にできない
    assert_eq!(
        bind_error(
            "UNPIVOT (SELECT 1 AS id, 'x' AS s, 2 AS n FROM sales LIMIT 1) ON s, n INTO NAME k VALUE v"
        ),
        BindErrorKind::Type,
        "共通型のない ON カラム"
    );
}

#[test]
fn fromless_select_works_without_from() {
    // FROM のない SELECT は 1 行の入力を対象にする
    let result = run("SELECT 1 AS one");
    assert_eq!(result.row_count, 1, "1 行");
    assert_eq!(column_names(&result), vec!["one"], "カラム名");
    assert_eq!(result.columns[0].data_type, Type::Int32, "型");
    assert_column(&result, 0, &[Value::Int32(1)]);

    let result = run("SELECT 1 + 1 AS two, lower('ABC') AS low");
    assert_column(&result, 0, &[Value::Int32(2)]);
    assert_column(&result, 1, &[text("abc")]);

    // WHERE で 1 行を絞り込める
    let result = run("SELECT 1 AS x WHERE false");
    assert_eq!(result.row_count, 0, "WHERE false は 0 行");
    let result = run("SELECT 1 AS x WHERE true");
    assert_eq!(result.row_count, 1, "WHERE true は 1 行");

    // 集計は 1 行の入力を対象にする
    let result = run("SELECT count(*) AS n");
    assert_column(&result, 0, &[Value::Int64(1)]);
    let result = run("SELECT count(*) AS n WHERE false");
    assert_column(&result, 0, &[Value::Int64(0)]);
    let result = run("SELECT sum(1) AS s");
    assert_column(&result, 0, &[Value::Int128(1)]);

    // ウィンドウ関数と集合演算と ORDER BY と LIMIT も動く
    let result = run("SELECT row_number() OVER () AS rn, sum(1) OVER () AS s");
    assert_column(&result, 0, &[Value::Int64(1)]);
    assert_column(&result, 1, &[Value::Int128(1)]);
    let result = run("SELECT 1 AS x UNION SELECT 2 ORDER BY x");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(2)]);
    let result = run("SELECT 1 AS x ORDER BY 1 LIMIT 1");
    assert_eq!(result.row_count, 1, "LIMIT 1");
    let result = run("SELECT DISTINCT 1 AS x");
    assert_eq!(result.row_count, 1, "DISTINCT");

    // スカラーサブクエリと EXISTS も FROM なしで使える
    let result = run("SELECT (SELECT 1 + 2) AS v");
    assert_column(&result, 0, &[Value::Int32(3)]);
    let result = run("SELECT EXISTS (SELECT 1) AS e");
    assert_column(&result, 0, &[Value::Boolean(true)]);
}

#[test]
fn fromless_select_rejects_wildcard() {
    // FROM のない SELECT * は束縛できない
    assert_eq!(
        bind_error("SELECT *"),
        BindErrorKind::Unsupported,
        "FROM のないワイルドカードを拒否する"
    );
}

#[test]
fn values_works_as_statement_and_table_factor() {
    // トップレベルの VALUES
    let result = run("VALUES (1, 'a'), (2, 'b')");
    assert_eq!(result.row_count, 2, "2 行");
    assert_eq!(column_names(&result), vec!["col0", "col1"], "カラム名");
    assert_eq!(result.columns[0].data_type, Type::Int32, "col0 の型");
    assert_eq!(result.columns[1].data_type, Type::Varchar, "col1 の型");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(2)]);
    assert_column(&result, 1, &[text("a"), text("b")]);

    // ORDER BY と集合演算と CTE
    let result = run("VALUES (1), (2) ORDER BY 1 DESC");
    assert_column(&result, 0, &[Value::Int32(2), Value::Int32(1)]);
    let result = run("VALUES (1) UNION SELECT 2 ORDER BY 1");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(2)]);
    let result = run("WITH v AS (VALUES (1), (2)) SELECT * FROM v ORDER BY col0");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(2)]);

    // FROM のテーブル因子としての VALUES と列別名
    let result = run("SELECT x, y FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y) ORDER BY x");
    assert_eq!(column_names(&result), vec!["x", "y"], "列別名");
    assert_column(&result, 0, &[Value::Int32(1), Value::Int32(2)]);
    assert_column(&result, 1, &[text("a"), text("b")]);
    let result = run("SELECT * FROM (VALUES (1))");
    assert_eq!(column_names(&result), vec!["col0"], "別名なしのカラム名");
    assert_column(&result, 0, &[Value::Int32(1)]);

    // NULL と型の統一
    let result = run("VALUES (NULL), (1)");
    assert_eq!(result.columns[0].data_type, Type::Int32, "NULL と整数の型");
    assert_column(&result, 0, &[Value::Null, Value::Int32(1)]);

    // VALUES とテーブルの結合
    let result = run(
        "SELECT events.id, t.x FROM events JOIN (VALUES (1), (2)) AS t(x) ON events.id = t.x ORDER BY events.id",
    );
    assert_column(&result, 0, &[Value::Int64(1), Value::Int64(2)]);
    assert_column(&result, 1, &[Value::Int32(1), Value::Int32(2)]);
}

#[test]
fn pivot_creates_columns_for_explicit_values() {
    // IN を明示した値ごとに集計結果の列を作る
    let result = run("PIVOT events ON kind IN ('a', 'b') USING sum(value) GROUP BY id ORDER BY id");
    assert_eq!(column_names(&result), vec!["id", "a", "b"], "出力カラム名");
    assert_eq!(result.columns[1].data_type, Type::Int128, "sum の型");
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
            Value::Int128(10),
            Value::Int128(20),
            Value::Null,
            Value::Null,
        ],
    );
    assert_column(
        &result,
        2,
        &[Value::Null, Value::Null, Value::Int128(30), Value::Null],
    );

    // FROM のテーブル節としての PIVOT
    let result = run("SELECT * FROM events PIVOT (sum(value) FOR kind IN ('a', 'b')) ORDER BY id");
    assert_eq!(
        column_names(&result),
        vec!["id", "a", "b"],
        "テーブル節の出力"
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(20),
            Value::Null,
            Value::Null,
        ],
    );

    // 複数集計と別名
    let result = run(
        "PIVOT events ON kind IN ('a', 'b') USING sum(value) AS total, count(value) AS n GROUP BY id ORDER BY id",
    );
    assert_eq!(
        column_names(&result),
        vec!["id", "a_total", "a_n", "b_total", "b_n"],
        "複数集計の出力カラム名"
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(20),
            Value::Null,
            Value::Null,
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(0),
        ],
    );
    assert_column(
        &result,
        4,
        &[
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(0),
        ],
    );

    // IN の値の別名
    let result = run(
        "PIVOT events ON kind IN ('a' AS audio, 'b' AS video) USING sum(value) GROUP BY id ORDER BY id",
    );
    assert_eq!(
        column_names(&result),
        vec!["id", "audio", "video"],
        "IN の別名"
    );
}

#[test]
fn pivot_groups_implicitly_and_handles_null_values() {
    // GROUP BY を省略した場合は ON と集計で使わないカラムでグループ化する
    let result = run("PIVOT events ON kind IN ('a', 'b') USING count(*) ORDER BY id");
    assert_eq!(
        column_names(&result),
        vec!["id", "value", "a", "b"],
        "暗黙のグループキー"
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
            Value::Int32(10),
            Value::Int32(20),
            Value::Int32(30),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(0),
        ],
    );
    assert_column(
        &result,
        3,
        &[
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(1),
        ],
    );

    // NULL を IN に含めると NULL の行も集計できる
    let result = run(
        "PIVOT (SELECT id, CASE WHEN value IS NULL THEN NULL ELSE kind END AS kind, value FROM events) ON kind IN (NULL, 'a') USING count(*) GROUP BY id ORDER BY id",
    );
    assert_eq!(
        column_names(&result),
        vec!["id", "NULL", "a"],
        "NULL のピボット列"
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(1),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(0),
        ],
    );

    // ORDER BY と LIMIT とテーブル別名
    let result = run(
        "PIVOT events ON kind IN ('a', 'b') USING sum(value) GROUP BY id ORDER BY id DESC LIMIT 2",
    );
    assert_column(&result, 0, &[Value::Int64(4), Value::Int64(3)]);
    let result = run(
        "SELECT p.id, p.a FROM events PIVOT (sum(value) FOR kind IN ('a', 'b')) AS p ORDER BY p.id",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int128(10),
            Value::Int128(20),
            Value::Null,
            Value::Null,
        ],
    );
}

#[test]
fn pivot_rejects_non_aggregate_using() {
    // USING には集計関数を書く必要がある
    assert_eq!(
        bind_error("PIVOT events ON kind IN ('a') USING value GROUP BY id"),
        BindErrorKind::Type,
        "集計でない USING を拒否する"
    );
}

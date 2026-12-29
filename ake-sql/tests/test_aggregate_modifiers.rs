//! 集計修飾子の統合テスト。
//!
//! count(DISTINCT) と FILTER (WHERE ...) の結果、型、GROUP BY と HAVING との
//! 併用を確かめる。

#[path = "helpers/single.rs"]
mod single;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::executor::QueryResult;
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
            ColumnDef {
                name: String::from("flag"),
                data_type: Type::Boolean,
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
                Value::Varchar(String::from("audio")),
                Value::Int32(10),
                Value::Boolean(true),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("audio")),
                Value::Int32(20),
                Value::Boolean(false),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("video")),
                Value::Int32(30),
                Value::Boolean(true),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("video")),
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Int64(5),
                Value::Varchar(String::from("audio")),
                Value::Int32(10),
                Value::Boolean(false),
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32, Type::Boolean],
    )
    .expect("バッチを作れる")
}

fn extremes_schema() -> TableSchema {
    TableSchema {
        name: String::from("extremes"),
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
            ColumnDef {
                name: String::from("score"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    }
}

fn extremes_input() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("a")),
                Value::Int32(10),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("b")),
                Value::Int32(30),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("c")),
                Value::Int32(30),
            ],
            vec![Value::Int64(4), Value::Null, Value::Int32(50)],
            vec![
                Value::Int64(5),
                Value::Varchar(String::from("d")),
                Value::Null,
            ],
            vec![
                Value::Int64(6),
                Value::Varchar(String::from("e")),
                Value::Int32(20),
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    single::execute(&plan, "events", vec![input()], sql).expect("実行できる")
}

fn run_extremes(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&extremes_schema(), &statement).expect("束縛できる");
    single::execute(&plan, "extremes", vec![extremes_input()], sql).expect("実行できる")
}

fn run_extremes_empty(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&extremes_schema(), &statement).expect("束縛できる");
    let empty = Batch::from_rows(Vec::new(), &[Type::Int64, Type::Varchar, Type::Int32])
        .expect("空のバッチを作れる");
    single::execute(&plan, "extremes", vec![empty], sql).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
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
fn count_distinct_ignores_duplicates_and_nulls() {
    // 重複する値と NULL を除いて数える
    let result = run("SELECT count(DISTINCT kind) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(2)]);
    let result = run("SELECT count(DISTINCT value) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(3)]);
    let result = run("SELECT count(DISTINCT flag) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(2)]);

    // DISTINCT を付けない場合と比べる
    let result = run("SELECT count(DISTINCT value), count(value) FROM events");
    assert_column(&result, 0, &[Value::Int64(3)]);
    assert_column(&result, 1, &[Value::Int64(4)]);
}

#[test]
fn distinct_applies_to_other_aggregates() {
    // sum、avg、min、max にも DISTINCT を適用できる
    let result = run("SELECT sum(DISTINCT value) AS s FROM events");
    assert_eq!(result.columns[0].data_type, Type::Int128, "sum の型");
    assert_column(&result, 0, &[Value::Int128(60)]);

    let result = run("SELECT avg(DISTINCT value) AS a FROM events");
    assert_column(&result, 0, &[Value::Float64(20.0)]);

    let result = run("SELECT min(DISTINCT value), max(DISTINCT value) FROM events");
    assert_column(&result, 0, &[Value::Int32(10)]);
    assert_column(&result, 1, &[Value::Int32(30)]);
}

#[test]
fn filter_restricts_rows_before_aggregation() {
    // FILTER の条件を満たす行だけを集計する
    let result = run("SELECT count(*) FILTER (WHERE kind = 'audio') AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(3)]);

    let result = run("SELECT count(value) FILTER (WHERE value > 15) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(2)]);

    let result = run("SELECT sum(value) FILTER (WHERE kind = 'audio') AS s FROM events");
    assert_column(&result, 0, &[Value::Int128(40)]);

    let result = run("SELECT sum(value) FILTER (WHERE kind = 'video') AS s FROM events");
    assert_column(&result, 0, &[Value::Int128(30)]);

    // 一致する行がない場合は sum が NULL、count が 0 になる
    let result = run("SELECT sum(value) FILTER (WHERE false) AS s FROM events");
    assert_column(&result, 0, &[Value::Null]);
    let result = run("SELECT count(*) FILTER (WHERE NULL) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(0)]);
}

#[test]
fn filter_and_distinct_can_be_combined() {
    // 条件を満たす行の中から重複を除いて集計する
    let result = run("SELECT count(DISTINCT kind) FILTER (WHERE value > 15) AS n FROM events");
    assert_column(&result, 0, &[Value::Int64(2)]);

    let result = run("SELECT sum(DISTINCT value) FILTER (WHERE value >= 20) AS s FROM events");
    assert_column(&result, 0, &[Value::Int128(50)]);
}

#[test]
fn different_filters_are_not_deduplicated() {
    // FILTER が異なる集計は別々に計算する
    let result = run(
        "SELECT count(*) FILTER (WHERE kind = 'audio') AS a, count(*) FILTER (WHERE kind = 'video') AS v FROM events",
    );
    assert_column(&result, 0, &[Value::Int64(3)]);
    assert_column(&result, 1, &[Value::Int64(2)]);
}

#[test]
fn aggregate_modifiers_work_with_group_by() {
    // GROUP BY の各グループで DISTINCT と FILTER を適用する
    let result = run(
        "SELECT kind, count(*) FILTER (WHERE value IS NOT NULL) AS n, count(DISTINCT value) AS d FROM events GROUP BY kind ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(3), Value::Int64(1)]);
    assert_column(&result, 2, &[Value::Int64(2), Value::Int64(1)]);
}

#[test]
fn aggregate_modifiers_work_with_having() {
    // HAVING にも同じ DISTINCT と FILTER の集計を書ける
    let result = run(
        "SELECT kind, count(*) FILTER (WHERE value > 15) AS n FROM events GROUP BY kind HAVING count(*) FILTER (WHERE value > 15) > 0 ORDER BY kind",
    );
    assert_column(&result, 1, &[Value::Int64(1), Value::Int64(1)]);
}

#[test]
fn filter_requires_a_boolean_and_no_nested_aggregate() {
    // FILTER の条件は真偽値でなければならない
    assert_eq!(
        bind_error("SELECT count(*) FILTER (WHERE value) FROM events"),
        BindErrorKind::Type,
        "数値の FILTER を拒否する"
    );
    // FILTER の中に集計は書けない
    assert_eq!(
        bind_error("SELECT count(*) FILTER (WHERE count(*) > 0) FROM events"),
        BindErrorKind::Aggregate,
        "FILTER の中の集計を拒否する"
    );
}

#[test]
fn arg_max_and_arg_min_return_the_arg_of_the_extreme_row() {
    // 最大値と最小値を持つ行の arg を返す
    let result = run_extremes("SELECT arg_max(label, score), arg_min(label, score) FROM extremes");
    // b と c はどちらも score が 30 なので、最初に出現した b を採用する
    assert_column(&result, 0, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("a"))]);

    // arg が id の場合は最大値の行の id と最小値の行の id を返す
    let result = run_extremes("SELECT arg_max(id, score), arg_min(id, score) FROM extremes");
    assert_column(&result, 0, &[Value::Int64(4)]);
    assert_column(&result, 1, &[Value::Int64(1)]);
}

#[test]
fn arg_max_and_arg_min_ignore_rows_with_null_argument_or_value() {
    // arg が NULL の行 (score が NULL の行) と val が NULL の行 (label が NULL の行) は無視する
    let result = run_extremes("SELECT arg_max(score, label), arg_min(score, label) FROM extremes");
    assert_column(&result, 0, &[Value::Int32(20)]);
    assert_column(&result, 1, &[Value::Int32(10)]);

    // NULL の行だけが条件を満たす場合は結果がないため NULL を返す
    let result = run_extremes(
        "SELECT arg_max(label, score) FILTER (WHERE label IS NULL OR score IS NULL), arg_min(label, score) FILTER (WHERE label IS NULL OR score IS NULL) FROM extremes",
    );
    assert_column(&result, 0, &[Value::Null]);
    assert_column(&result, 1, &[Value::Null]);
}

#[test]
fn arg_max_and_arg_min_accept_aliases() {
    // argmax、max_by、argmin、min_by をそれぞれの別名として受け付ける
    let result = run_extremes(
        "SELECT argmax(label, score), max_by(label, score), argmin(label, score), min_by(label, score) FROM extremes",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 2, &[Value::Varchar(String::from("a"))]);
    assert_column(&result, 3, &[Value::Varchar(String::from("a"))]);
}

#[test]
fn arg_max_and_arg_min_result_type_follows_the_arg() {
    // 結果型は arg の型になる
    let result = run_extremes(
        "SELECT arg_max(label, score), arg_min(id, score), arg_max(score, id), arg_max(id > 0, score) FROM extremes",
    );
    assert_eq!(
        result.columns[0].data_type,
        Type::Varchar,
        "文字列の arg は VARCHAR を返す"
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::Int64,
        "BIGINT の arg は BIGINT を返す"
    );
    assert_eq!(
        result.columns[2].data_type,
        Type::Int32,
        "INTEGER の arg は INTEGER を返す"
    );
    assert_eq!(
        result.columns[3].data_type,
        Type::Boolean,
        "BOOLEAN の arg は BOOLEAN を返す"
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 1, &[Value::Int64(1)]);
    assert_column(&result, 2, &[Value::Int32(20)]);
    assert_column(&result, 3, &[Value::Boolean(true)]);
}

#[test]
fn arg_max_and_arg_min_work_with_distinct_and_filter() {
    // DISTINCT は全引数の組で重複を除く
    let result = run_extremes(
        "SELECT arg_max(DISTINCT label, score), arg_min(DISTINCT label, score) FROM extremes",
    );
    assert_column(&result, 0, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 1, &[Value::Varchar(String::from("a"))]);

    // FILTER の条件を満たす行だけを対象にする
    let result = run_extremes(
        "SELECT arg_max(label, score) FILTER (WHERE score < 30), arg_min(label, score) FILTER (WHERE score > 25), arg_max(DISTINCT label, score) FILTER (WHERE score > 25) FROM extremes",
    );
    // score < 30 の行は a(10) と e(20) なので最大値の行は e
    assert_column(&result, 0, &[Value::Varchar(String::from("e"))]);
    // score > 25 の行は b(30) と c(30) なので最小値は最初に出現した b
    assert_column(&result, 1, &[Value::Varchar(String::from("b"))]);
    assert_column(&result, 2, &[Value::Varchar(String::from("b"))]);
}

#[test]
fn arg_max_and_arg_min_return_null_for_empty_input() {
    // 入力が空の場合は NULL を返す
    let result =
        run_extremes_empty("SELECT arg_max(label, score), arg_min(label, score) FROM extremes");
    assert_column(&result, 0, &[Value::Null]);
    assert_column(&result, 1, &[Value::Null]);

    // FILTER で条件を満たす行がない場合も NULL を返す
    let result = run_extremes(
        "SELECT arg_max(label, score) FILTER (WHERE false), arg_min(label, score) FILTER (WHERE false) FROM extremes",
    );
    assert_column(&result, 0, &[Value::Null]);
    assert_column(&result, 1, &[Value::Null]);
}

#[test]
fn arg_max_and_arg_min_return_null_for_a_group_without_valid_rows() {
    // グループ内に有効な行がない場合は NULL を返す
    let result = run_extremes(
        "SELECT score, arg_max(label, score), arg_min(label, score) FROM extremes WHERE score IS NOT NULL GROUP BY score ORDER BY score",
    );
    assert_column(
        &result,
        0,
        &[
            Value::Int32(10),
            Value::Int32(20),
            Value::Int32(30),
            Value::Int32(50),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("e")),
            Value::Varchar(String::from("b")),
            Value::Null,
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Varchar(String::from("a")),
            Value::Varchar(String::from("e")),
            Value::Varchar(String::from("b")),
            Value::Null,
        ],
    );
}

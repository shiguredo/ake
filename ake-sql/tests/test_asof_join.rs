//! ASOF JOIN の統合テスト。
//!
//! 等値キーと不等値キーで最近傍の行を選ぶこと、左右の結合、NULL と空の入力、
//! 最適化で右側の枝刈りを行わないことを確かめる。

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind_catalog};
use ake_sql::executor::{QueryInput, QueryResult, execute_with_tables};
use ake_sql::optimize::optimize_plan;
use ake_sql::parser::parse;
use ake_sql::plan::QueryPlan;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn events_schema() -> TableSchema {
    TableSchema {
        name: String::from("events"),
        columns: vec![
            ColumnDef {
                name: String::from("session"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("kind"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("ts"),
                data_type: Type::Timestamp,
                nullable: true,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int64,
                nullable: true,
            },
        ],
    }
}

fn stats_schema() -> TableSchema {
    TableSchema {
        name: String::from("stats"),
        columns: vec![
            ColumnDef {
                name: String::from("session"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("kind"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("ts"),
                data_type: Type::Timestamp,
                nullable: true,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int64,
                nullable: true,
            },
        ],
    }
}

fn schema_types() -> [Type; 4] {
    [Type::Varchar, Type::Varchar, Type::Timestamp, Type::Int64]
}

fn row(session: Option<&str>, kind: &str, ts: Option<i64>, value: i64) -> Vec<Value> {
    vec![
        match session {
            Some(session) => Value::Varchar(String::from(session)),
            None => Value::Null,
        },
        Value::Varchar(String::from(kind)),
        match ts {
            Some(ts) => Value::Timestamp(ts),
            None => Value::Null,
        },
        Value::Int64(value),
    ]
}

fn events_batch() -> Batch {
    Batch::from_rows(
        vec![
            row(Some("caller"), "audio", Some(100), 1),
            row(Some("caller"), "audio", Some(200), 2),
            row(Some("caller"), "video", Some(100), 3),
            row(Some("callee"), "audio", Some(150), 4),
            row(Some("caller"), "audio", Some(50), 5),
            row(None, "audio", Some(150), 6),
        ],
        &schema_types(),
    )
    .expect("バッチを作れる")
}

fn stats_batch() -> Batch {
    Batch::from_rows(
        vec![
            row(Some("caller"), "audio", Some(90), 10),
            row(Some("caller"), "audio", Some(100), 20),
            // 同じキーの行が複数ある場合は、入力で最初に出現した行を選ぶ
            row(Some("caller"), "audio", Some(100), 25),
            row(Some("caller"), "video", Some(95), 30),
            row(Some("caller"), "audio", Some(250), 40),
            row(Some("callee"), "audio", Some(140), 50),
            // 不等値キーが NULL の行は右側の候補にしない
            row(Some("caller"), "audio", None, 60),
        ],
        &schema_types(),
    )
    .expect("バッチを作れる")
}

fn run_with(events: Batch, stats: Batch, sql: &str) -> QueryResult {
    let catalog = [events_schema(), stats_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), vec![events]);
    tables.insert(String::from("stats"), vec![stats]);
    execute_with_tables(&plan, QueryInput::new(tables)).expect("実行できる")
}

fn run(sql: &str) -> QueryResult {
    run_with(events_batch(), stats_batch(), sql)
}

fn bind_error_kind(sql: &str) -> BindErrorKind {
    let catalog = [events_schema(), stats_schema()];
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

fn run_optimized(events: Batch, stats: Batch, sql: &str) -> (QueryResult, QueryPlan, bool) {
    let catalog = [events_schema(), stats_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let optimized = optimize_plan(&plan);
    let mut tables = BTreeMap::new();
    for (table, batch) in [("events", events), ("stats", stats)] {
        let projection = optimized
            .table_projections
            .get(table)
            .cloned()
            .unwrap_or_else(|| (0..batch.columns.len()).collect());
        let projected = batch.select_columns(&projection).expect("射影できる");
        tables.insert(String::from(table), vec![projected]);
    }
    let result = execute_with_tables(
        &optimized.plan,
        QueryInput::with_projections(tables, optimized.table_projections.clone()),
    )
    .expect("実行できる");
    let right_pruned = optimized
        .table_predicates
        .get("stats")
        .is_some_and(Option::is_some);
    (result, optimized.plan, right_pruned)
}

#[test]
fn asof_inner_join_picks_the_latest_matching_right_row() {
    // 等値キーごとに、不等値キーの条件を満たす最も近い右側の行を選ぶ
    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF JOIN stats AS s \
         ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(100),
            Value::Timestamp(100),
            Value::Timestamp(150),
            Value::Timestamp(200),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(2),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(20),
            Value::Int64(30),
            Value::Int64(50),
            Value::Int64(20),
        ],
    );
}

#[test]
fn asof_left_join_keeps_unmatched_left_rows() {
    // ASOF LEFT JOIN は一致しない左行を右側 NULL で残す
    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF LEFT JOIN stats AS s \
         ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(50),
            Value::Timestamp(100),
            Value::Timestamp(100),
            Value::Timestamp(150),
            Value::Timestamp(150),
            Value::Timestamp(200),
        ],
    );
    assert_column(
        &result,
        1,
        &[
            Value::Int64(5),
            Value::Int64(1),
            Value::Int64(3),
            Value::Int64(4),
            Value::Int64(6),
            Value::Int64(2),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Null,
            Value::Int64(20),
            Value::Int64(30),
            Value::Int64(50),
            Value::Null,
            Value::Int64(20),
        ],
    );
}

#[test]
fn asof_join_supports_each_inequality_direction() {
    // 厳密な不等号と逆方向の不等号を扱う
    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF JOIN stats AS s \
         ON e.session = s.session AND e.kind = s.kind AND e.ts > s.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        2,
        &[
            Value::Int64(10),
            Value::Int64(30),
            Value::Int64(50),
            Value::Int64(20),
        ],
    );

    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF JOIN stats AS s \
         ON e.session = s.session AND e.kind = s.kind AND e.ts <= s.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(50),
            Value::Timestamp(100),
            Value::Timestamp(200),
        ],
    );
    assert_column(
        &result,
        1,
        &[Value::Int64(5), Value::Int64(1), Value::Int64(2)],
    );
    assert_column(
        &result,
        2,
        &[Value::Int64(10), Value::Int64(20), Value::Int64(40)],
    );

    // 右側を左に書いた条件も、左右を入れ替えて解釈する
    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF JOIN stats AS s \
         ON s.session = e.session AND s.kind = e.kind AND s.ts <= e.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        2,
        &[
            Value::Int64(20),
            Value::Int64(30),
            Value::Int64(50),
            Value::Int64(20),
        ],
    );
}

#[test]
fn asof_join_works_without_equality_keys() {
    // 等値キーなしで、全体から最近傍の行を選べる
    let result = run("SELECT e.ts, e.value, s.value FROM events AS e \
         ASOF JOIN stats AS s ON e.ts >= s.ts \
         ORDER BY e.ts, e.value");
    assert_column(
        &result,
        0,
        &[
            Value::Timestamp(100),
            Value::Timestamp(100),
            Value::Timestamp(150),
            Value::Timestamp(150),
            Value::Timestamp(200),
        ],
    );
    assert_column(
        &result,
        2,
        &[
            Value::Int64(20),
            Value::Int64(20),
            Value::Int64(50),
            Value::Int64(50),
            Value::Int64(50),
        ],
    );
}

#[test]
fn asof_join_handles_empty_and_null_inputs() {
    // 空の入力と NULL のキーを扱う
    let empty_events = Batch::from_rows(Vec::new(), &schema_types()).expect("空のバッチを作れる");
    let empty_stats = Batch::from_rows(Vec::new(), &schema_types()).expect("空のバッチを作れる");
    let sql = "SELECT e.value, s.value FROM events AS e \
               ASOF LEFT JOIN stats AS s \
               ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts \
               ORDER BY e.ts, e.value";
    let result = run_with(empty_events.clone(), empty_stats.clone(), sql);
    assert_eq!(result.row_count, 0, "左が空なら 0 行");
    let result = run_with(events_batch(), empty_stats.clone(), sql);
    assert_eq!(result.row_count, 6, "右が空なら全左行を残す");
    assert_column(
        &result,
        1,
        &[
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    );
    let inner = "SELECT e.value, s.value FROM events AS e \
                 ASOF JOIN stats AS s \
                 ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts \
                 ORDER BY e.ts, e.value";
    let result = run_with(events_batch(), empty_stats, inner);
    assert_eq!(result.row_count, 0, "右が空なら INNER は 0 行");
    let result = run_with(empty_events, stats_batch(), inner);
    assert_eq!(result.row_count, 0, "左が空なら INNER は 0 行");

    // 左の不等値キーが NULL の行は一致せず、LEFT では右側 NULL で残る
    let events = Batch::from_rows(vec![row(Some("caller"), "audio", None, 7)], &schema_types())
        .expect("バッチを作れる");
    let result = run_with(
        events,
        stats_batch(),
        "SELECT e.value, s.value FROM events AS e \
         ASOF LEFT JOIN stats AS s ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts",
    );
    assert_eq!(result.row_count, 1, "左の行は残る");
    assert_column(&result, 0, &[Value::Int64(7)]);
    assert_column(&result, 1, &[Value::Null]);
}

#[test]
fn asof_join_rejects_invalid_conditions() {
    // 不等号がない、2 つ以上ある、等値と不等値以外を含む条件を拒否する
    for source in [
        "SELECT e.value FROM events AS e ASOF JOIN stats AS s ON e.session = s.session",
        "SELECT e.value FROM events AS e ASOF JOIN stats AS s ON e.ts <> s.ts",
        "SELECT e.value FROM events AS e ASOF JOIN stats AS s ON e.ts >= s.ts AND e.ts > s.ts",
        "SELECT e.value FROM events AS e ASOF JOIN stats AS s ON e.ts >= s.ts AND e.value > 1",
        "SELECT e.value FROM events AS e ASOF RIGHT JOIN stats AS s ON e.ts >= s.ts",
        "SELECT e.value FROM events AS e ASOF FULL JOIN stats AS s ON e.ts >= s.ts",
        "SELECT e.value FROM events AS e ASOF JOIN stats AS s USING (session)",
    ] {
        assert_eq!(
            bind_error_kind(source),
            BindErrorKind::Unsupported,
            "不正な ASOF JOIN の条件を拒否する: {source}"
        );
    }
}

#[test]
fn asof_join_does_not_prune_the_right_side() {
    // 右側の WHERE をファイルの枝刈りに使うと、最近傍の候補が変わってしまう
    let sql = "SELECT e.ts, e.value, s.value FROM events AS e \
               ASOF LEFT JOIN stats AS s \
               ON e.session = s.session AND e.kind = s.kind AND e.ts >= s.ts \
               WHERE s.value = 20 ORDER BY e.ts, e.value";
    let (optimized, _plan, right_pruned) = run_optimized(events_batch(), stats_batch(), sql);
    assert!(!right_pruned, "右側の枝刈り条件を作らない");
    let unoptimized = run(sql);
    assert_eq!(optimized, unoptimized, "最適化前と同じ結果になる");
}

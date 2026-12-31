//! 最適化の統合テスト。
//!
//! JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数へ射影と枝刈り条件が伝わり、
//! 最適化前と同じ結果になることを確かめる。

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::binder::bind_catalog;
use ake_sql::executor::{QueryInput, QueryResult, execute_with_tables};
use ake_sql::optimize::{OptimizedPlan, optimize_plan};
use ake_sql::parser::parse;
use ake_sql::plan::{LogicalPlan, QueryPlan, collect_subquery_plans};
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
            ColumnDef {
                name: String::from("score"),
                data_type: Type::Float32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("extra"),
                data_type: Type::Int64,
                nullable: true,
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
            ColumnDef {
                name: String::from("extra"),
                data_type: Type::Int64,
                nullable: true,
            },
        ],
    }
}

fn events_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("a")),
                Value::Int32(10),
                Value::Float32(0.5),
                Value::Int64(100),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("b")),
                Value::Int32(20),
                Value::Float32(1.5),
                Value::Int64(200),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("a")),
                Value::Null,
                Value::Null,
                Value::Int64(300),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("b")),
                Value::Int32(40),
                Value::Float32(2.5),
                Value::Int64(400),
            ],
            vec![
                Value::Int64(5),
                Value::Varchar(String::from("a")),
                Value::Int32(50),
                Value::Float32(3.5),
                Value::Int64(500),
            ],
        ],
        &[
            Type::Int64,
            Type::Varchar,
            Type::Int32,
            Type::Float32,
            Type::Int64,
        ],
    )
    .expect("バッチを作れる")
}

fn labels_batch() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("one")),
                Value::Int64(1000),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("two")),
                Value::Int64(2000),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("three")),
                Value::Int64(3000),
            ],
            vec![
                Value::Int64(5),
                Value::Varchar(String::from("five")),
                Value::Int64(5000),
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int64],
    )
    .expect("バッチを作れる")
}

fn all_tables() -> BTreeMap<String, Batch> {
    let mut tables = BTreeMap::new();
    tables.insert(String::from("events"), events_batch());
    tables.insert(String::from("labels"), labels_batch());
    tables
}

fn run_unoptimized(sql: &str) -> QueryResult {
    let catalog = [events_schema(), labels_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let tables = all_tables()
        .into_iter()
        .map(|(table, batch)| (table, vec![batch]))
        .collect();
    execute_with_tables(&plan, QueryInput::new(tables)).expect("実行できる")
}

fn run_optimized(sql: &str) -> (QueryResult, OptimizedPlan) {
    let catalog = [events_schema(), labels_schema()];
    let statement = parse(sql).expect("解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
    let optimized = optimize_plan(&plan);
    let mut tables = BTreeMap::new();
    for (table, batch) in all_tables() {
        let projection = optimized
            .table_projections
            .get(&table)
            .cloned()
            .unwrap_or_else(|| (0..batch.columns.len()).collect());
        let projected = batch.select_columns(&projection).expect("射影できる");
        tables.insert(table, vec![projected]);
    }
    let result = execute_with_tables(
        &optimized.plan,
        QueryInput::with_projections(tables, optimized.table_projections.clone()),
    )
    .expect("実行できる");
    (result, optimized)
}

fn assert_same_as_unoptimized(sql: &str) -> OptimizedPlan {
    let before = run_unoptimized(sql);
    let (after, optimized) = run_optimized(sql);
    assert_eq!(after, before, "最適化前と同じ結果になる: {sql}");
    optimized
}

/// スキャンのカラムを、テーブルごとに集める。
fn scan_columns_by_table(plan: &QueryPlan) -> BTreeMap<String, Vec<Vec<usize>>> {
    let mut scans = BTreeMap::new();
    collect_scan_columns(&plan.plan, &mut scans);
    let mut subqueries = Vec::new();
    collect_subquery_plans(&plan.plan, &mut subqueries);
    for subquery in subqueries {
        collect_scan_columns(&subquery.plan, &mut scans);
    }
    scans
}

fn collect_scan_columns(plan: &LogicalPlan, scans: &mut BTreeMap<String, Vec<Vec<usize>>>) {
    match plan {
        LogicalPlan::Scan { table, columns, .. } => {
            scans
                .entry(table.clone())
                .or_default()
                .push(columns.clone());
        }
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            collect_scan_columns(left, scans);
            collect_scan_columns(right, scans);
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Subquery { input }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Unnest { input, .. } => collect_scan_columns(input, scans),
        LogicalPlan::Values { .. } => {}
    }
}

/// ウィンドウ関数の呼び出しの数を数える。
fn count_windows(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Window { input, windows } => windows.len() + count_windows(input),
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            count_windows(left) + count_windows(right)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Subquery { input }
        | LogicalPlan::Unnest { input, .. } => count_windows(input),
        LogicalPlan::Scan { .. } => 0,
        LogicalPlan::Values { .. } => 0,
    }
}

fn assert_contains(scans: &BTreeMap<String, Vec<Vec<usize>>>, table: &str, expected: &[usize]) {
    let found = scans
        .get(table)
        .is_some_and(|columns| columns.iter().any(|columns| columns == expected));
    assert!(
        found,
        "テーブル {table} のスキャンに {expected:?} がある: {scans:?}"
    );
}

#[test]
fn join_pushdowns_projections_and_where() {
    // JOIN の両側に必要なカラムと、WHERE 由来の枝刈り条件を伝える
    let optimized = assert_same_as_unoptimized(
        "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id < 3",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0, 1]),
        "labels は id と label を読む"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "events に枝刈り条件が付く"
    );
    assert!(
        optimized
            .table_predicates
            .get("labels")
            .is_some_and(Option::is_none),
        "labels には枝刈り条件が付かない"
    );
}

#[test]
fn inner_join_filter_is_pushed_below_the_join() {
    // INNER JOIN の片側条件は、結合の入力へフィルタとして押し下げる
    let optimized = assert_same_as_unoptimized(
        "SELECT events.id FROM events JOIN labels ON events.id = labels.id WHERE events.id < 3",
    );
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    let LogicalPlan::Join { left, right, .. } = &**input else {
        panic!("Join ではない");
    };
    assert!(
        matches!(**left, LogicalPlan::Filter { .. }),
        "左側にフィルタが押し下げられる"
    );
    assert!(
        matches!(**right, LogicalPlan::Scan { .. }),
        "右側には条件がないのでフィルタを足さない"
    );

    // 両側を参照する条件は結合の上に残す
    let optimized = assert_same_as_unoptimized(
        "SELECT events.id FROM events JOIN labels ON events.id = labels.id WHERE events.id < 4 AND events.kind = labels.label",
    );
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    let LogicalPlan::Filter { input, .. } = &**input else {
        panic!("両側の条件は Join の上に残る");
    };
    let LogicalPlan::Join { left, .. } = &**input else {
        panic!("Join ではない");
    };
    assert!(
        matches!(**left, LogicalPlan::Filter { .. }),
        "片側の条件は左側に押し下げられる"
    );
}

#[test]
fn outer_join_filter_stays_above_the_join() {
    // 外部結合では、枝刈りに条件を使っても、行のフィルタは結合の上に残す
    let optimized = assert_same_as_unoptimized(
        "SELECT events.id FROM events LEFT JOIN labels ON events.id = labels.id WHERE labels.id IS NULL",
    );
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    let LogicalPlan::Filter { input, .. } = &**input else {
        panic!("Filter が Join の上に残る");
    };
    let LogicalPlan::Join { left, right, .. } = &**input else {
        panic!("Join ではない");
    };
    assert!(
        matches!(**left, LogicalPlan::Scan { .. }),
        "左側にフィルタを押し下げない"
    );
    assert!(
        matches!(**right, LogicalPlan::Scan { .. }),
        "右側にフィルタを押し下げない"
    );
}

#[test]
fn outer_join_pushes_preserved_side_filter_below_the_join() {
    // LEFT JOIN では左側だけを参照する条件を左側の入力へ押し下げる
    let sql = "SELECT events.id FROM events LEFT JOIN labels ON events.id = labels.id WHERE events.id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    let LogicalPlan::Join { left, right, .. } = &**input else {
        panic!("Filter が消えて Join が Project の直下にある");
    };
    assert!(
        matches!(**left, LogicalPlan::Filter { .. }),
        "左側にフィルタが押し下げられる"
    );
    assert!(
        matches!(**right, LogicalPlan::Scan { .. }),
        "右側には条件がないのでフィルタを足さない"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "events に枝刈り条件が付く"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 2, "条件を満たす左側の行だけが残る");

    // RIGHT JOIN では右側だけを参照する条件を右側の入力へ押し下げる
    let sql = "SELECT labels.id FROM events RIGHT JOIN labels ON events.id = labels.id WHERE labels.id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    let LogicalPlan::Join { left, right, .. } = &**input else {
        panic!("Filter が消えて Join が Project の直下にある");
    };
    assert!(
        matches!(**left, LogicalPlan::Scan { .. }),
        "左側には条件がないのでフィルタを足さない"
    );
    assert!(
        matches!(**right, LogicalPlan::Filter { .. }),
        "右側にフィルタが押し下げられる"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 2, "条件を満たす右側の行だけが残る");

    // 保持されない側の条件は結合の上に残る
    let sql = "SELECT events.id FROM events LEFT JOIN labels ON events.id = labels.id WHERE labels.label = 'one'";
    let optimized = assert_same_as_unoptimized(sql);
    let LogicalPlan::Project { input, .. } = &optimized.plan.plan else {
        panic!("Project ではない");
    };
    assert!(
        matches!(**input, LogicalPlan::Filter { .. }),
        "右側の条件は Join の上に残る"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 1, "一致した行だけが残る");
}

#[test]
fn cross_join_reads_no_columns_from_the_right_side() {
    // 右側のカラムを使わない CROSS JOIN では、右側は行数だけを読む
    let optimized = assert_same_as_unoptimized("SELECT events.id FROM events CROSS JOIN labels");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&Vec::new()),
        "labels はカラムを読まない"
    );
    let (result, _) = run_optimized("SELECT events.id FROM events CROSS JOIN labels");
    assert_eq!(result.row_count, 20, "5 行と 4 行の直積");
}

#[test]
fn union_all_can_drop_columns_but_distinct_cannot() {
    // UNION ALL は不要なカラムを落とせる
    let optimized = assert_same_as_unoptimized(
        "SELECT id FROM (SELECT id, kind FROM events UNION ALL SELECT id, label FROM labels) AS t",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0]),
        "labels は id だけを読む"
    );

    // UNION は重複を判定するため、外側が使わないカラムも残す
    let optimized = assert_same_as_unoptimized(
        "SELECT id FROM (SELECT id, kind FROM events UNION SELECT id, label FROM labels) AS t",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0, 1]),
        "events は id と kind を読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0, 1]),
        "labels は id と label を読む"
    );
    let (result, _) = run_optimized(
        "SELECT id FROM (SELECT id, kind FROM events UNION SELECT id, label FROM labels) AS t",
    );
    assert_eq!(result.row_count, 9, "2 列で重複を判定する");
}

#[test]
fn distinct_on_keeps_keys_and_order_by_columns() {
    // DISTINCT ON は重複判定のキーと並び替えに使うカラムをスキャンから落とさない
    let optimized =
        assert_same_as_unoptimized("SELECT DISTINCT ON (kind) id FROM events ORDER BY value DESC");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0, 1, 2]),
        "events は id と kind と value を読む"
    );

    // 使わないカラムは従来どおり落とす
    let optimized =
        assert_same_as_unoptimized("SELECT DISTINCT ON (kind) id FROM events ORDER BY kind");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0, 1]),
        "events は id と kind だけを読む"
    );
}

#[test]
fn subquery_pushdowns_projections() {
    // IN サブクエリの外側と内側で、必要なカラムだけを読む
    let optimized = assert_same_as_unoptimized(
        "SELECT id FROM events WHERE id IN (SELECT id FROM labels) AND id < 4",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0]),
        "labels は id だけを読む"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "events に枝刈り条件が付く"
    );

    // スカラーサブクエリも内側の集計に必要なカラムだけを読む
    let optimized =
        assert_same_as_unoptimized("SELECT id, (SELECT max(id) FROM labels) AS max_id FROM events");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0]),
        "labels は id だけを読む"
    );

    // EXISTS は行の有無だけを見るため、選択リストのカラムを読まない
    let optimized = assert_same_as_unoptimized(
        "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE id = 1)",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0]),
        "labels は id だけを読む"
    );
}

#[test]
fn cte_pushdowns_projections_and_multiple_references() {
    // 外側が使わない CTE のカラムを読まない
    let optimized = assert_same_as_unoptimized(
        "WITH recent AS (SELECT id, kind FROM events WHERE id < 4) SELECT id FROM recent",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "events に枝刈り条件が付く"
    );

    // 同じ CTE を 2 回参照すると、スキャンごとに必要なカラムが異なる
    let optimized = assert_same_as_unoptimized(
        "WITH e AS (SELECT id, kind FROM events) SELECT a.id, b.kind FROM e AS a JOIN e AS b ON a.id = b.id",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0, 1]),
        "テーブルの射影は和集合になる"
    );
    let scans = scan_columns_by_table(&optimized.plan);
    assert_contains(&scans, "events", &[0]);
    assert_contains(&scans, "events", &[0, 1]);
}

#[test]
fn window_pushdowns_projections_and_drops_unused_windows() {
    // ウィンドウ関数の引数と ORDER BY のカラムだけを読む
    let optimized =
        assert_same_as_unoptimized("SELECT id, sum(value) OVER (ORDER BY id) AS total FROM events");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0, 2]),
        "events は id と value を読む"
    );

    // 外側が使わないウィンドウ関数は計算しない
    let optimized = assert_same_as_unoptimized(
        "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events) AS t",
    );
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        count_windows(&optimized.plan.plan),
        0,
        "ウィンドウ関数を残さない"
    );
}

#[test]
fn derived_table_and_cte_filters_are_pushed_below_projection() {
    // 派生テーブルの外側の条件は内側の射影とスキャンへ届き、枝刈りに使える
    let sql = "SELECT id FROM (SELECT id, kind FROM events) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "派生テーブルの外側の条件が枝刈りに届く"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 2, "外側の条件で行が減る");

    // CTE でも同じく条件が内側へ届く
    let sql = "WITH recent AS (SELECT id, kind FROM events) SELECT id FROM recent WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "CTE の外側の条件が枝刈りに届く"
    );

    // 射影に計算式がある場合は、計算式の評価順序を変えないよう押し下げない
    let sql = "SELECT id FROM (SELECT id, value + 1 AS v FROM events) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_none),
        "計算式を含む射影の外側の条件は押し下げない"
    );
}

#[test]
fn set_operation_filters_are_pushed_to_both_inputs() {
    // UNION ALL と UNION の外側の条件は、左右の入力へ押し下げる
    let sql = "SELECT id FROM (SELECT id, kind FROM events UNION ALL SELECT id, label FROM labels) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&vec![0]),
        "events は id だけを読む"
    );
    assert_eq!(
        optimized.table_projections.get("labels"),
        Some(&vec![0]),
        "labels は id だけを読む"
    );
    for table in ["events", "labels"] {
        assert!(
            optimized
                .table_predicates
                .get(table)
                .is_some_and(Option::is_some),
            "{table} に枝刈り条件が届く"
        );
    }
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 4, "左右それぞれで条件を満たす行が残る");

    // UNION でも条件は左右へ届く。重複を判定するため全カラムは残る
    let sql = "SELECT id FROM (SELECT id, kind FROM events UNION SELECT id, label FROM labels) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    for table in ["events", "labels"] {
        assert_eq!(
            optimized.table_projections.get(table),
            Some(&vec![0, 1]),
            "{table} は重複の判定に全カラムを読む"
        );
        assert!(
            optimized
                .table_predicates
                .get(table)
                .is_some_and(Option::is_some),
            "{table} に枝刈り条件が届く"
        );
    }
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 4, "重複を除いた行が残る");
}

#[test]
fn sort_distinct_and_nested_filters_are_pushed_down() {
    // 並び替えと DISTINCT の外側の条件は、行の集合を変えないので内側へ移す
    let sql = "SELECT id FROM (SELECT id, value FROM events ORDER BY value) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "並び替えの外側の条件が枝刈りに届く"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 2, "条件を満たす行が残る");

    let sql = "SELECT id FROM (SELECT DISTINCT kind, id FROM events) AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "DISTINCT の外側の条件が枝刈りに届く"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 2, "条件を満たす行が残る");

    // 重なったフィルタはまとめてスキャンへ渡す
    let sql = "SELECT id FROM (SELECT id, kind FROM events WHERE kind = 'a') AS t WHERE id < 3";
    let optimized = assert_same_as_unoptimized(sql);
    assert!(
        optimized
            .table_predicates
            .get("events")
            .is_some_and(Option::is_some),
        "まとめた条件が枝刈りに届く"
    );
    let (result, _) = run_optimized(sql);
    assert_eq!(result.row_count, 1, "両方の条件を満たす行だけが残る");

    // サブクエリを含む条件は、外側のカラムの位置が変わるため射影を通して押し下げない
    assert_same_as_unoptimized(
        "SELECT id FROM (SELECT id, kind FROM events) AS t WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = t.id) ORDER BY id",
    );
}

#[test]
fn count_star_reads_no_columns() {
    // count(*) はカラムを読まない
    let optimized = assert_same_as_unoptimized("SELECT count(*) AS n FROM events");
    assert_eq!(
        optimized.table_projections.get("events"),
        Some(&Vec::new()),
        "events はカラムを読まない"
    );
}

#[test]
fn limit_pushdowns_through_projection_and_subquery() {
    // LIMIT は射影と派生テーブルを通り抜けて、スキャンの読み取り行数になる
    let optimized = assert_same_as_unoptimized("SELECT id FROM events LIMIT 5");
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&Some(5)),
        "LIMIT がスキャンへ伝わる"
    );

    let optimized = assert_same_as_unoptimized("SELECT id FROM events LIMIT 5 OFFSET 2");
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&Some(7)),
        "LIMIT と OFFSET の和が上限になる"
    );

    let optimized = assert_same_as_unoptimized("SELECT id FROM events OFFSET 2");
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&None),
        "LIMIT がない場合は上限を付けない"
    );

    let optimized = assert_same_as_unoptimized("SELECT id FROM events LIMIT 0");
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&Some(0)),
        "LIMIT 0 は 0 行になる"
    );

    let optimized =
        assert_same_as_unoptimized("SELECT id FROM (SELECT id FROM events) AS t LIMIT 5");
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&Some(5)),
        "派生テーブルを通り抜ける"
    );

    let optimized = assert_same_as_unoptimized(
        "WITH recent AS (SELECT id FROM events) SELECT id FROM recent LIMIT 5",
    );
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&Some(5)),
        "CTE を通り抜ける"
    );
}

#[test]
fn limit_pushdown_stops_at_blocking_operators() {
    // 行数が変わる節を通り抜けない
    for sql in [
        "SELECT id FROM events WHERE id > 1 LIMIT 5",
        "SELECT id FROM events ORDER BY id LIMIT 5",
        "SELECT DISTINCT id FROM events LIMIT 5",
    ] {
        let optimized = assert_same_as_unoptimized(sql);
        assert_eq!(
            optimized.table_row_limits.get("events"),
            Some(&None),
            "行数を変える節では上限を付けない: {sql}"
        );
    }

    // 同じテーブルに上限のないスキャンが 1 つでもあれば、テーブルの上限は付けない
    let optimized = assert_same_as_unoptimized(
        "SELECT a.id FROM (SELECT id FROM events LIMIT 5) AS a CROSS JOIN (SELECT id FROM events) AS b",
    );
    assert_eq!(
        optimized.table_row_limits.get("events"),
        Some(&None),
        "上限のないスキャンがあればテーブルの上限は付けない"
    );
}

#[test]
fn correlated_subqueries_keep_outer_columns() {
    // 相関サブクエリが参照する外側のカラムは、選択しなくてもスキャンに残る
    let optimized = assert_same_as_unoptimized(
        "SELECT kind FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) ORDER BY kind",
    );
    let scans = scan_columns_by_table(&optimized.plan);
    let events_scans = scans.get("events").expect("events のスキャンがある");
    assert!(
        events_scans
            .iter()
            .any(|columns| columns.contains(&0) && columns.contains(&1)),
        "外側の events のスキャンに id と kind が残る"
    );

    // IN サブクエリでも外側のカラムが残る
    let optimized = assert_same_as_unoptimized(
        "SELECT kind FROM events WHERE id IN (SELECT labels.id FROM labels WHERE labels.id = events.id) ORDER BY kind",
    );
    let scans = scan_columns_by_table(&optimized.plan);
    let events_scans = scans.get("events").expect("events のスキャンがある");
    assert!(
        events_scans
            .iter()
            .any(|columns| columns.contains(&0) && columns.contains(&1)),
        "IN サブクエリでも外側の id が残る"
    );

    // 入れ子の相関サブクエリでも外側のカラムが残る
    let optimized = assert_same_as_unoptimized(
        "SELECT kind FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id AND EXISTS (SELECT 1 FROM events AS e2 WHERE e2.id = events.id)) ORDER BY kind",
    );
    let scans = scan_columns_by_table(&optimized.plan);
    let events_scans = scans.get("events").expect("events のスキャンがある");
    assert!(
        events_scans
            .iter()
            .any(|columns| columns.contains(&0) && columns.contains(&1)),
        "入れ子の相関サブクエリでも外側の id と kind が残る"
    );

    // 集計の引数の中の相関サブクエリでも外側のカラムが残る
    let optimized = assert_same_as_unoptimized(
        "SELECT sum((SELECT count(*) FROM labels WHERE labels.id = events.id)) AS total FROM events",
    );
    let scans = scan_columns_by_table(&optimized.plan);
    let events_scans = scans.get("events").expect("events のスキャンがある");
    assert!(
        events_scans.iter().any(|columns| columns.contains(&0)),
        "集計の引数の相関サブクエリでも外側の id が残る"
    );

    // ORDER BY の相関サブクエリでも外側のカラムが残る
    assert_same_as_unoptimized(
        "SELECT kind FROM events ORDER BY (SELECT count(*) FROM labels WHERE labels.id = events.id), kind",
    );

    // WHERE の相関サブクエリと GROUP BY を組み合わせても外側のカラムが残る
    assert_same_as_unoptimized(
        "SELECT kind, count(*) AS n FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) GROUP BY kind ORDER BY kind",
    );
}

#[test]
fn syntax_extensions_keep_results_after_optimization() {
    // GROUP BY ALL、ORDER BY ALL、UNPIVOT は最適化の前後で同じ結果になる
    for sql in [
        "SELECT kind, count(*) AS n FROM events GROUP BY ALL ORDER BY kind",
        "SELECT id, kind FROM events ORDER BY ALL DESC",
        "UNPIVOT events ON value, score INTO NAME metric VALUE amount ORDER BY id, metric",
        "UNPIVOT events ON value, score INTO NAME metric VALUE amount ORDER BY ALL LIMIT 4",
    ] {
        assert_same_as_unoptimized(sql);
    }
}

#[test]
fn optimize_is_idempotent_for_complex_plans() {
    // 複雑なプランでも 2 回の最適化で結果が変わらない
    for sql in [
        "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id < 3",
        "SELECT id FROM events WHERE id IN (SELECT id FROM labels) AND id < 4",
        "WITH recent AS (SELECT id, kind FROM events WHERE id < 4) SELECT id FROM recent",
        "SELECT id FROM (SELECT id, kind FROM events) AS t WHERE id < 3",
        "WITH recent AS (SELECT id, kind FROM events) SELECT id FROM recent WHERE id < 3",
        "SELECT id FROM (SELECT id, kind FROM events UNION ALL SELECT id, label FROM labels) AS t WHERE id < 3",
        "SELECT id, sum(value) OVER (ORDER BY id) AS total FROM events",
        "SELECT DISTINCT ON (kind) id FROM events ORDER BY value DESC",
        "SELECT id FROM events QUALIFY row_number() OVER (ORDER BY id) <= 2 ORDER BY id",
        "UNPIVOT events ON value, score INTO NAME metric VALUE amount ORDER BY ALL LIMIT 4",
    ] {
        let catalog = [events_schema(), labels_schema()];
        let statement = parse(sql).expect("解析できる");
        let plan = bind_catalog(&catalog, &statement).expect("束縛できる");
        let once = optimize_plan(&plan);
        let twice = optimize_plan(&once.plan);
        assert_eq!(once, twice, "繰り返しても同じ: {sql}");
    }
}

#[test]
fn try_cast_survives_optimization() {
    // TRY_CAST は最適化後も変換失敗を NULL にする。CAST へ置き換わない
    assert_same_as_unoptimized("SELECT TRY_CAST(kind AS INTEGER) AS v FROM events ORDER BY id");
}

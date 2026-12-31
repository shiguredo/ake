//! SQL エンジンの、入力の渡し方によるピークメモリの違いを計測する。
//!
//! 単一テーブルのクエリを、入力の全バッチを渡す方法と、バッチを 1 つずつ
//! 渡す方法で実行し、データセットを除いた追加のピークメモリを比べる。

use std::time::Instant;

use ake_sql::executor::{StreamingQuery, execute_with_tables, is_streamable_plan};
use ake_sql::optimize::optimize_plan;
use ake_sql_bench::{bound_plan, dataset, input_for_optimized};
use peak_alloc::PeakAlloc;

#[global_allocator]
static PEAK_ALLOC: PeakAlloc = PeakAlloc;

/// 計測するクエリ。単一テーブルでストリーミングできるものだけを使う。
const QUERIES: &[(&str, &str)] = &[
    ("count_star", "SELECT count(*) AS n FROM events"),
    (
        "aggregate_simple",
        "SELECT kind, count(*) AS n FROM events GROUP BY kind ORDER BY kind",
    ),
    (
        "projection_simple",
        "SELECT id, kind FROM events WHERE id < 20000",
    ),
    (
        "window",
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE id < 20000",
    ),
    (
        "window_sum",
        "SELECT id, sum(value) OVER (ORDER BY id) AS total FROM events WHERE id < 20000",
    ),
    (
        "order_by_limit",
        "SELECT id, value FROM events ORDER BY value DESC LIMIT 10",
    ),
];

fn main() {
    let tables = dataset(100_000, 20_000, 10, 4);
    println!("query\tpath\trows\telapsed_ms\tbaseline_bytes\tpeak_bytes\textra_peak_bytes");
    for (name, sql) in QUERIES {
        let plan = bound_plan(sql);
        let optimized = optimize_plan(&plan);
        assert!(
            is_streamable_plan(&optimized.plan.plan),
            "query must be streamable: {name}"
        );
        let projection = optimized
            .table_projections
            .get("events")
            .cloned()
            .unwrap_or_default();

        // 入力の全バッチを先に作る
        let baseline = PEAK_ALLOC.current_usage();
        PEAK_ALLOC.reset_peak_usage();
        let started_at = Instant::now();
        let input = input_for_optimized(&tables, &optimized);
        let materialized = execute_with_tables(&optimized.plan, input).expect("query must execute");
        let elapsed_ms = started_at.elapsed().as_secs_f64() * 1000.0;
        let peak = PEAK_ALLOC.peak_usage();
        let materialized_rows = materialized.row_count;
        let materialized_names: Vec<String> = materialized
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        println!(
            "{name}\tmaterialized\t{}\t{elapsed_ms:.3}\t{baseline}\t{peak}\t{}",
            materialized_rows,
            peak.saturating_sub(baseline)
        );
        // 次の計測の基準に結果が残らないようにする
        drop(materialized);

        // バッチを 1 つずつ作り、実行器へ渡しては捨てる
        let baseline = PEAK_ALLOC.current_usage();
        PEAK_ALLOC.reset_peak_usage();
        let started_at = Instant::now();
        let mut streaming = StreamingQuery::new(&optimized.plan, projection.clone())
            .expect("streaming query must be created");
        for batch in tables.get("events").expect("events must exist") {
            let projected = batch
                .select_columns(&projection)
                .expect("projection must be valid");
            streaming.push(projected).expect("batch must be accepted");
        }
        let streamed = streaming.finish().expect("query must finish");
        let elapsed_ms = started_at.elapsed().as_secs_f64() * 1000.0;
        let peak = PEAK_ALLOC.peak_usage();
        println!(
            "{name}\tstreaming\t{}\t{elapsed_ms:.3}\t{baseline}\t{peak}\t{}",
            streamed.row_count,
            peak.saturating_sub(baseline)
        );
        assert_eq!(
            streamed.row_count, materialized_rows,
            "row count must match: {name}"
        );
        assert_eq!(
            streamed
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<String>>(),
            materialized_names,
            "column names must match: {name}"
        );
        drop(streamed);
    }
}

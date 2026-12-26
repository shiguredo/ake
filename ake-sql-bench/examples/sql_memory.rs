//! SQL エンジンのピークメモリを計測する。
//!
//! 最適化前のプランと最適化後のプランを同じデータで実行し、入力のサイズと実行中の
//! 追加のピークメモリを比べる。

use std::time::Instant;

use ake_sql::executor::{QueryInput, execute_with_tables};
use ake_sql::optimize::optimize_plan;
use ake_sql::plan::QueryPlan;
use ake_sql_bench::{QUERIES, bound_plan, dataset, input_for_optimized, input_for_unoptimized};
use peak_alloc::PeakAlloc;

#[global_allocator]
static PEAK_ALLOC: PeakAlloc = PeakAlloc;

/// 1 つのクエリを実行し、計測結果を表示する。
fn measure(name: &str, plan_name: &str, plan: &QueryPlan, input: &QueryInput) {
    // 入力の複製は計測の外側で行い、実行中の追加のピークだけを見る
    let input = input.clone();
    let baseline = PEAK_ALLOC.current_usage();
    PEAK_ALLOC.reset_peak_usage();
    let started_at = Instant::now();
    let result = execute_with_tables(plan, input).expect("query must execute");
    let elapsed_ms = started_at.elapsed().as_secs_f64() * 1000.0;
    let peak = PEAK_ALLOC.peak_usage();
    println!(
        "{name}\t{plan_name}\t{}\t{elapsed_ms:.3}\t{baseline}\t{peak}\t{}",
        result.row_count,
        peak.saturating_sub(baseline)
    );
}

fn main() {
    let tables = dataset(100_000, 20_000, 10, 4);
    println!("query\tplan\trows\telapsed_ms\tbaseline_bytes\tpeak_bytes\textra_peak_bytes");
    for query in QUERIES {
        let plan = bound_plan(query.sql);
        let optimized = optimize_plan(&plan);
        let unoptimized_input = input_for_unoptimized(&tables);
        let optimized_input = input_for_optimized(&tables, &optimized);
        measure(query.name, "unoptimized", &plan, &unoptimized_input);
        measure(query.name, "optimized", &optimized.plan, &optimized_input);
    }
}

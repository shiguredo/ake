//! SQL エンジンの実行時間を計測する。
//!
//! 最適化前のプランと最適化後のプランを同じデータで実行し、射影と枝刈りの効果を
//! 含めて比較する。入力の複製は計測の外側で行う。

use std::hint::black_box;
use std::time::Duration;

use ake_sql::executor::execute_with_tables;
use ake_sql::optimize::optimize_plan;
use ake_sql_bench::{QUERIES, bound_plan, dataset, input_for_optimized, input_for_unoptimized};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};

/// 実行時間を計測する。
fn bench_execute(criterion: &mut Criterion) {
    let tables = dataset(10_000, 2_000, 10, 4);
    let mut group = criterion.benchmark_group("execute");
    for query in QUERIES {
        let plan = bound_plan(query.sql);
        let optimized = optimize_plan(&plan);
        let unoptimized_input = input_for_unoptimized(&tables);
        let optimized_input = input_for_optimized(&tables, &optimized);
        group.bench_function(format!("{}_unoptimized", query.name), |bencher| {
            bencher.iter_batched(
                || unoptimized_input.clone(),
                |input| {
                    black_box(
                        execute_with_tables(&plan, input).expect("unoptimized query must execute"),
                    );
                },
                BatchSize::LargeInput,
            );
        });
        group.bench_function(format!("{}_optimized", query.name), |bencher| {
            bencher.iter_batched(
                || optimized_input.clone(),
                |input| {
                    black_box(
                        execute_with_tables(&optimized.plan, input)
                            .expect("optimized query must execute"),
                    );
                },
                BatchSize::LargeInput,
            );
        });
    }
    group.finish();
}

/// 最適化の時間を計測する。
fn bench_optimize(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("optimize");
    for query in QUERIES {
        let plan = bound_plan(query.sql);
        group.bench_function(query.name, |bencher| {
            bencher.iter(|| black_box(optimize_plan(black_box(&plan))));
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(10)
        .measurement_time(Duration::from_secs(2));
    targets = bench_execute, bench_optimize
}
criterion_main!(benches);

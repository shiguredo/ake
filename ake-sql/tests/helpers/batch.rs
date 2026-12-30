//! 入力バッチの分割とストリーミング実行で結果が変わらないことを検証するテストヘルパー。
//!
//! 実行器はバッチ単位で処理するため、同じ行がどのバッチに属するかによって結果が
//! 変わってはならない。各テストが入力行を 1 バッチで渡すだけでなく、1 行ずつや
//! 2 行ずつ、空バッチを挟んだ分割でも同じ結果になることをここで確かめる。
//! 単一テーブルのストリーミング対象のプランは `StreamingQuery` でも同じ結果になることを
//! 確かめる。

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::exec_error::ExecError;
use ake_sql::executor::{
    QueryInput, QueryResult, StreamingQuery, execute_with_tables, is_streamable_plan,
};
use ake_sql::optimize::optimize_plan;
use ake_sql::plan::{LogicalPlan, QueryPlan};
use ake_sql::value::Value;

/// バッチ列の分割のしかた。
#[derive(Debug, Clone, Copy)]
enum SplitMode {
    /// 1 行ずつに分ける。
    SingleRow,
    /// 2 行ずつに分ける。
    TwoRows,
    /// 1 行ずつに分け、それぞれの後ろに空バッチを挟む。
    SingleRowWithEmpty,
    /// 元の各バッチの前後に空バッチを挟む。
    EmptyAtEdges,
}

impl SplitMode {
    /// 検証の失敗メッセージに出す日本語の説明。
    fn description(self) -> &'static str {
        match self {
            Self::SingleRow => "1 行ずつ",
            Self::TwoRows => "2 行ずつ",
            Self::SingleRowWithEmpty => "1 行ずつと空バッチ",
            Self::EmptyAtEdges => "前後の空バッチ",
        }
    }
}

/// バッチ列を指定の分割のしかたで分ける。
///
/// バッチ列が空の場合は、空のまま返す。行が 0 件のバッチしかない場合は、空バッチを
/// 1 つ置き換える。入力ファイルがない場合にスキャン層が空バッチを渡すことに対応する。
fn split_batches(batches: &[Batch], mode: SplitMode) -> Vec<Batch> {
    let mut result = Vec::new();
    match mode {
        SplitMode::SingleRow => {
            for batch in batches {
                for index in 0..batch.num_rows {
                    result.push(
                        batch
                            .take_rows(&[index])
                            .expect("バッチの範囲内の行を選べる"),
                    );
                }
            }
        }
        SplitMode::TwoRows => {
            for batch in batches {
                let mut start = 0;
                while start < batch.num_rows {
                    let end = (start + 2).min(batch.num_rows);
                    let indices: Vec<usize> = (start..end).collect();
                    result.push(
                        batch
                            .take_rows(&indices)
                            .expect("バッチの範囲内の行を選べる"),
                    );
                    start = end;
                }
            }
        }
        SplitMode::SingleRowWithEmpty => {
            for batch in batches {
                if batch.num_rows == 0 {
                    result.push(batch.take_rows(&[]).expect("空バッチを作れる"));
                    continue;
                }
                for index in 0..batch.num_rows {
                    result.push(
                        batch
                            .take_rows(&[index])
                            .expect("バッチの範囲内の行を選べる"),
                    );
                    result.push(batch.take_rows(&[]).expect("空バッチを作れる"));
                }
            }
        }
        SplitMode::EmptyAtEdges => {
            for batch in batches {
                result.push(batch.take_rows(&[]).expect("空バッチを作れる"));
                result.push(batch.clone());
                result.push(batch.take_rows(&[]).expect("空バッチを作れる"));
            }
        }
    }
    // 行が 0 件のバッチは、空バッチ 1 つとして扱う。
    if result.is_empty()
        && let Some(batch) = batches.first()
    {
        result.push(batch.take_rows(&[]).expect("空バッチを作れる"));
    }
    result
}

/// 2 つの実行結果が同じであることを確かめる。
///
/// 成功同士なら結果全体を、失敗同士ならエラーの種類と説明を比べる。成否が異なる場合は
/// テストの失敗として扱う。
fn assert_same(
    expected: &Result<QueryResult, ExecError>,
    actual: &Result<QueryResult, ExecError>,
    context: &str,
) {
    match (expected, actual) {
        (Ok(expected), Ok(actual)) => {
            assert_results_same(expected, actual, context);
        }
        (Err(expected), Err(actual)) => {
            assert_eq!(
                actual.kind, expected.kind,
                "入力バッチの分割で実行エラーの種類が一致する: {context}"
            );
            assert_eq!(
                actual.message, expected.message,
                "入力バッチの分割で実行エラーの説明が一致する: {context}"
            );
        }
        (expected, actual) => {
            panic!(
                "入力バッチの分割で実行の成否が変わった: {context}\nexpected={expected:?}\nactual={actual:?}"
            );
        }
    }
}

/// 2 つの結果の列名・型・行の多重集合が同じであることを確かめる。
///
/// `ORDER BY` がない問い合わせでは行の順序が保証されないため、バッチの分割で
/// 行の順序が入れ替わっても同じ結果とみなす。行の比較には値のデバッグ表現を使う。
fn assert_results_same(expected: &QueryResult, actual: &QueryResult, context: &str) {
    assert_eq!(
        actual.row_count, expected.row_count,
        "入力バッチの分割で行数が一致する: {context}"
    );
    assert_eq!(
        actual.columns.len(),
        expected.columns.len(),
        "入力バッチの分割で列数が一致する: {context}"
    );
    for (index, (expected_column, actual_column)) in
        expected.columns.iter().zip(&actual.columns).enumerate()
    {
        assert_eq!(
            actual_column.name, expected_column.name,
            "入力バッチの分割で列 {index} の名前が一致する: {context}"
        );
        assert_eq!(
            actual_column.data_type, expected_column.data_type,
            "入力バッチの分割で列 {index} の型が一致する: {context}"
        );
    }
    let mut expected_rows: Vec<String> = (0..expected.row_count)
        .map(|row| {
            let values: Vec<&Value> = expected
                .columns
                .iter()
                .map(|column| &column.values[row])
                .collect();
            format!("{values:?}")
        })
        .collect();
    let mut actual_rows: Vec<String> = (0..actual.row_count)
        .map(|row| {
            let values: Vec<&Value> = actual
                .columns
                .iter()
                .map(|column| &column.values[row])
                .collect();
            format!("{values:?}")
        })
        .collect();
    expected_rows.sort();
    actual_rows.sort();
    assert_eq!(
        actual_rows, expected_rows,
        "入力バッチの分割で行の内容が一致する: {context}"
    );
}

/// プランを実行し、入力の分割とストリーミングで結果が変わらないことを確かめる。
///
/// 1 バッチで実行した結果を返す。実行が失敗する場合は、エラーをそのまま返す。
/// テーブルごとに、1 行ずつ、2 行ずつ、空バッチを挟む分割で `execute_with_tables` を
/// 呼び、1 バッチの結果と一致することを確かめる。複数テーブルを読む場合は、すべての
/// テーブルを同時に 1 行ずつへ分割した場合も確かめる。
///
/// ストリーミング対象のプランであれば、最適化したプランへスキャンのカラムを射影した
/// バッチを渡し、元のバッチと分割したバッチのそれぞれで `StreamingQuery` の結果が
/// 一致することも確かめる。
pub fn execute(
    plan: &QueryPlan,
    tables: BTreeMap<String, Vec<Batch>>,
    sql: &str,
) -> Result<QueryResult, ExecError> {
    let expected = execute_with_tables(plan, QueryInput::new(tables.clone()));

    // ORDER BY のないウィンドウ関数は入力の行順に依存する。GROUP BY やバッチの分割で
    // グループの出力順が変わり得るため、分割の前後で結果が変わらないことは確かめない
    if has_orderless_window(&plan.plan) {
        return expected;
    }

    // テーブルごとに分割のしかたを変えて、結果が変わらないことを確かめる
    for (table, batches) in &tables {
        for mode in [
            SplitMode::SingleRow,
            SplitMode::TwoRows,
            SplitMode::SingleRowWithEmpty,
            SplitMode::EmptyAtEdges,
        ] {
            let mut split = tables.clone();
            split.insert(table.clone(), split_batches(batches, mode));
            let actual = execute_with_tables(plan, QueryInput::new(split));
            assert_same(
                &expected,
                &actual,
                &format!("{sql} (テーブル={table}, 分割={})", mode.description()),
            );
        }
    }

    // 複数テーブルを読む場合は、すべてのテーブルを同時に 1 行ずつへ分割する
    if tables.len() > 1 {
        let split = tables
            .iter()
            .map(|(table, batches)| (table.clone(), split_batches(batches, SplitMode::SingleRow)))
            .collect();
        let actual = execute_with_tables(plan, QueryInput::new(split));
        assert_same(
            &expected,
            &actual,
            &format!("{sql} (全テーブルを 1 行ずつ)"),
        );
    }

    verify_streaming(plan, &tables, &expected, sql);
    expected
}

/// プランに ORDER BY のないウィンドウ関数が含まれるかどうかを返す。
fn has_orderless_window(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Window { input, windows } => {
            windows.iter().any(|window| window.order_by.is_empty()) || has_orderless_window(input)
        }
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Values { .. } => false,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Subquery { input }
        | LogicalPlan::Unnest { input, .. } => has_orderless_window(input),
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            has_orderless_window(left) || has_orderless_window(right)
        }
    }
}

/// ストリーミング対象のプランなら、分割したバッチでも `execute` と同じ結果になることを確かめる。
fn verify_streaming(
    plan: &QueryPlan,
    tables: &BTreeMap<String, Vec<Batch>>,
    expected: &Result<QueryResult, ExecError>,
    sql: &str,
) {
    if !is_streamable_plan(&plan.plan) {
        return;
    }
    let optimized = optimize_plan(plan);
    // クエリが読むテーブルだけが投影に入る。ストリーミングは単一テーブルのスキャンだけを扱う
    assert_eq!(
        optimized.table_projections.len(),
        1,
        "ストリーミング対象のプランは 1 つのテーブルだけを読む: {sql}"
    );
    let (table, projection) = optimized
        .table_projections
        .iter()
        .next()
        .expect("ストリーミング対象のプランにはテーブルの投影がある");
    let batches = tables
        .get(table)
        .expect("ストリーミング対象のテーブルにはバッチがある");
    // スキャン層と同じように、最適化したプランが読むカラムだけを射影する
    let projected: Vec<Batch> = batches
        .iter()
        .map(|batch| {
            batch
                .select_columns(projection)
                .expect("スキャンのカラムを射影できる")
        })
        .collect();

    // 元のバッチと 4 通りの分割で、ストリーミングの結果が 1 バッチの実行結果と一致することを確かめる
    let mut candidates: Vec<(String, Vec<Batch>)> =
        vec![(String::from("元のバッチ"), projected.clone())];
    for mode in [
        SplitMode::SingleRow,
        SplitMode::TwoRows,
        SplitMode::SingleRowWithEmpty,
        SplitMode::EmptyAtEdges,
    ] {
        candidates.push((
            mode.description().to_string(),
            split_batches(&projected, mode),
        ));
    }
    for (description, batches) in candidates {
        let actual = run_streaming(&optimized.plan, projection, &batches);
        assert_same(
            expected,
            &actual,
            &format!("{sql} (ストリーミング, 分割={description})"),
        );
    }
}

/// 最適化したプランを `StreamingQuery` で実行する。
fn run_streaming(
    plan: &QueryPlan,
    projection: &[usize],
    batches: &[Batch],
) -> Result<QueryResult, ExecError> {
    let mut query = StreamingQuery::new(plan, projection.to_vec())?;
    for batch in batches {
        query.push(batch.clone())?;
    }
    query.finish()
}

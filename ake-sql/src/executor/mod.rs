//! 論理プランの実行。
//!
//! スキャン層が用意した列指向バッチを受け取り、式評価、集計、並び替え、LIMIT を
//! 行う。I/O は行わない。演算子の間はバッチ単位で流し、入力を 1 つのバッチに
//! 連結しない。単一テーブルのクエリは [`StreamingQuery`] でファイルごとに
//! バッチを受け取れる。

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::Cell;

use hashbrown::HashSet;

use crate::batch::{Batch, Column};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::{
    BoundExpr, LogicalPlan, OutputColumn, QueryPlan, SetOperator, asof_join_condition,
    collect_subquery_plans, plan_contains_outer_column,
};
use crate::types::{ListElement, Type};
use crate::value::Value;

mod aggregate;
mod expression;
mod join;
mod ops;
mod row;
mod sets;
mod streaming;
mod subquery;
mod topn;
mod window;

pub use streaming::{StreamingQuery, is_streamable_plan};

use aggregate::stream_aggregate;
use expression::{ValueKey, eval_expr};
use join::{HashJoinSpec, asof_join, hash_join_condition, join_batches_into, stream_hash_join};
use ops::{
    BatchBuilder, filter_batch, project_batch, select_scan_columns, sort_batch, stream_limit,
};
use row::RowRef;
use sets::{dedup_batch, stream_except, stream_intersect, stream_union};
use topn::TopN;
use window::window_batch;

/// 出力バッチの行数の上限。
///
/// 演算子の間を流れるバッチをこの行数で区切り、中間結果が 1 つの巨大な
/// バッチになるのを防ぐ。
pub(in crate::executor) const OUTPUT_BATCH_ROWS: usize = 8192;

/// 出力バッチを受け取るコールバック。
pub(in crate::executor) type BatchSink<'a> =
    &'a mut dyn FnMut(&mut ExecContext, Batch) -> Result<(), ExecError>;

/// 結果の 1 カラム。
#[derive(Debug, Clone, PartialEq)]
pub struct ResultColumn {
    /// カラム名。
    pub name: String,
    /// カラムの型。
    pub data_type: Type,
    /// 行ごとの値。
    pub values: Vec<Value>,
}

/// クエリの結果。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryResult {
    /// 行数。
    pub row_count: usize,
    /// カラムの並び。
    pub columns: Vec<ResultColumn>,
}

/// テーブルごとの入力バッチ。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryInput {
    /// テーブル名からバッチへの対応。
    pub tables: BTreeMap<String, Vec<Batch>>,
    /// テーブル名から、バッチのカラムの順序への対応。
    ///
    /// バッチのカラムは、ここに並べたテーブルのカラム位置の順に並ぶ。空の場合は、
    /// バッチがスキャンのカラムにそのまま対応しているものとして扱う。
    pub projections: BTreeMap<String, Vec<usize>>,
}

impl QueryInput {
    /// テーブルごとのバッチから作る。
    pub fn new(tables: BTreeMap<String, Vec<Batch>>) -> Self {
        Self {
            tables,
            projections: BTreeMap::new(),
        }
    }

    /// テーブルごとのバッチと射影から作る。
    pub fn with_projections(
        tables: BTreeMap<String, Vec<Batch>>,
        projections: BTreeMap<String, Vec<usize>>,
    ) -> Self {
        Self {
            tables,
            projections,
        }
    }

    /// 1 つのテーブルのバッチから作る。
    pub fn single(table: impl Into<String>, batches: Vec<Batch>) -> Self {
        let mut tables = BTreeMap::new();
        tables.insert(table.into(), batches);
        Self::new(tables)
    }

    /// 1 つのテーブルのバッチと射影から作る。
    pub fn single_with_projection(
        table: impl Into<String>,
        batches: Vec<Batch>,
        projection: Vec<usize>,
    ) -> Self {
        let table = table.into();
        let mut tables = BTreeMap::new();
        tables.insert(table.clone(), batches);
        let mut projections = BTreeMap::new();
        projections.insert(table, projection);
        Self {
            tables,
            projections,
        }
    }
}

/// クエリを実行する。
///
/// `input` はスキャン層が用意した 1 つのテーブルの列指向バッチである。複数の
/// テーブルを読む場合は [`execute_with_tables`] を使う。
pub fn execute(plan: &QueryPlan, input: Vec<Batch>) -> Result<QueryResult, ExecError> {
    let Some(table) = first_scan_table(&plan.plan) else {
        // テーブルを読まないプランは入力なしで実行する。
        return execute_with_tables(plan, QueryInput::new(BTreeMap::new()));
    };
    execute_with_tables(plan, QueryInput::single(table, input))
}

/// 複数のテーブルのバッチを渡してクエリを実行する。
pub fn execute_with_tables(plan: &QueryPlan, input: QueryInput) -> Result<QueryResult, ExecError> {
    let mut context = ExecContext {
        input,
        remaining: scan_counts(&plan.plan),
        subqueries: BTreeMap::new(),
        subquery_correlations: BTreeMap::new(),
        outer_rows: Vec::new(),
        retain_tables: plan_contains_outer_column(&plan.plan),
    };
    let mut result = ResultBuilder::new(&plan.output_columns);
    let stop = Cell::new(false);
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| result.push(batch);
        eval_plan_into(&plan.plan, &mut context, &mut sink, &stop)?;
    }
    Ok(result.finish())
}

/// 出力バッチを結果のカラムへ積み上げる。
pub(in crate::executor) struct ResultBuilder {
    /// 結果のカラム。
    columns: Vec<ResultColumn>,
    /// 結果の行数。
    row_count: usize,
}

impl ResultBuilder {
    /// 出力カラムの定義から作る。
    pub(in crate::executor) fn new(output_columns: &[OutputColumn]) -> Self {
        Self {
            columns: output_columns
                .iter()
                .map(|output| ResultColumn {
                    name: output.name.clone(),
                    data_type: output.data_type,
                    values: Vec::new(),
                })
                .collect(),
            row_count: 0,
        }
    }

    /// バッチを結果へ追加する。
    pub(in crate::executor) fn push(&mut self, batch: Batch) -> Result<(), ExecError> {
        if batch.columns.len() < self.columns.len() {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "result has fewer columns than output columns: actual={}, expected={}",
                    batch.columns.len(),
                    self.columns.len()
                ),
            ));
        }
        let mut batch_columns = batch.columns.into_iter();
        for index in 0..self.columns.len() {
            let Some(column) = batch_columns.next() else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "result has fewer columns than output columns",
                ));
            };
            if column.data_type != self.columns[index].data_type {
                return Err(ExecError::new(
                    ExecErrorKind::Type,
                    format!(
                        "column type mismatch: column={index}, expected={}, actual={}",
                        self.columns[index].data_type, column.data_type
                    ),
                ));
            }
            self.columns[index].values.extend(column.values);
        }
        self.row_count = self.row_count.checked_add(batch.num_rows).ok_or_else(|| {
            ExecError::new(ExecErrorKind::InvalidPlan, "result row count overflow")
        })?;
        Ok(())
    }

    /// 結果を返す。
    pub(in crate::executor) fn finish(self) -> QueryResult {
        QueryResult {
            row_count: self.row_count,
            columns: self.columns,
        }
    }
}

/// 実行中のテーブル入力の状態。
pub(in crate::executor) struct ExecContext {
    /// テーブルごとのバッチ。
    pub(in crate::executor) input: QueryInput,
    /// テーブルごとの残りのスキャン回数。
    pub(in crate::executor) remaining: BTreeMap<String, usize>,
    /// サブクエリの結果のキャッシュ。
    pub(in crate::executor) subqueries: BTreeMap<(usize, usize), CachedSubquery>,
    /// サブクエリが外側の行を参照するかどうかのキャッシュ。
    ///
    /// キーは `subqueries` と同じく、サブクエリの式の位置である。
    pub(in crate::executor) subquery_correlations: BTreeMap<(usize, usize), bool>,
    /// 外側の問い合わせの行。直近の外側が末尾になる。
    pub(in crate::executor) outer_rows: Vec<Vec<Value>>,
    /// スキャンしたテーブルを消費せずに残すかどうか。
    ///
    /// 相関サブクエリを外側の行ごとに実行する場合は、同じテーブルを何度も
    /// 読み直すため、テーブルを消費しない。
    pub(in crate::executor) retain_tables: bool,
}

/// サブクエリの結果のキャッシュ。
pub(in crate::executor) enum CachedSubquery {
    /// スカラーサブクエリの値。
    Scalar(Value),
    /// IN サブクエリの値の集合と、NULL を含むかどうか。
    InSet {
        /// NULL でない値の集合。
        values: HashSet<ValueKey>,
        /// NULL を含むかどうか。
        has_null: bool,
    },
    /// EXISTS サブクエリの結果。
    Exists(bool),
}

impl ExecContext {
    /// テーブルのバッチを取り出す。
    ///
    /// 同じテーブルを複数回スキャンする場合は、後ろのスキャンのために複製する。
    fn take_batches(&mut self, table: &str) -> Result<Vec<Batch>, ExecError> {
        let remaining = self.remaining.get_mut(table).ok_or_else(|| {
            ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!("table input is missing: table={table}"),
            )
        })?;
        if *remaining == 0 {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!("table is scanned too many times: table={table}"),
            ));
        }
        *remaining -= 1;
        if self.retain_tables || *remaining > 0 {
            self.input.tables.get(table).cloned().ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!("table input is missing: table={table}"),
                )
            })
        } else {
            self.input.tables.remove(table).ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!("table input is missing: table={table}"),
                )
            })
        }
    }
}

/// プランに含まれる最初のスキャンのテーブル名を返す。
fn first_scan_table(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::Scan { table, .. } => Some(table.clone()),
        LogicalPlan::Values { .. } => None,
        LogicalPlan::Join { left, right, .. } => {
            first_scan_table(left).or_else(|| first_scan_table(right))
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            first_scan_table(left).or_else(|| first_scan_table(right))
        }
        LogicalPlan::Subquery { input } => first_scan_table(input),
        LogicalPlan::Window { input, .. } => first_scan_table(input),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Unnest { input, .. } => first_scan_table(input),
    }
}

/// テーブルごとのスキャン回数を数える。
pub(in crate::executor) fn scan_counts(plan: &LogicalPlan) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    collect_scan_counts(plan, &mut counts);
    let mut subqueries = Vec::new();
    collect_subquery_plans(plan, &mut subqueries);
    for subquery in subqueries {
        collect_scan_counts(&subquery.plan, &mut counts);
    }
    counts
}

fn collect_scan_counts(plan: &LogicalPlan, counts: &mut BTreeMap<String, usize>) {
    match plan {
        LogicalPlan::Scan { table, .. } => {
            *counts.entry(table.clone()).or_insert(0) += 1;
        }
        LogicalPlan::Values { .. } => {}
        LogicalPlan::Join { left, right, .. } => {
            collect_scan_counts(left, counts);
            collect_scan_counts(right, counts);
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            collect_scan_counts(left, counts);
            collect_scan_counts(right, counts);
        }
        LogicalPlan::Subquery { input } => collect_scan_counts(input, counts),
        LogicalPlan::Window { input, .. } => collect_scan_counts(input, counts),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Unnest { input, .. } => collect_scan_counts(input, counts),
    }
}

/// 論理プランを評価し、結果のバッチを集める。
pub(in crate::executor) fn collect_plan(
    plan: &LogicalPlan,
    context: &mut ExecContext,
    stop: &Cell<bool>,
) -> Result<Batch, ExecError> {
    let mut batches = Vec::new();
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            batches.push(batch);
            Ok(())
        };
        eval_plan_into(plan, context, &mut sink, stop)?;
    }
    Batch::concat_executor(batches)
}

/// プランが出力するカラムの数を返す。
fn plan_output_width(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Scan { columns, .. } => columns.len(),
        LogicalPlan::Values { data_types, .. } => data_types.len(),
        LogicalPlan::Join { left, right, .. } => plan_output_width(left) + plan_output_width(right),
        LogicalPlan::SetOperation { left, .. } => plan_output_width(left),
        LogicalPlan::Subquery { input } => plan_output_width(input),
        LogicalPlan::Window { input, windows } => plan_output_width(input) + windows.len(),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => plan_output_width(input),
        LogicalPlan::Unnest {
            input, ordinality, ..
        } => plan_output_width(input) + 1 + usize::from(*ordinality),
        LogicalPlan::Aggregate {
            group_by,
            aggregates,
            ..
        } => group_by.len() + aggregates.len(),
        LogicalPlan::Project { expressions, .. } => expressions.len(),
    }
}

/// 入力のバッチから、プランが出力する行数の上界を見積もる。
fn estimate_plan_rows(plan: &LogicalPlan, context: &ExecContext) -> Option<usize> {
    match plan {
        LogicalPlan::Scan { table, .. } => {
            let batches = context.input.tables.get(table)?;
            batches
                .iter()
                .try_fold(0_usize, |total, batch| total.checked_add(batch.num_rows))
        }
        LogicalPlan::Values { rows, .. } => Some(rows.len()),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Subquery { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Window { input, .. } => estimate_plan_rows(input, context),
        LogicalPlan::Unnest { .. } => None,
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => estimate_plan_rows(input, context).map(|rows| {
            let remaining = rows.saturating_sub(*offset);
            match limit {
                Some(limit) => remaining.min(*limit),
                None => remaining,
            }
        }),
        LogicalPlan::Aggregate { group_by, .. } => {
            if group_by.is_empty() {
                Some(1)
            } else {
                None
            }
        }
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => None,
    }
}

/// probe 側をバッチごとに流してよいかどうかを返す。
///
/// フィルタや集計などで行が減る場合は、入力を解放してから結合した方が
/// ピークメモリが小さいため、流さずに集める。
fn probe_can_stream(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { .. } => true,
        LogicalPlan::Project { input, .. } | LogicalPlan::Subquery { input } => {
            probe_can_stream(input)
        }
        _ => false,
    }
}

/// 論理プランを評価し、出力バッチを順にコールバックへ渡す。
pub(in crate::executor) fn eval_plan_into(
    plan: &LogicalPlan,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    if stop.get() {
        return Ok(());
    }
    match plan {
        LogicalPlan::Scan { table, columns, .. } => {
            let batches = context.take_batches(table)?;
            if batches.is_empty() {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "no input batches",
                ));
            }
            let projection = context.input.projections.get(table).cloned();
            for batch in batches {
                if stop.get() {
                    break;
                }
                // スキャンの入力は、プランの `columns` が指すカラムだけを、その順に
                // 並べたバッチである。スキャン層が射影を済ませて渡す。複数のスキャンが
                // 同じテーブルを異なる射影で読む場合は、テーブルの射影から選ぶ。
                let batch = match &projection {
                    Some(union_columns) => select_scan_columns(batch, columns, union_columns)?,
                    None => {
                        if batch.columns.len() != columns.len() {
                            return Err(ExecError::new(
                                ExecErrorKind::InvalidPlan,
                                format!(
                                    "scan column count mismatch: expected={}, actual={}",
                                    columns.len(),
                                    batch.columns.len()
                                ),
                            ));
                        }
                        batch
                    }
                };
                sink(context, batch)?;
            }
            Ok(())
        }
        LogicalPlan::Values { rows, data_types } => {
            // 行の式は空の行に対して評価する。カラム参照を持たないので、
            // ここで評価した結果をそのまま 1 つのバッチにする。
            let mut columns: Vec<Column> = data_types
                .iter()
                .map(|data_type| Column {
                    data_type: *data_type,
                    values: Vec::with_capacity(rows.len()),
                })
                .collect();
            for row in rows {
                for (index, expr) in row.iter().enumerate() {
                    columns[index]
                        .values
                        .push(eval_expr(expr, RowRef::Values(&[]), context)?);
                }
            }
            let batch = Batch::from_executor(columns, rows.len());
            sink(context, batch)?;
            Ok(())
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
        } => {
            let left_width = plan_output_width(left);
            let right_width = plan_output_width(right);
            if join_type.is_asof() {
                let condition = condition.as_ref().ok_or_else(|| {
                    ExecError::new(ExecErrorKind::InvalidPlan, "ASOF JOIN condition is missing")
                })?;
                let keys = asof_join_condition(condition, left_width)
                    .map_err(|error| ExecError::new(ExecErrorKind::InvalidPlan, error.message()))?;
                return asof_join(left, right, *join_type, &keys, context, sink, stop);
            }
            let left_estimate = estimate_plan_rows(left, context);
            let right_estimate = estimate_plan_rows(right, context);
            if let Some(condition) = condition
                && let Some((left_expr, right_expr)) = hash_join_condition(condition, left_width)
            {
                let build_left = match (left_estimate, right_estimate) {
                    (Some(left), Some(right)) => Some(left < right),
                    (Some(_), None) => Some(true),
                    (None, Some(_)) => Some(false),
                    (None, None) => None,
                };
                if let Some(build_left) = build_left {
                    let probe_plan = if build_left { right } else { left };
                    // フィルタなどで行が減る probe 側は、いったん集めて入力を解放した方が
                    // ピークメモリが小さい。スキャンと射影だけの probe 側を流す
                    if probe_can_stream(probe_plan) {
                        let spec = HashJoinSpec {
                            left_expr,
                            right_expr,
                            build_left,
                            join_type: *join_type,
                            left_width,
                            right_width,
                        };
                        return stream_hash_join(left, right, spec, context, sink, stop);
                    }
                }
            }
            let left = collect_plan(left, context, stop)?;
            if stop.get() {
                return Ok(());
            }
            let right = collect_plan(right, context, stop)?;
            if stop.get() {
                return Ok(());
            }
            join_batches_into(
                &left,
                &right,
                *join_type,
                condition.as_ref(),
                context,
                sink,
                stop,
            )
        }
        LogicalPlan::SetOperation {
            left,
            right,
            operator,
            all,
        } => match operator {
            SetOperator::Union => stream_union(left, right, *all, context, sink, stop),
            SetOperator::Intersect => stream_intersect(left, right, *all, context, sink, stop),
            SetOperator::Except => stream_except(left, right, *all, context, sink, stop),
        },
        LogicalPlan::Subquery { input } => eval_plan_into(input, context, sink, stop),
        LogicalPlan::Unnest {
            input,
            expression,
            element_type,
            ordinality,
        } => stream_unnest(
            input,
            expression,
            *element_type,
            *ordinality,
            context,
            sink,
            stop,
        ),
        LogicalPlan::Window { input, windows } => {
            let batch = collect_plan(input, context, stop)?;
            if stop.get() {
                return Ok(());
            }
            let output = window_batch(batch, windows, context)?;
            sink(context, output)
        }
        LogicalPlan::Filter { input, predicate } => {
            let mut filter_sink = |context: &mut ExecContext, batch: Batch| {
                let filtered = filter_batch(batch, predicate, context)?;
                sink(context, filtered)
            };
            eval_plan_into(input, context, &mut filter_sink, stop)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => stream_aggregate(input, group_by, aggregates, context, sink, stop),
        LogicalPlan::Having { input, predicate } => {
            let mut filter_sink = |context: &mut ExecContext, batch: Batch| {
                let filtered = filter_batch(batch, predicate, context)?;
                sink(context, filtered)
            };
            eval_plan_into(input, context, &mut filter_sink, stop)
        }
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            let mut project_sink = |context: &mut ExecContext, batch: Batch| {
                let projected = project_batch(batch, expressions, context)?;
                sink(context, projected)
            };
            eval_plan_into(input, context, &mut project_sink, stop)
        }
        LogicalPlan::Distinct { input, keys } => {
            let mut seen = HashSet::new();
            let mut distinct_sink = |context: &mut ExecContext, batch: Batch| {
                let kept = dedup_batch(batch, keys.as_deref(), &mut seen)?;
                sink(context, kept)
            };
            eval_plan_into(input, context, &mut distinct_sink, stop)
        }
        LogicalPlan::Sort { input, keys } => {
            let batch = collect_plan(input, context, stop)?;
            if stop.get() {
                return Ok(());
            }
            let sorted = sort_batch(batch, keys)?;
            sink(context, sorted)
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            // 並び替えと LIMIT が重なる場合は、上位の行だけを保持して並び替える。
            // 入力をすべて並び替えてから先頭を切り出すより、計算量とメモリが小さい
            if let LogicalPlan::Sort {
                input: sort_input,
                keys,
            } = &**input
                && let Some(limit) = *limit
                && limit > 0
                && let Some(keep) = offset.checked_add(limit)
            {
                let mut top = TopN::new(keys, keep);
                let mut seen_batch = false;
                {
                    let mut top_sink = |_: &mut ExecContext, batch: Batch| {
                        seen_batch = true;
                        top.push_batch(&batch)
                    };
                    eval_plan_into(sort_input, context, &mut top_sink, stop)?;
                }
                if stop.get() {
                    return Ok(());
                }
                let batches = top.finish(*offset, limit)?;
                if !seen_batch {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        "no input batches",
                    ));
                }
                for batch in batches {
                    sink(context, batch)?;
                    if stop.get() {
                        break;
                    }
                }
                return Ok(());
            }
            stream_limit(input, *limit, *offset, context, sink, stop)
        }
    }
}

/// 入力の行ごとにリストの要素を展開する。
fn stream_unnest(
    input: &LogicalPlan,
    expression: &BoundExpr,
    element_type: ListElement,
    ordinality: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut builder: Option<BatchBuilder> = None;
    let mut emitted = false;
    {
        let mut input_sink = |context: &mut ExecContext, batch: Batch| {
            if builder.is_none() {
                let data_types = batch
                    .columns
                    .iter()
                    .map(|column| column.data_type)
                    .chain(core::iter::once(element_type.to_type()))
                    .chain(if ordinality { Some(Type::Int64) } else { None });
                builder = Some(BatchBuilder::new(data_types));
            }
            for row_index in 0..batch.num_rows {
                if stop.get() {
                    return Ok(());
                }
                let row = RowRef::of(&batch, row_index)?;
                let value = eval_expr(expression, row, context)?;
                let Value::List { values, .. } = value else {
                    if value.is_null() {
                        continue;
                    }
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!("UNNEST requires a list: actual={}", value.data_type()),
                    ));
                };
                for (index, element) in values.into_iter().enumerate() {
                    let builder = builder
                        .as_mut()
                        .expect("unnest builder must be initialized");
                    let mut output = Vec::with_capacity(row.len() + 1 + usize::from(ordinality));
                    for column_index in 0..row.len() {
                        output.push(row.value(column_index)?.clone());
                    }
                    output.push(element);
                    if ordinality {
                        output.push(Value::Int64(i64::try_from(index + 1).map_err(|_| {
                            ExecError::new(ExecErrorKind::Overflow, "unnest ordinality overflow")
                        })?));
                    }
                    builder.push_row(output);
                    if builder.len() >= OUTPUT_BATCH_ROWS {
                        let output = builder.take_batch()?;
                        emitted = true;
                        sink(context, output)?;
                        if stop.get() {
                            return Ok(());
                        }
                    }
                }
            }
            Ok(())
        };
        eval_plan_into(input, context, &mut input_sink, stop)?;
    }
    if stop.get() {
        return Ok(());
    }
    let mut builder = builder.ok_or_else(|| {
        ExecError::new(
            ExecErrorKind::InvalidPlan,
            "UNNEST input produced no batches",
        )
    })?;
    if builder.len() > 0 || !emitted {
        sink(context, builder.take_batch()?)?;
    }
    Ok(())
}

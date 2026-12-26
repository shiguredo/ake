//! 論理プランの実行。
//!
//! スキャン層が用意した列指向バッチを受け取り、式評価、集計、並び替え、LIMIT を
//! 行う。I/O は行わない。演算子の間はバッチ単位で流し、入力を 1 つのバッチに
//! 連結しない。単一テーブルのクエリは [`StreamingQuery`] でファイルごとに
//! バッチを受け取れる。

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};

use hashbrown::{HashMap, HashSet};

use crate::aggregate::AggregateFunction;
use crate::ast::{WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunction};
use crate::batch::{Batch, Column};
use crate::decimal::Decimal;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::operator::{BinaryOp, UnaryOp};
use crate::plan::{
    AggregateCall, BoundExpr, JoinType, LogicalPlan, OutputColumn, QueryPlan, SetOperator, SortKey,
    WindowCall, WindowOrder, collect_subquery_plans, plan_contains_outer_column,
};
use crate::types::Type;
use crate::value::Value;

/// 出力バッチの行数の上限。
///
/// 演算子の間を流れるバッチをこの行数で区切り、中間結果が 1 つの巨大な
/// バッチになるのを防ぐ。
const OUTPUT_BATCH_ROWS: usize = 8192;

/// 出力バッチを受け取るコールバック。
type BatchSink<'a> = &'a mut dyn FnMut(&mut ExecContext, Batch) -> Result<(), ExecError>;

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
    let table = first_scan_table(&plan.plan)
        .ok_or_else(|| ExecError::new(ExecErrorKind::InvalidPlan, "the plan has no scan node"))?;
    execute_with_tables(plan, QueryInput::single(table, input))
}

/// 複数のテーブルのバッチを渡してクエリを実行する。
pub fn execute_with_tables(plan: &QueryPlan, input: QueryInput) -> Result<QueryResult, ExecError> {
    let mut context = ExecContext {
        input,
        remaining: scan_counts(&plan.plan),
        subqueries: BTreeMap::new(),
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
struct ResultBuilder {
    /// 結果のカラム。
    columns: Vec<ResultColumn>,
    /// 結果の行数。
    row_count: usize,
}

impl ResultBuilder {
    /// 出力カラムの定義から作る。
    fn new(output_columns: &[OutputColumn]) -> Self {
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
    fn push(&mut self, batch: Batch) -> Result<(), ExecError> {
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
    fn finish(self) -> QueryResult {
        QueryResult {
            row_count: self.row_count,
            columns: self.columns,
        }
    }
}

/// 単一テーブルのプランを、入力バッチを順に受け取りながら実行する。
///
/// スキャンしたバッチをファイルごとに渡し、実行器が処理し終えたバッチを
/// 保持しないようにするために使う。`new` に渡すプランは、スキャンの上に
/// 単項の演算子だけが並んでいる必要がある。JOIN と集合演算は扱わない。
pub struct StreamingQuery {
    /// スキャンが読むカラムの位置。
    scan_columns: Vec<usize>,
    /// スキャン層が渡すバッチのカラムの位置。
    scan_projection: Vec<usize>,
    /// スキャンの後ろに続く演算子。
    stages: Vec<Stage>,
    /// 式の評価に使う状態。
    context: ExecContext,
    /// 結果。
    result: ResultBuilder,
    /// 入力の受け付けが終わったかどうか。
    finished: bool,
    /// LIMIT に達して、これ以上入力を読まなくてよいかどうか。
    done: bool,
}

impl StreamingQuery {
    /// プランとスキャンの射影から作る。
    pub fn new(plan: &QueryPlan, scan_projection: Vec<usize>) -> Result<Self, ExecError> {
        if !is_streamable_plan(&plan.plan) {
            return Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "streaming execution supports only a single table without subqueries",
            ));
        }
        let mut stages = Vec::new();
        let scan_columns = build_streaming_stages(&plan.plan, &mut stages)?.ok_or_else(|| {
            ExecError::new(ExecErrorKind::InvalidPlan, "the plan has no scan node")
        })?;
        let context = ExecContext {
            input: QueryInput::new(BTreeMap::new()),
            remaining: BTreeMap::new(),
            subqueries: BTreeMap::new(),
            outer_rows: Vec::new(),
            retain_tables: false,
        };
        Ok(Self {
            scan_columns,
            scan_projection,
            stages,
            context,
            result: ResultBuilder::new(&plan.output_columns),
            finished: false,
            done: false,
        })
    }

    /// 入力のバッチを追加する。
    pub fn push(&mut self, batch: Batch) -> Result<(), ExecError> {
        if self.finished || self.done {
            return Ok(());
        }
        let batch = if self.scan_columns == self.scan_projection {
            batch
        } else {
            select_scan_columns(batch, &self.scan_columns, &self.scan_projection)?
        };
        self.push_stage(0, batch)
    }

    /// LIMIT に達して、これ以上入力を読まなくてよいかどうかを返す。
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// 入力を終えて、結果を返す。
    pub fn finish(mut self) -> Result<QueryResult, ExecError> {
        if self.finished {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                "streaming query is already finished",
            ));
        }
        self.finished = true;
        for index in 0..self.stages.len() {
            let stage = core::mem::replace(&mut self.stages[index], Stage::Empty);
            match stage {
                Stage::Aggregate {
                    group_by,
                    aggregates,
                    groups,
                    ..
                } => {
                    self.finish_aggregate(index, &group_by, &aggregates, groups)?;
                }
                Stage::Sort { keys, batches } => {
                    if !batches.is_empty() {
                        let batch = Batch::concat(batches)?;
                        let sorted = sort_batch(batch, &keys)?;
                        self.push_stage(index + 1, sorted)?;
                    }
                }
                Stage::Window { windows, batches } => {
                    if !batches.is_empty() {
                        let batch = Batch::concat(batches)?;
                        let output = window_batch(batch, &windows, &mut self.context)?;
                        self.push_stage(index + 1, output)?;
                    }
                }
                other => {
                    self.stages[index] = other;
                }
            }
        }
        Ok(self.result.finish())
    }

    /// 1 段へバッチを流す。
    fn push_stage(&mut self, index: usize, batch: Batch) -> Result<(), ExecError> {
        if index >= self.stages.len() {
            return self.result.push(batch);
        }
        let stage = core::mem::replace(&mut self.stages[index], Stage::Empty);
        match stage {
            Stage::Filter { predicate } => {
                let filtered = filter_batch(batch, &predicate, &mut self.context);
                self.stages[index] = Stage::Filter { predicate };
                let filtered = filtered?;
                self.push_stage(index + 1, filtered)
            }
            Stage::Project { expressions } => {
                let projected = project_batch(batch, &expressions, &mut self.context);
                self.stages[index] = Stage::Project { expressions };
                let projected = projected?;
                self.push_stage(index + 1, projected)
            }
            Stage::Aggregate {
                group_by,
                aggregates,
                initial_states,
                mut groups,
            } => {
                let updated = aggregate_update(
                    &batch,
                    &group_by,
                    &aggregates,
                    &mut self.context,
                    &mut groups,
                    &initial_states,
                );
                self.stages[index] = Stage::Aggregate {
                    group_by,
                    aggregates,
                    initial_states,
                    groups,
                };
                updated
            }
            Stage::Distinct { mut seen } => {
                let kept = dedup_batch(batch, &mut seen);
                self.stages[index] = Stage::Distinct { seen };
                let kept = kept?;
                self.push_stage(index + 1, kept)
            }
            Stage::Sort { keys, mut batches } => {
                batches.push(batch);
                self.stages[index] = Stage::Sort { keys, batches };
                Ok(())
            }
            Stage::Window {
                windows,
                mut batches,
            } => {
                batches.push(batch);
                self.stages[index] = Stage::Window { windows, batches };
                Ok(())
            }
            Stage::Limit {
                mut offset_remaining,
                mut limit_remaining,
            } => {
                if self.done {
                    self.stages[index] = Stage::Limit {
                        offset_remaining,
                        limit_remaining,
                    };
                    return Ok(());
                }
                let mut batch = batch;
                if limit_remaining == Some(0) {
                    let output = batch.slice_owned(0, Some(0))?;
                    self.stages[index] = Stage::Limit {
                        offset_remaining,
                        limit_remaining,
                    };
                    self.done = true;
                    return self.push_stage(index + 1, output);
                }
                if offset_remaining > 0 {
                    let skip = offset_remaining.min(batch.num_rows);
                    offset_remaining -= skip;
                    if skip > 0 {
                        batch = batch.slice_owned(skip, None)?;
                    }
                }
                let take = match limit_remaining {
                    Some(remaining) => remaining.min(batch.num_rows),
                    None => batch.num_rows,
                };
                let output = batch.slice_owned(0, Some(take))?;
                if let Some(remaining) = &mut limit_remaining {
                    *remaining -= take;
                }
                self.stages[index] = Stage::Limit {
                    offset_remaining,
                    limit_remaining,
                };
                self.push_stage(index + 1, output)?;
                if limit_remaining == Some(0) {
                    self.done = true;
                }
                Ok(())
            }
            Stage::Empty => self.push_stage(index + 1, batch),
        }
    }

    /// 集計の結果を、後ろの段へ流す。
    fn finish_aggregate(
        &mut self,
        index: usize,
        group_by: &[BoundExpr],
        aggregates: &[AggregateCall],
        groups: HashMap<ValueKey, Vec<AggregateState>>,
    ) -> Result<(), ExecError> {
        let data_types = group_by
            .iter()
            .map(|expression| expression.data_type())
            .chain(aggregates.iter().map(|call| call.data_type));
        let mut builder = BatchBuilder::new(data_types);
        let mut emitted = false;
        for (key, states) in groups {
            let mut values = Vec::with_capacity(key.0.len() + states.len());
            values.extend(key.0);
            for state in &states {
                values.push(state.result());
            }
            builder.push_row(values);
            if builder.len() >= OUTPUT_BATCH_ROWS {
                let batch = builder.take_batch()?;
                emitted = true;
                self.push_stage(index + 1, batch)?;
            }
        }
        if builder.len() > 0 || !emitted {
            self.push_stage(index + 1, builder.take_batch()?)?;
        }
        Ok(())
    }
}

/// 単一テーブルのプランの 1 段。
enum Stage {
    /// WHERE または HAVING のフィルタ。
    Filter { predicate: BoundExpr },
    /// 射影。
    Project { expressions: Vec<BoundExpr> },
    /// 集計。
    Aggregate {
        group_by: Vec<BoundExpr>,
        aggregates: Vec<AggregateCall>,
        initial_states: Vec<AggregateState>,
        groups: HashMap<ValueKey, Vec<AggregateState>>,
    },
    /// 重複の除去。
    Distinct { seen: HashSet<ValueKey> },
    /// 並び替え。入力を溜める。
    Sort {
        keys: Vec<SortKey>,
        batches: Vec<Batch>,
    },
    /// ウィンドウ関数。入力を溜める。
    Window {
        windows: Vec<WindowCall>,
        batches: Vec<Batch>,
    },
    /// LIMIT と OFFSET。
    Limit {
        offset_remaining: usize,
        limit_remaining: Option<usize>,
    },
    /// 入力の処理が終わった段。
    Empty,
}

/// 単一テーブルの連続した演算子だけで構成されたプランかどうかを返す。
pub fn is_streamable_plan(plan: &LogicalPlan) -> bool {
    let mut subqueries = Vec::new();
    collect_subquery_plans(plan, &mut subqueries);
    if !subqueries.is_empty() {
        return false;
    }
    is_streamable_chain(plan)
}

/// 単一テーブルの連続した演算子だけで構成されたプランかどうかを返す。
fn is_streamable_chain(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Subquery { input } => is_streamable_chain(input),
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => false,
    }
}

/// 単一テーブルのプランから、スキャンの後ろの段を組み立てる。
fn build_streaming_stages(
    plan: &LogicalPlan,
    stages: &mut Vec<Stage>,
) -> Result<Option<Vec<usize>>, ExecError> {
    match plan {
        LogicalPlan::Scan { columns, .. } => Ok(Some(columns.clone())),
        LogicalPlan::Filter { input, predicate } | LogicalPlan::Having { input, predicate } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Filter {
                predicate: predicate.clone(),
            });
            Ok(scan)
        }
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Project {
                expressions: expressions.clone(),
            });
            Ok(scan)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            let scan = build_streaming_stages(input, stages)?;
            let mut initial_states = Vec::with_capacity(aggregates.len());
            for call in aggregates {
                initial_states.push(aggregate_state(call)?);
            }
            let mut groups = HashMap::new();
            if group_by.is_empty() {
                groups.insert(ValueKey(Vec::new()), initial_states.clone());
            }
            stages.push(Stage::Aggregate {
                group_by: group_by.clone(),
                aggregates: aggregates.clone(),
                initial_states,
                groups,
            });
            Ok(scan)
        }
        LogicalPlan::Distinct { input } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Distinct {
                seen: HashSet::new(),
            });
            Ok(scan)
        }
        LogicalPlan::Sort { input, keys } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Sort {
                keys: keys.clone(),
                batches: Vec::new(),
            });
            Ok(scan)
        }
        LogicalPlan::Window { input, windows } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Window {
                windows: windows.clone(),
                batches: Vec::new(),
            });
            Ok(scan)
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Limit {
                offset_remaining: *offset,
                limit_remaining: *limit,
            });
            Ok(scan)
        }
        LogicalPlan::Subquery { input } => build_streaming_stages(input, stages),
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => Err(ExecError::new(
            ExecErrorKind::Unsupported,
            "streaming execution supports only a single table",
        )),
    }
}

/// テーブルの射影から、スキャンが読むカラムを選ぶ。
fn select_scan_columns(
    batch: Batch,
    requested: &[usize],
    union_columns: &[usize],
) -> Result<Batch, ExecError> {
    let Batch { columns, num_rows } = batch;
    let mut slots: Vec<Option<Column>> = columns.into_iter().map(Some).collect();
    let mut selected = Vec::with_capacity(requested.len());
    for table_column in requested {
        let Some(union_index) = union_columns
            .iter()
            .position(|candidate| candidate == table_column)
        else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "scan column is missing from the table projection: table_column={table_column}"
                ),
            ));
        };
        let Some(slot) = slots.get_mut(union_index) else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "table projection index is out of range: index={union_index}, columns={}",
                    union_columns.len()
                ),
            ));
        };
        let Some(column) = slot.take() else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!("scan column is requested more than once: table_column={table_column}"),
            ));
        };
        selected.push(column);
    }
    Batch::new(selected, num_rows)
}

/// 出力バッチを組み立てる。
struct BatchBuilder {
    /// 出力するカラム。
    columns: Vec<Column>,
    /// 出力する行数。
    num_rows: usize,
}

impl BatchBuilder {
    /// カラムの型から空のビルダーを作る。
    fn new(data_types: impl IntoIterator<Item = Type>) -> Self {
        Self {
            columns: data_types
                .into_iter()
                .map(|data_type| Column {
                    data_type,
                    values: Vec::new(),
                })
                .collect(),
            num_rows: 0,
        }
    }

    /// 行数を返す。
    fn len(&self) -> usize {
        self.num_rows
    }

    /// 1 行分の値を追加する。
    fn push_row(&mut self, values: impl IntoIterator<Item = Value>) {
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.values.push(value);
        }
        self.num_rows += 1;
    }

    /// 左右の行を結合した 1 行を追加する。
    fn push_joined_row(&mut self, left: &[Value], right: &[Value]) {
        for (column, value) in self.columns.iter_mut().zip(left.iter().chain(right.iter())) {
            column.values.push(value.clone());
        }
        self.num_rows += 1;
    }

    /// 左側だけの 1 行を追加し、右側を NULL で埋める。
    fn push_left_only(&mut self, left: &[Value]) {
        for (index, column) in self.columns.iter_mut().enumerate() {
            if index < left.len() {
                column.values.push(left[index].clone());
            } else {
                column.values.push(Value::Null);
            }
        }
        self.num_rows += 1;
    }

    /// 右側だけの 1 行を追加し、左側を NULL で埋める。
    fn push_right_only(&mut self, left_count: usize, right: &[Value]) {
        for (index, column) in self.columns.iter_mut().enumerate() {
            if index < left_count {
                column.values.push(Value::Null);
            } else {
                column.values.push(right[index - left_count].clone());
            }
        }
        self.num_rows += 1;
    }

    /// 貯めた行をバッチとして取り出し、ビルダーを空にする。
    fn take_batch(&mut self) -> Result<Batch, ExecError> {
        let columns = core::mem::take(&mut self.columns);
        self.columns = columns
            .iter()
            .map(|column| Column {
                data_type: column.data_type,
                values: Vec::new(),
            })
            .collect();
        let num_rows = core::mem::replace(&mut self.num_rows, 0);
        Batch::new(columns, num_rows)
    }
}

/// カラムの型から 0 行のバッチを作る。
fn empty_batch_for_types(data_types: &[Type]) -> Result<Batch, ExecError> {
    let columns = data_types
        .iter()
        .map(|data_type| Column {
            data_type: *data_type,
            values: Vec::new(),
        })
        .collect();
    Batch::new(columns, 0)
}

/// 実行中のテーブル入力の状態。
struct ExecContext {
    /// テーブルごとのバッチ。
    input: QueryInput,
    /// テーブルごとの残りのスキャン回数。
    remaining: BTreeMap<String, usize>,
    /// サブクエリの結果のキャッシュ。
    subqueries: BTreeMap<(usize, usize), CachedSubquery>,
    /// 外側の問い合わせの行。直近の外側が末尾になる。
    outer_rows: Vec<Vec<Value>>,
    /// スキャンしたテーブルを消費せずに残すかどうか。
    ///
    /// 相関サブクエリを外側の行ごとに実行する場合は、同じテーブルを何度も
    /// 読み直すため、テーブルを消費しない。
    retain_tables: bool,
}

/// サブクエリの結果のキャッシュ。
enum CachedSubquery {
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
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => first_scan_table(input),
    }
}

/// テーブルごとのスキャン回数を数える。
fn scan_counts(plan: &LogicalPlan) -> BTreeMap<String, usize> {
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
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => collect_scan_counts(input, counts),
    }
}

/// 論理プランを評価し、結果のバッチを集める。
fn collect_plan(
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
    Batch::concat(batches)
}

/// プランが出力するカラムの数を返す。
fn plan_output_width(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Scan { columns, .. } => columns.len(),
        LogicalPlan::Join { left, right, .. } => plan_output_width(left) + plan_output_width(right),
        LogicalPlan::SetOperation { left, .. } => plan_output_width(left),
        LogicalPlan::Subquery { input } => plan_output_width(input),
        LogicalPlan::Window { input, windows } => plan_output_width(input) + windows.len(),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => plan_output_width(input),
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
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Subquery { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Window { input, .. } => estimate_plan_rows(input, context),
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
fn eval_plan_into(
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
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
        } => {
            let left_width = plan_output_width(left);
            let right_width = plan_output_width(right);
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
        LogicalPlan::Distinct { input } => {
            let mut seen = HashSet::new();
            let mut distinct_sink = |context: &mut ExecContext, batch: Batch| {
                let kept = dedup_batch(batch, &mut seen)?;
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
        } => stream_limit(input, *limit, *offset, context, sink, stop),
    }
}

/// 出力バッチを流すための状態。
struct ExecEmitter<'context, 'sink> {
    /// 式の評価に使う実行の状態。
    context: &'context mut ExecContext,
    /// 出力バッチを受け取るコールバック。
    sink: BatchSink<'sink>,
    /// 実行を止めるかどうか。
    stop: &'sink Cell<bool>,
}

impl ExecEmitter<'_, '_> {
    /// バッチを出力する。
    fn emit(&mut self, batch: Batch) -> Result<(), ExecError> {
        let Self { context, sink, .. } = self;
        (**sink)(context, batch)
    }

    /// 実行を止めるかどうかを返す。
    fn is_stopped(&self) -> bool {
        self.stop.get()
    }
}

/// 結合の出力を組み立てる途中の状態。
struct JoinOutputState<'a> {
    /// 左側の行が一致したかどうか。
    matched_left: &'a mut [bool],
    /// 右側の行が一致したかどうか。
    matched_right: &'a mut [bool],
    /// 出力を組み立てるビルダー。
    builder: &'a mut BatchBuilder,
    /// 1 つ以上のバッチを出力したかどうか。
    emitted: &'a mut bool,
}

/// 結合の出力が一定行数に達していれば、バッチにして流す。
fn flush_join_output(
    builder: &mut BatchBuilder,
    emitted: &mut bool,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    if builder.len() >= OUTPUT_BATCH_ROWS {
        let batch = builder.take_batch()?;
        *emitted = true;
        emitter.emit(batch)?;
    }
    Ok(())
}

/// 2 つのバッチを結合し、出力をコールバックへ渡す。
fn join_batches_into(
    left: &Batch,
    right: &Batch,
    join_type: JoinType,
    condition: Option<&BoundExpr>,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut builder = BatchBuilder::new(
        left.columns
            .iter()
            .chain(right.columns.iter())
            .map(|column| column.data_type),
    );
    let mut matched_left = vec![false; left.num_rows];
    let mut matched_right = vec![false; right.num_rows];
    let mut emitted = false;
    let mut emitter = ExecEmitter {
        context,
        sink,
        stop,
    };
    let mut state = JoinOutputState {
        matched_left: &mut matched_left,
        matched_right: &mut matched_right,
        builder: &mut builder,
        emitted: &mut emitted,
    };
    if let Some(condition) = condition
        && let Some((left_expr, right_expr)) = hash_join_condition(condition, left.columns.len())
    {
        // 小さい側をハッシュテーブルの build 側にして、メモリ使用量を抑える
        let build_left = left.num_rows < right.num_rows;
        fill_hash_join(
            left,
            right,
            &left_expr,
            &right_expr,
            build_left,
            &mut state,
            &mut emitter,
        )?;
    } else {
        fill_nested_loop_join(left, right, condition, &mut state, &mut emitter)?;
    }
    if emitter.is_stopped() {
        return Ok(());
    }
    let JoinOutputState {
        matched_left,
        matched_right,
        builder,
        emitted,
    } = state;
    // 外側結合では、一致しなかった行を左、右の順に追加する
    if matches!(join_type, JoinType::Left | JoinType::Full) {
        for (left_index, matched) in matched_left.iter().enumerate() {
            if !matched {
                let left_row = left.row(left_index)?;
                builder.push_left_only(&left_row);
                *emitted = true;
                flush_join_output(builder, emitted, &mut emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (right_index, matched) in matched_right.iter().enumerate() {
            if !matched {
                let right_row = right.row(right_index)?;
                builder.push_right_only(left.columns.len(), &right_row);
                *emitted = true;
                flush_join_output(builder, emitted, &mut emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    // 行が 1 つもない場合でも、出力の型を伝えるために空のバッチを渡す
    if builder.len() > 0 || !*emitted {
        emitter.emit(builder.take_batch()?)?;
    }
    Ok(())
}

/// ハッシュ結合の仕様。
struct HashJoinSpec {
    /// 左側のキー。
    left_expr: BoundExpr,
    /// 右側のキー。
    right_expr: BoundExpr,
    /// 左側を build 側にするかどうか。
    build_left: bool,
    /// 結合の種類。
    join_type: JoinType,
    /// 左側のカラム数。
    left_width: usize,
    /// 右側のカラム数。
    right_width: usize,
}

/// ハッシュ結合の build 側を集め、probe 側をバッチごとに流す。
fn stream_hash_join(
    left: &LogicalPlan,
    right: &LogicalPlan,
    spec: HashJoinSpec,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let HashJoinSpec {
        left_expr,
        right_expr,
        build_left,
        join_type,
        left_width,
        right_width,
    } = spec;
    let (build_plan, probe_plan, build_expr, probe_expr, build_width, probe_width) = if build_left {
        (
            left,
            right,
            &left_expr,
            &right_expr,
            left_width,
            right_width,
        )
    } else {
        (
            right,
            left,
            &right_expr,
            &left_expr,
            right_width,
            left_width,
        )
    };
    let build = collect_plan(build_plan, context, stop)?;
    if stop.get() {
        return Ok(());
    }
    if build.columns.len() != build_width {
        return Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            format!(
                "join build column count mismatch: expected={build_width}, actual={}",
                build.columns.len()
            ),
        ));
    }
    let mut map: HashMap<ValueKey, Vec<usize>> = HashMap::new();
    for build_index in 0..build.num_rows {
        let row = build.row(build_index)?;
        let key = eval_expr(build_expr, &row, context)?;
        if key.is_null() {
            continue;
        }
        map.entry(ValueKey(vec![key]))
            .or_default()
            .push(build_index);
    }
    let mut matched_build = vec![false; build.num_rows];
    let mut builder: Option<BatchBuilder> = None;
    let mut emitted = false;
    {
        let mut probe_sink = |context: &mut ExecContext, batch: Batch| {
            if batch.columns.len() != probe_width {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "join probe column count mismatch: expected={probe_width}, actual={}",
                        batch.columns.len()
                    ),
                ));
            }
            if builder.is_none() {
                let data_types: Vec<Type> = if build_left {
                    build
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .chain(batch.columns.iter().map(|column| column.data_type))
                        .collect()
                } else {
                    batch
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .chain(build.columns.iter().map(|column| column.data_type))
                        .collect()
                };
                builder = Some(BatchBuilder::new(data_types));
            }
            let mut matched_probe = vec![false; batch.num_rows];
            for (probe_index, probe_matched) in matched_probe.iter_mut().enumerate() {
                if stop.get() {
                    return Ok(());
                }
                let probe_row = batch.row(probe_index)?;
                let key = eval_expr(probe_expr, &probe_row, context)?;
                if key.is_null() {
                    continue;
                }
                let Some(build_indices) = map.get(&ValueKey(vec![key])) else {
                    continue;
                };
                for &build_index in build_indices {
                    let build_row = build.row(build_index)?;
                    let (left_row, right_row) = if build_left {
                        (&build_row, &probe_row)
                    } else {
                        (&probe_row, &build_row)
                    };
                    matched_build[build_index] = true;
                    *probe_matched = true;
                    let builder = builder.as_mut().expect("join builder must be initialized");
                    builder.push_joined_row(left_row, right_row);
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
            let probe_needs_unmatched = if build_left {
                matches!(join_type, JoinType::Right | JoinType::Full)
            } else {
                matches!(join_type, JoinType::Left | JoinType::Full)
            };
            if probe_needs_unmatched {
                for (probe_index, matched) in matched_probe.iter().enumerate() {
                    if *matched {
                        continue;
                    }
                    let probe_row = batch.row(probe_index)?;
                    let builder = builder.as_mut().expect("join builder must be initialized");
                    if build_left {
                        builder.push_right_only(left_width, &probe_row);
                    } else {
                        builder.push_left_only(&probe_row);
                    }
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
        eval_plan_into(probe_plan, context, &mut probe_sink, stop)?;
    }
    if stop.get() {
        return Ok(());
    }
    let mut builder = builder.ok_or_else(|| {
        ExecError::new(ExecErrorKind::InvalidPlan, "join probe produced no batches")
    })?;
    let build_needs_unmatched = if build_left {
        matches!(join_type, JoinType::Left | JoinType::Full)
    } else {
        matches!(join_type, JoinType::Right | JoinType::Full)
    };
    if build_needs_unmatched {
        for (build_index, matched) in matched_build.iter().enumerate() {
            if *matched {
                continue;
            }
            let build_row = build.row(build_index)?;
            if build_left {
                builder.push_left_only(&build_row);
            } else {
                builder.push_right_only(left_width, &build_row);
            }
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
    if builder.len() > 0 || !emitted {
        sink(context, builder.take_batch()?)?;
    }
    Ok(())
}

/// 結合の側。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinSide {
    /// 左側。
    Left,
    /// 右側。
    Right,
}

/// 結合の条件が、左側と右側の等値比較なら、左右の式を返す。
fn hash_join_condition(condition: &BoundExpr, left_len: usize) -> Option<(BoundExpr, BoundExpr)> {
    let BoundExpr::Binary {
        op: BinaryOp::Eq,
        left,
        right,
        ..
    } = condition
    else {
        return None;
    };
    match (expr_side(left, left_len), expr_side(right, left_len)) {
        (Some(JoinSide::Left), Some(JoinSide::Right)) => {
            Some(((**left).clone(), shift_expr(right, left_len)))
        }
        (Some(JoinSide::Right), Some(JoinSide::Left)) => {
            Some(((**right).clone(), shift_expr(left, left_len)))
        }
        _ => None,
    }
}

/// 式が参照するカラムが、左側だけか右側だけかを返す。
fn expr_side(expr: &BoundExpr, left_len: usize) -> Option<JoinSide> {
    let mut seen_left = false;
    let mut seen_right = false;
    if !collect_expr_side(expr, left_len, &mut seen_left, &mut seen_right) {
        return None;
    }
    match (seen_left, seen_right) {
        (true, false) => Some(JoinSide::Left),
        (false, true) => Some(JoinSide::Right),
        _ => None,
    }
}

/// 式が参照するカラムを、左右に分けて記録する。
fn collect_expr_side(
    expr: &BoundExpr,
    left_len: usize,
    seen_left: &mut bool,
    seen_right: &mut bool,
) -> bool {
    match expr {
        BoundExpr::Column { index, .. } => {
            if *index < left_len {
                *seen_left = true;
            } else {
                *seen_right = true;
            }
            true
        }
        BoundExpr::Literal { .. } => true,
        BoundExpr::Cast { expr, .. } | BoundExpr::Unary { expr, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
        }
        BoundExpr::IsNull { expr, .. } => collect_expr_side(expr, left_len, seen_left, seen_right),
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_side(left, left_len, seen_left, seen_right)
                && collect_expr_side(right, left_len, seen_left, seen_right)
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && list
                    .iter()
                    .all(|item| collect_expr_side(item, left_len, seen_left, seen_right))
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && collect_expr_side(low, left_len, seen_left, seen_right)
                && collect_expr_side(high, left_len, seen_left, seen_right)
        }
        BoundExpr::Aggregate {
            argument, filter, ..
        } => {
            let argument_valid = match argument {
                Some(argument) => collect_expr_side(argument, left_len, seen_left, seen_right),
                None => true,
            };
            let filter_valid = match filter {
                Some(filter) => collect_expr_side(filter, left_len, seen_left, seen_right),
                None => true,
            };
            argument_valid && filter_valid
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => true,
        BoundExpr::InSubquery { expr, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
        }
        BoundExpr::Window { .. } | BoundExpr::OuterColumn { .. } => true,
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            let mut valid = true;
            for (condition, result) in branches {
                valid = collect_expr_side(condition, left_len, seen_left, seen_right)
                    && collect_expr_side(result, left_len, seen_left, seen_right)
                    && valid;
            }
            if let Some(else_expr) = else_expr {
                valid = collect_expr_side(else_expr, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Coalesce { arguments, .. } => {
            let mut valid = true;
            for argument in arguments {
                valid = collect_expr_side(argument, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && collect_expr_side(pattern, left_len, seen_left, seen_right)
        }
    }
}

/// 式のカラムの位置を、指定した分だけ後ろへずらす。
fn shift_expr(expr: &BoundExpr, offset: usize) -> BoundExpr {
    match expr {
        BoundExpr::Column { index, data_type } => BoundExpr::Column {
            index: index - offset,
            data_type: *data_type,
        },
        BoundExpr::OuterColumn {
            level,
            index,
            data_type,
        } => BoundExpr::OuterColumn {
            level: *level,
            index: *index,
            data_type: *data_type,
        },
        BoundExpr::Literal { value } => BoundExpr::Literal {
            value: value.clone(),
        },
        BoundExpr::Cast { expr, to, try_cast } => BoundExpr::Cast {
            expr: Box::new(shift_expr(expr, offset)),
            to: *to,
            try_cast: *try_cast,
        },
        BoundExpr::Binary {
            op,
            left,
            right,
            result,
        } => BoundExpr::Binary {
            op: *op,
            left: Box::new(shift_expr(left, offset)),
            right: Box::new(shift_expr(right, offset)),
            result: *result,
        },
        BoundExpr::Unary { op, expr, result } => BoundExpr::Unary {
            op: *op,
            expr: Box::new(shift_expr(expr, offset)),
            result: *result,
        },
        BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
            expr: Box::new(shift_expr(expr, offset)),
            negated: *negated,
        },
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => BoundExpr::InList {
            expr: Box::new(shift_expr(expr, offset)),
            list: list.iter().map(|item| shift_expr(item, offset)).collect(),
            negated: *negated,
        },
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => BoundExpr::Between {
            expr: Box::new(shift_expr(expr, offset)),
            low: Box::new(shift_expr(low, offset)),
            high: Box::new(shift_expr(high, offset)),
            negated: *negated,
        },
        BoundExpr::Aggregate {
            index,
            function,
            argument,
            distinct,
            filter,
            data_type,
        } => BoundExpr::Aggregate {
            index: *index,
            function: *function,
            argument: argument
                .as_ref()
                .map(|argument| Box::new(shift_expr(argument, offset))),
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|filter| Box::new(shift_expr(filter, offset))),
            data_type: *data_type,
        },
        BoundExpr::Subquery {
            plan,
            data_type,
            span,
        } => BoundExpr::Subquery {
            plan: plan.clone(),
            data_type: *data_type,
            span: *span,
        },
        BoundExpr::InSubquery {
            expr,
            plan,
            negated,
            span,
        } => BoundExpr::InSubquery {
            expr: Box::new(shift_expr(expr, offset)),
            plan: plan.clone(),
            negated: *negated,
            span: *span,
        },
        BoundExpr::Exists { plan, span } => BoundExpr::Exists {
            plan: plan.clone(),
            span: *span,
        },
        BoundExpr::Window { index, data_type } => BoundExpr::Window {
            index: *index,
            data_type: *data_type,
        },
        BoundExpr::Case {
            branches,
            else_expr,
            data_type,
        } => BoundExpr::Case {
            branches: branches
                .iter()
                .map(|(condition, result)| {
                    (shift_expr(condition, offset), shift_expr(result, offset))
                })
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|else_expr| Box::new(shift_expr(else_expr, offset))),
            data_type: *data_type,
        },
        BoundExpr::Coalesce {
            arguments,
            data_type,
        } => BoundExpr::Coalesce {
            arguments: arguments
                .iter()
                .map(|argument| shift_expr(argument, offset))
                .collect(),
            data_type: *data_type,
        },
        BoundExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => BoundExpr::Like {
            expr: Box::new(shift_expr(expr, offset)),
            pattern: Box::new(shift_expr(pattern, offset)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
    }
}

/// 等値結合をハッシュ結合で実行する。
fn fill_hash_join(
    left: &Batch,
    right: &Batch,
    left_expr: &BoundExpr,
    right_expr: &BoundExpr,
    build_left: bool,
    state: &mut JoinOutputState<'_>,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    let (build_batch, build_expr, probe_batch, probe_expr) = if build_left {
        (left, left_expr, right, right_expr)
    } else {
        (right, right_expr, left, left_expr)
    };
    let mut map: HashMap<ValueKey, Vec<usize>> = HashMap::new();
    for build_index in 0..build_batch.num_rows {
        let row = build_batch.row(build_index)?;
        let key = eval_expr(build_expr, &row, emitter.context)?;
        if key.is_null() {
            continue;
        }
        map.entry(ValueKey(vec![key]))
            .or_default()
            .push(build_index);
    }
    for probe_index in 0..probe_batch.num_rows {
        if emitter.is_stopped() {
            return Ok(());
        }
        let probe_row = probe_batch.row(probe_index)?;
        let key = eval_expr(probe_expr, &probe_row, emitter.context)?;
        if key.is_null() {
            continue;
        }
        let Some(build_indices) = map.get(&ValueKey(vec![key])) else {
            continue;
        };
        for &build_index in build_indices {
            let build_row = build_batch.row(build_index)?;
            let (left_index, right_index, left_row, right_row) = if build_left {
                (build_index, probe_index, &build_row, &probe_row)
            } else {
                (probe_index, build_index, &probe_row, &build_row)
            };
            state.matched_left[left_index] = true;
            state.matched_right[right_index] = true;
            state.builder.push_joined_row(left_row, right_row);
            flush_join_output(state.builder, state.emitted, emitter)?;
            if emitter.is_stopped() {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// 等値結合でない場合の入れ子ループ結合。
fn fill_nested_loop_join(
    left: &Batch,
    right: &Batch,
    condition: Option<&BoundExpr>,
    state: &mut JoinOutputState<'_>,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    for (left_index, left_matched) in state.matched_left.iter_mut().enumerate() {
        if emitter.is_stopped() {
            return Ok(());
        }
        let left_row = left.row(left_index)?;
        for (right_index, right_matched) in state.matched_right.iter_mut().enumerate() {
            if emitter.is_stopped() {
                return Ok(());
            }
            let right_row = right.row(right_index)?;
            let matched = match condition {
                Some(condition) => {
                    let mut combined = Vec::with_capacity(left_row.len() + right_row.len());
                    combined.extend(left_row.iter().cloned());
                    combined.extend(right_row.iter().cloned());
                    matches!(
                        eval_expr(condition, &combined, emitter.context)?,
                        Value::Boolean(true)
                    )
                }
                None => true,
            };
            if matched {
                *left_matched = true;
                *right_matched = true;
                state.builder.push_joined_row(&left_row, &right_row);
                flush_join_output(state.builder, state.emitted, emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

/// 述語で行を絞り込む。
fn filter_batch(
    batch: Batch,
    predicate: &BoundExpr,
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let mut kept = Vec::with_capacity(batch.num_rows);
    for index in 0..batch.num_rows {
        let row = batch.row(index)?;
        match eval_expr(predicate, &row, context)? {
            Value::Boolean(true) => kept.push(index),
            Value::Boolean(false) | Value::Null => {}
            other => {
                return Err(ExecError::new(
                    ExecErrorKind::Type,
                    format!("predicate must be boolean: actual={}", other.data_type()),
                ));
            }
        }
    }
    batch.take_rows_owned(&kept)
}

/// 式を評価して射影する。
fn project_batch(
    batch: Batch,
    expressions: &[BoundExpr],
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let mut values: Vec<Vec<Value>> = expressions
        .iter()
        .map(|_| Vec::with_capacity(batch.num_rows))
        .collect();
    for index in 0..batch.num_rows {
        let row = batch.row(index)?;
        for (column_index, expression) in expressions.iter().enumerate() {
            values[column_index].push(eval_expr(expression, &row, context)?);
        }
    }
    let columns = expressions
        .iter()
        .zip(values)
        .map(|(expression, values)| Column {
            data_type: expression.data_type(),
            values,
        })
        .collect();
    Batch::new(columns, batch.num_rows)
}

/// ウィンドウ関数を計算し、入力のカラムの後ろに結果を追加する。
fn window_batch(
    input: Batch,
    windows: &[WindowCall],
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let num_rows = input.num_rows;
    let mut results = Vec::with_capacity(windows.len());
    for call in windows {
        let values = window_column(&input, call, context)?;
        results.push(Column {
            data_type: call.data_type,
            values,
        });
    }
    let mut columns = input.columns;
    columns.extend(results);
    Batch::new(columns, num_rows)
}

/// ウィンドウのパーティション内の 1 行。
struct WindowRow {
    /// 入力の中での行の位置。
    index: usize,
    /// ORDER BY のキーの値。
    keys: Vec<Value>,
}

/// 1 つのウィンドウ関数の結果を計算する。
fn window_column(
    input: &Batch,
    call: &WindowCall,
    context: &mut ExecContext,
) -> Result<Vec<Value>, ExecError> {
    let mut result = vec![Value::Null; input.num_rows];
    let mut partitions: HashMap<ValueKey, Vec<usize>> = HashMap::new();
    for index in 0..input.num_rows {
        let row = input.row(index)?;
        let mut key = Vec::with_capacity(call.partition_by.len());
        for expr in &call.partition_by {
            key.push(eval_expr(expr, &row, context)?);
        }
        partitions.entry(ValueKey(key)).or_default().push(index);
    }
    for indices in partitions.into_values() {
        let entries = ordered_partition(input, &indices, &call.order_by, context)?;
        compute_window_partition(input, call, &entries, &mut result, context)?;
    }
    Ok(result)
}

/// パーティションの行を ORDER BY の順に並べる。
fn ordered_partition(
    input: &Batch,
    indices: &[usize],
    order_by: &[WindowOrder],
    context: &mut ExecContext,
) -> Result<Vec<WindowRow>, ExecError> {
    let mut entries = Vec::with_capacity(indices.len());
    for &index in indices {
        let row = input.row(index)?;
        let mut keys = Vec::with_capacity(order_by.len());
        for order in order_by {
            keys.push(eval_expr(&order.expr, &row, context)?);
        }
        entries.push(WindowRow { index, keys });
    }
    if !order_by.is_empty() {
        entries.sort_by(|left, right| {
            for ((left_key, right_key), order) in left.keys.iter().zip(&right.keys).zip(order_by) {
                let ordering =
                    compare_for_sorting(left_key, right_key, order.descending, order.nulls_first);
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            Ordering::Equal
        });
    }
    Ok(entries)
}

/// ORDER BY のキーが同じピアの終わりを返す。
fn window_group_end(entries: &[WindowRow], start: usize) -> usize {
    let mut end = start + 1;
    while end < entries.len() && window_keys_equal(&entries[start].keys, &entries[end].keys) {
        end += 1;
    }
    end
}

/// ORDER BY のキーがすべて等しいかどうかを返す。
fn window_keys_equal(left: &[Value], right: &[Value]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| compare_for_grouping(left, right) == Ordering::Equal)
}

/// ウィンドウのピアグループ。
struct PeerGroups {
    /// 行の位置から、そのピアグループの先頭。
    group_starts: Vec<usize>,
    /// 行の位置から、そのピアグループの終わり (排他)。
    group_ends: Vec<usize>,
    /// 行の位置から、そのピアグループの番号。
    group_indices: Vec<usize>,
    /// ピアグループの番号から、その先頭。
    starts: Vec<usize>,
    /// ピアグループの番号から、その終わり (排他)。
    ends: Vec<usize>,
}

impl PeerGroups {
    /// パーティションの行からピアグループを作る。
    fn new(entries: &[WindowRow]) -> Self {
        let mut group_starts = vec![0; entries.len()];
        let mut group_ends = vec![0; entries.len()];
        let mut group_indices = vec![0; entries.len()];
        let mut starts = Vec::new();
        let mut ends = Vec::new();
        let mut start = 0;
        while start < entries.len() {
            let end = window_group_end(entries, start);
            let group_index = starts.len();
            starts.push(start);
            ends.push(end);
            for position in start..end {
                group_starts[position] = start;
                group_ends[position] = end;
                group_indices[position] = group_index;
            }
            start = end;
        }
        Self {
            group_starts,
            group_ends,
            group_indices,
            starts,
            ends,
        }
    }
}

/// RANGE の値の境界を探すための、数値キーの範囲。
struct RangeOrderInfo {
    /// NULL でも NaN でもないキーの先頭。
    numeric_start: usize,
    /// NULL でも NaN でもないキーの終わり (排他)。
    numeric_end: usize,
}

impl RangeOrderInfo {
    /// 並び替え済みの行から数値キーの範囲を求める。
    fn new(entries: &[WindowRow]) -> Self {
        let mut numeric_start = entries.len();
        let mut numeric_end = 0;
        for (index, entry) in entries.iter().enumerate() {
            if !range_key_is_null_or_nan(&entry.keys[0]) {
                numeric_start = numeric_start.min(index);
                numeric_end = index + 1;
            }
        }
        Self {
            numeric_start,
            numeric_end,
        }
    }
}

/// RANGE の境界の値。
enum RangeBoundary {
    /// 整数の境界。
    Integer(i128),
    /// 浮動小数点の境界。
    Float(f64),
}

/// ウィンドウの既定のフレームを返す。
fn effective_window_frame(call: &WindowCall) -> WindowFrame {
    match call.frame.as_deref() {
        Some(frame) => *frame,
        None => {
            if call.order_by.is_empty() {
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::UnboundedFollowing,
                }
            } else {
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::CurrentRow,
                }
            }
        }
    }
}

/// フレームにオフセットの指定があるかどうかを返す。
fn window_frame_has_offset(frame: &WindowFrame) -> bool {
    matches!(
        frame.start,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    ) || matches!(
        frame.end,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    )
}

/// RANGE の並び替えキーが NULL または NaN かどうかを返す。
fn range_key_is_null_or_nan(key: &Value) -> bool {
    match key {
        Value::Null => true,
        Value::Float32(value) => value.is_nan(),
        Value::Float64(value) => value.is_nan(),
        _ => false,
    }
}

/// RANGE の境界の値を求める。
fn range_boundary(
    current: &Value,
    offset: u64,
    following: bool,
    descending: bool,
) -> RangeBoundary {
    let sign = if following { 1i128 } else { -1i128 };
    let direction = if descending { -1i128 } else { 1i128 };
    let delta = sign * direction * i128::from(offset);
    match current {
        Value::Int32(value) => RangeBoundary::Integer(i128::from(*value) + delta),
        Value::Int64(value) => RangeBoundary::Integer(i128::from(*value) + delta),
        Value::Int128(value) => RangeBoundary::Integer(value.saturating_add(delta)),
        Value::Float32(value) => RangeBoundary::Float(f64::from(*value) + delta as f64),
        Value::Float64(value) => RangeBoundary::Float(*value + delta as f64),
        _ => RangeBoundary::Integer(0),
    }
}

/// 並び替えキーと RANGE の境界を比べる。
fn compare_range_key(key: &Value, boundary: &RangeBoundary) -> Ordering {
    match (key, boundary) {
        (Value::Int32(value), RangeBoundary::Integer(boundary)) => i128::from(*value).cmp(boundary),
        (Value::Int64(value), RangeBoundary::Integer(boundary)) => i128::from(*value).cmp(boundary),
        (Value::Int128(value), RangeBoundary::Integer(boundary)) => value.cmp(boundary),
        (Value::Float32(value), RangeBoundary::Float(boundary)) => {
            compare_f64(f64::from(*value), *boundary)
        }
        (Value::Float64(value), RangeBoundary::Float(boundary)) => compare_f64(*value, *boundary),
        _ => Ordering::Equal,
    }
}

/// RANGE の開始位置を二分探索で求める。
fn range_start_index(
    entries: &[WindowRow],
    info: &RangeOrderInfo,
    boundary: &RangeBoundary,
    descending: bool,
) -> usize {
    let mut low = info.numeric_start;
    let mut high = info.numeric_end;
    while low < high {
        let middle = low + (high - low) / 2;
        let ordering = compare_range_key(&entries[middle].keys[0], boundary);
        let before = if descending {
            ordering == Ordering::Greater
        } else {
            ordering == Ordering::Less
        };
        if before {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// RANGE の終了位置を二分探索で求める。
fn range_end_index(
    entries: &[WindowRow],
    info: &RangeOrderInfo,
    boundary: &RangeBoundary,
    descending: bool,
) -> isize {
    let mut low = info.numeric_start;
    let mut high = info.numeric_end;
    while low < high {
        let middle = low + (high - low) / 2;
        let ordering = compare_range_key(&entries[middle].keys[0], boundary);
        let after = if descending {
            ordering == Ordering::Less
        } else {
            ordering == Ordering::Greater
        };
        if after {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    low as isize - 1
}

/// ROWS のフレームの始まりを求める。
fn rows_frame_start(position: usize, len: usize, bound: WindowFrameBound) -> usize {
    let position = position as i128;
    let len_i128 = len as i128;
    let value = match bound {
        WindowFrameBound::UnboundedPreceding => return 0,
        WindowFrameBound::Preceding(offset) => position - i128::from(offset),
        WindowFrameBound::CurrentRow => position,
        WindowFrameBound::Following(offset) => position + i128::from(offset),
        WindowFrameBound::UnboundedFollowing => return len,
    };
    value.clamp(0, len_i128) as usize
}

/// ROWS のフレームの終わりを求める。
fn rows_frame_end(position: usize, len: usize, bound: WindowFrameBound) -> isize {
    let position = position as i128;
    let max = len as i128 - 1;
    let value = match bound {
        WindowFrameBound::UnboundedPreceding => return -1,
        WindowFrameBound::Preceding(offset) => position - i128::from(offset),
        WindowFrameBound::CurrentRow => position,
        WindowFrameBound::Following(offset) => position + i128::from(offset),
        WindowFrameBound::UnboundedFollowing => return max as isize,
    };
    value.clamp(-1, max) as isize
}

/// GROUPS のフレームの始まりを求める。
fn groups_frame_start(
    position: usize,
    len: usize,
    bound: WindowFrameBound,
    peers: &PeerGroups,
) -> usize {
    let group_index = peers.group_indices[position];
    match bound {
        WindowFrameBound::UnboundedPreceding => 0,
        WindowFrameBound::Preceding(offset) => {
            let target = group_index.saturating_sub(usize::try_from(offset).unwrap_or(usize::MAX));
            peers.starts[target]
        }
        WindowFrameBound::CurrentRow => peers.group_starts[position],
        WindowFrameBound::Following(offset) => {
            let target = group_index.saturating_add(usize::try_from(offset).unwrap_or(usize::MAX));
            if target < peers.starts.len() {
                peers.starts[target]
            } else {
                len
            }
        }
        WindowFrameBound::UnboundedFollowing => len,
    }
}

/// GROUPS のフレームの終わりを求める。
fn groups_frame_end(
    position: usize,
    len: usize,
    bound: WindowFrameBound,
    peers: &PeerGroups,
) -> isize {
    let group_index = peers.group_indices[position];
    match bound {
        WindowFrameBound::UnboundedFollowing => len as isize - 1,
        WindowFrameBound::Following(offset) => {
            let target = group_index.saturating_add(usize::try_from(offset).unwrap_or(usize::MAX));
            if target < peers.ends.len() {
                peers.ends[target] as isize - 1
            } else {
                len as isize - 1
            }
        }
        WindowFrameBound::CurrentRow => peers.group_ends[position] as isize - 1,
        WindowFrameBound::Preceding(offset) => {
            let target = usize::try_from(offset)
                .ok()
                .and_then(|offset| group_index.checked_sub(offset));
            match target {
                Some(target) => peers.ends[target] as isize - 1,
                None => -1,
            }
        }
        WindowFrameBound::UnboundedPreceding => -1,
    }
}

/// RANGE のオフセットを使うフレームの境界を求める。
fn range_frame_bounds(
    entries: &[WindowRow],
    position: usize,
    frame: &WindowFrame,
    order_by: &[WindowOrder],
    peers: &PeerGroups,
    info: &RangeOrderInfo,
) -> (usize, isize) {
    let len = entries.len();
    let descending = order_by
        .first()
        .map(|order| order.descending)
        .unwrap_or(false);
    let current = &entries[position].keys[0];
    let null_or_nan = range_key_is_null_or_nan(current);
    let start = match frame.start {
        WindowFrameBound::UnboundedPreceding => {
            if null_or_nan {
                0
            } else {
                info.numeric_start
            }
        }
        WindowFrameBound::CurrentRow => peers.group_starts[position],
        WindowFrameBound::Preceding(offset) => {
            if null_or_nan {
                peers.group_starts[position]
            } else {
                let boundary = range_boundary(current, offset, false, descending);
                range_start_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::Following(offset) => {
            if null_or_nan {
                peers.group_starts[position]
            } else {
                let boundary = range_boundary(current, offset, true, descending);
                range_start_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::UnboundedFollowing => len,
    };
    let end = match frame.end {
        WindowFrameBound::UnboundedFollowing => {
            if null_or_nan {
                len as isize - 1
            } else {
                info.numeric_end as isize - 1
            }
        }
        WindowFrameBound::CurrentRow => peers.group_ends[position] as isize - 1,
        WindowFrameBound::Preceding(offset) => {
            if null_or_nan {
                peers.group_ends[position] as isize - 1
            } else {
                let boundary = range_boundary(current, offset, false, descending);
                range_end_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::Following(offset) => {
            if null_or_nan {
                peers.group_ends[position] as isize - 1
            } else {
                let boundary = range_boundary(current, offset, true, descending);
                range_end_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::UnboundedPreceding => -1,
    };
    (start, end)
}

/// フレームの始まりと終わりを行の位置で求める。
fn window_frame_bounds(
    entries: &[WindowRow],
    position: usize,
    frame: &WindowFrame,
    order_by: &[WindowOrder],
    peers: &PeerGroups,
    range_info: Option<&RangeOrderInfo>,
) -> (usize, isize) {
    let len = entries.len();
    match frame.units {
        WindowFrameUnits::Rows => (
            rows_frame_start(position, len, frame.start),
            rows_frame_end(position, len, frame.end),
        ),
        WindowFrameUnits::Groups => (
            groups_frame_start(position, len, frame.start, peers),
            groups_frame_end(position, len, frame.end, peers),
        ),
        WindowFrameUnits::Range => {
            if window_frame_has_offset(frame) {
                match range_info {
                    Some(info) => {
                        range_frame_bounds(entries, position, frame, order_by, peers, info)
                    }
                    None => (
                        groups_frame_start(position, len, frame.start, peers),
                        groups_frame_end(position, len, frame.end, peers),
                    ),
                }
            } else {
                (
                    groups_frame_start(position, len, frame.start, peers),
                    groups_frame_end(position, len, frame.end, peers),
                )
            }
        }
    }
}

/// パーティションの 1 つ分のウィンドウ関数を計算する。
fn compute_window_partition(
    input: &Batch,
    call: &WindowCall,
    entries: &[WindowRow],
    result: &mut [Value],
    context: &mut ExecContext,
) -> Result<(), ExecError> {
    match call.function {
        WindowFunction::RowNumber => {
            for (position, entry) in entries.iter().enumerate() {
                result[entry.index] = Value::Int64(position as i64 + 1);
            }
        }
        WindowFunction::Rank | WindowFunction::DenseRank => {
            let mut group_start = 0;
            let mut dense_rank = 0i64;
            while group_start < entries.len() {
                let group_end = window_group_end(entries, group_start);
                let value = if matches!(call.function, WindowFunction::Rank) {
                    Value::Int64(group_start as i64 + 1)
                } else {
                    dense_rank += 1;
                    Value::Int64(dense_rank)
                };
                for entry in &entries[group_start..group_end] {
                    result[entry.index] = value.clone();
                }
                group_start = group_end;
            }
        }
        WindowFunction::CountStar | WindowFunction::Aggregate(_) => {
            let aggregate = match call.function {
                WindowFunction::CountStar => AggregateCall {
                    function: AggregateFunction::Count,
                    argument: None,
                    distinct: false,
                    filter: None,
                    data_type: Type::Int64,
                },
                WindowFunction::Aggregate(function) => AggregateCall {
                    function,
                    argument: call.arguments.first().cloned(),
                    distinct: false,
                    filter: None,
                    data_type: call.data_type,
                },
                _ => {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        "window aggregate function is invalid",
                    ));
                }
            };
            if call.frame.is_none() {
                let mut state = aggregate_state(&aggregate)?;
                let mut group_start = 0;
                while group_start < entries.len() {
                    let group_end = window_group_end(entries, group_start);
                    for entry in &entries[group_start..group_end] {
                        let value = match &aggregate.argument {
                            Some(argument) => {
                                let row = input.row(entry.index)?;
                                Some(eval_expr(argument, &row, context)?)
                            }
                            None => None,
                        };
                        state.update(value.as_ref())?;
                    }
                    let value = state.result();
                    for entry in &entries[group_start..group_end] {
                        result[entry.index] = value.clone();
                    }
                    group_start = group_end;
                }
            } else {
                let frame = effective_window_frame(call);
                let peers = PeerGroups::new(entries);
                let range_info =
                    if frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame) {
                        Some(RangeOrderInfo::new(entries))
                    } else {
                        None
                    };
                let fast_path = matches!(frame.start, WindowFrameBound::UnboundedPreceding)
                    && !(frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame));
                if fast_path {
                    let mut state = aggregate_state(&aggregate)?;
                    let mut next_end = 0usize;
                    for position in 0..entries.len() {
                        let (_, end) = window_frame_bounds(
                            entries,
                            position,
                            &frame,
                            &call.order_by,
                            &peers,
                            range_info.as_ref(),
                        );
                        if end >= 0 {
                            let end = end as usize;
                            while next_end <= end {
                                let entry = &entries[next_end];
                                let value = match &aggregate.argument {
                                    Some(argument) => {
                                        let row = input.row(entry.index)?;
                                        Some(eval_expr(argument, &row, context)?)
                                    }
                                    None => None,
                                };
                                state.update(value.as_ref())?;
                                next_end += 1;
                            }
                        }
                        result[entries[position].index] = state.result();
                    }
                } else {
                    for position in 0..entries.len() {
                        let (start, end) = window_frame_bounds(
                            entries,
                            position,
                            &frame,
                            &call.order_by,
                            &peers,
                            range_info.as_ref(),
                        );
                        let mut state = aggregate_state(&aggregate)?;
                        if start as isize <= end {
                            for entry in &entries[start..=end as usize] {
                                let value = match &aggregate.argument {
                                    Some(argument) => {
                                        let row = input.row(entry.index)?;
                                        Some(eval_expr(argument, &row, context)?)
                                    }
                                    None => None,
                                };
                                state.update(value.as_ref())?;
                            }
                        }
                        result[entries[position].index] = state.result();
                    }
                }
            }
        }
        WindowFunction::Lag | WindowFunction::Lead => {
            let offset = call.offset.unwrap_or(1);
            let Some(value_expr) = call.arguments.first() else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "window value argument is missing",
                ));
            };
            let mut values = Vec::with_capacity(entries.len());
            for entry in entries {
                let row = input.row(entry.index)?;
                values.push(eval_expr(value_expr, &row, context)?);
            }
            let default_expr = call.arguments.get(1);
            for (position, entry) in entries.iter().enumerate() {
                let target = if matches!(call.function, WindowFunction::Lag) {
                    position.checked_sub(offset)
                } else {
                    position
                        .checked_add(offset)
                        .filter(|target| *target < entries.len())
                };
                let value = if let Some(target) = target {
                    values[target].clone()
                } else if let Some(default_expr) = default_expr {
                    let row = input.row(entry.index)?;
                    eval_expr(default_expr, &row, context)?
                } else {
                    Value::Null
                };
                result[entry.index] = value;
            }
        }
        WindowFunction::FirstValue | WindowFunction::LastValue => {
            let Some(value_expr) = call.arguments.first() else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "window value argument is missing",
                ));
            };
            let mut values = Vec::with_capacity(entries.len());
            for entry in entries {
                let row = input.row(entry.index)?;
                values.push(eval_expr(value_expr, &row, context)?);
            }
            if call.frame.is_none() {
                let mut group_start = 0;
                while group_start < entries.len() {
                    let group_end = window_group_end(entries, group_start);
                    let value = if matches!(call.function, WindowFunction::FirstValue) {
                        values[0].clone()
                    } else {
                        values[group_end - 1].clone()
                    };
                    for entry in &entries[group_start..group_end] {
                        result[entry.index] = value.clone();
                    }
                    group_start = group_end;
                }
            } else {
                let frame = effective_window_frame(call);
                let peers = PeerGroups::new(entries);
                let range_info =
                    if frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame) {
                        Some(RangeOrderInfo::new(entries))
                    } else {
                        None
                    };
                for position in 0..entries.len() {
                    let (start, end) = window_frame_bounds(
                        entries,
                        position,
                        &frame,
                        &call.order_by,
                        &peers,
                        range_info.as_ref(),
                    );
                    let value = if start as isize <= end {
                        if matches!(call.function, WindowFunction::FirstValue) {
                            values[start].clone()
                        } else {
                            values[end as usize].clone()
                        }
                    } else {
                        Value::Null
                    };
                    result[entries[position].index] = value;
                }
            }
        }
    }
    Ok(())
}

/// 重複する行を除く。
fn dedup_batch(batch: Batch, seen: &mut HashSet<ValueKey>) -> Result<Batch, ExecError> {
    let mut kept = Vec::with_capacity(batch.num_rows);
    for index in 0..batch.num_rows {
        let row = batch.row(index)?;
        if seen.insert(ValueKey(row)) {
            kept.push(index);
        }
    }
    batch.take_rows_owned(&kept)
}

/// 集合演算の入力のカラムの型を確かめる。
struct SetSchema {
    /// 最初のバッチから決めたカラムの型。
    data_types: Option<Vec<Type>>,
}

impl SetSchema {
    /// 空のスキーマを作る。
    fn new() -> Self {
        Self { data_types: None }
    }

    /// バッチのカラムの型が、最初のバッチと同じかどうかを確かめる。
    fn check(&mut self, batch: &Batch) -> Result<(), ExecError> {
        match &self.data_types {
            Some(data_types) => {
                if batch.columns.len() != data_types.len() {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        format!(
                            "set operation column count mismatch: expected={}, actual={}",
                            data_types.len(),
                            batch.columns.len()
                        ),
                    ));
                }
                for (column, expected) in batch.columns.iter().zip(data_types) {
                    if column.data_type != *expected {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "set operation column type mismatch: expected={expected}, actual={}",
                                column.data_type
                            ),
                        ));
                    }
                }
            }
            None => {
                self.data_types = Some(
                    batch
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .collect(),
                );
            }
        }
        Ok(())
    }

    /// 0 行のバッチを作る。
    fn empty_batch(&self) -> Result<Batch, ExecError> {
        let Some(data_types) = &self.data_types else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                "set operation has no input schema",
            ));
        };
        empty_batch_for_types(data_types)
    }
}

/// UNION を実行する。
fn stream_union(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    if all {
        let mut union_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            sink(context, batch)
        };
        eval_plan_into(left, context, &mut union_sink, stop)?;
        if stop.get() {
            return Ok(());
        }
        eval_plan_into(right, context, &mut union_sink, stop)
    } else {
        let mut seen = HashSet::new();
        let mut union_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let kept = dedup_batch(batch, &mut seen)?;
            sink(context, kept)
        };
        eval_plan_into(left, context, &mut union_sink, stop)?;
        if stop.get() {
            return Ok(());
        }
        eval_plan_into(right, context, &mut union_sink, stop)
    }
}

/// 右側の行を数えて、集合演算の比較に使う表を作る。
fn collect_set_counts(
    plan: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    stop: &Cell<bool>,
    schema: &mut SetSchema,
) -> Result<HashMap<ValueKey, usize>, ExecError> {
    let mut counts = HashMap::new();
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            for index in 0..batch.num_rows {
                let row = batch.row(index)?;
                let count = counts.entry(ValueKey(row)).or_insert(0);
                if all {
                    *count += 1;
                } else {
                    *count = 1;
                }
            }
            Ok(())
        };
        eval_plan_into(plan, context, &mut sink, stop)?;
    }
    Ok(counts)
}

/// INTERSECT を実行する。
fn stream_intersect(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    let mut counts = collect_set_counts(right, all, context, stop, &mut schema)?;
    if stop.get() {
        return Ok(());
    }
    let mut seen = HashSet::new();
    let mut emitted = false;
    {
        let mut left_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let mut kept = Vec::new();
            for index in 0..batch.num_rows {
                let row = batch.row(index)?;
                let key = ValueKey(row.clone());
                let emit = if all {
                    match counts.get_mut(&key) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            true
                        }
                        _ => false,
                    }
                } else {
                    counts.contains_key(&key) && seen.insert(key)
                };
                if emit {
                    kept.push(index);
                }
            }
            let output = batch.take_rows_owned(&kept)?;
            emitted = true;
            sink(context, output)
        };
        eval_plan_into(left, context, &mut left_sink, stop)?;
    }
    if !emitted && !stop.get() {
        sink(context, schema.empty_batch()?)?;
    }
    Ok(())
}

/// EXCEPT を実行する。
fn stream_except(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    let mut counts = collect_set_counts(right, all, context, stop, &mut schema)?;
    if stop.get() {
        return Ok(());
    }
    let mut seen = HashSet::new();
    let mut emitted = false;
    {
        let mut left_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let mut kept = Vec::new();
            for index in 0..batch.num_rows {
                let row = batch.row(index)?;
                let key = ValueKey(row.clone());
                let emit = if all {
                    match counts.get_mut(&key) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            false
                        }
                        _ => true,
                    }
                } else if counts.contains_key(&key) {
                    false
                } else {
                    seen.insert(key)
                };
                if emit {
                    kept.push(index);
                }
            }
            let output = batch.take_rows_owned(&kept)?;
            emitted = true;
            sink(context, output)
        };
        eval_plan_into(left, context, &mut left_sink, stop)?;
    }
    if !emitted && !stop.get() {
        sink(context, schema.empty_batch()?)?;
    }
    Ok(())
}

/// 並び替える。
fn sort_batch(batch: Batch, keys: &[SortKey]) -> Result<Batch, ExecError> {
    for key in keys {
        if key.column_index >= batch.columns.len() {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "sort key column out of range: index={}, columns={}",
                    key.column_index,
                    batch.columns.len()
                ),
            ));
        }
    }
    let mut indices: Vec<usize> = (0..batch.num_rows).collect();
    indices.sort_by(|&left, &right| {
        for key in keys {
            let column = &batch.columns[key.column_index];
            let ordering = compare_for_sorting(
                &column.values[left],
                &column.values[right],
                key.descending,
                key.nulls_first,
            );
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        Ordering::Equal
    });
    batch.take_rows_owned(&indices)
}

/// 集計の入力を 1 バッチずつ処理する。
fn aggregate_update(
    batch: &Batch,
    group_by: &[BoundExpr],
    aggregates: &[AggregateCall],
    context: &mut ExecContext,
    groups: &mut HashMap<ValueKey, Vec<AggregateState>>,
    initial_states: &[AggregateState],
) -> Result<(), ExecError> {
    for index in 0..batch.num_rows {
        let row = batch.row(index)?;
        let mut key_values = Vec::new();
        for expression in group_by {
            key_values.push(eval_expr(expression, &row, context)?);
        }
        let states = groups
            .entry(ValueKey(key_values))
            .or_insert_with(|| initial_states.to_vec());
        for (state, call) in states.iter_mut().zip(aggregates.iter()) {
            if let Some(filter) = &call.filter {
                let passes = matches!(eval_expr(filter, &row, context)?, Value::Boolean(true));
                if !passes {
                    continue;
                }
            }
            let value = match &call.argument {
                Some(argument) => Some(eval_expr(argument, &row, context)?),
                None => None,
            };
            state.update(value.as_ref())?;
        }
    }
    Ok(())
}

/// 集計の結果を出力する。
fn aggregate_emit(
    groups: HashMap<ValueKey, Vec<AggregateState>>,
    group_by: &[BoundExpr],
    aggregates: &[AggregateCall],
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let data_types = group_by
        .iter()
        .map(|expression| expression.data_type())
        .chain(aggregates.iter().map(|call| call.data_type));
    let mut builder = BatchBuilder::new(data_types);
    let mut emitted = false;
    for (key, states) in groups {
        let mut values = Vec::with_capacity(key.0.len() + states.len());
        values.extend(key.0);
        for state in &states {
            values.push(state.result());
        }
        builder.push_row(values);
        if builder.len() >= OUTPUT_BATCH_ROWS {
            sink(context, builder.take_batch()?)?;
            emitted = true;
            if stop.get() {
                return Ok(());
            }
        }
    }
    if builder.len() > 0 || !emitted {
        sink(context, builder.take_batch()?)?;
    }
    Ok(())
}

/// 集計を実行する。
fn stream_aggregate(
    input: &LogicalPlan,
    group_by: &[BoundExpr],
    aggregates: &[AggregateCall],
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut initial_states = Vec::with_capacity(aggregates.len());
    for call in aggregates {
        initial_states.push(aggregate_state(call)?);
    }
    let mut groups: HashMap<ValueKey, Vec<AggregateState>> = HashMap::new();
    if group_by.is_empty() {
        groups.insert(ValueKey(Vec::new()), initial_states.clone());
    }
    {
        let mut aggregate_sink = |context: &mut ExecContext, batch: Batch| {
            aggregate_update(
                &batch,
                group_by,
                aggregates,
                context,
                &mut groups,
                &initial_states,
            )
        };
        eval_plan_into(input, context, &mut aggregate_sink, stop)?;
    }
    if stop.get() {
        return Ok(());
    }
    aggregate_emit(groups, group_by, aggregates, context, sink, stop)
}

/// LIMIT と OFFSET を適用する。
fn stream_limit(
    input: &LogicalPlan,
    limit: Option<usize>,
    offset: usize,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut offset_remaining = offset;
    let mut limit_remaining = limit;
    let mut schema: Option<Vec<Type>> = None;
    let mut emitted = false;
    // LIMIT に達したときは、この LIMIT の入力だけを止める。親の演算子は止めない
    let input_stop = Cell::new(false);
    {
        let mut limit_sink = |context: &mut ExecContext, batch: Batch| {
            if stop.get() {
                input_stop.set(true);
                return Ok(());
            }
            if schema.is_none() {
                schema = Some(
                    batch
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .collect(),
                );
            }
            if limit_remaining == Some(0) {
                input_stop.set(true);
                if !emitted {
                    emitted = true;
                    return sink(context, batch.slice_owned(0, Some(0))?);
                }
                return Ok(());
            }
            let mut batch = batch;
            if offset_remaining > 0 {
                let skip = offset_remaining.min(batch.num_rows);
                offset_remaining -= skip;
                if skip > 0 {
                    batch = batch.slice_owned(skip, None)?;
                }
            }
            if batch.num_rows == 0 {
                return Ok(());
            }
            let take = match limit_remaining {
                Some(remaining) => remaining.min(batch.num_rows),
                None => batch.num_rows,
            };
            let output = batch.slice_owned(0, Some(take))?;
            if let Some(remaining) = &mut limit_remaining {
                *remaining -= take;
            }
            emitted = true;
            sink(context, output)?;
            if limit_remaining == Some(0) {
                input_stop.set(true);
            }
            Ok(())
        };
        eval_plan_into(input, context, &mut limit_sink, &input_stop)?;
    }
    if !emitted
        && !stop.get()
        && let Some(data_types) = schema
    {
        sink(context, empty_batch_for_types(&data_types)?)?;
    }
    Ok(())
}

/// 集計の初期状態を作る。
fn aggregate_state(call: &AggregateCall) -> Result<AggregateState, ExecError> {
    let argument_type = call.argument.as_ref().map(|argument| argument.data_type());
    let state = match call.function {
        AggregateFunction::Count => Ok(AggregateState::Count {
            count: 0,
            count_star: call.argument.is_none(),
        }),
        AggregateFunction::Sum => match argument_type {
            Some(Type::Boolean) | Some(Type::Int32) | Some(Type::Int64) | Some(Type::Int128)
            | Some(Type::Null) | None => Ok(AggregateState::SumInt {
                sum: 0,
                has_value: false,
            }),
            Some(Type::Float32) | Some(Type::Float64) => Ok(AggregateState::SumFloat {
                sum: 0.0,
                has_value: false,
            }),
            Some(Type::Decimal { .. }) | Some(Type::Varchar) | Some(Type::Binary) => Err(
                ExecError::new(ExecErrorKind::Unsupported, "unsupported sum argument"),
            ),
        },
        AggregateFunction::Min => match argument_type {
            None | Some(Type::Decimal { .. }) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported min argument",
            )),
            Some(_) => Ok(AggregateState::Min { value: None }),
        },
        AggregateFunction::Max => match argument_type {
            None | Some(Type::Decimal { .. }) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported max argument",
            )),
            Some(_) => Ok(AggregateState::Max { value: None }),
        },
        AggregateFunction::Avg => match argument_type {
            Some(Type::Int32) | Some(Type::Int64) | Some(Type::Int128) => {
                Ok(AggregateState::AvgInt { sum: 0, count: 0 })
            }
            Some(Type::Float32)
            | Some(Type::Float64)
            | Some(Type::Decimal { .. })
            | Some(Type::Null)
            | None => Ok(AggregateState::AvgFloat { sum: 0.0, count: 0 }),
            Some(Type::Boolean) | Some(Type::Varchar) | Some(Type::Binary) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported avg argument",
            )),
        },
    }?;
    if call.distinct {
        Ok(AggregateState::Distinct {
            inner: Box::new(state),
            seen: HashSet::new(),
        })
    } else {
        Ok(state)
    }
}

/// 集計の状態。
#[derive(Debug, Clone)]
enum AggregateState {
    /// count。
    Count {
        /// 件数。
        count: i64,
        /// `count(*)` かどうか。
        count_star: bool,
    },
    /// 整数の sum。
    SumInt {
        /// 合計。
        sum: i128,
        /// 値が 1 つ以上あったかどうか。
        has_value: bool,
    },
    /// 浮動小数点の sum。
    SumFloat {
        /// 合計。
        sum: f64,
        /// 値が 1 つ以上あったかどうか。
        has_value: bool,
    },
    /// 最小値。
    Min {
        /// 現在の最小値。
        value: Option<Value>,
    },
    /// 最大値。
    Max {
        /// 現在の最大値。
        value: Option<Value>,
    },
    /// 整数の avg。
    AvgInt {
        /// 合計。
        sum: i128,
        /// 件数。
        count: i64,
    },
    /// 浮動小数点の avg。
    AvgFloat {
        /// 合計。
        sum: f64,
        /// 件数。
        count: i64,
    },
    /// 重複を除く集計。
    Distinct {
        /// 重複を除く元の状態。
        inner: Box<AggregateState>,
        /// すでに見た値。
        seen: HashSet<ValueKey>,
    },
}

impl AggregateState {
    /// 1 行分の値で状態を更新する。
    fn update(&mut self, value: Option<&Value>) -> Result<(), ExecError> {
        match self {
            Self::Count { count, count_star } => {
                let should_count = if *count_star {
                    true
                } else {
                    value.is_some_and(|value| !value.is_null())
                };
                if should_count {
                    *count = count
                        .checked_add(1)
                        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "count overflow"))?;
                }
            }
            Self::SumInt { sum, has_value }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                *sum = sum
                    .checked_add(value_to_i128(value)?)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "sum overflow"))?;
                *has_value = true;
            }
            Self::SumFloat { sum, has_value }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                *sum += value_to_f64(value)?;
                *has_value = true;
            }
            Self::Min { value: current }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                let replace = match current {
                    Some(current) => compare_non_null_values(value, current) == Ordering::Less,
                    None => true,
                };
                if replace {
                    *current = Some(value.clone());
                }
            }
            Self::Max { value: current }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                let replace = match current {
                    Some(current) => compare_non_null_values(value, current) == Ordering::Greater,
                    None => true,
                };
                if replace {
                    *current = Some(value.clone());
                }
            }
            Self::AvgInt { sum, count }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                *sum = sum
                    .checked_add(value_to_i128(value)?)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "avg overflow"))?;
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "avg count overflow"))?;
            }
            Self::AvgFloat { sum, count }
                if let Some(value) = value
                    && !value.is_null() =>
            {
                *sum += value_to_f64(value)?;
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "avg count overflow"))?;
            }
            Self::Distinct { inner, seen } => {
                if let Some(value) = value {
                    if seen.insert(ValueKey(vec![value.clone()])) {
                        inner.update(Some(value))?;
                    }
                } else {
                    inner.update(None)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// 集計結果を返す。
    fn result(&self) -> Value {
        match self {
            Self::Count { count, .. } => Value::Int64(*count),
            Self::SumInt { sum, has_value } => {
                if *has_value {
                    Value::Int128(*sum)
                } else {
                    Value::Null
                }
            }
            Self::SumFloat { sum, has_value } => {
                if *has_value {
                    Value::Float64(*sum)
                } else {
                    Value::Null
                }
            }
            Self::Min { value } | Self::Max { value } => value.clone().unwrap_or(Value::Null),
            Self::AvgInt { sum, count } => {
                if *count == 0 {
                    Value::Null
                } else {
                    let count = i128::from(*count);
                    let quotient = *sum / count;
                    let remainder = *sum % count;
                    Value::Float64(quotient as f64 + remainder as f64 / count as f64)
                }
            }
            Self::AvgFloat { sum, count } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Float64(*sum / *count as f64)
                }
            }
            Self::Distinct { inner, .. } => inner.result(),
        }
    }
}

/// 相関サブクエリのプランを、外側の行を渡して評価し、出力バッチをコールバックへ渡す。
///
/// 外側の行ごとに同じテーブルを読み直すため、スキャン回数をこのプラン用に
/// 数え直し、終わったら元に戻す。
fn eval_correlated_plan_into(
    plan: &QueryPlan,
    row: &[Value],
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let saved_remaining = core::mem::replace(&mut context.remaining, scan_counts(&plan.plan));
    context.outer_rows.push(row.to_vec());
    let result = eval_plan_into(&plan.plan, context, sink, stop);
    context.outer_rows.pop();
    context.remaining = saved_remaining;
    result
}

/// スカラーサブクエリを評価する。
fn eval_scalar_subquery(
    plan: &QueryPlan,
    correlated: bool,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    let mut value = Value::Null;
    let mut rows = 0_usize;
    let stop = Cell::new(false);
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            if batch.columns.len() != 1 {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "scalar subquery must return one column",
                ));
            }
            for value_item in &batch.columns[0].values {
                rows += 1;
                if rows > 1 {
                    return Err(ExecError::new(
                        ExecErrorKind::Cardinality,
                        "scalar subquery returned more than one row",
                    ));
                }
                value = value_item.clone();
            }
            Ok(())
        };
        if correlated {
            eval_correlated_plan_into(plan, row, context, &mut sink, &stop)?;
        } else {
            eval_plan_into(&plan.plan, context, &mut sink, &stop)?;
        }
    }
    Ok(value)
}

/// IN サブクエリの値を集合にする。
fn eval_in_subquery_set(
    plan: &QueryPlan,
    correlated: bool,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<(HashSet<ValueKey>, bool), ExecError> {
    let mut values = HashSet::new();
    let mut has_null = false;
    let stop = Cell::new(false);
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            if batch.columns.len() != 1 {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "IN subquery must return one column",
                ));
            }
            for value in &batch.columns[0].values {
                if value.is_null() {
                    has_null = true;
                } else {
                    values.insert(ValueKey(vec![value.clone()]));
                }
            }
            Ok(())
        };
        if correlated {
            eval_correlated_plan_into(plan, row, context, &mut sink, &stop)?;
        } else {
            eval_plan_into(&plan.plan, context, &mut sink, &stop)?;
        }
    }
    Ok((values, has_null))
}

/// EXISTS サブクエリを評価する。
fn eval_exists_subquery(
    plan: &QueryPlan,
    correlated: bool,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<bool, ExecError> {
    let mut found = false;
    let stop = Cell::new(false);
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            if batch.num_rows > 0 {
                found = true;
                stop.set(true);
            }
            Ok(())
        };
        if correlated {
            eval_correlated_plan_into(plan, row, context, &mut sink, &stop)?;
        } else {
            eval_plan_into(&plan.plan, context, &mut sink, &stop)?;
        }
    }
    Ok(found)
}

/// 式を 1 行の値で評価する。
fn eval_expr(
    expr: &BoundExpr,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    match expr {
        BoundExpr::Column { index, .. } => row.get(*index).cloned().ok_or_else(|| {
            ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "column index out of range: index={index}, row={}",
                    row.len()
                ),
            )
        }),
        BoundExpr::OuterColumn { level, index, .. } => {
            let position = context
                .outer_rows
                .len()
                .checked_sub(1 + level)
                .ok_or_else(|| {
                    ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        format!("outer row is missing: level={level}"),
                    )
                })?;
            let outer_row = &context.outer_rows[position];
            outer_row.get(*index).cloned().ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "outer column index out of range: index={index}, row={}",
                        outer_row.len()
                    ),
                )
            })
        }
        BoundExpr::Literal { value } => Ok(value.clone()),
        BoundExpr::Cast { expr, to, try_cast } => {
            let value = eval_expr(expr, row, context)?;
            if *try_cast {
                Ok(cast_value(value, *to).unwrap_or(Value::Null))
            } else {
                cast_value(value, *to)
            }
        }
        BoundExpr::Binary {
            op, left, right, ..
        } => {
            let left = eval_expr(left, row, context)?;
            let right = eval_expr(right, row, context)?;
            eval_binary(*op, &left, &right)
        }
        BoundExpr::Unary { op, expr, .. } => {
            let value = eval_expr(expr, row, context)?;
            eval_unary(*op, &value)
        }
        BoundExpr::IsNull { expr, negated } => {
            let value = eval_expr(expr, row, context)?;
            let is_null = value.is_null();
            Ok(Value::Boolean(if *negated { !is_null } else { is_null }))
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => eval_in_list(expr, list, *negated, row, context),
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => eval_between(expr, low, high, *negated, row, context),
        BoundExpr::Subquery { plan, span, .. } => {
            let key = (span.start(), span.end());
            let correlated = plan_contains_outer_column(&plan.plan);
            if !correlated && let Some(CachedSubquery::Scalar(value)) = context.subqueries.get(&key)
            {
                return Ok(value.clone());
            }
            let value = eval_scalar_subquery(plan, correlated, row, context)?;
            if !correlated {
                context
                    .subqueries
                    .insert(key, CachedSubquery::Scalar(value.clone()));
            }
            Ok(value)
        }
        BoundExpr::InSubquery {
            expr,
            plan,
            negated,
            span,
        } => {
            let value = eval_expr(expr, row, context)?;
            let key = (span.start(), span.end());
            let correlated = plan_contains_outer_column(&plan.plan);
            if correlated {
                let (values, has_null) = eval_in_subquery_set(plan, true, row, context)?;
                return eval_in_set(&value, &values, has_null, *negated);
            }
            if !matches!(
                context.subqueries.get(&key),
                Some(CachedSubquery::InSet { .. })
            ) {
                let (values, has_null) = eval_in_subquery_set(plan, false, row, context)?;
                context
                    .subqueries
                    .insert(key, CachedSubquery::InSet { values, has_null });
            }
            let Some(CachedSubquery::InSet { values, has_null }) = context.subqueries.get(&key)
            else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "IN subquery cache is missing",
                ));
            };
            eval_in_set(&value, values, *has_null, *negated)
        }
        BoundExpr::Exists { plan, span } => {
            let key = (span.start(), span.end());
            let correlated = plan_contains_outer_column(&plan.plan);
            if !correlated
                && let Some(CachedSubquery::Exists(exists)) = context.subqueries.get(&key)
            {
                return Ok(Value::Boolean(*exists));
            }
            let exists = eval_exists_subquery(plan, correlated, row, context)?;
            if !correlated {
                context
                    .subqueries
                    .insert(key, CachedSubquery::Exists(exists));
            }
            Ok(Value::Boolean(exists))
        }
        BoundExpr::Aggregate { .. } => Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            "aggregate expression was not rewritten",
        )),
        BoundExpr::Window { .. } => Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            "window expression was not rewritten",
        )),
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                let value = eval_expr(condition, row, context)?;
                match value {
                    Value::Boolean(true) => return eval_expr(result, row, context),
                    Value::Boolean(false) | Value::Null => {}
                    other => {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "CASE condition requires boolean: actual={}",
                                other.data_type()
                            ),
                        ));
                    }
                }
            }
            match else_expr {
                Some(else_expr) => eval_expr(else_expr, row, context),
                None => Ok(Value::Null),
            }
        }
        BoundExpr::Coalesce { arguments, .. } => {
            for argument in arguments {
                let value = eval_expr(argument, row, context)?;
                if !value.is_null() {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        BoundExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let value = eval_expr(expr, row, context)?;
            let pattern = eval_expr(pattern, row, context)?;
            eval_like(&value, &pattern, *negated, *case_insensitive)
        }
    }
}

/// パターン一致を評価する。
fn eval_like(
    value: &Value,
    pattern: &Value,
    negated: bool,
    case_insensitive: bool,
) -> Result<Value, ExecError> {
    let (value, pattern) = match (value, pattern) {
        (Value::Null, _) | (_, Value::Null) => return Ok(Value::Null),
        (Value::Varchar(value), Value::Varchar(pattern)) => (value, pattern),
        (value, pattern) => {
            return Err(ExecError::new(
                ExecErrorKind::Type,
                format!(
                    "LIKE requires strings: left={}, right={}",
                    value.data_type(),
                    pattern.data_type()
                ),
            ));
        }
    };
    let matched = if case_insensitive {
        like_matches(&value.to_lowercase(), &pattern.to_lowercase())
    } else {
        like_matches(value, pattern)
    };
    Ok(Value::Boolean(if negated { !matched } else { matched }))
}

/// `%` と `_` を含むパターンが文字列に一致するかどうかを返す。
fn like_matches(text: &str, pattern: &str) -> bool {
    let text: Vec<char> = text.chars().collect();
    let mut previous = vec![false; text.len() + 1];
    previous[0] = true;
    for pattern_char in pattern.chars() {
        let mut current = vec![false; text.len() + 1];
        if pattern_char == '%' {
            current[0] = previous[0];
        }
        for (index, text_char) in text.iter().enumerate() {
            current[index + 1] = match pattern_char {
                '%' => previous[index + 1] || current[index],
                '_' => previous[index],
                character => previous[index] && character == *text_char,
            };
        }
        previous = current;
    }
    previous[text.len()]
}

/// 二項演算を評価する。
fn eval_binary(op: BinaryOp, left: &Value, right: &Value) -> Result<Value, ExecError> {
    match op {
        BinaryOp::And => eval_and_values(left, right),
        BinaryOp::Or => eval_or_values(left, right),
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::Lte
        | BinaryOp::Gt
        | BinaryOp::Gte => Ok(eval_comparison(left, right, op)),
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod => {
            if left.is_null() || right.is_null() {
                Ok(Value::Null)
            } else {
                eval_arithmetic(op, left, right)
            }
        }
        BinaryOp::Div => {
            if left.is_null() || right.is_null() {
                Ok(Value::Null)
            } else {
                eval_division(left, right)
            }
        }
        BinaryOp::IntDiv => {
            if left.is_null() || right.is_null() {
                Ok(Value::Null)
            } else {
                eval_integer_division(left, right)
            }
        }
    }
}

/// 単項演算を評価する。
fn eval_unary(op: UnaryOp, value: &Value) -> Result<Value, ExecError> {
    match op {
        UnaryOp::Not => match value {
            Value::Null => Ok(Value::Null),
            Value::Boolean(value) => Ok(Value::Boolean(!value)),
            other => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("NOT requires boolean: actual={}", other.data_type()),
            )),
        },
        UnaryOp::Neg => match value {
            Value::Null => Ok(Value::Null),
            Value::Int32(value) => value
                .checked_neg()
                .map(Value::Int32)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "negation overflow")),
            Value::Int64(value) => value
                .checked_neg()
                .map(Value::Int64)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "negation overflow")),
            Value::Int128(value) => value
                .checked_neg()
                .map(Value::Int128)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "negation overflow")),
            Value::Float32(value) => Ok(Value::Float32(-value)),
            Value::Float64(value) => Ok(Value::Float64(-value)),
            Value::Decimal(decimal) => {
                let negated = decimal
                    .value()
                    .checked_neg()
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "negation overflow"))?;
                let decimal = Decimal::new(negated, decimal.precision(), decimal.scale())
                    .map_err(|error| ExecError::new(ExecErrorKind::Type, error.to_string()))?;
                Ok(Value::Decimal(decimal))
            }
            other => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("negation requires numeric: actual={}", other.data_type()),
            )),
        },
        UnaryOp::Plus => match value {
            Value::Null => Ok(Value::Null),
            Value::Int32(_)
            | Value::Int64(_)
            | Value::Int128(_)
            | Value::Float32(_)
            | Value::Float64(_)
            | Value::Decimal(_) => Ok(value.clone()),
            other => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("unary plus requires numeric: actual={}", other.data_type()),
            )),
        },
    }
}

/// 論理積を評価する。
fn eval_and_values(left: &Value, right: &Value) -> Result<Value, ExecError> {
    let left = to_bool(left)?;
    let right = to_bool(right)?;
    let result = match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    };
    Ok(match result {
        Some(value) => Value::Boolean(value),
        None => Value::Null,
    })
}

/// 論理和を評価する。
fn eval_or_values(left: &Value, right: &Value) -> Result<Value, ExecError> {
    let left = to_bool(left)?;
    let right = to_bool(right)?;
    let result = match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    };
    Ok(match result {
        Some(value) => Value::Boolean(value),
        None => Value::Null,
    })
}

/// 値を真偽値に変換する。
fn to_bool(value: &Value) -> Result<Option<bool>, ExecError> {
    match value {
        Value::Boolean(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("boolean required: actual={}", other.data_type()),
        )),
    }
}

/// 比較を評価する。
fn eval_comparison(left: &Value, right: &Value, op: BinaryOp) -> Value {
    if left.is_null() || right.is_null() {
        return Value::Null;
    }
    let ordering = compare_non_null_values(left, right);
    let result = match op {
        BinaryOp::Eq => ordering == Ordering::Equal,
        BinaryOp::NotEq => ordering != Ordering::Equal,
        BinaryOp::Lt => ordering == Ordering::Less,
        BinaryOp::Lte => ordering != Ordering::Greater,
        BinaryOp::Gt => ordering == Ordering::Greater,
        BinaryOp::Gte => ordering != Ordering::Less,
        _ => return Value::Null,
    };
    Value::Boolean(result)
}

/// 加算、減算、乗算、剰余を評価する。
fn eval_arithmetic(op: BinaryOp, left: &Value, right: &Value) -> Result<Value, ExecError> {
    match (left, right) {
        (Value::Int32(left), Value::Int32(right)) => match op {
            BinaryOp::Add => left
                .checked_add(*right)
                .map(Value::Int32)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "addition overflow")),
            BinaryOp::Sub => left
                .checked_sub(*right)
                .map(Value::Int32)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "subtraction overflow")),
            BinaryOp::Mul => left
                .checked_mul(*right)
                .map(Value::Int32)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "multiplication overflow")),
            BinaryOp::Mod => {
                if *right == 0 {
                    Err(ExecError::new(
                        ExecErrorKind::DivisionByZero,
                        "modulo by zero",
                    ))
                } else {
                    left.checked_rem(*right)
                        .map(Value::Int32)
                        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "modulo overflow"))
                }
            }
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported integer operator",
            )),
        },
        (Value::Int64(left), Value::Int64(right)) => match op {
            BinaryOp::Add => left
                .checked_add(*right)
                .map(Value::Int64)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "addition overflow")),
            BinaryOp::Sub => left
                .checked_sub(*right)
                .map(Value::Int64)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "subtraction overflow")),
            BinaryOp::Mul => left
                .checked_mul(*right)
                .map(Value::Int64)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "multiplication overflow")),
            BinaryOp::Mod => {
                if *right == 0 {
                    Err(ExecError::new(
                        ExecErrorKind::DivisionByZero,
                        "modulo by zero",
                    ))
                } else {
                    left.checked_rem(*right)
                        .map(Value::Int64)
                        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "modulo overflow"))
                }
            }
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported integer operator",
            )),
        },
        (Value::Int128(left), Value::Int128(right)) => match op {
            BinaryOp::Add => left
                .checked_add(*right)
                .map(Value::Int128)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "addition overflow")),
            BinaryOp::Sub => left
                .checked_sub(*right)
                .map(Value::Int128)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "subtraction overflow")),
            BinaryOp::Mul => left
                .checked_mul(*right)
                .map(Value::Int128)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "multiplication overflow")),
            BinaryOp::Mod => {
                if *right == 0 {
                    Err(ExecError::new(
                        ExecErrorKind::DivisionByZero,
                        "modulo by zero",
                    ))
                } else {
                    left.checked_rem(*right)
                        .map(Value::Int128)
                        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "modulo overflow"))
                }
            }
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported integer operator",
            )),
        },
        (Value::Float32(left), Value::Float32(right)) => match op {
            BinaryOp::Add => Ok(Value::Float32(left + right)),
            BinaryOp::Sub => Ok(Value::Float32(left - right)),
            BinaryOp::Mul => Ok(Value::Float32(left * right)),
            BinaryOp::Mod => Ok(Value::Float32(left % right)),
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported float operator",
            )),
        },
        (Value::Float64(left), Value::Float64(right)) => match op {
            BinaryOp::Add => Ok(Value::Float64(left + right)),
            BinaryOp::Sub => Ok(Value::Float64(left - right)),
            BinaryOp::Mul => Ok(Value::Float64(left * right)),
            BinaryOp::Mod => Ok(Value::Float64(left % right)),
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported float operator",
            )),
        },
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            "arithmetic operand types do not match",
        )),
    }
}

/// 浮動小数点の除算を評価する。
fn eval_division(left: &Value, right: &Value) -> Result<Value, ExecError> {
    match (left, right) {
        (Value::Float32(left), Value::Float32(right)) => Ok(Value::Float32(left / right)),
        (Value::Float64(left), Value::Float64(right)) => Ok(Value::Float64(left / right)),
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            "division requires floating point operands",
        )),
    }
}

/// 整数の除算を評価する。
fn eval_integer_division(left: &Value, right: &Value) -> Result<Value, ExecError> {
    match (left, right) {
        (Value::Int32(left), Value::Int32(right)) => {
            if *right == 0 {
                Err(ExecError::new(
                    ExecErrorKind::DivisionByZero,
                    "division by zero",
                ))
            } else {
                left.checked_div(*right)
                    .map(Value::Int32)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "division overflow"))
            }
        }
        (Value::Int64(left), Value::Int64(right)) => {
            if *right == 0 {
                Err(ExecError::new(
                    ExecErrorKind::DivisionByZero,
                    "division by zero",
                ))
            } else {
                left.checked_div(*right)
                    .map(Value::Int64)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "division overflow"))
            }
        }
        (Value::Int128(left), Value::Int128(right)) => {
            if *right == 0 {
                Err(ExecError::new(
                    ExecErrorKind::DivisionByZero,
                    "division by zero",
                ))
            } else {
                left.checked_div(*right)
                    .map(Value::Int128)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "division overflow"))
            }
        }
        (Value::Float32(left), Value::Float32(right)) => {
            if *right == 0.0 {
                Err(ExecError::new(
                    ExecErrorKind::DivisionByZero,
                    "division by zero",
                ))
            } else {
                Ok(Value::Float32(left / right))
            }
        }
        (Value::Float64(left), Value::Float64(right)) => {
            if *right == 0.0 {
                Err(ExecError::new(
                    ExecErrorKind::DivisionByZero,
                    "division by zero",
                ))
            } else {
                Ok(Value::Float64(left / right))
            }
        }
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            "integer division operand types do not match",
        )),
    }
}

/// IN を評価する。
fn eval_in_list(
    expr: &BoundExpr,
    list: &[BoundExpr],
    negated: bool,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    let value = eval_expr(expr, row, context)?;
    if value.is_null() {
        return Ok(Value::Null);
    }
    let mut saw_null = false;
    let mut matched = false;
    for item in list {
        let item = eval_expr(item, row, context)?;
        if item.is_null() {
            saw_null = true;
            continue;
        }
        if values_equal(&value, &item) {
            matched = true;
            break;
        }
    }
    let result = if matched {
        Value::Boolean(true)
    } else if saw_null {
        Value::Null
    } else {
        Value::Boolean(false)
    };
    if negated {
        negate_boolean(result)
    } else {
        Ok(result)
    }
}

/// IN サブクエリを評価する。
fn eval_in_set(
    value: &Value,
    values: &HashSet<ValueKey>,
    has_null: bool,
    negated: bool,
) -> Result<Value, ExecError> {
    if values.is_empty() && !has_null {
        return Ok(Value::Boolean(negated));
    }
    if value.is_null() {
        return Ok(Value::Null);
    }
    if values.contains(&ValueKey(vec![value.clone()])) {
        return Ok(Value::Boolean(!negated));
    }
    if has_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Boolean(negated))
    }
}

/// BETWEEN を評価する。
fn eval_between(
    expr: &BoundExpr,
    low: &BoundExpr,
    high: &BoundExpr,
    negated: bool,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    let value = eval_expr(expr, row, context)?;
    let low = eval_expr(low, row, context)?;
    let high = eval_expr(high, row, context)?;
    let lower = eval_comparison(&value, &low, BinaryOp::Gte);
    let upper = eval_comparison(&value, &high, BinaryOp::Lte);
    let result = eval_and_values(&lower, &upper)?;
    if negated {
        negate_boolean(result)
    } else {
        Ok(result)
    }
}

/// 真偽値を反転する。
fn negate_boolean(value: Value) -> Result<Value, ExecError> {
    match value {
        Value::Boolean(value) => Ok(Value::Boolean(!value)),
        Value::Null => Ok(Value::Null),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("boolean required: actual={}", other.data_type()),
        )),
    }
}

/// 値を対象の型へ変換する。
fn cast_value(value: Value, target: Type) -> Result<Value, ExecError> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    if value.data_type() == target {
        return Ok(value);
    }
    match (value, target) {
        // 整数の拡大と縮小
        (Value::Int32(value), Type::Int64) => Ok(Value::Int64(i64::from(value))),
        (Value::Int32(value), Type::Int128) => Ok(Value::Int128(i128::from(value))),
        (Value::Int32(value), Type::Boolean) => Ok(Value::Boolean(value != 0)),
        (Value::Int32(value), Type::Varchar) => Ok(Value::Varchar(value.to_string())),
        (Value::Int32(value), Type::Float32) => Ok(Value::Float32(value as f32)),
        (Value::Int32(value), Type::Float64) => Ok(Value::Float64(f64::from(value))),
        (Value::Int32(value), Type::Decimal { precision, scale }) => {
            decimal_from_integer(i128::from(value), precision, scale)
        }
        (Value::Int64(value), Type::Int32) => i32::try_from(value)
            .map(Value::Int32)
            .map_err(integer_overflow),
        (Value::Int64(value), Type::Int128) => Ok(Value::Int128(i128::from(value))),
        (Value::Int64(value), Type::Boolean) => Ok(Value::Boolean(value != 0)),
        (Value::Int64(value), Type::Varchar) => Ok(Value::Varchar(value.to_string())),
        (Value::Int64(value), Type::Float32) => Ok(Value::Float32(value as f32)),
        (Value::Int64(value), Type::Float64) => Ok(Value::Float64(value as f64)),
        (Value::Int64(value), Type::Decimal { precision, scale }) => {
            decimal_from_integer(i128::from(value), precision, scale)
        }
        (Value::Int128(value), Type::Int32) => i32::try_from(value)
            .map(Value::Int32)
            .map_err(integer_overflow),
        (Value::Int128(value), Type::Int64) => i64::try_from(value)
            .map(Value::Int64)
            .map_err(integer_overflow),
        (Value::Int128(value), Type::Boolean) => Ok(Value::Boolean(value != 0)),
        (Value::Int128(value), Type::Varchar) => Ok(Value::Varchar(value.to_string())),
        (Value::Int128(value), Type::Float32) => Ok(Value::Float32(value as f32)),
        (Value::Int128(value), Type::Float64) => Ok(Value::Float64(value as f64)),
        (Value::Int128(value), Type::Decimal { precision, scale }) => {
            decimal_from_integer(value, precision, scale)
        }
        // 真偽値の変換
        (Value::Boolean(value), Type::Int32) => Ok(Value::Int32(if value { 1 } else { 0 })),
        (Value::Boolean(value), Type::Int64) => Ok(Value::Int64(if value { 1 } else { 0 })),
        (Value::Boolean(value), Type::Int128) => Ok(Value::Int128(if value { 1 } else { 0 })),
        (Value::Boolean(value), Type::Float32) => Ok(Value::Float32(if value { 1.0 } else { 0.0 })),
        (Value::Boolean(value), Type::Float64) => Ok(Value::Float64(if value { 1.0 } else { 0.0 })),
        (Value::Boolean(value), Type::Varchar) => Ok(Value::Varchar(String::from(if value {
            "true"
        } else {
            "false"
        }))),
        // 浮動小数点の変換
        (Value::Float32(value), Type::Int32 | Type::Int64 | Type::Int128) => {
            float_to_integer(f64::from(value), target)
        }
        (Value::Float32(value), Type::Float64) => Ok(Value::Float64(f64::from(value))),
        (Value::Float64(value), Type::Int32 | Type::Int64 | Type::Int128) => {
            float_to_integer(value, target)
        }
        (Value::Float64(value), Type::Float32) => Ok(Value::Float32(value as f32)),
        (Value::Decimal(decimal), Type::Float32) => Ok(Value::Float32(decimal.to_f32())),
        (Value::Decimal(decimal), Type::Float64) => Ok(Value::Float64(decimal.to_f64())),
        (Value::Decimal(decimal), Type::Int32 | Type::Int64 | Type::Int128) => {
            decimal_to_integer(decimal, target)
        }
        (Value::Decimal(decimal), Type::Decimal { precision, scale }) => {
            decimal_rescale(decimal, precision, scale)
        }
        // 文字列からの変換
        (Value::Varchar(text), Type::Boolean) => parse_boolean_text(&text),
        (Value::Varchar(text), Type::Int32) => text
            .trim()
            .parse::<i32>()
            .map(Value::Int32)
            .map_err(|_| invalid_text("integer", &text)),
        (Value::Varchar(text), Type::Int64) => text
            .trim()
            .parse::<i64>()
            .map(Value::Int64)
            .map_err(|_| invalid_text("integer", &text)),
        (Value::Varchar(text), Type::Int128) => text
            .trim()
            .parse::<i128>()
            .map(Value::Int128)
            .map_err(|_| invalid_text("integer", &text)),
        (Value::Varchar(text), Type::Float32) => text
            .trim()
            .parse::<f32>()
            .map(Value::Float32)
            .map_err(|_| invalid_text("floating point", &text)),
        (Value::Varchar(text), Type::Float64) => text
            .trim()
            .parse::<f64>()
            .map(Value::Float64)
            .map_err(|_| invalid_text("floating point", &text)),
        (value, target) => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("unsupported cast: from={}, to={target}", value.data_type()),
        )),
    }
}

/// 整数の範囲を超えた変換のエラーを作る。
fn integer_overflow(_: core::num::TryFromIntError) -> ExecError {
    ExecError::new(ExecErrorKind::Overflow, "integer cast overflow")
}

/// DECIMAL を整数に変換する。
///
/// 小数部分は 0 から遠い方へ丸める。DuckDB の `CAST` と同じである。
fn decimal_to_integer(decimal: Decimal, target: Type) -> Result<Value, ExecError> {
    let divisor = power_of_ten(decimal.scale())?;
    let value = decimal.value();
    let quotient = value / divisor;
    let remainder = value % divisor;
    let twice = remainder.saturating_mul(2);
    let rounded = if twice >= divisor {
        quotient
            .checked_add(1)
            .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
    } else if twice <= -divisor {
        quotient
            .checked_sub(1)
            .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
    } else {
        quotient
    };
    match target {
        Type::Int32 => i32::try_from(rounded)
            .map(Value::Int32)
            .map_err(integer_overflow),
        Type::Int64 => i64::try_from(rounded)
            .map(Value::Int64)
            .map_err(integer_overflow),
        Type::Int128 => Ok(Value::Int128(rounded)),
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("unsupported decimal to integer cast: to={target}"),
        )),
    }
}

/// 浮動小数点を整数に変換する。
///
/// 小数部分は 0 から遠い方へ丸める。DuckDB の `CAST` と同じである。
fn float_to_integer(value: f64, target: Type) -> Result<Value, ExecError> {
    if !value.is_finite() {
        return Err(ExecError::new(
            ExecErrorKind::Overflow,
            "float to integer cast overflow",
        ));
    }
    if value < i128::MIN as f64 || value >= i128::MAX as f64 {
        return Err(ExecError::new(
            ExecErrorKind::Overflow,
            "integer cast overflow",
        ));
    }
    let truncated = value as i128;
    let fraction = value - truncated as f64;
    let rounded = if fraction > 0.5 {
        truncated
            .checked_add(1)
            .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
    } else if fraction < -0.5 {
        truncated
            .checked_sub(1)
            .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
    } else if fraction == 0.5 {
        if truncated % 2 == 0 {
            truncated
        } else {
            truncated
                .checked_add(1)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
        }
    } else if fraction == -0.5 {
        if truncated % 2 == 0 {
            truncated
        } else {
            truncated
                .checked_sub(1)
                .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "integer cast overflow"))?
        }
    } else {
        truncated
    };
    match target {
        Type::Int32 => i32::try_from(rounded)
            .map(Value::Int32)
            .map_err(integer_overflow),
        Type::Int64 => i64::try_from(rounded)
            .map(Value::Int64)
            .map_err(integer_overflow),
        Type::Int128 => Ok(Value::Int128(rounded)),
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("unsupported float to integer cast: to={target}"),
        )),
    }
}

/// 真偽値の文字列を変換する。
fn parse_boolean_text(text: &str) -> Result<Value, ExecError> {
    let normalized = text.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "true" | "t" | "1" => Ok(Value::Boolean(true)),
        "false" | "f" | "0" => Ok(Value::Boolean(false)),
        _ => Err(invalid_text("boolean", text)),
    }
}

/// 文字列からの変換のエラーを作る。
fn invalid_text(expected: &str, text: &str) -> ExecError {
    ExecError::new(
        ExecErrorKind::Type,
        format!("invalid {expected} text: value={text}"),
    )
}

/// 整数を DECIMAL に変換する。
fn decimal_from_integer(value: i128, precision: u8, scale: u8) -> Result<Value, ExecError> {
    let scaled = value
        .checked_mul(power_of_ten(scale)?)
        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "decimal scale overflow"))?;
    let decimal = Decimal::new(scaled, precision, scale)
        .map_err(|error| ExecError::new(ExecErrorKind::Type, error.to_string()))?;
    Ok(Value::Decimal(decimal))
}

/// DECIMAL のスケールを広げる。
fn decimal_rescale(decimal: Decimal, precision: u8, scale: u8) -> Result<Value, ExecError> {
    if scale < decimal.scale() {
        return Err(ExecError::new(
            ExecErrorKind::Unsupported,
            "decimal scale cannot be narrowed",
        ));
    }
    let difference = scale - decimal.scale();
    let scaled = decimal
        .value()
        .checked_mul(power_of_ten(difference)?)
        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "decimal scale overflow"))?;
    let decimal = Decimal::new(scaled, precision, scale)
        .map_err(|error| ExecError::new(ExecErrorKind::Type, error.to_string()))?;
    Ok(Value::Decimal(decimal))
}

/// 10 の累乗を返す。
fn power_of_ten(scale: u8) -> Result<i128, ExecError> {
    let mut value = 1i128;
    for _ in 0..scale {
        value = value
            .checked_mul(10)
            .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "decimal scale overflow"))?;
    }
    Ok(value)
}

/// 整数の値を取り出す。
fn value_to_i128(value: &Value) -> Result<i128, ExecError> {
    match value {
        Value::Boolean(value) => Ok(if *value { 1 } else { 0 }),
        Value::Int32(value) => Ok(i128::from(*value)),
        Value::Int64(value) => Ok(i128::from(*value)),
        Value::Int128(value) => Ok(*value),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("integer required: actual={}", other.data_type()),
        )),
    }
}

/// 浮動小数点の値を取り出す。
fn value_to_f64(value: &Value) -> Result<f64, ExecError> {
    match value {
        Value::Boolean(value) => Ok(if *value { 1.0 } else { 0.0 }),
        Value::Int32(value) => Ok(f64::from(*value)),
        Value::Int64(value) => Ok(*value as f64),
        Value::Int128(value) => Ok(*value as f64),
        Value::Float32(value) => Ok(f64::from(*value)),
        Value::Float64(value) => Ok(*value),
        Value::Decimal(decimal) => Ok(decimal.to_f64()),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!("numeric required: actual={}", other.data_type()),
        )),
    }
}

/// 大小文字を無視せずに数値として比較する。
fn compare_non_null_values(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Boolean(left), Value::Boolean(right)) => left.cmp(right),
        (Value::Int32(left), Value::Int32(right)) => left.cmp(right),
        (Value::Int64(left), Value::Int64(right)) => left.cmp(right),
        (Value::Int128(left), Value::Int128(right)) => left.cmp(right),
        (Value::Float32(left), Value::Float32(right)) => compare_f32(*left, *right),
        (Value::Float64(left), Value::Float64(right)) => compare_f64(*left, *right),
        (Value::Decimal(left), Value::Decimal(right)) => left.cmp(right),
        (Value::Varchar(left), Value::Varchar(right)) => left.cmp(right),
        (Value::Binary(left), Value::Binary(right)) => left.cmp(right),
        _ => value_type_rank(left).cmp(&value_type_rank(right)),
    }
}

/// f32 を DuckDB の順序で比べる。
fn compare_f32(left: f32, right: f32) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
    }
}

/// f64 を DuckDB の順序で比べる。
fn compare_f64(left: f64, right: f64) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
    }
}

/// 型の順位を返す。
fn value_type_rank(value: &Value) -> u8 {
    match value {
        Value::Boolean(_) => 0,
        Value::Int32(_) => 1,
        Value::Int64(_) => 2,
        Value::Int128(_) => 3,
        Value::Float32(_) => 4,
        Value::Float64(_) => 5,
        Value::Decimal(_) => 6,
        Value::Varchar(_) => 7,
        Value::Binary(_) => 8,
        Value::Null => 9,
    }
}

/// グループ化の順序で比べる。
fn compare_for_grouping(left: &Value, right: &Value) -> Ordering {
    match (left.is_null(), right.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => compare_non_null_values(left, right),
    }
}

/// 並び替えの順序で比べる。
fn compare_for_sorting(
    left: &Value,
    right: &Value,
    descending: bool,
    nulls_first: bool,
) -> Ordering {
    match (left.is_null(), right.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ordering = compare_non_null_values(left, right);
            if descending {
                ordering.reverse()
            } else {
                ordering
            }
        }
    }
}

/// 2 つの値が等しいかどうかを返す。
fn values_equal(left: &Value, right: &Value) -> bool {
    if left.is_null() || right.is_null() {
        return false;
    }
    compare_non_null_values(left, right) == Ordering::Equal
}

/// グループ化と DISTINCT のキー。
#[derive(Debug, Clone)]
struct ValueKey(Vec<Value>);

impl PartialEq for ValueKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ValueKey {}

impl PartialOrd for ValueKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ValueKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for (left, right) in self.0.iter().zip(other.0.iter()) {
            let ordering = compare_for_grouping(left, right);
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

impl Hash for ValueKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for value in &self.0 {
            match value {
                Value::Null => 0u8.hash(state),
                Value::Boolean(value) => {
                    1u8.hash(state);
                    value.hash(state);
                }
                Value::Int32(value) => {
                    2u8.hash(state);
                    value.hash(state);
                }
                Value::Int64(value) => {
                    3u8.hash(state);
                    value.hash(state);
                }
                Value::Int128(value) => {
                    4u8.hash(state);
                    value.hash(state);
                }
                Value::Float32(value) => {
                    5u8.hash(state);
                    canonical_f32_bits(*value).hash(state);
                }
                Value::Float64(value) => {
                    6u8.hash(state);
                    canonical_f64_bits(*value).hash(state);
                }
                Value::Decimal(value) => {
                    7u8.hash(state);
                    value.hash(state);
                }
                Value::Varchar(value) => {
                    8u8.hash(state);
                    value.hash(state);
                }
                Value::Binary(value) => {
                    9u8.hash(state);
                    value.hash(state);
                }
            }
        }
    }
}

/// ハッシュ用に f32 のビット列をそろえる。
fn canonical_f32_bits(value: f32) -> u32 {
    if value.is_nan() {
        0x7fc0_0000
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    }
}

/// ハッシュ用に f64 のビット列をそろえる。
fn canonical_f64_bits(value: f64) -> u64 {
    if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    }
}

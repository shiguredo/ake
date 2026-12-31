//! 単一テーブルのクエリを、入力バッチを順に受け取りながら実行する。

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use hashbrown::{HashMap, HashSet};

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::{
    AggregateCall, BoundExpr, LogicalPlan, QueryPlan, SortKey, WindowCall, collect_subquery_plans,
};

use super::aggregate::{AggregateState, aggregate_state, aggregate_update};
use super::expression::ValueKey;
use super::ops::{BatchBuilder, filter_batch, project_batch, select_scan_columns, sort_batch};
use super::sets::dedup_batch;
use super::topn::TopN;
use super::window::window_batch;
use super::{ExecContext, OUTPUT_BATCH_ROWS, QueryInput, QueryResult, ResultBuilder};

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
            subquery_correlations: BTreeMap::new(),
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
                        let batch = Batch::concat_executor(batches)?;
                        let sorted = sort_batch(batch, &keys)?;
                        self.push_stage(index + 1, sorted)?;
                    }
                }
                Stage::Window { windows, batches } => {
                    if !batches.is_empty() {
                        let batch = Batch::concat_executor(batches)?;
                        let output = window_batch(batch, &windows, &mut self.context)?;
                        self.push_stage(index + 1, output)?;
                    }
                }
                Stage::TopN { offset, limit, top } => {
                    for batch in top.finish(offset, limit)? {
                        self.push_stage(index + 1, batch)?;
                        if self.done {
                            break;
                        }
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
            Stage::Distinct { keys, mut seen } => {
                let kept = dedup_batch(batch, keys.as_deref(), &mut seen);
                self.stages[index] = Stage::Distinct { keys, seen };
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
            Stage::TopN {
                offset,
                limit,
                mut top,
            } => {
                let result = top.push_batch(&batch);
                self.stages[index] = Stage::TopN { offset, limit, top };
                result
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
    /// 重複の除去。`keys` が `Some` の場合は指定した位置だけで判定する。
    Distinct {
        keys: Option<Vec<usize>>,
        seen: HashSet<ValueKey>,
    },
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
    /// 並び替えと LIMIT をまとめて行う。上位の行だけを保持する。
    TopN {
        offset: usize,
        limit: usize,
        top: TopN,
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
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Subquery { input } => is_streamable_chain(input),
        LogicalPlan::Join { .. }
        | LogicalPlan::SetOperation { .. }
        | LogicalPlan::Unnest { .. }
        | LogicalPlan::Values { .. } => false,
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
        LogicalPlan::Distinct { input, keys } => {
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Distinct {
                keys: keys.clone(),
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
            // 並び替えと LIMIT が重なる場合は、上位の行だけを保持して並び替える
            if let LogicalPlan::Sort {
                input: sort_input,
                keys,
            } = &**input
                && let Some(limit) = *limit
                && limit > 0
                && let Some(keep) = offset.checked_add(limit)
            {
                let scan = build_streaming_stages(sort_input, stages)?;
                stages.push(Stage::TopN {
                    offset: *offset,
                    limit,
                    top: TopN::new(keys, keep),
                });
                return Ok(scan);
            }
            let scan = build_streaming_stages(input, stages)?;
            stages.push(Stage::Limit {
                offset_remaining: *offset,
                limit_remaining: *limit,
            });
            Ok(scan)
        }
        LogicalPlan::Subquery { input } => build_streaming_stages(input, stages),
        LogicalPlan::Join { .. }
        | LogicalPlan::SetOperation { .. }
        | LogicalPlan::Unnest { .. }
        | LogicalPlan::Values { .. } => Err(ExecError::new(
            ExecErrorKind::Unsupported,
            "streaming execution supports only a single table",
        )),
    }
}

//! 論理プランの最適化。
//!
//! テーブルから読むカラムを問い合わせに必要なカラムだけに絞り、ファイルの枝刈りに
//! 使える条件をスキャンへ伝える。JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数を
//! 含むプランも対象にする。
//!
//! 最適化は 1 回だけ呼ぶ。ただし、同じプランに対して繰り返し呼んでも結果は変わらない。

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::operator::BinaryOp;
use crate::plan::{
    AggregateCall, BoundExpr, JoinType, LogicalPlan, QueryPlan, SetOperator, SortKey, WindowCall,
    WindowOrder, map_expr_columns,
};
use crate::types::Type;

/// 最適化の結果。
#[derive(Debug, Clone, PartialEq)]
pub struct OptimizedPlan {
    /// 最適化後のプラン。
    pub plan: QueryPlan,
    /// テーブルごとの、スキャンが読むカラムの和集合。
    ///
    /// バッチのカラムは、この位置の順に並ぶ。スキャンはここから自分のカラムを選ぶ。
    pub table_projections: BTreeMap<String, Vec<usize>>,
    /// テーブルごとの、ファイルの枝刈りに使う条件。
    ///
    /// 条件のカラムは、`table_projections` のバッチの位置を参照する。
    pub table_predicates: BTreeMap<String, Option<BoundExpr>>,
    /// テーブルごとの、読む行数の上限。
    ///
    /// 同じテーブルを複数回スキャンする場合は、上限がないスキャンが 1 つでもあれば
    /// `None` になる。すべてのスキャンに上限がある場合は、その最大値になる。
    pub table_row_limits: BTreeMap<String, Option<usize>>,
}

/// テーブルから読むカラムを、問い合わせに必要なカラムだけに絞る。
pub fn optimize(plan: &QueryPlan) -> QueryPlan {
    optimize_plan(plan).plan
}

/// プランを最適化し、テーブルごとの射影と枝刈り条件も返す。
pub fn optimize_plan(plan: &QueryPlan) -> OptimizedPlan {
    let mut optimizer = Optimizer::default();
    let width = plan_output_width(&plan.plan);
    let mut required = vec![false; width];
    for required in required.iter_mut().take(plan.output_columns.len()) {
        *required = true;
    }
    let (new_plan, _remap) = optimizer.optimize_node(&plan.plan, &required, None);
    let tables = optimizer.finish();
    OptimizedPlan {
        plan: QueryPlan {
            plan: new_plan,
            output_columns: plan.output_columns.clone(),
        },
        table_projections: tables.projections,
        table_predicates: tables.predicates,
        table_row_limits: tables.row_limits,
    }
}

/// 最適化の状態。
#[derive(Debug, Default)]
struct Optimizer {
    /// 最適化したスキャンの一覧。
    scans: Vec<ScanInfo>,
}

/// テーブルごとの最適化の結果。
struct TableOptimization {
    /// テーブルごとの射影。
    projections: BTreeMap<String, Vec<usize>>,
    /// テーブルごとの枝刈り条件。
    predicates: BTreeMap<String, Option<BoundExpr>>,
    /// テーブルごとの行数の上限。
    row_limits: BTreeMap<String, Option<usize>>,
}

/// 最適化したスキャン。
#[derive(Debug, Clone)]
struct ScanInfo {
    /// テーブル名。
    table: String,
    /// スキャンが読むカラムの、テーブルのスキーマにおける位置。
    columns: Vec<usize>,
    /// スキャンの出力カラムを参照する枝刈り条件。
    predicate: Option<BoundExpr>,
    /// スキャンが読む行数の上限。
    row_limit: Option<usize>,
}

/// 結合のどちら側か。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PredicateSide {
    /// 左側。
    Left,
    /// 右側。
    Right,
}

impl Optimizer {
    /// プランの 1 つの節を最適化する。
    ///
    /// `required` は、親が必要とする出力カラムの位置である。戻り値は、最適化後の
    /// プランと、元の出力カラムの位置から最適化後の位置への対応である。不要に
    /// なったカラムの対応先は 0 になる。
    fn optimize_node(
        &mut self,
        plan: &LogicalPlan,
        required: &[bool],
        pending_predicate: Option<&BoundExpr>,
    ) -> (LogicalPlan, Vec<usize>) {
        match plan {
            LogicalPlan::Scan {
                table,
                columns,
                row_limit,
                ..
            } => {
                let old_width = columns.len();
                debug_assert_eq!(required.len(), old_width, "scan required width");
                let mut required = required.to_vec();
                if let Some(predicate) = pending_predicate {
                    collect_expr_columns(predicate, &mut required);
                }
                let mut new_columns = Vec::new();
                let mut remap = vec![0; old_width];
                for (old_index, &table_column) in columns.iter().enumerate() {
                    if required.get(old_index).copied().unwrap_or(false) {
                        remap[old_index] = new_columns.len();
                        new_columns.push(table_column);
                    }
                }
                let new_predicate =
                    pending_predicate.map(|predicate| rewrite_columns(predicate, &remap));
                self.scans.push(ScanInfo {
                    table: table.clone(),
                    columns: new_columns.clone(),
                    predicate: new_predicate.clone(),
                    row_limit: *row_limit,
                });
                (
                    LogicalPlan::Scan {
                        table: table.clone(),
                        columns: new_columns,
                        predicate: new_predicate,
                        row_limit: *row_limit,
                    },
                    remap,
                )
            }
            LogicalPlan::Values { rows, data_types } => {
                // テーブルを読まない葉なので、射影と枝刈りの対象にしない。
                // 行の式に含まれるサブクエリだけを最適化する。
                let new_rows = rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .map(|expression| self.optimize_expr(expression, &[]))
                            .collect()
                    })
                    .collect();
                (
                    LogicalPlan::Values {
                        rows: new_rows,
                        data_types: data_types.clone(),
                    },
                    (0..data_types.len()).collect(),
                )
            }
            LogicalPlan::Filter { input, predicate } => {
                // INNER JOIN と CROSS JOIN では、片側だけを参照する条件を結合の入力へ
                // 押し下げる。結合前に行を減らせるため、メモリと計算量の両方が減る。
                if let LogicalPlan::Join {
                    left,
                    right,
                    join_type,
                    condition,
                } = &**input
                    && matches!(join_type, JoinType::Inner | JoinType::Cross)
                {
                    let left_width = plan_output_width(left);
                    let (left_predicate, right_predicate, remaining) =
                        split_join_filter(predicate, left_width);
                    let new_input_plan = LogicalPlan::Join {
                        left: Box::new(wrap_filter(left, left_predicate)),
                        right: Box::new(wrap_filter(right, right_predicate)),
                        join_type: *join_type,
                        condition: condition.clone(),
                    };
                    let mut input_required = vec![false; plan_output_width(&new_input_plan)];
                    copy_required(required, &mut input_required);
                    if let Some(remaining) = &remaining {
                        collect_expr_columns(remaining, &mut input_required);
                    }
                    let (new_input, input_remap) =
                        self.optimize_node(&new_input_plan, &input_required, None);
                    return match remaining {
                        Some(remaining) => {
                            let new_predicate = self.optimize_expr(&remaining, &input_remap);
                            (
                                LogicalPlan::Filter {
                                    input: Box::new(new_input),
                                    predicate: new_predicate,
                                },
                                input_remap,
                            )
                        }
                        None => (new_input, input_remap),
                    };
                }
                // 外部結合では、保持される側だけを参照する条件をその入力へ押し下げる。
                // 反対側の条件は、一致しなかった行の扱いが変わるため結合の上に残す
                if let LogicalPlan::Join {
                    left,
                    right,
                    join_type,
                    condition,
                } = &**input
                    && matches!(
                        join_type,
                        JoinType::Left | JoinType::Right | JoinType::AsofLeft
                    )
                {
                    let left_width = plan_output_width(left);
                    let (left_predicate, right_predicate, remaining) =
                        split_join_filter(predicate, left_width);
                    let push_left = matches!(join_type, JoinType::Left | JoinType::AsofLeft);
                    let (pushed_predicate, kept_predicate) = if push_left {
                        // 右側の条件は右側の入力の位置から結合の出力の位置へ戻す
                        let kept = right_predicate.map(|predicate| {
                            map_expr_columns(&predicate, &|index| index + left_width)
                        });
                        (left_predicate, kept)
                    } else {
                        (right_predicate, left_predicate)
                    };
                    let remaining = combine_optional(remaining, kept_predicate);
                    let new_input_plan = if push_left {
                        LogicalPlan::Join {
                            left: Box::new(wrap_filter(left, pushed_predicate)),
                            right: right.clone(),
                            join_type: *join_type,
                            condition: condition.clone(),
                        }
                    } else {
                        LogicalPlan::Join {
                            left: left.clone(),
                            right: Box::new(wrap_filter(right, pushed_predicate)),
                            join_type: *join_type,
                            condition: condition.clone(),
                        }
                    };
                    let input_width = plan_output_width(&new_input_plan);
                    let mut input_required = vec![false; input_width];
                    copy_required(required, &mut input_required);
                    if let Some(remaining) = &remaining {
                        collect_expr_columns(remaining, &mut input_required);
                    }
                    // 残った条件は枝刈りにも使うため、カラムの位置を写す前に最適化する
                    let identity: Vec<usize> = (0..input_width).collect();
                    let optimized_remaining = remaining
                        .as_ref()
                        .map(|remaining| self.optimize_expr(remaining, &identity));
                    let (new_input, input_remap) = self.optimize_node(
                        &new_input_plan,
                        &input_required,
                        optimized_remaining.as_ref(),
                    );
                    return match optimized_remaining {
                        Some(remaining) => {
                            let new_predicate = rewrite_columns(&remaining, &input_remap);
                            (
                                LogicalPlan::Filter {
                                    input: Box::new(new_input),
                                    predicate: new_predicate,
                                },
                                input_remap,
                            )
                        }
                        None => (new_input, input_remap),
                    };
                }
                // 結合以外にも、行の並びやカラムの位置を変えずに条件を通せる節があれば、
                // 条件を内側へ押し下げる。スキャンの枝刈りに使えるようにし、行を早く減らす
                match &**input {
                    LogicalPlan::Subquery { input: inner } => {
                        // 派生テーブルと CTE はカラムの位置を変えないので、条件を内側へ移す
                        let pushed = LogicalPlan::Filter {
                            input: inner.clone(),
                            predicate: predicate.clone(),
                        };
                        let (new_inner, inner_remap) = self.optimize_node(&pushed, required, None);
                        return (
                            LogicalPlan::Subquery {
                                input: Box::new(new_inner),
                            },
                            inner_remap,
                        );
                    }
                    LogicalPlan::Project {
                        input: inner,
                        expressions,
                        visible,
                    } => {
                        // 射影がカラムの参照だけなら、条件のカラムを入力のカラムへ写して移す
                        if let Some(pushed_predicate) =
                            rewrite_predicate_through_project(predicate, expressions)
                        {
                            let pushed = LogicalPlan::Filter {
                                input: inner.clone(),
                                predicate: pushed_predicate,
                            };
                            let new_plan = LogicalPlan::Project {
                                input: Box::new(pushed),
                                expressions: expressions.clone(),
                                visible: *visible,
                            };
                            return self.optimize_node(&new_plan, required, None);
                        }
                    }
                    LogicalPlan::Filter {
                        input: inner,
                        predicate: inner_predicate,
                    } => {
                        // 重なったフィルタは 1 つにまとめ、スキャンへ伝える条件をそろえる。
                        // 内側の条件を先に評価する順序を保つ
                        let pushed = LogicalPlan::Filter {
                            input: inner.clone(),
                            predicate: BoundExpr::Binary {
                                op: BinaryOp::And,
                                left: Box::new(inner_predicate.clone()),
                                right: Box::new(predicate.clone()),
                                result: Type::Boolean,
                            },
                        };
                        return self.optimize_node(&pushed, required, None);
                    }
                    LogicalPlan::SetOperation {
                        left,
                        right,
                        operator,
                        all,
                    } => {
                        // 集合演算は行の集合を求めた後に条件を適用するのと同じなので、
                        // 条件を左右の入力へ移す
                        let pushed = LogicalPlan::SetOperation {
                            left: Box::new(LogicalPlan::Filter {
                                input: left.clone(),
                                predicate: predicate.clone(),
                            }),
                            right: Box::new(LogicalPlan::Filter {
                                input: right.clone(),
                                predicate: predicate.clone(),
                            }),
                            operator: *operator,
                            all: *all,
                        };
                        return self.optimize_node(&pushed, required, None);
                    }
                    LogicalPlan::Sort { input: inner, keys } => {
                        // 並び替えは行の集合とカラムの位置を変えないので、条件を内側へ移す
                        let pushed = LogicalPlan::Sort {
                            input: Box::new(LogicalPlan::Filter {
                                input: inner.clone(),
                                predicate: predicate.clone(),
                            }),
                            keys: keys.clone(),
                        };
                        return self.optimize_node(&pushed, required, None);
                    }
                    LogicalPlan::Distinct { input: inner, keys } if keys.is_none() => {
                        // 通常の DISTINCT は全カラムで重複を判定するため、
                        // 同じ行はまとめて残るか除かれるかになる。条件を内側へ移せる
                        let pushed = LogicalPlan::Distinct {
                            input: Box::new(LogicalPlan::Filter {
                                input: inner.clone(),
                                predicate: predicate.clone(),
                            }),
                            keys: None,
                        };
                        return self.optimize_node(&pushed, required, None);
                    }
                    _ => {}
                }
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                copy_required(required, &mut input_required);
                collect_expr_columns(predicate, &mut input_required);
                // 枝刈り条件はスキャンにも渡すため、サブクエリを先に 1 回だけ最適化する。
                // カラムの位置は入力のままにして、スキャンの射影が決まってから写す。
                let identity: Vec<usize> = (0..input_width).collect();
                let optimized_predicate = self.optimize_expr(predicate, &identity);
                let (new_input, input_remap) =
                    self.optimize_node(input, &input_required, Some(&optimized_predicate));
                let new_predicate = rewrite_columns(&optimized_predicate, &input_remap);
                (
                    LogicalPlan::Filter {
                        input: Box::new(new_input),
                        predicate: new_predicate,
                    },
                    input_remap,
                )
            }
            LogicalPlan::Having { input, predicate } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                copy_required(required, &mut input_required);
                collect_expr_columns(predicate, &mut input_required);
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_predicate = self.optimize_expr(predicate, &input_remap);
                (
                    LogicalPlan::Having {
                        input: Box::new(new_input),
                        predicate: new_predicate,
                    },
                    input_remap,
                )
            }
            LogicalPlan::Project {
                input,
                expressions,
                visible,
            } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                let mut kept = Vec::new();
                let mut remap = vec![0; expressions.len()];
                let mut new_visible = 0;
                for (old_index, expression) in expressions.iter().enumerate() {
                    if !required.get(old_index).copied().unwrap_or(false) {
                        continue;
                    }
                    remap[old_index] = kept.len();
                    collect_expr_columns(expression, &mut input_required);
                    if old_index < *visible {
                        new_visible += 1;
                    }
                    kept.push(expression);
                }
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_expressions = kept
                    .into_iter()
                    .map(|expression| self.optimize_expr(expression, &input_remap))
                    .collect();
                (
                    LogicalPlan::Project {
                        input: Box::new(new_input),
                        expressions: new_expressions,
                        visible: new_visible,
                    },
                    remap,
                )
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
            } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                for expression in group_by {
                    collect_expr_columns(expression, &mut input_required);
                }
                for aggregate in aggregates {
                    for argument in &aggregate.arguments {
                        collect_expr_columns(argument, &mut input_required);
                    }
                    if let Some(filter) = &aggregate.filter {
                        collect_expr_columns(filter, &mut input_required);
                    }
                }
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_group_by = group_by
                    .iter()
                    .map(|expression| self.optimize_expr(expression, &input_remap))
                    .collect();
                let new_aggregates = aggregates
                    .iter()
                    .map(|aggregate| AggregateCall {
                        function: aggregate.function,
                        arguments: aggregate
                            .arguments
                            .iter()
                            .map(|argument| self.optimize_expr(argument, &input_remap))
                            .collect(),
                        distinct: aggregate.distinct,
                        filter: aggregate
                            .filter
                            .as_ref()
                            .map(|filter| Box::new(self.optimize_expr(filter, &input_remap))),
                        data_type: aggregate.data_type,
                    })
                    .collect();
                let output_width = group_by.len() + aggregates.len();
                let remap = (0..output_width).collect();
                (
                    LogicalPlan::Aggregate {
                        input: Box::new(new_input),
                        group_by: new_group_by,
                        aggregates: new_aggregates,
                    },
                    remap,
                )
            }
            LogicalPlan::Distinct { input, keys } => {
                let input_width = plan_output_width(input);
                let input_required = match keys {
                    // DISTINCT ON は重複の判定に使うカラムと、親が必要とするカラムを残す
                    Some(keys) => {
                        let mut input_required = vec![false; input_width];
                        copy_required(required, &mut input_required);
                        for key in keys {
                            input_required[*key] = true;
                        }
                        input_required
                    }
                    // 通常の DISTINCT は重複の判定にすべての入力カラムを使う
                    None => vec![true; input_width],
                };
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_keys = keys
                    .as_ref()
                    .map(|keys| keys.iter().map(|&key| input_remap[key]).collect());
                (
                    LogicalPlan::Distinct {
                        input: Box::new(new_input),
                        keys: new_keys,
                    },
                    input_remap,
                )
            }
            LogicalPlan::Sort { input, keys } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                copy_required(required, &mut input_required);
                for key in keys {
                    input_required[key.column_index] = true;
                }
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_keys = keys
                    .iter()
                    .map(|key| SortKey {
                        column_index: input_remap[key.column_index],
                        descending: key.descending,
                        nulls_first: key.nulls_first,
                    })
                    .collect();
                (
                    LogicalPlan::Sort {
                        input: Box::new(new_input),
                        keys: new_keys,
                    },
                    input_remap,
                )
            }
            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                let mut input_with_limit = (**input).clone();
                if let Some(limit) = limit {
                    set_scan_row_limit(&mut input_with_limit, limit.saturating_add(*offset));
                }
                let (new_input, input_remap) =
                    self.optimize_node(&input_with_limit, required, None);
                (
                    LogicalPlan::Limit {
                        input: Box::new(new_input),
                        limit: *limit,
                        offset: *offset,
                    },
                    input_remap,
                )
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                let left_width = plan_output_width(left);
                let right_width = plan_output_width(right);
                let mut left_required = vec![false; left_width];
                let mut right_required = vec![false; right_width];
                for (index, value) in left_required.iter_mut().enumerate() {
                    *value = required.get(index).copied().unwrap_or(false);
                }
                for (index, value) in right_required.iter_mut().enumerate() {
                    *value = required.get(left_width + index).copied().unwrap_or(false);
                }
                if let Some(condition) = condition {
                    let mut condition_required = vec![false; left_width + right_width];
                    collect_expr_columns(condition, &mut condition_required);
                    for index in 0..left_width {
                        if condition_required[index] {
                            left_required[index] = true;
                        }
                    }
                    for index in 0..right_width {
                        if condition_required[left_width + index] {
                            right_required[index] = true;
                        }
                    }
                }
                let (left_predicate, right_predicate) = match pending_predicate {
                    Some(predicate) => {
                        let (left_predicate, right_predicate) =
                            split_join_predicate(predicate, left_width);
                        // ASOF JOIN は右側の行から最近傍を選ぶため、右側の条件で
                        // ファイルを枝刈りすると選ばれる行が変わってしまう。
                        if join_type.is_asof() {
                            (left_predicate, None)
                        } else {
                            (left_predicate, right_predicate)
                        }
                    }
                    None => (None, None),
                };
                let (new_left, left_remap) =
                    self.optimize_node(left, &left_required, left_predicate.as_ref());
                let (new_right, right_remap) =
                    self.optimize_node(right, &right_required, right_predicate.as_ref());
                let new_left_width = plan_output_width(&new_left);
                let mut combined_remap = Vec::with_capacity(left_width + right_width);
                combined_remap.extend_from_slice(&left_remap);
                for remap in &right_remap {
                    combined_remap.push(new_left_width + *remap);
                }
                let new_condition = condition
                    .as_ref()
                    .map(|condition| self.optimize_expr(condition, &combined_remap));
                (
                    LogicalPlan::Join {
                        left: Box::new(new_left),
                        right: Box::new(new_right),
                        join_type: *join_type,
                        condition: new_condition,
                    },
                    combined_remap,
                )
            }
            LogicalPlan::SetOperation {
                left,
                right,
                operator,
                all,
            } => {
                let output_width = plan_output_width(left);
                // UNION ALL は行を連結するだけなので、必要なカラムだけに絞れる。
                // 重複を除く演算と INTERSECT と EXCEPT は、すべての出力カラムで比較する。
                let input_required = if *all && *operator == SetOperator::Union {
                    let mut input_required = vec![false; output_width];
                    copy_required(required, &mut input_required);
                    input_required
                } else {
                    vec![true; output_width]
                };
                let (new_left, left_remap) = self.optimize_node(left, &input_required, None);
                let (new_right, right_remap) = self.optimize_node(right, &input_required, None);
                debug_assert_eq!(
                    plan_output_width(&new_left),
                    plan_output_width(&new_right),
                    "set operation widths"
                );
                let _ = right_remap;
                (
                    LogicalPlan::SetOperation {
                        left: Box::new(new_left),
                        right: Box::new(new_right),
                        operator: *operator,
                        all: *all,
                    },
                    left_remap,
                )
            }
            LogicalPlan::Subquery { input } => {
                let (new_input, input_remap) = self.optimize_node(input, required, None);
                (
                    LogicalPlan::Subquery {
                        input: Box::new(new_input),
                    },
                    input_remap,
                )
            }
            LogicalPlan::Window { input, windows } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                copy_required(required, &mut input_required);
                let mut kept_window = vec![false; windows.len()];
                for (window_index, call) in windows.iter().enumerate() {
                    if required
                        .get(input_width + window_index)
                        .copied()
                        .unwrap_or(false)
                    {
                        kept_window[window_index] = true;
                        collect_window_columns(call, &mut input_required);
                    }
                }
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_input_width = plan_output_width(&new_input);
                let mut new_windows = Vec::new();
                let mut window_remap = vec![0; windows.len()];
                for (old_window_index, call) in windows.iter().enumerate() {
                    if !kept_window[old_window_index] {
                        continue;
                    }
                    window_remap[old_window_index] = new_windows.len();
                    new_windows.push(WindowCall {
                        function: call.function,
                        arguments: call
                            .arguments
                            .iter()
                            .map(|expression| self.optimize_expr(expression, &input_remap))
                            .collect(),
                        partition_by: call
                            .partition_by
                            .iter()
                            .map(|expression| self.optimize_expr(expression, &input_remap))
                            .collect(),
                        order_by: call
                            .order_by
                            .iter()
                            .map(|order| WindowOrder {
                                expr: self.optimize_expr(&order.expr, &input_remap),
                                descending: order.descending,
                                nulls_first: order.nulls_first,
                            })
                            .collect(),
                        frame: call.frame.clone(),
                        data_type: call.data_type,
                        offset: call.offset,
                    });
                }
                let mut remap = Vec::with_capacity(input_width + windows.len());
                remap.extend_from_slice(&input_remap);
                for (old_window_index, kept) in kept_window.iter().enumerate() {
                    if *kept {
                        remap.push(new_input_width + window_remap[old_window_index]);
                    } else {
                        remap.push(0);
                    }
                }
                (
                    LogicalPlan::Window {
                        input: Box::new(new_input),
                        windows: new_windows,
                    },
                    remap,
                )
            }
            LogicalPlan::Unnest {
                input,
                expression,
                element_type,
                ordinality,
            } => {
                let input_width = plan_output_width(input);
                let mut input_required = vec![false; input_width];
                copy_required(required, &mut input_required);
                collect_expr_columns(expression, &mut input_required);
                let (new_input, input_remap) = self.optimize_node(input, &input_required, None);
                let new_input_width = plan_output_width(&new_input);
                let mut combined_remap =
                    Vec::with_capacity(input_width + 1 + usize::from(*ordinality));
                combined_remap.extend_from_slice(&input_remap);
                combined_remap.push(new_input_width);
                if *ordinality {
                    combined_remap.push(new_input_width + 1);
                }
                let new_expression = self.optimize_expr(expression, &input_remap);
                (
                    LogicalPlan::Unnest {
                        input: Box::new(new_input),
                        expression: new_expression,
                        element_type: *element_type,
                        ordinality: *ordinality,
                    },
                    combined_remap,
                )
            }
        }
    }

    /// サブクエリのプランを最適化する。
    ///
    /// `required_visible` は、元の `output_columns` のうち必要な位置である。
    /// 最適化後の `output_columns` は、残したカラムだけになる。
    fn optimize_query_plan(&mut self, plan: &QueryPlan, required_visible: &[bool]) -> QueryPlan {
        let width = plan_output_width(&plan.plan);
        let mut required = vec![false; width];
        let mut output_columns = Vec::new();
        for (index, column) in plan.output_columns.iter().enumerate() {
            if required_visible.get(index).copied().unwrap_or(false) && index < width {
                required[index] = true;
                output_columns.push(column.clone());
            }
        }
        let (new_plan, _remap) = self.optimize_node(&plan.plan, &required, None);
        QueryPlan {
            plan: new_plan,
            output_columns,
        }
    }

    /// 式を最適化し、サブクエリのプランも最適化する。
    fn optimize_expr(&mut self, expr: &BoundExpr, remap: &[usize]) -> BoundExpr {
        match expr {
            BoundExpr::Column { index, data_type } => BoundExpr::Column {
                index: remap[*index],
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
            BoundExpr::List {
                elements,
                element_type,
                data_type,
            } => BoundExpr::List {
                elements: elements
                    .iter()
                    .map(|element| self.optimize_expr(element, remap))
                    .collect(),
                element_type: *element_type,
                data_type: *data_type,
            },
            BoundExpr::Cast { expr, to, try_cast } => BoundExpr::Cast {
                expr: Box::new(self.optimize_expr(expr, remap)),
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
                left: Box::new(self.optimize_expr(left, remap)),
                right: Box::new(self.optimize_expr(right, remap)),
                result: *result,
            },
            BoundExpr::Unary { op, expr, result } => BoundExpr::Unary {
                op: *op,
                expr: Box::new(self.optimize_expr(expr, remap)),
                result: *result,
            },
            BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
                expr: Box::new(self.optimize_expr(expr, remap)),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => BoundExpr::InList {
                expr: Box::new(self.optimize_expr(expr, remap)),
                list: list
                    .iter()
                    .map(|item| self.optimize_expr(item, remap))
                    .collect(),
                negated: *negated,
            },
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => BoundExpr::Between {
                expr: Box::new(self.optimize_expr(expr, remap)),
                low: Box::new(self.optimize_expr(low, remap)),
                high: Box::new(self.optimize_expr(high, remap)),
                negated: *negated,
            },
            BoundExpr::Aggregate {
                index,
                function,
                arguments,
                distinct,
                filter,
                data_type,
            } => BoundExpr::Aggregate {
                index: *index,
                function: *function,
                arguments: arguments
                    .iter()
                    .map(|argument| self.optimize_expr(argument, remap))
                    .collect(),
                distinct: *distinct,
                filter: filter
                    .as_ref()
                    .map(|filter| Box::new(self.optimize_expr(filter, remap))),
                data_type: *data_type,
            },
            BoundExpr::Subquery {
                plan,
                data_type,
                span,
            } => BoundExpr::Subquery {
                plan: Box::new(self.optimize_query_plan(plan, &[true])),
                data_type: *data_type,
                span: *span,
            },
            BoundExpr::InSubquery {
                expr,
                plan,
                negated,
                span,
            } => BoundExpr::InSubquery {
                expr: Box::new(self.optimize_expr(expr, remap)),
                plan: Box::new(self.optimize_query_plan(plan, &[true])),
                negated: *negated,
                span: *span,
            },
            BoundExpr::Exists { plan, span } => BoundExpr::Exists {
                plan: Box::new(self.optimize_query_plan(plan, &[])),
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
                        (
                            self.optimize_expr(condition, remap),
                            self.optimize_expr(result, remap),
                        )
                    })
                    .collect(),
                else_expr: else_expr
                    .as_ref()
                    .map(|else_expr| Box::new(self.optimize_expr(else_expr, remap))),
                data_type: *data_type,
            },
            BoundExpr::Coalesce {
                arguments,
                data_type,
            } => BoundExpr::Coalesce {
                arguments: arguments
                    .iter()
                    .map(|argument| self.optimize_expr(argument, remap))
                    .collect(),
                data_type: *data_type,
            },
            BoundExpr::Function {
                function,
                arguments,
                data_type,
            } => BoundExpr::Function {
                function: *function,
                arguments: arguments
                    .iter()
                    .map(|argument| self.optimize_expr(argument, remap))
                    .collect(),
                data_type: *data_type,
            },
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => BoundExpr::Like {
                expr: Box::new(self.optimize_expr(expr, remap)),
                pattern: Box::new(self.optimize_expr(pattern, remap)),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
        }
    }

    /// スキャンの情報から、テーブルごとの射影と枝刈り条件を作る。
    fn finish(self) -> TableOptimization {
        let mut columns_by_table: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for scan in &self.scans {
            columns_by_table
                .entry(scan.table.clone())
                .or_default()
                .extend(scan.columns.iter().copied());
        }
        let mut table_projections = BTreeMap::new();
        let mut table_predicates = BTreeMap::new();
        let mut table_row_limits = BTreeMap::new();
        for (table, columns) in columns_by_table {
            let union_columns: Vec<usize> = columns.into_iter().collect();
            let mut has_unlimited_scan = false;
            let mut max_row_limit = 0usize;
            for scan in self.scans.iter().filter(|scan| scan.table == table) {
                match scan.row_limit {
                    Some(row_limit) => max_row_limit = max_row_limit.max(row_limit),
                    None => has_unlimited_scan = true,
                }
            }
            let mut predicates = Vec::new();
            let mut has_unfiltered_scan = false;
            for scan in self.scans.iter().filter(|scan| scan.table == table) {
                match &scan.predicate {
                    Some(predicate) => {
                        let remap = projection_remap(&scan.columns, &union_columns);
                        predicates.push(rewrite_columns(predicate, &remap));
                    }
                    None => {
                        has_unfiltered_scan = true;
                        break;
                    }
                }
            }
            let predicate = if has_unfiltered_scan {
                None
            } else {
                combine_binary(predicates, BinaryOp::Or)
            };
            let row_limit = if has_unlimited_scan {
                None
            } else {
                Some(max_row_limit)
            };
            table_projections.insert(table.clone(), union_columns);
            table_predicates.insert(table.clone(), predicate);
            table_row_limits.insert(table.clone(), row_limit);
        }
        TableOptimization {
            projections: table_projections,
            predicates: table_predicates,
            row_limits: table_row_limits,
        }
    }
}

/// プランが出力するカラムの数を返す。
fn plan_output_width(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Scan { columns, .. } => columns.len(),
        LogicalPlan::Values { data_types, .. } => data_types.len(),
        LogicalPlan::Join { left, right, .. } => plan_output_width(left) + plan_output_width(right),
        LogicalPlan::SetOperation { left, .. } => plan_output_width(left),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Subquery { input } => plan_output_width(input),
        LogicalPlan::Unnest {
            input, ordinality, ..
        } => plan_output_width(input) + 1 + usize::from(*ordinality),
        LogicalPlan::Aggregate {
            group_by,
            aggregates,
            ..
        } => group_by.len() + aggregates.len(),
        LogicalPlan::Project { expressions, .. } => expressions.len(),
        LogicalPlan::Window { input, windows } => plan_output_width(input) + windows.len(),
    }
}

/// 行数の上限を、射影だけをたどってスキャンへ伝える。
///
/// 並び替えや集計、フィルタ、重複の除去を通り抜けると行数が変わるため、射影だけを
/// 通す。スキャンがすでに上限を持つ場合は、小さい方を残す。
fn set_scan_row_limit(plan: &mut LogicalPlan, row_limit: usize) {
    match plan {
        LogicalPlan::Project { input, .. } => set_scan_row_limit(input, row_limit),
        LogicalPlan::Subquery { input } => set_scan_row_limit(input, row_limit),
        LogicalPlan::Scan {
            row_limit: existing,
            ..
        } => {
            *existing = Some(match *existing {
                Some(current) => current.min(row_limit),
                None => row_limit,
            });
        }
        _ => {}
    }
}

/// 親の必要カラムを、子の必要カラムへコピーする。
fn copy_required(required: &[bool], target: &mut [bool]) {
    for (index, value) in required.iter().enumerate() {
        if *value && index < target.len() {
            target[index] = true;
        }
    }
}

/// 式が参照するカラムを、必要カラムの印に加える。
///
/// サブクエリのプランの中のカラムは対象にしない。
fn collect_expr_columns(expr: &BoundExpr, required: &mut [bool]) {
    match expr {
        BoundExpr::Column { index, .. } if let Some(slot) = required.get_mut(*index) => {
            *slot = true;
        }
        BoundExpr::OuterColumn { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => {}
        BoundExpr::List { elements, .. } => {
            for element in elements {
                collect_expr_columns(element, required);
            }
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => collect_expr_columns(expr, required),
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_columns(left, required);
            collect_expr_columns(right, required);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_columns(expr, required);
            for item in list {
                collect_expr_columns(item, required);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_columns(expr, required);
            collect_expr_columns(low, required);
            collect_expr_columns(high, required);
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            for argument in arguments {
                collect_expr_columns(argument, required);
            }
            if let Some(filter) = filter {
                collect_expr_columns(filter, required);
            }
        }
        BoundExpr::Subquery { plan, .. } | BoundExpr::Exists { plan, .. } => {
            collect_subquery_outer_columns(&plan.plan, 0, required);
        }
        BoundExpr::InSubquery { expr, plan, .. } => {
            collect_expr_columns(expr, required);
            collect_subquery_outer_columns(&plan.plan, 0, required);
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                collect_expr_columns(condition, required);
                collect_expr_columns(result, required);
            }
            if let Some(else_expr) = else_expr {
                collect_expr_columns(else_expr, required);
            }
        }
        BoundExpr::Coalesce { arguments, .. } => {
            for argument in arguments {
                collect_expr_columns(argument, required);
            }
        }
        BoundExpr::Function { arguments, .. } => {
            for argument in arguments {
                collect_expr_columns(argument, required);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_columns(expr, required);
            collect_expr_columns(pattern, required);
        }
        _ => {}
    }
}

/// サブクエリのプランが参照する、外側のカラムを必要カラムの印に加える。
///
/// `target_level` は、このサブクエリの直近の外側を 0 としたときの深さである。
/// 入れ子のサブクエリへ入ると 1 つ深くなる。
fn collect_subquery_outer_columns(plan: &LogicalPlan, target_level: usize, required: &mut [bool]) {
    match plan {
        LogicalPlan::Scan { predicate, .. } => {
            if let Some(predicate) = predicate {
                collect_expr_outer_columns(predicate, target_level, required);
            }
        }
        LogicalPlan::Values { rows, .. } => {
            for row in rows {
                for expression in row {
                    collect_expr_outer_columns(expression, target_level, required);
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } => {
            collect_subquery_outer_columns(left, target_level, required);
            collect_subquery_outer_columns(right, target_level, required);
            if let Some(condition) = condition {
                collect_expr_outer_columns(condition, target_level, required);
            }
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            collect_subquery_outer_columns(left, target_level, required);
            collect_subquery_outer_columns(right, target_level, required);
        }
        LogicalPlan::Subquery { input } => {
            collect_subquery_outer_columns(input, target_level, required);
        }
        LogicalPlan::Window { input, windows } => {
            collect_subquery_outer_columns(input, target_level, required);
            for call in windows {
                for expression in &call.arguments {
                    collect_expr_outer_columns(expression, target_level, required);
                }
                for expression in &call.partition_by {
                    collect_expr_outer_columns(expression, target_level, required);
                }
                for order in &call.order_by {
                    collect_expr_outer_columns(&order.expr, target_level, required);
                }
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_subquery_outer_columns(input, target_level, required);
            collect_expr_outer_columns(predicate, target_level, required);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            collect_subquery_outer_columns(input, target_level, required);
            for expression in group_by {
                collect_expr_outer_columns(expression, target_level, required);
            }
            for aggregate in aggregates {
                for argument in &aggregate.arguments {
                    collect_expr_outer_columns(argument, target_level, required);
                }
                if let Some(filter) = &aggregate.filter {
                    collect_expr_outer_columns(filter, target_level, required);
                }
            }
        }
        LogicalPlan::Having { input, predicate } => {
            collect_subquery_outer_columns(input, target_level, required);
            collect_expr_outer_columns(predicate, target_level, required);
        }
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            collect_subquery_outer_columns(input, target_level, required);
            for expression in expressions {
                collect_expr_outer_columns(expression, target_level, required);
            }
        }
        LogicalPlan::Unnest {
            input, expression, ..
        } => {
            collect_subquery_outer_columns(input, target_level, required);
            collect_expr_outer_columns(expression, target_level, required);
        }
        LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => {
            collect_subquery_outer_columns(input, target_level, required);
        }
    }
}

/// 式が参照する、外側のカラムを必要カラムの印に加える。
fn collect_expr_outer_columns(expr: &BoundExpr, target_level: usize, required: &mut [bool]) {
    match expr {
        BoundExpr::OuterColumn { level, index, .. } => {
            if *level == target_level
                && let Some(slot) = required.get_mut(*index)
            {
                *slot = true;
            }
        }
        BoundExpr::Column { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => {}
        BoundExpr::List { elements, .. } => {
            for element in elements {
                collect_expr_outer_columns(element, target_level, required);
            }
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => {
            collect_expr_outer_columns(expr, target_level, required);
        }
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_outer_columns(left, target_level, required);
            collect_expr_outer_columns(right, target_level, required);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_outer_columns(expr, target_level, required);
            for item in list {
                collect_expr_outer_columns(item, target_level, required);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_outer_columns(expr, target_level, required);
            collect_expr_outer_columns(low, target_level, required);
            collect_expr_outer_columns(high, target_level, required);
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            for argument in arguments {
                collect_expr_outer_columns(argument, target_level, required);
            }
            if let Some(filter) = filter {
                collect_expr_outer_columns(filter, target_level, required);
            }
        }
        BoundExpr::Subquery { plan, .. } | BoundExpr::Exists { plan, .. } => {
            collect_subquery_outer_columns(&plan.plan, target_level + 1, required);
        }
        BoundExpr::InSubquery { expr, plan, .. } => {
            collect_expr_outer_columns(expr, target_level, required);
            collect_subquery_outer_columns(&plan.plan, target_level + 1, required);
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                collect_expr_outer_columns(condition, target_level, required);
                collect_expr_outer_columns(result, target_level, required);
            }
            if let Some(else_expr) = else_expr {
                collect_expr_outer_columns(else_expr, target_level, required);
            }
        }
        BoundExpr::Coalesce { arguments, .. } => {
            for argument in arguments {
                collect_expr_outer_columns(argument, target_level, required);
            }
        }
        BoundExpr::Function { arguments, .. } => {
            for argument in arguments {
                collect_expr_outer_columns(argument, target_level, required);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_outer_columns(expr, target_level, required);
            collect_expr_outer_columns(pattern, target_level, required);
        }
    }
}

/// ウィンドウ関数が参照する入力カラムを、必要カラムの印に加える。
fn collect_window_columns(call: &WindowCall, required: &mut [bool]) {
    for expression in &call.arguments {
        collect_expr_columns(expression, required);
    }
    for expression in &call.partition_by {
        collect_expr_columns(expression, required);
    }
    for order in &call.order_by {
        collect_expr_columns(&order.expr, required);
    }
}

/// カラム位置を対応表で写す。
fn rewrite_columns(expr: &BoundExpr, remap: &[usize]) -> BoundExpr {
    map_expr_columns(expr, &|index| remap[index])
}

/// 射影を通り抜けられる条件なら、射影の入力のカラムを参照する条件へ写す。
///
/// 条件が参照する射影の出力カラムがすべてカラムの参照だけで作られている場合に
/// だけ写す。式を複製すると、エラーの発生する行が変わる可能性があるためである。
/// サブクエリを含む条件は、外側のカラムの位置が変わるため写さない。
fn rewrite_predicate_through_project(
    predicate: &BoundExpr,
    expressions: &[BoundExpr],
) -> Option<BoundExpr> {
    if expr_contains_subquery(predicate) {
        return None;
    }
    // 射影に計算式があると、条件より先に評価されていた式が評価されなくなる。
    // エラーの発生しうる式の評価順序を変えないため、参照だけの射影に限る
    if !expressions
        .iter()
        .all(|expression| matches!(expression, BoundExpr::Column { .. }))
    {
        return None;
    }
    let valid = core::cell::Cell::new(true);
    let mapped = map_expr_columns(predicate, &|index| match expressions.get(index) {
        Some(BoundExpr::Column { index: source, .. }) => *source,
        _ => {
            valid.set(false);
            0
        }
    });
    if valid.get() { Some(mapped) } else { None }
}

/// 式がサブクエリを含むかどうかを返す。
fn expr_contains_subquery(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } | BoundExpr::InSubquery { .. } => {
            true
        }
        BoundExpr::Column { .. }
        | BoundExpr::OuterColumn { .. }
        | BoundExpr::Literal { .. }
        | BoundExpr::Window { .. } => false,
        BoundExpr::List { elements, .. } => elements.iter().any(expr_contains_subquery),
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => expr_contains_subquery(expr),
        BoundExpr::Binary { left, right, .. } => {
            expr_contains_subquery(left) || expr_contains_subquery(right)
        }
        BoundExpr::InList { expr, list, .. } => {
            expr_contains_subquery(expr) || list.iter().any(expr_contains_subquery)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            arguments.iter().any(expr_contains_subquery)
                || filter.as_deref().is_some_and(expr_contains_subquery)
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches.iter().any(|(condition, result)| {
                expr_contains_subquery(condition) || expr_contains_subquery(result)
            }) || else_expr.as_deref().is_some_and(expr_contains_subquery)
        }
        BoundExpr::Coalesce { arguments, .. } => arguments.iter().any(expr_contains_subquery),
        BoundExpr::Function { arguments, .. } => arguments.iter().any(expr_contains_subquery),
        BoundExpr::Like { expr, pattern, .. } => {
            expr_contains_subquery(expr) || expr_contains_subquery(pattern)
        }
    }
}

/// 右側の式のカラム位置を、結合前の右側の位置に戻す。
fn shift_columns(expr: &BoundExpr, offset: usize) -> BoundExpr {
    map_expr_columns(expr, &|index| index - offset)
}

/// スキャンの射影から、テーブルの射影への対応表を作る。
fn projection_remap(scan_columns: &[usize], union_columns: &[usize]) -> Vec<usize> {
    scan_columns
        .iter()
        .map(|column| {
            union_columns
                .iter()
                .position(|candidate| candidate == column)
                .expect("scan column must be in the table projection")
        })
        .collect()
}

/// 2 つの条件があれば AND で結合する。
fn combine_optional(left: Option<BoundExpr>, right: Option<BoundExpr>) -> Option<BoundExpr> {
    match (left, right) {
        (Some(left), Some(right)) => Some(BoundExpr::Binary {
            op: BinaryOp::And,
            left: Box::new(left),
            right: Box::new(right),
            result: Type::Boolean,
        }),
        (Some(condition), None) | (None, Some(condition)) => Some(condition),
        (None, None) => None,
    }
}

/// 式を AND や OR で結合する。
fn combine_binary(predicates: Vec<BoundExpr>, op: BinaryOp) -> Option<BoundExpr> {
    let mut iter = predicates.into_iter();
    let mut result = iter.next()?;
    for predicate in iter {
        result = BoundExpr::Binary {
            op,
            left: Box::new(result),
            right: Box::new(predicate),
            result: Type::Boolean,
        };
    }
    Some(result)
}

/// 結合の条件を、左側だけの条件と右側だけの条件に分ける。
fn split_join_predicate(
    predicate: &BoundExpr,
    left_width: usize,
) -> (Option<BoundExpr>, Option<BoundExpr>) {
    // 条件の振り分けは split_join_filter と同じである。残りの条件は使わない。
    let (left_predicate, right_predicate, _remaining) = split_join_filter(predicate, left_width);
    (left_predicate, right_predicate)
}

/// 結合の上のフィルタ条件を、左側だけ、右側だけ、それ以外に分ける。
fn split_join_filter(
    predicate: &BoundExpr,
    left_width: usize,
) -> (Option<BoundExpr>, Option<BoundExpr>, Option<BoundExpr>) {
    let mut conjuncts = Vec::new();
    split_conjuncts(predicate, &mut conjuncts);
    let mut left_predicates = Vec::new();
    let mut right_predicates = Vec::new();
    let mut remaining_predicates = Vec::new();
    for conjunct in conjuncts {
        match predicate_side(conjunct, left_width) {
            Some(PredicateSide::Left) => left_predicates.push(conjunct.clone()),
            Some(PredicateSide::Right) => {
                right_predicates.push(shift_columns(conjunct, left_width));
            }
            None => remaining_predicates.push(conjunct.clone()),
        }
    }
    (
        combine_binary(left_predicates, BinaryOp::And),
        combine_binary(right_predicates, BinaryOp::And),
        combine_binary(remaining_predicates, BinaryOp::And),
    )
}

/// 条件がある場合だけ、入力の上にフィルタを被せる。
fn wrap_filter(input: &LogicalPlan, predicate: Option<BoundExpr>) -> LogicalPlan {
    match predicate {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate,
        },
        None => input.clone(),
    }
}

/// AND の連鎖を、条件ごとに分ける。
fn split_conjuncts<'a>(expr: &'a BoundExpr, out: &mut Vec<&'a BoundExpr>) {
    if let BoundExpr::Binary {
        op: BinaryOp::And,
        left,
        right,
        ..
    } = expr
    {
        split_conjuncts(left, out);
        split_conjuncts(right, out);
    } else {
        out.push(expr);
    }
}

/// 条件が参照するのが左側だけか、右側だけかを返す。
fn predicate_side(expr: &BoundExpr, left_width: usize) -> Option<PredicateSide> {
    let mut seen_left = false;
    let mut seen_right = false;
    collect_expr_side(expr, left_width, &mut seen_left, &mut seen_right);
    match (seen_left, seen_right) {
        (true, false) => Some(PredicateSide::Left),
        (false, true) => Some(PredicateSide::Right),
        _ => None,
    }
}

/// 条件が参照するカラムを、左右に分けて記録する。
fn collect_expr_side(
    expr: &BoundExpr,
    left_width: usize,
    seen_left: &mut bool,
    seen_right: &mut bool,
) {
    match expr {
        BoundExpr::Column { index, .. } => {
            if *index < left_width {
                *seen_left = true;
            } else {
                *seen_right = true;
            }
        }
        BoundExpr::OuterColumn { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => {}
        BoundExpr::List { elements, .. } => {
            for element in elements {
                collect_expr_side(element, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => {
            collect_expr_side(expr, left_width, seen_left, seen_right);
        }
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_side(left, left_width, seen_left, seen_right);
            collect_expr_side(right, left_width, seen_left, seen_right);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_side(expr, left_width, seen_left, seen_right);
            for item in list {
                collect_expr_side(item, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_side(expr, left_width, seen_left, seen_right);
            collect_expr_side(low, left_width, seen_left, seen_right);
            collect_expr_side(high, left_width, seen_left, seen_right);
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            for argument in arguments {
                collect_expr_side(argument, left_width, seen_left, seen_right);
            }
            if let Some(filter) = filter {
                collect_expr_side(filter, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => {}
        BoundExpr::InSubquery { expr, .. } => {
            collect_expr_side(expr, left_width, seen_left, seen_right);
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                collect_expr_side(condition, left_width, seen_left, seen_right);
                collect_expr_side(result, left_width, seen_left, seen_right);
            }
            if let Some(else_expr) = else_expr {
                collect_expr_side(else_expr, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Coalesce { arguments, .. } => {
            for argument in arguments {
                collect_expr_side(argument, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Function { arguments, .. } => {
            for argument in arguments {
                collect_expr_side(argument, left_width, seen_left, seen_right);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_side(expr, left_width, seen_left, seen_right);
            collect_expr_side(pattern, left_width, seen_left, seen_right);
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec;

    use super::optimize;
    use crate::binder::bind;
    use crate::parser::parse;
    use crate::plan::{BoundExpr, LogicalPlan, QueryPlan};
    use crate::schema::{ColumnDef, TableSchema};
    use crate::types::Type;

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
            ],
        }
    }

    fn plan(sql: &str) -> QueryPlan {
        let statement = parse(sql).expect("解析できる");
        bind(&schema(), &statement).expect("束縛できる")
    }

    /// プランをたどって最初のスキャンのカラムを返す。
    fn scan_columns(plan: &LogicalPlan) -> &[usize] {
        match plan {
            LogicalPlan::Scan { columns, .. } => columns,
            LogicalPlan::Values { .. } => panic!("VALUES を含むプランは枝刈りしない"),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Having { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Distinct { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Unnest { input, .. } => scan_columns(input),
            LogicalPlan::Subquery { input } => scan_columns(input),
            LogicalPlan::Window { input, .. } => scan_columns(input),
            LogicalPlan::Join { .. } => panic!("JOIN を含むプランは枝刈りしない"),
            LogicalPlan::SetOperation { .. } => panic!("集合演算を含むプランは枝刈りしない"),
        }
    }

    #[test]
    fn prunes_unused_columns() {
        // 参照されないカラムをスキャンから外す
        let result = optimize(&plan("SELECT id FROM events"));
        assert_eq!(scan_columns(&result.plan), &[0], "id だけを読む");
        match &result.plan {
            LogicalPlan::Project { expressions, .. } => {
                assert_eq!(
                    expressions[0],
                    BoundExpr::Column {
                        index: 0,
                        data_type: Type::Int64
                    },
                    "射影の位置を詰め直す"
                );
            }
            other => panic!("Project ではない: {other:?}"),
        }
        assert_eq!(result.output_columns.len(), 1, "出力列は保つ");
    }

    #[test]
    fn prunes_with_where_and_remaps_positions() {
        // WHERE と射影の両方から必要なカラムを集め、位置を詰め直す
        let result = optimize(&plan("SELECT value FROM events WHERE id > 1"));
        assert_eq!(scan_columns(&result.plan), &[0, 2], "id と value を読む");
        match &result.plan {
            LogicalPlan::Project {
                input, expressions, ..
            } => {
                assert_eq!(
                    expressions[0],
                    BoundExpr::Column {
                        index: 1,
                        data_type: Type::Int32
                    },
                    "value は 2 番目になる"
                );
                match &**input {
                    LogicalPlan::Filter { predicate, .. } => match predicate {
                        BoundExpr::Binary { left, .. } => {
                            assert_eq!(
                                **left,
                                BoundExpr::Column {
                                    index: 0,
                                    data_type: Type::Int64
                                },
                                "id は 1 番目になる"
                            );
                        }
                        other => panic!("Binary ではない: {other:?}"),
                    },
                    other => panic!("Filter ではない: {other:?}"),
                }
            }
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn prunes_aggregate_arguments_and_group_keys() {
        // 集計の引数と GROUP BY のキーだけを読む
        let result = optimize(&plan("SELECT kind, count(*) FROM events GROUP BY kind"));
        assert_eq!(scan_columns(&result.plan), &[1], "kind だけを読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Aggregate {
                    group_by,
                    aggregates,
                    ..
                } => {
                    assert_eq!(
                        group_by[0],
                        BoundExpr::Column {
                            index: 0,
                            data_type: Type::Varchar
                        },
                        "GROUP BY の位置を詰め直す"
                    );
                    assert!(aggregates[0].arguments.is_empty(), "count(*) は引数なし");
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }

        let result = optimize(&plan("SELECT count(value) FROM events"));
        assert_eq!(scan_columns(&result.plan), &[2], "value だけを読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(
                        aggregates[0].arguments,
                        vec![BoundExpr::Column {
                            index: 0,
                            data_type: Type::Int32
                        }],
                        "集計の引数を詰め直す"
                    );
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn prunes_multi_argument_aggregate_arguments() {
        // 複数引数の集計はすべての引数を読み、位置を詰め直す
        let result = optimize(&plan("SELECT arg_max(kind, value) FROM events"));
        assert_eq!(scan_columns(&result.plan), &[1, 2], "kind と value を読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(
                        aggregates[0].arguments,
                        vec![
                            BoundExpr::Column {
                                index: 0,
                                data_type: Type::Varchar
                            },
                            BoundExpr::Column {
                                index: 1,
                                data_type: Type::Int32
                            },
                        ],
                        "arg_max の両方の引数を詰め直す"
                    );
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn keeps_hidden_order_columns() {
        // ORDER BY の隠しカラムも読む
        let result = optimize(&plan("SELECT kind FROM events ORDER BY id"));
        assert_eq!(scan_columns(&result.plan), &[0, 1], "id と kind を読む");
        match &result.plan {
            LogicalPlan::Sort { keys, input } => {
                assert_eq!(keys[0].column_index, 1, "隠しカラムを参照する");
                match &**input {
                    LogicalPlan::Project { expressions, .. } => {
                        assert_eq!(
                            expressions[0],
                            BoundExpr::Column {
                                index: 1,
                                data_type: Type::Varchar
                            },
                            "kind の位置"
                        );
                        assert_eq!(
                            expressions[1],
                            BoundExpr::Column {
                                index: 0,
                                data_type: Type::Int64
                            },
                            "id の位置"
                        );
                    }
                    other => panic!("Project ではない: {other:?}"),
                }
            }
            other => panic!("Sort ではない: {other:?}"),
        }
    }

    #[test]
    fn keeps_having_and_aggregate_output_positions() {
        // 集計より上の式は集計の出力を参照するため、位置を変えない
        let result = optimize(&plan(
            "SELECT id, sum(value) FROM events GROUP BY id HAVING sum(value) > 1",
        ));
        assert_eq!(scan_columns(&result.plan), &[0, 2], "id と value を読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Having { predicate, input } => {
                    match predicate {
                        BoundExpr::Binary { left, .. } => {
                            assert!(
                                matches!(**left, BoundExpr::Column { index: 1, .. }),
                                "sum(value) の集計出力を参照する"
                            );
                        }
                        other => panic!("Binary ではない: {other:?}"),
                    }
                    match &**input {
                        LogicalPlan::Aggregate { group_by, .. } => {
                            assert_eq!(
                                group_by[0],
                                BoundExpr::Column {
                                    index: 0,
                                    data_type: Type::Int64
                                },
                                "GROUP BY の id"
                            );
                        }
                        other => panic!("Aggregate ではない: {other:?}"),
                    }
                }
                other => panic!("Having ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn optimize_is_idempotent() {
        // 2 回呼んでも結果が変わらない
        let original = plan("SELECT value FROM events WHERE id > 1 ORDER BY id");
        let once = optimize(&original);
        let twice = optimize(&once);
        assert_eq!(once, twice, "繰り返しても同じ");
    }

    #[test]
    fn count_star_needs_no_columns() {
        // count(*) はカラムを読まない
        let result = optimize(&plan("SELECT count(*) FROM events"));
        assert_eq!(scan_columns(&result.plan), &[], "カラムを読まない");
    }
}

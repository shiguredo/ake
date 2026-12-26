//! JOIN の実行。

use alloc::boxed::Box;
use alloc::format;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::Cell;

use hashbrown::HashMap;

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::operator::BinaryOp;
use crate::plan::{BoundExpr, JoinType, LogicalPlan};
use crate::types::Type;
use crate::value::Value;

use super::expression::{ValueKey, eval_expr};
use super::ops::BatchBuilder;
use super::{BatchSink, ExecContext, OUTPUT_BATCH_ROWS, collect_plan, eval_plan_into};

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
pub(super) fn join_batches_into(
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
pub(super) struct HashJoinSpec {
    /// 左側のキー。
    pub(super) left_expr: BoundExpr,
    /// 右側のキー。
    pub(super) right_expr: BoundExpr,
    /// 左側を build 側にするかどうか。
    pub(super) build_left: bool,
    /// 結合の種類。
    pub(super) join_type: JoinType,
    /// 左側のカラム数。
    pub(super) left_width: usize,
    /// 右側のカラム数。
    pub(super) right_width: usize,
}

/// ハッシュ結合の build 側を集め、probe 側をバッチごとに流す。
pub(super) fn stream_hash_join(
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
pub(super) fn hash_join_condition(
    condition: &BoundExpr,
    left_len: usize,
) -> Option<(BoundExpr, BoundExpr)> {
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
            arguments, filter, ..
        } => {
            let mut valid = true;
            for argument in arguments {
                valid = collect_expr_side(argument, left_len, seen_left, seen_right) && valid;
            }
            if let Some(filter) = filter {
                valid = collect_expr_side(filter, left_len, seen_left, seen_right) && valid;
            }
            valid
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
        BoundExpr::Function { arguments, .. } => {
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
            arguments,
            distinct,
            filter,
            data_type,
        } => BoundExpr::Aggregate {
            index: *index,
            function: *function,
            arguments: arguments
                .iter()
                .map(|argument| shift_expr(argument, offset))
                .collect(),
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
        BoundExpr::Function {
            function,
            arguments,
            data_type,
        } => BoundExpr::Function {
            function: *function,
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

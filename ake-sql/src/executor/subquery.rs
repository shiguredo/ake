//! サブクエリの評価。

use alloc::vec;
use core::cell::Cell;

use hashbrown::HashSet;

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::QueryPlan;
use crate::value::Value;

use super::expression::ValueKey;
use super::row::RowRef;
use super::{BatchSink, ExecContext, eval_plan_into, scan_counts};

/// 相関サブクエリのプランを、外側の行を渡して評価し、出力バッチをコールバックへ渡す。
///
/// 外側の行ごとに同じテーブルを読み直すため、スキャン回数をこのプラン用に
/// 数え直し、終わったら元に戻す。
fn eval_correlated_plan_into(
    plan: &QueryPlan,
    row: RowRef<'_>,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    // 外側の行は、サブクエリを評価している間ずっと参照されるため、値を複写して持つ
    let outer_row = row.to_vec()?;
    let saved_remaining = core::mem::replace(&mut context.remaining, scan_counts(&plan.plan));
    context.outer_rows.push(outer_row);
    let result = eval_plan_into(&plan.plan, context, sink, stop);
    context.outer_rows.pop();
    context.remaining = saved_remaining;
    result
}

/// スカラーサブクエリを評価する。
pub(super) fn eval_scalar_subquery(
    plan: &QueryPlan,
    correlated: bool,
    row: RowRef<'_>,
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
pub(super) fn eval_in_subquery_set(
    plan: &QueryPlan,
    correlated: bool,
    row: RowRef<'_>,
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
pub(super) fn eval_exists_subquery(
    plan: &QueryPlan,
    correlated: bool,
    row: RowRef<'_>,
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

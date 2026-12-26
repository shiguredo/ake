//! 集計の実行。

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;

use hashbrown::{HashMap, HashSet};

use crate::aggregate::AggregateFunction;
use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::{AggregateCall, BoundExpr, LogicalPlan};
use crate::types::Type;
use crate::value::Value;

use super::expression::{
    ValueKey, compare_non_null_values, eval_expr, value_to_f64, value_to_i128,
};
use super::ops::BatchBuilder;
use super::{BatchSink, ExecContext, OUTPUT_BATCH_ROWS, eval_plan_into};

/// 集計の入力を 1 バッチずつ処理する。
pub(super) fn aggregate_update(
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
            update_aggregate_state(state, call, &row, context)?;
        }
    }
    Ok(())
}

/// 集計の引数を評価して状態を更新する。
pub(super) fn update_aggregate_state(
    state: &mut AggregateState,
    call: &AggregateCall,
    row: &[Value],
    context: &mut ExecContext,
) -> Result<(), ExecError> {
    let mut values = Vec::new();
    for argument in &call.arguments {
        values.push(eval_expr(argument, row, context)?);
    }
    state.update(&values)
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
pub(super) fn stream_aggregate(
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

/// 集計の初期状態を作る。
pub(super) fn aggregate_state(call: &AggregateCall) -> Result<AggregateState, ExecError> {
    let argument_types: Vec<Type> = call
        .arguments
        .iter()
        .map(|argument| argument.data_type())
        .collect();
    let argument_type = argument_types.first().copied();
    let state = match call.function {
        AggregateFunction::Count => Ok(AggregateState::Count { count: 0 }),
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
            Some(Type::Decimal { .. })
            | Some(Type::Varchar)
            | Some(Type::Binary)
            | Some(Type::Timestamp)
            | Some(Type::Timestamptz)
            | Some(Type::Date)
            | Some(Type::Time) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported sum argument",
            )),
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
            Some(Type::Boolean)
            | Some(Type::Varchar)
            | Some(Type::Binary)
            | Some(Type::Timestamp)
            | Some(Type::Timestamptz)
            | Some(Type::Date)
            | Some(Type::Time) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported avg argument",
            )),
        },
        AggregateFunction::ArgMax => match argument_types.as_slice() {
            [arg_type, value_type] if !arg_type.is_decimal() && !value_type.is_decimal() => {
                Ok(AggregateState::ArgMax {
                    arg: None,
                    value: None,
                })
            }
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported arg_max argument",
            )),
        },
        AggregateFunction::ArgMin => match argument_types.as_slice() {
            [arg_type, value_type] if !arg_type.is_decimal() && !value_type.is_decimal() => {
                Ok(AggregateState::ArgMin {
                    arg: None,
                    value: None,
                })
            }
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported arg_min argument",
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
pub(super) enum AggregateState {
    /// count。
    Count {
        /// 件数。
        count: i64,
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
    /// arg_max。
    ArgMax {
        /// 現在の最大値に対応する arg の値。
        arg: Option<Value>,
        /// 現在の最大値。
        value: Option<Value>,
    },
    /// arg_min。
    ArgMin {
        /// 現在の最小値に対応する arg の値。
        arg: Option<Value>,
        /// 現在の最小値。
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
    /// 1 行分の引数の値で状態を更新する。
    ///
    /// `values` は式の引数を評価した結果である。`count(*)` は引数がない
    /// 空のスライスで表す。
    pub(super) fn update(&mut self, values: &[Value]) -> Result<(), ExecError> {
        match self {
            Self::Count { count } => {
                // 引数がなければ count(*)、あれば最初の引数が NULL でない行だけ数える
                let should_count = match values.first() {
                    Some(value) => !value.is_null(),
                    None => true,
                };
                if should_count {
                    *count = count
                        .checked_add(1)
                        .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "count overflow"))?;
                }
            }
            Self::SumInt { sum, has_value }
                if let Some(value) = values.first()
                    && !value.is_null() =>
            {
                *sum = sum
                    .checked_add(value_to_i128(value)?)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "sum overflow"))?;
                *has_value = true;
            }
            Self::SumFloat { sum, has_value }
                if let Some(value) = values.first()
                    && !value.is_null() =>
            {
                *sum += value_to_f64(value)?;
                *has_value = true;
            }
            Self::Min { value: current }
                if let Some(value) = values.first()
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
                if let Some(value) = values.first()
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
            Self::ArgMax {
                arg: current_arg,
                value: current_value,
            } => {
                if let [arg, value] = values
                    && !arg.is_null()
                    && !value.is_null()
                {
                    let replace = match current_value {
                        Some(current) => {
                            compare_non_null_values(value, current) == Ordering::Greater
                        }
                        None => true,
                    };
                    if replace {
                        *current_arg = Some(arg.clone());
                        *current_value = Some(value.clone());
                    }
                }
            }
            Self::ArgMin {
                arg: current_arg,
                value: current_value,
            } => {
                if let [arg, value] = values
                    && !arg.is_null()
                    && !value.is_null()
                {
                    let replace = match current_value {
                        Some(current) => compare_non_null_values(value, current) == Ordering::Less,
                        None => true,
                    };
                    if replace {
                        *current_arg = Some(arg.clone());
                        *current_value = Some(value.clone());
                    }
                }
            }
            Self::AvgInt { sum, count }
                if let Some(value) = values.first()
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
                if let Some(value) = values.first()
                    && !value.is_null() =>
            {
                *sum += value_to_f64(value)?;
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "avg count overflow"))?;
            }
            Self::Distinct { inner, seen } => {
                if values.is_empty() {
                    inner.update(values)?;
                } else {
                    let key = ValueKey(values.to_vec());
                    if seen.insert(key) {
                        inner.update(values)?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// 集計結果を返す。
    pub(super) fn result(&self) -> Value {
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
            Self::ArgMax { arg, .. } | Self::ArgMin { arg, .. } => {
                arg.clone().unwrap_or(Value::Null)
            }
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

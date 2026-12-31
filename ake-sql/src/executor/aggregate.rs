//! 集計の実行。

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;

use hashbrown::{HashMap, HashSet};

use crate::aggregate::AggregateFunction;
use crate::batch::Batch;
use crate::decimal::{Decimal, DecimalError};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::interval::Interval;
use crate::plan::{AggregateCall, BoundExpr, LogicalPlan};
use crate::types::Type;
use crate::value::Value;

use super::expression::{
    ValueKey, compare_non_null_values, eval_expr, value_to_f64, value_to_i128,
};
use super::ops::BatchBuilder;
use super::row::{RowKeyRef, RowRef, SelectedRowKeyRef};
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
    // グループ化のキーがなければ、ただ 1 つのグループだけを更新する
    if group_by.is_empty() {
        let states = groups.get_mut(&ValueKey(Vec::new())).ok_or_else(|| {
            ExecError::new(ExecErrorKind::InvalidPlan, "aggregate group is missing")
        })?;
        let mut arguments = Vec::new();
        for index in 0..batch.num_rows {
            let row = RowRef::of(batch, index)?;
            update_row_states(states, aggregates, row, context, &mut arguments)?;
        }
        return Ok(());
    }
    // グループ化のキーがすべてカラムの参照なら、行の値を複写せずに検索する
    let group_columns: Option<Vec<usize>> = group_by
        .iter()
        .map(|expression| match expression {
            BoundExpr::Column { index, .. } => Some(*index),
            _ => None,
        })
        .collect();
    if let Some(group_columns) = group_columns {
        let mut arguments = Vec::new();
        for index in 0..batch.num_rows {
            let row = RowRef::of(batch, index)?;
            let lookup = SelectedRowKeyRef::new(batch, index, &group_columns);
            let states = match groups.get_mut(&lookup) {
                Some(states) => states,
                None => {
                    let mut values = Vec::with_capacity(group_columns.len());
                    for &column_index in &group_columns {
                        values.push(row.value(column_index)?.clone());
                    }
                    groups
                        .entry(ValueKey(values))
                        .or_insert_with(|| initial_states.to_vec())
                }
            };
            update_row_states(states, aggregates, row, context, &mut arguments)?;
        }
        return Ok(());
    }
    // グループのキーと集計の引数は、行ごとに確保し直さずに使い回す
    let mut key_values = Vec::new();
    let mut arguments = Vec::new();
    for index in 0..batch.num_rows {
        let row = RowRef::of(batch, index)?;
        key_values.clear();
        for expression in group_by {
            key_values.push(eval_expr(expression, row, context)?);
        }
        // 既にあるグループは、キーを複写せずに検索する。新しいグループのときだけ、
        // キーの値を表へ移す
        let states = match groups.get_mut(&RowKeyRef(RowRef::Values(&key_values))) {
            Some(states) => states,
            None => groups
                .entry(ValueKey(core::mem::take(&mut key_values)))
                .or_insert_with(|| initial_states.to_vec()),
        };
        update_row_states(states, aggregates, row, context, &mut arguments)?;
    }
    Ok(())
}

/// 1 行分の値を、グループの集計の状態へ反映する。
fn update_row_states(
    states: &mut [AggregateState],
    aggregates: &[AggregateCall],
    row: RowRef<'_>,
    context: &mut ExecContext,
    arguments: &mut Vec<Value>,
) -> Result<(), ExecError> {
    for (state, call) in states.iter_mut().zip(aggregates.iter()) {
        if let Some(filter) = &call.filter {
            let passes = matches!(eval_expr(filter, row, context)?, Value::Boolean(true));
            if !passes {
                continue;
            }
        }
        update_aggregate_state(state, call, row, context, arguments)?;
    }
    Ok(())
}

/// 集計の引数を評価して状態を更新する。
///
/// `arguments` は引数の値を入れる作業用の領域である。呼び出しのたびに空にしてから
/// 使うため、中身を引き継がない。行ごとに確保し直さないよう、呼び出し側が使い回す。
pub(super) fn update_aggregate_state(
    state: &mut AggregateState,
    call: &AggregateCall,
    row: RowRef<'_>,
    context: &mut ExecContext,
    arguments: &mut Vec<Value>,
) -> Result<(), ExecError> {
    arguments.clear();
    for argument in &call.arguments {
        arguments.push(eval_expr(argument, row, context)?);
    }
    state.update(arguments)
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
            Some(Type::Decimal { .. }) => Ok(AggregateState::SumDecimal { sum: None }),
            Some(Type::Varchar)
            | Some(Type::Binary)
            | Some(Type::Timestamp)
            | Some(Type::Timestamptz)
            | Some(Type::Date)
            | Some(Type::Time)
            | Some(Type::Interval)
            | Some(Type::List(_)) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported sum argument",
            )),
        },
        AggregateFunction::Min => match argument_type {
            None | Some(Type::List(_)) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported min argument",
            )),
            Some(_) => Ok(AggregateState::Min { value: None }),
        },
        AggregateFunction::Max => match argument_type {
            None | Some(Type::List(_)) => Err(ExecError::new(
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
            Some(Type::Interval) => Ok(AggregateState::AvgInterval {
                sum: Interval::new(0, 0, 0),
                count: 0,
            }),
            Some(Type::Boolean)
            | Some(Type::Varchar)
            | Some(Type::Binary)
            | Some(Type::Timestamp)
            | Some(Type::Timestamptz)
            | Some(Type::Date)
            | Some(Type::Time)
            | Some(Type::List(_)) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported avg argument",
            )),
        },
        AggregateFunction::ArgMax => match argument_types.as_slice() {
            [_, _] => Ok(AggregateState::ArgMax {
                arg: None,
                value: None,
            }),
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported arg_max argument",
            )),
        },
        AggregateFunction::ArgMin => match argument_types.as_slice() {
            [_, _] => Ok(AggregateState::ArgMin {
                arg: None,
                value: None,
            }),
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported arg_min argument",
            )),
        },
        AggregateFunction::Median => match argument_type {
            Some(Type::Int32) | Some(Type::Int64) | Some(Type::Int128) | Some(Type::Float32)
            | Some(Type::Float64) | Some(Type::Null) | None => Ok(AggregateState::Quantile {
                samples: Vec::new(),
                position: 0.5,
                method: QuantileMethod::Continuous,
                data_type: call.data_type,
            }),
            Some(_) => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported median argument",
            )),
        },
        AggregateFunction::QuantileCont | AggregateFunction::QuantileDisc => {
            let position = match call.arguments.get(1) {
                Some(BoundExpr::Literal {
                    value: Value::Float64(position),
                }) => *position,
                _ => {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        "quantile position is not a literal",
                    ));
                }
            };
            let method = if call.function == AggregateFunction::QuantileDisc {
                QuantileMethod::Discrete
            } else {
                QuantileMethod::Continuous
            };
            match argument_type {
                Some(Type::Int32) | Some(Type::Int64) | Some(Type::Int128)
                | Some(Type::Float32) | Some(Type::Float64) | Some(Type::Null) | None => {
                    Ok(AggregateState::Quantile {
                        samples: Vec::new(),
                        position,
                        method,
                        data_type: call.data_type,
                    })
                }
                Some(_) => Err(ExecError::new(
                    ExecErrorKind::Unsupported,
                    "unsupported quantile argument",
                )),
            }
        }
        AggregateFunction::StringAgg => match argument_types.as_slice() {
            [Type::Varchar, Type::Varchar | Type::Null] => Ok(AggregateState::StringAgg {
                result: None,
                separator: None,
                separator_is_null: false,
                separator_initialized: false,
            }),
            _ => Err(ExecError::new(
                ExecErrorKind::Unsupported,
                "unsupported string_agg argument",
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
    /// DECIMAL の sum。
    SumDecimal {
        /// 合計。値が 1 つもなければ `None`。
        sum: Option<Decimal>,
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
    /// INTERVAL の avg。
    AvgInterval {
        /// フィールドごとの合計。
        sum: Interval,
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
    /// 分位点。
    Quantile {
        /// NULL を除いた入力値。
        samples: Vec<Value>,
        /// 分位点。0 から 1、または -1 から 1。
        position: f64,
        /// 補間の有無。
        method: QuantileMethod,
        /// 結果の型。
        data_type: Type,
    },
    /// string_agg。
    StringAgg {
        /// 連結した文字列。まだ値がなければ `None`。
        result: Option<String>,
        /// 区切り文字。最初の行で確定する。
        separator: Option<String>,
        /// 区切り文字が NULL かどうか。
        separator_is_null: bool,
        /// 区切り文字を確定したかどうか。
        separator_initialized: bool,
    },
}

/// 分位点の計算方法。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum QuantileMethod {
    /// 隣接する値の間を線形補間する。
    Continuous,
    /// 入力にある値をそのまま選ぶ。
    Discrete,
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
            Self::SumDecimal { sum }
                if let Some(value) = values.first()
                    && !value.is_null() =>
            {
                let Value::Decimal(decimal) = value else {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!("decimal required for sum: actual={}", value.data_type()),
                    ));
                };
                let decimal =
                    Decimal::new(decimal.value(), Decimal::MAX_PRECISION, decimal.scale())
                        .map_err(decimal_aggregate_error)?;
                *sum = Some(match *sum {
                    Some(current) => current
                        .add(decimal, Decimal::MAX_PRECISION)
                        .map_err(decimal_aggregate_error)?,
                    None => decimal,
                });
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
            Self::AvgInterval { sum, count }
                if let Some(value) = values.first()
                    && !value.is_null() =>
            {
                let Value::Interval(value) = value else {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!("interval required for avg: actual={}", value.data_type()),
                    ));
                };
                *sum = sum.add(*value).map_err(aggregate_time_error)?;
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| ExecError::new(ExecErrorKind::Overflow, "avg count overflow"))?;
            }
            Self::Quantile { samples, .. } => {
                if let Some(value) = values.first()
                    && !value.is_null()
                {
                    samples.push(value.clone());
                }
            }
            Self::StringAgg {
                result,
                separator,
                separator_is_null,
                separator_initialized,
            } => {
                if !*separator_initialized {
                    *separator_initialized = true;
                    match values.get(1) {
                        Some(Value::Varchar(value)) => {
                            *separator = Some(value.clone());
                        }
                        Some(Value::Null) => {
                            *separator_is_null = true;
                        }
                        Some(other) => {
                            return Err(ExecError::new(
                                ExecErrorKind::Type,
                                format!(
                                    "string_agg separator must be VARCHAR: actual={}",
                                    other.data_type()
                                ),
                            ));
                        }
                        None => {
                            return Err(ExecError::new(
                                ExecErrorKind::InvalidPlan,
                                "string_agg separator argument is missing",
                            ));
                        }
                    }
                }
                if *separator_is_null {
                    return Ok(());
                }
                let Some(value) = values.first() else {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        "string_agg value argument is missing",
                    ));
                };
                if value.is_null() {
                    return Ok(());
                }
                let Value::Varchar(value) = value else {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!(
                            "string_agg value must be VARCHAR: actual={}",
                            value.data_type()
                        ),
                    ));
                };
                match result {
                    Some(current) => {
                        current.push_str(separator.as_deref().unwrap_or_default());
                        current.push_str(value);
                    }
                    None => {
                        *result = Some(value.clone());
                    }
                }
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
            Self::SumDecimal { sum } => sum.map(Value::Decimal).unwrap_or(Value::Null),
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
            Self::AvgInterval { sum, count } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Interval(interval_average(*sum, *count))
                }
            }
            Self::Quantile {
                samples,
                position,
                method,
                data_type,
            } => quantile_result(samples, *position, *method, *data_type),
            Self::StringAgg { result, .. } => {
                result.clone().map(Value::Varchar).unwrap_or(Value::Null)
            }
            Self::Distinct { inner, .. } => inner.result(),
        }
    }
}

/// 分位点の結果を計算する。
///
/// 空の場合は NULL を返す。補間ありの分位点は `p * (n - 1)` の位置を線形補間し、
/// 補間なしの分位点は `ceil(p * n) - 1` 番目を選ぶ。位置が負の場合は、補間ありは
/// `1 + p` の位置に読み替え、補間なしは降順で同じ位置を選ぶ。
fn quantile_result(
    samples: &[Value],
    position: f64,
    method: QuantileMethod,
    data_type: Type,
) -> Value {
    if samples.is_empty() {
        return Value::Null;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(compare_non_null_values);
    match method {
        QuantileMethod::Discrete => {
            let p = position.abs().min(1.0);
            let product = p * sorted.len() as f64;
            let truncated = product as usize;
            let ceiling = if product == truncated as f64 {
                truncated
            } else {
                truncated + 1
            };
            let index = ceiling.saturating_sub(1).min(sorted.len() - 1);
            let selected = if position < 0.0 {
                &sorted[sorted.len() - 1 - index]
            } else {
                &sorted[index]
            };
            selected.clone()
        }
        QuantileMethod::Continuous => {
            let p = if position < 0.0 {
                1.0 + position
            } else {
                position
            };
            let p = p.clamp(0.0, 1.0);
            let index = p * (sorted.len() - 1) as f64;
            let lower = index as usize;
            let upper = if index == lower as f64 {
                lower
            } else {
                lower + 1
            };
            let fraction = index - lower as f64;
            let left = numeric_value_as_f64(&sorted[lower]);
            let right = numeric_value_as_f64(&sorted[upper]);
            let value = left + (right - left) * fraction;
            match data_type {
                Type::Float32 => Value::Float32(value as f32),
                _ => Value::Float64(value),
            }
        }
    }
}

/// 分位点の計算で使う数値へ変換する。
pub(super) fn numeric_value_as_f64(value: &Value) -> f64 {
    match value {
        Value::Int32(value) => f64::from(*value),
        Value::Int64(value) => *value as f64,
        Value::Int128(value) => *value as f64,
        Value::Float32(value) => f64::from(*value),
        Value::Float64(value) => *value,
        _ => 0.0,
    }
}

/// DECIMAL の集計で起きたエラーを実行時エラーにする。
fn decimal_aggregate_error(error: DecimalError) -> ExecError {
    ExecError::new(
        ExecErrorKind::Overflow,
        format!("decimal aggregate overflow: {error}"),
    )
}

/// INTERVAL の平均を DuckDB 2.0.1 の手順で計算する。
///
/// 月の余りを 30 日として日へ配分し、日の余りをマイクロ秒へ配分する。マイクロ秒の
/// 余りは件数で割らずにそのまま足す。これは DuckDB の
/// `IntervalAverageOperation::Finalize` と同じ計算である。
fn interval_average(sum: Interval, count: i64) -> Interval {
    let count = i128::from(count);
    let months = i128::from(sum.months()) / count;
    let mut months_remainder = i128::from(sum.months()) % count;
    let days_base = i128::from(sum.days()) / count;
    let mut days_remainder = i128::from(sum.days()) % count;
    let micros_base = i128::from(sum.micros()) / count;
    let mut micros_remainder = i128::from(sum.micros()) % count;

    months_remainder *= 30;
    let days = days_base + months_remainder / count;
    days_remainder += months_remainder % count;

    let shifted_days = days_remainder * MICROS_PER_DAY;
    micros_remainder += shifted_days / count;
    let micros = micros_base + micros_remainder;

    // DuckDB は結果をそれぞれのフィールドの幅へ代入する。極端な件数では
    // 桁あふれするが、通常の範囲ではここで切り捨てが起きない。
    Interval::new(months as i32, days as i32, micros as i64)
}

/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i128 = 86_400_000_000;

/// 集計中の時間計算のエラーを実行エラーへ変換する。
fn aggregate_time_error(error: crate::time::TimeError) -> ExecError {
    match error {
        crate::time::TimeError::OutOfRange => {
            ExecError::new(ExecErrorKind::Overflow, "interval aggregate overflow")
        }
        crate::time::TimeError::InvalidFormat | crate::time::TimeError::InvalidDate => {
            ExecError::new(ExecErrorKind::Type, "invalid time value in aggregate")
        }
    }
}

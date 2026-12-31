//! 式の評価と型変換。

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};

use hashbrown::HashSet;

use crate::decimal::{Decimal, DecimalError};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::interval::{self, Interval};
use crate::json_functions::{self, JsonArrayElement};
use crate::operator::{BinaryOp, UnaryOp};
use crate::plan::{BoundExpr, QueryPlan, plan_contains_outer_column};
use crate::time;
use crate::types::{ListElement, Type};
use crate::value::Value;

use super::row::{RowKeyRef, RowRef};
use super::subquery::{eval_exists_subquery, eval_in_subquery_set, eval_scalar_subquery};
use super::{CachedSubquery, ExecContext};

/// 式を 1 行の値で評価する。
pub(super) fn eval_expr(
    expr: &BoundExpr,
    row: RowRef<'_>,
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    match expr {
        BoundExpr::Column { index, .. } => row.value(*index).cloned(),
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
        BoundExpr::List {
            elements,
            element_type,
            ..
        } => {
            let mut values = Vec::with_capacity(elements.len());
            for element in elements {
                values.push(eval_expr(element, row, context)?);
            }
            Ok(Value::List {
                element_type: *element_type,
                values,
            })
        }
        BoundExpr::Cast { expr, to, try_cast } => {
            let value = eval_expr(expr, row, context)?;
            if *try_cast {
                Ok(cast_value(value, *to).unwrap_or(Value::Null))
            } else {
                cast_value(value, *to)
            }
        }
        BoundExpr::Binary {
            op,
            left,
            right,
            result,
        } => {
            let left = eval_operand(left, row, context)?;
            let right = eval_operand(right, row, context)?;
            eval_binary(*op, &left, &right, *result)
        }
        BoundExpr::Unary { op, expr, .. } => {
            let value = eval_operand(expr, row, context)?;
            eval_unary(*op, &value)
        }
        BoundExpr::IsNull { expr, negated } => {
            let value = eval_operand(expr, row, context)?;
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
            let correlated = subquery_is_correlated(key, plan, context);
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
            let value = eval_operand(expr, row, context)?;
            let key = (span.start(), span.end());
            let correlated = subquery_is_correlated(key, plan, context);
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
            let correlated = subquery_is_correlated(key, plan, context);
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
        BoundExpr::Function {
            function,
            arguments,
            ..
        } => {
            let mut values = Vec::new();
            for argument in arguments {
                values.push(eval_expr(argument, row, context)?);
            }
            function.evaluate(&values)
        }
        BoundExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let value = eval_operand(expr, row, context)?;
            let pattern = eval_operand(pattern, row, context)?;
            eval_like(&value, &pattern, *negated, *case_insensitive)
        }
    }
}

/// 式を 1 行の値で評価する。値を複写せずに済む場合は、参照を返す。
///
/// カラムの参照とリテラルは、行と式が持つ値をそのまま指す。比較や算術のように値を
/// 読むだけの演算では、文字列などの複写を避けられる。それ以外の式は [`eval_expr`] で
/// 評価する。評価の順序と返すエラーは [`eval_expr`] と同じである。
fn eval_operand<'a>(
    expr: &'a BoundExpr,
    row: RowRef<'a>,
    context: &mut ExecContext,
) -> Result<Cow<'a, Value>, ExecError> {
    match expr {
        BoundExpr::Column { index, .. } => row.value(*index).map(Cow::Borrowed),
        BoundExpr::Literal { value } => Ok(Cow::Borrowed(value)),
        _ => eval_expr(expr, row, context).map(Cow::Owned),
    }
}

/// サブクエリが外側の行を参照するかどうかを返す。
///
/// プランをたどって調べた結果を、サブクエリの式の位置をキーにして覚えておく。
/// 行ごとにプランをたどり直さないためである。
fn subquery_is_correlated(
    key: (usize, usize),
    plan: &QueryPlan,
    context: &mut ExecContext,
) -> bool {
    if let Some(correlated) = context.subquery_correlations.get(&key) {
        return *correlated;
    }
    let correlated = plan_contains_outer_column(&plan.plan);
    context.subquery_correlations.insert(key, correlated);
    correlated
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
///
/// `%` は 0 文字以上の任意の文字の並びに、`_` は任意の 1 文字に一致する。文字は
/// Unicode のスカラー値で数える。
///
/// 作業用の領域を確保せずに、先頭から 1 文字ずつ照合する。一致しなくなったら、
/// 直近の `%` に 1 文字多く割り当ててやり直す。直近の `%` より前の `%` へ戻る必要はない。
/// 前の `%` に多く割り当てて一致する場合は、直近の `%` に多く割り当てても一致するためである。
/// 最悪の計算量は、文字列の長さとパターンの長さの積に比例する。
fn like_matches(text: &str, pattern: &str) -> bool {
    // まだ照合していない文字列とパターン
    let mut text_rest = text.chars();
    let mut pattern_rest = pattern.chars();
    // 直近の `%` の直後のパターンと、その `%` の後ろを照合し始める文字列の位置
    let mut retry: Option<(core::str::Chars<'_>, core::str::Chars<'_>)> = None;
    loop {
        let mut pattern_next = pattern_rest.clone();
        match pattern_next.next() {
            Some('%') => {
                // まず `%` を 0 文字に割り当てて、続きを照合する
                pattern_rest = pattern_next;
                retry = Some((pattern_rest.clone(), text_rest.clone()));
                continue;
            }
            Some(pattern_char) => {
                let mut text_next = text_rest.clone();
                if let Some(text_char) = text_next.next()
                    && (pattern_char == '_' || pattern_char == text_char)
                {
                    pattern_rest = pattern_next;
                    text_rest = text_next;
                    continue;
                }
            }
            None => {
                if text_rest.as_str().is_empty() {
                    return true;
                }
            }
        }
        // 一致しなかった。直近の `%` に 1 文字多く割り当てて、その直後からやり直す
        let Some((retry_pattern, retry_text)) = &mut retry else {
            return false;
        };
        if retry_text.next().is_none() {
            // 割り当てられる文字が残っていない
            return false;
        }
        pattern_rest = retry_pattern.clone();
        text_rest = retry_text.clone();
    }
}

/// 二項演算を評価する。
fn eval_binary(
    op: BinaryOp,
    left: &Value,
    right: &Value,
    result: Type,
) -> Result<Value, ExecError> {
    match op {
        BinaryOp::And => eval_and_values(left, right),
        BinaryOp::Or => eval_or_values(left, right),
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::Lte
        | BinaryOp::Gt
        | BinaryOp::Gte => Ok(eval_comparison(left, right, op)),
        BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => {
            Ok(Value::Boolean(eval_is_distinct_from(left, right, op)))
        }
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod => {
            if left.is_null() || right.is_null() {
                Ok(Value::Null)
            } else {
                eval_arithmetic(op, left, right, result)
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
        BinaryOp::Concat => eval_concat(left, right),
    }
}

/// NULL を含めて 2 つの値が異なるかどうかを判定する。
fn eval_is_distinct_from(left: &Value, right: &Value, op: BinaryOp) -> bool {
    let distinct = match (left.is_null(), right.is_null()) {
        // NULL どうしは異ならない。
        (true, true) => false,
        // 片方だけが NULL なら異なる。
        (true, false) | (false, true) => true,
        (false, false) => compare_non_null_values(left, right) != Ordering::Equal,
    };
    if op == BinaryOp::IsNotDistinctFrom {
        !distinct
    } else {
        distinct
    }
}

/// 連結演算子 `||` を評価する。
fn eval_concat(left: &Value, right: &Value) -> Result<Value, ExecError> {
    if left.is_null() || right.is_null() {
        return Ok(Value::Null);
    }
    match (left, right) {
        (Value::Binary(left), Value::Binary(right)) => {
            let mut bytes = left.clone();
            bytes.extend_from_slice(right);
            Ok(Value::Binary(bytes))
        }
        (left, right) => {
            let mut text = concat_text(left)?;
            text.push_str(&concat_text(right)?);
            Ok(Value::Varchar(text))
        }
    }
}

/// 連結のために値を文字列へ変換する。
fn concat_text(value: &Value) -> Result<String, ExecError> {
    match value {
        Value::Varchar(value) => Ok(value.clone()),
        Value::Boolean(value) => Ok(String::from(if *value { "true" } else { "false" })),
        Value::Int32(value) => Ok(value.to_string()),
        Value::Int64(value) => Ok(value.to_string()),
        Value::Int128(value) => Ok(value.to_string()),
        Value::Decimal(decimal) => Ok(decimal.to_string()),
        other => Err(ExecError::new(
            ExecErrorKind::Type,
            format!(
                "cannot concatenate value of type: actual={}",
                other.data_type()
            ),
        )),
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
            Value::Interval(interval) => interval
                .neg()
                .map(Value::Interval)
                .map_err(time_arithmetic_error),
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
fn eval_arithmetic(
    op: BinaryOp,
    left: &Value,
    right: &Value,
    result: Type,
) -> Result<Value, ExecError> {
    match (left, right) {
        // DATE と INTEGER の加減算。整数は INTEGER だけを受け付ける。
        (Value::Date(date), Value::Int32(delta)) => match op {
            BinaryOp::Add => time::add_days_to_date(*date, *delta)
                .map(Value::Date)
                .map_err(time_arithmetic_error),
            BinaryOp::Sub => time::subtract_days_from_date(*date, *delta)
                .map(Value::Date)
                .map_err(time_arithmetic_error),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                "unsupported date and integer operator",
            )),
        },
        (Value::Int32(delta), Value::Date(date)) if op == BinaryOp::Add => {
            time::add_days_to_date(*date, *delta)
                .map(Value::Date)
                .map_err(time_arithmetic_error)
        }
        // DATE どうしの差は BIGINT の日数になる。
        (Value::Date(left), Value::Date(right)) if op == BinaryOp::Sub => {
            Ok(Value::Int64(i64::from(*left) - i64::from(*right)))
        }
        // INTERVAL どうしの加減算。
        (Value::Interval(left), Value::Interval(right)) => match op {
            BinaryOp::Add => left
                .add(*right)
                .map(Value::Interval)
                .map_err(time_arithmetic_error),
            BinaryOp::Sub => left
                .sub(*right)
                .map(Value::Interval)
                .map_err(time_arithmetic_error),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                "unsupported interval operator",
            )),
        },
        // TIMESTAMP と INTERVAL。
        (Value::Timestamp(timestamp), Value::Interval(interval)) => match op {
            BinaryOp::Add => time::add_interval_to_timestamp(*timestamp, interval)
                .map(Value::Timestamp)
                .map_err(time_arithmetic_error),
            BinaryOp::Sub => time::sub_interval_from_timestamp(*timestamp, interval)
                .map(Value::Timestamp)
                .map_err(time_arithmetic_error),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                "unsupported timestamp and interval operator",
            )),
        },
        (Value::Interval(interval), Value::Timestamp(timestamp)) if op == BinaryOp::Add => {
            time::add_interval_to_timestamp(*timestamp, interval)
                .map(Value::Timestamp)
                .map_err(time_arithmetic_error)
        }
        // TIMESTAMPTZ と INTERVAL。セッションのタイムゾーンは UTC 固定なので、
        // UTC のマイクロ秒に対してそのまま足し引きする。
        (Value::Timestamptz(timestamp), Value::Interval(interval)) => match op {
            BinaryOp::Add => time::add_interval_to_timestamp(*timestamp, interval)
                .map(Value::Timestamptz)
                .map_err(time_arithmetic_error),
            BinaryOp::Sub => time::sub_interval_from_timestamp(*timestamp, interval)
                .map(Value::Timestamptz)
                .map_err(time_arithmetic_error),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                "unsupported timestamptz and interval operator",
            )),
        },
        (Value::Interval(interval), Value::Timestamptz(timestamp)) if op == BinaryOp::Add => {
            time::add_interval_to_timestamp(*timestamp, interval)
                .map(Value::Timestamptz)
                .map_err(time_arithmetic_error)
        }
        // TIME と INTERVAL。月と日は無視して時刻だけを足し引きする。
        (Value::Time(time), Value::Interval(interval)) => match op {
            BinaryOp::Add => time::add_interval_to_time(*time, interval)
                .map(Value::Time)
                .map_err(time_arithmetic_error),
            BinaryOp::Sub => time::sub_interval_from_time(*time, interval)
                .map(Value::Time)
                .map_err(time_arithmetic_error),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                "unsupported time and interval operator",
            )),
        },
        (Value::Interval(interval), Value::Time(time)) if op == BinaryOp::Add => {
            time::add_interval_to_time(*time, interval)
                .map(Value::Time)
                .map_err(time_arithmetic_error)
        }
        // DATE + TIME は DATE を真夜中の TIMESTAMP に直してから足す。
        (Value::Timestamp(timestamp), Value::Time(time)) if op == BinaryOp::Add => {
            time::add_time_to_timestamp(*timestamp, *time)
                .map(Value::Timestamp)
                .map_err(time_arithmetic_error)
        }
        (Value::Time(time), Value::Timestamp(timestamp)) if op == BinaryOp::Add => {
            time::add_time_to_timestamp(*timestamp, *time)
                .map(Value::Timestamp)
                .map_err(time_arithmetic_error)
        }
        // TIMESTAMP どうしの差は INTERVAL になる。
        (Value::Timestamp(left), Value::Timestamp(right)) if op == BinaryOp::Sub => {
            time::interval_between_timestamps(*left, *right)
                .map(Value::Interval)
                .map_err(time_arithmetic_error)
        }
        (Value::Timestamptz(left), Value::Timestamptz(right)) if op == BinaryOp::Sub => {
            time::interval_between_timestamps(*left, *right)
                .map(Value::Interval)
                .map_err(time_arithmetic_error)
        }
        // INTERVAL の整数・小数倍。
        (Value::Interval(interval), factor) if op == BinaryOp::Mul && is_numeric_value(factor) => {
            interval_multiplied_by_number(interval, factor)
        }
        (factor, Value::Interval(interval)) if op == BinaryOp::Mul && is_numeric_value(factor) => {
            interval_multiplied_by_number(interval, factor)
        }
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
        (Value::Decimal(left), Value::Decimal(right)) => {
            let Type::Decimal { precision, .. } = result else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "decimal arithmetic result type is invalid",
                ));
            };
            let result = match op {
                BinaryOp::Add => left.add(*right, precision),
                BinaryOp::Sub => left.sub(*right, precision),
                BinaryOp::Mul => left.mul(*right, precision),
                BinaryOp::Mod => left.rem(*right, precision),
                _ => {
                    return Err(ExecError::new(
                        ExecErrorKind::Unsupported,
                        "unsupported decimal operator",
                    ));
                }
            };
            result.map(Value::Decimal).map_err(decimal_arithmetic_error)
        }
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            "arithmetic operand types do not match",
        )),
    }
}

/// DECIMAL の算術で起きたエラーを実行時エラーにする。
fn decimal_arithmetic_error(error: DecimalError) -> ExecError {
    let kind = match error {
        DecimalError::DivisionByZero => ExecErrorKind::DivisionByZero,
        _ => ExecErrorKind::Overflow,
    };
    ExecError::new(kind, format!("decimal arithmetic error: {error}"))
}

/// 浮動小数点の除算を評価する。
fn eval_division(left: &Value, right: &Value) -> Result<Value, ExecError> {
    match (left, right) {
        (Value::Interval(interval), divisor) if is_numeric_value(divisor) => {
            interval_divided_by_number(interval, divisor)
        }
        (Value::Float32(left), Value::Float32(right)) => Ok(Value::Float32(left / right)),
        (Value::Float64(left), Value::Float64(right)) => Ok(Value::Float64(left / right)),
        _ => Err(ExecError::new(
            ExecErrorKind::Type,
            "division requires floating point operands",
        )),
    }
}

/// 値が数値型かどうかを返す。
fn is_numeric_value(value: &Value) -> bool {
    matches!(
        value,
        Value::Int32(_)
            | Value::Int64(_)
            | Value::Int128(_)
            | Value::Float32(_)
            | Value::Float64(_)
            | Value::Decimal(_)
    )
}

/// INTERVAL を数値倍する。
///
/// DuckDB と同じく、整数型は INT32 の範囲に収まる範囲でフィールドごとに掛け、
/// 小数型は下位の単位へ繰り下げる。
fn interval_multiplied_by_number(interval: &Interval, factor: &Value) -> Result<Value, ExecError> {
    let result = match factor {
        Value::Int32(value) => interval.mul_int(i64::from(*value)),
        Value::Int64(value) => interval.mul_int(*value),
        Value::Int128(value) => {
            let value = i64::try_from(*value)
                .map_err(|_| ExecError::new(ExecErrorKind::Overflow, "interval factor overflow"))?;
            interval.mul_int(value)
        }
        Value::Float32(value) => interval.mul_float(f64::from(*value)),
        Value::Float64(value) => interval.mul_float(*value),
        Value::Decimal(decimal) => interval.mul_float(decimal.to_f64()),
        other => {
            return Err(ExecError::new(
                ExecErrorKind::Type,
                format!(
                    "interval factor requires numeric: actual={}",
                    other.data_type()
                ),
            ));
        }
    };
    result.map(Value::Interval).map_err(time_arithmetic_error)
}

/// INTERVAL を数値で割る。
///
/// DuckDB と同じく、割る数を DOUBLE にしてから逆数を掛ける。
fn interval_divided_by_number(interval: &Interval, divisor: &Value) -> Result<Value, ExecError> {
    let divisor = value_to_f64(divisor)?;
    if divisor == 0.0 {
        return Err(ExecError::new(
            ExecErrorKind::DivisionByZero,
            "division by zero",
        ));
    }
    interval
        .div_float(divisor)
        .map(Value::Interval)
        .map_err(time_arithmetic_error)
}

/// 時間型の演算で起きたエラーを実行エラーへ変換する。
fn time_arithmetic_error(error: time::TimeError) -> ExecError {
    match error {
        time::TimeError::OutOfRange => {
            ExecError::new(ExecErrorKind::Overflow, "interval operation overflow")
        }
        time::TimeError::InvalidFormat | time::TimeError::InvalidDate => {
            ExecError::new(ExecErrorKind::Type, "invalid time value in arithmetic")
        }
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
    row: RowRef<'_>,
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    let value = eval_operand(expr, row, context)?;
    if value.is_null() {
        return Ok(Value::Null);
    }
    let mut saw_null = false;
    let mut matched = false;
    for item in list {
        let item = eval_operand(item, row, context)?;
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
    // 値を複写せずに、1 つの値からなるキーとして検索する
    if values.contains(&RowKeyRef(RowRef::Values(core::slice::from_ref(value)))) {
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
    row: RowRef<'_>,
    context: &mut ExecContext,
) -> Result<Value, ExecError> {
    let value = eval_operand(expr, row, context)?;
    let low = eval_operand(low, row, context)?;
    let high = eval_operand(high, row, context)?;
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
        (Value::Decimal(decimal), Type::Varchar) => Ok(Value::Varchar(decimal.to_string())),
        (Value::Varchar(text), Type::List(element)) => json_array_to_list(&text, element),
        (Value::List { values, .. }, Type::List(element)) => {
            let mut casted = Vec::with_capacity(values.len());
            for value in values {
                casted.push(if value.is_null() {
                    Value::Null
                } else {
                    cast_value(value, element.to_type())?
                });
            }
            Ok(Value::List {
                element_type: element,
                values: casted,
            })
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
        // 時間型の変換
        (Value::Varchar(text), Type::Timestamp) => time::parse_timestamp(&text)
            .map(Value::Timestamp)
            .map_err(|_| invalid_text("timestamp", &text)),
        (Value::Varchar(text), Type::Timestamptz) => time::parse_timestamptz(&text)
            .map(Value::Timestamptz)
            .map_err(|_| invalid_text("timestamp with time zone", &text)),
        (Value::Varchar(text), Type::Date) => time::parse_date(&text)
            .map(Value::Date)
            .map_err(|_| invalid_text("date", &text)),
        (Value::Varchar(text), Type::Time) => time::parse_time(&text)
            .map(Value::Time)
            .map_err(|_| invalid_text("time", &text)),
        (Value::Varchar(text), Type::Interval) => interval::parse_interval(&text)
            .map(Value::Interval)
            .map_err(|error| match error {
                time::TimeError::OutOfRange => {
                    ExecError::new(ExecErrorKind::Overflow, "interval is out of range")
                }
                _ => invalid_text("interval", &text),
            }),
        (Value::Timestamp(value), Type::Timestamptz) => Ok(Value::Timestamptz(value)),
        (Value::Timestamptz(value), Type::Timestamp) => Ok(Value::Timestamp(value)),
        (Value::Date(value), Type::Timestamp) => time::date_to_micros(value)
            .map(Value::Timestamp)
            .map_err(|_| ExecError::new(ExecErrorKind::Overflow, "date is out of timestamp range")),
        (Value::Date(value), Type::Timestamptz) => time::date_to_micros(value)
            .map(Value::Timestamptz)
            .map_err(|_| ExecError::new(ExecErrorKind::Overflow, "date is out of timestamp range")),
        (Value::Timestamp(value), Type::Date) => time::date_from_micros(value)
            .map(Value::Date)
            .map_err(|_| ExecError::new(ExecErrorKind::Overflow, "timestamp is out of date range")),
        (Value::Timestamptz(value), Type::Date) => time::date_from_micros(value)
            .map(Value::Date)
            .map_err(|_| ExecError::new(ExecErrorKind::Overflow, "timestamp is out of date range")),
        (Value::Timestamp(value), Type::Time) => Ok(Value::Time(time::time_from_micros(value))),
        (Value::Timestamp(value), Type::Varchar) => {
            Ok(Value::Varchar(time::format_timestamp(value)))
        }
        (Value::Timestamptz(value), Type::Varchar) => {
            Ok(Value::Varchar(time::format_timestamptz(value)))
        }
        (Value::Date(value), Type::Varchar) => Ok(Value::Varchar(time::format_date(value))),
        (Value::Time(value), Type::Varchar) => Ok(Value::Varchar(time::format_time(value))),
        (Value::Interval(value), Type::Varchar) => Ok(Value::Varchar(value.to_string())),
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

/// JSON の配列を SQL のリストへ変換する。
fn json_array_to_list(text: &str, element: ListElement) -> Result<Value, ExecError> {
    let elements = json_functions::extract_array(text)
        .map_err(|error| ExecError::new(ExecErrorKind::InvalidInput, error.to_string()))?;
    let mut values = Vec::with_capacity(elements.len());
    for value in elements {
        values.push(json_element_to_value(value, element)?);
    }
    Ok(Value::List {
        element_type: element,
        values,
    })
}

/// JSON 配列の 1 要素を、リストの要素型へ変換する。
fn json_element_to_value(
    element: JsonArrayElement,
    target: ListElement,
) -> Result<Value, ExecError> {
    match element {
        JsonArrayElement::Null => Ok(Value::Null),
        JsonArrayElement::String(text) => match target {
            ListElement::Varchar => Ok(Value::Varchar(text)),
            ListElement::Null => Err(ExecError::new(
                ExecErrorKind::Type,
                "cannot cast a JSON string to NULL",
            )),
            other => cast_value(Value::Varchar(text), other.to_type()),
        },
        JsonArrayElement::Number(text) => match target {
            ListElement::Varchar => Ok(Value::Varchar(text)),
            ListElement::Int32
            | ListElement::Int64
            | ListElement::Int128
            | ListElement::Float32
            | ListElement::Float64 => cast_value(Value::Varchar(text), target.to_type()),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("cannot cast a JSON number to {}", target.to_type()),
            )),
        },
        JsonArrayElement::Boolean(value) => match target {
            ListElement::Boolean => Ok(Value::Boolean(value)),
            ListElement::Varchar => Ok(Value::Varchar(String::from(if value {
                "true"
            } else {
                "false"
            }))),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("cannot cast a JSON boolean to {}", target.to_type()),
            )),
        },
        JsonArrayElement::Json(text) => match target {
            ListElement::Varchar => Ok(Value::Varchar(text)),
            _ => Err(ExecError::new(
                ExecErrorKind::Type,
                format!("cannot cast a JSON object or array to {}", target.to_type()),
            )),
        },
    }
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
pub(super) fn value_to_i128(value: &Value) -> Result<i128, ExecError> {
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
pub(super) fn value_to_f64(value: &Value) -> Result<f64, ExecError> {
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
pub(super) fn compare_non_null_values(left: &Value, right: &Value) -> Ordering {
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
        (Value::Timestamp(left), Value::Timestamp(right)) => left.cmp(right),
        (Value::Timestamptz(left), Value::Timestamptz(right)) => left.cmp(right),
        (Value::Date(left), Value::Date(right)) => left.cmp(right),
        (Value::Time(left), Value::Time(right)) => left.cmp(right),
        (Value::Interval(left), Value::Interval(right)) => left.cmp_normalized(right),
        // 混在した比較は束縛で TIMESTAMPTZ にそろえるが、念のためマイクロ秒で比べる。
        (Value::Timestamp(left), Value::Timestamptz(right)) => left.cmp(right),
        (Value::Timestamptz(left), Value::Timestamp(right)) => left.cmp(right),
        (Value::List { values: left, .. }, Value::List { values: right, .. }) => {
            compare_lists(left, right)
        }
        _ => value_type_rank(left).cmp(&value_type_rank(right)),
    }
}

/// リストの値を位置ごとに比べる。
///
/// 入れ子の NULL は他の値より大きいものとして扱い、NULL どうしは等しいとする。
/// 先頭から共通する位置がすべて等しい場合は、長いリストを後ろに並べる。
fn compare_lists(left: &[Value], right: &[Value]) -> Ordering {
    for (left, right) in left.iter().zip(right) {
        let ordering = match (left.is_null(), right.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => compare_non_null_values(left, right),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left.len().cmp(&right.len())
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
pub(super) fn compare_f64(left: f64, right: f64) -> Ordering {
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
        Value::Date(_) => 9,
        Value::Time(_) => 10,
        Value::Interval(_) => 11,
        Value::Timestamp(_) => 12,
        Value::Timestamptz(_) => 13,
        Value::List { .. } => 14,
        Value::Null => 15,
    }
}

/// グループ化の順序で比べる。
pub(super) fn compare_for_grouping(left: &Value, right: &Value) -> Ordering {
    match (left.is_null(), right.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => compare_non_null_values(left, right),
    }
}

/// 並び替えの順序で比べる。
pub(super) fn compare_for_sorting(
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
pub(super) struct ValueKey(pub(super) Vec<Value>);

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
            hash_value(value, state);
        }
    }
}

/// グループ化のキーで使う値のハッシュを計算する。
pub(super) fn hash_value<H: Hasher>(value: &Value, state: &mut H) {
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
        // 混在した値はマイクロ秒が同じなら等しいと比べるため、ハッシュも
        // 同じタグと同じ値でそろえる。
        Value::Timestamp(value) | Value::Timestamptz(value) => {
            10u8.hash(state);
            value.hash(state);
        }
        Value::Date(value) => {
            11u8.hash(state);
            value.hash(state);
        }
        Value::Time(value) => {
            12u8.hash(state);
            value.hash(state);
        }
        Value::Interval(value) => {
            13u8.hash(state);
            value.normalized_hash_key().hash(state);
        }
        Value::List { values, .. } => {
            14u8.hash(state);
            values.len().hash(state);
            for value in values {
                hash_value(value, state);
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

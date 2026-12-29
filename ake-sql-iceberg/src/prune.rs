//! ファイルの統計情報による枝刈り。
//!
//! WHERE の式から、そのファイルに一致する行が 1 行もないと証明できる場合だけ、
//! ファイルを読まない。証明できない場合は必ず読む。統計情報は壊れている可能性が
//! あるため、型が合わない値や NaN を含む境界は判断に使わない。

use alloc::string::ToString;
use core::cmp::Ordering;

use ake_sql::operator::BinaryOp;
use ake_sql::plan::BoundExpr;
use ake_sql::types::Type;
use ake_sql::value::Value;

use crate::input::{FileStatistics, ScanColumn};

/// 式が真になる行が、このファイルに存在しうるかどうかを返す。
///
/// `projected` はスキャンが出力するカラムの、スキーマにおける位置である。
/// `BoundExpr::Column` の位置は、この `projected` の中での位置を指す。
pub(crate) fn may_match_file(
    predicate: &BoundExpr,
    columns: &[ScanColumn],
    projected: &[usize],
    statistics: Option<&FileStatistics>,
) -> bool {
    let Some(statistics) = statistics else {
        // 統計情報がない場合は、一致の有無を判断できない
        return true;
    };
    may_match(predicate, columns, projected, statistics)
}

/// 式が真になる行が存在しうるかどうかを返す。
fn may_match(
    expr: &BoundExpr,
    columns: &[ScanColumn],
    projected: &[usize],
    statistics: &FileStatistics,
) -> bool {
    match expr {
        BoundExpr::Literal { value } => match value {
            // WHERE に書けるのは真偽値だけである。false と NULL は 1 行も一致しない
            Value::Boolean(true) => true,
            Value::Boolean(false) | Value::Null => false,
            _ => true,
        },
        BoundExpr::Column { index, data_type } => {
            if *data_type != Type::Boolean {
                return true;
            }
            // 真偽値のカラムをそのまま条件にした場合、最大値が false なら真になる行はない
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            let Some(bytes) = statistics.upper_bounds.get(&column.field_id) else {
                return true;
            };
            match decode_bound(column.data_type, bytes) {
                Some(Value::Boolean(true)) | None => true,
                Some(Value::Boolean(false)) => false,
                _ => true,
            }
        }
        BoundExpr::Binary {
            op, left, right, ..
        } => match op {
            BinaryOp::And => {
                may_match(left, columns, projected, statistics)
                    && may_match(right, columns, projected, statistics)
            }
            BinaryOp::Or => {
                may_match(left, columns, projected, statistics)
                    || may_match(right, columns, projected, statistics)
            }
            op if op.is_comparison() => {
                may_match_comparison(*op, left, right, columns, projected, statistics)
            }
            _ => true,
        },
        BoundExpr::Unary { .. } => {
            // NOT は、NULL の扱いも含めて一致の有無を安全に判断できないため読む
            true
        }
        BoundExpr::Cast { .. } => true,
        BoundExpr::IsNull { expr, negated } => {
            let BoundExpr::Column { index, .. } = &**expr else {
                return true;
            };
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            let null_count = statistics.null_value_counts.get(&column.field_id);
            if *negated {
                // NULL でない行が 1 行もない場合だけ枝刈りする
                let value_count = statistics.value_counts.get(&column.field_id);
                match (value_count, null_count) {
                    (Some(value_count), Some(null_count)) => *value_count > *null_count,
                    _ => true,
                }
            } else {
                // NULL の行が 1 行もない場合だけ枝刈りする
                match null_count {
                    Some(null_count) => *null_count > 0,
                    None => true,
                }
            }
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            if *negated {
                return true;
            }
            let BoundExpr::Column { index, .. } = &**expr else {
                return true;
            };
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            list.iter().any(|item| {
                let BoundExpr::Literal { value } = item else {
                    // リテラルでない要素は、統計情報で判断できない
                    return true;
                };
                may_match_column_value(column, BinaryOp::Eq, value, statistics)
            })
        }
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            if *negated {
                return true;
            }
            let BoundExpr::Column { index, .. } = &**expr else {
                return true;
            };
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            let (BoundExpr::Literal { value: low }, BoundExpr::Literal { value: high }) =
                (&**low, &**high)
            else {
                return true;
            };
            may_match_column_value(column, BinaryOp::Gte, low, statistics)
                && may_match_column_value(column, BinaryOp::Lte, high, statistics)
        }
        BoundExpr::Aggregate { .. } => true,
        BoundExpr::Subquery { .. } | BoundExpr::InSubquery { .. } | BoundExpr::Exists { .. } => {
            true
        }
        BoundExpr::Window { .. }
        | BoundExpr::Case { .. }
        | BoundExpr::Coalesce { .. }
        | BoundExpr::Function { .. }
        | BoundExpr::Like { .. }
        | BoundExpr::List { .. }
        | BoundExpr::OuterColumn { .. } => true,
    }
}

/// カラムとリテラルの比較が一致しうるかどうかを返す。
fn may_match_comparison(
    op: BinaryOp,
    left: &BoundExpr,
    right: &BoundExpr,
    columns: &[ScanColumn],
    projected: &[usize],
    statistics: &FileStatistics,
) -> bool {
    match (left, right) {
        (BoundExpr::Column { index, .. }, BoundExpr::Literal { value }) => {
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            may_match_column_value(column, op, value, statistics)
        }
        (BoundExpr::Literal { value }, BoundExpr::Column { index, .. }) => {
            let Some(column) = column_of(columns, projected, *index) else {
                return true;
            };
            may_match_column_value(column, flip_comparison(op), value, statistics)
        }
        _ => true,
    }
}

/// カラムと値の比較が一致しうるかどうかを返す。
fn may_match_column_value(
    column: &ScanColumn,
    op: BinaryOp,
    value: &Value,
    statistics: &FileStatistics,
) -> bool {
    if value.is_null() {
        // NULL との比較は真にならない
        return false;
    }
    if value.data_type() != column.data_type {
        return true;
    }
    if op == BinaryOp::NotEq {
        // NaN の行が境界に含まれないため、不一致を安全に証明できない
        return true;
    }
    let Some(lower_bytes) = statistics.lower_bounds.get(&column.field_id) else {
        return true;
    };
    let Some(upper_bytes) = statistics.upper_bounds.get(&column.field_id) else {
        return true;
    };
    let Some(lower) = decode_bound(column.data_type, lower_bytes) else {
        return true;
    };
    let Some(upper) = decode_bound(column.data_type, upper_bytes) else {
        return true;
    };
    let Some(lower_upper) = compare_values(&lower, &upper) else {
        return true;
    };
    if lower_upper == Ordering::Greater {
        // 下限が上限より大きい統計情報は信用しない
        return true;
    }
    let Some(lower_order) = compare_values(&lower, value) else {
        return true;
    };
    let Some(upper_order) = compare_values(&upper, value) else {
        return true;
    };
    match op {
        BinaryOp::Eq => lower_order != Ordering::Greater && upper_order != Ordering::Less,
        BinaryOp::Lt => lower_order == Ordering::Less,
        BinaryOp::Lte => lower_order != Ordering::Greater,
        BinaryOp::Gt => upper_order == Ordering::Greater,
        BinaryOp::Gte => upper_order != Ordering::Less,
        _ => true,
    }
}

/// 比較の向きを反転する。
fn flip_comparison(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Lte => BinaryOp::Gte,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Gte => BinaryOp::Lte,
        other => other,
    }
}

/// スキャンが出力する位置から、カラムの定義を引く。
fn column_of<'a>(
    columns: &'a [ScanColumn],
    projected: &[usize],
    index: usize,
) -> Option<&'a ScanColumn> {
    let schema_index = *projected.get(index)?;
    columns.get(schema_index)
}

/// Parquet の PLAIN エンコードの境界を値へ戻す。
fn decode_bound(data_type: Type, bytes: &[u8]) -> Option<Value> {
    match data_type {
        Type::Boolean => bytes.first().map(|byte| Value::Boolean(*byte != 0)),
        Type::Int32 => bytes.get(..4).map(|bytes| {
            Value::Int32(i32::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has four bytes"),
            ))
        }),
        Type::Date => bytes.get(..4).map(|bytes| {
            Value::Date(i32::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has four bytes"),
            ))
        }),
        Type::Int64 => bytes.get(..8).map(|bytes| {
            Value::Int64(i64::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has eight bytes"),
            ))
        }),
        Type::Time => bytes.get(..8).map(|bytes| {
            Value::Time(i64::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has eight bytes"),
            ))
        }),
        Type::Timestamp => bytes.get(..8).map(|bytes| {
            Value::Timestamp(i64::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has eight bytes"),
            ))
        }),
        Type::Timestamptz => bytes.get(..8).map(|bytes| {
            Value::Timestamptz(i64::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has eight bytes"),
            ))
        }),
        Type::Float32 => bytes.get(..4).map(|bytes| {
            Value::Float32(f32::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has four bytes"),
            ))
        }),
        Type::Float64 => bytes.get(..8).map(|bytes| {
            Value::Float64(f64::from_le_bytes(
                bytes
                    .try_into()
                    .expect("never fails: the slice has eight bytes"),
            ))
        }),
        Type::Varchar => core::str::from_utf8(bytes)
            .ok()
            .map(|text| Value::Varchar(text.to_string())),
        Type::Binary => Some(Value::Binary(bytes.to_vec())),
        _ => None,
    }
}

/// 同じ型の値どうしを比べる。
///
/// NaN を含む場合は順序を決められないため `None` を返す。
fn compare_values(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Boolean(left), Value::Boolean(right)) => Some(left.cmp(right)),
        (Value::Int32(left), Value::Int32(right)) => Some(left.cmp(right)),
        (Value::Date(left), Value::Date(right)) => Some(left.cmp(right)),
        (Value::Int64(left), Value::Int64(right)) => Some(left.cmp(right)),
        (Value::Time(left), Value::Time(right)) => Some(left.cmp(right)),
        (Value::Timestamp(left), Value::Timestamp(right)) => Some(left.cmp(right)),
        (Value::Timestamptz(left), Value::Timestamptz(right)) => Some(left.cmp(right)),
        (Value::Float32(left), Value::Float32(right)) => left.partial_cmp(right),
        (Value::Float64(left), Value::Float64(right)) => left.partial_cmp(right),
        (Value::Varchar(left), Value::Varchar(right)) => Some(left.cmp(right)),
        (Value::Binary(left), Value::Binary(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

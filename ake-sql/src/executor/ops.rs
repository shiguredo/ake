//! スキャンの射影、バッチの変換、並び替え、LIMIT を扱う。

use alloc::format;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;

use crate::batch::{Batch, Column};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::{BoundExpr, LogicalPlan, SortKey};
use crate::types::Type;
use crate::value::Value;

use super::expression::{compare_for_sorting, eval_expr};
use super::{BatchSink, ExecContext, eval_plan_into};

/// テーブルの射影から、スキャンが読むカラムを選ぶ。
pub(super) fn select_scan_columns(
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
pub(super) struct BatchBuilder {
    /// 出力するカラム。
    columns: Vec<Column>,
    /// 出力する行数。
    num_rows: usize,
}

impl BatchBuilder {
    /// カラムの型から空のビルダーを作る。
    pub(super) fn new(data_types: impl IntoIterator<Item = Type>) -> Self {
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
    pub(super) fn len(&self) -> usize {
        self.num_rows
    }

    /// 1 行分の値を追加する。
    pub(super) fn push_row(&mut self, values: impl IntoIterator<Item = Value>) {
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.values.push(value);
        }
        self.num_rows += 1;
    }

    /// 左右の行を結合した 1 行を追加する。
    pub(super) fn push_joined_row(&mut self, left: &[Value], right: &[Value]) {
        for (column, value) in self.columns.iter_mut().zip(left.iter().chain(right.iter())) {
            column.values.push(value.clone());
        }
        self.num_rows += 1;
    }

    /// 左側だけの 1 行を追加し、右側を NULL で埋める。
    pub(super) fn push_left_only(&mut self, left: &[Value]) {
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
    pub(super) fn push_right_only(&mut self, left_count: usize, right: &[Value]) {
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
    pub(super) fn take_batch(&mut self) -> Result<Batch, ExecError> {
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
pub(super) fn empty_batch_for_types(data_types: &[Type]) -> Result<Batch, ExecError> {
    let columns = data_types
        .iter()
        .map(|data_type| Column {
            data_type: *data_type,
            values: Vec::new(),
        })
        .collect();
    Batch::new(columns, 0)
}

/// 述語で行を絞り込む。
pub(super) fn filter_batch(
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
pub(super) fn project_batch(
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

/// 並び替える。
pub(super) fn sort_batch(batch: Batch, keys: &[SortKey]) -> Result<Batch, ExecError> {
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

/// LIMIT と OFFSET を適用する。
pub(super) fn stream_limit(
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

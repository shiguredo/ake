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
use super::row::RowRef;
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
    Ok(Batch::from_executor(selected, num_rows))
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

    /// 行の値を複写して 1 行を追加する。
    ///
    /// 結合した行を渡すと、左側の値に続けて右側の値を追加する。行のカラムの数は、
    /// 出力するカラムの数と一致していなければならない。
    ///
    /// エラーを返した場合、ビルダーのカラムの長さはそろっていない可能性がある。
    /// 呼び出し側はエラーをそのまま返し、ビルダーを使い続けてはならない。
    /// [`BatchBuilder::push_left_only`] と [`BatchBuilder::push_right_only`] も同じである。
    pub(super) fn push_row_ref(&mut self, row: RowRef<'_>) -> Result<(), ExecError> {
        self.check_width(row.len())?;
        for (index, column) in self.columns.iter_mut().enumerate() {
            column.values.push(row.value(index)?.clone());
        }
        self.num_rows += 1;
        Ok(())
    }

    /// 左側だけの 1 行を追加し、右側を NULL で埋める。
    ///
    /// 左側の行のカラムの数が、出力するカラムの数を超える場合はエラーを返す。
    pub(super) fn push_left_only(&mut self, left: RowRef<'_>) -> Result<(), ExecError> {
        let left_count = left.len();
        if left_count > self.columns.len() {
            return self.check_width(left_count);
        }
        for (index, column) in self.columns.iter_mut().enumerate() {
            if index < left_count {
                column.values.push(left.value(index)?.clone());
            } else {
                column.values.push(Value::Null);
            }
        }
        self.num_rows += 1;
        Ok(())
    }

    /// 右側だけの 1 行を追加し、左側を NULL で埋める。
    ///
    /// 左側のカラムの数と右側の行のカラムの数の合計が、出力するカラムの数と
    /// 一致しない場合はエラーを返す。
    pub(super) fn push_right_only(
        &mut self,
        left_count: usize,
        right: RowRef<'_>,
    ) -> Result<(), ExecError> {
        self.check_width(left_count.saturating_add(right.len()))?;
        for (index, column) in self.columns.iter_mut().enumerate() {
            if index < left_count {
                column.values.push(Value::Null);
            } else {
                column.values.push(right.value(index - left_count)?.clone());
            }
        }
        self.num_rows += 1;
        Ok(())
    }

    /// 追加する行のカラムの数が、出力するカラムの数と一致することを確かめる。
    fn check_width(&self, actual: usize) -> Result<(), ExecError> {
        if actual != self.columns.len() {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "output row width mismatch: expected={}, actual={actual}",
                    self.columns.len()
                ),
            ));
        }
        Ok(())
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
        Ok(Batch::from_executor(columns, num_rows))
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
    Ok(Batch::from_executor(columns, 0))
}

/// 述語で行を絞り込む。
pub(super) fn filter_batch(
    batch: Batch,
    predicate: &BoundExpr,
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let mut kept = Vec::with_capacity(batch.num_rows);
    for index in 0..batch.num_rows {
        let row = RowRef::of(&batch, index)?;
        match eval_expr(predicate, row, context)? {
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
///
/// カラムの参照そのものである式は、行ごとに評価せずに、入力のカラムを出力へ移す。
/// 文字列などの値を行ごとに複写しないためである。出力の内容は、すべての式を
/// 行ごとに評価した場合と同じである。
pub(super) fn project_batch(
    batch: Batch,
    expressions: &[BoundExpr],
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let num_rows = batch.num_rows;
    // カラムの参照そのものである式について、参照する入力のカラムの位置を求める。
    // 位置が範囲外の参照は、行ごとの評価に任せて、従来どおりのエラーを返す
    let direct: Vec<Option<usize>> = expressions
        .iter()
        .map(|expression| match expression {
            BoundExpr::Column { index, .. } if *index < batch.columns.len() => Some(*index),
            _ => None,
        })
        .collect();
    let mut values: Vec<Vec<Value>> = direct
        .iter()
        .map(|source| match source {
            Some(_) => Vec::new(),
            None => Vec::with_capacity(num_rows),
        })
        .collect();
    if direct.iter().any(Option::is_none) {
        for index in 0..num_rows {
            let row = RowRef::of(&batch, index)?;
            for (column_index, expression) in expressions.iter().enumerate() {
                if direct[column_index].is_none() {
                    values[column_index].push(eval_expr(expression, row, context)?);
                }
            }
        }
    }
    // 行ごとの評価は入力のバッチを参照するため、すべて終えてからカラムを移す。
    // 同じカラムを後ろの式も参照する場合は、最後の参照だけが移し、それまでは複写する
    let mut input_columns = batch.columns;
    for (position, source) in direct.iter().enumerate() {
        let Some(source) = *source else {
            continue;
        };
        let referenced_later = direct[position + 1..].contains(&Some(source));
        values[position] = if referenced_later {
            input_columns[source].values.clone()
        } else {
            core::mem::take(&mut input_columns[source].values)
        };
    }
    let columns = expressions
        .iter()
        .zip(values)
        .map(|(expression, values)| Column {
            data_type: expression.data_type(),
            values,
        })
        .collect();
    Ok(Batch::from_executor(columns, num_rows))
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

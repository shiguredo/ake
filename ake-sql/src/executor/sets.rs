//! 集合演算と DISTINCT。

use alloc::format;
use alloc::vec::Vec;
use core::cell::Cell;

use hashbrown::{HashMap, HashSet};

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::LogicalPlan;
use crate::types::Type;

use super::expression::ValueKey;
use super::ops::empty_batch_for_types;
use super::row::{RowKeyRef, RowRef};
use super::{BatchSink, ExecContext, eval_plan_into};

/// 重複する行を除く。
///
/// `keys` が `Some` の場合は、指定した位置のカラムだけで重複を判定する。
/// `None` の場合はすべてのカラムで重複を判定する。
pub(super) fn dedup_batch(
    batch: Batch,
    keys: Option<&[usize]>,
    seen: &mut HashSet<ValueKey>,
) -> Result<Batch, ExecError> {
    let mut kept = Vec::with_capacity(batch.num_rows);
    for index in 0..batch.num_rows {
        let row = RowRef::of(&batch, index)?;
        match keys {
            Some(keys) => {
                let mut values = Vec::with_capacity(keys.len());
                for &key_index in keys {
                    let Some(value) = row.get(key_index) else {
                        return Err(ExecError::new(
                            ExecErrorKind::InvalidPlan,
                            format!(
                                "distinct key column out of range: index={key_index}, columns={}",
                                row.len()
                            ),
                        ));
                    };
                    values.push(value.clone());
                }
                if seen.insert(ValueKey(values)) {
                    kept.push(index);
                }
            }
            None => {
                // 既に見た行は、値を複写せずに判定する。初めて見た行だけ複写して覚える
                if !seen.contains(&RowKeyRef(row)) {
                    seen.insert(ValueKey(row.to_vec()?));
                    kept.push(index);
                }
            }
        }
    }
    batch.take_rows_owned(&kept)
}

/// 集合演算の入力のカラムの型を確かめる。
struct SetSchema {
    /// 最初のバッチから決めたカラムの型。
    data_types: Option<Vec<Type>>,
}

impl SetSchema {
    /// 空のスキーマを作る。
    fn new() -> Self {
        Self { data_types: None }
    }

    /// バッチのカラムの型が、最初のバッチと同じかどうかを確かめる。
    fn check(&mut self, batch: &Batch) -> Result<(), ExecError> {
        match &self.data_types {
            Some(data_types) => {
                if batch.columns.len() != data_types.len() {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        format!(
                            "set operation column count mismatch: expected={}, actual={}",
                            data_types.len(),
                            batch.columns.len()
                        ),
                    ));
                }
                for (column, expected) in batch.columns.iter().zip(data_types) {
                    if column.data_type != *expected {
                        return Err(ExecError::new(
                            ExecErrorKind::Type,
                            format!(
                                "set operation column type mismatch: expected={expected}, actual={}",
                                column.data_type
                            ),
                        ));
                    }
                }
            }
            None => {
                self.data_types = Some(
                    batch
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .collect(),
                );
            }
        }
        Ok(())
    }

    /// 0 行のバッチを作る。
    fn empty_batch(&self) -> Result<Batch, ExecError> {
        let Some(data_types) = &self.data_types else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                "set operation has no input schema",
            ));
        };
        empty_batch_for_types(data_types)
    }
}

/// UNION を実行する。
pub(super) fn stream_union(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    if all {
        let mut union_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            sink(context, batch)
        };
        eval_plan_into(left, context, &mut union_sink, stop)?;
        if stop.get() {
            return Ok(());
        }
        eval_plan_into(right, context, &mut union_sink, stop)
    } else {
        let mut seen = HashSet::new();
        let mut union_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let kept = dedup_batch(batch, None, &mut seen)?;
            sink(context, kept)
        };
        eval_plan_into(left, context, &mut union_sink, stop)?;
        if stop.get() {
            return Ok(());
        }
        eval_plan_into(right, context, &mut union_sink, stop)
    }
}

/// 右側の行を数えて、集合演算の比較に使う表を作る。
fn collect_set_counts(
    plan: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    stop: &Cell<bool>,
    schema: &mut SetSchema,
) -> Result<HashMap<ValueKey, usize>, ExecError> {
    let mut counts = HashMap::new();
    {
        let mut sink = |_: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            for index in 0..batch.num_rows {
                let row = RowRef::of(&batch, index)?;
                // 既にある行は、値を複写せずに数える。初めての行だけ複写して登録する
                match counts.get_mut(&RowKeyRef(row)) {
                    Some(count) => {
                        if all {
                            *count += 1;
                        }
                    }
                    None => {
                        counts.insert(ValueKey(row.to_vec()?), 1);
                    }
                }
            }
            Ok(())
        };
        eval_plan_into(plan, context, &mut sink, stop)?;
    }
    Ok(counts)
}

/// INTERSECT を実行する。
pub(super) fn stream_intersect(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    let mut counts = collect_set_counts(right, all, context, stop, &mut schema)?;
    if stop.get() {
        return Ok(());
    }
    let mut seen = HashSet::new();
    let mut emitted = false;
    {
        let mut left_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let mut kept = Vec::new();
            for index in 0..batch.num_rows {
                // 表の検索は値を複写せずに行い、初めて出力する行だけ複写して覚える
                let key = RowKeyRef(RowRef::of(&batch, index)?);
                let emit = if all {
                    match counts.get_mut(&key) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            true
                        }
                        _ => false,
                    }
                } else if counts.contains_key(&key) && !seen.contains(&key) {
                    seen.insert(ValueKey(key.0.to_vec()?));
                    true
                } else {
                    false
                };
                if emit {
                    kept.push(index);
                }
            }
            let output = batch.take_rows_owned(&kept)?;
            emitted = true;
            sink(context, output)
        };
        eval_plan_into(left, context, &mut left_sink, stop)?;
    }
    if !emitted && !stop.get() {
        sink(context, schema.empty_batch()?)?;
    }
    Ok(())
}

/// EXCEPT を実行する。
pub(super) fn stream_except(
    left: &LogicalPlan,
    right: &LogicalPlan,
    all: bool,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut schema = SetSchema::new();
    let mut counts = collect_set_counts(right, all, context, stop, &mut schema)?;
    if stop.get() {
        return Ok(());
    }
    let mut seen = HashSet::new();
    let mut emitted = false;
    {
        let mut left_sink = |context: &mut ExecContext, batch: Batch| {
            schema.check(&batch)?;
            let mut kept = Vec::new();
            for index in 0..batch.num_rows {
                // 表の検索は値を複写せずに行い、初めて出力する行だけ複写して覚える
                let key = RowKeyRef(RowRef::of(&batch, index)?);
                let emit = if all {
                    match counts.get_mut(&key) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            false
                        }
                        _ => true,
                    }
                } else if counts.contains_key(&key) || seen.contains(&key) {
                    false
                } else {
                    seen.insert(ValueKey(key.0.to_vec()?));
                    true
                };
                if emit {
                    kept.push(index);
                }
            }
            let output = batch.take_rows_owned(&kept)?;
            emitted = true;
            sink(context, output)
        };
        eval_plan_into(left, context, &mut left_sink, stop)?;
    }
    if !emitted && !stop.get() {
        sink(context, schema.empty_batch()?)?;
    }
    Ok(())
}

//! 並び替えで上位の行だけを保持する。

//! `ORDER BY` と `LIMIT` を組み合わせたクエリでは、入力をすべて並び替えてから
//! 先頭を切り出すのではなく、上位に入る行だけを保持する。行の比較には並び替えの
//! キーを使い、同じキーの行は入力順で並べる。

use alloc::format;
use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::batch::{Batch, Column};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::SortKey;
use crate::types::Type;
use crate::value::Value;

use super::expression::compare_for_sorting;
use super::row::RowRef;

/// 並び替えの上位 `limit` 行だけを保持する。
///
/// 行はカラムごとの値を並べた領域にスロットとして持つ。行ごとに `Vec` を確保せず、
/// 保持する行数が上限に達するまでは新しいスロットを増やし、その後は最も悪い行の
/// スロットを上書きする。
pub(super) struct TopN {
    /// 並び替えのキー。
    keys: Vec<SortKey>,
    /// 保持する行数の上限。
    limit: usize,
    /// 行のカラム数。
    width: usize,
    /// 行のカラムの型。
    data_types: Vec<Type>,
    /// 保持する行の値をスロットごとに並べた領域。
    values: Vec<Value>,
    /// スロットごとの入力順。
    sequences: Vec<u64>,
    /// スロット番号の最大ヒープ。先頭が最も悪い行になる。
    heap: Vec<usize>,
    /// 次に与える入力順。
    next_sequence: u64,
    /// 入力のバッチを 1 つ以上受け取ったかどうか。
    seen_batch: bool,
}

impl TopN {
    /// キーと保持する行数の上限から作る。
    pub(super) fn new(keys: &[SortKey], limit: usize) -> Self {
        Self {
            keys: keys.to_vec(),
            limit,
            width: 0,
            data_types: Vec::new(),
            values: Vec::new(),
            sequences: Vec::new(),
            heap: Vec::new(),
            next_sequence: 0,
            seen_batch: false,
        }
    }

    /// 入力のバッチを追加する。
    ///
    /// バッチのカラムの数と型は、最初のバッチと一致していなければならない。
    pub(super) fn push_batch(&mut self, batch: &Batch) -> Result<(), ExecError> {
        self.check_schema(batch)?;
        if self.limit == 0 || batch.num_rows == 0 {
            return Ok(());
        }
        for index in 0..batch.num_rows {
            let sequence = self.next_sequence;
            self.next_sequence = self.next_sequence.checked_add(1).ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "row count overflow while sorting",
                )
            })?;
            let row = RowRef::of(batch, index)?;
            self.insert_row(row, sequence)?;
        }
        Ok(())
    }

    /// 並び替えた上位の行をバッチとして返す。
    ///
    /// `offset` 行を読み飛ばし、`limit` 行までを返す。入力のバッチを 1 つも
    /// 受け取っていない場合は空の並びを返す。入力を受け取っていれば、出力する行が
    /// ない場合もカラムの型を伝えるために 0 行のバッチを 1 つ返す。
    pub(super) fn finish(mut self, offset: usize, limit: usize) -> Result<Vec<Batch>, ExecError> {
        if !self.seen_batch {
            return Ok(Vec::new());
        }
        // スロットを並び替えの順に並べる。同じキーの行は入力順で並ぶ
        let mut order: Vec<usize> = (0..self.sequences.len()).collect();
        order.sort_by(|&left, &right| self.compare_slots(left, right));
        let end = offset.saturating_add(limit).min(order.len());
        let start = offset.min(end);
        let row_count = end - start;
        let mut columns: Vec<Column> = self
            .data_types
            .iter()
            .map(|data_type| Column {
                data_type: *data_type,
                values: Vec::with_capacity(row_count),
            })
            .collect();
        for &slot in &order[start..end] {
            let base = slot * self.width;
            for (index, column) in columns.iter_mut().enumerate() {
                let value = core::mem::replace(&mut self.values[base + index], Value::Null);
                column.values.push(value);
            }
        }
        Ok(alloc::vec![Batch::from_executor(columns, row_count)])
    }

    /// バッチのカラムの数と型を確かめる。
    fn check_schema(&mut self, batch: &Batch) -> Result<(), ExecError> {
        if !self.seen_batch {
            for key in &self.keys {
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
            self.width = batch.columns.len();
            self.data_types = batch
                .columns
                .iter()
                .map(|column| column.data_type)
                .collect();
            self.seen_batch = true;
            return Ok(());
        }
        if batch.columns.len() != self.width {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "column count mismatch: expected={}, actual={}",
                    self.width,
                    batch.columns.len()
                ),
            ));
        }
        for (index, column) in batch.columns.iter().enumerate() {
            if column.data_type != self.data_types[index] {
                return Err(ExecError::new(
                    ExecErrorKind::Type,
                    format!(
                        "column type mismatch: expected={}, actual={}",
                        self.data_types[index], column.data_type
                    ),
                ));
            }
        }
        Ok(())
    }

    /// 1 行を上位の行として追加する。
    fn insert_row(&mut self, row: RowRef<'_>, sequence: u64) -> Result<(), ExecError> {
        if self.heap.len() < self.limit {
            // まだ上限に達していないので、新しいスロットへ行を写す
            let slot = self.sequences.len();
            for column_index in 0..self.width {
                self.values.push(row.value(column_index)?.clone());
            }
            self.sequences.push(sequence);
            self.heap.push(slot);
            let position = self.heap.len() - 1;
            self.sift_up(position);
            return Ok(());
        }
        // 上限に達しているので、最も悪い行より良ければそのスロットを上書きする
        let worst = self.heap[0];
        if self.compare_row_with_slot(row, sequence, worst)? == Ordering::Less {
            let base = worst * self.width;
            for column_index in 0..self.width {
                self.values[base + column_index] = row.value(column_index)?.clone();
            }
            self.sequences[worst] = sequence;
            self.sift_down(0);
        }
        Ok(())
    }

    /// 2 つのスロットを並び替えの順で比べる。
    fn compare_slots(&self, left_slot: usize, right_slot: usize) -> Ordering {
        let left_base = left_slot * self.width;
        let right_base = right_slot * self.width;
        for key in &self.keys {
            let ordering = compare_for_sorting(
                &self.values[left_base + key.column_index],
                &self.values[right_base + key.column_index],
                key.descending,
                key.nulls_first,
            );
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        self.sequences[left_slot].cmp(&self.sequences[right_slot])
    }

    /// 入力の行をスロットと並び替えの順で比べる。
    fn compare_row_with_slot(
        &self,
        row: RowRef<'_>,
        sequence: u64,
        slot: usize,
    ) -> Result<Ordering, ExecError> {
        let base = slot * self.width;
        for key in &self.keys {
            let left = row.value(key.column_index)?;
            let right = &self.values[base + key.column_index];
            let ordering = compare_for_sorting(left, right, key.descending, key.nulls_first);
            if ordering != Ordering::Equal {
                return Ok(ordering);
            }
        }
        Ok(sequence.cmp(&self.sequences[slot]))
    }

    /// ヒープの位置にあるスロットを、親と比べて上へ移す。
    fn sift_up(&mut self, mut position: usize) {
        while position > 0 {
            let parent = (position - 1) / 2;
            if self.compare_slots(self.heap[position], self.heap[parent]) == Ordering::Greater {
                self.heap.swap(position, parent);
                position = parent;
            } else {
                break;
            }
        }
    }

    /// ヒープの位置にあるスロットを、子と比べて下へ移す。
    fn sift_down(&mut self, mut position: usize) {
        loop {
            let left = position * 2 + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let mut largest = position;
            if self.compare_slots(self.heap[left], self.heap[largest]) == Ordering::Greater {
                largest = left;
            }
            if right < self.heap.len()
                && self.compare_slots(self.heap[right], self.heap[largest]) == Ordering::Greater
            {
                largest = right;
            }
            if largest == position {
                break;
            }
            self.heap.swap(position, largest);
            position = largest;
        }
    }
}

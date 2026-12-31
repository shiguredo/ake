//! 式の評価やキーの検索に渡す、値を所有しない 1 行の見え方。
//!
//! バッチは列ごとに値を持つ。行ごとに `Vec` を確保してすべてのカラムの値を複写すると、
//! 式が参照しないカラムの分まで確保と複写が走る。ここで定義する型は、バッチの行を
//! 行番号で指すだけにして、参照された値だけを取り出せるようにする。

use alloc::format;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};

use hashbrown::Equivalent;

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::value::Value;

use super::expression::{ValueKey, compare_for_grouping, hash_value};

/// 値を所有しない 1 行。
///
/// 値の位置は、どの形でも 0 から始まるカラムの位置である。結合した行では、
/// 左側のカラムの後ろに右側のカラムが並ぶ。
#[derive(Debug, Clone, Copy)]
pub(super) enum RowRef<'a> {
    /// 値を並べたスライス。
    Values(&'a [Value]),
    /// バッチの 1 行。
    Batch {
        /// 行を持つバッチ。
        batch: &'a Batch,
        /// バッチの中での行の位置。
        index: usize,
    },
    /// 左側のバッチの 1 行と、右側のバッチの 1 行を、この順に連結した行。
    Joined {
        /// 左側の行を持つバッチ。
        left: &'a Batch,
        /// 左側のバッチの中での行の位置。
        left_index: usize,
        /// 右側の行を持つバッチ。
        right: &'a Batch,
        /// 右側のバッチの中での行の位置。
        right_index: usize,
    },
}

impl<'a> RowRef<'a> {
    /// バッチの 1 行を指す。
    ///
    /// 行の位置がバッチの行数以上の場合はエラーを返す。
    pub(super) fn of(batch: &'a Batch, index: usize) -> Result<Self, ExecError> {
        check_row_index(batch, index)?;
        Ok(Self::Batch { batch, index })
    }

    /// 左側のバッチの 1 行と、右側のバッチの 1 行を連結した行を指す。
    ///
    /// どちらかの行の位置がバッチの行数以上の場合はエラーを返す。
    pub(super) fn joined(
        left: &'a Batch,
        left_index: usize,
        right: &'a Batch,
        right_index: usize,
    ) -> Result<Self, ExecError> {
        check_row_index(left, left_index)?;
        check_row_index(right, right_index)?;
        Ok(Self::Joined {
            left,
            left_index,
            right,
            right_index,
        })
    }

    /// カラムの数を返す。
    pub(super) fn len(self) -> usize {
        match self {
            Self::Values(values) => values.len(),
            Self::Batch { batch, .. } => batch.columns.len(),
            Self::Joined { left, right, .. } => left.columns.len() + right.columns.len(),
        }
    }

    /// 指定した位置の値を返す。
    ///
    /// 位置がカラムの数以上の場合は `None` を返す。バッチのカラムが行数より短い場合も
    /// `None` を返す。[`Batch::new`] で作ったバッチでは、そのようなカラムは存在しない。
    pub(super) fn get(self, index: usize) -> Option<&'a Value> {
        match self {
            Self::Values(values) => values.get(index),
            Self::Batch { batch, index: row } => batch.columns.get(index)?.values.get(row),
            Self::Joined {
                left,
                left_index,
                right,
                right_index,
            } => {
                let left_width = left.columns.len();
                if index < left_width {
                    left.columns.get(index)?.values.get(left_index)
                } else {
                    right
                        .columns
                        .get(index - left_width)?
                        .values
                        .get(right_index)
                }
            }
        }
    }

    /// 値を複写して、1 行分の値の並びを作る。
    ///
    /// バッチのカラムが行数より短い場合はエラーを返す。
    pub(super) fn to_vec(self) -> Result<Vec<Value>, ExecError> {
        if let Self::Values(values) = self {
            return Ok(values.to_vec());
        }
        let len = self.len();
        let mut values = Vec::with_capacity(len);
        for index in 0..len {
            values.push(self.value(index)?.clone());
        }
        Ok(values)
    }

    /// 指定した位置の値を返す。値がない場合はエラーを返す。
    pub(super) fn value(self, index: usize) -> Result<&'a Value, ExecError> {
        self.get(index).ok_or_else(|| {
            ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "column index out of range: index={index}, row={}",
                    self.len()
                ),
            )
        })
    }
}

/// 行の位置がバッチの行数に収まっていることを確かめる。
fn check_row_index(batch: &Batch, index: usize) -> Result<(), ExecError> {
    if index >= batch.num_rows {
        return Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            format!(
                "row index out of range: index={index}, rows={}",
                batch.num_rows
            ),
        ));
    }
    Ok(())
}

/// 値を所有しない、グループ化と DISTINCT のキー。
///
/// [`ValueKey`] をキーに持つ表を、キーの値を複写せずに検索するために使う。
/// ハッシュと等値の判定は [`ValueKey`] と同じ結果になるように実装する。
/// 一方だけを変えると、同じキーを見つけられなくなる。
#[derive(Debug, Clone, Copy)]
pub(super) struct RowKeyRef<'a>(pub(super) RowRef<'a>);

impl Hash for RowKeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // `ValueKey` と同じ順序で、長さ、値の順にハッシュへ入れる
        let len = self.0.len();
        len.hash(state);
        for index in 0..len {
            // 値がないのは、カラムが行数より短い壊れたバッチの場合だけである。
            // そのような行は `equivalent` がどのキーとも等しくないと判定する
            hash_value(self.0.get(index).unwrap_or(&Value::Null), state);
        }
    }
}

impl Equivalent<ValueKey> for RowKeyRef<'_> {
    fn equivalent(&self, key: &ValueKey) -> bool {
        let len = self.0.len();
        if len != key.0.len() {
            return false;
        }
        key.0.iter().enumerate().all(|(index, right)| {
            self.0
                .get(index)
                .is_some_and(|left| compare_for_grouping(left, right) == Ordering::Equal)
        })
    }
}

/// バッチの行から、指定した位置のカラムだけを取り出した、値を所有しないキー。
///
/// グループ化とパーティションのキーを、行ごとに複写せずに検索するために使う。
/// ハッシュと等値の判定は [`ValueKey`] と同じ結果になるように実装する。
#[derive(Debug, Clone, Copy)]
pub(super) struct SelectedRowKeyRef<'a> {
    /// 行を持つバッチ。
    batch: &'a Batch,
    /// バッチの中での行の位置。
    row: usize,
    /// キーにするカラムの位置。
    columns: &'a [usize],
}

impl<'a> SelectedRowKeyRef<'a> {
    /// バッチの行と、キーにするカラムの位置から作る。
    pub(super) fn new(batch: &'a Batch, row: usize, columns: &'a [usize]) -> Self {
        Self {
            batch,
            row,
            columns,
        }
    }

    /// 指定した位置のキーの値を返す。
    fn get(&self, index: usize) -> Option<&'a Value> {
        let column = *self.columns.get(index)?;
        self.batch.columns.get(column)?.values.get(self.row)
    }
}

impl Hash for SelectedRowKeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // `ValueKey` と同じ順序で、長さ、値の順にハッシュへ入れる
        let len = self.columns.len();
        len.hash(state);
        for index in 0..len {
            // 値がないのは、カラムが行数より短い壊れたバッチの場合だけである。
            // そのような行は `equivalent` がどのキーとも等しくないと判定する
            hash_value(self.get(index).unwrap_or(&Value::Null), state);
        }
    }
}

impl Equivalent<ValueKey> for SelectedRowKeyRef<'_> {
    fn equivalent(&self, key: &ValueKey) -> bool {
        let len = self.columns.len();
        if len != key.0.len() {
            return false;
        }
        key.0.iter().enumerate().all(|(index, right)| {
            self.get(index)
                .is_some_and(|left| compare_for_grouping(left, right) == Ordering::Equal)
        })
    }
}

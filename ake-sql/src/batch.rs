//! 列指向のバッチ。

use alloc::format;
use alloc::vec::Vec;

use crate::exec_error::{ExecError, ExecErrorKind};
use crate::types::Type;
use crate::value::Value;

/// バッチの 1 カラム。
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    /// カラムの型。
    pub data_type: Type,
    /// 行ごとの値。NULL は `Value::Null` で表す。
    pub values: Vec<Value>,
}

/// 列指向のバッチ。
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    /// カラムの並び。
    pub columns: Vec<Column>,
    /// 行数。
    pub num_rows: usize,
}

impl Batch {
    /// カラムと行数から作る。
    ///
    /// カラムの長さと型を検証する。
    pub fn new(columns: Vec<Column>, num_rows: usize) -> Result<Self, ExecError> {
        for column in &columns {
            if column.values.len() != num_rows {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "column length mismatch: expected={num_rows}, actual={}",
                        column.values.len()
                    ),
                ));
            }
            for value in &column.values {
                if !value.is_null() && value.data_type() != column.data_type {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!(
                            "value type mismatch: expected={}, actual={}",
                            column.data_type,
                            value.data_type()
                        ),
                    ));
                }
            }
        }
        Ok(Self { columns, num_rows })
    }

    /// 実行器が組み立てたカラムからバッチを作る。
    ///
    /// 実行器は、カラムの長さと値の型が一致することを組み立ての過程で保証している。
    /// 公開 API から受け取るバッチと違って検証しない。デバッグビルドでは検証する。
    pub(crate) fn from_executor(columns: Vec<Column>, num_rows: usize) -> Self {
        debug_assert!(
            columns.iter().all(|column| column.values.len() == num_rows),
            "executor batch column length mismatch"
        );
        debug_assert!(
            columns.iter().all(|column| {
                column
                    .values
                    .iter()
                    .all(|value| value.is_null() || value.data_type() == column.data_type)
            }),
            "executor batch value type mismatch"
        );
        Self { columns, num_rows }
    }

    /// 行の並びから作る。
    pub fn from_rows(rows: Vec<Vec<Value>>, data_types: &[Type]) -> Result<Self, ExecError> {
        let mut columns: Vec<Vec<Value>> = data_types.iter().map(|_| Vec::new()).collect();
        for row in &rows {
            if row.len() != data_types.len() {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "row length mismatch: expected={}, actual={}",
                        data_types.len(),
                        row.len()
                    ),
                ));
            }
            for (index, value) in row.iter().enumerate() {
                if !value.is_null() && value.data_type() != data_types[index] {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!(
                            "value type mismatch: expected={}, actual={}",
                            data_types[index],
                            value.data_type()
                        ),
                    ));
                }
                columns[index].push(value.clone());
            }
        }
        let num_rows = rows.len();
        let columns = data_types
            .iter()
            .zip(columns)
            .map(|(data_type, values)| Column {
                data_type: *data_type,
                values,
            })
            .collect();
        Self::new(columns, num_rows)
    }

    /// 1 行分の値を取り出す。
    pub fn row(&self, index: usize) -> Result<Vec<Value>, ExecError> {
        if index >= self.num_rows {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                format!(
                    "row index out of range: index={index}, rows={}",
                    self.num_rows
                ),
            ));
        }
        let mut row = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            row.push(column.values[index].clone());
        }
        Ok(row)
    }

    /// 指定した行だけで新しいバッチを作る。
    pub fn take_rows(&self, indices: &[usize]) -> Result<Self, ExecError> {
        let mut columns = Vec::new();
        for column in &self.columns {
            let mut values = Vec::with_capacity(indices.len());
            for &index in indices {
                let Some(value) = column.values.get(index) else {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        format!(
                            "row index out of range: index={index}, rows={}",
                            self.num_rows
                        ),
                    ));
                };
                values.push(value.clone());
            }
            columns.push(Column {
                data_type: column.data_type,
                values,
            });
        }
        Self::new(columns, indices.len())
    }

    /// 指定した行だけで新しいバッチを作る。値を複写せずに移す。
    ///
    /// 同じ行を 2 回指定してはならない。呼び出し側は、行の選択や並び替えの
    /// 結果として重複のない行番号を渡す。
    pub(crate) fn take_rows_owned(self, indices: &[usize]) -> Result<Self, ExecError> {
        let num_rows = self.num_rows;
        for &index in indices {
            if index >= num_rows {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!("row index out of range: index={index}, rows={num_rows}"),
                ));
            }
        }
        let mut columns = Vec::with_capacity(self.columns.len());
        for mut column in self.columns {
            let mut values = Vec::with_capacity(indices.len());
            for &index in indices {
                let value = core::mem::replace(&mut column.values[index], Value::Null);
                values.push(value);
            }
            columns.push(Column {
                data_type: column.data_type,
                values,
            });
        }
        Ok(Self::from_executor(columns, indices.len()))
    }

    /// 先頭から `offset` 行を読み飛ばし、`limit` 行までを切り出す。値を複写せずに移す。
    pub(crate) fn slice_owned(
        self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Self, ExecError> {
        let start = offset.min(self.num_rows);
        let end = match limit {
            Some(limit) => start.saturating_add(limit).min(self.num_rows),
            None => self.num_rows,
        };
        if start == 0 && end == self.num_rows {
            return Ok(self);
        }
        let mut columns = Vec::with_capacity(self.columns.len());
        for mut column in self.columns {
            let mut values = Vec::with_capacity(end - start);
            for value in column.values.iter_mut().take(end).skip(start) {
                let value = core::mem::replace(value, Value::Null);
                values.push(value);
            }
            columns.push(Column {
                data_type: column.data_type,
                values,
            });
        }
        Ok(Self::from_executor(columns, end - start))
    }

    /// 指定したカラムだけで新しいバッチを作る。
    pub fn select_columns(&self, indices: &[usize]) -> Result<Self, ExecError> {
        let mut columns = Vec::new();
        for &index in indices {
            let Some(column) = self.columns.get(index) else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "column index out of range: index={index}, columns={}",
                        self.columns.len()
                    ),
                ));
            };
            columns.push(column.clone());
        }
        Self::new(columns, self.num_rows)
    }

    /// 先頭から `offset` 行を読み飛ばし、`limit` 行までを切り出す。
    pub fn slice(&self, offset: usize, limit: Option<usize>) -> Result<Self, ExecError> {
        let start = offset.min(self.num_rows);
        let end = match limit {
            Some(limit) => start.saturating_add(limit).min(self.num_rows),
            None => self.num_rows,
        };
        let indices: Vec<usize> = (start..end).collect();
        self.take_rows(&indices)
    }

    /// 複数のバッチを 1 つにまとめる。
    pub fn concat(batches: Vec<Self>) -> Result<Self, ExecError> {
        Self::concat_impl(batches, true)
    }

    /// 実行器が作ったバッチを 1 つにまとめる。
    ///
    /// 入力のバッチは実行器が組み立てたものなので、値の型の検証は省く。
    pub(crate) fn concat_executor(batches: Vec<Self>) -> Result<Self, ExecError> {
        Self::concat_impl(batches, false)
    }

    /// 複数のバッチを 1 つにまとめる。
    fn concat_impl(batches: Vec<Self>, validate: bool) -> Result<Self, ExecError> {
        let total_rows = batches.iter().try_fold(0_usize, |total, batch| {
            total.checked_add(batch.num_rows).ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "row count overflow while concatenating batches",
                )
            })
        })?;
        let mut iter = batches.into_iter();
        let Some(first) = iter.next() else {
            return Err(ExecError::new(
                ExecErrorKind::InvalidPlan,
                "no input batches",
            ));
        };
        let column_count = first.columns.len();
        let mut columns = first.columns;
        let mut num_rows = first.num_rows;
        // 列ごとに必要な容量を先に確保し、連結中の再確保を避ける
        for column in &mut columns {
            column.values.reserve(total_rows - column.values.len());
        }
        for batch in iter {
            if batch.columns.len() != column_count {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "column count mismatch: expected={column_count}, actual={}",
                        batch.columns.len()
                    ),
                ));
            }
            for (index, column) in batch.columns.into_iter().enumerate() {
                if column.data_type != columns[index].data_type {
                    return Err(ExecError::new(
                        ExecErrorKind::Type,
                        format!(
                            "column type mismatch: expected={}, actual={}",
                            columns[index].data_type, column.data_type
                        ),
                    ));
                }
                columns[index].values.extend(column.values);
            }
            num_rows = num_rows.checked_add(batch.num_rows).ok_or_else(|| {
                ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "row count overflow while concatenating batches",
                )
            })?;
        }
        if validate {
            Self::new(columns, num_rows)
        } else {
            Ok(Self::from_executor(columns, num_rows))
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use super::Batch;
    use crate::exec_error::ExecErrorKind;
    use crate::types::Type;
    use crate::value::Value;

    fn sample() -> Batch {
        Batch::from_rows(
            vec![
                vec![Value::Int64(1), Value::Varchar("a".into())],
                vec![Value::Int64(2), Value::Varchar("b".into())],
            ],
            &[Type::Int64, Type::Varchar],
        )
        .expect("バッチを作れる")
    }

    #[test]
    fn rows_round_trip() {
        // 行からバッチを作り、行を取り出す
        let batch = sample();
        assert_eq!(batch.num_rows, 2, "2 行");
        assert_eq!(
            batch.row(1).expect("行を取り出せる"),
            vec![Value::Int64(2), Value::Varchar("b".into())],
            "2 行目"
        );
    }

    #[test]
    fn take_rows_and_slice() {
        // 行の選択と切り出し
        let batch = sample();
        let taken = batch.take_rows(&[1]).expect("行を選べる");
        assert_eq!(taken.num_rows, 1, "1 行");
        assert_eq!(taken.columns[0].values, vec![Value::Int64(2)], "選んだ行");
        let sliced = batch.slice(1, Some(1)).expect("切り出せる");
        assert_eq!(sliced.num_rows, 1, "1 行");
        assert_eq!(
            sliced.columns[1].values,
            vec![Value::Varchar("b".into())],
            "切り出した行"
        );
    }

    #[test]
    fn concat_merges_batches() {
        // バッチをまとめる
        let first =
            Batch::from_rows(vec![vec![Value::Int64(1)]], &[Type::Int64]).expect("バッチを作れる");
        let second =
            Batch::from_rows(vec![vec![Value::Int64(2)]], &[Type::Int64]).expect("バッチを作れる");
        let merged = Batch::concat(vec![first, second]).expect("まとめられる");
        assert_eq!(merged.num_rows, 2, "2 行");
        assert_eq!(
            merged.columns[0].values,
            vec![Value::Int64(1), Value::Int64(2)],
            "値をまとめる"
        );
    }

    #[test]
    fn rejects_type_mismatches() {
        // 型が違う値を拒否する
        let error =
            Batch::from_rows(vec![vec![Value::Int32(1)]], &[Type::Int64]).expect_err("型が違う");
        assert_eq!(error.kind, ExecErrorKind::Type, "型のエラー");
    }

    #[test]
    fn select_columns_reorders_columns() {
        // カラムを選び直す
        let batch = sample();
        let selected = batch.select_columns(&[1, 0]).expect("選べる");
        assert_eq!(selected.columns.len(), 2, "2 列");
        assert_eq!(selected.columns[0].data_type, Type::Varchar, "1 列目");
        assert_eq!(selected.columns[1].data_type, Type::Int64, "2 列目");
    }

    #[test]
    fn owned_row_selection_moves_values() {
        // 所有権を移す行の選択と切り出しが、複写する版と同じ結果になる
        let batch = sample();
        let taken = batch.clone().take_rows_owned(&[1]).expect("行を選べる");
        assert_eq!(taken.num_rows, 1, "1 行");
        assert_eq!(taken.columns[0].values, vec![Value::Int64(2)], "選んだ行");
        assert_eq!(
            taken.columns[1].values,
            vec![Value::Varchar("b".into())],
            "選んだ行の文字列"
        );
        let sliced = batch.slice_owned(1, Some(1)).expect("切り出せる");
        assert_eq!(sliced.num_rows, 1, "1 行");
        assert_eq!(
            sliced.columns[1].values,
            vec![Value::Varchar("b".into())],
            "切り出した行"
        );
    }

    #[test]
    fn owned_row_selection_rejects_out_of_range() {
        // 範囲外の行番号はエラーにする
        let error = sample().take_rows_owned(&[2]).expect_err("範囲外の行番号");
        assert_eq!(error.kind, ExecErrorKind::InvalidPlan, "プランのエラー");
    }

    #[test]
    fn concat_requires_input() {
        // 入力がない場合はエラー
        let batches: Vec<Batch> = Vec::new();
        let error = Batch::concat(batches).expect_err("入力がない");
        assert_eq!(error.kind, ExecErrorKind::InvalidPlan, "プランのエラー");
    }
}

//! Iceberg のデータファイルを、SQL のバッチへ変換する。

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;

use ake::parquet::column::Values;
use ake::parquet::reader::{ParquetReader, ReadLimits};
use ake::parquet::schema::DataType;
use ake_sql::batch::{Batch, Column};
use ake_sql::optimize::optimize_plan;
use ake_sql::plan::{BoundExpr, QueryPlan};
use ake_sql::types::Type;
use ake_sql::value::Value;

use crate::error::{ScanError, ScanErrorKind};
use crate::input::{DataFile, DeleteFile, ScanColumn, ScanLimits, ScanSchema};
use crate::prune::may_match_file;

/// 1 つのテーブルのデータファイルを読み、SQL のバッチにまとめる。
///
/// ファイルのバイト列は呼び出し側が渡す。この構造体は I/O を行わない。
/// 削除ベクターを適用し、統計情報から一致する行がないと分かったファイルは
/// 読み取りの対象から外す。
pub struct TableScanner {
    /// テーブルのカラム定義。
    schema_columns: Vec<ScanColumn>,
    /// スキャンが出力するカラムの、スキーマにおける位置。
    projected: Vec<usize>,
    /// 相対パスからデータファイルの位置を引く。
    data_file_indices: BTreeMap<String, usize>,
    /// 読み取る対象のデータファイルの相対パス。
    pending: Vec<String>,
    /// 読み取る対象のデータファイルの集合。
    pending_set: BTreeSet<String>,
    /// 削除ファイルの一覧。
    delete_files: Vec<DeleteFile>,
    /// データファイルごとの削除位置。
    deleted_positions: BTreeMap<String, BTreeSet<u64>>,
    /// 読み込み済みの Puffin ファイル。
    loaded_puffins: BTreeSet<String>,
    /// 読み込み済みのデータファイル。
    scanned_files: BTreeSet<String>,
    /// 読み込んだバッチ。
    batches: Vec<Batch>,
    /// 読み込んだ行数の合計。
    total_rows: usize,
    /// 読み込んだ値の推定バイト数の合計。
    total_bytes: usize,
    /// 読み取りの上限。
    limits: ScanLimits,
}

/// 1 つのテーブルと、そのテーブルを読むプランを持つスキャナ。
///
/// 単一テーブルのクエリで、プランから射影と枝刈りの条件を取り出す。
pub struct Scanner {
    /// 最適化済みのプラン。
    plan: QueryPlan,
    /// テーブルのスキャン。
    table: TableScanner,
    /// テーブル名。
    table_name: String,
    /// テーブルの射影。バッチのカラムはこの順に並ぶ。
    projection: Vec<usize>,
}

impl TableScanner {
    /// テーブルのスキャナを作る。
    ///
    /// `projected` は読むカラムの、スキーマにおける位置である。`predicate` は
    /// 統計情報でファイルを枝刈りする条件である。`None` の場合はすべての
    /// データファイルを読む。`row_limit` は読む行数の上限である。行の順序を
    /// 保証する必要がないクエリでだけ渡す。
    pub fn new(
        schema: &ScanSchema,
        projected: Vec<usize>,
        predicate: Option<&BoundExpr>,
        row_limit: Option<usize>,
        data_files: Vec<DataFile>,
        delete_files: Vec<DeleteFile>,
        limits: ScanLimits,
    ) -> Result<Self, ScanError> {
        for index in &projected {
            if *index >= schema.columns.len() {
                return Err(ScanError::new(
                    ScanErrorKind::Plan,
                    format!(
                        "scan column is out of range: index={index}, columns={}",
                        schema.columns.len()
                    ),
                ));
            }
        }
        let mut seen_names = BTreeSet::new();
        for index in &projected {
            let name = &schema.columns[*index].name;
            if !seen_names.insert(name.as_str()) {
                return Err(ScanError::new(
                    ScanErrorKind::InvalidInput,
                    format!("duplicate projected column: name={name}"),
                ));
            }
        }
        let mut data_file_indices = BTreeMap::new();
        for (index, data_file) in data_files.iter().enumerate() {
            if data_file_indices
                .insert(data_file.relative_path.clone(), index)
                .is_some()
            {
                return Err(ScanError::new(
                    ScanErrorKind::InvalidInput,
                    format!("duplicate data file: path={}", data_file.relative_path),
                ));
            }
        }
        let mut pending = Vec::new();
        let mut pending_set = BTreeSet::new();
        let mut deleted_by_file: BTreeMap<&str, u64> = BTreeMap::new();
        for delete_file in &delete_files {
            let entry = deleted_by_file
                .entry(delete_file.referenced_data_file.as_str())
                .or_insert(0);
            *entry = entry.saturating_add(delete_file.cardinality);
        }
        // 削除ベクターの適用後の行数は、record_count から削除件数を引いた値以上になる。
        // その下限で必要なファイル数を見積もり、足りない場合だけ後ろのファイルを足す。
        let mut remaining_rows = row_limit.map(|limit| limit as u64);
        for data_file in &data_files {
            if remaining_rows == Some(0) {
                break;
            }
            let may_match = match predicate {
                Some(predicate) => may_match_file(
                    predicate,
                    &schema.columns,
                    &projected,
                    data_file.statistics.as_ref(),
                ),
                None => true,
            };
            if may_match {
                pending.push(data_file.relative_path.clone());
                pending_set.insert(data_file.relative_path.clone());
                if let Some(remaining) = remaining_rows.as_mut() {
                    let deleted = deleted_by_file
                        .get(data_file.relative_path.as_str())
                        .copied()
                        .unwrap_or(0);
                    let surviving = data_file.record_count.saturating_sub(deleted);
                    *remaining = remaining.saturating_sub(surviving);
                }
            }
        }
        Ok(Self {
            schema_columns: schema.columns.clone(),
            projected,
            data_file_indices,
            pending,
            pending_set,
            delete_files,
            deleted_positions: BTreeMap::new(),
            loaded_puffins: BTreeSet::new(),
            scanned_files: BTreeSet::new(),
            batches: Vec::new(),
            total_rows: 0,
            total_bytes: 0,
            limits,
        })
    }

    /// 読み取る対象のデータファイルの相対パスを返す。
    pub fn pending_data_files(&self) -> Vec<String> {
        self.pending.clone()
    }

    /// 読み込む必要がある Puffin ファイルの相対パスを返す。
    ///
    /// 読み取る対象のデータファイルを参照する削除ファイルだけを集め、同じ
    /// Puffin ファイルは 1 回だけ返す。
    pub fn pending_puffin_files(&self) -> Vec<String> {
        let mut paths = Vec::new();
        let mut seen = BTreeSet::new();
        for delete_file in &self.delete_files {
            if !self.pending_set.contains(&delete_file.referenced_data_file) {
                continue;
            }
            if seen.insert(delete_file.puffin_relative_path.as_str()) {
                paths.push(delete_file.puffin_relative_path.clone());
            }
        }
        paths
    }

    /// Puffin ファイルを読み、削除ベクターの位置を記録する。
    ///
    /// 同じ Puffin ファイルを 2 回渡しても、2 回目は何もしない。
    pub fn add_puffin(&mut self, path: &str, bytes: &[u8]) -> Result<(), ScanError> {
        if self.loaded_puffins.contains(path) {
            return Ok(());
        }
        let mut matched = false;
        for delete_file in &self.delete_files {
            if delete_file.puffin_relative_path != path {
                continue;
            }
            matched = true;
            // 枝刈りしたデータファイルの削除ベクターは読まない
            if !self.pending_set.contains(&delete_file.referenced_data_file) {
                continue;
            }
            let start = usize::try_from(delete_file.content_offset).map_err(|_| {
                ScanError::new(
                    ScanErrorKind::DeletionVector,
                    "deletion vector offset does not fit in usize",
                )
            })?;
            let length = usize::try_from(delete_file.content_length).map_err(|_| {
                ScanError::new(
                    ScanErrorKind::DeletionVector,
                    "deletion vector length does not fit in usize",
                )
            })?;
            let end = start.checked_add(length).ok_or_else(|| {
                ScanError::new(
                    ScanErrorKind::DeletionVector,
                    "deletion vector range overflows",
                )
            })?;
            let Some(blob) = bytes.get(start..end) else {
                return Err(ScanError::new(
                    ScanErrorKind::DeletionVector,
                    format!(
                        "deletion vector is out of range: path={path}, offset={}, length={}, bytes={}",
                        delete_file.content_offset,
                        delete_file.content_length,
                        bytes.len()
                    ),
                ));
            };
            let positions = ake::puffin::decode_deletion_vector(blob)
                .map_err(|message| ScanError::new(ScanErrorKind::DeletionVector, message))?;
            let cardinality = u64::try_from(positions.len()).map_err(|_| {
                ScanError::new(
                    ScanErrorKind::DeletionVector,
                    "deletion vector position count does not fit in u64",
                )
            })?;
            if cardinality != delete_file.cardinality {
                return Err(ScanError::new(
                    ScanErrorKind::DeletionVector,
                    format!(
                        "deletion vector cardinality mismatch: expected={}, actual={cardinality}",
                        delete_file.cardinality
                    ),
                ));
            }
            let target = self
                .deleted_positions
                .entry(delete_file.referenced_data_file.clone())
                .or_default();
            target.extend(positions);
        }
        if !matched {
            return Err(ScanError::new(
                ScanErrorKind::InvalidInput,
                format!("puffin file is not referenced: path={path}"),
            ));
        }
        self.loaded_puffins.insert(path.to_string());
        Ok(())
    }

    /// データファイルを読み、削除ベクターを適用してバッチに加える。
    pub fn add_data_file(&mut self, path: &str, bytes: &[u8]) -> Result<(), ScanError> {
        let batch = self.add_data_file_batch(path, bytes)?;
        self.batches.push(batch);
        Ok(())
    }

    /// データファイルを読み、削除ベクターを適用したバッチを返す。
    ///
    /// バッチはスキャナに保存しない。ストリーミング実行で使う。
    pub fn add_data_file_batch(&mut self, path: &str, bytes: &[u8]) -> Result<Batch, ScanError> {
        if self.scanned_files.contains(path) {
            return Err(ScanError::new(
                ScanErrorKind::InvalidInput,
                format!("data file is already scanned: path={path}"),
            ));
        }
        if !self.data_file_indices.contains_key(path) {
            return Err(ScanError::new(
                ScanErrorKind::InvalidInput,
                format!("unknown data file: path={path}"),
            ));
        }
        if !self.pending_set.contains(path) {
            return Err(ScanError::new(
                ScanErrorKind::InvalidInput,
                format!("data file was pruned: path={path}"),
            ));
        }
        let remaining_rows = self
            .limits
            .max_rows
            .checked_sub(self.total_rows)
            .ok_or_else(|| {
                ScanError::new(
                    ScanErrorKind::RowLimit,
                    format!("row limit exceeded: limit={}", self.limits.max_rows),
                )
            })?;
        let remaining_bytes = self
            .limits
            .max_bytes
            .checked_sub(self.total_bytes)
            .ok_or_else(|| {
                ScanError::new(
                    ScanErrorKind::MemoryLimit,
                    format!("memory limit exceeded: limit={}", self.limits.max_bytes),
                )
            })?;
        let reader = ParquetReader::new(bytes).map_err(|error| {
            ScanError::new(
                ScanErrorKind::Parquet,
                format!("failed to read parquet footer: path={path}, error={error}"),
            )
        })?;
        let names: Vec<&str> = self
            .projected
            .iter()
            .map(|index| self.schema_columns[*index].name.as_str())
            .collect();
        let limits = ReadLimits::new(remaining_rows, remaining_bytes, self.limits.max_page_bytes);
        let projected_batch = reader.read_columns(&names, &limits).map_err(|error| {
            ScanError::new(
                ScanErrorKind::Parquet,
                format!("failed to read parquet columns: path={path}, error={error}"),
            )
        })?;
        if projected_batch.truncated {
            return Err(ScanError::new(
                ScanErrorKind::RowLimit,
                format!("row limit exceeded: path={path}, limit={remaining_rows}"),
            ));
        }
        if projected_batch.columns.len() != self.projected.len() {
            return Err(ScanError::new(
                ScanErrorKind::Plan,
                format!(
                    "parquet column count mismatch: path={path}, expected={}, actual={}",
                    self.projected.len(),
                    projected_batch.columns.len()
                ),
            ));
        }
        let num_rows = projected_batch.num_rows;
        let deleted = self.deleted_positions.get(path);
        if let Some(deleted) = deleted {
            for position in deleted {
                if *position >= num_rows as u64 {
                    return Err(ScanError::new(
                        ScanErrorKind::DeletionVector,
                        format!(
                            "deletion vector position is out of range: path={path}, position={position}, rows={num_rows}"
                        ),
                    ));
                }
            }
        }
        let deleted_count = deleted.map_or_default(BTreeSet::len);
        let remaining = num_rows - deleted_count;
        let columns = if self.projected.is_empty() {
            Vec::new()
        } else {
            let mut columns = Vec::with_capacity(self.projected.len());
            for (column, schema_index) in projected_batch.columns.into_iter().zip(&self.projected) {
                let expected = &self.schema_columns[*schema_index];
                let actual_type = parquet_type_to_sql(column.data_type).ok_or_else(|| {
                    ScanError::new(
                        ScanErrorKind::Unsupported,
                        format!(
                            "unsupported parquet column type: column={}, type={:?}",
                            expected.name, column.data_type
                        ),
                    )
                })?;
                if actual_type != expected.data_type {
                    return Err(ScanError::new(
                        ScanErrorKind::InvalidInput,
                        format!(
                            "parquet column type mismatch: column={}, expected={}, actual={actual_type}",
                            expected.name, expected.data_type
                        ),
                    ));
                }
                let values = convert_values(column.values, column.validity.as_deref(), deleted)?;
                columns.push(Column {
                    data_type: expected.data_type,
                    values,
                });
            }
            columns
        };
        let batch = Batch::new(columns, remaining).map_err(|error| {
            ScanError::new(
                ScanErrorKind::Plan,
                format!("failed to build batch: path={path}, error={error}"),
            )
        })?;
        let batch_bytes = estimated_batch_bytes(&batch);
        self.total_bytes = self.total_bytes.checked_add(batch_bytes).ok_or_else(|| {
            ScanError::new(
                ScanErrorKind::MemoryLimit,
                format!("memory limit exceeded: limit={}", self.limits.max_bytes),
            )
        })?;
        if self.total_bytes > self.limits.max_bytes {
            return Err(ScanError::new(
                ScanErrorKind::MemoryLimit,
                format!(
                    "memory limit exceeded: limit={}, actual={}",
                    self.limits.max_bytes, self.total_bytes
                ),
            ));
        }
        self.total_rows = self.total_rows.checked_add(remaining).ok_or_else(|| {
            ScanError::new(
                ScanErrorKind::RowLimit,
                format!("row limit exceeded: limit={}", self.limits.max_rows),
            )
        })?;
        self.scanned_files.insert(path.to_string());
        Ok(batch)
    }

    /// スキャンしたバッチを返す。
    ///
    /// 読み取る対象のデータファイルと、その削除ファイルがすべて読み込み済みで
    /// なければエラーを返す。
    pub fn finish(self) -> Result<Vec<Batch>, ScanError> {
        for path in &self.pending {
            if !self.scanned_files.contains(path) {
                return Err(ScanError::new(
                    ScanErrorKind::InvalidInput,
                    format!("data file was not scanned: path={path}"),
                ));
            }
        }
        for delete_file in &self.delete_files {
            if !self.pending_set.contains(&delete_file.referenced_data_file) {
                continue;
            }
            if !self
                .loaded_puffins
                .contains(&delete_file.puffin_relative_path)
            {
                return Err(ScanError::new(
                    ScanErrorKind::InvalidInput,
                    format!(
                        "deletion vector was not loaded: path={}",
                        delete_file.puffin_relative_path
                    ),
                ));
            }
        }
        if self.batches.is_empty() {
            // ファイルが 1 つも読まれなかった場合でも、SQL エンジンが空の入力を
            // 扱えるように、射影したカラムの型を持つ 0 行のバッチを返す
            let columns = self
                .projected
                .iter()
                .map(|index| Column {
                    data_type: self.schema_columns[*index].data_type,
                    values: Vec::new(),
                })
                .collect();
            let batch = Batch::new(columns, 0).map_err(|error| {
                ScanError::new(
                    ScanErrorKind::Plan,
                    format!("failed to build an empty batch: {error}"),
                )
            })?;
            return Ok(vec![batch]);
        }
        Ok(self.batches)
    }
}

impl Scanner {
    /// スナップショットの入力からスキャナを作る。
    ///
    /// `plan` は binder が作ったプランである。この中で最適化し、スキャンが読む
    /// カラムを決める。統計情報から一致する行がないと分かったファイルは、
    /// [`Scanner::pending_data_files`] に含めない。
    pub fn new(
        schema: &ScanSchema,
        plan: &QueryPlan,
        data_files: Vec<DataFile>,
        delete_files: Vec<DeleteFile>,
        limits: ScanLimits,
    ) -> Result<Self, ScanError> {
        let optimized = optimize_plan(plan);
        let table_name = schema.table_name.clone();
        let projection = optimized
            .table_projections
            .get(&table_name)
            .cloned()
            .ok_or_else(|| {
                ScanError::new(
                    ScanErrorKind::Plan,
                    format!("the plan has no scan node: table={table_name}"),
                )
            })?;
        let predicate = optimized
            .table_predicates
            .get(&table_name)
            .and_then(|predicate| predicate.as_ref());
        let row_limit = optimized
            .table_row_limits
            .get(&table_name)
            .copied()
            .flatten();
        let table = TableScanner::new(
            schema,
            projection.clone(),
            predicate,
            row_limit,
            data_files,
            delete_files,
            limits,
        )?;
        Ok(Self {
            plan: optimized.plan,
            table,
            table_name,
            projection,
        })
    }

    /// 最適化済みのプランを返す。
    pub fn plan(&self) -> &QueryPlan {
        &self.plan
    }

    /// テーブル名を返す。
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// テーブルの射影を返す。バッチのカラムはこの順に並ぶ。
    pub fn projection(&self) -> &[usize] {
        &self.projection
    }

    /// 読み取る対象のデータファイルの相対パスを返す。
    pub fn pending_data_files(&self) -> Vec<String> {
        self.table.pending_data_files()
    }

    /// 読み込む必要がある Puffin ファイルの相対パスを返す。
    pub fn pending_puffin_files(&self) -> Vec<String> {
        self.table.pending_puffin_files()
    }

    /// Puffin ファイルを読み、削除ベクターの位置を記録する。
    pub fn add_puffin(&mut self, path: &str, bytes: &[u8]) -> Result<(), ScanError> {
        self.table.add_puffin(path, bytes)
    }

    /// データファイルを読み、削除ベクターを適用してバッチに加える。
    pub fn add_data_file(&mut self, path: &str, bytes: &[u8]) -> Result<(), ScanError> {
        self.table.add_data_file(path, bytes)
    }

    /// データファイルを読み、削除ベクターを適用したバッチを返す。
    ///
    /// バッチはスキャナに保存しない。ストリーミング実行で使う。
    pub fn add_data_file_batch(&mut self, path: &str, bytes: &[u8]) -> Result<Batch, ScanError> {
        self.table.add_data_file_batch(path, bytes)
    }

    /// スキャンしたバッチを返す。
    pub fn finish(self) -> Result<Vec<Batch>, ScanError> {
        self.table.finish()
    }
}

/// Parquet のデータ型を SQL の型へ対応させる。
fn parquet_type_to_sql(data_type: DataType) -> Option<Type> {
    match data_type {
        DataType::Boolean => Some(Type::Boolean),
        DataType::Int32 => Some(Type::Int32),
        DataType::Int64 => Some(Type::Int64),
        DataType::Float32 => Some(Type::Float32),
        DataType::Float64 => Some(Type::Float64),
        DataType::String => Some(Type::Varchar),
        DataType::Binary => Some(Type::Binary),
        DataType::Timestamp => Some(Type::Timestamptz),
        DataType::Date => Some(Type::Date),
        DataType::Time => Some(Type::Time),
        DataType::Variant => None,
    }
}

/// Parquet の値の並びを、削除ベクターを適用して SQL の値の並びへ変換する。
fn convert_values(
    values: Values,
    validity: Option<&[bool]>,
    deleted: Option<&BTreeSet<u64>>,
) -> Result<Vec<Value>, ScanError> {
    match values {
        Values::Boolean(values) => Ok(convert_simple(values, validity, deleted, Value::Boolean)),
        Values::Int32(values) => Ok(convert_simple(values, validity, deleted, Value::Int32)),
        Values::Int64(values) => Ok(convert_simple(values, validity, deleted, Value::Int64)),
        Values::Float32(values) => Ok(convert_simple(values, validity, deleted, Value::Float32)),
        Values::Float64(values) => Ok(convert_simple(values, validity, deleted, Value::Float64)),
        Values::String(values) => Ok(convert_simple(values, validity, deleted, Value::Varchar)),
        Values::Binary(values) => Ok(convert_simple(values, validity, deleted, Value::Binary)),
        Values::Timestamp(values) => Ok(convert_simple(
            values,
            validity,
            deleted,
            Value::Timestamptz,
        )),
        Values::Date(values) => Ok(convert_simple(values, validity, deleted, Value::Date)),
        Values::Time(values) => Ok(convert_simple(values, validity, deleted, Value::Time)),
        Values::Variant(_) => Err(ScanError::new(
            ScanErrorKind::Unsupported,
            "unsupported parquet column type",
        )),
    }
}

/// 値の並びを、削除ベクターと有効フラグを適用して SQL の値へ変換する。
fn convert_simple<T>(
    values: Vec<T>,
    validity: Option<&[bool]>,
    deleted: Option<&BTreeSet<u64>>,
    wrap: impl Fn(T) -> Value,
) -> Vec<Value> {
    let mut output = Vec::with_capacity(values.len());
    for (position, value) in values.into_iter().enumerate() {
        if deleted.is_some_and(|deleted| deleted.contains(&(position as u64))) {
            continue;
        }
        if validity.is_some_and(|validity| !validity[position]) {
            output.push(Value::Null);
        } else {
            output.push(wrap(value));
        }
    }
    output
}

/// バッチが占める推定バイト数を返す。
fn estimated_batch_bytes(batch: &Batch) -> usize {
    batch
        .columns
        .iter()
        .flat_map(|column| column.values.iter())
        .map(|value| {
            core::mem::size_of::<Value>()
                + match value {
                    Value::Varchar(text) => text.len(),
                    Value::Binary(bytes) => bytes.len(),
                    _ => 0,
                }
        })
        .sum()
}

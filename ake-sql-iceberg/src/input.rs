//! スキャン層へ渡すスナップショットの入力。

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;

/// スキャン層が扱うカラム。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanColumn {
    /// カラム名。Parquet のカラム名と一致する。
    pub name: String,
    /// Iceberg の field ID。統計情報の照合に使う。
    pub field_id: i32,
    /// SQL の型。
    pub data_type: ake_sql::types::Type,
    /// NULL を許容するかどうか。
    pub nullable: bool,
}

/// スキャン層が扱うテーブルのスキーマ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanSchema {
    /// テーブル名。
    pub table_name: String,
    /// カラムの並び。
    pub columns: Vec<ScanColumn>,
}

impl ScanSchema {
    /// SQL の binder へ渡すスキーマを作る。
    pub fn table_schema(&self) -> ake_sql::schema::TableSchema {
        ake_sql::schema::TableSchema {
            name: self.table_name.clone(),
            columns: self
                .columns
                .iter()
                .map(|column| ake_sql::schema::ColumnDef {
                    name: column.name.clone(),
                    data_type: column.data_type,
                    nullable: column.nullable,
                })
                .collect(),
        }
    }
}

/// 1 つのデータファイルの統計情報。
///
/// 値は Parquet の PLAIN エンコードのバイト列である。カタログに記録された
/// 16 進数の文字列は、呼び出し側がバイト列へ戻してから渡す。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FileStatistics {
    /// field ID ごとの最小値。
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    /// field ID ごとの最大値。
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    /// field ID ごとの値の数。NULL を含む。
    pub value_counts: BTreeMap<i32, u64>,
    /// field ID ごとの NULL の数。
    pub null_value_counts: BTreeMap<i32, u64>,
}

/// スキャンするデータファイル。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFile {
    /// ストアのディレクトリからの相対パス。
    pub relative_path: String,
    /// ファイルの行数。
    pub record_count: u64,
    /// カラムの統計情報。古い記録にはない。
    pub statistics: Option<FileStatistics>,
}

/// データファイルの削除ベクターを指す削除ファイル。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteFile {
    /// Puffin ファイルの、ストアのディレクトリからの相対パス。
    pub puffin_relative_path: String,
    /// Puffin ファイル内での削除ベクターの開始オフセット。
    pub content_offset: u64,
    /// Puffin ファイル内での削除ベクターの長さ。
    pub content_length: u64,
    /// 削除ベクターが参照するデータファイルの相対パス。
    pub referenced_data_file: String,
    /// 削除する行の数。
    pub cardinality: u64,
}

/// スキャンの上限。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanLimits {
    /// 読み出す行数の上限。
    pub max_rows: usize,
    /// 読み出した値が占める推定バイト数の上限。
    pub max_bytes: usize,
    /// 1 ページの展開後のバイト数の上限。
    pub max_page_bytes: usize,
}

impl Default for ScanLimits {
    fn default() -> Self {
        Self {
            max_rows: ake::parquet::reader::DEFAULT_MAX_ROWS,
            max_bytes: ake::parquet::reader::DEFAULT_MAX_DECODED_BYTES,
            max_page_bytes: ake::parquet::reader::DEFAULT_MAX_PAGE_BYTES,
        }
    }
}

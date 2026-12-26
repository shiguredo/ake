//! テーブルのスキーマ。

use alloc::string::String;
use alloc::vec::Vec;

use crate::types::Type;

/// カラムの定義。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    /// カラム名。
    pub name: String,
    /// カラムの型。
    pub data_type: Type,
    /// NULL を許容するかどうか。
    pub nullable: bool,
}

/// テーブルのスキーマ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// テーブル名。
    pub name: String,
    /// カラムの並び。
    pub columns: Vec<ColumnDef>,
}

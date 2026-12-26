//! スキャン層のエラー。

use alloc::string::String;
use core::fmt;

/// スキャン層のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanErrorKind {
    /// スナップショットの入力が不正である。
    InvalidInput,
    /// v1 では未対応である。
    Unsupported,
    /// Parquet の読み取りに失敗した。
    Parquet,
    /// 削除ベクターの読み取りに失敗した。
    DeletionVector,
    /// 行数の上限を超えた。
    RowLimit,
    /// メモリの上限を超えた。
    MemoryLimit,
    /// プランとスキャンの結果が矛盾している。
    Plan,
}

/// スキャン層のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanError {
    /// エラーの種類。
    pub kind: ScanErrorKind,
    /// エラーの説明。
    pub message: String,
}

impl ScanError {
    /// エラーを作る。
    pub fn new(kind: ScanErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for ScanError {}

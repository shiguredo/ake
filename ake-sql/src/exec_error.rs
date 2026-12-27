//! 実行時のエラー。

use alloc::string::String;
use core::fmt;

/// 実行時のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecErrorKind {
    /// 型が合わない。
    Type,
    /// 整数のオーバーフロー。
    Overflow,
    /// ゼロによる除算。
    DivisionByZero,
    /// サブクエリの行数が想定と合わない。
    Cardinality,
    /// 入力が正しくない。
    InvalidInput,
    /// 未対応。
    Unsupported,
    /// プランまたはバッチの不整合。
    InvalidPlan,
}

/// 実行時のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecError {
    /// エラーの種類。
    pub kind: ExecErrorKind,
    /// エラーの説明。
    pub message: String,
}

impl ExecError {
    /// エラーを作る。
    pub fn new(kind: ExecErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for ExecError {}

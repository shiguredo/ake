//! SQL と JavaScript に埋め込まれた SQL の整形。

use alloc::string::String;
use core::fmt;

use crate::formatter;
use crate::javascript;
use crate::options::FormatOptions;

/// 整形のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatError {
    /// ソース上のバイト位置。
    pub offset: usize,
    /// エラーの説明。
    pub message: String,
}

impl fmt::Display for FormatError {
    /// エラーの説明を表示する。
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at byte {}", self.message, self.offset)
    }
}

impl core::error::Error for FormatError {}

/// SQL を整形する。
///
/// 文字列リテラルと引用符付き識別子の中身は変更しない。コメントは残し、行末の
/// 空白は取り除く。返す文字列の先頭と末尾には空白や改行を含めない。字句解析の
/// エラーがある場合は、その位置を含む [`FormatError`] を返す。
pub fn format_sql(sql: &str, options: &FormatOptions) -> Result<String, FormatError> {
    formatter::format_source(sql, options)
}

/// JavaScript または TypeScript のソースに埋め込まれた SQL を整形する。
///
/// テンプレートリテラルの中身が `SELECT` または `WITH` で始まり、`FROM` を含む
/// ものを SQL とみなす。英語の文章と取り違えないよう、`SELECT` と `FROM` の
/// 大文字小文字がそろっていない場合は、カンマや括弧、演算子などの SQL らしい
/// 記号を含むときだけ整形する。`${...}` の補間はそのまま残す。整形できない SQL や
/// JavaScript のエスケープを含むテンプレートは変更しない。
///
/// 単一引用符と二重引用符で囲んだ文字列リテラルの中の SQL は対象外である。
/// また、JSX と TSX のテキスト部分は解釈しない。
pub fn format_javascript(source: &str, options: &FormatOptions) -> Result<String, FormatError> {
    javascript::format_source(source, options)
}

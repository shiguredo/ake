//! フォーマッタの設定。

/// SQL を整形するときの設定。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatOptions {
    /// インデントに使う空白の数。
    pub indent_width: usize,
    /// 1 行の最大幅。0 の場合は幅で改行しない。
    pub max_width: usize,
}

impl Default for FormatOptions {
    /// インデント 2 空白、最大幅 100 文字を返す。
    fn default() -> Self {
        Self {
            indent_width: 2,
            max_width: 100,
        }
    }
}

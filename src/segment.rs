//! 確定済みのセグメントの情報を定義する。

use alloc::string::String;

/// 確定済みのセグメント (完全な Parquet ファイル) 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInfo {
    /// ストアのルートからの相対パス。区切り文字は `/` である。
    pub path: String,
    /// セグメントが属するテーブルの名前。
    pub table: String,
    /// セグメントを書き込んだセッションの名前。
    pub session: String,
    /// セッションの中でのセグメントの連番。
    ///
    /// 複数のセグメントをまとめたセグメントでは、まとめた範囲の最初の連番である。
    pub sequence: u64,
    /// まとめた範囲の最後の連番。
    ///
    /// 複数のセグメントをまとめたセグメントでなければ、`sequence` と同じである。
    pub last_sequence: u64,
    /// ファイルサイズ (バイト)。
    pub num_bytes: u64,
    /// 行数。
    ///
    /// 過去のセッションが書き込んだセグメントでは、ファイルを読まない限り分からないため
    /// `None` になる。
    pub num_rows: Option<u64>,
}

//! 確定済みのセグメントの情報を定義する。

use alloc::string::String;

/// 確定済みのセグメント (完全な Parquet ファイル) 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInfo {
    /// ストアのルートからの相対パス。区切り文字は `/` である。
    pub path: String,
    /// セグメントが属するテーブルの名前。
    pub table: String,
    /// パーティションの幅 (ミリ秒)。
    pub partition_ms: u64,
    /// パーティションの開始時刻 (エポックミリ秒)。
    pub partition_start_ms: u64,
    /// パーティションの中でのセグメントの連番。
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
    /// 起動前に書き込まれたセグメントでは、ファイルを読まない限り分からないため
    /// `None` になる。
    pub num_rows: Option<u64>,
}

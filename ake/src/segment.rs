//! 確定済みのセグメントの情報を定義する。

use alloc::string::String;

use crate::partition::PartitionKey;

/// 確定済みのセグメント (完全な Parquet ファイル) 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInfo {
    /// ストアのルートからの相対パス。区切り文字は `/` である。
    pub path: String,
    /// セグメントが属するテーブルの名前。
    pub table: String,
    /// セグメントが属するパーティションのキー。
    ///
    /// 時間 transform ではウィンドウの開始時刻、identity transform では Int64 か
    /// String のカラムの値である。複数フィールドの spec では、フィールドの並び順に
    /// コンポーネントを並べた複合キーになる。区別しないと、時間のパーティションと identity
    /// のパーティションを取り違えて、リテンションやコンパクションの対象を誤る。値 transform
    /// のソースが NULL の行は、そのフィールドを NULL のコンポーネントにする。
    ///
    /// パーティションの幅は spec の時間 transform から決まるため、この情報には持たない。
    pub partition: PartitionKey,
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

impl SegmentInfo {
    /// 時間 transform のウィンドウの開始時刻を返す。
    ///
    /// 複数フィールドの spec でも、時間 transform のフィールドがあれば値を返す。
    /// 時間 transform のフィールドが無いパーティションでは `None` を返す。
    pub fn partition_start_ms(&self) -> Option<u64> {
        self.partition.time_start_ms()
    }

    /// identity transform の Int64 のパーティションの値を返す。
    ///
    /// 時間 transform と String の identity transform のパーティションでは `None` を返す。
    pub fn partition_identity_value(&self) -> Option<i64> {
        self.partition.identity_value()
    }

    /// identity transform の String のパーティションの値を返す。
    ///
    /// 時間 transform と Int64 の identity transform のパーティションでは `None` を返す。
    pub fn partition_string_identity_value(&self) -> Option<&str> {
        self.partition.string_identity_value()
    }

    /// bucket transform のパーティションの値を返す。
    ///
    /// bucket transform ではないパーティションでは `None` を返す。
    pub fn partition_bucket_value(&self) -> Option<u32> {
        self.partition.bucket_value()
    }

    /// void transform のパーティションかどうかを返す。
    pub fn partition_is_void(&self) -> bool {
        self.partition.is_void()
    }

    /// 値 transform のソースが NULL である行のパーティションかどうかを返す。
    ///
    /// void transform のパーティションでは `false` を返す。
    pub fn partition_is_null(&self) -> bool {
        self.partition.is_null()
    }
}

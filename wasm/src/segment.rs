//! 確定済みのセグメントの一覧の読み出しを提供する。
//!
//! 一覧は添字で 1 つずつ読み出す。

use std::string::String;

use ake::segment::SegmentInfo;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::Engine;

#[wasm_bindgen]
impl Engine {
    /// 確定済みのセグメントの数を返す。
    #[wasm_bindgen(js_name = segmentCount)]
    pub fn segment_count(&self) -> usize {
        self.engine.segments().len()
    }

    /// 確定済みのセグメントのパスを返す。添字が範囲外の場合は空文字列を返す。
    #[wasm_bindgen(js_name = segmentPath)]
    pub fn segment_path(&self, index: usize) -> String {
        self.segment(index)
            .map_or_else(String::new, |segment| segment.path.clone())
    }

    /// 確定済みのセグメントが属するテーブルの名前を返す。
    /// 添字が範囲外の場合は空文字列を返す。
    #[wasm_bindgen(js_name = segmentTable)]
    pub fn segment_table(&self, index: usize) -> String {
        self.segment(index)
            .map_or_else(String::new, |segment| segment.table.clone())
    }

    /// 確定済みのセグメントのパーティションの幅 (ミリ秒) を返す。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentPartitionMs)]
    pub fn segment_partition_ms(&self, index: usize) -> f64 {
        self.segment(index)
            .map_or(0.0, |segment| segment.partition_ms as f64)
    }

    /// 確定済みのセグメントのパーティションの開始時刻 (エポックミリ秒) を返す。
    ///
    /// 時間 transform ではないパーティションでは開始時刻がないため 0 を返す。値 transform の
    /// 値は [`Engine::segment_partition_identity_value`] などの専用の関数で読む。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentPartitionStartMs)]
    pub fn segment_partition_start_ms(&self, index: usize) -> f64 {
        self.segment(index)
            .and_then(|segment| segment.partition_start_ms())
            .map_or(0.0, |partition_start_ms| partition_start_ms as f64)
    }

    /// 確定済みのセグメントが属する partition spec の ID を返す。
    ///
    /// パスに `v<specId>_` の接頭辞が付く spec では 1 以上になる。spec 0 のセグメントは 0 を
    /// 返す。添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentPartitionSpecId)]
    pub fn segment_partition_spec_id(&self, index: usize) -> u32 {
        self.segment(index)
            .map_or(0, |segment| segment.partition.spec_id())
    }

    /// 確定済みのセグメントが、単一フィールドの時間 transform のパーティションに属するかを
    /// 返す。
    ///
    /// 複数フィールドのパーティションは、時間 transform を含んでいても `false` を返す。
    /// リテンションは単一の時間フィールドのパーティションにだけ適用するためである。
    /// 添字が範囲外の場合は `false` を返す。
    #[wasm_bindgen(js_name = segmentPartitionIsTime)]
    pub fn segment_partition_is_time(&self, index: usize) -> bool {
        self.segment(index)
            .is_some_and(|segment| segment.partition.time_window().is_some())
    }

    /// 確定済みのセグメントの、Int64 の identity transform のパーティションの値を返す。
    ///
    /// 時間 transform と String の identity transform のパーティション、および添字が
    /// 範囲外の場合は `undefined` を返す。
    #[wasm_bindgen(js_name = segmentPartitionIdentityValue)]
    pub fn segment_partition_identity_value(&self, index: usize) -> Option<i64> {
        self.segment(index)
            .and_then(|segment| segment.partition_identity_value())
    }

    /// 確定済みのセグメントの、String の identity transform のパーティションの値を返す。
    ///
    /// String の identity transform ではないパーティション、および添字が範囲外の場合は
    /// `undefined` を返す。
    #[wasm_bindgen(js_name = segmentPartitionStringIdentityValue)]
    pub fn segment_partition_string_identity_value(&self, index: usize) -> Option<String> {
        self.segment(index)
            .and_then(|segment| segment.partition_string_identity_value())
            .map(String::from)
    }

    /// 確定済みのセグメントの bucket transform のパーティションの値を返す。
    ///
    /// bucket transform ではないパーティション、および添字が範囲外の場合は `undefined` を
    /// 返す。
    #[wasm_bindgen(js_name = segmentPartitionBucketValue)]
    pub fn segment_partition_bucket_value(&self, index: usize) -> Option<u32> {
        self.segment(index)
            .and_then(|segment| segment.partition_bucket_value())
    }

    /// 確定済みのセグメントの truncate transform のパーティションの値を返す。
    ///
    /// truncate transform ではないパーティション、および添字が範囲外の場合は `undefined` を
    /// 返す。
    #[wasm_bindgen(js_name = segmentPartitionTruncatedValue)]
    pub fn segment_partition_truncated_value(&self, index: usize) -> Option<i64> {
        self.segment(index)
            .and_then(|segment| segment.partition_truncated_value())
    }

    /// 確定済みのセグメントが void transform のパーティションに属するかを返す。
    ///
    /// void transform ではないパーティション、および添字が範囲外の場合は `undefined` を
    /// 返す。
    #[wasm_bindgen(js_name = segmentPartitionIsVoid)]
    pub fn segment_partition_is_void(&self, index: usize) -> Option<bool> {
        self.segment(index)
            .filter(|segment| segment.partition_is_void())
            .map(|_| true)
    }

    /// 確定済みのセグメントが、値 transform のソースが NULL である行のパーティションに
    /// 属するかを返す。
    ///
    /// NULL のパーティションではないパーティション、および添字が範囲外の場合は
    /// `undefined` を返す。void transform のパーティションは NULL ではない。
    #[wasm_bindgen(js_name = segmentPartitionIsNull)]
    pub fn segment_partition_is_null(&self, index: usize) -> Option<bool> {
        self.segment(index)
            .filter(|segment| segment.partition_is_null())
            .map(|_| true)
    }

    /// 確定済みのセグメントの、パーティションの中での連番を返す。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentSequence)]
    pub fn segment_sequence(&self, index: usize) -> u64 {
        self.segment(index).map_or(0, |segment| segment.sequence)
    }

    /// 確定済みのセグメントの、まとめた範囲の最後の連番を返す。
    /// 複数のセグメントをまとめたセグメントでなければ、連番と同じ値を返す。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentLastSequence)]
    pub fn segment_last_sequence(&self, index: usize) -> u64 {
        self.segment(index)
            .map_or(0, |segment| segment.last_sequence)
    }

    /// 確定済みのセグメントのファイルサイズ (バイト) を返す。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = segmentBytes)]
    pub fn segment_bytes(&self, index: usize) -> u64 {
        self.segment(index).map_or(0, |segment| segment.num_bytes)
    }

    /// 確定済みのセグメントの行数を返す。
    ///
    /// 行数が分からない (過去に書き込まれた) セグメント、および添字が範囲外の
    /// 場合は `undefined` を返す。
    #[wasm_bindgen(js_name = segmentRows)]
    pub fn segment_rows(&self, index: usize) -> Option<u64> {
        self.segment(index).and_then(|segment| segment.num_rows)
    }
}

impl Engine {
    /// 一覧から指定した添字のセグメントを返す。
    fn segment(&self, index: usize) -> Option<&SegmentInfo> {
        self.engine.segments().get(index)
    }
}

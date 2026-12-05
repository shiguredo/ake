//! エンジンを表すクラスと、その生成・時刻や I/O 結果の通知・コミットを提供する。

use std::collections::BTreeMap;
use std::string::{String, ToString};
use std::vec::Vec;

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::event::{Event, FileEntry};
use ake::id::OperationId;
use ake::json::{JsonColumn, JsonMapping};
use ake::notification::Notification;
use ake::parquet::column::Column;
use ake::parquet::compression::Compression;
use ake::parquet::schema::Field;
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::kind::CompressionCodec;

/// エンジンと、JavaScript とのやり取りに使う作業領域をまとめたもの。
///
/// JavaScript 側にはクラスとして公開される。使い終えたら `free()` で破棄する。
#[wasm_bindgen]
pub struct Engine {
    pub(crate) engine: ake::engine::Engine,
    /// 直近に取り出した I/O 操作。次に取り出すまで保持する。
    pub(crate) action: Option<Action>,
    /// 直近に取り出した通知。次に取り出すまで保持する。
    pub(crate) notification: Option<Notification>,
    /// 組み立て中のスキーマ。
    pub(crate) fields: Vec<Field>,
    /// 組み立て中のバッチ。
    pub(crate) columns: Vec<Column>,
    /// 組み立て中のファイル列挙の結果。
    pub(crate) entries: Vec<FileEntry>,
    /// 組み立て中の、JSON のキーから型付きのカラムへの対応。
    pub(crate) json_columns: Vec<JsonColumn>,
    /// JSON のテキストを行として取り込むテーブルの、行にする方法。キーはテーブルの ID である。
    pub(crate) json_tables: BTreeMap<u32, JsonMapping>,
    /// 直近の JSON の追加で行にできなかったテキストの、渡した並びの中での位置と理由。
    pub(crate) json_rejected: Vec<(usize, String)>,
}

/// エラーを JavaScript の `Error` にする。メッセージはエラーの文字列表現である。
pub(crate) fn js_error(error: impl core::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

/// ミリ秒を表す数値を u64 へ変換する。
///
/// 有限でない値、負の値、u64 で表現できない値は拒否する。小数は切り捨てる
/// (`performance.now()` は小数を返すため)。
fn to_milliseconds(value: f64, name: &str) -> Result<u64, JsError> {
    if !value.is_finite() || value < 0.0 || value >= u64::MAX as f64 {
        return Err(JsError::new(&format!(
            "invalid {name}: expected a finite non-negative number, actual={value}"
        )));
    }
    Ok(value as u64)
}

/// JavaScript から受け取った保持期間を [`Retention`] にする。
///
/// `None` と 0 は「ドロップしない」を意味する。有限でない値、負の値、小数、
/// u64 で表現できない値は拒否する。ストア全体とテーブルごとで同じ規則を使う。
pub(crate) fn retention_from_milliseconds(
    value: Option<f64>,
) -> Result<Option<Retention>, JsError> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value == 0.0 {
        return Ok(None);
    }
    if !value.is_finite() || value < 0.0 || value.fract() != 0.0 || value >= u64::MAX as f64 {
        return Err(JsError::new(&format!(
            "invalid retentionMaxAgeMs: expected a finite non-negative integer, actual={value}"
        )));
    }
    Ok(Some(Retention {
        max_age_ms: value as u64,
    }))
}

#[wasm_bindgen]
impl Engine {
    /// エンジンを作る。
    ///
    /// 数値の設定は JavaScript の number (f64) で受け取る。サイズと個数の設定は、範囲外の
    /// 値を表現できる範囲へ丸める (負の値と NaN は 0 になる)。時刻とリテンションの設定は、
    /// 有限で負でない値だけを受け付ける。
    ///
    /// - `row_group_target_bytes`: ローグループを出力する目安のサイズ (バイト)
    /// - `row_group_interval_ms`: ローグループを出力する間隔 (ミリ秒)
    /// - `segment_max_bytes`: セグメントの最大サイズ (バイト)
    /// - `segment_interval_ms`: セグメントをローテーションする間隔 (ミリ秒)
    /// - `max_pending_io_bytes`: 完了していない書き込みのバイト数の上限
    /// - `compaction_min_segments`: コンパクションを自動で始める、まとめられるセグメントの数。
    ///   0 の場合は自動では始めない
    /// - `compression`: ページの圧縮方式
    /// - `statistics`: ローグループ単位のカラム統計情報を生成するかどうか
    /// - `partition_ms`: パーティションの幅 (ミリ秒)。0 はエラーになる
    /// - `initial_wall_ms`: 起動時の実時刻 (エポックミリ秒)
    /// - `retention_max_age_ms`: ストア全体の保持期間 (ミリ秒)。0 の場合はドロップしない。
    ///   負の値、NaN、無限、小数はエラーになる
    /// - `max_wall_jump_ms`: 実時刻の前方ジャンプとして許容する最大のずれ (ミリ秒)
    ///
    #[wasm_bindgen(constructor)]
    #[expect(
        clippy::too_many_arguments,
        reason = "JavaScript から設定を 1 回の呼び出しで受け取るため"
    )]
    pub fn new(
        row_group_target_bytes: f64,
        row_group_interval_ms: f64,
        segment_max_bytes: f64,
        segment_interval_ms: f64,
        max_pending_io_bytes: f64,
        compaction_min_segments: f64,
        compression: CompressionCodec,
        statistics: bool,
        partition_ms: f64,
        initial_wall_ms: f64,
        retention_max_age_ms: f64,
        max_wall_jump_ms: f64,
    ) -> Result<Engine, JsError> {
        let mut config = EngineConfig::new();
        // 浮動小数点数から整数への変換は、範囲外の値を表現できる範囲へ丸める
        config.row_group_target_bytes = row_group_target_bytes as usize;
        config.row_group_interval_ms = row_group_interval_ms as u64;
        config.segment_max_bytes = segment_max_bytes as u64;
        config.segment_interval_ms = segment_interval_ms as u64;
        config.max_pending_io_bytes = max_pending_io_bytes as u64;
        config.compaction_min_segments = compaction_min_segments as usize;
        config.partition_ms = to_milliseconds(partition_ms, "partitionMs")?;
        config.initial_wall_ms = to_milliseconds(initial_wall_ms, "initialWallMs")?;
        config.max_wall_jump_ms = to_milliseconds(max_wall_jump_ms, "maxWallJumpMs")?;
        config.retention = retention_from_milliseconds(Some(retention_max_age_ms))?;
        config.encoder.compression = match compression {
            CompressionCodec::Uncompressed => Compression::Uncompressed,
            CompressionCodec::Zstd => Compression::Zstd,
        };
        config.encoder.statistics = statistics;

        let engine = ake::engine::Engine::new(config).map_err(js_error)?;
        Ok(Self {
            engine,
            action: None,
            notification: None,
            fields: Vec::new(),
            columns: Vec::new(),
            entries: Vec::new(),
            json_columns: Vec::new(),
            json_tables: BTreeMap::new(),
            json_rejected: Vec::new(),
        })
    }

    /// 時刻が進んだことを通知する。
    ///
    /// `monotonic_ms` は単調に増加する時刻、`wall_ms` は実時刻 (エポックミリ秒) である。
    /// 実時刻の前方ジャンプは、エンジンが `monotonic_ms` の進みを超えない範囲に制限する。
    ///
    /// 有限でない値、負の値、u64 で表現できない値は拒否する。小数は切り捨てる。
    pub fn tick(&mut self, monotonic_ms: f64, wall_ms: f64) -> Result<(), JsError> {
        let monotonic_ms = to_milliseconds(monotonic_ms, "monotonicMs")?;
        let wall_ms = to_milliseconds(wall_ms, "wallMs")?;
        self.engine
            .handle_event(Event::TickWall {
                monotonic_ms,
                wall_ms,
            })
            .map_err(js_error)?;
        Ok(())
    }

    /// I/O 操作の成功を通知する。
    ///
    /// ファイルの列挙の成功には [`Engine::listed`] を使うこと。
    #[wasm_bindgen(js_name = ioCompleted)]
    pub fn io_completed(&mut self, operation: u64) -> Result<(), JsError> {
        self.engine
            .handle_event(Event::IoCompleted {
                operation: OperationId::new(operation),
            })
            .map_err(js_error)
    }

    /// I/O 操作の失敗を通知する。
    #[wasm_bindgen(js_name = ioFailed)]
    pub fn io_failed(&mut self, operation: u64) -> Result<(), JsError> {
        self.engine
            .handle_event(Event::IoFailed {
                operation: OperationId::new(operation),
            })
            .map_err(js_error)
    }

    /// ファイルの読み込みの成功を、読んだ内容とともに通知する。
    #[wasm_bindgen(js_name = readCompleted)]
    pub fn read_completed(&mut self, operation: u64, bytes: Vec<u8>) -> Result<(), JsError> {
        self.engine
            .handle_event(Event::ReadCompleted {
                operation: OperationId::new(operation),
                bytes,
            })
            .map_err(js_error)
    }

    /// 組み立て中のファイル列挙の結果を空にする。
    #[wasm_bindgen(js_name = listClear)]
    pub fn list_clear(&mut self) {
        self.entries.clear();
    }

    /// 組み立て中のファイル列挙の結果にファイルを 1 つ追加する。
    ///
    /// - `path`: ストアのルートからの相対パス (区切り文字は `/`)
    /// - `size`: ファイルサイズ (バイト)
    #[wasm_bindgen(js_name = listAdd)]
    pub fn list_add(&mut self, path: String, size: f64) {
        self.entries.push(FileEntry {
            path,
            size: size as u64,
        });
    }

    /// ファイルの列挙の成功を、組み立てた結果とともに通知する。
    ///
    /// 成功しても失敗しても、組み立て中の結果は空になる。
    pub fn listed(&mut self, operation: u64) -> Result<(), JsError> {
        let entries = core::mem::take(&mut self.entries);
        self.engine
            .handle_event(Event::Listed {
                operation: OperationId::new(operation),
                entries,
            })
            .map_err(js_error)
    }

    /// コミットを依頼し、その ID を返す。
    ///
    /// 完了または失敗は通知で知らされる。
    pub fn commit(&mut self) -> Result<u64, JsError> {
        self.engine
            .commit()
            .map(|commit| commit.get())
            .map_err(js_error)
    }

    /// 小さなセグメントをまとめて書き直すコンパクションを、1 つ始める。
    ///
    /// 始めた場合は `true` を返す。まとめられるセグメントがない場合と、既にコンパクションが
    /// 進行中の場合は `false` を返す。完了または中止は通知で知らされる。
    pub fn compact(&mut self) -> Result<bool, JsError> {
        self.engine.compact().map_err(js_error)
    }

    /// コンパクションが進行中かどうかを返す。
    #[wasm_bindgen(js_name = isCompacting)]
    pub fn is_compacting(&self) -> bool {
        self.engine.is_compacting()
    }

    /// 完了していない書き込みの合計バイト数を返す。
    #[wasm_bindgen(js_name = pendingIoBytes)]
    pub fn pending_io_bytes(&self) -> f64 {
        // JavaScript の number で返す。2^53 バイト未満の値は正確に表せる
        self.engine.pending_io_bytes() as f64
    }
}

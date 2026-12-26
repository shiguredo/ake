//! エンジンを表すクラスと、その生成・時刻や I/O 結果の通知・コミットを提供する。

use std::collections::{BTreeMap, BTreeSet};
use std::string::{String, ToString};
use std::vec::Vec;

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::event::{Event, FileEntry};
use ake::id::{OperationId, TableId};
use ake::json::{JsonColumn, JsonMapping};
use ake::notification::Notification;
use ake::parquet::column::{Column, DefaultValue};
use ake::parquet::compression::Compression;
use ake::parquet::schema::Field;
use nojson::{RawJson, RawJsonValue};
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
    /// 組み立て中の、追加したカラムの既定値。
    pub(crate) defaults: BTreeMap<String, DefaultValue>,
    /// 組み立て中のバッチ。
    pub(crate) columns: Vec<Column>,
    /// 組み立て中のファイル列挙の結果。
    pub(crate) entries: Vec<FileEntry>,
    /// 組み立て中の、JSON のキーから型付きのカラムへの対応。
    pub(crate) json_columns: Vec<JsonColumn>,
    /// 組み立て中の、VARIANT のカラムで Shredding する JSON のキー。
    pub(crate) json_shredding: Vec<String>,
    /// JSON のテキストを行として取り込むテーブルの、行にする方法。キーはテーブルの ID である。
    pub(crate) json_tables: BTreeMap<u32, JsonMapping>,
    /// 直近の JSON の追加で行にできなかったテキストの、渡した並びの中での位置と理由。
    pub(crate) json_rejected: Vec<(usize, String)>,
}

/// エラーを JavaScript の `Error` にする。メッセージはエラーの文字列表現である。
/// 入力パスごとの、先頭行 ID とデータ sequence number を JSON から読む。
///
/// 64 bit の値は JavaScript の number を経由させないよう、文字列で受け取る。
fn parse_lineage(text: &str) -> Result<BTreeMap<String, (i64, i64)>, JsError> {
    let json = RawJson::parse(text).map_err(|error| JsError::new(&error.to_string()))?;
    let mut lineage = BTreeMap::new();
    for (key, value) in json
        .value()
        .to_object()
        .map_err(|error| JsError::new(&error.to_string()))?
    {
        let path: String = key
            .try_into()
            .map_err(|error: nojson::JsonParseError| JsError::new(&error.to_string()))?;
        let values: Vec<RawJsonValue<'_, '_>> = value
            .try_into()
            .map_err(|error: nojson::JsonParseError| JsError::new(&error.to_string()))?;
        if values.len() != 2 {
            return Err(JsError::new("lineage value must have two entries"));
        }
        let first_row_id: String = values[0]
            .try_into()
            .map_err(|error: nojson::JsonParseError| JsError::new(&error.to_string()))?;
        let data_sequence_number: String = values[1]
            .try_into()
            .map_err(|error: nojson::JsonParseError| JsError::new(&error.to_string()))?;
        let first_row_id = first_row_id
            .parse::<i64>()
            .map_err(|_| JsError::new("invalid lineage first row id"))?;
        let data_sequence_number = data_sequence_number
            .parse::<i64>()
            .map_err(|_| JsError::new("invalid lineage data sequence number"))?;
        lineage.insert(path, (first_row_id, data_sequence_number));
    }
    Ok(lineage)
}

pub(crate) fn js_error(error: impl core::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

/// ミリ秒を表す数値を u64 へ変換する。
///
/// JavaScript の安全な整数の範囲である 0 以上 2^53 - 1 以下の有限値だけを受け付ける。
/// 単調時計は小数を返すため、小数は切り捨てる。
pub(crate) fn to_milliseconds(value: f64, name: &str) -> Result<u64, JsError> {
    if !value.is_finite() || !(0.0..=9_007_199_254_740_991.0).contains(&value) {
        return Err(JsError::new(&format!(
            "invalid {name}: expected a non-negative number within the safe integer range, actual={value}"
        )));
    }
    Ok(value as u64)
}

/// 幅や保持期間は丸めず、正の整数だけを受け付ける。
fn positive_milliseconds(value: f64, name: &str) -> Result<u64, JsError> {
    if value < 1.0 || value.fract() != 0.0 {
        return Err(JsError::new(&format!(
            "invalid {name}: expected a positive safe integer, actual={value}"
        )));
    }
    to_milliseconds(value, name)
}

#[wasm_bindgen]
impl Engine {
    /// エンジンを作る。
    ///
    /// 数値の設定は JavaScript の number (f64) で受け取る。サイズと個数の設定は、範囲外の
    /// 値を表現できる範囲へ丸める。負の値と NaN は 0 になる。実時刻と単調時計の値は
    /// 0 以上 2^53 - 1 以下とする。保持期間には、この範囲内の正の整数を使う。パーティション
    /// の幅はテーブルの partition spec の時間 transform から決まるため、ここでは指定しない。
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
    /// - `initial_wall_ms`: 起動時の実時刻。単位はエポックミリ秒
    /// - `initial_monotonic_ms`: 実時刻と同じ時点の単調時刻。単位はミリ秒
    /// - `retention_table_names` / `retention_table_ages`: テーブル名と保持期間の対応
    /// - `retention_max_age_ms`: ストア全体の既定の保持期間。省略すると既定値なし
    /// - `keep_superseded_segments`: 起動時の復旧で、置き換え済みのセグメントを削除せずに
    ///   一覧へ残すかどうか。Iceberg のカタログが過去のスナップショットのファイルを参照する
    ///   場合は真にする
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
        initial_wall_ms: f64,
        initial_monotonic_ms: f64,
        retention_table_names: Vec<String>,
        retention_table_ages: Vec<f64>,
        retention_max_age_ms: Option<f64>,
        keep_superseded_segments: bool,
    ) -> Result<Engine, JsError> {
        let mut config = EngineConfig::new();
        // 浮動小数点数から整数への変換は、範囲外の値を表現できる範囲へ丸める
        config.row_group_target_bytes = row_group_target_bytes as usize;
        config.row_group_interval_ms = row_group_interval_ms as u64;
        config.segment_max_bytes = segment_max_bytes as u64;
        config.segment_interval_ms = segment_interval_ms as u64;
        config.max_pending_io_bytes = max_pending_io_bytes as u64;
        config.compaction_min_segments = compaction_min_segments as usize;
        config.initial_wall_ms = to_milliseconds(initial_wall_ms, "initialClock.wallMs")?;
        config.initial_monotonic_ms =
            to_milliseconds(initial_monotonic_ms, "initialClock.monotonicMs")?;
        if retention_table_names.len() != retention_table_ages.len() {
            return Err(JsError::new(
                "table names and retention ages must have the same length",
            ));
        }
        let mut table_max_age_ms = BTreeMap::new();
        for (table, age) in retention_table_names.into_iter().zip(retention_table_ages) {
            let age = positive_milliseconds(age, "table retention max age")?;
            if table_max_age_ms.insert(table, age).is_some() {
                return Err(JsError::new("duplicate table retention"));
            }
        }
        config.retention = Retention {
            max_age_ms: retention_max_age_ms
                .map(|value| positive_milliseconds(value, "retention.maxAgeMs"))
                .transpose()?,
            table_max_age_ms,
        };
        config.encoder.compression = match compression {
            CompressionCodec::Uncompressed => Compression::Uncompressed,
            CompressionCodec::Zstd => Compression::Zstd,
        };
        config.encoder.statistics = statistics;

        let engine = if keep_superseded_segments {
            ake::engine::Engine::new_keeping_superseded_segments(config).map_err(js_error)?
        } else {
            ake::engine::Engine::new(config).map_err(js_error)?
        };
        Ok(Self {
            engine,
            action: None,
            notification: None,
            fields: Vec::new(),
            defaults: BTreeMap::new(),
            columns: Vec::new(),
            entries: Vec::new(),
            json_columns: Vec::new(),
            json_shredding: Vec::new(),
            json_tables: BTreeMap::new(),
            json_rejected: Vec::new(),
        })
    }

    /// 時刻が進んだことを通知する。
    ///
    /// `monotonic_ms` は、起動時と同じ時計で取得した単調時刻である。小数は切り捨てる。
    pub fn tick(&mut self, monotonic_ms: f64) -> Result<(), JsError> {
        let now_ms = to_milliseconds(monotonic_ms, "monotonicMs")?;
        self.engine
            .handle_event(Event::Tick { now_ms })
            .map_err(js_error)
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
    pub fn list_add(&mut self, path: String, size: f64) -> Result<(), JsError> {
        self.entries.push(FileEntry {
            path,
            size: to_milliseconds(size, "file size")?,
        });
        Ok(())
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

    /// 入力を残したまま、小さなセグメントをまとめて書き直す
    ///
    /// Iceberg のカタログを新しいスナップショットへ切り替えるまで、元のデータファイルを
    /// 読める状態に保つために使う。
    ///
    /// `tables` を指定した場合は、そのテーブルのセグメントだけを対象にする。カタログを
    /// 更新できるのは登録しているテーブルだけであるため、ほかのテーブルを書き換えない。
    pub fn rewrite(
        &mut self,
        tables: Option<Vec<String>>,
        lineage: Option<String>,
        min_segments: Option<u32>,
    ) -> Result<bool, JsError> {
        let lineage = lineage.as_deref().map(parse_lineage).transpose()?;
        let result = match (tables, lineage) {
            (Some(tables), Some(lineage)) => {
                let tables: BTreeSet<String> = tables.into_iter().collect();
                match min_segments {
                    Some(min_segments) => self.engine.rewrite_tables_with_lineage_and_min_segments(
                        &tables,
                        &lineage,
                        min_segments as usize,
                    ),
                    None => self.engine.rewrite_tables_with_lineage(&tables, &lineage),
                }
            }
            (Some(tables), None) => {
                if min_segments.is_some() {
                    return Err(JsError::new("minSegments requires lineage"));
                }
                let tables: BTreeSet<String> = tables.into_iter().collect();
                self.engine.rewrite_tables(&tables)
            }
            (None, Some(_lineage)) => {
                // テーブルを限定せずに来歴を使うことはない
                return Err(JsError::new("lineage requires an explicit table list"));
            }
            (None, None) => {
                if min_segments.is_some() {
                    return Err(JsError::new(
                        "minSegments requires explicit tables and lineage",
                    ));
                }
                self.engine.rewrite()
            }
        };
        result.map_err(js_error)
    }

    /// 指定したセグメントを、組み立て中のスキーマで書き直す
    ///
    /// 全カラムに field ID があり、スキーマは末尾へのカラム追加でなければならない。
    /// 追加したカラムは NULL で埋める。
    /// 元のセグメントは、カタログが新しいスナップショットを公開するまで一覧に残す。
    ///
    /// `lineage` を省略した場合は行リネージを引き継がず、出力には行リネージのカラムを
    /// 書かない。まだカタログへ公開していないセグメントを書き直すときに使う。
    #[wasm_bindgen(js_name = rewriteSegments)]
    pub fn rewrite_segments(
        &mut self,
        table: u32,
        paths: Vec<String>,
        lineage: Option<String>,
    ) -> Result<bool, JsError> {
        let fields = core::mem::take(&mut self.fields);
        let defaults = core::mem::take(&mut self.defaults);
        let schema = ake::parquet::schema::Schema::new(fields).map_err(js_error)?;
        crate::table::require_field_ids(&schema).map_err(js_error)?;
        let lineage = lineage.as_deref().map(parse_lineage).transpose()?;
        self.engine
            .rewrite_segments_with_schema(TableId::new(table), &paths, schema, lineage, defaults)
            .map_err(js_error)
    }

    /// 指定したパスを確定済みの一覧から外す。ファイルは削除しない
    ///
    /// I/O は行わず、ファイルの削除は呼び出し側の GC に任せる。
    #[wasm_bindgen(js_name = removeSealed)]
    pub fn remove_sealed(&mut self, paths: Vec<String>) -> Result<usize, JsError> {
        self.engine.remove_sealed(&paths).map_err(js_error)
    }

    /// rewrite が残した元のセグメントを、一覧から外して削除を依頼する
    ///
    /// I/O は行わず、削除の Action を出力する。
    pub fn finalize(&mut self, paths: Vec<String>) -> Result<usize, JsError> {
        self.engine.finalize(&paths).map_err(js_error)
    }

    /// 起動した実時刻の上で期限切れに見えるパーティションの数を返す。
    ///
    /// パーティションの終了時刻はテーブルの partition spec から決まるため、テーブルを登録した
    /// 分だけを数える。
    #[wasm_bindgen(js_name = startupExpiryCandidatePartitions)]
    pub fn startup_expiry_candidate_partitions(&self) -> usize {
        self.engine.startup_expiry_candidates().partitions
    }

    /// 起動した実時刻の上で期限切れに見えるパーティションの、セグメントの数を返す。
    #[wasm_bindgen(js_name = startupExpiryCandidateSegments)]
    pub fn startup_expiry_candidate_segments(&self) -> usize {
        self.engine.startup_expiry_candidates().segments
    }

    /// 起動した実時刻の上で期限切れに見えるパーティションの、セグメントの合計バイト数を返す。
    #[wasm_bindgen(js_name = startupExpiryCandidateBytes)]
    pub fn startup_expiry_candidate_bytes(&self) -> u64 {
        self.engine.startup_expiry_candidates().bytes
    }

    /// 完了していない書き込みの合計バイト数を返す。
    #[wasm_bindgen(js_name = pendingIoBytes)]
    pub fn pending_io_bytes(&self) -> f64 {
        // JavaScript の number で返す。2^53 バイト未満の値は正確に表せる
        self.engine.pending_io_bytes() as f64
    }
}

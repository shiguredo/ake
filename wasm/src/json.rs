//! JSON のテキストを行として取り込むテーブルの作成と、行の追加を提供する。
//!
//! JSON のキーから型付きのカラムへの対応は、スキーマと同じように、エンジンのオブジェクトが
//! 持つ作業領域に 1 つずつ追加して組み立てる。

use std::string::{String, ToString};

use ake::error::Error;
use ake::iceberg::schema::PartitionTransform;
use ake::id::TableId;
use ake::json::{JsonColumn, JsonMapping, JsonType, TimestampFormat};
use ake::parquet::schema::{Field, Schema};
use ake::partition::{PartitionSpec, PartitionSpecs};
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::{Engine, js_error, to_milliseconds};
use crate::kind::{AppendOutcome, JsonColumnType};
use crate::table::{for_each_value, parse_partition_spec};

#[wasm_bindgen]
impl Engine {
    /// 組み立て中の、JSON のキーから型付きのカラムへの対応を空にする。
    ///
    /// Shredding するキーの指定も空にする。
    #[wasm_bindgen(js_name = jsonMappingClear)]
    pub fn json_mapping_clear(&mut self) {
        self.json_columns.clear();
        self.json_shredding.clear();
    }

    /// 組み立て中の対応に、VARIANT のカラムで Shredding するキーを 1 つ追加する。
    ///
    /// `key` は [`Engine::json_mapping_add`] で追加した型付きのカラムのキーでなければ
    /// ならない。指定したキーの値は、VARIANT のカラムの `typed_value` としても書き、
    /// 列指向の表現とカラム統計で読めるようにする。
    #[wasm_bindgen(js_name = jsonShreddingAdd)]
    pub fn json_shredding_add(&mut self, key: String) {
        self.json_shredding.push(key);
    }

    /// 組み立て中の対応に、型付きのカラムを 1 つ追加する。
    ///
    /// - `name`: 写す先のカラム名
    /// - `key`: 値を探す、最上位のオブジェクトのキー
    /// - `column_type`: データ型
    /// - `nullable`: NULL を許容するかどうか
    #[wasm_bindgen(js_name = jsonMappingAdd)]
    pub fn json_mapping_add(
        &mut self,
        name: String,
        key: String,
        column_type: JsonColumnType,
        nullable: bool,
    ) {
        let json_type = match column_type {
            JsonColumnType::Boolean => JsonType::Boolean,
            JsonColumnType::Int64 => JsonType::Int64,
            JsonColumnType::Float64 => JsonType::Float64,
            JsonColumnType::String => JsonType::String,
            JsonColumnType::TimestampRfc3339 => JsonType::Timestamp(TimestampFormat::Rfc3339),
            JsonColumnType::TimestampUnixSeconds => {
                JsonType::Timestamp(TimestampFormat::UnixSeconds)
            }
            JsonColumnType::TimestampUnixMillis => JsonType::Timestamp(TimestampFormat::UnixMillis),
        };
        self.json_columns.push(if nullable {
            JsonColumn::nullable(name, key, json_type)
        } else {
            JsonColumn::new(name, key, json_type)
        });
    }

    /// 組み立てた対応で、JSON のテキストを行として取り込むテーブルを作り、その ID を返す。
    ///
    /// テーブルのカラムは、型付きのカラムが追加した順に並び、最後に VARIANT のカラムが並ぶ。
    /// VARIANT のカラムの名前は `payload` で指定する。
    ///
    /// `field_ids` には型付きのカラムの Iceberg の field ID を追加順に並べ、最後に `payload` の
    /// ID を 1 つ加える。パーティション用カラム `_ake_partition_start` の ID は配列に含めず、
    /// `partition_column_id` で指定する。`field_ids` を省略すると型付きのカラムと `payload` に、
    /// `partition_column_id` を省略するとパーティション用カラムに [`Engine::create_table`] と同じ
    /// 規則で ID を割り当てる。
    ///
    /// `partition` は `{"transform": "hour"}` の形の JSON であり、省略した場合は受け付けた
    /// 時刻の 1 時間ごとのパーティションになる。VARIANT の `payload` は、値 transform のソースに
    /// 指定できない。
    ///
    /// `field_ids` の長さが列数と一致しない場合、`partition_column_id` を含む ID が 1 以上
    /// [`ake::iceberg::schema::MAX_FIELD_ID`] 以下でない場合、重複する場合、または採番できる
    /// ID がない場合は [`JsError`] を返す。対応やパーティションが不正な場合、テーブルの
    /// 登録に失敗した場合も [`JsError`] を返す。
    ///
    /// 成功しても失敗しても、組み立て中の対応は空になる。
    #[wasm_bindgen(js_name = createJsonTable)]
    pub fn create_json_table(
        &mut self,
        name: &str,
        payload: String,
        partition: Option<String>,
        field_ids: Option<Vec<i32>>,
        partition_column_id: Option<i32>,
    ) -> Result<u32, JsError> {
        let columns = core::mem::take(&mut self.json_columns);
        let shredded = core::mem::take(&mut self.json_shredding);
        let mapping = JsonMapping::with_shredding(columns, payload, shredded).map_err(js_error)?;
        let fields: Vec<Field> = if let Some(field_ids) = field_ids {
            if field_ids.len() != mapping.schema().fields().len() {
                return Err(JsError::new(&format!(
                    "json field ids length mismatch: expected={}, actual={}",
                    mapping.schema().fields().len(),
                    field_ids.len()
                )));
            }
            mapping
                .schema()
                .fields()
                .iter()
                .zip(field_ids)
                .map(|(field, id)| field.clone().with_field_id(id))
                .collect()
        } else {
            mapping.schema().fields().to_vec()
        };
        let schema = Schema::new(fields).map_err(js_error)?;
        let partition = match partition {
            Some(text) => parse_partition_spec(schema.fields(), &text).map_err(js_error)?,
            None => PartitionSpec::time(PartitionTransform::Hour),
        };
        let table = self
            .engine
            .create_table_with_partitions_and_ids(
                name,
                schema,
                PartitionSpecs::single(partition),
                partition_column_id,
            )
            .map_err(js_error)?;
        self.json_tables.insert(table.get(), mapping);
        Ok(table.get())
    }

    /// JSON のテキストを 1 件 1 行として、テーブルに追加する。
    ///
    /// - `table`: [`Engine::create_json_table`] で作ったテーブルの ID
    /// - `data`: すべてのテキストを順に連結した UTF-8 のバイト列
    /// - `lengths`: テキストごとの長さ (バイト) の並び
    /// - `monotonic_ms`: 起動時と同じ時計で取得した単調時刻
    ///
    /// 行にできなかったテキストは取り込まず、残りのテキストだけを追加する。
    /// 取り込まなかったテキストは、[`Engine::json_rejected_count`] などで読み出せる。
    /// その内容は、次にこの関数を呼び出すまで保持する。
    ///
    /// 完了していない書き込みが多すぎて拒否した場合は、失敗ではなく
    /// [`AppendOutcome::Backpressure`] を返す。このとき、行にできたテキストも追加されていない。
    ///
    /// JSON を取り込むテーブルではない場合、または長さの合計が `data` の長さと一致しない
    /// 場合は失敗する。
    #[wasm_bindgen(js_name = appendJson)]
    pub fn append_json(
        &mut self,
        table: u32,
        data: &[u8],
        lengths: &[u32],
        monotonic_ms: f64,
    ) -> Result<AppendOutcome, JsError> {
        self.json_rejected.clear();
        let monotonic_ms = to_milliseconds(monotonic_ms, "monotonicMs")?;
        let Some(mapping) = self.json_tables.get(&table) else {
            return Err(JsError::new(&format!(
                "table does not take json: id={table}"
            )));
        };
        let mut batch = mapping.batch();
        let mut index = 0;
        for_each_value(data, lengths, |text| {
            let pushed = match core::str::from_utf8(text) {
                Ok(text) => batch.push(text).map_err(|error| error.to_string()),
                Err(error) => Err(format!("text is not valid utf-8: {error}")),
            };
            if let Err(message) = pushed {
                self.json_rejected.push((index, message));
            }
            index += 1;
            Ok(())
        })?;
        // 行にできたテキストがなければ、追加するものがない
        if batch.num_rows() == 0 {
            return Ok(AppendOutcome::Appended);
        }
        match self
            .engine
            .append_owned(TableId::new(table), batch.finish(), monotonic_ms)
        {
            Ok(()) => Ok(AppendOutcome::Appended),
            Err(Error::Backpressure { .. }) => Ok(AppendOutcome::Backpressure),
            Err(error) => Err(js_error(error)),
        }
    }

    /// 直近の [`Engine::append_json`] で、行にできなかったテキストの数を返す。
    #[wasm_bindgen(js_name = jsonRejectedCount)]
    pub fn json_rejected_count(&self) -> usize {
        self.json_rejected.len()
    }

    /// 行にできなかったテキストの、渡した並びの中での位置を返す。
    /// 添字が範囲外の場合は 0 を返す。
    #[wasm_bindgen(js_name = jsonRejectedIndex)]
    pub fn json_rejected_index(&self, index: usize) -> usize {
        self.json_rejected
            .get(index)
            .map_or(0, |(position, _)| *position)
    }

    /// 行にできなかった理由を返す。添字が範囲外の場合は空文字列を返す。
    #[wasm_bindgen(js_name = jsonRejectedReason)]
    pub fn json_rejected_reason(&self, index: usize) -> String {
        self.json_rejected
            .get(index)
            .map_or_else(String::new, |(_, reason)| reason.clone())
    }
}

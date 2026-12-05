//! スキーマとバッチの組み立て、テーブルの作成、行の追加を提供する。
//!
//! スキーマとバッチは、エンジンのオブジェクトが持つ作業領域にカラムを 1 つずつ追加して
//! 組み立てる。

use std::string::{String, ToString};
use std::vec::Vec;

use ake::config::Retention;
use ake::error::Error;
use ake::id::TableId;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::{Engine, js_error};
use crate::kind::{AppendOutcome, ColumnType};

#[wasm_bindgen]
impl Engine {
    /// 組み立て中のスキーマを空にする。
    #[wasm_bindgen(js_name = schemaClear)]
    pub fn schema_clear(&mut self) {
        self.fields.clear();
    }

    /// 組み立て中のスキーマにカラムを 1 つ追加する。
    ///
    /// - `name`: カラム名
    /// - `column_type`: データ型
    /// - `nullable`: NULL を許容するかどうか
    #[wasm_bindgen(js_name = schemaAdd)]
    pub fn schema_add(&mut self, name: String, column_type: ColumnType, nullable: bool) {
        let data_type = match column_type {
            ColumnType::Boolean => DataType::Boolean,
            ColumnType::Int32 => DataType::Int32,
            ColumnType::Int64 => DataType::Int64,
            ColumnType::Float32 => DataType::Float32,
            ColumnType::Float64 => DataType::Float64,
            ColumnType::Binary => DataType::Binary,
            ColumnType::String => DataType::String,
        };
        self.fields.push(if nullable {
            Field::nullable(name, data_type)
        } else {
            Field::new(name, data_type)
        });
    }

    /// 組み立てたスキーマでテーブルを作り、その ID を返す。
    ///
    /// 成功しても失敗しても、組み立て中のスキーマは空になる。
    #[wasm_bindgen(js_name = createTable)]
    pub fn create_table(
        &mut self,
        name: &str,
        retention_max_age_ms: Option<f64>,
    ) -> Result<u32, JsError> {
        let fields = core::mem::take(&mut self.fields);
        let schema = Schema::new(fields).map_err(js_error)?;
        if let Some(max_age_ms) = retention_max_age_ms
            && (!max_age_ms.is_finite()
                || max_age_ms < 0.0
                || max_age_ms.fract() != 0.0
                || max_age_ms > u64::MAX as f64)
        {
            return Err(JsError::new(&format!(
                "invalid retention max_age_ms: actual={max_age_ms}"
            )));
        }
        let retention = retention_max_age_ms.map(|max_age_ms| Retention {
            max_age_ms: max_age_ms as u64,
        });
        self.engine
            .create_table_with_retention(name, schema, retention)
            .map(TableId::get)
            .map_err(js_error)
    }

    /// 組み立て中のバッチを空にする。
    #[wasm_bindgen(js_name = batchClear)]
    pub fn batch_clear(&mut self) {
        self.columns.clear();
    }

    /// 組み立て中のバッチに INT32 のカラムを追加する。
    #[wasm_bindgen(js_name = batchAddInt32)]
    pub fn batch_add_int32(&mut self, values: Vec<i32>) {
        self.columns.push(Column::int32(values));
    }

    /// 組み立て中のバッチに INT64 のカラムを追加する。
    #[wasm_bindgen(js_name = batchAddInt64)]
    pub fn batch_add_int64(&mut self, values: Vec<i64>) {
        self.columns.push(Column::int64(values));
    }

    /// 組み立て中のバッチに FLOAT32 のカラムを追加する。
    #[wasm_bindgen(js_name = batchAddFloat32)]
    pub fn batch_add_float32(&mut self, values: Vec<f32>) {
        self.columns.push(Column::float32(values));
    }

    /// 組み立て中のバッチに FLOAT64 のカラムを追加する。
    #[wasm_bindgen(js_name = batchAddFloat64)]
    pub fn batch_add_float64(&mut self, values: Vec<f64>) {
        self.columns.push(Column::float64(values));
    }

    /// 組み立て中のバッチに BOOLEAN のカラムを追加する。
    ///
    /// `values` は 1 値 1 バイトの並びである。0 を false、それ以外を true として扱う。
    #[wasm_bindgen(js_name = batchAddBoolean)]
    pub fn batch_add_boolean(&mut self, values: &[u8]) {
        self.columns.push(Column::boolean(
            values.iter().map(|byte| *byte != 0).collect(),
        ));
    }

    /// 組み立て中のバッチに BINARY のカラムを追加する。
    ///
    /// - `data`: すべての値を順に連結したバイト列
    /// - `lengths`: 値ごとの長さ (バイト) の並び
    ///
    /// 長さの合計が `data` の長さと一致しない場合は失敗する。
    #[wasm_bindgen(js_name = batchAddBinary)]
    pub fn batch_add_binary(&mut self, data: &[u8], lengths: &[u32]) -> Result<(), JsError> {
        let mut values = Vec::with_capacity(lengths.len());
        for_each_value(data, lengths, |value| {
            values.push(value.to_vec());
            Ok(())
        })?;
        self.columns.push(Column::binary(values));
        Ok(())
    }

    /// 組み立て中のバッチに STRING のカラムを追加する。
    ///
    /// 引数は [`Engine::batch_add_binary`] と同じである。
    /// 長さの合計が `data` の長さと一致しない場合、または UTF-8 として正しくない値がある
    /// 場合は失敗する。
    #[wasm_bindgen(js_name = batchAddString)]
    pub fn batch_add_string(&mut self, data: &[u8], lengths: &[u32]) -> Result<(), JsError> {
        let mut strings = Vec::with_capacity(lengths.len());
        for_each_value(data, lengths, |value| {
            strings.push(core::str::from_utf8(value).map_err(js_error)?.to_string());
            Ok(())
        })?;
        self.columns.push(Column::string(strings));
        Ok(())
    }

    /// 組み立て中のバッチに最後に追加したカラムへ、行ごとの有効フラグを設定する。
    ///
    /// `validity` は 1 行 1 バイトの並びである。0 の行を NULL、それ以外の行を値のある行
    /// として扱う。NULL の行に対応する値は、内容を問わず保存されない。
    ///
    /// カラムを 1 つも追加していない場合、または `validity` の長さがそのカラムの行数と
    /// 一致しない場合は失敗する。行数が一致せずに失敗した場合、そのカラムは組み立て中の
    /// バッチから取り除かれるため、[`Engine::batch_clear`] でバッチを組み立て直すこと。
    #[wasm_bindgen(js_name = batchSetValidity)]
    pub fn batch_set_validity(&mut self, validity: &[u8]) -> Result<(), JsError> {
        let Some(column) = self.columns.pop() else {
            return Err(JsError::new("no column to set validity on"));
        };
        let column = column
            .with_validity(validity.iter().map(|byte| *byte != 0).collect())
            .map_err(js_error)?;
        self.columns.push(column);
        Ok(())
    }

    /// 組み立てたバッチをテーブルに追加する。
    ///
    /// 成功しても失敗しても、組み立て中のバッチは空になる。
    /// 完了していない書き込みが多すぎて拒否した場合は、失敗ではなく
    /// [`AppendOutcome::Backpressure`] を返す。
    pub fn append(&mut self, table: u32) -> Result<AppendOutcome, JsError> {
        let columns = core::mem::take(&mut self.columns);
        let batch = ColumnBatch::new(columns).map_err(js_error)?;
        match self.engine.append_owned(TableId::new(table), batch) {
            Ok(()) => Ok(AppendOutcome::Appended),
            Err(Error::Backpressure { .. }) => Ok(AppendOutcome::Backpressure),
            Err(error) => Err(js_error(error)),
        }
    }
}

/// 連結されたバイト列を、長さの並びに従って値ごとに切り分ける。
///
/// 長さの合計がバイト列の長さと一致しない場合は失敗する。
/// 値ごとのスライスを並べた一時的な `Vec` を作らず、見つけた順に本文へ渡す。
pub(crate) fn for_each_value(
    data: &[u8],
    lengths: &[u32],
    mut body: impl FnMut(&[u8]) -> Result<(), JsError>,
) -> Result<(), JsError> {
    let mismatch = || JsError::new("value lengths do not match the data length");
    let mut total = 0usize;
    for length in lengths {
        let length = usize::try_from(*length).map_err(|_| mismatch())?;
        total = total.checked_add(length).ok_or_else(mismatch)?;
    }
    if total != data.len() {
        return Err(mismatch());
    }
    let mut rest = data;
    for length in lengths {
        let length = usize::try_from(*length).map_err(|_| mismatch())?;
        let (value, tail) = rest.split_at_checked(length).ok_or_else(mismatch)?;
        body(value)?;
        rest = tail;
    }
    // 長さの並びが足りずにデータが余った場合も不一致として扱う
    if !rest.is_empty() {
        return Err(mismatch());
    }
    Ok(())
}

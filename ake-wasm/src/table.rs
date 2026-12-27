//! スキーマとバッチの組み立て、テーブルの作成、行の追加を提供する。
//!
//! スキーマとバッチは、エンジンのオブジェクトが持つ作業領域にカラムを 1 つずつ追加して
//! 組み立てる。

use std::string::{String, ToString};
use std::vec::Vec;

use ake::error::Error;
use ake::iceberg::schema::PartitionTransform;
use ake::id::TableId;
use ake::parquet::column::{Column, ColumnBatch, DefaultValue};
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionField, PartitionSpec, PartitionSpecs};
use nojson::{RawJson, RawJsonValue};
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::{Engine, js_error, to_milliseconds};
use crate::kind::{AppendOutcome, ColumnType};

/// スナップショット生成と書き直しでは、テーブルで採番した ID を全カラムに要求する。
pub(crate) fn require_field_ids(schema: &Schema) -> Result<(), String> {
    if let Some(field) = schema
        .fields()
        .iter()
        .find(|field| field.field_id().is_none())
    {
        return Err(format!(
            "iceberg field id is required: name={}",
            field.name()
        ));
    }
    Ok(())
}

#[wasm_bindgen]
impl Engine {
    /// 組み立て中のスキーマを空にする。
    #[wasm_bindgen(js_name = schemaClear)]
    pub fn schema_clear(&mut self) {
        self.fields.clear();
        self.defaults.clear();
    }

    /// 組み立て中のスキーマにカラムを 1 つ追加する。
    ///
    /// - `name`: カラム名
    /// - `column_type`: データ型
    /// - `nullable`: NULL を許容するかどうか
    /// - `id`: Iceberg の field ID。省略した場合、新しいカラムにはエンジンが ID を割り当て、
    ///   既存のカラムは [`Engine::alter_table`] で元の ID を引き継ぐ
    #[wasm_bindgen(js_name = schemaAdd)]
    pub fn schema_add(
        &mut self,
        name: String,
        column_type: ColumnType,
        nullable: bool,
        id: Option<i32>,
    ) {
        let data_type = match column_type {
            ColumnType::Boolean => DataType::Boolean,
            ColumnType::Int32 => DataType::Int32,
            ColumnType::Int64 => DataType::Int64,
            ColumnType::Float32 => DataType::Float32,
            ColumnType::Float64 => DataType::Float64,
            ColumnType::Binary => DataType::Binary,
            ColumnType::String => DataType::String,
            ColumnType::Timestamp => DataType::Timestamp,
            ColumnType::Date => DataType::Date,
            ColumnType::Time => DataType::Time,
        };
        let field = if nullable {
            Field::nullable(name, data_type)
        } else {
            Field::new(name, data_type)
        };
        self.fields.push(match id {
            Some(id) => field.with_field_id(id),
            None => field,
        });
    }

    /// 組み立て中のスキーマに、カラムの既定値を設定する。
    ///
    /// 値は文字列で受け取る。真偽値は `true` か `false`、数値は 10 進表記である。
    #[wasm_bindgen(js_name = schemaSetDefault)]
    pub fn schema_set_default(
        &mut self,
        name: String,
        column_type: ColumnType,
        value: String,
    ) -> Result<(), JsError> {
        let default = match column_type {
            ColumnType::Boolean => match value.as_str() {
                "true" => DefaultValue::Boolean(true),
                "false" => DefaultValue::Boolean(false),
                _ => return Err(JsError::new("invalid boolean default")),
            },
            ColumnType::Int32 => DefaultValue::Int32(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid int32 default"))?,
            ),
            ColumnType::Int64 => DefaultValue::Int64(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid int64 default"))?,
            ),
            ColumnType::Float32 => DefaultValue::Float32(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid float32 default"))?,
            ),
            ColumnType::Float64 => DefaultValue::Float64(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid float64 default"))?,
            ),
            ColumnType::Binary => return Err(JsError::new("binary default is not supported")),
            ColumnType::String => DefaultValue::String(value),
            ColumnType::Timestamp => DefaultValue::Timestamp(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid timestamp default"))?,
            ),
            ColumnType::Date => DefaultValue::Date(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid date default"))?,
            ),
            ColumnType::Time => DefaultValue::Time(
                value
                    .parse()
                    .map_err(|_| JsError::new("invalid time default"))?,
            ),
        };
        self.defaults.insert(name, default);
        Ok(())
    }

    /// 組み立てたスキーマでテーブルを作り、その ID を返す。
    ///
    /// `partition` は `{"column": "<カラム名>", "transform": "identity"}` や
    /// `{"transform": "hour"}` の形の JSON、またはその配列である。配列の場合は、並び順のまま
    /// 複数フィールドのパーティションになる。省略した場合は、受け付けた時刻の 1 時間ごとの
    /// パーティションになる。値 transform (`identity`、`bucket[N]`、`void`) の
    /// カラムは Int64 でなければならない (identity transform だけは String も受け付ける)。
    ///
    /// `partition_column_id` はパーティション用カラム `_ake_partition_start` の Iceberg の
    /// field ID であり、partition spec の field ID とは異なる。明示した ID の最大値の次から、
    /// すべて省略した場合は 1 から、未指定のユーザーカラムに順に割り当てる。
    /// `partition_column_id` を省略した場合は最後に割り当てる。
    ///
    /// パーティション用カラムを含めて、ID は 1 以上 [`ake::iceberg::schema::MAX_FIELD_ID`] 以下で
    /// 重複してはならない。この条件を満たさない場合や採番できる ID がない場合は [`JsError`] を
    /// 返す。スキーマやパーティションが不正な場合、テーブルの登録に失敗した場合も同様である。
    ///
    /// 成功しても失敗しても、組み立て中のスキーマは空になる。
    #[wasm_bindgen(js_name = createTable)]
    pub fn create_table(
        &mut self,
        name: &str,
        partition: Option<String>,
        partition_column_id: Option<i32>,
    ) -> Result<u32, JsError> {
        let fields = core::mem::take(&mut self.fields);
        let schema = Schema::new(fields).map_err(js_error)?;
        let partition = match partition {
            Some(text) => parse_partition_spec(schema.fields(), &text).map_err(js_error)?,
            None => PartitionSpec::time(PartitionTransform::Hour),
        };
        self.engine
            .create_table_with_partitions_and_ids(
                name,
                schema,
                PartitionSpecs::single(partition),
                partition_column_id,
            )
            .map(TableId::get)
            .map_err(js_error)
    }

    /// 組み立てたスキーマで、partition spec の履歴を持つテーブルを作り、その ID を返す。
    ///
    /// `partition_specs` は spec ID の昇順に並ぶ spec の指定の配列である。各 spec は、
    /// 1 つ以上のフィールドの指定を並べた配列である。`default_spec_id` は、新しい書き込みに
    /// 使う spec の ID であり、履歴の添字である。既存のストアを開き直すときに、カタログに
    /// 記録した履歴を渡す。
    ///
    /// `partition_column_id` にはカタログに記録した `_ake_partition_start` の field ID を渡す。
    /// 省略した場合はユーザーカラムの最大 ID の次を割り当てる。ID の範囲、重複、採番に関する
    /// 制約と [`JsError`] を返す条件は [`Engine::create_table`] と同じである。履歴が不正な場合や
    /// `default_spec_id` が履歴にない場合も [`JsError`] を返す。
    ///
    /// 成功しても失敗しても、組み立て中のスキーマは空になる。
    #[wasm_bindgen(js_name = createTableWithHistory)]
    pub fn create_table_with_history(
        &mut self,
        name: &str,
        partition_specs: &str,
        default_spec_id: u32,
        partition_column_id: Option<i32>,
    ) -> Result<u32, JsError> {
        let fields = core::mem::take(&mut self.fields);
        let schema = Schema::new(fields).map_err(js_error)?;
        let specs =
            parse_partition_spec_history(schema.fields(), partition_specs).map_err(js_error)?;
        let partitions = PartitionSpecs::new(specs, default_spec_id)
            .ok_or_else(|| JsError::new("invalid partition spec history"))?;
        self.engine
            .create_table_with_partitions_and_ids(name, schema, partitions, partition_column_id)
            .map(TableId::get)
            .map_err(js_error)
    }

    /// テーブルの partition spec を変更し、履歴に同じ spec が無ければ末尾へ追加し、
    /// あればその spec へ切り替えて、現在の spec の ID を返す。
    ///
    /// `partition` は `{"column": "<カラム名>", "transform": "identity"}` や
    /// `{"transform": "hour"}` の形の JSON、またはその配列である。開いているセグメントは
    /// 確定し、以降の行の追加は新しい spec で書く。
    #[wasm_bindgen(js_name = alterPartition)]
    pub fn alter_partition(&mut self, table: u32, partition: &str) -> Result<u32, JsError> {
        let fields = self
            .engine
            .table_schema(TableId::new(table))
            .map_err(js_error)?
            .fields();
        let partition = parse_partition_spec(fields, partition).map_err(js_error)?;
        self.engine
            .alter_partition(TableId::new(table), partition)
            .map_err(js_error)
    }

    /// テーブルの partition spec の履歴と、現在の spec ID を JSON で返す。
    ///
    /// `{"specs": [[{"column": "<カラム名>", "transform": "identity"}], [{"transform": "hour"}]], "currentSpecId": 1}`
    /// の形である。値 transform のフィールドは `column` を持ち、時間 transform のフィールドは
    /// 持たない。カタログを更新する側が、spec を変更する前にエンジンの履歴と照合するために使う。
    #[wasm_bindgen(js_name = partitionSpecs)]
    pub fn partition_specs(&self, table: u32) -> Result<String, JsError> {
        let table_id = TableId::new(table);
        let schema = self.engine.table_schema(table_id).map_err(js_error)?;
        let partitions = self.engine.partition_specs(table_id).map_err(js_error)?;
        Ok(partition_specs_json(schema.fields(), partitions))
    }

    /// テーブルのユーザーカラムとパーティション用カラムの field ID を JSON で返す。
    ///
    /// `{"fields":[{"name":"id","id":1}],"partitionColumnId":2}` の形である。共有している
    /// エンジンの既存登録から field ID を読み、metadata.json と一致させるために使う。
    /// `table` が未登録の場合は [`JsError`] を返す。
    #[wasm_bindgen(js_name = tableFieldIds)]
    pub fn table_field_ids(&self, table: u32) -> Result<String, JsError> {
        let table_id = TableId::new(table);
        let schema = self.engine.table_schema(table_id).map_err(js_error)?;
        Ok(nojson::json(|f| {
            f.object(|o| {
                o.member("partitionColumnId", schema.partition_column_id())?;
                o.member(
                    "fields",
                    nojson::array(|a| {
                        for field in schema.fields() {
                            a.element(nojson::object(|o| {
                                o.member("name", field.name())?;
                                o.member("id", field.field_id())
                            }))?;
                        }
                        Ok(())
                    }),
                )
            })
        })
        .to_string())
    }

    /// 組み立てたスキーマで、テーブルのスキーマを末尾に広げる。
    ///
    /// 既存のカラムの field ID は省略しても引き継ぐ。追加するカラムは左から順に、
    /// パーティション用カラムを含むそれまでの最大 ID を超える ID を指定するか、省略して
    /// 最大 ID の次を割り当てる。既存のカラムを削除するか、名前、型、NULL の許容、並び、
    /// または ID を変更する場合は [`JsError`] を返す。未登録のテーブルを指定した場合、
    /// 追加する ID が不正な場合、または採番できる ID がない場合も同様である。
    ///
    /// 成功しても失敗しても、組み立て中のスキーマは空になる。
    #[wasm_bindgen(js_name = alterTable)]
    pub fn alter_table(&mut self, table: u32) -> Result<(), JsError> {
        let fields = core::mem::take(&mut self.fields);
        let schema = Schema::new(fields).map_err(js_error)?;
        self.engine
            .alter_table(TableId::new(table), schema)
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

    /// 組み立て中のバッチに TIMESTAMP のカラムを追加する。
    ///
    /// 値は UTC の 1970-01-01T00:00:00 からのマイクロ秒である。
    #[wasm_bindgen(js_name = batchAddTimestamp)]
    pub fn batch_add_timestamp(&mut self, values: Vec<i64>) {
        self.columns.push(Column::timestamp(values));
    }

    /// 組み立て中のバッチに DATE のカラムを追加する。
    ///
    /// 値は 1970-01-01 からの日数である。
    #[wasm_bindgen(js_name = batchAddDate)]
    pub fn batch_add_date(&mut self, values: Vec<i32>) {
        self.columns.push(Column::date(values));
    }

    /// 組み立て中のバッチに TIME のカラムを追加する。
    ///
    /// 値は真夜中からのマイクロ秒である。
    #[wasm_bindgen(js_name = batchAddTime)]
    pub fn batch_add_time(&mut self, values: Vec<i64>) {
        self.columns.push(Column::time(values));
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

    /// 起動時と同じ時計の単調時刻で、組み立てたバッチをテーブルに追加する。
    ///
    /// 成功しても失敗しても、組み立て中のバッチは空になる。
    /// 完了していない書き込みが多すぎて拒否した場合は、失敗ではなく
    /// [`AppendOutcome::Backpressure`] を返す。
    pub fn append(&mut self, table: u32, monotonic_ms: f64) -> Result<AppendOutcome, JsError> {
        let columns = core::mem::take(&mut self.columns);
        let batch = ColumnBatch::new(columns).map_err(js_error)?;
        let monotonic_ms = to_milliseconds(monotonic_ms, "monotonicMs")?;
        match self
            .engine
            .append_owned(TableId::new(table), batch, monotonic_ms)
        {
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

/// パーティションの指定を JSON から読み取る。
///
/// JSON は 1 つの指定か、指定の配列である。配列の場合は、並び順のまま複数フィールドの
/// パーティションになる。時間 transform のソースは、受け付けた時刻から作る合成カラムだけ
/// である。値 transform (`identity`、`bucket[N]`、`void`) のソースは、
/// スキーマにあるユーザーのカラムの名前で指定する。
pub(crate) fn parse_partition_spec<Id: Copy>(
    fields: &[Field<Id>],
    text: &str,
) -> Result<PartitionSpec, String> {
    let json = RawJson::parse(text).map_err(|error| error.to_string())?;
    let value = json.value();
    // 配列か 1 つの指定かで、フィールドの並びを作り分ける
    let entries: Vec<RawJsonValue<'_, '_>> = match value.to_array() {
        Ok(array) => array.collect(),
        Err(_) => vec![value],
    };
    if entries.is_empty() {
        return Err(String::from("a partition spec requires at least one field"));
    }
    let mut partition_fields = Vec::with_capacity(entries.len());
    for entry in entries {
        partition_fields.push(parse_partition_field(fields, entry)?);
    }
    Ok(PartitionSpec::new(partition_fields))
}

/// partition spec の履歴と現在の spec ID を、[`parse_partition_spec_history`] が読む形の
/// JSON にする。
///
/// 値 transform のフィールドはソースのカラム名を `column` に書き、時間 transform の
/// フィールドは `column` を書かない。spec の並びは spec ID の昇順であり、添字が spec ID に
/// なる。
fn partition_specs_json(fields: &[Field<i32>], partitions: &PartitionSpecs) -> String {
    nojson::json(|f| {
        f.object(|o| {
            o.member(
                "specs",
                nojson::array(|a| {
                    for spec in partitions.specs() {
                        a.element(nojson::array(|a| {
                            for field in spec.fields() {
                                a.element(nojson::object(|o| {
                                    if let Some(index) = field.source_column() {
                                        o.member("column", fields[index].name())?;
                                    }
                                    o.member("transform", field.transform().name())
                                }))?;
                            }
                            Ok(())
                        }))?;
                    }
                    Ok(())
                }),
            )?;
            o.member("currentSpecId", partitions.current_spec_id())
        })
    })
    .to_string()
}

/// partition spec の履歴を JSON から読み取る。
///
/// 最上位は spec の配列であり、各 spec はフィールドの指定を並べた配列である。spec ID は
/// 配列の添字になる。
fn parse_partition_spec_history(
    fields: &[Field],
    text: &str,
) -> Result<Vec<PartitionSpec>, String> {
    let json = RawJson::parse(text).map_err(|error| error.to_string())?;
    let specs: Vec<RawJsonValue<'_, '_>> = json
        .value()
        .to_array()
        .map_err(|error| error.to_string())?
        .collect();
    if specs.is_empty() {
        return Err(String::from(
            "a partition spec history requires at least one spec",
        ));
    }
    let mut result = Vec::with_capacity(specs.len());
    for spec in specs {
        let entries: Vec<RawJsonValue<'_, '_>> = spec
            .to_array()
            .map_err(|_| String::from("a partition spec must be an array of fields"))?
            .collect();
        if entries.is_empty() {
            return Err(String::from("a partition spec requires at least one field"));
        }
        let mut partition_fields = Vec::with_capacity(entries.len());
        for entry in entries {
            partition_fields.push(parse_partition_field(fields, entry)?);
        }
        result.push(PartitionSpec::new(partition_fields));
    }
    Ok(result)
}

/// パーティションの指定 1 つを、ソースと transform のフィールドにする。
fn parse_partition_field<Id: Copy>(
    fields: &[Field<Id>],
    value: RawJsonValue<'_, '_>,
) -> Result<PartitionField, String> {
    let transform: String = value
        .to_member("transform")
        .map_err(|error| error.to_string())?
        .required()
        .and_then(String::try_from)
        .map_err(|error| error.to_string())?;
    let transform = PartitionTransform::from_name(&transform)
        .ok_or_else(|| format!("unsupported iceberg partition transform: transform={transform}"))?;
    let column: Option<String> = value
        .to_member("column")
        .map_err(|error| error.to_string())?
        .optional()
        .map(String::try_from)
        .transpose()
        .map_err(|error| error.to_string())?;
    match (transform.is_user_column(), column) {
        (true, Some(column)) => {
            let index = fields
                .iter()
                .position(|field| field.name() == column)
                .ok_or_else(|| format!("unknown partition column: column={column}"))?;
            Ok(PartitionField::user_column(index, transform))
        }
        (true, None) => Err(format!(
            "value transform requires a source column: transform={}",
            transform.name()
        )),
        (false, Some(_)) => Err(String::from(
            "a time transform must not have a source column",
        )),
        (false, None) => Ok(PartitionField::time(transform)),
    }
}

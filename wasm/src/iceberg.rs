//! Iceberg v3 のスナップショット生成とスキーマ照合を JavaScript へ公開する。

use std::collections::BTreeMap;
use std::mem;

use ake::iceberg::manifest::{
    ColumnStatistics, PartitionBounds, PartitionFieldSummary, PartitionValueKind,
};
use ake::iceberg::metadata::{MetadataLogEntry, SnapshotHistoryEntry, read_history, read_previous};
use ake::iceberg::schema::{PartitionField, PartitionLayout, PartitionTransform};
use ake::iceberg::{
    DeleteFileInput, FileOrigin, FileTotals, Operation, PreviousManifestEntry, SnapshotArtifacts,
    SnapshotFile, SnapshotInput, build_snapshot_with_schema_id,
};
use ake::parquet::schema::{DataType, Field, Schema};
use nojson::{JsonParseError, RawJson, RawJsonValue};
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::js_error;

/// 生成した 3 ファイルを、Wasm のメモリから取り出すための値。
#[wasm_bindgen]
pub struct IcebergArtifacts(SnapshotArtifacts);

#[wasm_bindgen]
impl IcebergArtifacts {
    /// テーブル、metadata.json、manifest list、manifest の場所をこの順に返す。
    pub fn paths(&self) -> Vec<String> {
        vec![
            self.0.table_path.clone(),
            self.0.metadata_path.clone(),
            self.0.manifest_list_path.clone(),
            self.0.manifest_path.clone(),
        ]
    }

    /// version-hint.text の場所を返す。
    ///
    /// これは Iceberg の仕様ではなく、カタログを持たない読み手 (DuckDB など) が
    /// 最新版を解決するための慣習である。
    #[wasm_bindgen(js_name = versionHintPath)]
    pub fn version_hint_path(&self) -> String {
        self.0.version_hint_path.clone()
    }

    /// version-hint.text の内容を返す。
    ///
    /// 内容は版番号だけで、改行を含めない。
    #[wasm_bindgen(js_name = versionHint)]
    pub fn version_hint(&self) -> String {
        self.0.version_hint.clone()
    }

    /// metadata.json の内容を取り出す。
    #[wasm_bindgen(js_name = takeMetadata)]
    pub fn take_metadata(&mut self) -> Vec<u8> {
        mem::take(&mut self.0.metadata)
    }

    /// manifest list の内容を取り出す。
    #[wasm_bindgen(js_name = takeManifestList)]
    pub fn take_manifest_list(&mut self) -> Vec<u8> {
        mem::take(&mut self.0.manifest_list)
    }

    /// manifest の内容を取り出す。
    #[wasm_bindgen(js_name = takeManifest)]
    pub fn take_manifest(&mut self) -> Vec<u8> {
        mem::take(&mut self.0.manifest)
    }

    /// 新しく書いたデータ manifest のパスを、spec ID の昇順に返す。
    #[wasm_bindgen(js_name = writtenManifestPaths)]
    pub fn written_manifest_paths(&self) -> Vec<String> {
        self.0
            .manifests
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// 指定した添字の、新しく書いたデータ manifest の内容を取り出す。
    ///
    /// 添字が範囲外の場合は空のバイト列を返す。
    #[wasm_bindgen(js_name = takeWrittenManifest)]
    pub fn take_written_manifest(&mut self, index: usize) -> Vec<u8> {
        self.0
            .manifests
            .get_mut(index)
            .map_or_else(Vec::new, |(_, bytes)| mem::take(bytes))
    }

    /// 新しく書いた削除 manifest のパスを、spec ID の昇順に返す。
    #[wasm_bindgen(js_name = writtenDeleteManifestPaths)]
    pub fn written_delete_manifest_paths(&self) -> Vec<String> {
        self.0
            .delete_manifests
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// 指定した添字の、新しく書いた削除 manifest の内容を取り出す。
    ///
    /// 添字が範囲外の場合は空のバイト列を返す。
    #[wasm_bindgen(js_name = takeWrittenDeleteManifest)]
    pub fn take_written_delete_manifest(&mut self, index: usize) -> Vec<u8> {
        self.0
            .delete_manifests
            .get_mut(index)
            .map_or_else(Vec::new, |(_, bytes)| mem::take(bytes))
    }

    /// manifest list が参照する manifest のパスを、並び順に返す。
    #[wasm_bindgen(js_name = manifestPaths)]
    pub fn manifest_paths(&self) -> Vec<String> {
        self.0
            .manifest_entries
            .iter()
            .map(|entry| entry.manifest_path.clone())
            .collect()
    }

    /// この版の manifest list のエントリーを、JSON のテキストで返す。
    ///
    /// 次の版の生成に渡すことで、前の版の manifest を引き継ぐ。
    pub fn manifests(&self) -> String {
        nojson::array(|a| {
            for entry in &self.0.manifest_entries {
                a.element(nojson::object(|o| {
                    o.member("content", entry.content)?;
                    o.member("partitionSpecId", entry.partition_spec_id)?;
                    o.member("manifestPath", entry.manifest_path.as_str())?;
                    o.member("manifestLength", entry.manifest_length.to_string())?;
                    o.member("sequenceNumber", entry.sequence_number.to_string())?;
                    o.member("addedSnapshotId", entry.added_snapshot_id.to_string())?;
                    o.member("addedDataFiles", entry.added_data_files)?;
                    o.member("existingDataFiles", entry.existing_data_files)?;
                    o.member("deletedDataFiles", entry.deleted_data_files)?;
                    o.member("addedRows", entry.added_rows.to_string())?;
                    o.member("existingRows", entry.existing_rows.to_string())?;
                    o.member("deletedRows", entry.deleted_rows.to_string())?;
                    o.member("minSequenceNumber", entry.min_sequence_number.to_string())?;
                    if let Some(first_row_id) = entry.first_row_id {
                        o.member("firstRowId", first_row_id.to_string())?;
                    }
                    // パーティションのフィールドごとの要約。フィールドの並び順は
                    // partition spec の並び順と同じである
                    o.member(
                        "partitionSummaries",
                        nojson::array(|a| {
                            for summary in &entry.partition_summaries {
                                a.element(nojson::object(|o| {
                                    o.member("containsNull", summary.contains_null())?;
                                    if let Some(bounds) = summary.bounds() {
                                        match bounds.kind() {
                                            // string の境界は、UTF-8 の文字列としてそのまま返す
                                            PartitionValueKind::String => {
                                                o.member("kind", "string")?;
                                                o.member(
                                                    "minimum",
                                                    bounds.minimum_string().unwrap_or_default(),
                                                )?;
                                                o.member(
                                                    "maximum",
                                                    bounds.maximum_string().unwrap_or_default(),
                                                )?;
                                            }
                                            PartitionValueKind::Int => {
                                                o.member("kind", "int")?;
                                                o.member(
                                                    "minimum",
                                                    bounds.minimum_i64().unwrap_or(0).to_string(),
                                                )?;
                                                o.member(
                                                    "maximum",
                                                    bounds.maximum_i64().unwrap_or(0).to_string(),
                                                )?;
                                            }
                                            PartitionValueKind::Long => {
                                                o.member("kind", "long")?;
                                                o.member(
                                                    "minimum",
                                                    bounds.minimum_i64().unwrap_or(0).to_string(),
                                                )?;
                                                o.member(
                                                    "maximum",
                                                    bounds.maximum_i64().unwrap_or(0).to_string(),
                                                )?;
                                            }
                                            // void transform は境界を持たない
                                            PartitionValueKind::Void => {
                                                o.member("kind", "void")?;
                                            }
                                        }
                                    }
                                    Ok(())
                                }))?;
                            }
                            Ok(())
                        }),
                    )?;
                    Ok(())
                }))?;
            }
            Ok(())
        })
        .to_string()
    }

    /// 削除 manifest の場所を返す。削除ベクターが無い場合は `undefined` を返す。
    #[wasm_bindgen(js_name = deleteManifestPath)]
    pub fn delete_manifest_path(&self) -> Option<String> {
        self.0.delete_manifest_path.clone()
    }

    /// 削除 manifest の内容を取り出す。
    #[wasm_bindgen(js_name = takeDeleteManifest)]
    pub fn take_delete_manifest(&mut self) -> Vec<u8> {
        mem::take(&mut self.0.delete_manifest)
    }

    /// 残るファイルごとに、先頭の行 ID、追加時のスナップショット ID、sequence number を返す。
    #[wasm_bindgen(js_name = takeFileOrigins)]
    pub fn take_file_origins(&mut self) -> Vec<i64> {
        mem::take(&mut self.0.origins)
            .into_iter()
            .flat_map(|origin| {
                [
                    origin.first_row_id.unwrap_or(-1),
                    origin.snapshot_id,
                    origin.sequence_number,
                ]
            })
            .collect()
    }
}

/// 保持する版と確定済みファイルの情報から、Iceberg のスナップショットを生成する。
///
/// `request` は境界用の JSON。ファイルのサイズ・行数・行 ID・カラム統計の 64 bit 整数は
/// 10 進文字列で受ける。`sync` は manifest と manifest list に使う 32 バイトである。
/// 不正な入力や Iceberg v3 以外のメタデータを受けたときは例外を投げる。
#[wasm_bindgen(js_name = icebergSnapshot)]
pub fn iceberg_snapshot(request: &str, sync: &[u8]) -> Result<IcebergArtifacts, JsError> {
    encode_snapshot(request, sync)
        .map(IcebergArtifacts)
        .map_err(js_error)
}

/// カタログにある Iceberg のスキーマと、登録する Parquet のカラム定義を照合する。
///
/// `definitions` はカラム定義の配列を含む JSON である。不正な入力は例外にする。
#[wasm_bindgen(js_name = icebergSchemaMatches)]
pub fn iceberg_schema_matches(metadata: &str, definitions: &str) -> Result<bool, JsError> {
    let stored = read_previous(metadata).map_err(js_error)?;
    let definitions = RawJson::parse(definitions).map_err(js_error)?;
    Ok(stored.fields == parse_fields(definitions.value()).map_err(js_error)?)
}

type JsonValue<'text, 'raw> = RawJsonValue<'text, 'raw>;

fn get<'text, 'raw, Output: TryFrom<JsonValue<'text, 'raw>, Error = JsonParseError>>(
    object: JsonValue<'text, 'raw>,
    key: &str,
) -> Result<Output, JsonParseError> {
    object.to_member(key)?.required()?.try_into()
}

fn optional<'text, 'raw, Output: TryFrom<JsonValue<'text, 'raw>, Error = JsonParseError>>(
    object: JsonValue<'text, 'raw>,
    key: &str,
) -> Result<Option<Output>, JsonParseError> {
    object
        .to_member(key)?
        .optional()
        .map(Output::try_from)
        .transpose()
}

/// オブジェクトから必須の項目を、JSON の値のまま取り出す。
fn member<'text, 'raw>(
    object: JsonValue<'text, 'raw>,
    key: &str,
) -> Result<JsonValue<'text, 'raw>, JsonParseError> {
    object.to_member(key)?.required()
}

fn parse_fields(input: JsonValue<'_, '_>) -> Result<Vec<Field>, String> {
    let mut fields = Vec::new();
    for column in input.to_array().map_err(text_error)? {
        let name: String = get(column, "name").map_err(text_error)?;
        let kind: String = get(column, "type").map_err(text_error)?;
        let nullable = get(column, "nullable").map_err(text_error)?;
        let data_type = match kind.as_str() {
            "boolean" => DataType::Boolean,
            "int32" => DataType::Int32,
            "int64" => DataType::Int64,
            "float32" => DataType::Float32,
            "float64" => DataType::Float64,
            "binary" => DataType::Binary,
            "string" => DataType::String,
            "timestamp" => DataType::Timestamp,
            "variant" => DataType::Variant,
            _ => return Err(format!("unsupported iceberg column type: type={kind}")),
        };
        fields.push(if nullable {
            Field::nullable(name, data_type)
        } else {
            Field::new(name, data_type)
        });
    }
    let schema = Schema::new(fields).map_err(text_error)?;
    Ok(schema.fields().to_vec())
}

fn text_error(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn parse_long(value: &str, field: &str) -> Result<i64, String> {
    value
        .parse::<i64>()
        .map_err(|_| format!("invalid iceberg long: field={field}, value={value}"))
}

fn long(object: JsonValue<'_, '_>, key: &str) -> Result<i64, String> {
    let value: String = get(object, key).map_err(text_error)?;
    parse_long(&value, key)
}

fn optional_long(object: JsonValue<'_, '_>, key: &str) -> Result<Option<i64>, String> {
    optional::<String>(object, key)
        .map_err(text_error)?
        .map(|value| parse_long(&value, key))
        .transpose()
}

/// manifest list のパーティションの要約を読む。
///
/// 以前の版の Ake は `partitionStartMs` と `partitionEndMs` と `partitionIdentity` で書き、
/// 値の型を long かどうかだけで区別していた。その形も読めるようにしておく。
fn parse_partition_bounds(input: JsonValue<'_, '_>) -> Result<Option<PartitionBounds>, String> {
    if let Some(kind) = optional::<String>(input, "partitionKind").map_err(text_error)? {
        return match kind.as_str() {
            "int" => Ok(Some(PartitionBounds::int(
                long(input, "partitionMinimum")?,
                long(input, "partitionMaximum")?,
            ))),
            "long" => Ok(Some(PartitionBounds::long(
                long(input, "partitionMinimum")?,
                long(input, "partitionMaximum")?,
            ))),
            "string" => Ok(Some(PartitionBounds::string(
                get(input, "partitionMinimum").map_err(text_error)?,
                get(input, "partitionMaximum").map_err(text_error)?,
            ))),
            // void transform は境界を持たない
            "void" => Ok(Some(PartitionBounds::void())),
            _ => Err(format!(
                "unsupported iceberg partition value kind: kind={kind}"
            )),
        };
    }
    match (
        optional_long(input, "partitionStartMs")?,
        optional_long(input, "partitionEndMs")?,
    ) {
        (Some(minimum), Some(maximum)) => Ok(Some(
            if optional::<bool>(input, "partitionIdentity")
                .map_err(text_error)?
                .unwrap_or(false)
            {
                PartitionBounds::long(minimum, maximum)
            } else {
                PartitionBounds::int(minimum, maximum)
            },
        )),
        _ => Ok(None),
    }
}

/// manifest list のパーティションの要約の並びを読む。
///
/// 新しい形式は `partitionSummaries` の配列であり、フィールドの数だけ要約が並ぶ。配列が
/// 無い場合は、1 フィールドの spec を書いた旧形式の項目から 1 つの要約を作る。
fn parse_partition_summaries(
    input: JsonValue<'_, '_>,
) -> Result<Vec<PartitionFieldSummary>, String> {
    if let Some(summaries) =
        optional::<Vec<JsonValue<'_, '_>>>(input, "partitionSummaries").map_err(text_error)?
    {
        let mut result = Vec::with_capacity(summaries.len());
        for summary in summaries {
            let contains_null = optional::<bool>(summary, "containsNull")
                .map_err(text_error)?
                .unwrap_or(false);
            let bounds = match optional::<String>(summary, "kind").map_err(text_error)? {
                Some(kind) => Some(parse_partition_bounds_of_kind(summary, &kind)?),
                None => None,
            };
            result.push(PartitionFieldSummary::new(contains_null, bounds));
        }
        return Ok(result);
    }
    // 旧形式は、パーティションが 1 つだけの manifest list の項目である
    Ok(vec![PartitionFieldSummary::new(
        parse_partition_contains_null(input)?,
        parse_partition_bounds(input)?,
    )])
}

/// パーティション値の型の名前と、その最小値・最大値から、境界を作る。
fn parse_partition_bounds_of_kind(
    input: JsonValue<'_, '_>,
    kind: &str,
) -> Result<PartitionBounds, String> {
    match kind {
        "int" => Ok(PartitionBounds::int(
            long(input, "minimum")?,
            long(input, "maximum")?,
        )),
        "long" => Ok(PartitionBounds::long(
            long(input, "minimum")?,
            long(input, "maximum")?,
        )),
        "string" => Ok(PartitionBounds::string(
            get(input, "minimum").map_err(text_error)?,
            get(input, "maximum").map_err(text_error)?,
        )),
        // void transform は境界を持たない
        "void" => Ok(PartitionBounds::void()),
        _ => Err(format!(
            "unsupported iceberg partition value kind: kind={kind}"
        )),
    }
}

/// manifest list のパーティションの要約から、NULL のパーティションを含むかどうかを読む。
///
/// 以前の版の Ake はこの項目を書いていなかった。その場合でも、void transform の要約は
/// NULL のパーティションであるため、ここで補う。
fn parse_partition_contains_null(input: JsonValue<'_, '_>) -> Result<bool, String> {
    if let Some(contains_null) =
        optional::<bool>(input, "partitionContainsNull").map_err(text_error)?
    {
        return Ok(contains_null);
    }
    Ok(optional::<String>(input, "partitionKind")
        .map_err(text_error)?
        .as_deref()
        == Some("void"))
}

fn hex_bytes(value: &str) -> Result<Vec<u8>, String> {
    if !value.len().is_multiple_of(2) {
        return Err(String::from(
            "invalid hexadecimal iceberg column statistics",
        ));
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            std::str::from_utf8(pair)
                .ok()
                .and_then(|digits| u8::from_str_radix(digits, 16).ok())
                .ok_or_else(|| String::from("invalid hexadecimal iceberg column statistics"))
        })
        .collect()
}

fn statistics_map<Value>(
    input: JsonValue<'_, '_>,
    key: &str,
    parse: impl Fn(&str) -> Result<Value, String>,
) -> Result<BTreeMap<i32, Value>, String> {
    let mapping = optional::<BTreeMap<String, String>>(input, key)
        .map_err(text_error)?
        .unwrap_or_default();
    mapping
        .into_iter()
        .map(|(name, value)| {
            let id = name.parse::<i32>().map_err(text_error)?;
            Ok((id, parse(&value)?))
        })
        .collect()
}

fn parse_statistics(input: JsonValue<'_, '_>) -> Result<ColumnStatistics, String> {
    Ok(ColumnStatistics {
        column_sizes: statistics_map(input, "columnSizes", |value| {
            parse_long(value, "columnSizes")
        })?,
        value_counts: statistics_map(input, "valueCounts", |value| {
            parse_long(value, "valueCounts")
        })?,
        null_value_counts: statistics_map(input, "nullValueCounts", |value| {
            parse_long(value, "nullValueCounts")
        })?,
        lower_bounds: statistics_map(input, "lowerBounds", hex_bytes)?,
        upper_bounds: statistics_map(input, "upperBounds", hex_bytes)?,
    })
}

/// 前の manifest list から引き継ぐ manifest 1 つ分の入力。
#[derive(Debug)]
struct PreviousManifestInput {
    content: i32,
    partition_spec_id: i32,
    manifest_path: String,
    manifest_length: i64,
    sequence_number: i64,
    added_snapshot_id: i64,
    added_data_files: i32,
    existing_data_files: i32,
    deleted_data_files: i32,
    added_rows: i64,
    existing_rows: i64,
    deleted_rows: i64,
    min_sequence_number: i64,
    first_row_id: Option<i64>,
    /// パーティションのフィールドごとの要約。partition spec のフィールドの並び順に並ぶ。
    partition_summaries: Vec<PartitionFieldSummary>,
}

impl PreviousManifestInput {
    fn parse(input: JsonValue<'_, '_>) -> Result<Self, String> {
        Ok(Self {
            content: get(input, "content").map_err(text_error)?,
            // partition spec の履歴を持つ前の版は partitionSpecId を書いていない。
            // その場合は spec 0 の manifest として引き継ぐ
            partition_spec_id: optional(input, "partitionSpecId")
                .map_err(text_error)?
                .unwrap_or(0),
            manifest_path: get(input, "manifestPath").map_err(text_error)?,
            manifest_length: long(input, "manifestLength")?,
            sequence_number: long(input, "sequenceNumber")?,
            added_snapshot_id: long(input, "addedSnapshotId")?,
            added_data_files: get(input, "addedDataFiles").map_err(text_error)?,
            existing_data_files: get(input, "existingDataFiles").map_err(text_error)?,
            deleted_data_files: get(input, "deletedDataFiles").map_err(text_error)?,
            added_rows: long(input, "addedRows")?,
            existing_rows: long(input, "existingRows")?,
            deleted_rows: long(input, "deletedRows")?,
            min_sequence_number: long(input, "minSequenceNumber")?,
            first_row_id: optional_long(input, "firstRowId")?,
            partition_summaries: parse_partition_summaries(input)?,
        })
    }

    fn as_entry(&self) -> PreviousManifestEntry<'_> {
        PreviousManifestEntry {
            content: self.content,
            partition_spec_id: self.partition_spec_id,
            manifest_path: &self.manifest_path,
            manifest_length: self.manifest_length,
            sequence_number: self.sequence_number,
            added_snapshot_id: self.added_snapshot_id,
            added_data_files: self.added_data_files,
            existing_data_files: self.existing_data_files,
            deleted_data_files: self.deleted_data_files,
            added_rows: self.added_rows,
            existing_rows: self.existing_rows,
            deleted_rows: self.deleted_rows,
            min_sequence_number: self.min_sequence_number,
            first_row_id: self.first_row_id,
            partition_summaries: self.partition_summaries.clone(),
        }
    }
}

#[derive(Debug)]
struct FileInput {
    relative_path: String,
    size_in_bytes: i64,
    record_count: i64,
    origin: Option<FileOrigin>,
    deleted: bool,
    rewritten: bool,
    statistics: Option<ColumnStatistics>,
    split_offsets: Vec<i64>,
}

impl FileInput {
    fn parse(input: JsonValue<'_, '_>, fallback: Option<FileOrigin>) -> Result<Self, String> {
        let snapshot_id = optional(input, "addedSnapshotId").map_err(text_error)?;
        let sequence_number = optional(input, "dataSequenceNumber").map_err(text_error)?;
        let first_row_id = optional_long(input, "firstRowId")?;
        let origin = snapshot_id
            .or(fallback.map(|file| file.snapshot_id))
            .zip(sequence_number.or(fallback.map(|file| file.sequence_number)))
            .map(|(snapshot_id, sequence_number)| FileOrigin {
                snapshot_id,
                sequence_number,
                first_row_id,
            });
        Ok(Self {
            relative_path: get(input, "relativePath").map_err(text_error)?,
            size_in_bytes: long(input, "sizeInBytes")?,
            record_count: long(input, "recordCount")?,
            origin,
            deleted: optional(input, "deleted")
                .map_err(text_error)?
                .unwrap_or(false),
            rewritten: optional(input, "rewritten")
                .map_err(text_error)?
                .unwrap_or(false),
            statistics: input
                .to_member("statistics")
                .map_err(text_error)?
                .optional()
                .map(parse_statistics)
                .transpose()?,
            split_offsets: optional::<Vec<String>>(input, "splitOffsets")
                .map_err(text_error)?
                .unwrap_or_default()
                .iter()
                .map(|value| parse_long(value, "splitOffsets"))
                .collect::<Result<Vec<_>, _>>()?,
        })
    }

    fn as_snapshot_file(&self) -> SnapshotFile<'_> {
        SnapshotFile {
            relative_path: &self.relative_path,
            size_in_bytes: self.size_in_bytes,
            record_count: self.record_count,
            origin: self.origin,
            deleted: self.deleted,
            rewritten: self.rewritten,
            statistics: self.statistics.as_ref(),
            split_offsets: if self.split_offsets.is_empty() {
                None
            } else {
                Some(&self.split_offsets)
            },
        }
    }
}

fn parse_history(entry: JsonValue<'_, '_>) -> Result<SnapshotHistoryEntry, JsonParseError> {
    Ok(SnapshotHistoryEntry {
        snapshot_id: get(entry, "snapshotId")?,
        parent_snapshot_id: optional(entry, "parentSnapshotId")?,
        sequence_number: get(entry, "sequenceNumber")?,
        timestamp_ms: get(entry, "timestampMs")?,
        manifest_list_path: get(entry, "manifestListPath")?,
        first_row_id: optional(entry, "firstRowId")?.unwrap_or(0),
        added_rows: optional(entry, "addedRows")?.unwrap_or(0),
        summary: get(entry, "summary")?,
        schema_id: optional(entry, "schemaId")?.unwrap_or(0),
        schema_fields: Vec::new(),
    })
}

fn parse_log(entry: JsonValue<'_, '_>) -> Result<MetadataLogEntry, JsonParseError> {
    Ok(MetadataLogEntry {
        timestamp_ms: get(entry, "timestampMs")?,
        metadata_path: get(entry, "metadataPath")?,
    })
}

fn encode_snapshot(request: &str, sync: &[u8]) -> Result<SnapshotArtifacts, String> {
    let (manifest_sync, manifest_list_sync) = sync
        .split_at_checked(16)
        .ok_or("iceberg sync markers must be 32 bytes")?;
    let sync_markers = [
        manifest_sync.try_into().map_err(text_error)?,
        manifest_list_sync.try_into().map_err(text_error)?,
    ];
    let json = RawJson::parse(request).map_err(text_error)?;
    let input = json.value();
    let previous_manifests_text: String = optional::<String>(input, "previousManifests")
        .map_err(text_error)?
        .unwrap_or_else(|| String::from("[]"));
    let previous_manifests_json = RawJson::parse(&previous_manifests_text).map_err(text_error)?;
    let previous_manifests: Vec<PreviousManifestInput> = previous_manifests_json
        .value()
        .to_array()
        .map_err(text_error)?
        .map(PreviousManifestInput::parse)
        .collect::<Result<Vec<_>, String>>()?;
    let previous_entries: Vec<PreviousManifestEntry<'_>> = previous_manifests
        .iter()
        .map(PreviousManifestInput::as_entry)
        .collect();
    // metadata.json の properties に書く、名前の対応表以外の値を読む
    let properties_text: String = optional::<String>(input, "properties")
        .map_err(text_error)?
        .unwrap_or_else(|| String::from("{}"));
    let properties_json = RawJson::parse(&properties_text).map_err(text_error)?;
    let mut properties: Vec<(String, String)> = Vec::new();
    for (name, value) in properties_json.value().to_object().map_err(text_error)? {
        // キーと値は、どちらも引用符を外した文字列として読む
        properties.push((
            name.as_string_str().map_err(text_error)?.to_string(),
            value.as_string_str().map_err(text_error)?.to_string(),
        ));
    }
    let property_pairs: Vec<(&str, &str)> = properties
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let operation: String = get(input, "operation").map_err(text_error)?;
    let operation = match operation.as_str() {
        "append" => Operation::Append,
        "replace" => Operation::Replace,
        "delete" => Operation::Delete,
        _ => {
            return Err(format!(
                "unsupported iceberg snapshot operation: operation={operation}"
            ));
        }
    };
    // partition spec の履歴を読む。`partitionSpecs` は spec ID の昇順に並ぶ
    // `{"specId", "fields"}` の配列である。省略した場合は、`partition` を spec 0 だけの
    // 履歴として扱う
    let mut partition_definitions: Vec<Vec<(PartitionTransform, Option<String>)>> = Vec::new();
    if let Some(history) = input
        .to_member("partitionSpecs")
        .map_err(text_error)?
        .optional()
    {
        for (index, entry) in history.to_array().map_err(text_error)?.enumerate() {
            let spec_id: i32 = get(entry, "specId").map_err(text_error)?;
            let expected = i32::try_from(index).map_err(text_error)?;
            if spec_id != expected {
                return Err(format!(
                    "iceberg partition spec ids must be sequential: expected={expected}, actual={spec_id}"
                ));
            }
            let fields = entry
                .to_member("fields")
                .map_err(text_error)?
                .required()
                .map_err(text_error)?;
            partition_definitions.push(parse_partition_definitions(fields)?);
        }
        if partition_definitions.is_empty() {
            return Err(String::from(
                "iceberg partition spec history requires at least one spec",
            ));
        }
    } else {
        partition_definitions.push(parse_partition_definitions(
            member(input, "partition").map_err(text_error)?,
        )?);
    }
    let default_spec_id: i32 = optional(input, "defaultSpecId")
        .map_err(text_error)?
        .unwrap_or(0);
    if default_spec_id < 0
        || usize::try_from(default_spec_id).map_or(true, |id| id >= partition_definitions.len())
    {
        return Err(format!(
            "iceberg default partition spec id is out of range: id={default_spec_id}"
        ));
    }
    let version: i64 = get(input, "version").map_err(text_error)?;
    let mut timestamp_ms: i64 = get(input, "timestampMs").map_err(text_error)?;
    let previous = optional::<String>(input, "previousMetadata")
        .map_err(text_error)?
        .as_deref()
        .map(read_previous)
        .transpose()?;
    let parent_snapshot_id = previous.as_ref().map(|previous| previous.snapshot_id);
    let (fields, table_uuid, next_row_id, fallback) = if let Some(previous) = previous {
        timestamp_ms = timestamp_ms.max(previous.timestamp_ms);
        // データの期限切れと履歴だけの更新は、スキーマを変更せずに manifest を作り直す。
        // 通常の replace は fields を持つので、従来どおりスキーマの互換性を検証する。
        let maintenance = operation == Operation::Delete
            || (operation == Operation::Replace
                && input
                    .to_member("fields")
                    .map_err(text_error)?
                    .optional()
                    .is_none());
        let fallback = if maintenance {
            Some(FileOrigin {
                snapshot_id: previous.snapshot_id,
                sequence_number: version.checked_sub(1).ok_or("invalid iceberg version")?,
                first_row_id: None,
            })
        } else {
            None
        };
        let fields = if maintenance {
            previous.fields
        } else {
            let fields = parse_fields(member(input, "fields").map_err(text_error)?)?;
            if fields != previous.fields
                && (operation != Operation::Replace || !fields_extend(&previous.fields, &fields))
            {
                return Err(String::from(
                    "iceberg schema does not match the previous snapshot",
                ));
            }
            fields
        };
        (fields, previous.table_uuid, previous.next_row_id, fallback)
    } else {
        (
            parse_fields(member(input, "fields").map_err(text_error)?)?,
            get(input, "tableUuid").map_err(text_error)?,
            optional_long(input, "nextRowId")?.unwrap_or(0),
            None,
        )
    };
    // パーティションのソースのカラムは、スキーマと突き合わせて検証する
    let mut partitions = Vec::with_capacity(partition_definitions.len());
    for definitions in &partition_definitions {
        let mut partition_fields = Vec::with_capacity(definitions.len());
        for (transform, column) in definitions {
            partition_fields.push(partition_field_of(&fields, *transform, column.as_deref())?);
        }
        // 同一 spec 内の (source-id, transform) の重複と、時間 transform の数を、
        // metadata.json を組み立てる前に拒否する
        partitions.push(PartitionLayout::try_new(partition_fields).map_err(text_error)?);
    }
    let files: Vec<FileInput> = get::<Vec<JsonValue<'_, '_>>>(input, "files")
        .map_err(text_error)?
        .into_iter()
        .map(|file| FileInput::parse(file, fallback))
        .collect::<Result<_, _>>()?;
    let files: Vec<_> = files.iter().map(FileInput::as_snapshot_file).collect();
    let mut history = Vec::new();
    let mut metadata_log = Vec::new();
    for entry in optional::<Vec<JsonValue<'_, '_>>>(input, "history")
        .map_err(text_error)?
        .unwrap_or_default()
    {
        history.push(parse_history(entry).map_err(text_error)?);
    }
    for entry in optional::<Vec<JsonValue<'_, '_>>>(input, "metadataLog")
        .map_err(text_error)?
        .unwrap_or_default()
    {
        metadata_log.push(parse_log(entry).map_err(text_error)?);
    }
    for entry in optional::<Vec<JsonValue<'_, '_>>>(input, "retainedVersions")
        .map_err(text_error)?
        .unwrap_or_default()
    {
        let metadata: String = get(entry, "metadata").map_err(text_error)?;
        let manifest_list_path: String = get(entry, "manifestListPath").map_err(text_error)?;
        let metadata_path: String = get(entry, "metadataPath").map_err(text_error)?;
        let (snapshot, log) = read_history(&metadata, &manifest_list_path, &metadata_path)?;
        history.push(snapshot);
        metadata_log.push(log);
    }
    let replaced =
        if let Some(replaced) = input.to_member("replaced").map_err(text_error)?.optional() {
            FileTotals {
                files: get(replaced, "fileCount").map_err(text_error)?,
                rows: long(replaced, "rowCount")?,
                bytes: long(replaced, "fileSize")?,
            }
        } else {
            FileTotals::default()
        };
    struct DeleteFileJson {
        relative_path: String,
        size_in_bytes: i64,
        referenced_data_file: String,
        content_offset: i64,
        content_size_in_bytes: i64,
        cardinality: i64,
        partition_start_ms: i64,
        origin: Option<FileOrigin>,
    }
    let delete_inputs: Vec<DeleteFileJson> =
        optional::<Vec<JsonValue<'_, '_>>>(input, "deleteFiles")
            .map_err(text_error)?
            .unwrap_or_default()
            .into_iter()
            .map(|file| {
                Ok(DeleteFileJson {
                    relative_path: get(file, "relativePath").map_err(text_error)?,
                    size_in_bytes: long(file, "sizeInBytes")?,
                    referenced_data_file: get(file, "referencedDataFile").map_err(text_error)?,
                    content_offset: long(file, "contentOffset")?,
                    content_size_in_bytes: long(file, "contentSizeInBytes")?,
                    cardinality: long(file, "cardinality")?,
                    partition_start_ms: long(file, "partitionStartMs")?,
                    origin: optional_long(file, "addedSnapshotId")?
                        .zip(optional_long(file, "dataSequenceNumber")?)
                        .map(|(snapshot_id, sequence_number)| FileOrigin {
                            snapshot_id,
                            sequence_number,
                            first_row_id: None,
                        }),
                })
            })
            .collect::<Result<_, String>>()?;
    let delete_files: Vec<DeleteFileInput<'_>> = delete_inputs
        .iter()
        .map(|file| DeleteFileInput {
            relative_path: &file.relative_path,
            size_in_bytes: file.size_in_bytes,
            referenced_data_file: &file.referenced_data_file,
            content_offset: file.content_offset,
            content_size_in_bytes: file.content_size_in_bytes,
            cardinality: file.cardinality,
            partition_start_ms: file.partition_start_ms,
            origin: file.origin,
        })
        .collect();
    let store_path: String = get(input, "storePath").map_err(text_error)?;
    let table: String = get(input, "table").map_err(text_error)?;
    let schema_id = optional_long(input, "schemaId")?
        .map(|id| {
            i32::try_from(id).map_err(|_| format!("invalid iceberg schema id: schema-id={id}"))
        })
        .transpose()?;
    build_snapshot_with_schema_id(
        &SnapshotInput {
            store_path: &store_path,
            table: &table,
            table_uuid: &table_uuid,
            snapshot_id: get(input, "snapshotId").map_err(text_error)?,
            parent_snapshot_id,
            version,
            timestamp_ms,
            fields: &fields,
            operation,
            partitions: &partitions,
            default_spec_id,
            next_row_id,
            files: &files,
            replaced,
            previous_manifests: &previous_entries,
            properties: &property_pairs,
            delete_files: &delete_files,
            history: &history,
            metadata_log: &metadata_log,
            sync_markers,
        },
        schema_id,
    )
}

/// スキーマが、既存のカラムを変えずに末尾へ追加する形になっているかどうかを返す。
fn fields_extend(previous: &[Field], next: &[Field]) -> bool {
    previous.len() < next.len()
        && previous.iter().zip(next).all(|(old, new)| {
            old.name() == new.name()
                && old.data_type() == new.data_type()
                && old.is_nullable() == new.is_nullable()
        })
}

/// 1 つの partition spec の指定を、transform とソースのカラムの並びにする。
///
/// 指定は 1 つだけでも、配列でもよい。配列の場合は並び順のまま複数フィールドの spec に
/// なる。値 transform のソースのカラムは、スキーマと突き合わせて検証する。
fn parse_partition_definitions(
    input: JsonValue<'_, '_>,
) -> Result<Vec<(PartitionTransform, Option<String>)>, String> {
    let entries: Vec<JsonValue<'_, '_>> = match input.to_array() {
        Ok(array) => array.collect(),
        Err(_) => vec![input],
    };
    let mut definitions = Vec::with_capacity(entries.len());
    for entry in entries {
        let transform: String = get(entry, "transform").map_err(text_error)?;
        let transform = PartitionTransform::from_name(&transform).ok_or_else(|| {
            format!("unsupported iceberg partition transform: partition={transform}")
        })?;
        let column: Option<String> = optional(entry, "column").map_err(text_error)?;
        definitions.push((transform, column));
    }
    if definitions.is_empty() {
        return Err(String::from("a partition spec requires at least one field"));
    }
    Ok(definitions)
}

/// パーティションの指定 1 つを、Iceberg の partition spec のフィールドにする。
///
/// 値 transform のソースはユーザーのカラムでなければならない。identity transform は Int64 か
/// String のカラムを受け付け、bucket / void は Int64 のカラムだけを受け付ける。
/// NULL を許容するカラムも受け付ける (NULL の行は NULL パーティションへ送る)。時間 transform
/// のソースは受け付けた時刻から作る合成カラムだけである。
fn partition_field_of(
    fields: &[Field],
    transform: PartitionTransform,
    column: Option<&str>,
) -> Result<PartitionField, String> {
    match (transform.is_user_column(), column) {
        (true, Some(column)) => {
            let index = fields
                .iter()
                .position(|field| field.name() == column)
                .ok_or_else(|| format!("unknown partition column: column={column}"))?;
            let field = &fields[index];
            // identity transform だけが String のカラムをソースにできる
            let supported = if transform.is_identity() {
                matches!(field.data_type(), DataType::Int64 | DataType::String)
            } else {
                field.data_type() == DataType::Int64
            };
            if !supported {
                return Err(if transform.is_identity() {
                    format!(
                        "partition source column must be int64 or string for the identity transform: column={column}"
                    )
                } else {
                    format!("partition source column must be int64: column={column}")
                });
            }
            let source_id =
                i32::try_from(index + 1).map_err(|_| String::from("too many partition columns"))?;
            Ok(PartitionField::user_column(
                source_id,
                transform,
                field.data_type(),
            ))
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

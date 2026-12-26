//! Iceberg v3 のスナップショット生成とスキーマ照合を JavaScript へ公開する。

use std::collections::BTreeMap;
use std::mem;

use ake::iceberg::manifest::{
    ColumnStatistics, PartitionBounds, PartitionFieldSummary, PartitionValueKind,
};
use ake::iceberg::metadata::{PreviousMetadata, read_history, read_previous};
use ake::iceberg::schema::{
    PartitionField, PartitionLayout, PartitionTransform, ResolvedSchema, resolve_field_ids,
};
use ake::iceberg::{
    DeleteFileInput, FileOrigin, FileTotals, ManifestListEntryOwned, Operation,
    PreviousManifestEntry, SnapshotArtifacts, SnapshotFile, SnapshotInput, build_snapshot_with_ids,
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
            .map_or_default(|(_, bytes)| mem::take(bytes))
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
            .map_or_default(|(_, bytes)| mem::take(bytes))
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
                    o.member("partitionFieldIds", &entry.partition_field_ids)?;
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
    ///
    /// 先頭の行 ID を持たない来歴が残っている場合は例外を投げる。`-1` などの代わりの値を
    /// 返すと、呼び出し側が有効な行 ID と取り違えるためである。
    #[wasm_bindgen(js_name = takeFileOrigins)]
    pub fn take_file_origins(&mut self) -> Result<Vec<i64>, JsError> {
        flatten_origins(mem::take(&mut self.0.origins)).map_err(js_error)
    }
}

/// 保持する版と確定済みファイルの情報から、Iceberg のスナップショットを生成する。
///
/// `request` は境界用の JSON。ファイルのサイズ・行数・行 ID・カラム統計の 64 bit 整数は
/// 10 進文字列で受ける。`sync` は manifest と manifest list に使う 32 バイトである。
/// 不正な入力や Iceberg v3 以外のメタデータを受けたときは例外を投げる。
/// 保守処理 (Delete、または fields のない Replace) で、既存ファイルに `firstRowId` が
/// 無い場合も例外を投げる。既存の行の来歴を捏造しないためである。
#[wasm_bindgen(js_name = icebergSnapshot)]
pub fn iceberg_snapshot(request: &str, sync: &[u8]) -> Result<IcebergArtifacts, JsError> {
    encode_snapshot(request, sync)
        .map(IcebergArtifacts)
        .map_err(js_error)
}

/// カタログにある Iceberg のスキーマと、登録する Parquet のカラム定義を照合する。
///
/// `definitions` はカラム定義の配列を含む JSON である。JSON の形が不正な場合は例外にする。
/// field ID や予約名が Iceberg の規則に合わない定義は、一致しないものとして false を返す。
#[wasm_bindgen(js_name = icebergSchemaMatches)]
pub fn iceberg_schema_matches(metadata: &str, definitions: &str) -> Result<bool, JsError> {
    let stored = read_previous(metadata).map_err(js_error)?;
    let definitions = RawJson::parse(definitions).map_err(js_error)?;
    let schema = parse_schema(definitions.value()).map_err(js_error)?;
    // ID を省略したカラムは保存済みの ID で照合する。末尾追加は同一スキーマではない。
    Ok(schema.fields().len() == stored.schema.fields().len()
        && resolve_field_ids(schema, None, Some(&stored.schema)).is_ok())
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

fn parse_schema(input: JsonValue<'_, '_>) -> Result<Schema, String> {
    let mut fields = Vec::new();
    for column in input.to_array().map_err(text_error)? {
        let name: String = get(column, "name").map_err(text_error)?;
        let kind: String = get(column, "type").map_err(text_error)?;
        let nullable = get(column, "nullable").map_err(text_error)?;
        let field_id = optional::<i32>(column, "id").map_err(text_error)?;
        let data_type = match kind.as_str() {
            "boolean" => DataType::Boolean,
            "int32" => DataType::Int32,
            "int64" => DataType::Int64,
            "float32" => DataType::Float32,
            "float64" => DataType::Float64,
            "binary" => DataType::Binary,
            "string" => DataType::String,
            "timestamp" => DataType::Timestamp,
            "date" => DataType::Date,
            "time" => DataType::Time,
            "variant" => DataType::Variant,
            _ => return Err(format!("unsupported iceberg column type: type={kind}")),
        };
        let field = if nullable {
            Field::nullable(name, data_type)
        } else {
            Field::new(name, data_type)
        };
        fields.push(match field_id {
            Some(id) => field.with_field_id(id),
            None => field,
        });
    }
    Schema::new(fields).map_err(text_error)
}

/// 書き出すスキーマには全カラムの ID を要求し、この段階での採番を防ぐ。
/// 保守処理でスキーマ全体を省略した場合だけ、直前の版をそのまま使う。
fn snapshot_schema(
    input: JsonValue<'_, '_>,
    operation: Operation,
    previous: Option<ResolvedSchema>,
) -> Result<ResolvedSchema, String> {
    let Some(fields) = input.to_member("fields").map_err(text_error)?.optional() else {
        if let Some(previous) = previous
            && matches!(operation, Operation::Delete | Operation::Replace)
            && input
                .to_member("partitionColumnId")
                .map_err(text_error)?
                .optional()
                .is_none()
        {
            return Ok(previous);
        }
        return Err(String::from("iceberg snapshot fields are required"));
    };
    let schema = parse_schema(fields)?;
    crate::table::require_field_ids(&schema)?;
    let partition_column_id = get(input, "partitionColumnId").map_err(text_error)?;
    if operation != Operation::Replace
        && let Some(previous) = &previous
        && schema.fields().len() != previous.fields().len()
    {
        return Err(String::from(
            "iceberg schema does not match the previous snapshot",
        ));
    }
    resolve_field_ids(schema, Some(partition_column_id), previous.as_ref())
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

/// manifest list のパーティションの要約の並びを読む。
fn parse_partition_summaries(
    input: JsonValue<'_, '_>,
) -> Result<Vec<PartitionFieldSummary>, String> {
    let summaries =
        get::<Vec<JsonValue<'_, '_>>>(input, "partitionSummaries").map_err(text_error)?;
    let mut result = Vec::with_capacity(summaries.len());
    for summary in summaries {
        let contains_null = get(summary, "containsNull").map_err(text_error)?;
        let bounds = match optional::<String>(summary, "kind").map_err(text_error)? {
            Some(kind) => Some(parse_partition_bounds_of_kind(summary, &kind)?),
            None => None,
        };
        result.push(PartitionFieldSummary::new(contains_null, bounds));
    }
    Ok(result)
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

fn hex_bytes(value: &str) -> Result<Vec<u8>, String> {
    if !value.len().is_multiple_of(2) {
        return Err(String::from(
            "invalid hexadecimal iceberg column statistics",
        ));
    }
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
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

/// 前の manifest list から引き継ぐ manifest 1 つ分の入力を読む。
fn parse_previous_manifest(
    input: JsonValue<'_, '_>,
    previous: Option<&PreviousMetadata>,
    remote_field_ids: Option<&[i32]>,
) -> Result<ManifestListEntryOwned, String> {
    let partition_spec_id = get(input, "partitionSpecId").map_err(text_error)?;
    let recorded = optional::<Vec<i32>>(input, "partitionFieldIds").map_err(text_error)?;
    let partition_field_ids = if let Some(previous) = previous {
        // 旧形式のローカル記録には ID が無い。新形式でも必ず metadata の記録と照合する。
        let expected = previous.partition_field_ids.get(&partition_spec_id).ok_or_else(|| {
                format!("previous iceberg manifest spec is missing from metadata: spec-id={partition_spec_id}")
            })?;
        if let Some(actual) = recorded {
            if &actual != expected {
                return Err(format!(
                    "previous iceberg partition field ids do not match metadata: spec-id={partition_spec_id}, expected={expected:?}, actual={actual:?}"
                ));
            }
            actual
        } else {
            expected.clone()
        }
    } else {
        // リモートの manifest list には ID が無いため、カタログの照合済みの ID を使う。
        recorded
            .or_else(|| remote_field_ids.map(<[i32]>::to_vec))
            .ok_or_else(|| {
                format!("missing previous iceberg partition field ids: spec-id={partition_spec_id}")
            })?
    };
    Ok(ManifestListEntryOwned {
        content: get(input, "content").map_err(text_error)?,
        partition_spec_id,
        partition_field_ids,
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

/// 保守処理で古い記録の既存ファイルに補う、追加時の情報。
///
/// 直前の版から決められるのはスナップショット ID と sequence number だけである。
/// 先頭の行 ID は直前の版からは決められないため、ここでは補わない。
#[derive(Debug, Clone, Copy)]
struct FallbackOrigin {
    snapshot_id: i64,
    sequence_number: i64,
}

impl FileInput {
    /// ファイル 1 つ分の入力を読む。
    ///
    /// `maintenance` は、既存ファイルの manifest だけを書き直す保守処理 (Delete、または
    /// fields のない Replace) であるかどうか。保守処理では、古い記録の既存ファイルに
    /// `fallback` から追加時のスナップショット ID と sequence number を補う。先頭の行 ID は
    /// 補わない。既存の行の来歴を捏造しないよう、保守処理で既存ファイルに先頭の行 ID が
    /// 無い場合はエラーにする。
    fn parse(
        input: JsonValue<'_, '_>,
        fallback: Option<FallbackOrigin>,
        maintenance: bool,
    ) -> Result<Self, String> {
        let relative_path: String = get(input, "relativePath").map_err(text_error)?;
        let deleted: bool = optional(input, "deleted")
            .map_err(text_error)?
            .unwrap_or(false);
        let rewritten: bool = optional(input, "rewritten")
            .map_err(text_error)?
            .unwrap_or(false);
        let added_snapshot_id: Option<i64> =
            optional(input, "addedSnapshotId").map_err(text_error)?;
        let data_sequence_number: Option<i64> =
            optional(input, "dataSequenceNumber").map_err(text_error)?;
        let first_row_id = optional_long(input, "firstRowId")?;
        // 先頭の行 ID は 0 以上である。負の値をそのまま渡すと、有効な行 ID と取り違える
        if first_row_id.is_some_and(|id| id < 0) {
            return Err(format!(
                "invalid iceberg first row id: path={relative_path}"
            ));
        }
        // 追加時の情報は両方揃っているか、両方無いかのどちらかでなければならない。
        // 片方だけから来歴を作ると、スナップショット ID と sequence number の対応が崩れる
        let explicit = match (added_snapshot_id, data_sequence_number) {
            (Some(snapshot_id), Some(sequence_number)) => Some((snapshot_id, sequence_number)),
            (None, None) => None,
            _ => {
                return Err(format!(
                    "incomplete iceberg file lineage: path={relative_path}"
                ));
            }
        };
        let origin = match (explicit, fallback) {
            (Some((snapshot_id, sequence_number)), _) => Some(FileOrigin {
                snapshot_id,
                sequence_number,
                first_row_id,
            }),
            (None, Some(fallback)) => {
                // fallback は古い記録の既存ファイルにだけ使う。書き直したファイルは
                // この版で作った新しいファイルであり、前の版の来歴を継承してはならない
                if rewritten {
                    return Err(format!(
                        "rewritten iceberg data file cannot use fallback lineage: path={relative_path}"
                    ));
                }
                Some(FileOrigin {
                    snapshot_id: fallback.snapshot_id,
                    sequence_number: fallback.sequence_number,
                    first_row_id,
                })
            }
            (None, None) => None,
        };
        // 保守処理で既存ファイルに先頭の行 ID が無い場合、新しい行 ID を割り当てると
        // 既存の行の来歴が変わる。呼び出し側が来歴を渡すまで受け付けない
        if maintenance && origin.is_some() && first_row_id.is_none() {
            return Err(format!(
                "existing iceberg data file has no first row id: path={relative_path}"
            ));
        }
        // 来歴を持たないファイルに先頭の行 ID だけを渡しても、その値をどの行に
        // 対応させるか決められない。来歴全体を渡すよう求める
        if origin.is_none() && first_row_id.is_some() {
            return Err(format!(
                "iceberg data file has a first row id without lineage: path={relative_path}"
            ));
        }
        Ok(Self {
            relative_path,
            size_in_bytes: long(input, "sizeInBytes")?,
            record_count: long(input, "recordCount")?,
            origin,
            deleted,
            rewritten,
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

/// 残るファイルの来歴を、ファイルごとに `[先頭の行 ID, スナップショット ID, sequence number]`
/// の並びへ直す。
///
/// 先頭の行 ID を持たない来歴は、呼び出し側へ返す値を決められないためエラーにする。
/// `-1` などの代わりの値を入れると、呼び出し側が有効な行 ID と取り違える。
fn flatten_origins(origins: Vec<FileOrigin>) -> Result<Vec<i64>, String> {
    let mut values = Vec::new();
    for origin in origins {
        let first_row_id = origin.first_row_id.ok_or_else(|| {
            format!(
                "iceberg file origin has no first row id: snapshot-id={}, sequence-number={}",
                origin.snapshot_id, origin.sequence_number
            )
        })?;
        values.extend([first_row_id, origin.snapshot_id, origin.sequence_number]);
    }
    Ok(values)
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
    // metadata.json の properties に書く、名前の対応表以外の値を読む
    let properties_text: String = optional::<String>(input, "properties")
        .map_err(text_error)?
        .unwrap_or_else(|| String::from("{}"));
    let properties_json = RawJson::parse(&properties_text).map_err(text_error)?;
    let mut properties: Vec<(String, String)> = Vec::new();
    for (name, value) in properties_json.value().to_object().map_err(text_error)? {
        // JSON 文字列を値に持つ場合もあるため、キーと値をそれぞれ 1 回だけ復号する。
        properties.push((
            name.to_unquoted_string_str()
                .map_err(text_error)?
                .into_owned(),
            value
                .to_unquoted_string_str()
                .map_err(text_error)?
                .into_owned(),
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
    // `partitionSpecs` は spec ID の昇順に並ぶ `{"specId", "fields"}` の配列である。
    let mut partition_definitions: Vec<Vec<(PartitionTransform, Option<String>)>> = Vec::new();
    let partition_field_ids =
        optional::<Vec<i32>>(input, "partitionFieldIds").map_err(text_error)?;
    let history = member(input, "partitionSpecs").map_err(text_error)?;
    for (index, entry) in history.to_array().map_err(text_error)?.enumerate() {
        let spec_id: i32 = get(entry, "specId").map_err(text_error)?;
        let expected = i32::try_from(index).map_err(text_error)?;
        if spec_id != expected {
            return Err(format!(
                "iceberg partition spec ids must be sequential: expected={expected}, actual={spec_id}"
            ));
        }
        let fields = member(entry, "fields").map_err(text_error)?;
        partition_definitions.push(parse_partition_definitions(fields)?);
    }
    if partition_definitions.is_empty() {
        return Err(String::from(
            "iceberg partition spec history requires at least one spec",
        ));
    }
    let default_spec_id: i32 = get(input, "defaultSpecId").map_err(text_error)?;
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
    let previous_manifests_text: String = optional::<String>(input, "previousManifests")
        .map_err(text_error)?
        .unwrap_or_else(|| String::from("[]"));
    let previous_manifests_json = RawJson::parse(&previous_manifests_text).map_err(text_error)?;
    let previous_manifests: Vec<ManifestListEntryOwned> = previous_manifests_json
        .value()
        .to_array()
        .map_err(text_error)?
        .map(|entry| {
            parse_previous_manifest(entry, previous.as_ref(), partition_field_ids.as_deref())
        })
        .collect::<Result<Vec<_>, String>>()?;
    let previous_entries: Vec<PreviousManifestEntry<'_>> = previous_manifests
        .iter()
        .map(PreviousManifestEntry::from)
        .collect();
    let parent_snapshot_id = previous.as_ref().map(|previous| previous.snapshot_id);
    // データの期限切れと履歴だけの更新は、スキーマを変更せずに manifest を作り直す。
    // 通常の replace は fields を持つので、既存カラムの ID と定義が変わらないことを検証する。
    let maintenance = operation == Operation::Delete
        || (operation == Operation::Replace
            && input
                .to_member("fields")
                .map_err(text_error)?
                .optional()
                .is_none());
    let (previous_schema, table_uuid, next_row_id, fallback) = if let Some(previous) = previous {
        timestamp_ms = timestamp_ms.max(previous.timestamp_ms);
        // 保守処理では、古い記録の既存ファイルに追加時のスナップショット ID と
        // sequence number を補う。先頭の行 ID は補わない
        let fallback = if maintenance {
            Some(FallbackOrigin {
                snapshot_id: previous.snapshot_id,
                sequence_number: version.checked_sub(1).ok_or("invalid iceberg version")?,
            })
        } else {
            None
        };
        (
            Some(previous.schema),
            previous.table_uuid,
            previous.next_row_id,
            fallback,
        )
    } else {
        (
            None,
            get(input, "tableUuid").map_err(text_error)?,
            optional_long(input, "nextRowId")?.unwrap_or(0),
            None,
        )
    };
    let schema = snapshot_schema(input, operation, previous_schema)?;
    // パーティションのソースのカラムは、スキーマと突き合わせて検証する
    let mut partitions = Vec::with_capacity(partition_definitions.len());
    for definitions in &partition_definitions {
        let mut partition_fields = Vec::with_capacity(definitions.len());
        for (transform, column) in definitions {
            partition_fields.push(partition_field_of(&schema, *transform, column.as_deref())?);
        }
        // 同一 spec 内の (source-id, transform) の重複と、時間 transform の数を、
        // metadata.json を組み立てる前に拒否する
        partitions.push(PartitionLayout::try_new(partition_fields).map_err(text_error)?);
    }
    let files: Vec<FileInput> = get::<Vec<JsonValue<'_, '_>>>(input, "files")
        .map_err(text_error)?
        .into_iter()
        .map(|file| FileInput::parse(file, fallback, maintenance))
        .collect::<Result<_, _>>()?;
    let files: Vec<_> = files.iter().map(FileInput::as_snapshot_file).collect();
    let mut history = Vec::new();
    let mut metadata_log = Vec::new();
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
    let schema_id = optional(input, "schemaId").map_err(text_error)?;
    build_snapshot_with_ids(
        &SnapshotInput {
            store_path: &store_path,
            table: &table,
            table_uuid: &table_uuid,
            snapshot_id: get(input, "snapshotId").map_err(text_error)?,
            parent_snapshot_id,
            version,
            timestamp_ms,
            schema: &schema,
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
        partition_field_ids.as_deref(),
    )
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
    schema: &ResolvedSchema,
    transform: PartitionTransform,
    column: Option<&str>,
) -> Result<PartitionField, String> {
    match (transform.is_user_column(), column) {
        (true, Some(column)) => {
            let field = schema
                .fields()
                .iter()
                .find(|field| field.name() == column)
                .ok_or_else(|| format!("unknown partition column: column={column}"))?;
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
            Ok(PartitionField::user_column(
                field.field_id(),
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
        (false, None) => Ok(PartitionField::time_with_source_id(
            transform,
            schema.partition_column_id(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::{FallbackOrigin, FileInput, Operation, flatten_origins, snapshot_schema};
    use ake::iceberg::FileOrigin;
    use nojson::RawJson;

    /// 保守処理で読む既存ファイルの JSON に、来歴などの項目を足して読む。
    fn parse_existing_file(
        extra: &str,
        fallback: Option<FallbackOrigin>,
        maintenance: bool,
    ) -> Result<FileInput, String> {
        let text = format!(
            r#"{{"relativePath":"tables/events/p/0/000000.parquet","sizeInBytes":"10","recordCount":"2"{extra}}}"#
        );
        let json = RawJson::parse(&text).expect("テストの JSON は正しい");
        FileInput::parse(json.value(), fallback, maintenance)
    }

    /// 保守処理で先頭の行 ID の無い既存ファイルを受け入れると、assign_row_ids が新しい
    /// 行 ID を割り当て、既存の行の来歴を捏造する。古い記録のファイルはエラーにする。
    #[test]
    fn maintenance_requires_first_row_id_for_existing_files() {
        let fallback = FallbackOrigin {
            snapshot_id: 100,
            sequence_number: 5,
        };
        // 古い記録のように来歴が全く無いファイルは、fallback だけでは受け入れない
        let error = parse_existing_file("", Some(fallback), true)
            .expect_err("先頭の行 ID の無い既存ファイルを受け入れた");
        assert!(
            error.contains("first row id"),
            "エラーが先頭の行 ID の欠落を説明していない: {error}"
        );
        // 追加時の情報だけがあって先頭の行 ID が無いファイルも受け入れない
        let error = parse_existing_file(
            r#","addedSnapshotId":100,"dataSequenceNumber":5"#,
            None,
            true,
        )
        .expect_err("先頭の行 ID の無い既存ファイルを受け入れた");
        assert!(
            error.contains("first row id"),
            "エラーが先頭の行 ID の欠落を説明していない: {error}"
        );
        // 先頭の行 ID があれば、追加時の情報を fallback から補って既存ファイルとして扱う
        let file = parse_existing_file(r#","firstRowId":"10""#, Some(fallback), true)
            .expect("先頭の行 ID があれば古い記録でも保守処理で読める");
        let origin = file.origin.expect("既存ファイルの来歴がある");
        assert_eq!(origin.snapshot_id, 100);
        assert_eq!(origin.sequence_number, 5);
        assert_eq!(origin.first_row_id, Some(10));
    }

    /// fallback は古い既存ファイルにだけ使う。書き直したファイルは新しい出力であり、
    /// 前の版の来歴を継承してはならない。
    #[test]
    fn fallback_lineage_rejects_rewritten_files() {
        let fallback = FallbackOrigin {
            snapshot_id: 100,
            sequence_number: 5,
        };
        let error = parse_existing_file(
            r#","firstRowId":"10","rewritten":true"#,
            Some(fallback),
            true,
        )
        .expect_err("書き直したファイルに fallback の来歴を使った");
        assert!(
            error.contains("fallback"),
            "エラーが fallback を使えない理由を説明していない: {error}"
        );
    }

    /// 追加時の情報の片方だけや、負の先頭の行 ID、来歴の無い先頭の行 ID は受け付けない。
    #[test]
    fn file_lineage_rejects_incomplete_and_invalid_values() {
        for (extra, expected) in [
            (
                r#","addedSnapshotId":100"#,
                "incomplete iceberg file lineage",
            ),
            (
                r#","dataSequenceNumber":5"#,
                "incomplete iceberg file lineage",
            ),
            (
                r#","addedSnapshotId":100,"dataSequenceNumber":5,"firstRowId":"-1""#,
                "invalid iceberg first row id",
            ),
            (r#","firstRowId":"10""#, "first row id without lineage"),
        ] {
            let error =
                parse_existing_file(extra, None, false).expect_err("不正な来歴を受け入れた");
            assert!(
                error.contains(expected),
                "エラーの内容が期待と違う: expected={expected}, actual={error}"
            );
        }
    }

    /// 先頭の行 ID の無い来歴は、`-1` などの代わりの値で返さずにエラーにする。
    #[test]
    fn flatten_origins_rejects_missing_first_row_id() {
        let error = flatten_origins(vec![FileOrigin {
            snapshot_id: 100,
            sequence_number: 5,
            first_row_id: None,
        }])
        .expect_err("先頭の行 ID の無い来歴を返した");
        assert!(
            error.contains("first row id"),
            "エラーが先頭の行 ID の欠落を説明していない: {error}"
        );
        // 先頭の行 ID がある場合は、ファイルごとに 3 つの値を並べて返す
        assert_eq!(
            flatten_origins(vec![FileOrigin {
                snapshot_id: 100,
                sequence_number: 5,
                first_row_id: Some(10),
            }])
            .expect("先頭の行 ID がある"),
            vec![10, 100, 5]
        );
    }

    /// 登録済みの ID を Wasm で採番し直すと、Parquet と metadata の対応が壊れる。
    /// 直前の版から ID を補える場合も、カラム単位の ID の省略は受け付けない。
    #[test]
    fn snapshot_schema_requires_all_ids() {
        let request = RawJson::parse(
            r#"{"fields":[{"name":"n","type":"int64","nullable":false,"id":10}],"partitionColumnId":5}"#,
        ).expect("テストの JSON は正しい");
        let schema = snapshot_schema(request.value(), Operation::Append, None)
            .expect("すべての ID が明示されている");
        assert_eq!(schema.fields()[0].field_id(), 10);
        assert_eq!(schema.partition_column_id(), 5);
        for text in [
            r#"{"fields":[{"name":"n","type":"int64","nullable":false}],"partitionColumnId":5}"#,
            r#"{"fields":[{"name":"n","type":"int64","nullable":false,"id":10}]}"#,
        ] {
            let json = RawJson::parse(text).expect("テストの JSON は正しい");
            for previous in [None, Some(schema.clone())] {
                assert!(
                    snapshot_schema(json.value(), Operation::Replace, previous).is_err(),
                    "ID の一部を省略したスキーマが通った: {text}"
                );
            }
        }
    }

    /// スキーマを省略できるのは直前の版から定義全体を引き継ぐ保守処理だけである。
    #[test]
    fn only_maintenance_can_omit_the_entire_schema() {
        let request = RawJson::parse(
            r#"{"fields":[{"name":"n","type":"int64","nullable":false,"id":10}],"partitionColumnId":5}"#,
        ).expect("テストの JSON は正しい");
        let schema = snapshot_schema(request.value(), Operation::Append, None)
            .expect("すべての ID が明示されている");
        let empty = RawJson::parse("{}").expect("空オブジェクトである");
        let partial = RawJson::parse(r#"{"partitionColumnId":5}"#).expect("テストの JSON は正しい");
        assert!(snapshot_schema(empty.value(), Operation::Append, Some(schema.clone())).is_err());
        for operation in [Operation::Delete, Operation::Replace] {
            assert!(snapshot_schema(empty.value(), operation, None).is_err());
            assert!(snapshot_schema(partial.value(), operation, Some(schema.clone())).is_err());
            assert_eq!(
                snapshot_schema(empty.value(), operation, Some(schema.clone()))
                    .expect("直前の版の ID も含めて引き継ぐ"),
                schema
            );
        }
    }
}

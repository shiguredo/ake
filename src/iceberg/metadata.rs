//! Iceberg v3 の metadata.json を組み立て、保存済みの値を読み取る。
//!
//! 根拠: Apache Iceberg Table Spec の "Table Metadata" 節と "Snapshots" 節。Ake は
//! バージョン 3 のテーブルだけを書き、スナップショットの履歴と metadata-log を持つ。
//! 仕様はバージョン付きだが、将来変更される可能性はある。
//!
//! 保存済みの metadata.json は、次の版を作るために読み直す。行 ID と履歴は 64 bit の
//! 整数のまま扱い、JavaScript の number を経由させない。

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use nojson::{JsonParseError, JsonValueKind, RawJson, RawJsonValue};

use super::FileTotals;
use super::quoted;
use super::schema::parse_fields;
use crate::parquet::schema::Field;

/// Iceberg v3 のテーブルだけを扱うことを確かめる。
const EXPECTED_FORMAT_VERSION: i64 = 3;

/// スナップショットの履歴 1 つ分。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotHistoryEntry {
    /// スナップショットの ID。
    pub snapshot_id: i64,
    /// スナップショットの sequence number。
    pub sequence_number: i64,
    /// スナップショットを作った時刻 (エポックミリ秒)。
    pub timestamp_ms: i64,
    /// manifest list の場所。
    pub manifest_list_path: String,
    /// このスナップショットの先頭の row ID。
    pub first_row_id: i64,
    /// このスナップショットで割り当てた row ID の数の上限。
    pub added_rows: i64,
    /// スナップショットの summary。値はすべて文字列である。
    pub summary: BTreeMap<String, String>,
}

/// 過去の metadata.json の履歴 1 つ分。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataLogEntry {
    /// metadata.json を作った時刻 (エポックミリ秒)。
    pub timestamp_ms: i64,
    /// metadata.json の場所。
    pub metadata_path: String,
}

/// 保存済みの metadata.json から、次の版を作るために必要な値。
#[derive(Debug)]
pub struct PreviousMetadata {
    /// テーブルの UUID。
    pub table_uuid: String,
    /// 次の版で使える next-row-id。
    pub next_row_id: i64,
    /// 現在のスナップショットの ID。
    pub snapshot_id: i64,
    /// 現在のスナップショットを作った時刻 (エポックミリ秒)。
    pub timestamp_ms: i64,
    /// パーティション用のカラムを除いた、ユーザーのカラム定義。
    pub fields: Vec<Field>,
}

/// metadata.json を組み立てるときに渡す内容。
#[derive(Debug)]
pub(crate) struct MetadataInput<'a> {
    /// テーブルの UUID。
    pub(crate) table_uuid: &'a str,
    /// テーブルの場所。
    pub(crate) table_path: &'a str,
    /// スナップショットの ID。
    pub(crate) snapshot_id: i64,
    /// 親になるスナップショットの ID。最初のスナップショットでは `None`。
    pub(crate) parent_snapshot_id: Option<i64>,
    /// スナップショットの sequence number。
    pub(crate) sequence_number: i64,
    /// スナップショットを作った時刻 (エポックミリ秒)。
    pub(crate) timestamp_ms: i64,
    /// このスナップショットの先頭の row ID。
    pub(crate) first_row_id: i64,
    /// このスナップショットで割り当てた row ID の数の上限。
    pub(crate) added_rows: i64,
    /// このスナップショットの後の next-row-id。
    pub(crate) next_row_id: i64,
    /// manifest list の場所。
    pub(crate) manifest_list_path: &'a str,
    /// パーティション用のカラムを含む、最後の field ID。
    pub(crate) last_column_id: usize,
    /// このスナップショットの操作。`append`、`replace`、`delete` のいずれか。
    pub(crate) operation: &'static str,
    /// このスナップショットで追加したファイルの集計。
    pub(crate) added: FileTotals,
    /// このスナップショットで外したファイルの集計。
    pub(crate) deleted: FileTotals,
    /// このスナップショットに残るファイルの集計。
    pub(crate) live: FileTotals,
    /// 保持するスナップショットの履歴。古い順に並べる。
    pub(crate) history: &'a [SnapshotHistoryEntry],
    /// 保持する metadata.json の履歴。古い順に並べる。
    pub(crate) metadata_log: &'a [MetadataLogEntry],
}

/// 文字列の対応表を JSON のオブジェクトにする。
fn write_summary(output: &mut String, summary: &BTreeMap<String, String>) {
    output.push('{');
    for (index, (key, value)) in summary.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str(&quoted(key));
        output.push(':');
        output.push_str(&quoted(value));
    }
    output.push('}');
}

/// 現在のスナップショットの summary を作る。
fn current_summary(input: &MetadataInput<'_>) -> BTreeMap<String, String> {
    let mut summary = BTreeMap::new();
    summary.insert(String::from("operation"), input.operation.to_string());
    summary.insert(
        String::from("added-data-files"),
        input.added.files.to_string(),
    );
    summary.insert(String::from("added-records"), input.added.rows.to_string());
    summary.insert(
        String::from("added-files-size"),
        input.added.bytes.to_string(),
    );
    if input.operation == "replace" || input.operation == "delete" {
        summary.insert(
            String::from("deleted-data-files"),
            input.deleted.files.to_string(),
        );
        summary.insert(
            String::from("deleted-records"),
            input.deleted.rows.to_string(),
        );
        summary.insert(
            String::from("removed-files-size"),
            input.deleted.bytes.to_string(),
        );
    }
    summary.insert(
        String::from("total-data-files"),
        input.live.files.to_string(),
    );
    summary.insert(String::from("total-records"), input.live.rows.to_string());
    summary.insert(
        String::from("total-files-size"),
        input.live.bytes.to_string(),
    );
    summary.insert(String::from("total-delete-files"), String::from("0"));
    summary.insert(String::from("total-position-deletes"), String::from("0"));
    summary.insert(String::from("total-equality-deletes"), String::from("0"));
    summary
}

/// metadata.json のバイト列を作る。
///
/// `schema_json` はパーティション用カラムを含む Iceberg のスキーマ、`partition_fields_json`
/// は partition spec の fields 配列、`name_mapping_json` は名前の対応表である。
pub(crate) fn write_metadata(
    input: &MetadataInput<'_>,
    schema_json: &str,
    partition_fields_json: &str,
    name_mapping_json: &str,
) -> Vec<u8> {
    let mut output = String::new();
    output.push_str("{\"format-version\":3,\"table-uuid\":");
    output.push_str(&quoted(input.table_uuid));
    output.push_str(",\"location\":");
    output.push_str(&quoted(input.table_path));
    output.push_str(&format!(
        ",\"last-sequence-number\":{},\"last-updated-ms\":{},\"last-column-id\":{},\"next-row-id\":{}",
        input.sequence_number, input.timestamp_ms, input.last_column_id, input.next_row_id
    ));
    output.push_str(",\"schemas\":[");
    output.push_str(schema_json);
    output.push_str("],\"current-schema-id\":0,\"partition-specs\":[{\"spec-id\":0,\"fields\":");
    output.push_str(partition_fields_json);
    output.push_str(&format!(
        "}}],\"default-spec-id\":0,\"last-partition-id\":{},\"properties\":{{\"schema.name-mapping.default\":",
        crate::iceberg::schema::PARTITION_FIELD_ID
    ));
    output.push_str(&quoted(name_mapping_json));
    output.push_str("},\"current-snapshot-id\":");
    output.push_str(&input.snapshot_id.to_string());
    output.push_str(",\"snapshots\":[");
    for (index, entry) in input.history.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        write_history_snapshot(&mut output, entry);
    }
    if !input.history.is_empty() {
        output.push(',');
    }
    let summary = current_summary(input);
    output.push_str(&format!(
        "{{\"sequence-number\":{},\"snapshot-id\":{}",
        input.sequence_number, input.snapshot_id
    ));
    if let Some(parent) = input.parent_snapshot_id {
        output.push_str(&format!(",\"parent-snapshot-id\":{parent}"));
    }
    output.push_str(&format!(
        ",\"timestamp-ms\":{},\"first-row-id\":{},\"added-rows\":{},\"summary\":",
        input.timestamp_ms, input.first_row_id, input.added_rows
    ));
    write_summary(&mut output, &summary);
    output.push_str(",\"manifest-list\":");
    output.push_str(&quoted(input.manifest_list_path));
    output.push_str(",\"schema-id\":0}");
    output.push_str("],\"snapshot-log\":[");
    for (index, entry) in input.history.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str(&format!(
            "{{\"timestamp-ms\":{},\"snapshot-id\":{}}}",
            entry.timestamp_ms, entry.snapshot_id
        ));
    }
    if !input.history.is_empty() {
        output.push(',');
    }
    output.push_str(&format!(
        "{{\"timestamp-ms\":{},\"snapshot-id\":{}}}",
        input.timestamp_ms, input.snapshot_id
    ));
    output.push_str("],\"metadata-log\":[");
    for (index, entry) in input.metadata_log.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str(&format!(
            "{{\"timestamp-ms\":{},\"metadata-file\":{}}}",
            entry.timestamp_ms,
            quoted(&entry.metadata_path)
        ));
    }
    output.push_str("],\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"default-sort-order-id\":0,\"refs\":{\"main\":{\"snapshot-id\":");
    output.push_str(&input.snapshot_id.to_string());
    output.push_str(",\"type\":\"branch\"}}}");
    output.into_bytes()
}

/// 履歴のスナップショット 1 つを書く。
fn write_history_snapshot(output: &mut String, entry: &SnapshotHistoryEntry) {
    output.push_str(&format!(
        "{{\"sequence-number\":{},\"snapshot-id\":{},\"timestamp-ms\":{},\"first-row-id\":{},\"added-rows\":{},\"summary\":",
        entry.sequence_number, entry.snapshot_id, entry.timestamp_ms, entry.first_row_id, entry.added_rows
    ));
    write_summary(output, &entry.summary);
    output.push_str(",\"manifest-list\":");
    output.push_str(&quoted(&entry.manifest_list_path));
    output.push_str(",\"schema-id\":0}");
}

/// JSON の値から必須の項目を読む。
fn required<'text, 'raw, Value>(
    value: RawJsonValue<'text, 'raw>,
    key: &str,
    context: &str,
) -> Result<Value, String>
where
    Value: TryFrom<RawJsonValue<'text, 'raw>, Error = JsonParseError>,
{
    let member = value
        .to_member(key)
        .map_err(|error| format!("invalid {context}: {error}"))?;
    member
        .required()
        .and_then(Value::try_from)
        .map_err(|error| format!("invalid {context}: {error}"))
}

/// JSON の値から任意の項目を読む。
fn optional<'text, 'raw, Value>(
    value: RawJsonValue<'text, 'raw>,
    key: &str,
    context: &str,
) -> Result<Option<Value>, String>
where
    Value: TryFrom<RawJsonValue<'text, 'raw>, Error = JsonParseError>,
{
    let member = value
        .to_member(key)
        .map_err(|error| format!("invalid {context}: {error}"))?;
    member
        .optional()
        .map(Value::try_from)
        .transpose()
        .map_err(|error| format!("invalid {context}: {error}"))
}

/// JSON の値から、null を欠落として扱う整数を読む。
fn nullable_i64(
    value: RawJsonValue<'_, '_>,
    key: &str,
    context: &str,
) -> Result<Option<i64>, String> {
    let member = value
        .to_member(key)
        .map_err(|error| format!("invalid {context}: {error}"))?;
    let Some(value) = member.optional() else {
        return Ok(None);
    };
    if matches!(value.kind(), JsonValueKind::Null) {
        return Ok(None);
    }
    value
        .try_into()
        .map(Some)
        .map_err(|error| format!("invalid {context}: {error}"))
}

/// JSON の値から、文字列の対応表を読む。
///
/// 旧版や外部の書き手が、summary の値に文字列以外を入れたり null にしたりしても、
/// 読める要素だけを使って履歴を保つ。読めない summary で版の公開を止めないためである。
fn string_map(
    value: RawJsonValue<'_, '_>,
    key: &str,
    context: &str,
) -> Result<BTreeMap<String, String>, String> {
    let member = value
        .to_member(key)
        .map_err(|error| format!("invalid {context}: {error}"))?;
    let Some(value) = member.optional() else {
        return Ok(BTreeMap::new());
    };
    if matches!(value.kind(), JsonValueKind::Null) {
        return Ok(BTreeMap::new());
    }
    let mut result = BTreeMap::new();
    for (key, item) in value
        .to_object()
        .map_err(|error| format!("invalid {context}: {error}"))?
    {
        let key = key
            .to_unquoted_string_str()
            .map_err(|error| format!("invalid {context}: {error}"))?
            .into_owned();
        if let Ok(text) = <&str>::try_from(item) {
            result.insert(key, text.to_string());
        }
    }
    Ok(result)
}

/// JSON のテキストを読み、Iceberg v3 のオブジェクトであることを確かめる。
fn parse_object<'text>(text: &'text str) -> Result<RawJson<'text>, String> {
    let json =
        RawJson::parse(text).map_err(|error| format!("invalid iceberg metadata: {error}"))?;
    let root = json.value();
    if !matches!(root.kind(), JsonValueKind::Object) {
        return Err(String::from("metadata.json is not an object"));
    }
    let value = root
        .to_member("format-version")
        .ok()
        .and_then(|member| member.optional());
    let actual: Result<i64, String> = value.map_or(Err(String::from("undefined")), |value| {
        value.try_into().map_err(|_error| value.to_string())
    });
    match actual {
        Ok(EXPECTED_FORMAT_VERSION) => Ok(json),
        Ok(actual) => Err(format!(
            "unsupported iceberg format version: expected={EXPECTED_FORMAT_VERSION}, actual={actual}"
        )),
        Err(actual) => Err(format!(
            "unsupported iceberg format version: expected={EXPECTED_FORMAT_VERSION}, actual={actual}"
        )),
    }
}

/// 保存済みの metadata.json から、次の版を作るための値を読み取る。
pub fn read_previous(text: &str) -> Result<PreviousMetadata, String> {
    let json = parse_object(text)?;
    let root = json.value();
    let table_uuid: String = required(root, "table-uuid", "iceberg metadata")?;
    let next_row_id: i64 = required(root, "next-row-id", "iceberg metadata")?;
    let snapshot_id: i64 = required(root, "current-snapshot-id", "iceberg metadata")?;
    let timestamp_ms: i64 = required(root, "last-updated-ms", "iceberg metadata")?;
    let current_schema_id: i64 = required(root, "current-schema-id", "iceberg metadata")?;
    let schemas: Vec<RawJsonValue<'_, '_>> = required(root, "schemas", "iceberg metadata")?;
    let schema = schemas
        .into_iter()
        .find(|schema| {
            let id: Option<i64> = optional(*schema, "schema-id", "iceberg metadata")
                .ok()
                .flatten();
            id == Some(current_schema_id)
        })
        .ok_or_else(|| {
            format!("invalid iceberg metadata: schema is missing: schema-id={current_schema_id}")
        })?;
    let fields = schema
        .to_member("fields")
        .map_err(|error| format!("invalid iceberg schema: {error}"))?
        .required()
        .map_err(|error| format!("invalid iceberg schema: {error}"))?;
    Ok(PreviousMetadata {
        table_uuid,
        next_row_id,
        snapshot_id,
        timestamp_ms,
        fields: parse_fields(fields)?,
    })
}

/// 保存済みの metadata.json から、指定した manifest list を指すスナップショットを読む。
///
/// 戻り値は、履歴に載せるスナップショットと、その metadata.json の履歴である。
pub fn read_history(
    text: &str,
    manifest_list_path: &str,
    metadata_path: &str,
) -> Result<(SnapshotHistoryEntry, MetadataLogEntry), String> {
    let json = parse_object(text)?;
    let root = json.value();
    let snapshots: Vec<RawJsonValue<'_, '_>> = required(root, "snapshots", "iceberg metadata")?;
    let snapshot = snapshots
        .into_iter()
        .find(|snapshot| {
            let path: Option<String> = optional(*snapshot, "manifest-list", "iceberg snapshot")
                .ok()
                .flatten();
            path.as_deref() == Some(manifest_list_path)
        })
        .ok_or_else(|| {
            format!(
                "invalid iceberg metadata: snapshot for manifest list is missing: path={manifest_list_path}"
            )
        })?;
    let snapshot_id: i64 = required(snapshot, "snapshot-id", "iceberg snapshot")?;
    let sequence_number: i64 = required(snapshot, "sequence-number", "iceberg snapshot")?;
    let timestamp_ms: i64 = required(snapshot, "timestamp-ms", "iceberg snapshot")?;
    let first_row_id =
        nullable_i64(snapshot, "first-row-id", "iceberg snapshot")?.unwrap_or_default();
    let added_rows = nullable_i64(snapshot, "added-rows", "iceberg snapshot")?.unwrap_or_default();
    let summary = string_map(snapshot, "summary", "iceberg snapshot")?;
    let last_updated_ms: i64 = required(root, "last-updated-ms", "iceberg metadata")?;
    Ok((
        SnapshotHistoryEntry {
            snapshot_id,
            sequence_number,
            timestamp_ms,
            manifest_list_path: manifest_list_path.to_string(),
            first_row_id,
            added_rows,
            summary,
        },
        MetadataLogEntry {
            timestamp_ms: last_updated_ms,
            metadata_path: metadata_path.to_string(),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        MetadataInput, MetadataLogEntry, SnapshotHistoryEntry, read_history, read_previous,
        write_metadata,
    };
    use crate::iceberg::FileTotals;
    use crate::parquet::schema::{DataType, Field};
    use alloc::collections::BTreeMap;
    use alloc::format;
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;
    use nojson::{RawJson, RawJsonValue};

    /// テスト用の metadata の入力を作る。
    fn input<'a>(
        history: &'a [SnapshotHistoryEntry],
        metadata_log: &'a [MetadataLogEntry],
    ) -> MetadataInput<'a> {
        MetadataInput {
            table_uuid: "00000000-0000-4000-8000-000000000000",
            table_path: "opfs://ake/tables/events",
            snapshot_id: 99,
            parent_snapshot_id: Some(3),
            sequence_number: 99,
            timestamp_ms: 1_700_000_000_099,
            first_row_id: 5,
            added_rows: 2,
            next_row_id: 7,
            manifest_list_path: "opfs://ake/tables/events/metadata/snap-99.avro",
            last_column_id: 2,
            operation: "append",
            added: FileTotals {
                files: 1,
                rows: 2,
                bytes: 10,
            },
            deleted: FileTotals::default(),
            live: FileTotals {
                files: 1,
                rows: 2,
                bytes: 10,
            },
            history,
            metadata_log,
        }
    }

    /// 履歴 1 件分を作る。
    fn history(id: i64) -> SnapshotHistoryEntry {
        let mut summary = BTreeMap::new();
        summary.insert(String::from("operation"), String::from("append"));
        SnapshotHistoryEntry {
            snapshot_id: id,
            sequence_number: id,
            timestamp_ms: 1_700_000_000_000 + id,
            manifest_list_path: format!("opfs://ake/tables/events/metadata/snap-{id}.avro"),
            first_row_id: id * 10,
            added_rows: 1,
            summary,
        }
    }

    /// 書き出した metadata は、現在のスナップショットと履歴を持つ。
    #[test]
    fn write_metadata_has_current_snapshot_and_history() {
        let history = vec![history(2), history(3)];
        let log = vec![MetadataLogEntry {
            timestamp_ms: 1_700_000_000_000,
            metadata_path: String::from("opfs://ake/tables/events/metadata/v1.metadata.json"),
        }];
        let schema = crate::iceberg::schema::schema_json(&[
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ]);
        let partition = crate::iceberg::schema::partition_fields_json(&[
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ]);
        let mapping = crate::iceberg::schema::name_mapping_json(&[
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ]);
        let bytes = write_metadata(&input(&history, &log), &schema, &partition, &mapping);
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        let json = RawJson::parse(text).expect("JSON として読める");
        let root = json.value();
        let current: i64 = root
            .to_member("current-snapshot-id")
            .expect("current-snapshot-id がある")
            .required()
            .expect("current-snapshot-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(current, 99);
        let snapshots: Vec<RawJsonValue<'_, '_>> = root
            .to_member("snapshots")
            .expect("snapshots がある")
            .required()
            .expect("snapshots は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(snapshots.len(), 3);
        let summary = snapshots[2]
            .to_member("summary")
            .expect("summary がある")
            .required()
            .expect("summary は必須である");
        let operation: String = summary
            .to_member("operation")
            .expect("operation がある")
            .required()
            .expect("operation は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!(operation, "append");
    }

    /// 書き出した metadata から、次の版に必要な値と履歴を読み直せる。
    #[test]
    fn read_previous_and_history_round_trip() {
        let history = vec![history(2)];
        let log = vec![MetadataLogEntry {
            timestamp_ms: 1_700_000_000_000,
            metadata_path: String::from("opfs://ake/tables/events/metadata/v1.metadata.json"),
        }];
        let fields = [
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ];
        let bytes = write_metadata(
            &input(&history, &log),
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_fields_json(&fields),
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        let previous = read_previous(text).expect("読み直せる");
        assert_eq!(previous.table_uuid, "00000000-0000-4000-8000-000000000000");
        assert_eq!(previous.next_row_id, 7);
        assert_eq!(previous.snapshot_id, 99);
        assert_eq!(previous.fields, fields);
        let (snapshot, metadata_log) = read_history(
            text,
            "opfs://ake/tables/events/metadata/snap-2.avro",
            "opfs://ake/tables/events/metadata/v1.metadata.json",
        )
        .expect("履歴を読める");
        assert_eq!(snapshot.snapshot_id, 2);
        assert_eq!(snapshot.first_row_id, 20);
        assert_eq!(metadata_log.timestamp_ms, 1_700_000_000_099);
    }

    /// v3 以外の metadata は、v3 として解釈せずに拒否する。
    #[test]
    fn read_previous_rejects_other_format_versions() {
        let error = read_previous(r#"{"format-version":2}"#).expect_err("v2 は拒否する");
        assert!(
            error.starts_with("unsupported iceberg format version: expected=3, actual=2"),
            "実際のエラー: {error}"
        );
        let error = read_previous("{}").expect_err("version が無い");
        assert!(error.contains("unsupported iceberg format version"));
    }

    /// 2^53 を超える next-row-id も、書き出しと読み直しで丸めない。
    #[test]
    fn read_previous_keeps_next_row_id_above_the_safe_integer_range() {
        let fields = [
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ];
        let mut input = input(&[], &[]);
        input.next_row_id = 9_007_199_254_740_993;
        let bytes = write_metadata(
            &input,
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_fields_json(&fields),
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        assert!(
            text.contains("\"next-row-id\":9007199254740993"),
            "書き出した値が丸められている: {text}"
        );
        let previous = read_previous(text).expect("読み直せる");
        assert_eq!(previous.next_row_id, 9_007_199_254_740_993);
    }

    /// 履歴の row ID が null や欠落でも 0 として読み、summary は文字列だけを残す。
    #[test]
    fn read_history_tolerates_missing_row_ids_and_non_string_summary_values() {
        let text = r#"{"format-version":3,"last-updated-ms":5,"snapshots":[{"sequence-number":2,"snapshot-id":10,"timestamp-ms":3,"first-row-id":null,"added-rows":null,"manifest-list":"opfs://ake/x.avro","summary":{"operation":"append","ignored":7,"missing":null}}]}"#;
        let (snapshot, metadata_log) =
            read_history(text, "opfs://ake/x.avro", "opfs://ake/v1.metadata.json")
                .expect("欠落した値があっても読める");
        assert_eq!(snapshot.first_row_id, 0);
        assert_eq!(snapshot.added_rows, 0);
        assert_eq!(snapshot.summary.len(), 1);
        assert_eq!(
            snapshot.summary.get("operation").map(String::as_str),
            Some("append")
        );
        assert_eq!(metadata_log.timestamp_ms, 5);
        assert_eq!(metadata_log.metadata_path, "opfs://ake/v1.metadata.json");
    }

    /// 指定した manifest list を指すスナップショットが無ければ拒否する。
    #[test]
    fn read_history_requires_a_matching_manifest_list() {
        let text = r#"{"format-version":3,"last-updated-ms":5,"snapshots":[{"sequence-number":2,"snapshot-id":10,"timestamp-ms":3,"manifest-list":"opfs://ake/other.avro"}]}"#;
        let error = read_history(text, "opfs://ake/x.avro", "opfs://ake/v1.metadata.json")
            .expect_err("一致するスナップショットが無い");
        assert!(
            error.contains("snapshot for manifest list is missing"),
            "実際のエラー: {error}"
        );
    }

    /// オブジェクトでない JSON は、バージョンの違いではなく不正な metadata として拒否する。
    #[test]
    fn read_previous_rejects_non_object_metadata() {
        let error = read_previous("[]").expect_err("配列は拒否する");
        assert_eq!(error, "metadata.json is not an object");
        let error = read_previous("42").expect_err("数値は拒否する");
        assert_eq!(error, "metadata.json is not an object");
    }

    /// 現在のスナップショットに親のスナップショット ID を書く。
    #[test]
    fn write_metadata_records_the_parent_snapshot() {
        let fields = [Field::new("id", DataType::Int64)];
        let bytes = write_metadata(
            &input(&[], &[]),
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_fields_json(&fields),
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        assert!(
            text.contains("\"parent-snapshot-id\":3"),
            "親がない: {text}"
        );
    }
}

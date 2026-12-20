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

use super::schema::{ResolvedSchema, parse_fields};
use super::{DeleteFileTotals, FileTotals};

/// Iceberg v3 のテーブルだけを扱うことを確かめる。
const EXPECTED_FORMAT_VERSION: i64 = 3;

/// スナップショットの履歴 1 つ分。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotHistoryEntry {
    /// スナップショットの ID。
    pub snapshot_id: i64,
    /// 親のスナップショットの ID。最初のスナップショットでは `None`。
    pub parent_snapshot_id: Option<i64>,
    /// スナップショットの sequence number。
    pub sequence_number: i64,
    /// スナップショットを作った時刻 (エポックミリ秒)。
    pub timestamp_ms: i64,
    /// manifest list の場所。
    pub manifest_list_path: String,
    /// このスナップショットの先頭の row ID。
    ///
    /// 行リネージを導入する前のスナップショットでは `None` である。次の版の metadata に
    /// 書き戻すときも、未割り当てのまま null を書く。
    pub first_row_id: Option<i64>,
    /// このスナップショットで割り当てた row ID の数の上限。
    ///
    /// 行リネージを導入する前のスナップショットでは `None` である。
    pub added_rows: Option<i64>,
    /// スナップショットの summary。値はすべて文字列である。
    pub summary: BTreeMap<String, String>,
    /// このスナップショットが使ったスキーマの ID。
    ///
    /// 次の版の生成時は 0 以上の `i32` に収まり、同じ ID が同じ論理定義を指す必要がある。
    pub schema_id: i64,
    /// このスナップショットが使った確定済みのスキーマ。
    ///
    /// この版の `schema-id` から読み取ったカラムの定義と ID を保ち、`schemas` を組み直す。
    pub schema: ResolvedSchema,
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
    /// パーティション用のカラムを含めた確定済みのスキーマ。
    ///
    /// 次の版でカラムを追加するときは [`crate::iceberg::schema::resolve_field_ids`] の
    /// `previous` に渡す。VARIANT の切り出し定義は Iceberg のスキーマには含まれない。
    pub schema: ResolvedSchema,
    /// 旧形式の manifest 記録でも、作成時の partition field ID を spec ID から復元できる。
    pub partition_field_ids: BTreeMap<i32, Vec<i32>>,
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
    pub(crate) last_column_id: i32,
    /// 現在のスキーマの ID。
    pub(crate) schema_id: i32,
    /// このスナップショットの操作。`append`、`replace`、`delete` のいずれか。
    pub(crate) operation: &'static str,
    /// 保持するスナップショットが使ったスキーマの JSON。古い順に並べる。
    pub(crate) history_schemas: &'a [String],
    /// 新しい書き込みに使う spec の ID。`default-spec-id` に書く。
    pub(crate) default_spec_id: i32,
    /// 履歴のすべてのパーティションのフィールドの、最大の field ID。
    pub(crate) last_partition_id: i32,
    /// このスナップショットで追加したファイルの集計。
    pub(crate) added: FileTotals,
    /// このスナップショットで外したファイルの集計。
    pub(crate) deleted: FileTotals,
    /// このスナップショットに残るファイルの集計。
    pub(crate) live: FileTotals,
    /// このスナップショットが参照する削除ファイルの集計。
    pub(crate) delete_files: DeleteFileTotals,
    /// このスナップショットで追加した削除ファイルの集計。
    pub(crate) added_delete_files: DeleteFileTotals,
    /// 保持するスナップショットの履歴。古い順に並べる。
    pub(crate) history: &'a [SnapshotHistoryEntry],
    /// 保持する metadata.json の履歴。古い順に並べる。
    pub(crate) metadata_log: &'a [MetadataLogEntry],
    /// `properties` に、名前の対応表に加えて書く値。
    pub(crate) properties: &'a [(&'a str, &'a str)],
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
    // 削除ベクターの集計は、データファイルの集計とは別に数える。
    // Ake は position delete だけを使い、equality delete は書かない。
    summary.insert(
        String::from("total-delete-files"),
        input.delete_files.files.to_string(),
    );
    summary.insert(
        String::from("total-position-deletes"),
        input.delete_files.position_deletes.to_string(),
    );
    summary.insert(String::from("total-equality-deletes"), String::from("0"));
    if input.added_delete_files.files > 0 {
        summary.insert(
            String::from("added-delete-files"),
            input.added_delete_files.files.to_string(),
        );
        summary.insert(
            String::from("added-position-deletes"),
            input.added_delete_files.position_deletes.to_string(),
        );
    }
    summary
}

/// metadata.json のバイト列を作る。
///
/// `schema_json` はパーティション用カラムを含む Iceberg のスキーマ、`partition_fields_json`
/// は partition spec の fields 配列、`name_mapping_json` は名前の対応表である。
pub(crate) fn write_metadata(
    input: &MetadataInput<'_>,
    schema_json: &str,
    partition_specs_json: &str,
    name_mapping_json: &str,
) -> Vec<u8> {
    // 生成済みの JSON を、そのまま値として埋め込む
    let schema = RawJson::parse(schema_json).expect("never fails: generated schema JSON");
    let partition_specs =
        RawJson::parse(partition_specs_json).expect("never fails: generated partition specs JSON");
    let summary = current_summary(input);
    let history = input.history;
    let metadata_log = input.metadata_log;
    nojson::json(|f| {
        f.object(|o| {
            o.member("format-version", 3)?;
            o.member("table-uuid", input.table_uuid)?;
            o.member("location", input.table_path)?;
            o.member("last-sequence-number", input.sequence_number)?;
            o.member("last-updated-ms", input.timestamp_ms)?;
            o.member("last-column-id", input.last_column_id)?;
            o.member("next-row-id", input.next_row_id)?;
            o.member(
                "schemas",
                nojson::array(|a| {
                    for history_schema in input.history_schemas {
                        if history_schema.as_str() != schema_json {
                            // 生成済みの JSON を、そのまま値として埋め込む
                            let parsed = RawJson::parse(history_schema)
                                .expect("never fails: generated schema JSON");
                            a.element(&parsed)?;
                        }
                    }
                    a.element(&schema)?;
                    Ok(())
                }),
            )?;
            o.member("current-schema-id", input.schema_id)?;
            // partition spec の履歴を、spec ID の昇順にそのまま書く。古い spec も残すため、
            // 既存のデータファイルを、作成時の spec の意味のまま読める
            o.member("partition-specs", &partition_specs)?;
            o.member("default-spec-id", input.default_spec_id)?;
            o.member("last-partition-id", input.last_partition_id)?;
            o.member(
                "properties",
                nojson::object(|p| {
                    p.member("schema.name-mapping.default", name_mapping_json)?;
                    for (name, value) in input.properties {
                        p.member(*name, *value)?;
                    }
                    Ok(())
                }),
            )?;
            o.member("current-snapshot-id", input.snapshot_id)?;
            o.member(
                "snapshots",
                nojson::array(|a| {
                    for entry in history {
                        a.element(nojson::object(|s| {
                            s.member("sequence-number", entry.sequence_number)?;
                            s.member("snapshot-id", entry.snapshot_id)?;
                            if let Some(parent) = entry.parent_snapshot_id {
                                s.member("parent-snapshot-id", parent)?;
                            }
                            s.member("timestamp-ms", entry.timestamp_ms)?;
                            s.member("first-row-id", entry.first_row_id)?;
                            s.member("added-rows", entry.added_rows)?;
                            s.member("summary", &entry.summary)?;
                            s.member("manifest-list", entry.manifest_list_path.as_str())?;
                            s.member("schema-id", entry.schema_id)
                        }))?;
                    }
                    a.element(nojson::object(|s| {
                        s.member("sequence-number", input.sequence_number)?;
                        s.member("snapshot-id", input.snapshot_id)?;
                        if let Some(parent) = input.parent_snapshot_id {
                            s.member("parent-snapshot-id", parent)?;
                        }
                        s.member("timestamp-ms", input.timestamp_ms)?;
                        s.member("first-row-id", input.first_row_id)?;
                        s.member("added-rows", input.added_rows)?;
                        s.member("summary", &summary)?;
                        s.member("manifest-list", input.manifest_list_path)?;
                        s.member("schema-id", input.schema_id)
                    }))
                }),
            )?;
            o.member(
                "snapshot-log",
                nojson::array(|a| {
                    for entry in snapshot_log_history(history, input.parent_snapshot_id) {
                        a.element(nojson::object(|l| {
                            l.member("timestamp-ms", entry.timestamp_ms)?;
                            l.member("snapshot-id", entry.snapshot_id)
                        }))?;
                    }
                    a.element(nojson::object(|l| {
                        l.member("timestamp-ms", input.timestamp_ms)?;
                        l.member("snapshot-id", input.snapshot_id)
                    }))
                }),
            )?;
            o.member(
                "metadata-log",
                nojson::array(|a| {
                    for entry in metadata_log {
                        a.element(nojson::object(|l| {
                            l.member("timestamp-ms", entry.timestamp_ms)?;
                            l.member("metadata-file", entry.metadata_path.as_str())
                        }))?;
                    }
                    Ok(())
                }),
            )?;
            o.member(
                "sort-orders",
                nojson::array(|a| {
                    a.element(nojson::object(|s| {
                        s.member("order-id", 0)?;
                        s.member("fields", nojson::array(|_| Ok(())))
                    }))
                }),
            )?;
            o.member("default-sort-order-id", 0)?;
            o.member(
                "refs",
                nojson::object(|r| {
                    r.member(
                        "main",
                        nojson::object(|m| {
                            m.member("snapshot-id", input.snapshot_id)?;
                            m.member("type", "branch")
                        }),
                    )
                }),
            )
        })
    })
    .to_string()
    .into_bytes()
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
    // 数値でない値と、範囲外の数値は、どちらもそのまま文字列にして知らせる
    let actual = match value {
        None => String::from("undefined"),
        Some(value) => match i64::try_from(value) {
            Ok(EXPECTED_FORMAT_VERSION) => return Ok(json),
            Ok(actual) => actual.to_string(),
            Err(_) => value.to_string(),
        },
    };
    Err(format!(
        "unsupported iceberg format version: expected={EXPECTED_FORMAT_VERSION}, actual={actual}"
    ))
}

/// 現在の版と保持する版のどちらも、記録された schema ID でスキーマを探す。
fn read_schema(root: RawJsonValue<'_, '_>, schema_id: i64) -> Result<ResolvedSchema, String> {
    let schemas: Vec<RawJsonValue<'_, '_>> = required(root, "schemas", "iceberg metadata")?;
    let mut selected = None;
    for schema in schemas {
        let id: i64 = required(schema, "schema-id", "iceberg metadata")?;
        if id == schema_id && selected.replace(schema).is_some() {
            return Err(format!(
                "invalid iceberg metadata: duplicate schema-id={schema_id}"
            ));
        }
    }
    let schema = selected.ok_or_else(|| {
        format!("invalid iceberg metadata: schema is missing: schema-id={schema_id}")
    })?;
    let schema_type: String = required(schema, "type", "iceberg schema")?;
    if schema_type != "struct" {
        return Err(format!(
            "invalid iceberg schema type: expected=struct, actual={schema_type}"
        ));
    }
    let fields = schema
        .to_member("fields")
        .map_err(|error| format!("invalid iceberg schema: {error}"))?
        .required()
        .map_err(|error| format!("invalid iceberg schema: {error}"))?;
    parse_fields(fields)
}

/// 保存した manifest と照合するために、各 spec のフィールド順で ID を取り出す。
fn read_partition_field_ids(root: RawJsonValue<'_, '_>) -> Result<BTreeMap<i32, Vec<i32>>, String> {
    let specs: Option<Vec<RawJsonValue<'_, '_>>> =
        optional(root, "partition-specs", "iceberg metadata")?;
    let mut result = BTreeMap::new();
    for spec in specs.unwrap_or_default() {
        let spec_id: i32 = required(spec, "spec-id", "iceberg partition spec")?;
        let fields: Vec<RawJsonValue<'_, '_>> = required(spec, "fields", "iceberg partition spec")?;
        let ids = fields
            .into_iter()
            .map(|field| required(field, "field-id", "iceberg partition field"))
            .collect::<Result<Vec<i32>, _>>()?;
        if result.insert(spec_id, ids).is_some() {
            return Err(format!(
                "invalid iceberg metadata: duplicate spec-id={spec_id}"
            ));
        }
    }
    Ok(result)
}

/// 保存済みの metadata.json から、次の版を作るための値を読み取る。
///
/// `current-schema-id` の参照先から、カラム順に依存せず記録された field ID を読み取る。
/// 未指定の ID は補わない。次の場合はエラーを返す。
///
/// - Iceberg v3 の JSON オブジェクトではない、必須項目を読めない、または参照先がない
/// - スキーマが未対応の型を含むか、末尾のカラムが NULL を許容する `timestamptz` 型の
///   `_ake_partition_start` ではない
/// - カラムの名前や ID が [`crate::iceberg::schema::resolve_field_ids`] の条件を満たさない
/// - `last-column-id` がパーティション用カラムを含む最大 field ID と異なる
pub fn read_previous(text: &str) -> Result<PreviousMetadata, String> {
    let json = parse_object(text)?;
    let root = json.value();
    let table_uuid: String = required(root, "table-uuid", "iceberg metadata")?;
    let next_row_id: i64 = required(root, "next-row-id", "iceberg metadata")?;
    let snapshot_id: i64 = required(root, "current-snapshot-id", "iceberg metadata")?;
    let timestamp_ms: i64 = required(root, "last-updated-ms", "iceberg metadata")?;
    let current_schema_id: i64 = required(root, "current-schema-id", "iceberg metadata")?;
    let schema = read_schema(root, current_schema_id)?;
    // Ake はカラムの削除に対応しない。過去に使った ID を再利用しないよう、現在の
    // スキーマからは再現できない最大 ID が記録されている場合も拒否する。
    let recorded: i64 = required(root, "last-column-id", "iceberg metadata")?;
    let maximum = schema.last_column_id();
    if recorded != i64::from(maximum) {
        return Err(format!(
            "invalid iceberg metadata: last-column-id does not match the schema: expected={maximum}, actual={recorded}"
        ));
    }
    Ok(PreviousMetadata {
        table_uuid,
        next_row_id,
        snapshot_id,
        timestamp_ms,
        schema,
        partition_field_ids: read_partition_field_ids(root)?,
    })
}

/// 保存済みの metadata.json から、指定した manifest list を指すスナップショットを読む。
///
/// 戻り値は、履歴に載せるスナップショットと、その metadata.json の履歴である。
/// スキーマは `current-schema-id` ではなく、そのスナップショットの `schema-id` から読む。
/// 過去の版では最大 field ID が現在と異なることがあるため、`last-column-id` とは比較しない。
///
/// Iceberg v3 の JSON オブジェクトではない、指定したスナップショットやそのスキーマがない、
/// 必須項目を読めない、またはカラムの定義や field ID が [`read_previous`] と同じ条件を
/// 満たさない場合はエラーを返す。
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
    let parent_snapshot_id = nullable_i64(snapshot, "parent-snapshot-id", "iceberg snapshot")?;
    let sequence_number: i64 = required(snapshot, "sequence-number", "iceberg snapshot")?;
    let timestamp_ms: i64 = required(snapshot, "timestamp-ms", "iceberg snapshot")?;
    let first_row_id = nullable_i64(snapshot, "first-row-id", "iceberg snapshot")?;
    let added_rows = nullable_i64(snapshot, "added-rows", "iceberg snapshot")?;
    let summary = string_map(snapshot, "summary", "iceberg snapshot")?;
    let schema_id: i64 = required(snapshot, "schema-id", "iceberg snapshot")?;
    let schema = read_schema(root, schema_id)?;
    let last_updated_ms: i64 = required(root, "last-updated-ms", "iceberg metadata")?;
    Ok((
        SnapshotHistoryEntry {
            snapshot_id,
            parent_snapshot_id,
            sequence_number,
            timestamp_ms,
            manifest_list_path: manifest_list_path.to_string(),
            first_row_id,
            added_rows,
            summary,
            schema_id,
            schema,
        },
        MetadataLogEntry {
            timestamp_ms: last_updated_ms,
            metadata_path: metadata_path.to_string(),
        },
    ))
}

/// Iceberg の snapshot-log には、現在の版から親を切れ目なくたどれる範囲だけを載せる。
/// 失効した親より古い版は、版番号での読み取り用に snapshots に残っている場合がある。
fn snapshot_log_history(
    history: &[SnapshotHistoryEntry],
    mut parent: Option<i64>,
) -> &[SnapshotHistoryEntry] {
    let mut start = history.len();
    for entry in history.iter().rev() {
        if parent != Some(entry.snapshot_id) {
            break;
        }
        start -= 1;
        parent = entry.parent_snapshot_id;
    }
    &history[start..]
}

#[cfg(test)]
mod tests {
    use super::{
        MetadataInput, MetadataLogEntry, SnapshotHistoryEntry, read_history, read_previous,
        snapshot_log_history, write_metadata,
    };
    use crate::iceberg::{DeleteFileTotals, FileTotals};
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
            last_column_id: 3,
            schema_id: 0,
            operation: "append",
            history_schemas: &[],
            default_spec_id: 0,
            last_partition_id: 1000,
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
            delete_files: DeleteFileTotals::default(),
            added_delete_files: DeleteFileTotals::default(),
            history,
            metadata_log,
            properties: &[],
        }
    }

    /// 履歴 1 件分を作る。
    fn history(id: i64) -> SnapshotHistoryEntry {
        let mut summary = BTreeMap::new();
        summary.insert(String::from("operation"), String::from("append"));
        SnapshotHistoryEntry {
            snapshot_id: id,
            // 2 番目以降の履歴は、1 つ前の履歴を親にする
            parent_snapshot_id: (id > 2).then_some(id - 1),
            sequence_number: id,
            timestamp_ms: 1_700_000_000_000 + id,
            manifest_list_path: format!("opfs://ake/tables/events/metadata/snap-{id}.avro"),
            first_row_id: Some(id * 10),
            added_rows: Some(1),
            summary,
            schema_id: 0,
            schema: crate::iceberg::schema::test_schema(&[
                Field::new("id", DataType::Int64),
                Field::nullable("label", DataType::String),
            ]),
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
        let partition = crate::iceberg::schema::partition_specs_json(&[
            crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            ),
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
        // 履歴にも親のスナップショット ID が載る。読み手はこれで履歴をたどる
        let parent = snapshots[1]
            .to_member("parent-snapshot-id")
            .expect("parent-snapshot-id がある")
            .required()
            .expect("parent-snapshot-id は必須である");
        let parent: i64 = parent.try_into().expect("整数である");
        assert_eq!(parent, 2);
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

    /// 途中の版が失効しても snapshots には古い版が残るが、時刻指定で参照するログはそこで切れる。
    #[test]
    fn snapshot_log_starts_after_expired_parent() {
        let entries = [history(2), history(4), history(5)];
        let suffix = snapshot_log_history(&entries, Some(5));
        assert_eq!(suffix.len(), 2);
        assert_eq!(suffix[0].snapshot_id, 4);
        // 直前の版も失効した場合は新しい版だけをログに載せる。
        assert!(snapshot_log_history(&entries, Some(6)).is_empty());
    }

    /// 書き出した metadata は、partition spec の履歴と現在の spec ID を持つ。
    #[test]
    fn write_metadata_writes_the_partition_spec_history() {
        let fields = [
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ];
        let partition_specs = crate::iceberg::schema::partition_specs_json(&[
            crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            ),
            crate::iceberg::schema::PartitionLayout::string_identity(2),
        ]);
        let mut metadata_input = input(&[], &[]);
        metadata_input.default_spec_id = 1;
        metadata_input.last_partition_id = 1001;
        let bytes = write_metadata(
            &metadata_input,
            &crate::iceberg::schema::schema_json(&fields),
            &partition_specs,
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let json = RawJson::parse(core::str::from_utf8(&bytes).expect("UTF-8 である"))
            .expect("JSON として読める");
        let specs: Vec<RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(specs.len(), 2, "spec の履歴が 2 つではない");
        let spec_ids: Vec<i64> = specs
            .iter()
            .map(|spec| {
                spec.to_member("spec-id")
                    .expect("spec-id がある")
                    .required()
                    .expect("spec-id は必須である")
                    .try_into()
                    .expect("整数である")
            })
            .collect();
        assert_eq!(spec_ids, vec![0, 1]);
        let field_ids: Vec<Vec<i64>> = specs
            .iter()
            .map(|spec| {
                let fields: Vec<RawJsonValue<'_, '_>> = spec
                    .to_member("fields")
                    .expect("fields がある")
                    .required()
                    .expect("fields は必須である")
                    .try_into()
                    .expect("配列である");
                fields
                    .iter()
                    .map(|field| {
                        field
                            .to_member("field-id")
                            .expect("field-id がある")
                            .required()
                            .expect("field-id は必須である")
                            .try_into()
                            .expect("整数である")
                    })
                    .collect()
            })
            .collect();
        assert_eq!(field_ids, vec![vec![1000], vec![1001]]);
        let default_spec_id: i64 = json
            .value()
            .to_member("default-spec-id")
            .expect("default-spec-id がある")
            .required()
            .expect("default-spec-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(default_spec_id, 1, "現在の spec ID が違う");
        let last_partition_id: i64 = json
            .value()
            .to_member("last-partition-id")
            .expect("last-partition-id がある")
            .required()
            .expect("last-partition-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(last_partition_id, 1001, "最後の partition field ID が違う");
    }

    /// 書き出した metadata は、読み手が必須とするトップレベルの項目を持つ。
    #[test]
    fn write_metadata_has_required_top_level_fields() {
        let fields = [
            Field::new("id", DataType::Int64),
            Field::nullable("label", DataType::String),
        ];
        let mapping = crate::iceberg::schema::name_mapping_json(&fields);
        let bytes = write_metadata(
            &input(&[], &[]),
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_specs_json(&[
                crate::iceberg::schema::PartitionLayout::time(
                    crate::iceberg::schema::PartitionTransform::Hour,
                ),
            ]),
            &mapping,
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        let json = RawJson::parse(text).expect("JSON として読める");
        let root = json.value();
        let version: i64 = root
            .to_member("format-version")
            .expect("format-version がある")
            .required()
            .expect("format-version は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(version, 3);
        let schemas: Vec<RawJsonValue<'_, '_>> = root
            .to_member("schemas")
            .expect("schemas がある")
            .required()
            .expect("schemas は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(schemas.len(), 1);
        let properties: BTreeMap<String, String> = root
            .to_member("properties")
            .expect("properties がある")
            .required()
            .expect("properties は必須である")
            .try_into()
            .expect("文字列の対応表である");
        assert_eq!(
            properties
                .get("schema.name-mapping.default")
                .map(String::as_str),
            Some(mapping.as_str())
        );
        let refs = root
            .to_member("refs")
            .expect("refs がある")
            .required()
            .expect("refs は必須である")
            .to_member("main")
            .expect("main がある")
            .required()
            .expect("main は必須である");
        let snapshot: i64 = refs
            .to_member("snapshot-id")
            .expect("snapshot-id がある")
            .required()
            .expect("snapshot-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(snapshot, 99);
    }

    /// 書き出した metadata から、次の版に必要な値と履歴を読み直せる。
    #[test]
    fn read_previous_and_history_round_trip() {
        let mut history = vec![history(2), history(3)];
        let log = vec![MetadataLogEntry {
            timestamp_ms: 1_700_000_000_000,
            metadata_path: String::from("opfs://ake/tables/events/metadata/v1.metadata.json"),
        }];
        let fields = [
            Field::new("id", DataType::Int64).with_field_id(1),
            Field::nullable("label", DataType::String).with_field_id(2),
        ];
        for entry in &mut history {
            entry.schema_id = i64::from(crate::iceberg::schema::schema_id(&fields));
        }
        let mut metadata_input = input(&history, &log);
        metadata_input.schema_id = crate::iceberg::schema::schema_id(&fields);
        let bytes = write_metadata(
            &metadata_input,
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_specs_json(&[
                crate::iceberg::schema::PartitionLayout::time(
                    crate::iceberg::schema::PartitionTransform::Hour,
                ),
            ]),
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        let previous = read_previous(text).expect("読み直せる");
        assert_eq!(previous.table_uuid, "00000000-0000-4000-8000-000000000000");
        assert_eq!(previous.next_row_id, 7);
        assert_eq!(previous.snapshot_id, 99);
        assert_eq!(previous.partition_field_ids[&0], [1000]);
        assert_eq!(
            previous.schema.partition_column_id(),
            crate::iceberg::schema::PARTITION_COLUMN_ID
        );
        assert_eq!(
            previous.schema,
            crate::iceberg::schema::test_schema(&fields)
        );
        // 追記のみのテーブルでは大きすぎる last-column-id も不正である。現在の最大 ID で
        // 書き戻すと、過去に使われていた ID を新しい列に割り当てかねない。
        for invalid in [2, 4, i64::MAX] {
            let changed = text.replace(
                "\"last-column-id\":3",
                &alloc::format!("\"last-column-id\":{invalid}"),
            );
            let error = read_previous(&changed).expect_err("最大 ID の不一致を拒否する");
            assert!(error.contains("last-column-id"), "実際のエラー: {error}");
        }
        let (snapshot, metadata_log) = read_history(
            text,
            "opfs://ake/tables/events/metadata/snap-3.avro",
            "opfs://ake/tables/events/metadata/v1.metadata.json",
        )
        .expect("履歴を読める");
        assert_eq!(snapshot.snapshot_id, 3);
        assert_eq!(snapshot.schema, previous.schema);
        // 履歴の parent-snapshot-id も読み直せる
        assert_eq!(snapshot.parent_snapshot_id, Some(2));
        assert_eq!(snapshot.first_row_id, Some(30));
        assert_eq!(metadata_log.timestamp_ms, 1_700_000_000_099);
    }

    /// schema ID が曖昧な場合や struct 以外の型が記録されている場合は、先頭の定義を流用しない。
    #[test]
    fn read_previous_rejects_ambiguous_or_non_struct_schemas() {
        let schema = crate::iceberg::schema::schema_json(&[Field::new("id", DataType::Int64)]);
        let id = crate::iceberg::schema::schema_id(&[Field::new("id", DataType::Int64)]);
        let metadata = |schemas: &str| {
            alloc::format!(
                r#"{{"format-version":3,"table-uuid":"00000000-0000-4000-8000-000000000000","last-updated-ms":5,"next-row-id":0,"current-snapshot-id":10,"current-schema-id":{id},"last-column-id":2,"schemas":[{schemas}]}}"#
            )
        };
        read_previous(&metadata(&schema)).expect("単一の struct は読み込める");
        let duplicate = metadata(&alloc::format!("{schema},{schema}"));
        let error = read_previous(&duplicate).expect_err("重複したスキーマ ID は拒否する");
        assert!(error.contains("duplicate"), "実際のエラー: {error}");
        let error = read_previous(&metadata(&schema.replace("struct", "list")))
            .expect_err("struct 以外は拒否する");
        assert!(error.contains("struct"), "実際のエラー: {error}");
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
        input.schema_id = crate::iceberg::schema::schema_id(&fields);
        input.next_row_id = 9_007_199_254_740_993;
        let bytes = write_metadata(
            &input,
            &crate::iceberg::schema::schema_json(&fields),
            &crate::iceberg::schema::partition_specs_json(&[
                crate::iceberg::schema::PartitionLayout::time(
                    crate::iceberg::schema::PartitionTransform::Hour,
                ),
            ]),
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

    /// 履歴の row ID が null や欠落でも、未割り当てのまま読み、summary は文字列だけを残す。
    #[test]
    fn read_history_preserves_missing_row_ids_and_non_string_summary_values() {
        let text = r#"{"format-version":3,"last-updated-ms":5,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":1000000,"name":"_ake_partition_start","required":false,"type":"timestamptz"}]}],"snapshots":[{"sequence-number":2,"snapshot-id":10,"timestamp-ms":3,"first-row-id":null,"added-rows":null,"manifest-list":"opfs://ake/x.avro","summary":{"operation":"append","ignored":7,"missing":null},"schema-id":0}]}"#;
        let (snapshot, metadata_log) =
            read_history(text, "opfs://ake/x.avro", "opfs://ake/v1.metadata.json")
                .expect("欠落した値があっても読める");
        assert_eq!(snapshot.first_row_id, None);
        assert_eq!(snapshot.added_rows, None);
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
            &crate::iceberg::schema::partition_specs_json(&[
                crate::iceberg::schema::PartitionLayout::time(
                    crate::iceberg::schema::PartitionTransform::Hour,
                ),
            ]),
            &crate::iceberg::schema::name_mapping_json(&fields),
        );
        let text = core::str::from_utf8(&bytes).expect("UTF-8 である");
        assert!(
            text.contains("\"parent-snapshot-id\":3"),
            "親がない: {text}"
        );
    }
}

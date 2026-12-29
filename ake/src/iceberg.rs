//! Iceberg v3 のスナップショットを、ファイルの情報から Sans I/O で組み立てる。
//!
//! ファイルの読み書き、時計、乱数、カタログのトランザクションは呼び出し側が担当する。

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use crate::iceberg::schema::ResolvedSchema;
use crate::partition::{PartitionComponent, PartitionKey};
use crate::partition_path::parse_segment_path;

pub mod manifest;
pub mod metadata;
pub mod schema;

use manifest::{
    ColumnStatistics, FileStatus, ManifestDataFile, ManifestList, ManifestListEntry,
    PartitionBounds, PartitionFieldSummary, PartitionValue, PartitionValueKind,
};
use metadata::{MetadataInput, MetadataLogEntry, SnapshotHistoryEntry};

/// 新しいスナップショットの操作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// データファイルを追加する。
    Append,
    /// コンパクションでファイルを置き換える。
    Replace,
    /// 期限切れのパーティションをスナップショットから外す。
    Delete,
}

impl Operation {
    fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Replace => "replace",
            Self::Delete => "delete",
        }
    }
}

/// データファイルの来歴と、割り当て済みの先頭の行 ID。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOrigin {
    /// ファイルが追加されたスナップショットの ID。
    pub snapshot_id: i64,
    /// ファイルが追加されたときの sequence number。
    pub sequence_number: i64,
    /// ファイルの先頭の行 ID。未割り当てなら `None`。
    pub first_row_id: Option<i64>,
}

/// スナップショットの対象になる確定済み Parquet ファイル。
#[derive(Debug)]
pub struct SnapshotFile<'a> {
    /// ストアのルートからの相対パス。パーティションはこのパスから読み取る。
    pub relative_path: &'a str,
    /// ファイルのバイト数。
    pub size_in_bytes: i64,
    /// ファイルに含まれる行数。
    pub record_count: i64,
    /// 以前からあるファイルの来歴。新規ファイルでは `None`。
    pub origin: Option<FileOrigin>,
    /// このスナップショットで外すファイルであるかどうか。
    pub deleted: bool,
    /// 既存の行を書き直したファイルかどうか。
    pub rewritten: bool,
    /// Parquet の Footer から読み取った、field ID ごとの統計情報。
    pub statistics: Option<&'a ColumnStatistics>,
    /// Parquet の行グループの開始オフセット。
    pub split_offsets: Option<&'a [i64]>,
}

/// スナップショットに追加する削除ベクター。
#[derive(Debug)]
pub struct DeleteFileInput<'a> {
    /// Puffin ファイルの、ストアのルートからの相対パス。
    pub relative_path: &'a str,
    /// Puffin ファイルのバイト数。
    pub size_in_bytes: i64,
    /// 削除ベクターが参照するデータファイルの、ストアのルートからの相対パス。
    ///
    /// 古い記録ではストアのルート付きの絶対パスも受け付ける。
    pub referenced_data_file: &'a str,
    /// Puffin ファイル内での削除ベクターの開始オフセット。
    pub content_offset: i64,
    /// Puffin ファイル内での削除ベクターの長さ。
    pub content_size_in_bytes: i64,
    /// 削除する行数。
    pub cardinality: i64,
    /// 参照するデータファイルのパーティション開始時刻。
    pub partition_start_ms: i64,
    /// 以前からある削除ベクターの来歴。新しく追加する場合は `None`。
    pub origin: Option<FileOrigin>,
}

/// スナップショットに含まれる、または置き換えで外れたファイルの集計。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileTotals {
    /// ファイル数。
    pub files: i32,
    /// ファイルに含まれる行数の合計。
    pub rows: i64,
    /// ファイルのバイト数の合計。
    pub bytes: i64,
}

impl FileTotals {
    fn add(&mut self, file: &SnapshotFile<'_>) -> Option<()> {
        self.files = self.files.checked_add(1)?;
        self.rows = self.rows.checked_add(file.record_count)?;
        self.bytes = self.bytes.checked_add(file.size_in_bytes)?;
        Some(())
    }

    fn add_manifest(&mut self, file: &ManifestDataFile<'_>) -> Option<()> {
        self.files = self.files.checked_add(1)?;
        self.rows = self.rows.checked_add(file.record_count)?;
        self.bytes = self.bytes.checked_add(file.size_in_bytes)?;
        Some(())
    }

    fn nonnegative(self) -> bool {
        self.files >= 0 && self.rows >= 0 && self.bytes >= 0
    }
}

/// 削除ファイル (Puffin の削除ベクター) の集計。
///
/// summary の `total-delete-files` や `added-position-deletes` に書く。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeleteFileTotals {
    /// 削除ファイル数。
    pub files: i32,
    /// 削除する行数の合計。
    pub position_deletes: i64,
    /// 削除ファイルのバイト数の合計。
    pub bytes: i64,
}

impl DeleteFileTotals {
    /// 削除ベクター 1 つ分を加える。オーバーフローした場合は `None` を返す。
    fn add(&mut self, file: &DeleteFileInput<'_>) -> Option<()> {
        self.files = self.files.checked_add(1)?;
        self.position_deletes = self.position_deletes.checked_add(file.cardinality)?;
        self.bytes = self.bytes.checked_add(file.size_in_bytes)?;
        Some(())
    }
}

/// 前のスナップショットの manifest list から引き継ぐ、manifest 1 つ分の情報。
#[derive(Debug, Clone)]
pub struct PreviousManifestEntry<'a> {
    pub content: i32,
    /// この manifest が使う partition spec の ID。
    pub partition_spec_id: i32,
    /// この manifest を作ったときの partition field ID。spec のフィールド順に並べる。
    pub partition_field_ids: &'a [i32],
    pub manifest_path: &'a str,
    pub manifest_length: i64,
    pub sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_data_files: i32,
    pub existing_data_files: i32,
    pub deleted_data_files: i32,
    pub added_rows: i64,
    pub existing_rows: i64,
    pub deleted_rows: i64,
    pub min_sequence_number: i64,
    pub first_row_id: Option<i64>,
    /// 含まれるファイルの、パーティションのフィールドごとの要約。
    ///
    /// partition spec のフィールドと同じ並び順であり、空でなければ同じ数だけ並ぶ。
    /// 空の場合は要約を引き継がない。
    pub partition_summaries: Vec<PartitionFieldSummary>,
}

/// 生成した manifest list の、所有するエントリー。次の版へ引き継ぐために返す。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestListEntryOwned {
    pub content: i32,
    /// この manifest が使う partition spec の ID。
    pub partition_spec_id: i32,
    /// 次の版で manifest の再利用を検証するための、spec のフィールド順の partition field ID。
    pub partition_field_ids: Vec<i32>,
    pub manifest_path: String,
    pub manifest_length: i64,
    pub sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_data_files: i32,
    pub existing_data_files: i32,
    pub deleted_data_files: i32,
    pub added_rows: i64,
    pub existing_rows: i64,
    pub deleted_rows: i64,
    pub min_sequence_number: i64,
    pub first_row_id: Option<i64>,
    /// 含まれるファイルの、パーティションのフィールドごとの要約。
    ///
    /// partition spec のフィールドと同じ並び順であり、同じ数だけ並ぶ。
    pub partition_summaries: Vec<PartitionFieldSummary>,
}

/// 生成した manifest の spec と partition field ID を変えず、次の版の入力にする。
impl<'a> From<&'a ManifestListEntryOwned> for PreviousManifestEntry<'a> {
    fn from(entry: &'a ManifestListEntryOwned) -> Self {
        Self {
            content: entry.content,
            partition_spec_id: entry.partition_spec_id,
            partition_field_ids: &entry.partition_field_ids,
            manifest_path: &entry.manifest_path,
            manifest_length: entry.manifest_length,
            sequence_number: entry.sequence_number,
            added_snapshot_id: entry.added_snapshot_id,
            added_data_files: entry.added_data_files,
            existing_data_files: entry.existing_data_files,
            deleted_data_files: entry.deleted_data_files,
            added_rows: entry.added_rows,
            existing_rows: entry.existing_rows,
            deleted_rows: entry.deleted_rows,
            min_sequence_number: entry.min_sequence_number,
            first_row_id: entry.first_row_id,
            partition_summaries: entry.partition_summaries.clone(),
        }
    }
}

/// Iceberg v3 のスナップショットを生成するための入力。
#[derive(Debug)]
pub struct SnapshotInput<'a> {
    /// ストアの OPFS 上での場所。`opfs://` から始まり、末尾に `/` を付けない。
    pub store_path: &'a str,
    /// テーブル名。
    pub table: &'a str,
    /// テーブルの UUID。以前からあるテーブルでは前の版と同じ値を渡す。
    pub table_uuid: &'a str,
    /// 新しいスナップショットの ID。
    pub snapshot_id: i64,
    /// 親になるスナップショットの ID。最初のスナップショットでは `None`。
    pub parent_snapshot_id: Option<i64>,
    /// 新しい版の番号。Iceberg の sequence number にも使う。
    pub version: i64,
    /// スナップショットを作った時刻 (エポックミリ秒)。
    pub timestamp_ms: i64,
    /// Parquet に保存したカラムと同じ ID を使う確定済みのスキーマ。
    ///
    /// [`crate::engine::Engine::table_schema`] の戻り値などを使う。カラムの並びから
    /// ID を再計算しない。パーティション用カラムの ID もこのスキーマから取得する。
    pub schema: &'a ResolvedSchema,
    /// このスナップショットの操作。
    pub operation: Operation,
    /// パーティション spec の履歴。spec ID は添字であり、0 から連番である。
    ///
    /// 古いデータファイルは、パスに書かれた spec ID の spec で読む。
    /// 時間 transform の `source-id` は [`ResolvedSchema::partition_column_id`]、
    /// 値 transform の `source-id` はユーザーカラムの field ID とする。
    pub partitions: &'a [schema::PartitionLayout],
    /// 新しい書き込みに使う spec の ID。metadata.json の `default-spec-id` になる。
    pub default_spec_id: i32,
    /// 新しく行 ID を割り当てる範囲の開始位置。
    pub next_row_id: i64,
    /// ファイルの一覧。削除したもの以外は、新しい版でこの順を維持する。
    pub files: &'a [SnapshotFile<'a>],
    /// コンパクションで置き換えた入力。現在の manifest に載せず、summary に集計を記す。
    pub replaced: FileTotals,
    /// 前のスナップショットの manifest list のエントリー。データ manifest を引き継ぐ。
    pub previous_manifests: &'a [PreviousManifestEntry<'a>],
    /// metadata.json の `properties` に書く値。名前の対応表に加えて書く。
    pub properties: &'a [(&'a str, &'a str)],
    /// このスナップショットで生きている、すべての削除ベクター。
    ///
    /// 前のスナップショットから引き継ぐものも含める。削除 manifest は毎回すべての
    /// 削除ベクターで書き直すため、追加分だけを渡すと前の版の削除が消える。
    pub delete_files: &'a [DeleteFileInput<'a>],
    /// 保持するスナップショットの履歴。古い順に並べる。
    ///
    /// 各版のスキーマと ID は [`metadata::read_history`] などで取得した値を使う。
    pub history: &'a [SnapshotHistoryEntry],
    /// 保持する metadata.json の履歴。古い順に並べる。
    pub metadata_log: &'a [MetadataLogEntry],
    /// manifest と manifest list それぞれの Avro 同期マーカー。
    pub sync_markers: [[u8; 16]; 2],
}

/// 組み立てたスナップショットから得られる各ファイルの内容と、行の来歴。
#[derive(Debug)]
pub struct SnapshotArtifacts {
    /// テーブルの場所。
    pub table_path: String,
    /// metadata.json の場所。
    pub metadata_path: String,
    /// manifest list の場所。
    pub manifest_list_path: String,
    /// manifest の場所。
    pub manifest_path: String,
    /// version-hint.text の場所。
    ///
    /// これは Iceberg の仕様ではなく、カタログを持たない読み手 (DuckDB など) が
    /// 最新版を解決するための慣習である。内容は版番号だけであり、改行を含めない。
    pub version_hint_path: String,
    /// version-hint.text の内容。
    pub version_hint: String,
    /// metadata.json の UTF-8 バイト列。
    pub metadata: Vec<u8>,
    /// manifest list の Avro バイト列。
    pub manifest_list: Vec<u8>,
    /// manifest の Avro バイト列。
    pub manifest: Vec<u8>,
    /// 新しく書いたデータ manifest の (パス, バイト列)。spec ID の昇順に並ぶ。
    ///
    /// spec を変えたテーブルでは、manifest を spec ごとに分けるため複数になる。
    pub manifests: Vec<(String, Vec<u8>)>,
    /// 削除 manifest の場所。削除ベクターが無い場合は `None`。
    pub delete_manifest_path: Option<String>,
    /// 削除 manifest の Avro バイト列。削除ベクターが無い場合は空である。
    pub delete_manifest: Vec<u8>,
    /// 新しく書いた削除 manifest の (パス, バイト列)。spec ID の昇順に並ぶ。
    pub delete_manifests: Vec<(String, Vec<u8>)>,
    /// 生きている入力ファイルの来歴。削除したファイルを除き、入力の順と同じである。
    pub origins: Vec<FileOrigin>,
    /// この版の manifest list のエントリー。次の版へ引き継ぐ。
    pub manifest_entries: Vec<ManifestListEntryOwned>,
}

/// 新しい Iceberg v3 のスナップショットを生成する。
///
/// [`build_snapshot_with_ids`] でスキーマ ID と partition field ID を両方省略した場合と
/// 同じ規則で採番し、履歴との整合性を検証する。カラムの field ID は採番し直さない。
///
/// 不正なファイル、負の行数やバイト数、履歴と重複するスナップショット ID、集計や行 ID
/// のオーバーフロー、操作とファイルの状態の不一致、スキーマや partition spec の不整合は
/// エラーにする。
/// 削除ベクターが生きているデータファイルを参照しない場合、削除ベクターのパーティションや
/// 範囲が参照先と一致しない場合、引き継ぐ manifest list のエントリーが不正な場合も
/// エラーにする。
pub fn build_snapshot(input: &SnapshotInput<'_>) -> Result<SnapshotArtifacts, String> {
    build_snapshot_with_ids(input, None, None)
}

/// スキーマ ID と partition field ID を指定して、
/// 新しい Iceberg v3 のスナップショットを生成する。
///
/// `schema_id` は 0 以上の `i32` とする。省略すると、ユーザーカラムの名前、型、NULL の
/// 許容、並びから正の ID を計算する。カラムの field ID は `input.schema` の値を使う。
///
/// `partition_field_ids` はカラムの ID とは別である。指定する場合は spec が 1 つのときに
/// 限り、フィールドの並びと同じ順、同じ数で、重複しない正の `i32` を渡す。省略すると
/// spec の履歴順に、同じ `source-id` と transform の組には同じ ID を使い、新しい組に
/// 1000 から順に割り当てる。
///
/// [`build_snapshot`] に記載したスキーマと partition spec の不整合には、次の場合を含む。
///
/// - 指定した ID の範囲、個数、重複の条件を満たさない
/// - 時間 transform のソースがパーティション用カラムではない、値 transform のソースが
///   対応する型のユーザーカラムではない、または結果型や bucket 数が不正である
/// - 再利用する manifest の spec が履歴にない、またはその partition field ID が変わった
/// - 保持する版と比べて既存カラムの名前、型、NULL の許容、並び、ID が変わった、
///   またはパーティション用カラムの ID が変わった
/// - 直前の親を保持する場合、その親から新たに追加したカラムの ID が親の最大 ID 以下である
/// - 保持する版のスキーマ ID が 0 以上の `i32` に収まらない、または現在と保持する版を
///   通じて同じスキーマ ID が異なる論理定義を指す
pub fn build_snapshot_with_ids(
    input: &SnapshotInput<'_>,
    schema_id: Option<i32>,
    partition_field_ids: Option<&[i32]>,
) -> Result<SnapshotArtifacts, String> {
    validate_input(input)?;
    schema::validate_partition_layouts(input.partitions, input.schema)?;
    let table_path = format!("{}/tables/{}", input.store_path, input.table);
    let metadata_path = format!("{table_path}/metadata/v{}.metadata.json", input.version);
    let manifest_list_path = format!(
        "{table_path}/metadata/snap-{}-{}-{}.avro",
        input.snapshot_id, input.version, input.table_uuid
    );
    // カタログを持たない読み手が、版を指定せずに最新版を読むためのポインタである
    let version_hint_path = format!("{table_path}/metadata/version-hint.text");

    // partition field ID はテーブル全体で一意でなければならず、同じフィールド (source-id と
    // transform の組) には履歴を通して同じ ID を使う
    let partition_field_ids = if let Some(field_ids) = partition_field_ids {
        if input.partitions.len() != 1 {
            return Err(String::from(
                "iceberg partition field ids are supported only for a single partition spec",
            ));
        }
        schema::partition_field_ids_explicit(input.partitions, alloc::vec![field_ids.to_vec()])?
    } else {
        schema::partition_field_ids(input.partitions)
    };
    validate_previous_manifests(input.previous_manifests, &partition_field_ids)?;
    let default_spec_id = validate_default_spec_id(input.default_spec_id, input.partitions)?;

    let (assigned, mut next_row_id) = assign_row_ids(input)?;
    let resolved = resolve_data_files(input)?;
    let mut added = FileTotals::default();
    let mut deleted = FileTotals::default();
    let mut live = FileTotals::default();
    // 削除ファイルの集計は、summary に書くためデータファイルとは別に数える
    let mut delete_total = DeleteFileTotals::default();
    let mut delete_added = DeleteFileTotals::default();
    // 削除ベクターは、このスナップショットで生きているデータファイルだけを参照し、
    // 参照先のパーティションと整合していなければならない。削除 manifest を書く前に
    // 検証し、書くパーティションの値もここで求めておく。
    let delete_partitions =
        validate_delete_files(input, &resolved.partition_values, &resolved.spec_ids)?;

    // spec ID ごとに manifest を分ける。spec が変わっていると、partition タプルの形も
    // partition spec の ID も異なるため、1 つの manifest に混ぜられない
    let mut manifest_files: Vec<Vec<ManifestDataFile<'_>>> =
        input.partitions.iter().map(|_| Vec::new()).collect();
    let mut origins = Vec::new();
    for ((((file, origin), values), path), &spec_id) in input
        .files
        .iter()
        .zip(assigned)
        .zip(resolved.partition_values)
        .zip(&resolved.paths)
        .zip(&resolved.spec_ids)
    {
        let status = if file.deleted {
            FileStatus::Deleted
        } else if file.rewritten {
            // 書き直したファイルは、既存の行を持つがスナップショットには新しく追加する
            FileStatus::Added
        } else if file.origin.is_some() {
            FileStatus::Existing
        } else {
            FileStatus::Added
        };
        // 集計は追加と削除に分ける。既存ファイルは summary の追加にも削除にも数えない
        match status {
            FileStatus::Added => {
                added
                    .add(file)
                    .ok_or("iceberg file totals exceed their integer range")?;
            }
            FileStatus::Deleted => {
                deleted
                    .add(file)
                    .ok_or("iceberg file totals exceed their integer range")?;
            }
            FileStatus::Existing => {}
        }
        if !file.deleted {
            live.add(file)
                .ok_or("iceberg file totals exceed their integer range")?;
            origins.push(origin);
        }
        // 追記だけのスナップショットは、追加したファイルだけを manifest に書く。
        // ファイルを置き換える・削除するスナップショットは、すべてのファイルを書き直す
        if input.operation != Operation::Append || status != FileStatus::Existing {
            manifest_files[spec_id].push(ManifestDataFile {
                status,
                snapshot_id: if file.deleted || file.rewritten {
                    input.snapshot_id
                } else {
                    origin.snapshot_id
                },
                data_sequence_number: origin.sequence_number,
                // 削除したファイルの行 ID が分からない古い記録では null を書く。delete の
                // manifest は追加ファイルを持たず manifest list の first_row_id も null に
                // なるため、読み手が先行エントリーから値を継承して別の行 ID を割り当てることは
                // ない。根拠: Apache Iceberg Table Spec の "First Row ID Inheritance" 節。
                first_row_id: origin.first_row_id,
                // 削除したファイルは来歴を返さない。生きているファイルだけが
                // 継承後の先頭行 ID を呼び出し側へ返す
                origin_index: if file.deleted {
                    None
                } else {
                    Some(origins.len() - 1)
                },
                path,
                size_in_bytes: file.size_in_bytes,
                record_count: file.record_count,
                partition_values: values
                    .into_iter()
                    .map(|value| match value {
                        DataPartitionValue::Null => None,
                        DataPartitionValue::Value(value) => Some(value),
                    })
                    .collect(),
                statistics: file.statistics,
                split_offsets: file.split_offsets,
                // 新しく追加したファイルは manifest list の先頭行 ID から継承する。
                // 書き直したファイルだけは、元の行 ID を引き継いでいることを示すため
                // 明示する
                explicit_first_row_id: file.rewritten,
                content: 0,
                file_format: "PARQUET",
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            });
        }
    }
    validate_operation_totals(input, added, deleted)?;

    let schema_id = schema_id.unwrap_or_else(|| schema::schema_id(input.schema.fields()));
    if schema_id < 0 {
        return Err(format!("invalid iceberg schema id: schema-id={schema_id}"));
    }
    let schema = schema::schema_json_with_ids(input.schema, schema_id);
    let history_schemas = history_schemas(
        input.history,
        input.parent_snapshot_id,
        input.schema,
        schema_id,
    )?;
    let partition_specs =
        schema::partition_specs_json_with_field_ids(input.partitions, &partition_field_ids);
    let last_partition_id = partition_field_ids
        .last()
        .ok_or("iceberg partition spec history is empty")?;
    let name_mapping = schema::name_mapping_json_with_ids(input.schema);

    // 新しい manifest を spec ごとに書く。データファイルが 1 つも無い場合でも、最新の版が
    // 参照する manifest を 1 つは持つように、現在の spec の空の manifest を書く
    let mut written_spec_ids: Vec<usize> = (0..input.partitions.len())
        .filter(|spec_id| !manifest_files[*spec_id].is_empty())
        .collect();
    if written_spec_ids.is_empty() {
        written_spec_ids.push(default_spec_id);
    }
    // manifest のパスを先に決める。manifest list のエントリーは、このパスを借りる
    let manifest_paths: Vec<String> = written_spec_ids
        .iter()
        .map(|spec_id| {
            format!(
                "{table_path}/metadata/{}-m{spec_id}-{}.avro",
                input.table_uuid, input.snapshot_id
            )
        })
        .collect();
    let mut new_manifest_entries: Vec<ManifestListEntry<'_>> = Vec::new();
    let mut manifests: Vec<(String, Vec<u8>)> = Vec::new();
    for (&spec_id, manifest_path) in written_spec_ids.iter().zip(&manifest_paths) {
        let files = &manifest_files[spec_id];
        let bytes = manifest::write_manifest(
            &schema,
            manifest::PartitionSpecHeader {
                spec: &input.partitions[spec_id],
                spec_id: i32::try_from(spec_id)
                    .map_err(|_| String::from("iceberg spec id is too large"))?,
                field_ids: partition_field_ids.of(spec_id),
            },
            "data",
            files,
            schema_id,
            &input.sync_markers[0],
        )?;
        // この manifest に載るファイル (追加したものと削除したもの) を集計する
        let mut entry_added = FileTotals::default();
        let mut entry_existing = FileTotals::default();
        let mut entry_deleted = FileTotals::default();
        let mut entry_min_sequence_number = input.version;
        let mut entry_summaries = PartitionSummaries::new(input.partitions[spec_id].fields().len());
        for file in files {
            // 仕様の min_sequence_number は、生きているデータファイルと削除ファイルの
            // 最小の data sequence number である。削除したファイルは含めない
            if file.status != FileStatus::Deleted {
                entry_min_sequence_number =
                    entry_min_sequence_number.min(file.data_sequence_number);
            }
            entry_summaries.add(&file.partition_values, file.path)?;
            let totals = match file.status {
                FileStatus::Added => &mut entry_added,
                FileStatus::Existing => &mut entry_existing,
                FileStatus::Deleted => &mut entry_deleted,
            };
            totals
                .add_manifest(file)
                .ok_or("iceberg file totals exceed their integer range")?;
        }
        new_manifest_entries.push(ManifestListEntry {
            content: 0,
            partition_spec_id: i32::try_from(spec_id)
                .map_err(|_| String::from("iceberg spec id is too large"))?,
            manifest_path,
            manifest_length: i64::try_from(bytes.len())
                .map_err(|_| "iceberg manifest is too large")?,
            sequence_number: input.version,
            added_snapshot_id: input.snapshot_id,
            added_data_files: entry_added.files,
            existing_data_files: entry_existing.files,
            deleted_data_files: entry_deleted.files,
            added_rows: entry_added.rows,
            existing_rows: entry_existing.rows,
            deleted_rows: entry_deleted.rows,
            min_sequence_number: entry_min_sequence_number,
            first_row_id: None,
            partition_summaries: entry_summaries.into_summaries(),
        });
        manifests.push((manifest_path.clone(), bytes));
    }
    let mut manifest_entries: Vec<ManifestListEntry<'_>> = if input.operation == Operation::Append {
        // 前の版のデータ manifest は、spec ごとにそのまま manifest list に引き継ぐ。
        // 削除 manifest は毎回すべての削除ベクターで書き直すため、引き継がない
        input
            .previous_manifests
            .iter()
            .filter(|entry| entry.content == 0)
            .map(|entry| ManifestListEntry {
                content: entry.content,
                partition_spec_id: entry.partition_spec_id,
                manifest_path: entry.manifest_path,
                manifest_length: entry.manifest_length,
                sequence_number: entry.sequence_number,
                added_snapshot_id: entry.added_snapshot_id,
                added_data_files: entry.added_data_files,
                existing_data_files: entry.existing_data_files,
                deleted_data_files: entry.deleted_data_files,
                added_rows: entry.added_rows,
                existing_rows: entry.existing_rows,
                deleted_rows: entry.deleted_rows,
                min_sequence_number: entry.min_sequence_number,
                first_row_id: entry.first_row_id,
                partition_summaries: entry.partition_summaries.clone(),
            })
            .collect()
    } else {
        Vec::new()
    };
    let mut next_manifest_first_row_id = input.next_row_id;
    let mut max_next_row_id = next_row_id;
    // 前の版から引き継ぐデータ manifest のうち、先頭行 ID が未割り当てのものに割り当てる。
    // 古い manifest は null の先頭行 ID を持つファイルを含む場合があるため、継承で
    // 割り当てられ得る行 ID の上限まで next-row-id を進める
    for entry in &mut manifest_entries {
        if entry.content != 0 || entry.first_row_id.is_some() {
            continue;
        }
        entry.first_row_id = Some(next_manifest_first_row_id);
        next_manifest_first_row_id = next_manifest_first_row_id
            .checked_add(entry.added_rows)
            .and_then(|value| value.checked_add(entry.existing_rows))
            .ok_or("iceberg row IDs exceed i64")?;
        max_next_row_id = max_next_row_id.max(next_manifest_first_row_id);
    }
    // 新しいデータ manifest にも先頭行 ID を割り当てる。追加したファイルの先頭行 ID は、
    // この値と、同じ manifest の先行する null のファイルの行数から継承される
    for entry in &mut new_manifest_entries {
        entry.first_row_id = Some(next_manifest_first_row_id);
        next_manifest_first_row_id = next_manifest_first_row_id
            .checked_add(entry.added_rows)
            .and_then(|value| value.checked_add(entry.existing_rows))
            .ok_or("iceberg row IDs exceed i64")?;
    }
    // 新しく追加したファイルの来歴を、manifest の継承後の先頭行 ID に合わせる。
    // 呼び出し側はこの値をカタログに記録し、次のコンパクションの来歴に使う
    for (index, &spec_id) in written_spec_ids.iter().enumerate() {
        let entry = &new_manifest_entries[index];
        let mut next = entry
            .first_row_id
            .expect("never fails: every new data manifest has a first row id");
        let mut has_inherited = false;
        for file in &manifest_files[spec_id] {
            if file.status == FileStatus::Added && !file.explicit_first_row_id {
                has_inherited = true;
                let origin_index = file
                    .origin_index
                    .expect("never fails: an added live file has an origin");
                origins[origin_index].first_row_id = Some(next);
                next = next
                    .checked_add(file.record_count)
                    .ok_or("iceberg row IDs exceed i64")?;
            }
        }
        if has_inherited {
            max_next_row_id = max_next_row_id.max(next);
        }
    }
    next_row_id = max_next_row_id;
    manifest_entries.extend(new_manifest_entries);

    // 削除ベクターも、参照するデータファイルの spec ごとに manifest を分ける。
    //
    // manifest list のエントリーは manifest のパスを借りるため、パスとパーティションの
    // 文字列は manifest list を書き終えるまで保持する
    let mut delete_manifests: Vec<(String, Vec<u8>)> = Vec::new();
    let mut delete_files_by_spec: Vec<Vec<ManifestDataFile<'_>>> =
        input.partitions.iter().map(|_| Vec::new()).collect();
    // 削除 manifest のパスは、manifest list を書き終えるまで保持する
    let delete_paths: Vec<Option<String>>;
    if !input.delete_files.is_empty() {
        let delete_full_paths: Vec<String> = input
            .delete_files
            .iter()
            .map(|file| format!("{}/{}", input.store_path, file.relative_path))
            .collect();
        let delete_full_referenced: Vec<String> = input
            .delete_files
            .iter()
            .map(|file| {
                // 参照先のパスは、ストアのルートからの相対パスに正規化してから組み立てる
                format!(
                    "{}/{}",
                    input.store_path,
                    referenced_relative_path(input.store_path, file.referenced_data_file)
                )
            })
            .collect();
        // spec ごとの (追加した削除ファイル数, 既存の削除ファイル数, 追加した削除行数,
        // 既存の削除行数, 最小の sequence number) を集計する
        let mut delete_rows_by_spec: Vec<(i32, i32, i64, i64, i64)> = alloc::vec![
            (0, 0, 0, 0, input.version);
            input.partitions.len()
        ];
        for (index, (file, (spec_id, partition_value))) in
            input.delete_files.iter().zip(delete_partitions).enumerate()
        {
            // 削除ベクターも、参照するデータファイルのパーティションの値をそのまま持つ
            let converted: Vec<Option<PartitionValue>> = partition_value
                .iter()
                .map(|value| match value {
                    DataPartitionValue::Null => None,
                    DataPartitionValue::Value(value) => Some(value.clone()),
                })
                .collect();
            delete_total
                .add(file)
                .ok_or("iceberg delete file totals overflow")?;
            let (status, snapshot_id, data_sequence_number) = match file.origin {
                Some(origin) => {
                    delete_rows_by_spec[spec_id].1 += 1;
                    delete_rows_by_spec[spec_id].4 =
                        delete_rows_by_spec[spec_id].4.min(origin.sequence_number);
                    delete_rows_by_spec[spec_id].3 = delete_rows_by_spec[spec_id]
                        .3
                        .checked_add(file.cardinality)
                        .ok_or("iceberg delete rows exceed i64")?;
                    (
                        FileStatus::Existing,
                        origin.snapshot_id,
                        origin.sequence_number,
                    )
                }
                None => {
                    delete_rows_by_spec[spec_id].0 += 1;
                    delete_rows_by_spec[spec_id].2 = delete_rows_by_spec[spec_id]
                        .2
                        .checked_add(file.cardinality)
                        .ok_or("iceberg delete rows exceed i64")?;
                    delete_added
                        .add(file)
                        .ok_or("iceberg delete file totals overflow")?;
                    (FileStatus::Added, input.snapshot_id, input.version)
                }
            };
            delete_files_by_spec[spec_id].push(ManifestDataFile {
                status,
                snapshot_id,
                data_sequence_number,
                first_row_id: None,
                // 削除ベクターは行 ID を持たない
                origin_index: None,
                path: &delete_full_paths[index],
                size_in_bytes: file.size_in_bytes,
                record_count: file.cardinality,
                partition_values: converted,
                statistics: None,
                split_offsets: None,
                explicit_first_row_id: false,
                content: 1,
                file_format: "puffin",
                referenced_data_file: Some(&delete_full_referenced[index]),
                content_offset: Some(file.content_offset),
                content_size_in_bytes: Some(file.content_size_in_bytes),
            });
        }
        // 削除ベクターがある spec にだけ manifest のパスを割り当てる。パスは spec ID の添字で
        // 引けるようにして、先頭の spec に削除ベクターが無く後続の spec にある場合も、spec と
        // パスを取り違えないようにする
        delete_paths = delete_files_by_spec
            .iter()
            .enumerate()
            .map(|(spec_id, files)| {
                (!files.is_empty()).then(|| {
                    format!(
                        "{table_path}/metadata/{}-d{spec_id}-{}.avro",
                        input.table_uuid, input.snapshot_id
                    )
                })
            })
            .collect();
        let mut delete_entries: Vec<ManifestListEntry<'_>> = Vec::new();
        for (spec_id, files) in delete_files_by_spec.iter().enumerate() {
            if files.is_empty() {
                continue;
            }
            let path = delete_paths[spec_id]
                .as_deref()
                .expect("never fails: every non-empty spec has a manifest path");
            let mut delete_summaries =
                PartitionSummaries::new(input.partitions[spec_id].fields().len());
            for file in files {
                delete_summaries.add(&file.partition_values, file.path)?;
            }
            let bytes = manifest::write_manifest(
                &schema,
                manifest::PartitionSpecHeader {
                    spec: &input.partitions[spec_id],
                    spec_id: i32::try_from(spec_id)
                        .map_err(|_| String::from("iceberg spec id is too large"))?,
                    field_ids: partition_field_ids.of(spec_id),
                },
                "deletes",
                files,
                schema_id,
                &input.sync_markers[0],
            )?;
            let (added_files, existing_files, added_rows, existing_rows, min_sequence_number) =
                delete_rows_by_spec[spec_id];
            delete_entries.push(ManifestListEntry {
                content: 1,
                partition_spec_id: i32::try_from(spec_id)
                    .map_err(|_| String::from("iceberg spec id is too large"))?,
                manifest_path: path,
                manifest_length: i64::try_from(bytes.len())
                    .map_err(|_| "iceberg delete manifest is too large")?,
                sequence_number: input.version,
                added_snapshot_id: input.snapshot_id,
                added_data_files: added_files,
                existing_data_files: existing_files,
                deleted_data_files: 0,
                added_rows,
                existing_rows,
                deleted_rows: 0,
                // 引き継いだ削除ベクターは、追加時点の sequence number を持つ
                min_sequence_number,
                first_row_id: None,
                partition_summaries: delete_summaries.into_summaries(),
            });
            delete_manifests.push((String::from(path), bytes));
        }
        manifest_entries.extend(delete_entries);
    }

    let manifest_entry_records: Vec<ManifestListEntryOwned> = manifest_entries
        .iter()
        .map(|entry| ManifestListEntryOwned {
            content: entry.content,
            partition_spec_id: entry.partition_spec_id,
            partition_field_ids: partition_field_ids
                .of(usize::try_from(entry.partition_spec_id)
                    .expect("never fails: validated partition spec id"))
                .to_vec(),
            manifest_path: String::from(entry.manifest_path),
            manifest_length: entry.manifest_length,
            sequence_number: entry.sequence_number,
            added_snapshot_id: entry.added_snapshot_id,
            added_data_files: entry.added_data_files,
            existing_data_files: entry.existing_data_files,
            deleted_data_files: entry.deleted_data_files,
            added_rows: entry.added_rows,
            existing_rows: entry.existing_rows,
            deleted_rows: entry.deleted_rows,
            min_sequence_number: entry.min_sequence_number,
            first_row_id: entry.first_row_id,
            partition_summaries: entry.partition_summaries.clone(),
        })
        .collect();
    let manifest_list = manifest::write_manifest_list(
        &ManifestList {
            snapshot_id: input.snapshot_id,
            sequence_number: input.version,
            manifests: manifest_entries,
        },
        &input.sync_markers[1],
    );
    let metadata = metadata::write_metadata(
        &MetadataInput {
            table_uuid: input.table_uuid,
            table_path: &table_path,
            snapshot_id: input.snapshot_id,
            parent_snapshot_id: input.parent_snapshot_id,
            sequence_number: input.version,
            timestamp_ms: input.timestamp_ms,
            first_row_id: input.next_row_id,
            added_rows: next_row_id - input.next_row_id,
            next_row_id,
            manifest_list_path: &manifest_list_path,
            last_column_id: input.schema.last_column_id(),
            schema_id,
            operation: input.operation.as_str(),
            history_schemas: &history_schemas,
            default_spec_id: input.default_spec_id,
            last_partition_id,
            added,
            // 置き換えでも、実際に外したファイルの集計を summary に書く
            deleted,
            live,
            delete_files: delete_total,
            added_delete_files: delete_added,
            history: input.history,
            metadata_log: input.metadata_log,
            properties: input.properties,
        },
        &schema,
        &partition_specs,
        &name_mapping,
    );
    let (manifest_path, manifest) = manifests
        .first()
        .cloned()
        .expect("never fails: at least one manifest is written");
    let (delete_manifest_path, delete_manifest) = match delete_manifests.first() {
        Some((path, bytes)) => (Some(path.clone()), bytes.clone()),
        None => (None, Vec::new()),
    };
    Ok(SnapshotArtifacts {
        table_path,
        metadata_path,
        manifest_list_path,
        manifest_path,
        version_hint_path,
        version_hint: format!("{}", input.version),
        metadata,
        manifest_list,
        manifest,
        manifests,
        delete_manifest_path,
        delete_manifest,
        delete_manifests,
        origins,
        manifest_entries: manifest_entry_records,
    })
}

/// 前のスナップショットから引き継ぐ manifest list のエントリーを検証する。
///
/// 同じ spec ID のまま partition field ID を変更すると、再利用する manifest の Avro 定義や、
/// 保持するスナップショットが参照する manifest の定義が新しい metadata と食い違う。
/// Append に限らず、Replace や Delete でも既存 spec の ID は変えてはならない。
///
/// manifest list のエントリーは、manifest の内容を表す集計と来歴を持つ。
/// 不正な値をそのまま引き継ぐと、次の版の manifest list が壊れるため、
/// ここで範囲と整合性を確かめる。
fn validate_previous_manifests(
    previous_manifests: &[PreviousManifestEntry<'_>],
    partition_field_ids: &schema::PartitionFieldIds,
) -> Result<(), String> {
    for entry in previous_manifests {
        if entry.content != 0 && entry.content != 1 {
            return Err(format!(
                "invalid iceberg previous manifest content: path={}, content={}",
                entry.manifest_path, entry.content
            ));
        }
        if entry.manifest_length < 0 {
            return Err(format!(
                "invalid iceberg previous manifest length: path={}, length={}",
                entry.manifest_path, entry.manifest_length
            ));
        }
        if entry.sequence_number <= 0 {
            return Err(format!(
                "invalid iceberg previous manifest sequence number: path={}, sequence-number={}",
                entry.manifest_path, entry.sequence_number
            ));
        }
        if entry.added_snapshot_id <= 0 {
            return Err(format!(
                "invalid iceberg previous manifest snapshot id: path={}, added-snapshot-id={}",
                entry.manifest_path, entry.added_snapshot_id
            ));
        }
        if entry.added_data_files < 0
            || entry.existing_data_files < 0
            || entry.deleted_data_files < 0
        {
            return Err(format!(
                "invalid iceberg previous manifest file counts: path={}",
                entry.manifest_path
            ));
        }
        if entry.added_rows < 0 || entry.existing_rows < 0 || entry.deleted_rows < 0 {
            return Err(format!(
                "invalid iceberg previous manifest row counts: path={}",
                entry.manifest_path
            ));
        }
        if entry.min_sequence_number < 0 || entry.min_sequence_number > entry.sequence_number {
            return Err(format!(
                "invalid iceberg previous manifest min sequence number: path={}, min-sequence-number={}, sequence-number={}",
                entry.manifest_path, entry.min_sequence_number, entry.sequence_number
            ));
        }
        if entry.first_row_id.is_some_and(|id| id < 0) {
            return Err(format!(
                "invalid iceberg previous manifest first row id: path={}, first-row-id={:?}",
                entry.manifest_path, entry.first_row_id
            ));
        }
        // 削除 manifest のファイルは行 ID を持たないため、先頭行 ID を持ってはならない。
        if entry.content == 1 && entry.first_row_id.is_some() {
            return Err(format!(
                "iceberg delete manifest must not have a first row id: path={}, first-row-id={:?}",
                entry.manifest_path, entry.first_row_id
            ));
        }
        let spec_id = entry.partition_spec_id;
        let actual = usize::try_from(spec_id)
            .ok()
            .and_then(|id| partition_field_ids.per_spec().get(id))
            .ok_or_else(|| {
                format!("previous iceberg manifest spec is not in the history: spec-id={spec_id}")
            })?;
        if actual != entry.partition_field_ids {
            return Err(format!(
                "iceberg partition field ids do not match previous manifest: spec-id={spec_id}, expected={:?}, actual={actual:?}",
                entry.partition_field_ids
            ));
        }
        if !entry.partition_summaries.is_empty()
            && entry.partition_summaries.len() != entry.partition_field_ids.len()
        {
            return Err(format!(
                "iceberg partition summaries do not match previous manifest: spec-id={spec_id}, expected={}, actual={}",
                entry.partition_field_ids.len(),
                entry.partition_summaries.len()
            ));
        }
    }
    Ok(())
}

/// 既定の partition spec ID を検証し、spec の履歴の添字に変換して返す。
///
/// 負の ID は `usize` に変換できないため、履歴にない ID と区別して報告する。
fn validate_default_spec_id(
    default_spec_id: i32,
    partitions: &[schema::PartitionLayout],
) -> Result<usize, String> {
    let spec_id = usize::try_from(default_spec_id)
        .map_err(|_| String::from("invalid iceberg default partition spec id"))?;
    partitions
        .get(spec_id)
        .ok_or("iceberg default partition spec id is out of range")?;
    Ok(spec_id)
}

/// 検証して解決したデータファイルの一覧。
struct ResolvedDataFiles {
    /// 入力のデータファイルと同じ順の、パスから求めたパーティションの値。
    partition_values: Vec<Vec<DataPartitionValue>>,
    /// 入力のデータファイルと同じ順の、ストアのルートから見たデータファイルのパス。
    paths: Vec<String>,
    /// 入力のデータファイルと同じ順の、パスに書かれた spec の ID。
    spec_ids: Vec<usize>,
}

/// データファイルのパスとパーティションを解決し、検証する。
///
/// 重複したパス、テーブルに合わないパスや不完全なパス、履歴に無い spec のパス、
/// パーティションの値が spec と合わないパス、int の範囲を超える値を持つパスは
/// エラーにする。検証は入力の順に行い、最初に見つけたエラーを返す。
fn resolve_data_files(input: &SnapshotInput<'_>) -> Result<ResolvedDataFiles, String> {
    let mut seen_paths = BTreeSet::new();
    let mut partition_values = Vec::new();
    let mut paths = Vec::new();
    let mut spec_ids = Vec::new();
    for file in input.files {
        if !seen_paths.insert(file.relative_path) {
            return Err(format!(
                "duplicate iceberg data file: path={}",
                file.relative_path
            ));
        }
        let parsed = parse_segment_path(file.relative_path)
            .filter(|parsed| !parsed.incomplete && parsed.table == input.table)
            .ok_or_else(|| format!("invalid iceberg segment path: path={}", file.relative_path))?;
        // パスに書かれた spec ID から、そのファイルが使った spec を決める。履歴に無い
        // spec ID のファイルは、どのパーティションの値で書くか決められない
        let spec_id = usize::try_from(parsed.partition.spec_id())
            .map_err(|_| String::from("iceberg partition spec id is too large"))?;
        let spec = input.partitions.get(spec_id).ok_or_else(|| {
            format!(
                "iceberg partition spec id is not in the history: path={}",
                file.relative_path
            )
        })?;
        let values = data_partition_values(spec, &parsed.partition).ok_or_else(|| {
            format!(
                "iceberg partition key does not match the partition spec: path={}",
                file.relative_path
            )
        })?;
        // int で書く transform の値は、i32 の範囲に収まらなければならない
        for value in &values {
            if let DataPartitionValue::Value(value) = value
                && value.kind() == PartitionValueKind::Int
                && value
                    .get()
                    .is_some_and(|value| i32::try_from(value).is_err())
            {
                return Err(format!(
                    "iceberg partition value exceeds the int range: path={}",
                    file.relative_path
                ));
            }
        }
        partition_values.push(values);
        paths.push(format!("{}/{}", input.store_path, file.relative_path));
        spec_ids.push(spec_id);
    }
    Ok(ResolvedDataFiles {
        partition_values,
        paths,
        spec_ids,
    })
}

/// 操作と、追加・削除したファイルの集計が一致することを検証する。
///
/// 削除したファイルを manifest に書けるのは delete と replace のときである。
/// 追記だけのスナップショットは、削除を含めない。
fn validate_operation_totals(
    input: &SnapshotInput<'_>,
    added: FileTotals,
    deleted: FileTotals,
) -> Result<(), String> {
    match input.operation {
        Operation::Delete => {
            if deleted.files == 0 && input.delete_files.is_empty() {
                return Err(String::from(
                    "iceberg delete snapshot must remove or mark at least one file",
                ));
            }
            if added.files > 0 {
                return Err(String::from("iceberg delete snapshot must not add files"));
            }
        }
        Operation::Append => {
            if deleted.files > 0 {
                return Err(String::from(
                    "iceberg snapshot operation cannot delete files: only delete snapshots can",
                ));
            }
        }
        // コンパクションでも、出力へ引き継いだ削除ベクターを加えられる
        Operation::Replace => {}
    }
    Ok(())
}

fn validate_input(input: &SnapshotInput<'_>) -> Result<(), String> {
    let mut snapshot_ids = BTreeSet::new();
    snapshot_ids.insert(input.snapshot_id);
    if input.version < 1
        || input.snapshot_id < 1
        || input.timestamp_ms < 0
        || input.next_row_id < 0
        || !input.replaced.nonnegative()
        || (input.operation != Operation::Replace && input.replaced != FileTotals::default())
        || !input
            .history
            .iter()
            .all(|entry| snapshot_ids.insert(entry.snapshot_id))
        || !crate::partition_path::is_valid_name(input.table)
    {
        return Err(String::from("invalid iceberg snapshot input"));
    }
    Ok(())
}

/// 過去のスキーマはハッシュで ID を再計算せず、スナップショットが参照する ID のまま残す。
/// 追記のみのテーブルではどの過去のスキーマも現行の先頭部分と一致するので、同じ schema ID が
/// 同じカラム数を表すこともここで確かめられる。
fn history_schemas(
    history: &[SnapshotHistoryEntry],
    parent_snapshot_id: Option<i64>,
    current: &ResolvedSchema,
    schema_id: i32,
) -> Result<Vec<String>, String> {
    let mut schemas = Vec::new();
    let fields = current.fields();
    let mut lengths = BTreeMap::from([(schema_id, fields.len())]);
    for entry in history {
        let previous = entry.schema.fields();
        let maximum = entry.schema.last_column_id();
        if entry.schema.partition_column_id() != current.partition_column_id()
            || !schema::is_append_only(previous, fields)
            || previous
                .iter()
                .zip(fields)
                .any(|(old, new)| old.field_id() != new.field_id())
            // 旧採番では合成列の ID より小さい列も追加できた。保存済みの列には新しい
            // 採番規則を遡及せず、直前の親を基準に今回追加した列だけを検証する。
            || (Some(entry.snapshot_id) == parent_snapshot_id && fields[previous.len()..]
                .iter()
                .any(|new| new.field_id() <= maximum))
        {
            return Err(format!(
                "iceberg schema does not match the retained snapshot: snapshot-id={}",
                entry.snapshot_id
            ));
        }
        let id = i32::try_from(entry.schema_id)
            .ok()
            .filter(|id| *id >= 0)
            .ok_or_else(|| format!("invalid iceberg schema id: schema-id={}", entry.schema_id))?;
        if let Some(length) = lengths.insert(id, previous.len()) {
            if length != previous.len() {
                return Err(format!(
                    "iceberg schema id is reused by a different schema: schema-id={id}"
                ));
            }
            continue;
        }
        schemas.push(schema::schema_json_with_ids(&entry.schema, id));
    }
    Ok(schemas)
}

/// パスから求めた、データファイルのパーティションの値。
///
/// manifest の partition フィールドは、transform の結果の値のほかに、値 transform のソースが
/// NULL である行のパーティションを null として表せる。この 2 つを `Option<PartitionValue>` の
/// `None` だけで表すと、値の型と NULL の区別が読み取りにくくなるため、列挙子で区別する。
#[derive(Debug, Clone, PartialEq, Eq)]
enum DataPartitionValue {
    /// 値 transform のソースが NULL である行のパーティション。manifest には null を書く。
    Null,
    /// transform の結果のパーティションの値。
    Value(PartitionValue),
}

/// manifest list に書く、パーティションのフィールドごとの要約を集計する。
///
/// フィールドごとに、NULL のパーティションを含むかどうかと、NULL でない値の範囲を持つ。
/// フィールドの数は partition spec のフィールドの数と同じである。
#[derive(Debug)]
struct PartitionSummaries {
    /// フィールドごとの、NULL のパーティションを含むかどうか。
    contains_null: Vec<bool>,
    /// フィールドごとの、値の最小値と最大値。
    bounds: Vec<Option<(PartitionValue, PartitionValue)>>,
}

impl PartitionSummaries {
    /// フィールドの数から、空の要約を作る。
    fn new(field_count: usize) -> Self {
        Self {
            contains_null: alloc::vec![false; field_count],
            bounds: alloc::vec![None; field_count],
        }
    }

    /// 1 ファイル分のパーティション値を加える。
    ///
    /// NULL と void transform の値は、境界ではなく `contains_null` で表す。
    fn add(&mut self, values: &[Option<PartitionValue>], path: &str) -> Result<(), String> {
        debug_assert_eq!(
            values.len(),
            self.bounds.len(),
            "never happens: the partition values match the partition spec"
        );
        for (index, value) in values.iter().enumerate() {
            match value {
                None => self.contains_null[index] = true,
                Some(value) => {
                    // void transform の値は常に NULL であるため、contains_null を真にする
                    if *value == PartitionValue::Void {
                        self.contains_null[index] = true;
                    }
                    let bounds = &mut self.bounds[index];
                    *bounds = Some(match bounds.take() {
                        None => (value.clone(), value.clone()),
                        Some((minimum, maximum)) => {
                            let mixed = || {
                                format!("iceberg manifest mixes partition value types: path={path}")
                            };
                            let minimum = minimum.minimum(value.clone()).ok_or_else(mixed)?;
                            let maximum = maximum.maximum(value.clone()).ok_or_else(mixed)?;
                            (minimum, maximum)
                        }
                    });
                }
            }
        }
        Ok(())
    }

    /// フィールドごとの要約にする。
    fn into_summaries(self) -> Vec<PartitionFieldSummary> {
        self.bounds
            .into_iter()
            .zip(self.contains_null)
            .map(|(bounds, contains_null)| {
                PartitionFieldSummary::new(
                    contains_null,
                    bounds.and_then(|(minimum, maximum)| PartitionBounds::new(minimum, maximum)),
                )
            })
            .collect()
    }
}

/// パーティションキーから、manifest に書くパーティション値を求める。
///
/// 戻り値は partition spec のフィールドの並び順であり、フィールドの数と同じ数だけ並ぶ。
/// transform とキーの種類が合わない場合と、コンポーネントの数がフィールドの数と違う場合は
/// `None` を返す。時間 transform と bucket transform は `int`、Int64 の identity transform は
/// `long`、String の identity transform は `string`、void transform は null になる。
fn data_partition_values(
    partition: &schema::PartitionLayout,
    key: &PartitionKey,
) -> Option<Vec<DataPartitionValue>> {
    let components = key.components();
    if components.len() != partition.fields().len() {
        return None;
    }
    components
        .iter()
        .zip(partition.fields())
        .map(|(component, field)| data_partition_value(field, component))
        .collect()
}

/// パーティションのフィールド 1 つ分の、manifest に書く値を求める。
fn data_partition_value(
    field: &schema::PartitionField,
    component: &PartitionComponent,
) -> Option<DataPartitionValue> {
    // NULL の行は transform を適用しないため、NULL パーティションを取り得る transform だけが
    // このコンポーネントを持つ。void transform のコンポーネントは常に Void であり、NULL には
    // ならない
    if component.is_null() {
        return field
            .has_null_partition()
            .then_some(DataPartitionValue::Null);
    }
    let value = match (field.transform, component) {
        (schema::PartitionTransform::Identity, PartitionComponent::Identity(value)) => {
            PartitionValue::Long(*value)
        }
        (schema::PartitionTransform::Identity, PartitionComponent::StringIdentity(value)) => {
            PartitionValue::Str(value.clone())
        }
        (schema::PartitionTransform::Bucket(buckets), PartitionComponent::Bucket(value)) => {
            // パスに書かれた値が、spec の bucket の数に収まっていることを確かめる
            if *value >= buckets {
                return None;
            }
            PartitionValue::Int(i64::from(*value))
        }
        (schema::PartitionTransform::Void, PartitionComponent::Void) => PartitionValue::Void,
        (transform, PartitionComponent::TimeWindow(partition_start_ms)) if transform.is_time() => {
            // パスに書かれた開始時刻は、transform のウィンドウの開始時刻でなければならない。
            // ウィンドウの中間の時刻を受け付けると、同じパーティションを表すパスが複数でき、
            // パスからパーティションの値を一意に復元できなくなる
            if transform.time_window_start(*partition_start_ms) != Some(*partition_start_ms) {
                return None;
            }
            let partition_start_ms = i64::try_from(*partition_start_ms).ok()?;
            PartitionValue::Int(transform.time_value(partition_start_ms)?)
        }
        _ => return None,
    };
    // パスから作った値の型が partition spec の型と合わなければ拒否する。Int64 の identity
    // transform のテーブルに String のパスが混ざるなど、パーティションの種類を変えた
    // ストアを、型を取り違えたまま公開しないためである
    (value.kind() == field.value_kind()).then_some(DataPartitionValue::Value(value))
}

/// 削除ベクターが参照するデータファイルのパスから、ストアのルートからの相対パスを取り出す。
///
/// `referenced_data_file` は相対パスを想定するが、古い記録にはストアのルートからの
/// 絶対パスが入っている場合がある。ストアのルートの接頭辞が付いていれば取り除く。
fn referenced_relative_path<'a>(store_path: &str, referenced_data_file: &'a str) -> &'a str {
    referenced_data_file
        .strip_prefix(store_path)
        .and_then(|path| path.strip_prefix('/'))
        .unwrap_or(referenced_data_file)
}

/// 削除ベクターが属するパーティションの値を求める。
///
/// 削除ベクターは、参照するデータファイルと同じパーティションに属する。参照先のパスから
/// パーティションキーを復元できる場合は、それを transform に通す。パスから復元できない
/// 古い記録だけ、記録してあるパーティションの開始時刻を時間 transform に通す。
/// 参照先が NULL のパーティションにある場合、戻り値は [`DataPartitionValue::Null`] である。
fn delete_partition_values(
    input: &SnapshotInput<'_>,
    file: &DeleteFileInput<'_>,
) -> Result<(usize, Vec<DataPartitionValue>), String> {
    let relative = referenced_relative_path(input.store_path, file.referenced_data_file);
    // 参照するデータファイルのパスから、そのファイルが使った spec ID とパーティションの値を
    // 復元する。削除ベクターは、参照するデータファイルと同じ spec の manifest に載せる
    if let Some(parsed) = parse_segment_path(relative) {
        let spec_id = usize::try_from(parsed.partition.spec_id()).map_err(|_| {
            format!(
                "cannot determine the partition of the iceberg deletion vector: path={}",
                file.relative_path
            )
        })?;
        if let Some(spec) = input.partitions.get(spec_id)
            && let Some(values) = data_partition_values(spec, &parsed.partition)
        {
            return Ok((spec_id, values));
        }
    }
    // パスから復元できない古い記録は、現在の spec が時間 transform 1 フィールドのときだけ、
    // 記録してある開始時刻から値を求められる
    let default_spec_id = usize::try_from(input.default_spec_id)
        .map_err(|_| String::from("invalid iceberg default partition spec id"))?;
    if let Some(field) = input
        .partitions
        .get(default_spec_id)
        .and_then(|spec| spec.single())
        && field.transform.is_time()
        && let Some(value) = field.transform.time_value(file.partition_start_ms)
    {
        return Ok((
            default_spec_id,
            alloc::vec![DataPartitionValue::Value(PartitionValue::Int(value))],
        ));
    }
    Err(format!(
        "cannot determine the partition of the iceberg deletion vector: path={}",
        file.relative_path
    ))
}

/// 削除ベクターの入力が、このスナップショットのデータファイルと整合することを検証する。
///
/// 戻り値は削除ベクターごとの、属する spec ID と manifest に書くパーティションの値である。
/// `partition_values` と `spec_ids` は `input.files` と同じ順の、データファイルの
/// パーティションの値と spec ID である。
fn validate_delete_files(
    input: &SnapshotInput<'_>,
    partition_values: &[Vec<DataPartitionValue>],
    spec_ids: &[usize],
) -> Result<Vec<(usize, Vec<DataPartitionValue>)>, String> {
    if input.delete_files.is_empty() {
        return Ok(Vec::new());
    }
    // 参照先にできるのは、このスナップショットで生きているデータファイルだけである。
    // 相対パスで引けるようにしておき、削除されたファイルを参照した場合は区別して報告する
    let mut live: BTreeMap<&str, (&[DataPartitionValue], usize, i64)> = BTreeMap::new();
    let mut deleted_paths: BTreeSet<&str> = BTreeSet::new();
    for ((file, values), &spec_id) in input.files.iter().zip(partition_values).zip(spec_ids) {
        if file.deleted {
            deleted_paths.insert(file.relative_path);
        } else {
            live.insert(
                file.relative_path,
                (values.as_slice(), spec_id, file.record_count),
            );
        }
    }
    // 仕様は、1 つのデータファイルにつき削除ベクターを 1 つだけ許す。複数あると、
    // 読み手によって適用する位置が変わる
    let mut seen_referenced = BTreeSet::new();
    let mut partitions = Vec::new();
    for file in input.delete_files {
        let relative = referenced_relative_path(input.store_path, file.referenced_data_file);
        // 1 つの Puffin に複数のデータファイルの削除ベクターを入れられるため、
        // Puffin のパスではなく、参照するデータファイルの重複を見る
        if !seen_referenced.insert(relative) {
            return Err(format!(
                "duplicate iceberg deletion vector: path={}",
                file.referenced_data_file
            ));
        }
        // 負の値は、Puffin の範囲や削除行数として表現できない
        if file.size_in_bytes < 0
            || file.content_offset < 0
            || file.content_size_in_bytes < 0
            || file.cardinality < 0
        {
            return Err(format!(
                "iceberg deletion vector has a negative value: path={}",
                file.relative_path
            ));
        }
        // Puffin 内の範囲が Puffin のファイルサイズに収まることを、桁あふれも含めて確かめる
        let content_end = file
            .content_offset
            .checked_add(file.content_size_in_bytes)
            .ok_or_else(|| {
                format!(
                    "iceberg deletion vector content range overflows: path={}",
                    file.relative_path
                )
            })?;
        if content_end > file.size_in_bytes {
            return Err(format!(
                "iceberg deletion vector content range exceeds the puffin file size: path={}",
                file.relative_path
            ));
        }
        let Some((live_values, live_spec_id, live_record_count)) = live.get(relative) else {
            if deleted_paths.contains(relative) {
                return Err(format!(
                    "iceberg deletion vector references a deleted data file: path={}",
                    file.referenced_data_file
                ));
            }
            return Err(format!(
                "iceberg deletion vector references an unknown data file: path={}",
                file.referenced_data_file
            ));
        };
        // 削除する行数は、参照するデータファイルの行数を超えられない
        if file.cardinality > *live_record_count {
            return Err(format!(
                "iceberg deletion vector cardinality exceeds the referenced data file rows: path={}",
                file.referenced_data_file
            ));
        }
        // 削除ベクターの来歴は、以前からある削除ベクターだけが持つ。削除ファイルは
        // 行 ID を持たないため、先頭行 ID は常に None である
        if let Some(origin) = file.origin
            && (origin.snapshot_id <= 0
                || origin.sequence_number <= 0
                || origin.sequence_number > input.version
                || origin.first_row_id.is_some())
        {
            return Err(format!(
                "invalid iceberg deletion vector lineage: path={}",
                file.relative_path
            ));
        }
        // 削除ベクターは、参照するデータファイルと同じパーティションに属する
        let (spec_id, values) = delete_partition_values(input, file)?;
        if spec_id != *live_spec_id || values.as_slice() != *live_values {
            return Err(format!(
                "iceberg deletion vector partition does not match the referenced data file: path={}",
                file.relative_path
            ));
        }
        // 時間 transform 1 フィールドの spec では、削除ベクターが記録するパーティションの
        // 開始時刻も参照先のパーティションと一致しなければならない。複数フィールドの spec は
        // 開始時刻を持たないため、この検証は行わない
        if let Some(spec) = input.partitions.get(*live_spec_id)
            && let Some(field) = spec.single()
            && field.transform.is_time()
            && let Some(DataPartitionValue::Value(PartitionValue::Int(expected))) =
                live_values.first()
            && field.transform.time_value(file.partition_start_ms) != Some(*expected)
        {
            return Err(format!(
                "iceberg deletion vector partition start does not match the referenced data file: path={}",
                file.referenced_data_file
            ));
        }
        partitions.push((spec_id, values));
    }
    Ok(partitions)
}

/// 生きているファイルの行 ID を割り当て、次に使える行 ID を返す。
fn assign_row_ids(input: &SnapshotInput<'_>) -> Result<(Vec<FileOrigin>, i64), String> {
    let mut next = input.next_row_id;
    let mut origins = Vec::new();
    // 根拠: Apache Iceberg Table Spec の "Row Lineage" 節。仕様は将来変更される可能性がある。
    // 追加したファイルの行 ID は、manifest の先頭からその並び順のまま継承できるようにする。
    for file in input.files {
        if file.record_count < 0
            || file.size_in_bytes < 0
            || (file.deleted && file.origin.is_none())
        {
            return Err(format!(
                "invalid iceberg data file: path={}",
                file.relative_path
            ));
        }
        let origin = if let Some(origin) = file.origin {
            if origin.snapshot_id <= 0
                || origin.sequence_number <= 0
                || (origin.sequence_number >= input.version && !file.rewritten)
                || (file.rewritten && origin.first_row_id.is_none())
                || (file.rewritten && origin.sequence_number != input.version)
                || origin.first_row_id.is_some_and(|id| id < 0)
            {
                return Err(format!(
                    "invalid iceberg file lineage: path={}",
                    file.relative_path
                ));
            }
            origin
        } else if file.rewritten {
            return Err(format!(
                "rewritten iceberg data file has no lineage: path={}",
                file.relative_path
            ));
        } else {
            let row_id = next;
            next = next
                .checked_add(file.record_count)
                .ok_or("iceberg row IDs exceed i64")?;
            FileOrigin {
                snapshot_id: input.snapshot_id,
                sequence_number: input.version,
                first_row_id: Some(row_id),
            }
        };
        origins.push(origin);
    }
    // 以前からあるファイルに行 ID がない場合だけ、追加分の後ろに割り当てて明示する。
    for (file, origin) in input.files.iter().zip(&mut origins) {
        if !file.deleted && origin.first_row_id.is_none() {
            origin.first_row_id = Some(next);
            next = next
                .checked_add(file.record_count)
                .ok_or("iceberg row IDs exceed i64")?;
        }
    }
    // 削除したファイルにも、manifest には割り当て済みの先頭行 ID を書く必要がある。
    // 元の値が分からない古い記録では、削除する行に新しい範囲を割り当てる。削除済みの
    // 行の ID は読み手に使われないが、`next-row-id` をその分だけ進めておく
    for (file, origin) in input.files.iter().zip(&mut origins) {
        if file.deleted && origin.first_row_id.is_none() {
            origin.first_row_id = Some(next);
            next = next
                .checked_add(file.record_count)
                .ok_or("iceberg row IDs exceed i64")?;
        }
    }
    Ok((origins, next))
}

#[cfg(test)]
mod tests {
    use super::{
        DeleteFileInput, FileOrigin, Operation, SnapshotFile, SnapshotInput, build_snapshot,
    };
    use crate::iceberg::manifest::ColumnStatistics;
    use crate::parquet::schema::{DataType, Field};
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    /// 単一フィールドの manifest list の要約から、値の範囲を取り出す。
    pub(super) fn first_bounds(
        entry: &crate::iceberg::ManifestListEntryOwned,
    ) -> Option<&crate::iceberg::manifest::PartitionBounds> {
        entry
            .partition_summaries
            .first()
            .and_then(crate::iceberg::manifest::PartitionFieldSummary::bounds)
    }

    /// 単一フィールドの manifest list の要約が、NULL のパーティションを含むかどうかを返す。
    pub(super) fn first_contains_null(entry: &crate::iceberg::ManifestListEntryOwned) -> bool {
        entry
            .partition_summaries
            .first()
            .is_some_and(crate::iceberg::manifest::PartitionFieldSummary::contains_null)
    }

    /// テストで使うスキーマ。
    fn fields() -> Vec<Field> {
        vec![
            Field::new("id", DataType::Int32),
            Field::nullable("label", DataType::String),
        ]
    }

    /// テストで使うファイル。
    fn file(
        relative_path: &str,
        record_count: i64,
        origin: Option<FileOrigin>,
        deleted: bool,
    ) -> SnapshotFile<'_> {
        SnapshotFile {
            relative_path,
            size_in_bytes: record_count * 10,
            record_count,
            origin,
            deleted,
            statistics: None,
            split_offsets: None,
            rewritten: false,
        }
    }

    /// 最初のスナップショットで、追加したファイルに行 ID を割り当てる。
    #[test]
    fn build_snapshot_assigns_row_ids_to_added_files() {
        let sync = [[0x33_u8; 16]; 2];
        let files = [
            file("tables/events/p/0/000000.parquet", 2, None, false),
            file("tables/events/p/0/000001.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("最初のスナップショットを作れる");

        assert_eq!(artifacts.origins.len(), 2);
        assert_eq!(artifacts.origins[0].first_row_id, Some(0));
        assert_eq!(artifacts.origins[1].first_row_id, Some(2));
        assert_eq!(artifacts.origins[0].snapshot_id, 100);
        // 版を指定しない読み手のために、最新版を指す hint の場所と内容を持つ。
        // 内容は版番号だけで、改行を含めない
        assert_eq!(
            artifacts.version_hint_path,
            "opfs://ake/tables/events/metadata/version-hint.text"
        );
        assert_eq!(artifacts.version_hint, "1");
        let json = ::nojson::RawJson::parse(
            core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である"),
        )
        .expect("metadata は JSON である");
        let root = json.value();
        let next_row_id: i64 = root
            .to_member("next-row-id")
            .expect("next-row-id がある")
            .required()
            .expect("next-row-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(next_row_id, 5);
        // Ake は並び順を指定しない。Iceberg v3 の既定の sort order だけを書く
        let default_sort_order_id: i64 = root
            .to_member("default-sort-order-id")
            .expect("default-sort-order-id がある")
            .required()
            .expect("default-sort-order-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(default_sort_order_id, 0);
        let sort_orders: Vec<::nojson::RawJsonValue<'_, '_>> = root
            .to_member("sort-orders")
            .expect("sort-orders がある")
            .required()
            .expect("sort-orders は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(sort_orders.len(), 1);
        let order_id: i64 = sort_orders[0]
            .to_member("order-id")
            .expect("order-id がある")
            .required()
            .expect("order-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(order_id, 0);
        let sort_fields: Vec<::nojson::RawJsonValue<'_, '_>> = sort_orders[0]
            .to_member("fields")
            .expect("fields がある")
            .required()
            .expect("fields は必須である")
            .try_into()
            .expect("配列である");
        assert!(sort_fields.is_empty());
        let snapshots: Vec<::nojson::RawJsonValue<'_, '_>> = root
            .to_member("snapshots")
            .expect("snapshots がある")
            .required()
            .expect("snapshots は必須である")
            .try_into()
            .expect("配列である");
        let summary = snapshots[0]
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

    /// 削除のスナップショットは、残るファイルの来歴を保ち、消した数を summary に書く。
    #[test]
    fn build_snapshot_delete_keeps_live_lineage_and_counts_deleted_files() {
        let sync = [[0x33_u8; 16]; 2];
        let live = "tables/events/p/0/000000.parquet";
        let removed = "tables/events/p/0/000001.parquet";
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [
            file(live, 2, Some(origin), false),
            file(removed, 3, Some(origin), true),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 5,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除のスナップショットを作れる");
        assert_eq!(artifacts.origins.len(), 1);
        assert_eq!(artifacts.origins[0], origin);
        let json = ::nojson::RawJson::parse(
            core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である"),
        )
        .expect("metadata は JSON である");
        let summary = json
            .value()
            .to_member("snapshots")
            .expect("snapshots がある")
            .required()
            .expect("snapshots は必須である")
            .to_array()
            .expect("配列である")
            .next()
            .expect("現在のスナップショットがある")
            .to_member("summary")
            .expect("summary がある")
            .required()
            .expect("summary は必須である");
        let deleted: String = summary
            .to_member("deleted-data-files")
            .expect("deleted-data-files がある")
            .required()
            .expect("deleted-data-files は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!(deleted, "1");
        let total: String = summary
            .to_member("total-data-files")
            .expect("total-data-files がある")
            .required()
            .expect("total-data-files は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!(total, "1");
    }

    /// 削除するファイルが無い delete は拒否する。
    #[test]
    fn build_snapshot_rejects_delete_without_removed_files_or_vectors() {
        let sync = [[0x33_u8; 16]; 2];
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [file(
            "tables/events/p/0/000000.parquet",
            2,
            Some(origin),
            false,
        )];
        let error = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect_err("消すファイルが無い delete は作れない");
        assert_eq!(
            error,
            "iceberg delete snapshot must remove or mark at least one file"
        );
    }

    /// 不正なパスは、パーティションを取り違えないよう拒否する。
    #[test]
    fn build_snapshot_rejects_invalid_segment_paths() {
        let sync = [[0x33_u8; 16]; 2];
        let files = [file("tables/events/not-a-segment.parquet", 1, None, false)];
        let error = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect_err("不正なパスは拒否する");
        assert!(
            error.starts_with("invalid iceberg segment path"),
            "実際のエラー: {error}"
        );
    }

    /// 時間 transform のパーティションのパスは、transform のウィンドウの開始時刻でなければならない。
    #[test]
    fn build_snapshot_rejects_a_time_partition_path_that_is_not_window_aligned() {
        let sync = [[0x33_u8; 16]; 2];
        for (path, expected) in [
            ("tables/events/p/3600000/000000.parquet", None),
            (
                "tables/events/p/3600001/000000.parquet",
                Some("partition key does not match the partition spec"),
            ),
        ] {
            let files = [file(path, 1, None, false)];
            let result = build_snapshot(&SnapshotInput {
                store_path: "opfs://ake",
                table: "events",
                table_uuid: "00000000-0000-4000-8000-000000000000",
                snapshot_id: 100,
                parent_snapshot_id: None,
                version: 1,
                timestamp_ms: 1_700_000_000_000,
                schema: &crate::iceberg::schema::test_schema(&fields()),
                operation: Operation::Append,
                partitions: &[crate::iceberg::schema::PartitionLayout::time(
                    crate::iceberg::schema::PartitionTransform::Hour,
                )],
                default_spec_id: 0,
                next_row_id: 0,
                files: &files,
                replaced: super::FileTotals::default(),
                delete_files: &[],
                history: &[],
                metadata_log: &[],
                previous_manifests: &[],
                properties: &[],
                sync_markers: sync,
            });
            match expected {
                // hour の開始時刻 3600000 に整列したパスは受け付ける
                None => {
                    result.expect("ウィンドウの開始時刻に整列したパスは受け付けられる");
                }
                // 3600001 は hour のウィンドウの開始時刻ではないため拒否する
                Some(reason) => {
                    let error = result.expect_err("整列していないパスは拒否する");
                    assert!(error.contains(reason), "実際のエラー: {error}");
                }
            }
        }
    }

    /// 統計情報を持たないファイルでも、空の manifest を書ける。
    #[test]
    fn build_snapshot_allows_files_without_statistics() {
        let sync = [[0x33_u8; 16]; 2];
        let files = [SnapshotFile {
            relative_path: "tables/events/p/0/000000.parquet",
            size_in_bytes: 10,
            record_count: 1,
            origin: None,
            deleted: false,
            rewritten: false,
            statistics: None as Option<&ColumnStatistics>,
            split_offsets: None,
        }];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("統計情報が無くても作れる");
        assert!(!artifacts.manifest.is_empty());
    }

    /// append と replace は、削除したファイルを files に含められない。
    #[test]
    fn build_snapshot_rejects_deleted_files_in_append_snapshots() {
        let sync = [[0x33_u8; 16]; 2];
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [file(
            "tables/events/p/0/000000.parquet",
            2,
            Some(origin),
            true,
        )];
        let error = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect_err("append に削除したファイルは渡せない");
        assert_eq!(
            error,
            "iceberg snapshot operation cannot delete files: only delete snapshots can"
        );
    }

    /// 置き換えでは、外した入力を DELETED として書き、出力だけを live に残す。
    #[test]
    fn build_snapshot_replace_writes_deleted_entries_and_keeps_outputs() {
        let sync = [[0x33_u8; 16]; 2];
        let removed_path = "tables/events/p/0/000000.parquet";
        let output_path = "tables/events/p/0/000000-000001.parquet";
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [
            file(removed_path, 2, Some(origin), true),
            file(output_path, 2, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Replace,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals {
                files: 1,
                rows: 2,
                bytes: 20,
            },
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("置き換えのスナップショットを作れる");
        assert_eq!(
            artifacts.origins.len(),
            1,
            "live は出力の 1 ファイルだけである"
        );
        let text = core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である");
        assert!(
            text.contains("\"deleted-data-files\":\"1\""),
            "削除したファイルが summary に無い: {text}"
        );
        assert!(
            text.contains("\"operation\":\"replace\""),
            "操作が replace ではない: {text}"
        );
        // 新しい manifest には、追加したファイルが 1 つも無くても先頭行 ID を割り当てる。
        // 削除したファイルの古い sequence number は、min_sequence_number に含めない
        assert_eq!(artifacts.manifest_entries[0].first_row_id, Some(2));
        assert_eq!(artifacts.manifest_entries[0].min_sequence_number, 2);
        assert_eq!(artifacts.origins[0].first_row_id, Some(2));
    }

    /// 追加したファイルが無いデータ manifest にも先頭行 ID を割り当てる。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Snapshot Root File First Row ID Assignment" 節と
    /// "Row Lineage for Upgraded Tables" 節。すべてのデータ manifest に `first_row_id` を
    /// 割り当てる必要がある。`min_sequence_number` は生きているファイルだけの最小値である。
    #[test]
    fn build_snapshot_assigns_first_row_id_without_added_files() {
        let sync = [[0x33_u8; 16]; 2];
        let existing_path = "tables/events/p/0/000000.parquet";
        let deleted_path = "tables/events/p/0/000001.parquet";
        let existing_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 5,
            first_row_id: Some(10),
        };
        let deleted_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(20),
        };
        let files = [
            file(existing_path, 2, Some(existing_origin), false),
            file(deleted_path, 3, Some(deleted_origin), true),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 6,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 30,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除のスナップショットを作れる");

        let entry = &artifacts.manifest_entries[0];
        assert_eq!(entry.content, 0);
        assert_eq!(entry.first_row_id, Some(30));
        assert_eq!(entry.added_data_files, 0);
        assert_eq!(entry.existing_data_files, 1);
        assert_eq!(entry.deleted_data_files, 1);
        // 生きている既存ファイルの sequence number だけを最小値に使う
        assert_eq!(entry.min_sequence_number, 5);
        assert_eq!(artifacts.origins.len(), 1);
        assert_eq!(artifacts.origins[0].first_row_id, Some(10));
    }

    /// 行 ID が分からない削除ファイルにも、先頭行 ID を割り当てて manifest に書く。
    ///
    /// 根拠: Apache Iceberg Table Spec の "First Row ID Inheritance" 節。削除した
    /// エントリーも ADDED 以外であり、先頭行 ID を書く必要がある。
    #[test]
    fn build_snapshot_assigns_first_row_id_to_deleted_file_without_lineage() {
        let sync = [[0x33_u8; 16]; 2];
        let existing_path = "tables/events/p/0/000000.parquet";
        let deleted_path = "tables/events/p/0/000001.parquet";
        let existing_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 5,
            first_row_id: Some(10),
        };
        let deleted_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: None,
        };
        let files = [
            file(existing_path, 2, Some(existing_origin), false),
            file(deleted_path, 3, Some(deleted_origin), true),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 6,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 20,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除のスナップショットを作れる");

        let json =
            ::nojson::RawJson::parse(core::str::from_utf8(&artifacts.metadata).expect("UTF-8"))
                .expect("metadata は JSON である");
        let next_row_id: i64 = json
            .value()
            .to_member("next-row-id")
            .expect("next-row-id がある")
            .required()
            .expect("next-row-id は必須である")
            .try_into()
            .expect("整数である");
        // 削除したファイルの 3 行分を割り当てて、次の行 ID を進める
        assert_eq!(next_row_id, 23);
        assert_eq!(artifacts.origins.len(), 1);
        assert_eq!(artifacts.origins[0].first_row_id, Some(10));
    }

    /// 引き継いだデータ manifest に先頭行 ID が無い場合も割り当て、追加ファイルの来歴を
    /// 継承後の値に合わせる。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Snapshot Root File First Row ID Assignment" 節。
    /// 古い manifest は、null の先頭行 ID を持つファイルを含む場合があるため、次の版で
    /// 先頭行 ID を割り当てる必要がある。
    #[test]
    fn build_snapshot_assigns_first_row_id_to_reused_manifests() {
        let sync = [[0x33_u8; 16]; 2];
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [crate::iceberg::schema::PartitionLayout::time(
            crate::iceberg::schema::PartitionTransform::Hour,
        )];
        let existing_path = "tables/events/p/0/000000.parquet";
        let deleted_path = "tables/events/p/0/000001.parquet";
        let existing_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 5,
            first_row_id: Some(10),
        };
        let deleted_origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(20),
        };
        let first_files = [
            file(existing_path, 2, Some(existing_origin), false),
            file(deleted_path, 3, Some(deleted_origin), true),
        ];
        let first = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 6,
            timestamp_ms: 1_700_000_000_000,
            schema: &schema,
            operation: Operation::Delete,
            partitions: &partitions,
            default_spec_id: 0,
            next_row_id: 30,
            files: &first_files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除のスナップショットを作れる");
        let mut previous = super::PreviousManifestEntry::from(&first.manifest_entries[0]);
        // 古い書き手が先頭行 ID を書かなかったデータ manifest を再現する
        previous.first_row_id = None;

        let new_path = "tables/events/p/0/000002.parquet";
        let files = [
            file(existing_path, 2, Some(existing_origin), false),
            file(new_path, 3, None, false),
        ];
        let second = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 7,
            timestamp_ms: 1_700_000_000_001,
            schema: &schema,
            operation: Operation::Append,
            partitions: &partitions,
            default_spec_id: 0,
            next_row_id: 30,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[previous],
            properties: &[],
            sync_markers: sync,
        })
        .expect("引き継いだ manifest を持つ追記のスナップショットを作れる");

        let data_entries: Vec<_> = second
            .manifest_entries
            .iter()
            .filter(|entry| entry.content == 0)
            .collect();
        assert_eq!(data_entries.len(), 2);
        // 古い manifest は existing_rows 2 を数えて次へ進み、新しい manifest は 32 から始まる
        assert_eq!(data_entries[0].first_row_id, Some(30));
        assert_eq!(data_entries[1].first_row_id, Some(32));
        // 既存ファイルの来歴はそのまま、新しく追加したファイルの来歴は継承後の値になる
        assert_eq!(second.origins[0].first_row_id, Some(10));
        assert_eq!(second.origins[1].first_row_id, Some(32));
        // 継承で割り当て得る行 ID の上限まで next-row-id を進める
        let json = ::nojson::RawJson::parse(core::str::from_utf8(&second.metadata).expect("UTF-8"))
            .expect("metadata は JSON である");
        let next_row_id: i64 = json
            .value()
            .to_member("next-row-id")
            .expect("next-row-id がある")
            .required()
            .expect("next-row-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(next_row_id, 35);
    }
    /// コンパクションでも、出力へ引き継いだ削除ベクターを加えられる。
    #[test]
    fn build_snapshot_replace_accepts_delete_files() {
        let sync = [[0x33_u8; 16]; 2];
        let removed_path = "tables/events/p/0/000000.parquet";
        let output_path = "tables/events/p/0/000000-000001.parquet";
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [
            file(removed_path, 2, Some(origin), true),
            file(output_path, 2, None, false),
        ];
        let delete_files = [DeleteFileInput {
            relative_path: "tables/events/metadata/dv-2.puffin",
            size_in_bytes: 64,
            referenced_data_file: output_path,
            content_offset: 4,
            content_size_in_bytes: 32,
            cardinality: 1,
            partition_start_ms: 0,
            origin: None,
        }];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Replace,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals {
                files: 1,
                rows: 2,
                bytes: 20,
            },
            delete_files: &delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除ベクター付きの置き換えを作れる");
        assert!(
            artifacts.delete_manifest_path.is_some(),
            "削除 manifest が書かれていない"
        );
        assert!(
            !artifacts.delete_manifest.is_empty(),
            "削除 manifest が空である"
        );
    }

    /// 削除ベクターの集計が summary に載る。
    #[test]
    fn build_snapshot_delete_summary_counts_position_deletes() {
        let sync = [[0x33_u8; 16]; 2];
        let live = "tables/events/p/0/000000.parquet";
        // 仕様は 1 つのデータファイルにつき削除ベクターを 1 つだけ許すため、
        // 引き継ぐ削除ベクターは別のデータファイルを参照する
        let other = "tables/events/p/0/000001.parquet";
        let origin = FileOrigin {
            snapshot_id: 100,
            sequence_number: 1,
            first_row_id: Some(0),
        };
        let files = [
            file(live, 3, Some(origin), false),
            file(other, 1, Some(origin), false),
        ];
        let delete_files = [
            DeleteFileInput {
                relative_path: "tables/events/metadata/dv-2.puffin",
                size_in_bytes: 64,
                referenced_data_file: live,
                content_offset: 4,
                content_size_in_bytes: 32,
                cardinality: 2,
                partition_start_ms: 0,
                origin: None,
            },
            DeleteFileInput {
                relative_path: "tables/events/metadata/dv-1.puffin",
                size_in_bytes: 48,
                referenced_data_file: other,
                content_offset: 4,
                content_size_in_bytes: 24,
                cardinality: 1,
                partition_start_ms: 0,
                origin: Some(FileOrigin {
                    snapshot_id: 100,
                    sequence_number: 1,
                    first_row_id: None,
                }),
            },
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            timestamp_ms: 1_700_000_000_001,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[crate::iceberg::schema::PartitionLayout::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            )],
            default_spec_id: 0,
            next_row_id: 3,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除ベクター付きのスナップショットを作れる");
        let text = core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である");
        // 参照する削除ファイルは 2 つ、削除する行は 3 行である
        assert!(
            text.contains("\"total-delete-files\":\"2\""),
            "削除ファイル数が summary に無い: {text}"
        );
        assert!(
            text.contains("\"total-position-deletes\":\"3\""),
            "削除行数が summary に無い: {text}"
        );
        // 新しく追加したのは 1 ファイルで、2 行を削除する
        assert!(
            text.contains("\"added-delete-files\":\"1\""),
            "追加した削除ファイル数が summary に無い: {text}"
        );
        assert!(
            text.contains("\"added-position-deletes\":\"2\""),
            "追加した削除行数が summary に無い: {text}"
        );
        // 引き継いだ削除ベクターの sequence number が 1 なので、削除 manifest の
        // min_sequence_number は新しい版の 2 ではなく 1 になる
        let delete_manifest = artifacts
            .manifest_entries
            .iter()
            .find(|entry| entry.content == 1)
            .expect("削除 manifest がある");
        assert_eq!(
            delete_manifest.min_sequence_number, 1,
            "削除 manifest の min_sequence_number が実値と違う"
        );
    }
}

#[cfg(test)]
mod lineage_rewrite_tests {
    use super::{FileOrigin, FileTotals, Operation, SnapshotFile, SnapshotInput, build_snapshot};
    use crate::parquet::schema::{DataType, Field};
    use alloc::vec;
    use alloc::vec::Vec;
    use nojson::{RawJson, RawJsonValue};

    fn fields() -> Vec<Field> {
        vec![Field::new("id", DataType::Int64)]
    }

    /// 書き直したファイルは行 ID を増やさず、明示した先頭行 ID を持つ。
    #[test]
    fn rewritten_file_keeps_next_row_id_and_added_rows() {
        let sync = [[0x44_u8; 16]; 2];
        let path = "tables/events/p/0/000000-000001.parquet";
        let files = [SnapshotFile {
            relative_path: path,
            size_in_bytes: 20,
            record_count: 2,
            origin: Some(FileOrigin {
                snapshot_id: 2,
                sequence_number: 2,
                first_row_id: Some(0),
            }),
            deleted: false,
            rewritten: true,
            statistics: None,
            split_offsets: None,
        }];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 2,
            parent_snapshot_id: Some(1),
            version: 2,
            timestamp_ms: 1_700_000_000_002,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Replace,
            partitions: &[
                crate::iceberg::schema::PartitionLayout::time_with_source_id(
                    crate::iceberg::schema::PartitionTransform::Hour,
                    2,
                ),
            ],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: FileTotals {
                files: 2,
                rows: 2,
                bytes: 20,
            },
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("書き直しのスナップショットを作れる");

        let text = core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である");
        let json = RawJson::parse(text).expect("JSON として読める");
        let root = json.value();
        let next: i64 = root
            .to_member("next-row-id")
            .expect("next-row-id がある")
            .required()
            .expect("next-row-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(next, 2);
        let snapshots: Vec<RawJsonValue<'_, '_>> = root
            .to_member("snapshots")
            .expect("snapshots がある")
            .required()
            .expect("snapshots は必須である")
            .try_into()
            .expect("配列である");
        let current = snapshots.last().expect("現在のスナップショットがある");
        let added_rows: i64 = current
            .to_member("added-rows")
            .expect("added-rows がある")
            .required()
            .expect("added-rows は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(added_rows, 0);
        assert_eq!(artifacts.origins[0].first_row_id, Some(0));
    }
}
#[cfg(test)]
mod deletion_snapshot_tests {
    use super::tests::{first_bounds, first_contains_null};
    use super::{
        DeleteFileInput, FileOrigin, Operation, SnapshotArtifacts, SnapshotFile, SnapshotInput,
        build_snapshot, build_snapshot_with_ids,
    };
    use crate::iceberg::manifest::PartitionValueKind;
    use crate::parquet::schema::{DataType, Field};
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    fn fields() -> Vec<Field> {
        vec![Field::new("id", DataType::Int64)]
    }

    /// テストで使うファイル。
    fn file(
        relative_path: &str,
        record_count: i64,
        origin: Option<FileOrigin>,
        deleted: bool,
    ) -> SnapshotFile<'_> {
        SnapshotFile {
            relative_path,
            size_in_bytes: record_count * 10,
            record_count,
            origin,
            deleted,
            statistics: None,
            split_offsets: None,
            rewritten: false,
        }
    }

    /// 削除ベクターだけの delete スナップショットを組み立てられる。
    #[test]
    fn delete_snapshot_writes_delete_manifest() {
        let sync = [[0x66_u8; 16]; 2];
        let data_file = "tables/events/p/0/000000.parquet";
        let files = [SnapshotFile {
            relative_path: data_file,
            size_in_bytes: 20,
            record_count: 2,
            origin: Some(FileOrigin {
                snapshot_id: 1,
                sequence_number: 1,
                first_row_id: Some(0),
            }),
            deleted: false,
            rewritten: false,
            statistics: None,
            split_offsets: None,
        }];
        let delete_files = [DeleteFileInput {
            relative_path: "tables/events/metadata/dv-1.puffin",
            size_in_bytes: 100,
            referenced_data_file: data_file,
            content_offset: 4,
            content_size_in_bytes: 50,
            cardinality: 1,
            partition_start_ms: 0,
            origin: None,
        }];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 2,
            parent_snapshot_id: Some(1),
            version: 2,
            timestamp_ms: 1_700_000_000_002,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Delete,
            partitions: &[
                crate::iceberg::schema::PartitionLayout::time_with_source_id(
                    crate::iceberg::schema::PartitionTransform::Hour,
                    2,
                ),
            ],
            default_spec_id: 0,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除スナップショットを作れる");
        assert_eq!(
            artifacts.delete_manifest_path.as_deref(),
            Some(
                "opfs://ake/tables/events/metadata/00000000-0000-4000-8000-000000000000-d0-2.avro"
            )
        );
        assert!(!artifacts.delete_manifest.is_empty());
    }

    /// 削除ベクター 1 つを持つ delete スナップショットの入力。
    ///
    /// 参照するデータファイルは、呼び出し側が `files` に渡す。
    fn delete_input<'a>(
        schema: &'a crate::iceberg::schema::ResolvedSchema,
        partitions: &'a [crate::iceberg::schema::PartitionLayout],
        files: &'a [SnapshotFile<'a>],
        delete_files: &'a [DeleteFileInput<'a>],
    ) -> SnapshotInput<'a> {
        SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 2,
            parent_snapshot_id: Some(1),
            version: 2,
            timestamp_ms: 1_700_000_000_002,
            schema,
            operation: Operation::Delete,
            partitions,
            default_spec_id: 0,
            next_row_id: 0,
            files,
            replaced: super::FileTotals::default(),
            delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: [[0x33_u8; 16]; 2],
        }
    }

    /// テストで使う、有効な削除ベクター。
    fn delete_file<'a>(referenced_data_file: &'a str) -> DeleteFileInput<'a> {
        DeleteFileInput {
            relative_path: "tables/events/metadata/dv-1.puffin",
            size_in_bytes: 64,
            referenced_data_file,
            content_offset: 4,
            content_size_in_bytes: 32,
            cardinality: 1,
            partition_start_ms: 0,
            origin: None,
        }
    }

    /// 削除ベクターは、このスナップショットで生きているデータファイルだけを参照できる。
    #[test]
    fn build_snapshot_rejects_delete_vector_referencing_unknown_or_deleted_data_file() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let deleted_path = "tables/events/p/0/000001.parquet";
        // 生きているファイルだけを持つスナップショットで、存在しないファイルを参照する
        let live_files = [file(live_path, 3, origin, false)];
        let unknown = [delete_file("tables/events/p/0/000002.parquet")];
        let error = build_snapshot(&delete_input(&schema, &partitions, &live_files, &unknown))
            .expect_err("存在しないデータファイルを参照する削除ベクターは拒否する");
        assert!(error.contains("unknown data file"), "実際のエラー: {error}");
        // このスナップショットで削除されるファイルを参照する削除ベクターも拒否する
        let files_with_deleted = [
            file(live_path, 3, origin, false),
            file(deleted_path, 2, origin, true),
        ];
        let referencing_deleted = [delete_file(deleted_path)];
        let error = build_snapshot(&delete_input(
            &schema,
            &partitions,
            &files_with_deleted,
            &referencing_deleted,
        ))
        .expect_err("削除されたデータファイルを参照する削除ベクターは拒否する");
        assert!(error.contains("deleted data file"), "実際のエラー: {error}");
    }

    /// 削除ベクターの Puffin 内の範囲は、負の値や Puffin のファイルサイズを超える値にできない。
    #[test]
    fn build_snapshot_rejects_delete_vector_with_invalid_content_range() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        for (delete_file, reason) in [
            (
                DeleteFileInput {
                    content_offset: -1,
                    ..delete_file(live_path)
                },
                "negative value",
            ),
            (
                DeleteFileInput {
                    content_size_in_bytes: -1,
                    ..delete_file(live_path)
                },
                "negative value",
            ),
            (
                DeleteFileInput {
                    size_in_bytes: -1,
                    ..delete_file(live_path)
                },
                "negative value",
            ),
            (
                DeleteFileInput {
                    content_offset: 60,
                    content_size_in_bytes: 10,
                    ..delete_file(live_path)
                },
                "exceeds the puffin file size",
            ),
            (
                DeleteFileInput {
                    content_offset: i64::MAX,
                    content_size_in_bytes: 1,
                    ..delete_file(live_path)
                },
                "overflows",
            ),
        ] {
            let delete_files = [delete_file];
            let error = build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
                .expect_err("不正な範囲の削除ベクターは拒否する");
            assert!(
                error.contains(reason),
                "理由={reason}, 実際のエラー: {error}"
            );
        }
    }

    /// 削除ベクターの削除行数は、参照するデータファイルの行数を超えられない。
    #[test]
    fn build_snapshot_rejects_delete_vector_with_invalid_cardinality() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        // 負の行数は拒否する
        let negative = [DeleteFileInput {
            cardinality: -1,
            ..delete_file(live_path)
        }];
        let error = build_snapshot(&delete_input(&schema, &partitions, &files, &negative))
            .expect_err("負の削除行数は拒否する");
        assert!(error.contains("negative value"), "実際のエラー: {error}");
        // 参照先の行数 3 を超える 4 行は拒否する
        let too_many = [DeleteFileInput {
            cardinality: 4,
            ..delete_file(live_path)
        }];
        let error = build_snapshot(&delete_input(&schema, &partitions, &files, &too_many))
            .expect_err("参照先の行数を超える削除行数は拒否する");
        assert!(error.contains("cardinality"), "実際のエラー: {error}");
        // 参照先の行数と同じ 3 行は受け付ける
        let boundary = [DeleteFileInput {
            cardinality: 3,
            ..delete_file(live_path)
        }];
        build_snapshot(&delete_input(&schema, &partitions, &files, &boundary))
            .expect("参照先の行数と同じ削除行数は受け付けられる");
    }

    /// 削除ベクターの来歴は、削除ファイルの性質と現在の版に合わなければならない。
    #[test]
    fn build_snapshot_rejects_delete_vector_with_invalid_lineage() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        for (origin, reason) in [
            (
                Some(FileOrigin {
                    snapshot_id: 0,
                    sequence_number: 1,
                    first_row_id: None,
                }),
                "snapshot id",
            ),
            (
                Some(FileOrigin {
                    snapshot_id: 1,
                    sequence_number: 0,
                    first_row_id: None,
                }),
                "sequence number",
            ),
            (
                Some(FileOrigin {
                    snapshot_id: 1,
                    sequence_number: 3,
                    first_row_id: None,
                }),
                "sequence number",
            ),
            (
                Some(FileOrigin {
                    snapshot_id: 1,
                    sequence_number: 1,
                    first_row_id: Some(0),
                }),
                "first row id",
            ),
        ] {
            let delete_files = [DeleteFileInput {
                origin,
                ..delete_file(live_path)
            }];
            let error = build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
                .expect_err("不正な来歴の削除ベクターは拒否する");
            assert!(
                error.contains("lineage"),
                "理由={reason}, 実際のエラー: {error}"
            );
        }
    }

    /// 現在の版を読み取り用に組み直す場合、その版で追加した削除ベクターの来歴は
    /// `sequence_number == version` になる。新しい版を作る場合の `version` より大きい値とは
    /// 区別し、現在の版の削除ベクターは受け付ける。
    #[test]
    fn build_snapshot_accepts_delete_vector_added_in_the_current_version() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        let delete_files = [DeleteFileInput {
            origin: Some(FileOrigin {
                snapshot_id: 2,
                sequence_number: 2,
                first_row_id: None,
            }),
            ..delete_file(live_path)
        }];
        build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
            .expect("現在の版の削除ベクターは再構築できる");
    }

    /// 削除ベクターのパーティションは、参照するデータファイルのパーティションと一致しなければならない。
    #[test]
    fn build_snapshot_rejects_delete_vector_with_mismatched_partition() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        // 参照先のデータファイルは hour 1 のパーティションにある
        let live_path = "tables/events/p/3600000/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        // 削除ベクターは hour 0 の開始時刻を記録しているため、参照先と一致しない
        let mismatched = [DeleteFileInput {
            partition_start_ms: 0,
            ..delete_file(live_path)
        }];
        let error = build_snapshot(&delete_input(&schema, &partitions, &files, &mismatched))
            .expect_err("参照先とパーティションが違う削除ベクターは拒否する");
        assert!(error.contains("partition start"), "実際のエラー: {error}");
        // 参照先と同じ開始時刻なら受け付ける
        let matching = [DeleteFileInput {
            partition_start_ms: 3_600_000,
            ..delete_file(live_path)
        }];
        build_snapshot(&delete_input(&schema, &partitions, &files, &matching))
            .expect("参照先と同じパーティションの削除ベクターは受け付けられる");
    }

    /// 複数フィールドの spec の削除ベクターは、開始時刻を持たないため開始時刻が 0 でも受け付ける。
    #[test]
    fn build_snapshot_accepts_delete_vector_of_a_composite_partition() {
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("label", DataType::String),
        ];
        let schema = crate::iceberg::schema::test_schema(&fields);
        let partitions = [crate::iceberg::schema::PartitionLayout::new(vec![
            crate::iceberg::schema::PartitionField::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            ),
            crate::iceberg::schema::PartitionField::string_identity(2),
        ])];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        // hour 1 と文字列 "a" の複合パーティションにあるデータファイルを参照する
        let live_path = "tables/events/p/t3600000.s_YQ/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        // 複数フィールドのパスは開始時刻を持たないため、開始時刻は 0 で記録される
        let delete_files = [delete_file(live_path)];
        build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
            .expect("複数フィールドの spec の削除ベクターも受け付けられる");
    }

    /// 古い記録のストアのルート付きの参照先も、相対パスに正規化して同じように扱う。
    #[test]
    fn build_snapshot_accepts_delete_vector_with_full_referenced_data_path() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        // ストアのルート付きの参照先を渡しても、生きているデータファイルに解決できる
        let full_path = "opfs://ake/tables/events/p/0/000000.parquet";
        let delete_files = [delete_file(full_path)];
        let artifacts = build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
            .expect("ストアのルート付きの参照先を持つ削除ベクターも受け付けられる");
        // 削除 manifest の referenced_data_file に、ストアのルートが二重に付かない
        let expected = full_path.as_bytes();
        assert!(
            artifacts
                .delete_manifest
                .windows(expected.len())
                .any(|window| window == expected),
            "削除 manifest の参照先が正しくない"
        );
        let doubled = b"opfs://ake/opfs://ake/";
        assert!(
            !artifacts
                .delete_manifest
                .windows(doubled.len())
                .any(|window| window == doubled),
            "削除 manifest の参照先にストアのルートが二重に付いている"
        );
    }

    /// 1 つのデータファイルを参照する削除ベクターは、パスの書き方によらず 1 つだけにする。
    #[test]
    fn build_snapshot_rejects_duplicate_delete_vectors_for_the_same_data_file() {
        let schema = crate::iceberg::schema::test_schema(&fields());
        let partitions = [
            crate::iceberg::schema::PartitionLayout::time_with_source_id(
                crate::iceberg::schema::PartitionTransform::Hour,
                2,
            ),
        ];
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let live_path = "tables/events/p/0/000000.parquet";
        let files = [file(live_path, 3, origin, false)];
        // 相対パスとストアのルート付きのパスは、同じデータファイルを指す
        let delete_files = [
            delete_file(live_path),
            DeleteFileInput {
                relative_path: "tables/events/metadata/dv-2.puffin",
                ..delete_file("opfs://ake/tables/events/p/0/000000.parquet")
            },
        ];
        let error = build_snapshot(&delete_input(&schema, &partitions, &files, &delete_files))
            .expect_err("同じデータファイルを参照する削除ベクターは拒否する");
        assert!(
            error.contains("duplicate iceberg deletion vector"),
            "実際のエラー: {error}"
        );
    }

    /// identity transform のスナップショットは、partition spec と long の境界を持つ。
    #[test]
    fn build_snapshot_writes_an_identity_partition_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::Int64),
        ];
        let files = [
            file(
                "tables/events/p/i64_ffffffffffffffff/000000.parquet",
                2,
                None,
                false,
            ),
            file(
                "tables/events/p/i64_0000000000000002/000000.parquet",
                3,
                None,
                false,
            ),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("identity transform のスナップショットを作れる");

        // metadata.json の partition spec は、ソースの field ID と identity transform になる
        let json = ::nojson::RawJson::parse(
            core::str::from_utf8(&artifacts.metadata).expect("UTF-8 である"),
        )
        .expect("metadata は JSON である");
        let partition_specs: Vec<::nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        let partition_fields: Vec<::nojson::RawJsonValue<'_, '_>> = partition_specs[0]
            .to_member("fields")
            .expect("fields がある")
            .required()
            .expect("fields は必須である")
            .try_into()
            .expect("配列である");
        let source_id: i64 = partition_fields[0]
            .to_member("source-id")
            .expect("source-id がある")
            .required()
            .expect("source-id は必須である")
            .try_into()
            .expect("整数である");
        let transform: String = partition_fields[0]
            .to_member("transform")
            .expect("transform がある")
            .required()
            .expect("transform は必須である")
            .try_into()
            .expect("文字列である");
        let name: String = partition_fields[0]
            .to_member("name")
            .expect("name がある")
            .required()
            .expect("name は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!(
            (source_id, transform.as_str(), name.as_str()),
            (2, "identity", "_ake_partition_1000")
        );

        // manifest list の境界は、identity transform の 8 バイトの long になる
        let bounds = first_bounds(&artifacts.manifest_entries[0])
            .cloned()
            .expect("パーティションの境界がある");
        assert_eq!(bounds.minimum_i64(), Some(-1));
        assert_eq!(bounds.maximum_i64(), Some(2));
        assert_eq!(
            bounds.kind(),
            crate::iceberg::manifest::PartitionValueKind::Long,
            "8 バイトの long の境界ではない"
        );
    }

    /// 複数フィールドの spec のスナップショットは、フィールドごとの partition spec・値・
    /// 要約を持つ。
    #[test]
    fn build_snapshot_writes_a_composite_partition_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::String),
        ];
        // 時間 transform のコンポーネントと、String の identity transform のコンポーネントを
        // `.` で結合した保存パスである
        let files = [
            file("tables/events/p/t0.s_YQ/000000.parquet", 2, None, false),
            file(
                "tables/events/p/t3600000.s_YQ/000000.parquet",
                3,
                None,
                false,
            ),
            file("tables/events/p/t0.s_Yg/000000.parquet", 1, None, false),
        ];
        let partition = crate::iceberg::schema::PartitionLayout::new(vec![
            crate::iceberg::schema::PartitionField::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            ),
            crate::iceberg::schema::PartitionField::string_identity(2),
        ]);
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 300,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[partition],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("複数フィールドのスナップショットを作れる");

        // metadata.json の partition spec は、2 つのフィールドを field-id 1000 から並べる
        let json =
            ::nojson::RawJson::parse(core::str::from_utf8(&artifacts.metadata).expect("UTF-8"))
                .expect("metadata.json は JSON である");
        let partition_specs: Vec<::nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        let spec_fields: Vec<::nojson::RawJsonValue<'_, '_>> = partition_specs[0]
            .to_member("fields")
            .expect("fields がある")
            .required()
            .expect("fields は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(
            spec_fields.len(),
            2,
            "partition spec が 2 フィールドではない"
        );
        let names: Vec<String> = spec_fields
            .iter()
            .map(|field| {
                field
                    .to_member("name")
                    .expect("name がある")
                    .required()
                    .expect("name は必須である")
                    .try_into()
                    .expect("文字列である")
            })
            .collect();
        assert_eq!(
            names,
            vec![
                String::from("_ake_partition_1000"),
                String::from("_ake_partition_1001")
            ]
        );
        let field_ids: Vec<i64> = spec_fields
            .iter()
            .map(|field| {
                field
                    .to_member("field-id")
                    .expect("field-id がある")
                    .required()
                    .expect("field-id は必須である")
                    .try_into()
                    .expect("数値である")
            })
            .collect();
        assert_eq!(field_ids, vec![1000, 1001]);
        // 最後の partition field ID は、フィールドの数から決まる
        let last_partition_id: i64 = json
            .value()
            .to_member("last-partition-id")
            .expect("last-partition-id がある")
            .required()
            .expect("last-partition-id は必須である")
            .try_into()
            .expect("数値である");
        assert_eq!(last_partition_id, 1001);

        // manifest list の要約は、フィールドの並び順に 2 つ並ぶ
        let entry = &artifacts.manifest_entries[0];
        assert_eq!(entry.partition_summaries.len(), 2);
        let time_bounds = entry.partition_summaries[0]
            .bounds()
            .expect("時間 transform の境界がある");
        // 時間 transform の値は、開始時刻を hour にしたものである
        assert_eq!(
            (time_bounds.minimum_i64(), time_bounds.maximum_i64()),
            (Some(0), Some(1))
        );
        let kind_bounds = entry.partition_summaries[1]
            .bounds()
            .expect("identity transform の境界がある");
        assert_eq!(kind_bounds.minimum_string(), Some("a"));
        assert_eq!(kind_bounds.maximum_string(), Some("b"));
        assert!(!entry.partition_summaries[0].contains_null());
        assert!(!entry.partition_summaries[1].contains_null());

        // manifest の partition のタプルは、2 つのフィールドを持つ record になる
        const TIME_FIELD: &[u8] = br#""name":"_ake_partition_1000","type":"int","field-id":1000"#;
        const KIND_FIELD: &[u8] =
            br#""name":"_ake_partition_1001","type":["null","string"],"default":null,"field-id":1001"#;
        for field in [TIME_FIELD, KIND_FIELD] {
            assert!(
                artifacts
                    .manifest
                    .windows(field.len())
                    .any(|window| window == field),
                "manifest の partition のフィールドが違う"
            );
        }
    }

    /// String の identity transform のスナップショットは、string の値と境界を持つ。
    #[test]
    fn build_snapshot_writes_a_string_identity_partition_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::String),
        ];
        // 空文字列と Unicode の値を含む。境界は UTF-8 のバイト列の順で決まる
        let files = [
            file("tables/events/p/s_44GC/000000.parquet", 2, None, false),
            file("tables/events/p/s_/000000.parquet", 1, None, false),
            file("tables/events/p/s_YWJj/000000.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::string_identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("String の identity transform のスナップショットを作れる");

        assert_partition_transform(&artifacts.metadata, (2, "identity", "_ake_partition_1000"));

        // manifest の partition フィールドの Avro の型は string になる。manifest は Avro の
        // バイナリを含むため、ヘッダーのスキーマのバイト列を探して確かめる
        const PARTITION_FIELD: &[u8] =
            br#""name":"_ake_partition_1000","type":["null","string"],"default":null,"field-id":1000"#;
        assert!(
            artifacts
                .manifest
                .windows(PARTITION_FIELD.len())
                .any(|window| window == PARTITION_FIELD),
            "manifest の partition が string ではない"
        );

        // manifest list の境界は、UTF-8 のバイト列になる。最小値は空文字列である
        let bounds = first_bounds(&artifacts.manifest_entries[0])
            .cloned()
            .expect("パーティションの境界がある");
        assert_eq!(bounds.kind(), PartitionValueKind::String);
        assert_eq!(bounds.minimum_string(), Some(""));
        assert_eq!(bounds.maximum_string(), Some("あ"));
        assert_eq!(bounds.minimum_i64(), None);
        assert_eq!(bounds.maximum_i64(), None);
    }

    /// partition spec の型とパスの型が違うファイルは拒否する。
    #[test]
    fn build_snapshot_rejects_a_partition_value_type_that_does_not_match_the_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::String),
        ];
        // String の identity transform のテーブルに、Int64 の identity transform のパスを
        // 混ぜると、manifest の partition の型と値が食い違う
        let files = [file(
            "tables/events/p/i64_0000000000000001/000000.parquet",
            1,
            None,
            false,
        )];
        let error = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::string_identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect_err("型の違うパスを受け付けた");
        assert!(
            error.contains("does not match the partition spec"),
            "予期しないエラー: {error}"
        );
    }

    /// パーティションの種類が spec と違うファイルは拒否する。
    #[test]
    fn build_snapshot_rejects_a_partition_key_that_does_not_match_the_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let files = [file("tables/events/p/0/000000.parquet", 1, None, false)];
        let error = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&[
                Field::new("id", DataType::Int32),
                Field::new("kind", DataType::Int64),
            ]),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect_err("時間のパーティションは identity transform では使えない");
        assert!(
            error.starts_with("iceberg partition key does not match the partition spec"),
            "実際のエラー: {error}"
        );
    }

    /// bucket transform のスナップショットは、int の partition spec と 4 バイトの境界を持つ。
    #[test]
    fn build_snapshot_writes_a_bucket_partition_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::Int64),
        ];
        let files = [
            file("tables/events/p/bucket_3/000000.parquet", 2, None, false),
            file("tables/events/p/bucket_9/000000.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::bucket(2, 16)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("bucket transform のスナップショットを作れる");

        let bounds = first_bounds(&artifacts.manifest_entries[0])
            .cloned()
            .expect("パーティションの境界がある");
        assert_eq!(
            (bounds.minimum_i64(), bounds.maximum_i64()),
            (Some(3), Some(9))
        );
        assert_eq!(
            bounds.kind(),
            crate::iceberg::manifest::PartitionValueKind::Int,
            "4 バイトの int の境界ではない"
        );
        assert_partition_transform(
            &artifacts.metadata,
            (2, "bucket[16]", "_ake_partition_1000"),
        );
    }

    /// void transform のスナップショットは、境界を持たず contains_null を真にする。
    #[test]
    fn build_snapshot_writes_a_void_partition_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::Int64),
        ];
        let files = [
            file("tables/events/p/void/000000.parquet", 2, None, false),
            file("tables/events/p/void/000001.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::void(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("void transform のスナップショットを作れる");

        let bounds = first_bounds(&artifacts.manifest_entries[0])
            .cloned()
            .expect("パーティションの要約がある");
        assert_eq!(
            bounds.kind(),
            crate::iceberg::manifest::PartitionValueKind::Void,
            "null の要約ではない"
        );
        assert_partition_transform(&artifacts.metadata, (2, "void", "_ake_partition_1000"));
    }

    /// NULL のパーティションを含むスナップショットは、contains_null を真にし、境界は
    /// NULL でないパーティションの値だけで求める。
    #[test]
    fn build_snapshot_writes_a_null_partition_summary() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::nullable("kind", DataType::Int64),
        ];
        let files = [
            file(
                "tables/events/p/i64_ffffffffffffffff/000000.parquet",
                2,
                None,
                false,
            ),
            file("tables/events/p/null/000000.parquet", 3, None, false),
            file(
                "tables/events/p/i64_0000000000000005/000000.parquet",
                1,
                None,
                false,
            ),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("NULL のパーティションを含むスナップショットを作れる");

        // NULL のパーティションがあるため contains_null は真であり、境界は NULL でない
        // パーティションの値 (-1 と 5) だけで求める
        let entry = &artifacts.manifest_entries[0];
        assert!(first_contains_null(entry), "contains_null が真ではない");
        let bounds = first_bounds(entry)
            .cloned()
            .expect("パーティションの境界がある");
        assert_eq!(
            (bounds.minimum_i64(), bounds.maximum_i64()),
            (Some(-1), Some(5))
        );
        assert_eq!(
            bounds.kind(),
            crate::iceberg::manifest::PartitionValueKind::Long
        );
        // 全行が入るため、追加した行数は NULL のパーティションの行も含む
        assert_eq!(entry.added_rows, 6);
        assert_partition_transform(&artifacts.metadata, (2, "identity", "_ake_partition_1000"));
    }

    /// NULL のパーティションしか無いスナップショットは、境界を持たず contains_null を真にする。
    #[test]
    fn build_snapshot_writes_only_null_partitions() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::nullable("kind", DataType::Int64),
        ];
        let files = [
            file("tables/events/p/null/000000.parquet", 2, None, false),
            file("tables/events/p/null/000001.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::bucket(2, 16)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("NULL のパーティションだけのスナップショットを作れる");

        let entry = &artifacts.manifest_entries[0];
        assert!(first_contains_null(entry), "contains_null が真ではない");
        assert_eq!(
            first_bounds(entry),
            None,
            "NULL のパーティションしか無いのに境界がある"
        );
        assert_eq!(entry.added_rows, 5);
    }

    /// NULL のパーティションが無ければ、contains_null を偽にする。
    #[test]
    fn build_snapshot_without_null_partitions_clears_contains_null() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::nullable("kind", DataType::Int64),
        ];
        let files = [file(
            "tables/events/p/i64_0000000000000001/000000.parquet",
            2,
            None,
            false,
        )];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[crate::iceberg::schema::PartitionLayout::identity(2)],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("NULL のパーティションを含まないスナップショットを作れる");

        let entry = &artifacts.manifest_entries[0];
        assert!(
            !first_contains_null(entry),
            "contains_null が真になっている"
        );
        assert_eq!(
            first_bounds(entry).map(|bounds| (bounds.minimum_i64(), bounds.maximum_i64())),
            Some((Some(1), Some(1)))
        );
    }

    /// partition spec の履歴を持つスナップショットは、spec ごとに manifest を分けて書き、
    /// 古い spec のデータファイルをその spec の partition 値のまま公開する。
    #[test]
    fn build_snapshot_writes_the_partition_spec_history_and_a_manifest_per_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("label", DataType::String),
        ];
        // spec 0 は時間 transform、spec 1 は label の identity transform である
        let hourly = crate::iceberg::schema::PartitionLayout::time(
            crate::iceberg::schema::PartitionTransform::Hour,
        );
        let by_label = crate::iceberg::schema::PartitionLayout::string_identity(2);
        let files = [
            // 旧 spec のデータファイルは、接頭辞の無いパスに残る
            file("tables/events/p/0/000000.parquet", 2, None, false),
            // 新 spec のデータファイルは `v1_` の接頭辞を持つ
            file("tables/events/p/v1_s_YQ/000000.parquet", 3, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[hourly, by_label],
            default_spec_id: 1,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("spec の履歴を持つスナップショットを作れる");

        // metadata.json の partition-specs は履歴全体であり、spec ID と field ID が
        // spec ごとにずれない
        let json =
            ::nojson::RawJson::parse(core::str::from_utf8(&artifacts.metadata).expect("UTF-8"))
                .expect("metadata は JSON である");
        let specs: Vec<::nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(specs.len(), 2, "partition spec の履歴が 2 つではない");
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
                let fields: Vec<::nojson::RawJsonValue<'_, '_>> = spec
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
        assert_eq!(default_spec_id, 1);
        let last_partition_id: i64 = json
            .value()
            .to_member("last-partition-id")
            .expect("last-partition-id がある")
            .required()
            .expect("last-partition-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(last_partition_id, 1001);

        // 新しく書いた manifest は spec ごとに 1 つずつである
        assert_eq!(artifacts.manifests.len(), 2);
        assert!(artifacts.manifests[0].0.ends_with("-m0-100.avro"));
        assert!(artifacts.manifests[1].0.ends_with("-m1-100.avro"));
        // manifest list のエントリーは、それぞれの spec ID と要約を持つ
        let data_entries: Vec<_> = artifacts
            .manifest_entries
            .iter()
            .filter(|entry| entry.content == 0)
            .collect();
        assert_eq!(data_entries.len(), 2);
        assert_eq!(data_entries[0].partition_spec_id, 0);
        assert_eq!(data_entries[1].partition_spec_id, 1);
        // 旧 spec の partition 値は時間 transform の int、新 spec は identity の string
        assert_eq!(
            data_entries[0].partition_summaries[0]
                .bounds()
                .map(|bounds| (bounds.minimum_i64(), bounds.maximum_i64())),
            Some((Some(0), Some(0)))
        );
        assert_eq!(
            data_entries[1].partition_summaries[0]
                .bounds()
                .and_then(|bounds| bounds.minimum_string().map(String::from)),
            Some(String::from("a"))
        );
        // 追加したファイルは、manifest list の先頭行 ID から manifest ごとに順に継承する。
        // 来歴に返す値も、継承後の値に一致する
        assert_eq!(data_entries[0].first_row_id, Some(0));
        assert_eq!(data_entries[1].first_row_id, Some(2));
        assert_eq!(artifacts.origins[0].first_row_id, Some(0));
        assert_eq!(artifacts.origins[1].first_row_id, Some(2));
        // manifest のヘッダーにも、それぞれの spec ID と field ID が書かれる
        assert!(
            artifacts.manifests[0]
                .1
                .windows(br#""field-id":1000"#.len())
                .any(|window| window == br#""field-id":1000"#),
            "旧 spec の manifest の field ID が違う"
        );
        assert!(
            artifacts.manifests[1]
                .1
                .windows(br#""field-id":1001"#.len())
                .any(|window| window == br#""field-id":1001"#),
            "新 spec の manifest の field ID が違う"
        );
        // 削除 manifest が無い場合、単数形の削除 manifest は空である
        assert!(artifacts.delete_manifest_path.is_none());
        assert!(artifacts.delete_manifests.is_empty());
    }

    /// 履歴の中で同じ spec に戻った場合も、partition field ID と名前を再利用する。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Partitioning" 節。partition field ID はテーブル
    /// 全体で一意であり、同じ partition field (source-id と transform の組) には履歴を通して
    /// 同じ ID を使う。仕様はバージョン付きだが、将来変更される可能性がある。
    #[test]
    fn build_snapshot_reuses_partition_field_ids_across_the_history() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("label", DataType::String),
        ];
        let hourly = crate::iceberg::schema::PartitionLayout::time(
            crate::iceberg::schema::PartitionTransform::Hour,
        );
        let by_label = crate::iceberg::schema::PartitionLayout::string_identity(2);
        // spec 0 (hourly) → spec 1 (by_label) → spec 2 (hourly) と戻した履歴
        let files = [
            file("tables/events/p/0/000000.parquet", 2, None, false),
            file("tables/events/p/v1_s_YQ/000000.parquet", 3, None, false),
            file("tables/events/p/v2_3600000/000000.parquet", 1, None, false),
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Append,
            partitions: &[hourly.clone(), by_label, hourly],
            default_spec_id: 2,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("spec の履歴を持つスナップショットを作れる");

        let json =
            ::nojson::RawJson::parse(core::str::from_utf8(&artifacts.metadata).expect("UTF-8"))
                .expect("metadata は JSON である");
        let specs: Vec<::nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(specs.len(), 3, "partition spec の履歴が 3 つではない");
        // spec 0 と spec 2 は同じ layout であり、field ID も名前も同じになる
        for spec_id in [0, 2] {
            let spec_fields: Vec<::nojson::RawJsonValue<'_, '_>> = specs[spec_id]
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である")
                .try_into()
                .expect("配列である");
            let field = spec_fields[0];
            let field_id: i64 = field
                .to_member("field-id")
                .expect("field-id がある")
                .required()
                .expect("field-id は必須である")
                .try_into()
                .expect("整数である");
            let name: String = field
                .to_member("name")
                .expect("name がある")
                .required()
                .expect("name は必須である")
                .try_into()
                .expect("文字列である");
            assert_eq!(
                (field_id, name.as_str()),
                (1000, "_ake_partition_1000"),
                "同じ spec の field ID と名前を再利用していない: spec_id={spec_id}"
            );
        }
        // last-partition-id は、履歴のすべてのフィールドの最大の ID である
        let last_partition_id: i64 = json
            .value()
            .to_member("last-partition-id")
            .expect("last-partition-id がある")
            .required()
            .expect("last-partition-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(last_partition_id, 1001);
        // spec 2 の manifest も、再利用した field ID で書く
        assert!(
            artifacts.manifests[2]
                .1
                .windows(br#""name":"_ake_partition_1000""#.len())
                .any(|window| window == br#""name":"_ake_partition_1000""#),
            "spec 2 の manifest のパーティションの名前が違う"
        );
    }

    /// 先頭の spec に削除ベクターが無く、後続の spec にある場合も、その spec の削除 manifest
    /// を書く。
    ///
    /// 削除 manifest のパスを非空の spec だけで詰めると、spec ID とパスがずれ、先頭の spec の
    /// manifest を後続の spec の削除ベクターで上書きしてしまう。削除ベクターは manifest list
    /// から失われ、削除した行が読み手に現れる。
    #[test]
    fn build_snapshot_keeps_delete_vectors_of_a_later_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("label", DataType::String),
        ];
        let hourly = crate::iceberg::schema::PartitionLayout::time(
            crate::iceberg::schema::PartitionTransform::Hour,
        );
        let by_label = crate::iceberg::schema::PartitionLayout::string_identity(2);
        // spec 0 にはデータファイルも削除ベクターも無い。spec 1 にだけ削除ベクターがある
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let files = [file(
            "tables/events/p/v1_s_YQ/000000.parquet",
            2,
            origin,
            false,
        )];
        let delete_files = [DeleteFileInput {
            relative_path: "tables/events/delete-1.puffin",
            size_in_bytes: 100,
            referenced_data_file: "tables/events/p/v1_s_YQ/000000.parquet",
            content_offset: 0,
            content_size_in_bytes: 30,
            cardinality: 1,
            partition_start_ms: 0,
            // 削除ファイルは行 ID を持たないため、先頭行 ID は None にする
            origin: Some(FileOrigin {
                snapshot_id: 1,
                sequence_number: 1,
                first_row_id: None,
            }),
        }];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 2,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Delete,
            partitions: &[hourly, by_label],
            default_spec_id: 1,
            next_row_id: 2,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除ベクターを持つスナップショットを作れる");

        // 削除 manifest は 1 つだけで、spec 1 の ID とパスを持つ
        assert_eq!(artifacts.delete_manifests.len(), 1);
        let delete_entries: Vec<_> = artifacts
            .manifest_entries
            .iter()
            .filter(|entry| entry.content == 1)
            .collect();
        assert_eq!(delete_entries.len(), 1, "削除 manifest の数が違う");
        assert_eq!(delete_entries[0].partition_spec_id, 1);
        assert!(
            delete_entries[0].manifest_path.ends_with("-d1-100.avro"),
            "削除 manifest のパスが spec 1 ではない: path={}",
            delete_entries[0].manifest_path
        );
        assert_eq!(delete_entries[0].existing_data_files, 1);
        assert_eq!(delete_entries[0].existing_rows, 1);
    }

    /// 削除 manifest も spec ごとに分け、参照するデータファイルの spec ID を引き継ぐ。
    #[test]
    fn build_snapshot_writes_a_delete_manifest_per_spec() {
        let sync = [[0x33_u8; 16]; 2];
        let fields = [
            Field::new("id", DataType::Int32),
            Field::new("label", DataType::String),
        ];
        let hourly = crate::iceberg::schema::PartitionLayout::time(
            crate::iceberg::schema::PartitionTransform::Hour,
        );
        let by_label = crate::iceberg::schema::PartitionLayout::string_identity(2);
        let origin = Some(FileOrigin {
            snapshot_id: 1,
            sequence_number: 1,
            first_row_id: Some(0),
        });
        let files = [
            file("tables/events/p/0/000000.parquet", 2, origin, false),
            file("tables/events/p/v1_s_YQ/000000.parquet", 2, origin, false),
        ];
        let delete_files = [
            DeleteFileInput {
                relative_path: "tables/events/delete-0.puffin",
                size_in_bytes: 100,
                referenced_data_file: "tables/events/p/0/000000.parquet",
                content_offset: 0,
                content_size_in_bytes: 50,
                cardinality: 1,
                partition_start_ms: 0,
                origin: Some(FileOrigin {
                    snapshot_id: 1,
                    sequence_number: 1,
                    first_row_id: None,
                }),
            },
            DeleteFileInput {
                relative_path: "tables/events/delete-1.puffin",
                size_in_bytes: 100,
                referenced_data_file: "tables/events/p/v1_s_YQ/000000.parquet",
                content_offset: 0,
                content_size_in_bytes: 30,
                cardinality: 1,
                partition_start_ms: 0,
                origin: Some(FileOrigin {
                    snapshot_id: 1,
                    sequence_number: 1,
                    first_row_id: None,
                }),
            },
        ];
        let artifacts = build_snapshot(&SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 200,
            parent_snapshot_id: Some(1),
            version: 2,
            timestamp_ms: 1_700_000_001_000,
            schema: &crate::iceberg::schema::test_schema(&fields),
            operation: Operation::Delete,
            partitions: &[hourly, by_label],
            default_spec_id: 1,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &delete_files,
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        })
        .expect("削除ベクターを持つスナップショットを作れる");

        // 削除 manifest は、参照するデータファイルの spec ごとに 1 つずつ書く
        assert_eq!(artifacts.delete_manifests.len(), 2);
        assert!(artifacts.delete_manifests[0].0.ends_with("-d0-200.avro"));
        assert!(artifacts.delete_manifests[1].0.ends_with("-d1-200.avro"));
        let delete_entries: Vec<_> = artifacts
            .manifest_entries
            .iter()
            .filter(|entry| entry.content == 1)
            .collect();
        assert_eq!(delete_entries.len(), 2);
        assert_eq!(delete_entries[0].partition_spec_id, 0);
        assert_eq!(delete_entries[1].partition_spec_id, 1);
        // 単数形の削除 manifest は、最初に書いた spec 0 のものである
        assert_eq!(
            artifacts.delete_manifest_path.as_deref(),
            Some(artifacts.delete_manifests[0].0.as_str())
        );
        // データ manifest も spec ごとに 1 つずつ書く
        assert_eq!(artifacts.manifests.len(), 2);
    }

    /// metadata.json の partition spec を読み、ソースの field ID・transform・名前を確かめる。
    fn assert_partition_transform(metadata: &[u8], expected: (i64, &str, &str)) {
        let json = ::nojson::RawJson::parse(core::str::from_utf8(metadata).expect("UTF-8 である"))
            .expect("metadata は JSON である");
        let partition_specs: Vec<::nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("partition-specs")
            .expect("partition-specs がある")
            .required()
            .expect("partition-specs は必須である")
            .try_into()
            .expect("配列である");
        let partition_fields: Vec<::nojson::RawJsonValue<'_, '_>> = partition_specs[0]
            .to_member("fields")
            .expect("fields がある")
            .required()
            .expect("fields は必須である")
            .try_into()
            .expect("配列である");
        let source_id: i64 = partition_fields[0]
            .to_member("source-id")
            .expect("source-id がある")
            .required()
            .expect("source-id は必須である")
            .try_into()
            .expect("整数である");
        let transform: String = partition_fields[0]
            .to_member("transform")
            .expect("transform がある")
            .required()
            .expect("transform は必須である")
            .try_into()
            .expect("文字列である");
        let name: String = partition_fields[0]
            .to_member("name")
            .expect("name がある")
            .required()
            .expect("name は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!((source_id, transform.as_str(), name.as_str()), expected);
    }

    /// データファイルの有無にかかわらず、書き出すスキーマと spec を検証するための入力。
    fn empty_snapshot<'a>(
        schema: &'a crate::iceberg::schema::ResolvedSchema,
        partitions: &'a [crate::iceberg::schema::PartitionLayout],
    ) -> SnapshotInput<'a> {
        SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema,
            operation: Operation::Append,
            partitions,
            default_spec_id: 0,
            next_row_id: 0,
            files: &[],
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: [[0x33_u8; 16]; 2],
        }
    }

    fn build_with_partitions(
        partitions: &[crate::iceberg::schema::PartitionLayout],
    ) -> Result<SnapshotArtifacts, String> {
        build_snapshot(&empty_snapshot(
            &crate::iceberg::schema::test_schema(&fields()),
            partitions,
        ))
    }

    /// Rust で直接組み立てた spec も、実際のソース型と transform の結果型に一致しなければならない。
    #[test]
    fn build_snapshot_rejects_invalid_partition_types_and_bucket_counts() {
        use crate::iceberg::schema::{
            MAX_TRANSFORM_PARAMETER, PartitionField, PartitionLayout, PartitionTransform,
            test_schema,
        };

        let schema = test_schema(&[
            Field::new("id", DataType::Int32),
            Field::new("kind", DataType::String),
        ]);
        for layout in [
            PartitionLayout::identity(1),
            PartitionLayout::bucket(2, 16),
            PartitionLayout::void(2),
        ] {
            let error = build_snapshot(&empty_snapshot(&schema, &[layout]))
                .expect_err("対応していない型をソースにできない");
            assert!(error.contains("source type"), "実際のエラー: {error}");
        }
        // ソースの ID と transform が正しくても、宣言した型が違うと manifest と spec が矛盾する。
        for layout in [
            PartitionLayout::string_identity(1),
            PartitionLayout::new(vec![PartitionField {
                value_kind: PartitionValueKind::Long,
                ..PartitionField::time_with_source_id(PartitionTransform::Hour, 2)
            }]),
        ] {
            let error = build_with_partitions(&[layout]).expect_err("結果型の不一致は拒否する");
            assert!(error.contains("value kind"), "実際のエラー: {error}");
        }
        for count in [0, MAX_TRANSFORM_PARAMETER + 1] {
            let error = build_with_partitions(&[PartitionLayout::bucket(1, count)])
                .expect_err("文字列からの変換を経由しない不正な bucket 数も拒否する");
            assert!(error.contains("bucket"), "実際のエラー: {error}");
        }
    }

    /// 明示する partition field ID は単一 spec にだけ指定でき、各フィールドに固有の正数を使う。
    #[test]
    fn build_snapshot_with_ids_rejects_invalid_partition_field_ids() {
        use crate::iceberg::schema::{
            PartitionField, PartitionLayout, PartitionTransform, test_schema,
        };

        let schema = test_schema(&fields());
        let partitions = [
            PartitionLayout::new(vec![
                PartitionField::time_with_source_id(PartitionTransform::Hour, 2),
                PartitionField::identity(1),
            ]),
            PartitionLayout::identity(1),
        ];
        let input = empty_snapshot(&schema, &partitions[..1]);
        for (ids, reason) in [
            ([1005, 0], "id=0"),
            ([1005, -1], "id=-1"),
            ([1005, 1005], "not unique"),
        ] {
            let error = build_snapshot_with_ids(&input, None, Some(&ids))
                .expect_err("不正な partition field ID は拒否する");
            assert!(error.contains(reason), "実際のエラー: {error}");
        }
        let error = build_snapshot_with_ids(
            &empty_snapshot(&schema, &partitions),
            None,
            Some(&[1005, 1006]),
        )
        .expect_err("複数の spec への明示指定は拒否する");
        assert!(
            error.contains("single partition spec"),
            "実際のエラー: {error}"
        );
    }

    /// 同一 spec に異なる field ID の manifest を混ぜない。省略して自動採番に戻す場合も拒否する。
    #[test]
    fn build_snapshot_checks_partition_field_ids_of_reused_manifests() {
        use crate::iceberg::schema::{PartitionLayout, PartitionTransform, test_schema};

        let schema = test_schema(&fields());
        let partitions = [PartitionLayout::time_with_source_id(
            PartitionTransform::Hour,
            2,
        )];
        let input = empty_snapshot(&schema, &partitions);
        let first = build_snapshot_with_ids(&input, None, Some(&[1005]))
            .expect("初版は任意の正の ID を指定できる");
        let previous = super::PreviousManifestEntry::from(&first.manifest_entries[0]);
        let second = SnapshotInput {
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            previous_manifests: &[previous],
            ..input
        };
        for ids in [None, Some([1006].as_slice())] {
            let error = build_snapshot_with_ids(&second, None, ids)
                .expect_err("既存の partition field ID を変更してはならない");
            assert!(
                error.contains("partition field ids"),
                "実際のエラー: {error}"
            );
        }
        // Replace と Delete では前の manifest を再利用しなくても、保持するスナップショットが
        // 新しい metadata の spec 定義を参照するため、既存 spec の ID を変更してはならない。
        for operation in [Operation::Replace, Operation::Delete] {
            let changed = SnapshotInput {
                operation,
                ..second
            };
            let error = build_snapshot_with_ids(&changed, None, Some(&[1006]))
                .expect_err("既存 spec の ID を変更してはならない");
            assert!(
                error.contains("partition field ids"),
                "operation={operation:?}, 実際のエラー: {error}"
            );
        }
        let next = build_snapshot_with_ids(&second, None, Some(&[1005]))
            .expect("同じ ID なら古い manifest を再利用できる");
        assert_eq!(next.manifest_entries.len(), 2);
        for entry in &next.manifest_entries {
            assert_eq!(entry.partition_field_ids, [1005]);
        }
        // 参照先の spec がない場合、現在の spec に読み替えずエラーにする。
        for spec_id in [-1, 1] {
            let invalid = super::PreviousManifestEntry {
                partition_spec_id: spec_id,
                ..super::PreviousManifestEntry::from(&first.manifest_entries[0])
            };
            let error = build_snapshot_with_ids(
                &SnapshotInput {
                    previous_manifests: &[invalid],
                    ..second
                },
                None,
                Some(&[1005]),
            )
            .expect_err("履歴にない spec は使用できない");
            assert!(
                error.contains("not in the history"),
                "実際のエラー: {error}"
            );
        }
        // 削除 manifest も保持スナップショットから参照されるため、データ manifest と同じく
        // 履歴に無い spec や field ID の変更を拒否する。
        let delete_manifest = super::PreviousManifestEntry {
            content: 1,
            partition_spec_id: 1,
            // 削除 manifest は先頭行 ID を持たない。ここでは spec の検証を確かめたいため、
            // 先頭行 ID を正しく None にしておく
            first_row_id: None,
            ..super::PreviousManifestEntry::from(&first.manifest_entries[0])
        };
        let error = build_snapshot_with_ids(
            &SnapshotInput {
                previous_manifests: &[delete_manifest],
                ..second
            },
            None,
            Some(&[1005]),
        )
        .expect_err("削除 manifest の spec も検証する");
        assert!(
            error.contains("not in the history"),
            "実際のエラー: {error}"
        );
        // partition の要約の数が spec のフィールド数と合わない manifest も再利用しない。
        let base = super::PreviousManifestEntry::from(&first.manifest_entries[0]);
        let mut summaries = base.partition_summaries;
        summaries.push(crate::iceberg::manifest::PartitionFieldSummary::new(
            false, None,
        ));
        let invalid_summary = super::PreviousManifestEntry {
            partition_summaries: summaries,
            ..base
        };
        let error = build_snapshot_with_ids(
            &SnapshotInput {
                previous_manifests: &[invalid_summary],
                ..second
            },
            None,
            Some(&[1005]),
        )
        .expect_err("要約の数が合わない manifest は再利用できない");
        assert!(
            error.contains("partition summaries"),
            "実際のエラー: {error}"
        );
    }

    /// 前の版から引き継ぐ manifest list のエントリーは、集計と来歴の値が正しくなければならない。
    #[test]
    fn build_snapshot_rejects_invalid_previous_manifest_entries() {
        use crate::iceberg::schema::{PartitionLayout, PartitionTransform, test_schema};

        let schema = test_schema(&fields());
        let partitions = [PartitionLayout::time_with_source_id(
            PartitionTransform::Hour,
            2,
        )];
        let input = empty_snapshot(&schema, &partitions);
        let first = build_snapshot_with_ids(&input, None, Some(&[1005])).expect("初版を作成できる");
        let base = super::PreviousManifestEntry::from(&first.manifest_entries[0]);
        let second = SnapshotInput {
            snapshot_id: 101,
            parent_snapshot_id: Some(100),
            version: 2,
            ..input
        };
        // 削除 manifest は先頭行 ID を持たない。ここでは不正な項目だけを変えたいため、
        // 基準のエントリーから先頭行 ID を外した削除 manifest も用意する
        let valid_delete = super::PreviousManifestEntry {
            content: 1,
            first_row_id: None,
            ..base.clone()
        };
        build_snapshot_with_ids(
            &SnapshotInput {
                previous_manifests: &[valid_delete],
                ..second
            },
            None,
            Some(&[1005]),
        )
        .expect("先頭行 ID のない削除 manifest は引き継げる");
        // 1 つずつ項目を壊し、集計と来歴の検証で拒否されることを確かめる
        let invalid_entries = [
            (
                "previous manifest content",
                super::PreviousManifestEntry {
                    content: 2,
                    ..base.clone()
                },
            ),
            (
                "previous manifest length",
                super::PreviousManifestEntry {
                    manifest_length: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest sequence number",
                super::PreviousManifestEntry {
                    sequence_number: 0,
                    ..base.clone()
                },
            ),
            (
                "previous manifest snapshot id",
                super::PreviousManifestEntry {
                    added_snapshot_id: 0,
                    ..base.clone()
                },
            ),
            (
                "previous manifest file counts",
                super::PreviousManifestEntry {
                    added_data_files: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest file counts",
                super::PreviousManifestEntry {
                    existing_data_files: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest file counts",
                super::PreviousManifestEntry {
                    deleted_data_files: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest row counts",
                super::PreviousManifestEntry {
                    added_rows: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest row counts",
                super::PreviousManifestEntry {
                    existing_rows: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest row counts",
                super::PreviousManifestEntry {
                    deleted_rows: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest min sequence number",
                super::PreviousManifestEntry {
                    min_sequence_number: -1,
                    ..base.clone()
                },
            ),
            (
                "previous manifest min sequence number",
                super::PreviousManifestEntry {
                    min_sequence_number: 2,
                    ..base.clone()
                },
            ),
            (
                "previous manifest first row id",
                super::PreviousManifestEntry {
                    first_row_id: Some(-1),
                    ..base.clone()
                },
            ),
            (
                "delete manifest must not have a first row id",
                super::PreviousManifestEntry {
                    content: 1,
                    first_row_id: Some(0),
                    ..base.clone()
                },
            ),
        ];
        for (reason, invalid) in invalid_entries {
            let error = build_snapshot_with_ids(
                &SnapshotInput {
                    previous_manifests: &[invalid],
                    ..second
                },
                None,
                Some(&[1005]),
            )
            .expect_err("不正な previous manifest は拒否する");
            assert!(
                error.contains(reason),
                "理由={reason}, 実際のエラー: {error}"
            );
        }
    }

    /// 旧版は合成列に 1000000 を固定し、追加列はユーザー列だけの連番で採番していた。
    /// その 2 世代を保持したまま新しい規則で続けても、保存済みの列は採番し直さない。
    #[test]
    fn build_snapshot_keeps_legacy_field_ids_in_retained_history() {
        use crate::iceberg::metadata::{read_history, read_previous};
        use crate::iceberg::schema::{PartitionLayout, PartitionTransform, resolve_field_ids};
        use crate::parquet::schema::Schema;

        let fields = [
            Field::new("id", DataType::Int64).with_field_id(1),
            Field::nullable("kind", DataType::String).with_field_id(2),
            Field::nullable("extra", DataType::String).with_field_id(1_000_001),
        ];
        let schema = |count| {
            resolve_field_ids(
                Schema::new(fields[..count].to_vec()).expect("スキーマは正しい"),
                Some(1_000_000),
                None,
            )
            .expect("指定した ID を保つ")
        };
        let partitions = [PartitionLayout::time_with_source_id(
            PartitionTransform::Hour,
            1_000_000,
        )];
        let mut history = Vec::new();
        let mut logs = Vec::new();
        // 出力時の新規採番の検証を経由せず、旧採番で書き出された 2 版を復元する。
        for (version, count) in [(1, 1), (2, 2)] {
            let artifacts = build_snapshot(&SnapshotInput {
                snapshot_id: version,
                version,
                parent_snapshot_id: (version == 2).then_some(1),
                ..empty_snapshot(&schema(count), &partitions)
            })
            .expect("旧採番のスナップショットを組み立てられる");
            let (entry, log) = read_history(
                core::str::from_utf8(&artifacts.metadata).expect("metadata は UTF-8 である"),
                &artifacts.manifest_list_path,
                &artifacts.metadata_path,
            )
            .expect("旧採番の履歴を読める");
            history.push(entry);
            logs.push(log);
        }
        // 親の失効後も、古い版に無い列をすべて新規追加とみなしてはならない。
        for retained in [1, 2] {
            for count in [2, 3] {
                let current = schema(count);
                let next = build_snapshot(&SnapshotInput {
                    snapshot_id: 3,
                    parent_snapshot_id: Some(2),
                    version: 3,
                    history: &history[..retained],
                    metadata_log: &logs[..retained],
                    ..empty_snapshot(&current, &partitions)
                })
                .expect("旧採番の履歴に続けて追記できる");
                let stored = read_previous(
                    core::str::from_utf8(&next.metadata).expect("metadata は UTF-8 である"),
                )
                .expect("追記したスキーマを復元できる");
                assert_eq!(stored.schema, current);
            }
        }
    }

    /// spec の source-id を採番に流用しない。時間 transform は合成列の ID、値 transform は
    /// 実際に存在するユーザー列の ID でなければならない。
    #[test]
    fn build_snapshot_rejects_a_mismatched_source_id() {
        use crate::iceberg::schema::{PartitionLayout, PartitionTransform};

        let layout = PartitionLayout::time_with_source_id(PartitionTransform::Hour, 100);
        let error = build_with_partitions(&[layout]).expect_err("合成列の ID は 2 である");
        assert!(error.contains("partition column"), "実際のエラー: {error}");
        for id in [0, 2, 100] {
            let error = build_with_partitions(&[PartitionLayout::identity(id)])
                .expect_err("ユーザー列の ID ではない");
            assert!(error.contains("source-id"), "実際のエラー: {error}");
        }
    }

    /// 同じ (source-id, transform) を 2 回持つ spec は、field ID と Avro のフィールド名が
    /// 重複した仕様違反の metadata になるため拒否する。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Partitioning" 節。partition field ID は
    /// テーブル全体で一意であり、同じ partition field (source-id と transform の組) には
    /// 同じ ID を使う。同じ spec 内で同じ組を 2 回書くと、1 つの spec の中で ID が重複する。
    #[test]
    fn build_snapshot_rejects_a_duplicate_partition_field() {
        let layout = crate::iceberg::schema::PartitionLayout::new(vec![
            crate::iceberg::schema::PartitionField::identity(2),
            crate::iceberg::schema::PartitionField::identity(2),
        ]);
        let error = build_with_partitions(&[layout]).expect_err("重複したフィールドは拒否する");
        assert!(
            error.contains("duplicate"),
            "重複として拒否されていない: error={error}"
        );
    }

    /// 時間 transform を 2 つ持つ spec は、リテンションの判定単位を決められないため拒否する。
    #[test]
    fn build_snapshot_rejects_two_time_transforms() {
        let layout = crate::iceberg::schema::PartitionLayout::new(vec![
            crate::iceberg::schema::PartitionField::time(
                crate::iceberg::schema::PartitionTransform::Hour,
            ),
            crate::iceberg::schema::PartitionField::time(
                crate::iceberg::schema::PartitionTransform::Day,
            ),
        ]);
        let error = build_with_partitions(&[layout]).expect_err("時間 transform 2 つは拒否する");
        assert!(
            error.contains("at most one time transform"),
            "時間 transform の数として拒否されていない: error={error}"
        );
    }

    /// フィールドが多すぎる spec は、パーティションのパスと metadata を表現できないため拒否する。
    #[test]
    fn build_snapshot_rejects_too_many_partition_fields() {
        let count = crate::partition_path::MAX_PARTITION_FIELDS + 1;
        let fields = (0..count)
            .map(|index| {
                crate::iceberg::schema::PartitionField::identity(
                    i32::try_from(index + 1).expect("テストのフィールド数は i32 に収まる"),
                )
            })
            .collect();
        let layout = crate::iceberg::schema::PartitionLayout::new(fields);
        let error =
            build_with_partitions(&[layout]).expect_err("フィールドが多すぎる spec は拒否する");
        assert!(
            error.contains("too many fields"),
            "フィールド数として拒否されていない: error={error}"
        );
    }

    /// 指定したスキーマ ID を、スナップショットの metadata に書く。
    #[test]
    fn build_snapshot_with_ids_uses_the_requested_schema_id() {
        let sync = [[0x44_u8; 16]; 2];
        let files = [file("tables/events/p/0/000000.parquet", 2, None, false)];
        let input = SnapshotInput {
            store_path: "s3://warehouse/events",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 100,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 1_700_000_000_000,
            schema: &crate::iceberg::schema::test_schema(&fields()),
            operation: Operation::Append,
            partitions: &[
                crate::iceberg::schema::PartitionLayout::time_with_source_id(
                    crate::iceberg::schema::PartitionTransform::Hour,
                    2,
                ),
            ],
            default_spec_id: 0,
            next_row_id: 0,
            files: &files,
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: sync,
        };
        let artifacts = build_snapshot_with_ids(&input, Some(7), None)
            .expect("指定したスキーマ ID でスナップショットを作れる");
        let json = ::nojson::RawJson::parse(
            core::str::from_utf8(&artifacts.metadata).expect("metadata は UTF-8 である"),
        )
        .expect("metadata は JSON である");
        let schema_id: i64 = json
            .value()
            .to_member("current-schema-id")
            .expect("current-schema-id がある")
            .required()
            .expect("current-schema-id は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(schema_id, 7, "指定したスキーマ ID が metadata に書かれる");

        let error = build_snapshot_with_ids(&input, Some(-1), None)
            .expect_err("負のスキーマ ID は拒否する");
        assert!(
            error.contains("schema-id=-1"),
            "スキーマ ID の検証エラーになっていない: error={error}"
        );
    }

    /// 単独では正しいスキーマでも、保持するスナップショットの ID と矛盾すれば拒否する。
    #[test]
    fn build_snapshot_rejects_id_changes_against_retained_history() {
        use crate::iceberg::metadata::read_history;
        use crate::iceberg::schema::{PartitionLayout, PartitionTransform, resolve_field_ids};
        use crate::parquet::schema::Schema;

        let schema = |id, partition, added: Option<i32>| {
            let mut fields = vec![Field::new("id", DataType::Int64).with_field_id(id)];
            if let Some(added) = added {
                fields.push(Field::nullable("label", DataType::String).with_field_id(added));
            }
            resolve_field_ids(
                Schema::new(fields).expect("スキーマは正しい"),
                Some(partition),
                None,
            )
            .expect("単独では有効な ID である")
        };
        let input = SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 1,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 100,
            schema: &schema(10, 30, None),
            operation: Operation::Append,
            partitions: &[PartitionLayout::time_with_source_id(
                PartitionTransform::Hour,
                30,
            )],
            default_spec_id: 0,
            next_row_id: 0,
            files: &[],
            replaced: super::FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: [[0x44; 16]; 2],
        };
        let first = build_snapshot_with_ids(&input, Some(7), None).expect("最初の版を作成できる");
        let text = core::str::from_utf8(&first.metadata).expect("metadata は UTF-8 である");
        let (history, log) = read_history(text, &first.manifest_list_path, &first.metadata_path)
            .expect("最初の版を履歴として読み込める");

        // 正しい拡張はユーザー列 10、合成列 30、追加列 31、スキーマ ID 8 である。
        // 一度に 1 つだけ条件を変え、履歴との照合で拒否されたことをエラーで確認する。
        let mismatch = "iceberg schema does not match the retained snapshot: snapshot-id=1";
        let reused = "iceberg schema id is reused by a different schema: schema-id=7";
        for (id, partition, added, schema_id, reason) in [
            (10, 29, 31, 8, mismatch),
            (11, 30, 31, 8, mismatch),
            (10, 30, 20, 8, mismatch),
            (10, 30, 31, 7, reused),
        ] {
            let second = SnapshotInput {
                snapshot_id: 2,
                parent_snapshot_id: Some(1),
                version: 2,
                timestamp_ms: 200,
                schema: &schema(id, partition, Some(added)),
                // 現在の合成列に合わせ、spec の検証ではなく履歴の検証まで進める。
                partitions: &[PartitionLayout::time_with_source_id(
                    PartitionTransform::Hour,
                    partition,
                )],
                history: core::slice::from_ref(&history),
                metadata_log: core::slice::from_ref(&log),
                ..input
            };
            let error = build_snapshot_with_ids(&second, Some(schema_id), None)
                .expect_err("履歴と整合しない ID は拒否する");
            assert_eq!(
                error, reason,
                "既存列={id} 合成列={partition} 追加列={added}"
            );
        }
    }
}

//! Iceberg v3 の manifest と manifest list を、Avro の OCF として組み立てる。
//!
//! 根拠: Apache Iceberg Table Spec の "Manifests" 節と "Manifest Lists" 節、および
//! Apache Avro Specification 1.12.0。スキーマは Iceberg v3 の manifest で使うフィールドのうち、
//! Ake が必要とするものを並べる。仕様はバージョン付きだが、将来変更される可能性はある。
//!
//! パーティションは partition spec のフィールドの並び順のタプルで表す。データファイル 1 つに
//! つき、フィールドの数と同じ数のパーティション値を持つ。時間 transform と bucket transform
//! の値は Avro の `int`、Int64 の identity transform の値は Avro の `long`、String の
//! identity transform の値は Avro の `string` で書き、manifest list の境界は
//! それぞれ 4 バイト、8 バイト、UTF-8 のバイト列にする。void transform の値は常に null で
//! あり、境界を書かずに `contains_null` だけを真にする。manifest list の `partitions` は、
//! フィールドごとの要約をフィールドの並び順に並べた配列である。
//!
//! 値 transform のソースのカラムが NULL の行は、transform の結果ではなく null の
//! パーティションに入る。値 transform のパーティションのフィールドは、この null を表せる
//! ように `["null", ...]` の union にする。時間 transform のフィールドは NULL にならない
//! ため union にしない。
//!
//! この実装では、次の制限を置いている。
//!
//! - 追記のスナップショットは、そのスナップショットで追加したファイルだけを新しい
//!   manifest に入れ、前の版のデータ manifest を manifest list で引き継ぐ
//! - ファイルを置き換える・削除するスナップショットは、すべてのデータファイルを 1 つの
//!   manifest に入れる
//! - 削除ベクターがある場合は、削除 manifest を 1 つ書き、manifest list に並べる

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::avro::{AvroBuffer, ObjectContainerFile, write_object_container_file};
use crate::iceberg::schema::{
    PartitionLayout, partition_field_name, partition_fields_json_with_ids,
};

/// manifest list の Avro スキーマ。
///
/// Iceberg v3 の manifest_file のフィールドを、field ID 付きで並べている。
const MANIFEST_LIST_SCHEMA: &str = include_str!("../../avro/manifest-list.avsc");

/// manifest の Avro スキーマ。
///
/// Iceberg v3 の manifest_entry のフィールドを、field ID 付きで並べている。
/// パーティションは `_ake_partition_<field-id>` の identity partition を表す。
const MANIFEST_ENTRY_SCHEMA: &str = include_str!("../../avro/manifest-entry.avsc");

/// manifest のエントリーの status の値。
///
/// 根拠: Apache Iceberg Table Spec の "Manifests" 節。0 が EXISTING、1 が ADDED、2 が
/// DELETED である。DELETED は削除を記録するだけで、スキャンの対象にはならない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileStatus {
    /// 以前からあるファイル。
    Existing,
    /// このスナップショットで追加されたファイル。
    Added,
    /// このスナップショットで削除されたファイル。
    Deleted,
}

impl FileStatus {
    /// manifest のエントリーに書く status の値。
    fn code(self) -> i32 {
        match self {
            Self::Existing => 0,
            Self::Added => 1,
            Self::Deleted => 2,
        }
    }
}

/// manifest に書くパーティション値の型。
///
/// partition spec が決める、パーティションのフィールドの Iceberg のデータ型である。
/// 定義は [`crate::iceberg::schema::PartitionValueKind`] にあり、ここでは互換性のために
/// 再公開する。
pub use crate::iceberg::schema::PartitionValueKind;

/// manifest に書く、データファイル 1 つ分のパーティション値。
///
/// マニフェストの Avro スキーマも partition spec に合わせて切り替えるため、値の型を
/// 取り違えないよう列挙子で区別する。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PartitionValue {
    /// Avro の `int` で書く値。
    Int(i64),
    /// Avro の `long` で書く値。
    Long(i64),
    /// Avro の `string` で書く値 (UTF-8)。String の identity transform が使う。
    Str(String),
    /// void transform の値。常に null である。
    Void,
}

impl PartitionValue {
    /// 値を返す。void transform の値は null のため `None` を返す。
    pub(crate) fn get(&self) -> Option<i64> {
        match self {
            Self::Int(value) | Self::Long(value) => Some(*value),
            Self::Str(_) | Self::Void => None,
        }
    }

    /// 文字列の値を返す。String の identity transform ではない場合は `None` を返す。
    pub(crate) fn string(&self) -> Option<&str> {
        match self {
            Self::Str(value) => Some(value),
            Self::Int(_) | Self::Long(_) | Self::Void => None,
        }
    }

    /// 値の型を返す。
    pub(crate) fn kind(&self) -> PartitionValueKind {
        match self {
            Self::Int(_) => PartitionValueKind::Int,
            Self::Long(_) => PartitionValueKind::Long,
            Self::Str(_) => PartitionValueKind::String,
            Self::Void => PartitionValueKind::Void,
        }
    }

    /// 2 つの値の小さい方を返す。型が違う場合は `None` を返す。
    pub(crate) fn minimum(self, other: Self) -> Option<Self> {
        if self.kind() != other.kind() {
            return None;
        }
        Some(match (self, other) {
            (Self::Int(left), Self::Int(right)) => Self::Int(left.min(right)),
            (Self::Long(left), Self::Long(right)) => Self::Long(left.min(right)),
            // 文字列は UTF-8 のバイト列の順で比べる。Rust の String の順序はバイト列の
            // 順序と同じであり、Iceberg の string の境界の比較と一致する
            (Self::Str(left), Self::Str(right)) => Self::Str(left.min(right)),
            (Self::Void, Self::Void) => Self::Void,
            _ => return None,
        })
    }

    /// 2 つの値の大きい方を返す。型が違う場合は `None` を返す。
    pub(crate) fn maximum(self, other: Self) -> Option<Self> {
        if self.kind() != other.kind() {
            return None;
        }
        Some(match (self, other) {
            (Self::Int(left), Self::Int(right)) => Self::Int(left.max(right)),
            (Self::Long(left), Self::Long(right)) => Self::Long(left.max(right)),
            (Self::Str(left), Self::Str(right)) => Self::Str(left.max(right)),
            (Self::Void, Self::Void) => Self::Void,
            _ => return None,
        })
    }
}

/// manifest list に書く、パーティション値の範囲。
///
/// void transform は境界を持たないため、最小値と最大値はどちらも null を表す値になる。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionBounds {
    /// 範囲の最小値。
    minimum: PartitionValue,
    /// 範囲の最大値。
    maximum: PartitionValue,
}

impl PartitionBounds {
    /// パーティション値の最小値と最大値から、manifest list に書く範囲を作る。
    pub(crate) fn new(minimum: PartitionValue, maximum: PartitionValue) -> Option<Self> {
        if minimum.kind() != maximum.kind() {
            return None;
        }
        Some(Self { minimum, maximum })
    }

    /// `int` の範囲を作る。
    pub fn int(minimum: i64, maximum: i64) -> Self {
        Self {
            minimum: PartitionValue::Int(minimum),
            maximum: PartitionValue::Int(maximum),
        }
    }

    /// `long` の範囲を作る。
    pub fn long(minimum: i64, maximum: i64) -> Self {
        Self {
            minimum: PartitionValue::Long(minimum),
            maximum: PartitionValue::Long(maximum),
        }
    }

    /// `string` の範囲を作る。
    pub fn string(minimum: String, maximum: String) -> Self {
        Self {
            minimum: PartitionValue::Str(minimum),
            maximum: PartitionValue::Str(maximum),
        }
    }

    /// void transform の範囲を作る。境界は書かない。
    pub fn void() -> Self {
        Self {
            minimum: PartitionValue::Void,
            maximum: PartitionValue::Void,
        }
    }

    /// 値の型を返す。
    pub fn kind(&self) -> PartitionValueKind {
        self.minimum.kind()
    }

    /// 数値の範囲の最小値を返す。`string` と void transform では `None` を返す。
    pub fn minimum_i64(&self) -> Option<i64> {
        self.minimum.get()
    }

    /// 数値の範囲の最大値を返す。`string` と void transform では `None` を返す。
    pub fn maximum_i64(&self) -> Option<i64> {
        self.maximum.get()
    }

    /// 文字列の範囲の最小値を返す。`string` の identity transform ではない場合は
    /// `None` を返す。
    pub fn minimum_string(&self) -> Option<&str> {
        self.minimum.string()
    }

    /// 文字列の範囲の最大値を返す。`string` の identity transform ではない場合は
    /// `None` を返す。
    pub fn maximum_string(&self) -> Option<&str> {
        self.maximum.string()
    }
}

/// manifest list に書く、パーティションのフィールド 1 つ分の要約。
///
/// manifest list の `partitions` は、partition spec のフィールドと同じ並び順の要約の配列で
/// ある。フィールドごとに、NULL のパーティションを含むかどうかと、NULL でない値の範囲を持つ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionFieldSummary {
    /// 含まれるファイルに、このフィールドが NULL のパーティションが 1 つでもあるかどうか。
    contains_null: bool,
    /// 含まれるファイルの、このフィールドの値の範囲。
    ///
    /// NULL でない値が 1 つも無い場合と、void transform のフィールドでは `None` になる。
    bounds: Option<PartitionBounds>,
}

impl PartitionFieldSummary {
    /// フィールドの要約を作る。
    pub fn new(contains_null: bool, bounds: Option<PartitionBounds>) -> Self {
        Self {
            contains_null,
            bounds,
        }
    }

    /// NULL のパーティションを含むかどうかを返す。
    pub fn contains_null(&self) -> bool {
        self.contains_null
    }

    /// 値の範囲を返す。NULL でない値が無い場合は `None` を返す。
    pub fn bounds(&self) -> Option<&PartitionBounds> {
        self.bounds.as_ref()
    }
}

/// データファイル 1 つ分の、カラムの統計情報。キーは Iceberg の field ID である。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnStatistics {
    /// カラムごとの、圧縮後のバイト数。
    pub column_sizes: BTreeMap<i32, i64>,
    /// カラムごとの値の数 (NULL を含む)。
    pub value_counts: BTreeMap<i32, i64>,
    /// カラムごとの NULL の数。
    pub null_value_counts: BTreeMap<i32, i64>,
    /// カラムごとの最小値。Parquet の PLAIN エンコードのバイト列。
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    /// カラムごとの最大値。
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

/// manifest に書くデータファイル 1 つ分の情報。
#[derive(Debug)]
pub(crate) struct ManifestDataFile<'a> {
    /// このスナップショットでの状態。
    pub(crate) status: FileStatus,
    /// ファイルの状態が決まったスナップショットの ID。
    pub(crate) snapshot_id: i64,
    /// ファイルが追加されたときの sequence number。
    pub(crate) data_sequence_number: i64,
    /// このファイルの先頭の行に割り当てる row ID。継承に任せる場合は `None`。
    pub(crate) first_row_id: Option<i64>,
    /// 生きているファイルの来歴の並び (`SnapshotArtifacts::origins`) での添字。
    ///
    /// 書き出した manifest の継承後の `first_row_id` を、呼び出し側へ返す来歴へ
    /// 反映するために使う。削除したファイルでは `None` である。
    pub(crate) origin_index: Option<usize>,
    /// データファイルの場所。Iceberg の location と同じく URI で書く。
    pub(crate) path: &'a str,
    /// ファイルのバイト数。
    pub(crate) size_in_bytes: i64,
    /// ファイルの行数。
    pub(crate) record_count: i64,
    /// このファイルの Iceberg の partition 値。transform の結果であり、partition spec の
    /// フィールドの並び順に並ぶ。
    ///
    /// 値 transform のソースが NULL の行だけを持つファイルのフィールドは `None` であり、
    /// manifest には null を書く。
    pub(crate) partition_values: Vec<Option<PartitionValue>>,
    /// カラムの統計情報。求められない場合は `None`。
    pub(crate) statistics: Option<&'a ColumnStatistics>,
    /// Parquet の行グループの開始オフセット。読み手の分割に使う。
    pub(crate) split_offsets: Option<&'a [i64]>,
    /// ADDED でも `first_row_id` を明示するかどうか。
    ///
    /// コンパクションで行を書き直したファイルは、行 ID を新しく割り当てないため、
    /// manifest の継承に頼らず明示する。
    pub(crate) explicit_first_row_id: bool,
    /// ファイルの内容。0 はデータ、1 は位置削除 (削除ベクター)。
    pub(crate) content: i32,
    /// ファイル形式。データは PARQUET、削除ベクターは PUFFIN。
    pub(crate) file_format: &'a str,
    /// 削除ベクターが参照するデータファイル。
    pub(crate) referenced_data_file: Option<&'a str>,
    /// 削除ベクターの Puffin ファイル内での開始オフセット。
    pub(crate) content_offset: Option<i64>,
    /// 削除ベクターの Puffin ファイル内での長さ。
    pub(crate) content_size_in_bytes: Option<i64>,
}

/// manifest list に書く manifest 1 つ分の情報。
#[derive(Debug)]
pub(crate) struct ManifestListEntry<'a> {
    /// 0 はデータ、1 は削除ベクター。
    pub(crate) content: i32,
    /// この manifest が使う partition spec の ID。
    pub(crate) partition_spec_id: i32,
    /// manifest の場所。
    pub(crate) manifest_path: &'a str,
    /// manifest のバイト数。
    pub(crate) manifest_length: i64,
    /// manifest を作ったスナップショットの sequence number。
    pub(crate) sequence_number: i64,
    /// manifest を追加したスナップショットの ID。
    pub(crate) added_snapshot_id: i64,
    /// manifest に含まれる、追加されたファイルの数。
    pub(crate) added_data_files: i32,
    /// manifest に含まれる、以前からあるファイルの数。
    pub(crate) existing_data_files: i32,
    /// manifest に含まれる、削除されたファイルの数。
    pub(crate) deleted_data_files: i32,
    /// 追加されたファイルの行数の合計。
    pub(crate) added_rows: i64,
    /// 以前からあるファイルの行数の合計。
    pub(crate) existing_rows: i64,
    /// 削除されたファイルの行数の合計。
    pub(crate) deleted_rows: i64,
    /// manifest に含まれるファイルの sequence number の最小値。
    pub(crate) min_sequence_number: i64,
    /// manifest の先頭の row ID。割り当てない場合は `None`。
    pub(crate) first_row_id: Option<i64>,
    /// 含まれるファイルの、パーティションのフィールドごとの要約。
    ///
    /// partition spec のフィールドと同じ並び順であり、同じ数だけ並ぶ。要約が 1 つも
    /// 情報を持たない場合は、manifest list には null を書く。
    pub(crate) partition_summaries: Vec<PartitionFieldSummary>,
}

/// manifest list 全体の情報。
#[derive(Debug)]
pub(crate) struct ManifestList<'a> {
    /// スナップショットの ID。
    pub(crate) snapshot_id: i64,
    /// スナップショットの sequence number。
    pub(crate) sequence_number: i64,
    /// データ manifest と削除 manifest。
    pub(crate) manifests: Vec<ManifestListEntry<'a>>,
}

/// union の map を書く。値は long である。
///
/// 無い場合と空の場合も null を書く。統計情報を求められないカラムがある場合に、そのカラムだけを
/// 省くのではなく、map 全体を null にするためである。
fn write_long_map(buffer: &mut AvroBuffer, entries: Option<&BTreeMap<i32, i64>>) {
    let Some(entries) = entries.filter(|entries| !entries.is_empty()) else {
        buffer.write_null();
        return;
    };
    // union の非 null を選ぶ
    buffer.write_long(1);
    buffer.write_array_start(entries.len());
    for (key, value) in entries {
        buffer.write_int(*key);
        buffer.write_long(*value);
    }
    buffer.write_array_end();
}

/// union の map を書く。値は bytes である。
fn write_bytes_map(buffer: &mut AvroBuffer, entries: Option<&BTreeMap<i32, Vec<u8>>>) {
    let Some(entries) = entries.filter(|entries| !entries.is_empty()) else {
        buffer.write_null();
        return;
    };
    // union の非 null を選ぶ
    buffer.write_long(1);
    buffer.write_array_start(entries.len());
    for (key, value) in entries {
        buffer.write_int(*key);
        // Avro の bytes は、長さを書いてから本体を書く
        buffer.write_long(i64::try_from(value.len()).expect("statistics value length fits in i64"));
        buffer.write_bytes(value);
    }
    buffer.write_array_end();
}

/// manifest の partition フィールドに、パーティション値 1 つ分を書く。
///
/// 値 transform のパーティションのフィールドは `["null", ...]` の union である。Avro の
/// union は、選んだ枝の添字を先に書く。NULL のパーティションは 0 であり、値は 1 である。
/// 時間 transform のフィールドは union ではないため、添字を書かない。
///
/// int で書く transform の値が i32 の範囲に収まらない場合は、値を丸めずにエラーにする。
/// 丸めた値を書くと、別のパーティションの値として読まれてしまうためである。データファイル
/// と削除したファイルのどちらでも同じ扱いにする。
fn write_partition_value(
    buffer: &mut AvroBuffer,
    kind: PartitionValueKind,
    nullable: bool,
    value: Option<&PartitionValue>,
) -> Result<(), String> {
    // void transform のパーティションの値は常に null である
    if kind == PartitionValueKind::Void || value.is_none() {
        buffer.write_null();
        return Ok(());
    }
    if nullable {
        buffer.write_long(1);
    }
    let value = value.expect("never happens: null is returned above");
    match kind {
        PartitionValueKind::Int => {
            let raw = value
                .get()
                .ok_or_else(|| String::from("iceberg partition value is missing an int value"))?;
            let written = i32::try_from(raw).map_err(|_| {
                format!("iceberg partition value exceeds the int range: value={raw}")
            })?;
            buffer.write_int(written);
        }
        PartitionValueKind::Long => {
            let raw = value
                .get()
                .ok_or_else(|| String::from("iceberg partition value is missing a long value"))?;
            buffer.write_long(raw);
        }
        PartitionValueKind::String => {
            let raw = value
                .string()
                .ok_or_else(|| String::from("iceberg partition value is missing a string value"))?;
            buffer.write_string(raw);
        }
        PartitionValueKind::Void => {
            unreachable!("never happens: void is returned above")
        }
    }
    Ok(())
}

/// manifest の partition フィールドに、フィールドの並び順どおりに値を書く。
///
/// `values` は partition spec のフィールドの並び順であり、フィールドの数と一致しなければ
/// ならない。
fn write_partition_fields(
    buffer: &mut AvroBuffer,
    partition: &PartitionLayout,
    values: &[Option<PartitionValue>],
) -> Result<(), String> {
    debug_assert_eq!(
        partition.fields().len(),
        values.len(),
        "never happens: the partition values match the partition spec"
    );
    for (field, value) in partition.fields().iter().zip(values) {
        write_partition_value(
            buffer,
            field.value_kind(),
            field.partition_field_is_nullable(),
            value.as_ref(),
        )?;
    }
    Ok(())
}

/// 統計情報の map を書く。統計情報が無ければすべて null になる。
fn write_statistics_maps(buffer: &mut AvroBuffer, statistics: Option<&ColumnStatistics>) {
    write_long_map(
        buffer,
        statistics.map(|statistics| &statistics.column_sizes),
    );
    write_long_map(
        buffer,
        statistics.map(|statistics| &statistics.value_counts),
    );
    write_long_map(
        buffer,
        statistics.map(|statistics| &statistics.null_value_counts),
    );
    // 137: nan_value_counts (NaN は値の比較から外しているため書かない)
    buffer.write_null();
    write_bytes_map(
        buffer,
        statistics.map(|statistics| &statistics.lower_bounds),
    );
    write_bytes_map(
        buffer,
        statistics.map(|statistics| &statistics.upper_bounds),
    );
}

/// manifest のエントリ 1 つを書く。
///
/// `kind` はパーティションのフィールドの Iceberg のデータ型であり、`nullable` はその
/// フィールドが NULL を取り得るかどうかである。
fn write_manifest_entry(
    file: &ManifestDataFile<'_>,
    partition: &PartitionLayout,
) -> Result<Vec<u8>, String> {
    debug_assert!(
        file.partition_values.len() == partition.fields().len(),
        "never happens: the partition values match the partition spec"
    );
    for (field, value) in partition.fields().iter().zip(&file.partition_values) {
        debug_assert!(
            value
                .as_ref()
                .is_none_or(|value| value.kind() == field.value_kind()),
            "never happens: the partition value matches the transform's type"
        );
        debug_assert!(
            value.is_some() || field.partition_field_is_nullable(),
            "never happens: a null partition value is only written to a nullable field"
        );
    }
    let mut buffer = AvroBuffer::default();

    // status: 1 は追加されたファイル、0 は以前からあるファイル、2 は削除されたファイルを表す
    buffer.write_int(file.status.code());
    // snapshot_id: union [null, long] の long
    buffer.write_long(1);
    buffer.write_long(file.snapshot_id);
    // sequence_number: union [null, long]。新しく追加したファイルは manifest の
    // sequence number から継承するため null を書く。書き直したファイルは、データが
    // 元の古い sequence number に属するため明示する。根拠: Apache Iceberg Table Spec の
    // "Sequence Number Inheritance" 節
    if file.status == FileStatus::Added && !file.explicit_first_row_id {
        buffer.write_null();
    } else {
        buffer.write_long(1);
        buffer.write_long(file.data_sequence_number);
    }
    // file_sequence_number: ファイルを追加したスナップショットの sequence number である。
    // 根拠: Apache Iceberg Table Spec の "Sequence Number Inheritance" 節。追加された
    // ファイルは manifest の sequence number から継承するため null を書き、以前からある
    // ファイルと削除されたファイルは、追加したときの値をそのまま書く。Ake はファイルを
    // 追加した時点の version を data と file の両方に使う
    if file.status == FileStatus::Added {
        buffer.write_null();
    } else {
        buffer.write_long(1);
        buffer.write_long(file.data_sequence_number);
    }

    buffer.write_int(file.content);
    buffer.write_string(file.path);
    buffer.write_string(file.file_format);
    // partition: transform ごとに 1 つの値を書く。Avro スキーマも同じ型で切り替えている
    write_partition_fields(&mut buffer, partition, &file.partition_values)?;
    buffer.write_long(file.record_count);
    buffer.write_long(file.size_in_bytes);
    // 108: column_sizes、109: value_counts、110: null_value_counts、137: nan_value_counts、
    // 125: lower_bounds、128: upper_bounds
    write_statistics_maps(&mut buffer, file.statistics);
    // 131: key_metadata
    buffer.write_null();
    // 132: split_offsets。行グループの開始オフセットを書く
    match file.split_offsets {
        Some(offsets) => {
            buffer.write_long(1);
            buffer.write_array_start(offsets.len());
            for offset in offsets {
                buffer.write_long(*offset);
            }
            buffer.write_array_end();
        }
        None => buffer.write_null(),
    }
    // 135: equality_ids、140: sort_order_id
    buffer.write_null();
    buffer.write_null();
    // 142: first_row_id。追加されたファイルは manifest の first_row_id から継承し、
    // 以前からあるファイルと削除されたファイルは割り当て済みの値を明示する
    let first_row_id = file
        .first_row_id
        .filter(|_| file.status != FileStatus::Added || file.explicit_first_row_id);
    match first_row_id {
        Some(first_row_id) => {
            buffer.write_long(1);
            buffer.write_long(first_row_id);
        }
        None => buffer.write_null(),
    }
    // 143: referenced_data_file
    match file.referenced_data_file {
        Some(referenced_data_file) => {
            buffer.write_long(1);
            buffer.write_string(referenced_data_file);
        }
        None => buffer.write_null(),
    }
    // 144: content_offset
    match file.content_offset {
        Some(content_offset) => {
            buffer.write_long(1);
            buffer.write_long(content_offset);
        }
        None => buffer.write_null(),
    }
    // 145: content_size_in_bytes
    match file.content_size_in_bytes {
        Some(content_size_in_bytes) => {
            buffer.write_long(1);
            buffer.write_long(content_size_in_bytes);
        }
        None => buffer.write_null(),
    }

    Ok(buffer.into_vec())
}

/// manifest の Avro スキーマを、partition spec のフィールドに合わせて返す。
///
/// 固定のスキーマの partition のレコードのフィールドを、partition spec のフィールド名・
/// フィールド ID・transform の値の型に差し替える。名前は Avro の識別子規則を満たす
/// `_ake_partition_<field-id>` であり、ユーザーのカラム名は使わない。値 transform は NULL の
/// パーティションを表せるように `["null", ...]` の union にする。名前は JSON の文字列として
/// 正しく引用符を外す必要があるため、nojson で組み立てる。
fn manifest_entry_schema(partition: &PartitionLayout, field_ids: &[i32]) -> String {
    debug_assert_eq!(
        partition.fields().len(),
        field_ids.len(),
        "never happens: every partition field has a field id"
    );
    // 固定のスキーマにある、時間 transform 1 つの partition のタプル
    const PARTITION_TUPLE: &str =
        r#"[{"name":"_ake_partition_start","type":"int","field-id":1000}]"#;
    let mut fields = String::from("[");
    for (index, (field, field_id)) in partition.fields().iter().zip(field_ids).enumerate() {
        if index > 0 {
            fields.push(',');
        }
        let name = nojson::json(|f| f.string(partition_field_name(*field_id))).to_string();
        // NULL のパーティションを書けるよう、値 transform のフィールドは union にする
        let avro_type = match field.value_kind() {
            PartitionValueKind::Int => "int",
            PartitionValueKind::Long => "long",
            PartitionValueKind::String => "string",
            // void transform は値を持たない
            PartitionValueKind::Void => "long",
        };
        if field.partition_field_is_nullable() {
            fields.push_str(&format!(
                r#"{{"name":{name},"type":["null","{avro_type}"],"default":null,"field-id":{field_id}}}"#
            ));
        } else {
            fields.push_str(&format!(
                r#"{{"name":{name},"type":"{avro_type}","field-id":{field_id}}}"#
            ));
        }
    }
    fields.push(']');
    // 固定スキーマの置換に失敗すると、partition を持たない不正な manifest を書いてしまう。
    // release でも気づけるよう、debug_assert ではなく assert で確かめる
    assert!(
        MANIFEST_ENTRY_SCHEMA.contains(PARTITION_TUPLE),
        "never happens: the fixed schema has the partition tuple of the time transform"
    );
    MANIFEST_ENTRY_SCHEMA.replacen(PARTITION_TUPLE, &fields, 1)
}

/// manifest を書くときの partition spec と、その spec の ID・field ID の開始位置。
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartitionSpecHeader<'a> {
    /// manifest が使う partition spec。
    pub(crate) spec: &'a PartitionLayout,
    /// この spec の履歴での ID。
    pub(crate) spec_id: i32,
    /// この spec のパーティションのフィールドの field ID。フィールドの並び順と同じである。
    ///
    /// field ID はテーブル全体で一意でなければならない。履歴に同じフィールドが現れていれば
    /// その ID を再利用するため、spec の中で連番とは限らない。
    pub(crate) field_ids: &'a [i32],
}

/// manifest を組み立てる。
///
/// `partition` は partition spec である。`partition-spec` の fields 配列と、partition
/// フィールドの Avro の型 (時間 transform は `int`、Int64 の identity transform は `long`、
/// String の identity transform は `string`) をここから決める。
/// `partition_spec_id` は spec の履歴での ID、`field_ids` はこの spec のパーティションの
/// フィールドの field ID である。field ID はテーブル全体で一意でなければならないため、
/// 履歴に同じフィールドが現れていれば、その ID を再利用する。
/// 根拠: Apache Iceberg Table Spec の "Manifests" 節。manifest のヘッダーの
/// `partition-spec` には spec ID を持たない fields 配列を書き、`partition-spec-id` に
/// 別途 spec の ID を書く。
///
/// パーティションの値が transform の型に収まらない場合 (int で書く値が i32 の範囲を
/// 超える場合) は、値を丸めずにエラーにする。
pub(crate) fn write_manifest(
    schema: &str,
    header: PartitionSpecHeader<'_>,
    content: &str,
    files: &[ManifestDataFile<'_>],
    schema_id: i32,
    sync: &[u8; 16],
) -> Result<Vec<u8>, String> {
    let partition = header.spec;
    let partition_fields = partition_fields_json_with_ids(partition, header.field_ids);
    let mut records: Vec<Vec<u8>> = Vec::with_capacity(files.len());
    for file in files {
        records.push(write_manifest_entry(file, partition)?);
    }
    let avro_schema = manifest_entry_schema(partition, header.field_ids);
    Ok(write_object_container_file(&ObjectContainerFile {
        schema: &avro_schema,
        metadata: &[
            ("schema", schema),
            // この manifest を書いたスキーマの ID
            ("schema-id", &schema_id.to_string()),
            ("partition-spec", &partition_fields),
            ("partition-spec-id", &header.spec_id.to_string()),
            // Ake は Iceberg v3 のテーブルだけを書く
            ("format-version", "3"),
            ("content", content),
        ],
        records: &records,
        sync,
    }))
}

/// union `[null, bytes]` の bytes として、境界のバイト列を書く。
///
/// 長さは i64 で書き、その後に本体を書く。
fn write_bound_bytes(buffer: &mut AvroBuffer, bytes: &[u8]) {
    buffer.write_long(1);
    buffer.write_long(i64::try_from(bytes.len()).expect("never fails: a bound fits in i64"));
    buffer.write_bytes(bytes);
}

/// manifest list を組み立てる。
pub(crate) fn write_manifest_list(input: &ManifestList<'_>, sync: &[u8; 16]) -> Vec<u8> {
    let records: Vec<Vec<u8>> = input
        .manifests
        .iter()
        .map(|manifest| {
            let mut buffer = AvroBuffer::default();
            buffer.write_string(manifest.manifest_path);
            buffer.write_long(manifest.manifest_length);
            // partition_spec_id と content
            buffer.write_int(manifest.partition_spec_id);
            buffer.write_int(manifest.content);
            // manifest を作ったスナップショットの sequence number と、含まれるファイルの最小値
            buffer.write_long(manifest.sequence_number);
            buffer.write_long(manifest.min_sequence_number);
            // 追加したスナップショットの ID
            buffer.write_long(manifest.added_snapshot_id);
            // 追加・以前からある・削除したファイルの数
            buffer.write_int(manifest.added_data_files);
            buffer.write_int(manifest.existing_data_files);
            buffer.write_int(manifest.deleted_data_files);
            // 追加・以前からある・削除した行数
            buffer.write_long(manifest.added_rows);
            buffer.write_long(manifest.existing_rows);
            buffer.write_long(manifest.deleted_rows);
            // 507: partitions。partition spec のフィールドごとに、NULL のパーティションを
            // 含むかどうかと、NULL でない値の範囲を要約する。void transform のフィールドは
            // 値が常に NULL であるため、contains_null を真にして境界を書かない。要約が 1 つも
            // 情報を持たない場合は null を書く
            let has_summary = manifest.partition_summaries.iter().any(|summary| {
                summary.contains_null
                    || summary.bounds.is_some()
                    || summary
                        .bounds
                        .as_ref()
                        .is_some_and(|bounds| bounds.kind() == PartitionValueKind::Void)
            });
            if has_summary {
                buffer.write_long(1);
                buffer.write_array_start(manifest.partition_summaries.len());
                for summary in &manifest.partition_summaries {
                    // void transform の値は常に NULL であるため、contains_null を真にする
                    let contains_null = summary.contains_null
                        || summary
                            .bounds
                            .as_ref()
                            .is_some_and(|bounds| bounds.kind() == PartitionValueKind::Void);
                    buffer.write_boolean(contains_null);
                    // 518: contains_nan。NaN を値の比較から外しているため書かない
                    buffer.write_null();
                    match summary.bounds.as_ref() {
                        Some(bounds) => match bounds.kind() {
                            PartitionValueKind::Int => {
                                let minimum = i32::try_from(bounds.minimum_i64().unwrap_or(0))
                                    .unwrap_or(0)
                                    .to_le_bytes();
                                let maximum = i32::try_from(bounds.maximum_i64().unwrap_or(0))
                                    .unwrap_or(0)
                                    .to_le_bytes();
                                write_bound_bytes(&mut buffer, &minimum);
                                write_bound_bytes(&mut buffer, &maximum);
                            }
                            PartitionValueKind::Long => {
                                let minimum = bounds.minimum_i64().unwrap_or(0).to_le_bytes();
                                let maximum = bounds.maximum_i64().unwrap_or(0).to_le_bytes();
                                write_bound_bytes(&mut buffer, &minimum);
                                write_bound_bytes(&mut buffer, &maximum);
                            }
                            PartitionValueKind::String => {
                                // string の境界は UTF-8 のバイト列である
                                let minimum =
                                    bounds.minimum_string().unwrap_or_default().as_bytes();
                                let maximum =
                                    bounds.maximum_string().unwrap_or_default().as_bytes();
                                write_bound_bytes(&mut buffer, minimum);
                                write_bound_bytes(&mut buffer, maximum);
                            }
                            // void transform の境界は書かない
                            PartitionValueKind::Void => {
                                buffer.write_null();
                                buffer.write_null();
                            }
                        },
                        // NULL のパーティションしか無い場合は境界を書かない
                        None => {
                            buffer.write_null();
                            buffer.write_null();
                        }
                    }
                }
                buffer.write_array_end();
            } else {
                buffer.write_null();
            }
            // 520: first_row_id
            match manifest.first_row_id {
                Some(first_row_id) => {
                    buffer.write_long(1);
                    buffer.write_long(first_row_id);
                }
                None => buffer.write_null(),
            }
            buffer.into_vec()
        })
        .collect();

    let snapshot_id = input.snapshot_id.to_string();
    let sequence_number = input.sequence_number.to_string();
    write_object_container_file(&ObjectContainerFile {
        schema: MANIFEST_LIST_SCHEMA,
        metadata: &[
            ("snapshot-id", &snapshot_id),
            // Ake は Iceberg v3 のテーブルだけを書く
            ("format-version", "3"),
            ("sequence-number", &sequence_number),
        ],
        records: &records,
        sync,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        ColumnStatistics, FileStatus, MANIFEST_ENTRY_SCHEMA, MANIFEST_LIST_SCHEMA,
        ManifestDataFile, ManifestList, ManifestListEntry, PartitionBounds, PartitionFieldSummary,
        PartitionSpecHeader, PartitionValue, PartitionValueKind, manifest_entry_schema,
        write_manifest, write_manifest_list, write_partition_value,
    };
    use crate::avro::AvroBuffer;
    use crate::iceberg::schema::{
        PartitionLayout, PartitionTransform, partition_fields_json, partition_fields_json_with_ids,
    };
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    /// テストで使う manifest のスキーマ (Iceberg のテーブルスキーマ)。
    const EMPTY_SCHEMA: &str = r#"{"type":"struct","schema-id":0,"fields":[]}"#;

    /// テストで使う、時間 transform の partition spec。
    fn partition_spec() -> PartitionLayout {
        PartitionLayout::time(PartitionTransform::Hour)
    }

    /// テストで使う、identity transform の partition spec。
    fn identity_spec() -> PartitionLayout {
        PartitionLayout::identity(2)
    }

    /// テストで使う同期マーカー。
    const SYNC: [u8; 16] = [0x11; 16];

    /// manifest list 用の別の同期マーカー (manifest と取り違えていないことの確認に使う)。
    const SYNC_LIST: [u8; 16] = [0x22; 16];

    /// テストで使うデータファイルの場所。
    const FILE_PATH: &str = "opfs://ake/tables/events/p/0/000001.parquet";

    /// テストで使うデータファイル 1 つ分の情報を作る。
    fn data_file(status: FileStatus) -> ManifestDataFile<'static> {
        ManifestDataFile {
            status,
            snapshot_id: 7,
            data_sequence_number: 2,
            first_row_id: None,
            origin_index: None,
            path: FILE_PATH,
            size_in_bytes: 1024,
            record_count: 3,
            partition_values: alloc::vec![Some(PartitionValue::Int(0))],
            statistics: None,
            split_offsets: None,
            explicit_first_row_id: false,
            content: 0,
            file_format: "PARQUET",
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    /// OCF を先頭から読み進めるカーソル。
    struct Cursor<'a> {
        bytes: &'a [u8],
        offset: usize,
    }

    impl<'a> Cursor<'a> {
        /// バイト列の先頭からのカーソルを作る。
        fn new(bytes: &'a [u8]) -> Self {
            Self { bytes, offset: 0 }
        }

        /// 残りをすべて読み終えたかどうか。
        fn done(&self) -> bool {
            self.offset == self.bytes.len()
        }

        /// 指定したバイト数を読み、そのスライスを返す。
        fn raw(&mut self, length: usize) -> &'a [u8] {
            let end = self.offset + length;
            assert!(end <= self.bytes.len(), "Avro のデータが途中で終わっている");
            let value = &self.bytes[self.offset..end];
            self.offset = end;
            value
        }

        /// zigzag 符号化された long を読む。
        fn long(&mut self) -> i64 {
            let mut shift = 0;
            let mut value: u64 = 0;
            loop {
                let byte = self.raw(1)[0];
                value |= u64::from(byte & 0x7f) << shift;
                // 最上位ビットが 0 なら、このバイトが最後である
                if byte & 0x80 == 0 {
                    return ((value >> 1) as i64) ^ -((value & 1) as i64);
                }
                shift += 7;
            }
        }

        /// int を読む。Avro の int は long と同じ表現である。
        fn int(&mut self) -> i32 {
            i32::try_from(self.long()).expect("int の範囲に収まる")
        }

        /// 長さ付きのバイト列を読む。
        fn sized(&mut self) -> &'a [u8] {
            let length = usize::try_from(self.long()).expect("長さが負でない");
            self.raw(length)
        }

        /// string を読む。
        fn string(&mut self) -> String {
            String::from_utf8(self.sized().to_vec()).expect("UTF-8 の文字列である")
        }

        /// union の要素の番号を読み、期待した番号であることを確かめる。
        fn union(&mut self, expected: i64) {
            let index = self.long();
            assert_eq!(index, expected, "Avro の union の要素番号が違う");
        }

        /// union の null を読む。
        fn null(&mut self) {
            self.union(0);
        }

        /// union の非 null の long を読む。
        fn union_long(&mut self) -> i64 {
            self.union(1);
            self.long()
        }

        /// union の array の要素を、0 の要素数が現れるまで読む。
        fn array_items(&mut self, mut item: impl FnMut(&mut Self)) {
            loop {
                let count = self.long();
                if count == 0 {
                    return;
                }
                // 負の数は、その後にブロックのバイト数が続く
                let count = usize::try_from(count.unsigned_abs()).expect("要素数が収まる");
                for _ in 0..count {
                    item(self);
                }
            }
        }

        /// union の map (キー int、値 long) を読み、対応表にする。
        fn long_map(&mut self) -> BTreeMap<i32, i64> {
            let mut entries = BTreeMap::new();
            // union [null, array] の要素番号を読む
            if self.long() == 0 {
                return entries;
            }
            self.array_items(|cursor| {
                let key = cursor.int();
                entries.insert(key, cursor.long());
            });
            entries
        }

        /// union の map (キー int、値 bytes) を読み、対応表にする。
        fn bytes_map(&mut self) -> BTreeMap<i32, Vec<u8>> {
            let mut entries = BTreeMap::new();
            // union [null, array] の要素番号を読む
            if self.long() == 0 {
                return entries;
            }
            self.array_items(|cursor| {
                let key = cursor.int();
                entries.insert(key, cursor.sized().to_vec());
            });
            entries
        }
    }

    /// OCF から読み出した内容。
    struct Container {
        /// ヘッダーのメタデータ。
        metadata: BTreeMap<String, Vec<u8>>,
        /// ブロックに書かれたレコードの数。
        record_count: i64,
        /// レコードを連結したブロック。
        block: Vec<u8>,
        /// ヘッダーの同期マーカー。
        sync: Vec<u8>,
    }

    /// OCF を読み、ヘッダーのメタデータとブロックを返す。
    fn read_container(bytes: &[u8]) -> Container {
        let mut cursor = Cursor::new(bytes);
        assert_eq!(cursor.raw(4), b"Obj\x01", "magic が違う");
        let mut metadata = BTreeMap::new();
        cursor.array_items(|cursor| {
            let key = cursor.string();
            metadata.insert(key, cursor.sized().to_vec());
        });
        let sync = cursor.raw(16).to_vec();
        let record_count = cursor.long();
        let block = cursor.sized().to_vec();
        assert_eq!(
            cursor.raw(16),
            sync.as_slice(),
            "ブロックの同期マーカーが違う"
        );
        assert!(cursor.done(), "OCF の読み残しがある");
        Container {
            metadata,
            record_count,
            block,
            sync,
        }
    }

    /// manifest を 1 つ組み立てる。
    fn manifest_of(files: &[ManifestDataFile<'_>]) -> Vec<u8> {
        write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &partition_spec(),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            files,
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる")
    }

    /// identity transform の manifest を 1 つ組み立てる。
    fn identity_manifest_of(files: &[ManifestDataFile<'_>]) -> Vec<u8> {
        write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &identity_spec(),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            files,
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる")
    }

    /// manifest のエントリー 1 つを読む。
    struct Entry {
        status: i32,
        snapshot_id: i64,
        data_sequence_number: Option<i64>,
        file_sequence_number: Option<i64>,
        content: i32,
        path: String,
        file_format: String,
        partition_value: Option<i64>,
        /// String の identity transform のパーティション値。
        partition_string_value: Option<String>,
        record_count: i64,
        size_in_bytes: i64,
        column_sizes: BTreeMap<i32, i64>,
        value_counts: BTreeMap<i32, i64>,
        null_value_counts: BTreeMap<i32, i64>,
        lower_bounds: BTreeMap<i32, Vec<u8>>,
        upper_bounds: BTreeMap<i32, Vec<u8>>,
        split_offsets: Option<Vec<i64>>,
        first_row_id: Option<i64>,
        referenced_data_file: Option<String>,
        content_offset: Option<i64>,
        content_size_in_bytes: Option<i64>,
    }

    /// manifest のエントリーを 1 つ読み、カーソルを次へ進める。
    ///
    /// `kind` は partition フィールドの Avro の型である。
    fn read_entry_of_kind(
        cursor: &mut Cursor<'_>,
        kind: PartitionValueKind,
        nullable: bool,
    ) -> Entry {
        let status = cursor.int();
        let snapshot_id = cursor.union_long();
        let data_sequence_number = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        let file_sequence_number = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        let content = cursor.int();
        let path = cursor.string();
        let file_format = cursor.string();
        // 値 transform の partition フィールドは union ["null", ...] であり、添字 0 が null、
        // 1 が値である。時間 transform のフィールドは union ではない
        let mut partition_string_value = None;
        let mut partition_value = None;
        let present = if nullable {
            cursor.long() == 1
        } else {
            kind != PartitionValueKind::Void
        };
        if present {
            match kind {
                PartitionValueKind::Int => partition_value = Some(i64::from(cursor.int())),
                PartitionValueKind::Long => partition_value = Some(cursor.long()),
                PartitionValueKind::String => {
                    partition_string_value = Some(cursor.string());
                }
                PartitionValueKind::Void => {
                    unreachable!("never happens: a void transform has no partition value")
                }
            }
        }
        let record_count = cursor.long();
        let size_in_bytes = cursor.long();
        let column_sizes = cursor.long_map();
        let value_counts = cursor.long_map();
        let null_value_counts = cursor.long_map();
        // 137: nan_value_counts は書かない
        cursor.null();
        let lower_bounds = cursor.bytes_map();
        let upper_bounds = cursor.bytes_map();
        // 131: key_metadata
        cursor.null();
        // 132: split_offsets
        let split_offsets = if cursor.long() == 0 {
            None
        } else {
            let count = cursor.long();
            let mut offsets = Vec::new();
            for _ in 0..count {
                offsets.push(cursor.long());
            }
            // 配列の終端
            assert_eq!(cursor.long(), 0);
            Some(offsets)
        };
        // 135: equality_ids、140: sort_order_id
        cursor.null();
        cursor.null();
        let first_row_id = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        let referenced_data_file = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.string())
        };
        let content_offset = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        let content_size_in_bytes = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        Entry {
            status,
            snapshot_id,
            data_sequence_number,
            file_sequence_number,
            content,
            path,
            file_format,
            partition_value,
            partition_string_value,
            record_count,
            size_in_bytes,
            column_sizes,
            value_counts,
            null_value_counts,
            lower_bounds,
            upper_bounds,
            split_offsets,
            first_row_id,
            referenced_data_file,
            content_offset,
            content_size_in_bytes,
        }
    }

    /// manifest のバイト列から、エントリーをすべて読む。
    /// manifest のバイト列から、エントリーをすべて読む。
    ///
    /// `long_partition` が真なら long の値 transform (Int64 の identity)、偽なら時間
    /// transform の manifest として読む。時間 transform の partition フィールドは NULL を
    /// 取らないため、union の添字を読まない。
    fn read_entries(bytes: &[u8], long_partition: bool) -> Vec<Entry> {
        read_entries_of_kind(
            bytes,
            if long_partition {
                PartitionValueKind::Long
            } else {
                PartitionValueKind::Int
            },
            long_partition,
        )
    }

    /// manifest のバイト列から、パーティション値の型を指定してエントリーをすべて読む。
    fn read_entries_of_kind(bytes: &[u8], kind: PartitionValueKind, nullable: bool) -> Vec<Entry> {
        let container = read_container(bytes);
        let mut cursor = Cursor::new(&container.block);
        let mut entries = Vec::new();
        for _ in 0..container.record_count {
            entries.push(read_entry_of_kind(&mut cursor, kind, nullable));
        }
        assert!(cursor.done(), "manifest の読み残しがある");
        entries
    }

    /// manifest list のレコード 1 つ分の、テストで読む値。
    struct ManifestFile {
        manifest_path: String,
        manifest_length: i64,
        partition_spec_id: i32,
        content: i32,
        sequence_number: i64,
        min_sequence_number: i64,
        added_snapshot_id: i64,
        added_data_files: i32,
        existing_data_files: i32,
        deleted_data_files: i32,
        added_rows: i64,
        existing_rows: i64,
        deleted_rows: i64,
        first_row_id: Option<i64>,
        partition_bounds: Option<(i64, i64)>,
        /// String の identity transform の、UTF-8 の境界。
        partition_string_bounds: Option<(String, String)>,
        /// NULL のパーティションを含むかどうか。
        partition_contains_null: bool,
        /// 全フィールドの要約。フィールドごとに (NULL を含むか, 数値の境界, 文字列の境界)。
        summaries: Vec<SummaryTuple>,
    }

    /// テストで読む、パーティションのフィールド 1 つ分の要約。
    ///
    /// NULL を含むかどうか、数値の境界、文字列の境界を持つ。
    type SummaryTuple = (bool, Option<(i64, i64)>, Option<(String, String)>);

    /// manifest list のバイト列から、レコードをすべて読む。
    fn read_manifest_files(bytes: &[u8], long_partition: bool) -> Vec<ManifestFile> {
        read_manifest_files_of_kind(
            bytes,
            if long_partition {
                PartitionValueKind::Long
            } else {
                PartitionValueKind::Int
            },
        )
    }

    /// manifest list のバイト列から、パーティション値の型を指定してレコードをすべて読む。
    fn read_manifest_files_of_kind(bytes: &[u8], kind: PartitionValueKind) -> Vec<ManifestFile> {
        let container = read_container(bytes);
        let mut cursor = Cursor::new(&container.block);
        let mut files = Vec::new();
        for _ in 0..container.record_count {
            let manifest_path = cursor.string();
            let manifest_length = cursor.long();
            let partition_spec_id = cursor.int();
            let content = cursor.int();
            let sequence_number = cursor.long();
            let min_sequence_number = cursor.long();
            let added_snapshot_id = cursor.long();
            let added_data_files = cursor.int();
            let existing_data_files = cursor.int();
            let deleted_data_files = cursor.int();
            let added_rows = cursor.long();
            let existing_rows = cursor.long();
            let deleted_rows = cursor.long();
            // 507: partitions。null か、partition spec のフィールドの数だけ要約を持つ配列である。
            // テストでは最初のフィールドの要約だけを読む
            let mut partition_bounds = None;
            let mut partition_string_bounds = None;
            let mut partition_contains_null = false;
            let mut summaries: Vec<SummaryTuple> = Vec::new();
            let partitions = cursor.long();
            if partitions == 1 {
                let count = cursor.long();
                assert!(count >= 1, "partition 要約の要素数が 0 である");
                for index in 0..count {
                    let contains_null = cursor.raw(1)[0] != 0;
                    cursor.null(); // contains_nan
                    // lower_bound と upper_bound。NULL のパーティションしか無い場合は両方 null である
                    let mut numeric = [0_i64; 2];
                    let mut text = [String::new(), String::new()];
                    let mut present = [false; 2];
                    for slot in 0..2 {
                        if cursor.long() == 0 {
                            continue;
                        }
                        present[slot] = true;
                        let length = usize::try_from(cursor.long()).expect("長さが負でない");
                        match kind {
                            PartitionValueKind::String => {
                                text[slot] = String::from_utf8(cursor.raw(length).to_vec())
                                    .expect("bound は UTF-8 である");
                            }
                            PartitionValueKind::Int => {
                                assert_eq!(length, 4, "int の bound は 4 バイトである");
                                let bytes: [u8; 4] =
                                    cursor.raw(length).try_into().expect("4 バイトである");
                                numeric[slot] = i64::from(i32::from_le_bytes(bytes));
                            }
                            PartitionValueKind::Long => {
                                assert_eq!(length, 8, "long の bound は 8 バイトである");
                                let bytes: [u8; 8] =
                                    cursor.raw(length).try_into().expect("8 バイトである");
                                numeric[slot] = i64::from_le_bytes(bytes);
                            }
                            PartitionValueKind::Void => {
                                unreachable!("never happens: void transform has no bounds")
                            }
                        }
                    }
                    assert_eq!(present[0], present[1], "境界は両方あるか、両方無いかである");
                    // フィールドごとの要約を覚える
                    let string_bounds = (kind == PartitionValueKind::String && present[0])
                        .then(|| (text[0].clone(), text[1].clone()));
                    summaries.push((
                        contains_null,
                        present[0].then_some((numeric[0], numeric[1])),
                        string_bounds,
                    ));
                    // 単一フィールドの spec のテストのために、最初のフィールドの要約は
                    // 個別の項目にも入れる
                    if index == 0 {
                        partition_contains_null = contains_null;
                        if present[0] {
                            match kind {
                                PartitionValueKind::String => {
                                    partition_string_bounds =
                                        Some((text[0].clone(), text[1].clone()));
                                }
                                _ => partition_bounds = Some((numeric[0], numeric[1])),
                            }
                        }
                    }
                }
                assert_eq!(cursor.long(), 0, "配列の終端が無い");
            } else {
                assert_eq!(partitions, 0, "partitions の union の要素番号が違う");
            }
            let first_row_id = if cursor.long() == 0 {
                None
            } else {
                Some(cursor.long())
            };
            files.push(ManifestFile {
                manifest_path,
                manifest_length,
                partition_spec_id,
                content,
                sequence_number,
                min_sequence_number,
                added_snapshot_id,
                added_data_files,
                existing_data_files,
                deleted_data_files,
                added_rows,
                existing_rows,
                deleted_rows,
                first_row_id,
                partition_bounds,
                partition_string_bounds,
                partition_contains_null,
                summaries,
            });
        }
        assert!(cursor.done(), "manifest list の読み残しがある");
        files
    }

    /// テストで使う manifest list の入力を作る。
    fn manifest_list() -> ManifestList<'static> {
        ManifestList {
            snapshot_id: 42,
            sequence_number: 5,
            manifests: vec![ManifestListEntry {
                content: 0,
                partition_spec_id: 0,
                manifest_path: "opfs://ake/tables/events/metadata/00000-m0-42.avro",
                manifest_length: 128,
                sequence_number: 5,
                added_snapshot_id: 42,
                added_data_files: 0,
                existing_data_files: 1,
                deleted_data_files: 2,
                added_rows: 0,
                existing_rows: 3,
                deleted_rows: 7,
                min_sequence_number: 2,
                first_row_id: None,
                partition_summaries: Vec::new(),
            }],
        }
    }

    #[test]
    fn manifest_writes_added_existing_and_deleted_status_codes() {
        // 根拠: Apache Iceberg Table Spec の "Manifests" 節。0 が EXISTING、1 が ADDED、
        // 2 が DELETED である
        let entries = read_entries(
            &manifest_of(&[
                data_file(FileStatus::Added),
                data_file(FileStatus::Existing),
                data_file(FileStatus::Deleted),
            ]),
            false,
        );
        assert_eq!(
            entries.iter().map(|entry| entry.status).collect::<Vec<_>>(),
            vec![1, 0, 2],
            "status は ADDED=1、EXISTING=0、DELETED=2 である"
        );
    }

    /// manifest のヘッダーは、渡された spec ID と partition field ID を書く。
    #[test]
    fn manifest_header_uses_the_given_partition_spec_id_and_field_ids() {
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &partition_spec(),
                spec_id: 1,
                field_ids: &[1005],
            },
            "data",
            &[data_file(FileStatus::Added)],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");
        let container = read_container(&bytes);
        let text = |key: &str| {
            String::from_utf8(
                container
                    .metadata
                    .get(key)
                    .unwrap_or_else(|| panic!("{key} が無い"))
                    .clone(),
            )
            .expect("UTF-8 である")
        };
        // spec を変えたテーブルでは、manifest は自分の spec ID を書く
        assert_eq!(text("partition-spec-id"), "1");
        assert_eq!(
            text("partition-spec"),
            partition_fields_json_with_ids(&partition_spec(), &[1005])
        );
        // Avro スキーマの partition のフィールド ID も、渡された field ID になる
        assert!(
            text("avro.schema").contains(r#""field-id":1005"#),
            "partition field の field ID がずれている"
        );
    }

    #[test]
    fn manifest_header_describes_an_iceberg_v3_data_manifest() {
        // ヘッダーのメタデータは、読み手が manifest を解釈するために必要な値である
        let container = read_container(&manifest_of(&[data_file(FileStatus::Added)]));
        let text = |key: &str| {
            String::from_utf8(
                container
                    .metadata
                    .get(key)
                    .unwrap_or_else(|| panic!("{key} が無い"))
                    .clone(),
            )
            .expect("UTF-8 である")
        };
        assert_eq!(text("format-version"), "3");
        assert_eq!(text("content"), "data");
        assert_eq!(text("schema-id"), "0");
        assert_eq!(text("partition-spec-id"), "0");
        assert_eq!(text("schema"), EMPTY_SCHEMA);
        // partition-spec には spec ID を持たない fields 配列を書く
        assert_eq!(
            text("partition-spec"),
            partition_fields_json(&partition_spec())
        );
        assert_eq!(text("avro.codec"), "null");
        // 固定スキーマの partition のタプルだけを、spec に合わせたフィールドに差し替える
        assert_eq!(
            text("avro.schema"),
            manifest_entry_schema(&partition_spec(), &[1000])
        );
        assert_eq!(container.sync, SYNC.to_vec(), "渡した同期マーカーを使う");
    }

    #[test]
    fn manifest_writes_the_four_byte_magic_and_a_single_block() {
        // OCF のヘッダーは magic、メタデータ、同期マーカーであり、ブロックは 1 つだけである
        let bytes = manifest_of(&[
            data_file(FileStatus::Added),
            data_file(FileStatus::Existing),
        ]);
        assert_eq!(&bytes[..4], b"Obj\x01", "magic が違う");
        let container = read_container(&bytes);
        assert_eq!(container.record_count, 2, "1 つのブロックにまとめる");
    }

    #[test]
    fn first_row_id_is_null_for_added_and_explicit_for_existing_and_deleted() {
        let mut existing = data_file(FileStatus::Existing);
        existing.first_row_id = Some(11);
        let mut deleted = data_file(FileStatus::Deleted);
        deleted.first_row_id = Some(11);
        deleted.snapshot_id = 42;
        let entries = read_entries(
            &manifest_of(&[data_file(FileStatus::Added), existing, deleted]),
            false,
        );

        // 追加されたファイルの row ID は manifest の first_row_id から継承する
        assert_eq!(entries[0].first_row_id, None);
        // 以前からあるファイルと削除されたファイルは、割り当て済みの値を明示する
        assert_eq!(entries[1].first_row_id, Some(11));
        assert_eq!(entries[2].first_row_id, Some(11));
        // 削除されたファイルの snapshot_id は、削除したスナップショットの ID である
        assert_eq!(entries[2].snapshot_id, 42);
        // データの sequence number は、ファイルを追加したときの値のままである
        assert_eq!(entries[2].data_sequence_number, Some(2));
    }

    #[test]
    fn first_row_id_is_null_when_the_allocation_is_unknown() {
        // 行 ID を持たない古い記録のファイルは、manifest の first_row_id からの継承に任せる
        let entries = read_entries(&manifest_of(&[data_file(FileStatus::Existing)]), false);
        assert_eq!(entries[0].first_row_id, None);
    }

    #[test]
    fn rewritten_added_file_writes_explicit_sequence_and_first_row_id() {
        // コンパクションで書き直したファイルは、元の行 ID と data sequence number を
        // 引き継いでいるため、manifest から継承せず明示する
        let mut file = data_file(FileStatus::Added);
        file.first_row_id = Some(11);
        file.explicit_first_row_id = true;
        let entries = read_entries(&manifest_of(&[file]), false);
        assert_eq!(entries[0].first_row_id, Some(11));
        assert_eq!(entries[0].data_sequence_number, Some(2));
        // file_sequence_number は追加したスナップショットの sequence number から継承する
        assert_eq!(entries[0].file_sequence_number, None);
    }

    #[test]
    fn sequence_numbers_are_null_for_added_and_equal_to_data_for_others() {
        // 根拠: Apache Iceberg Table Spec の "Sequence Number Inheritance" 節。追加された
        // ファイルは manifest の sequence number から継承し、それ以外は元の値のままにする。
        // 書き直したファイルは古い data sequence number を明示するが、ここでは新しく追加した
        // ファイルを確かめる
        let mut existing = data_file(FileStatus::Existing);
        existing.first_row_id = Some(11);
        let mut deleted = data_file(FileStatus::Deleted);
        deleted.first_row_id = Some(11);
        deleted.snapshot_id = 42;
        let entries = read_entries(
            &manifest_of(&[data_file(FileStatus::Added), existing, deleted]),
            false,
        );
        assert_eq!(entries[0].data_sequence_number, None);
        assert_eq!(entries[0].file_sequence_number, None);
        assert_eq!(entries[1].file_sequence_number, Some(2));
        assert_eq!(entries[2].file_sequence_number, Some(2));
        // 以前からあるファイルと削除したファイルは、元の data sequence number を持つ
        assert_eq!(entries[1].data_sequence_number, Some(2));
        assert_eq!(entries[2].data_sequence_number, Some(2));
    }

    #[test]
    fn data_file_fields_are_written_in_the_spec_order() {
        // data_file の content と形式とパーティションの値も、仕様どおりに書く
        let mut file = data_file(FileStatus::Deleted);
        file.record_count = 9;
        file.size_in_bytes = 2048;
        file.partition_values = alloc::vec![Some(PartitionValue::Int(1))];
        let entries = read_entries(&manifest_of(&[file]), false);
        assert_eq!(entries[0].content, 0, "content の 0 はデータファイルである");
        assert_eq!(entries[0].path, FILE_PATH);
        assert_eq!(entries[0].file_format, "PARQUET");
        assert_eq!(entries[0].partition_value, Some(1));
        assert_eq!(entries[0].record_count, 9);
        assert_eq!(entries[0].size_in_bytes, 2048);
    }

    #[test]
    fn statistics_are_written_as_field_id_keyed_maps() {
        // 統計情報は field ID をキーにした map であり、削除されたファイルにも残す
        let statistics = ColumnStatistics {
            column_sizes: BTreeMap::from([(1, 10)]),
            value_counts: BTreeMap::from([(1, 9)]),
            null_value_counts: BTreeMap::from([(1, 2)]),
            lower_bounds: BTreeMap::from([(1, vec![1])]),
            upper_bounds: BTreeMap::from([(1, vec![9])]),
        };
        let mut file = data_file(FileStatus::Deleted);
        file.statistics = Some(&statistics);
        let entries = read_entries(&manifest_of(&[file]), false);
        assert_eq!(entries[0].column_sizes, BTreeMap::from([(1, 10)]));
        assert_eq!(entries[0].value_counts, BTreeMap::from([(1, 9)]));
        assert_eq!(entries[0].null_value_counts, BTreeMap::from([(1, 2)]));
        assert_eq!(entries[0].lower_bounds, BTreeMap::from([(1, vec![1u8])]));
        assert_eq!(entries[0].upper_bounds, BTreeMap::from([(1, vec![9u8])]));
    }

    #[test]
    fn empty_statistics_maps_are_written_as_null() {
        // 統計情報が無いカラムがある場合は、そのカラムだけを省かず map 全体を null にする
        let statistics = ColumnStatistics::default();
        let mut file = data_file(FileStatus::Added);
        file.statistics = Some(&statistics);
        let entries = read_entries(&manifest_of(&[file]), false);
        assert!(entries[0].column_sizes.is_empty());
        assert!(entries[0].value_counts.is_empty());
        assert!(entries[0].null_value_counts.is_empty());
        assert!(entries[0].lower_bounds.is_empty());
        assert!(entries[0].upper_bounds.is_empty());
    }

    #[test]
    fn empty_manifest_has_a_header_and_a_block_with_no_records() {
        // データファイルが 0 件でも OCF として読める形にする。既存の書き出しと同じく、
        // レコード数 0、バイト数 0 のブロックと末尾の同期マーカーを書く
        let bytes = manifest_of(&[]);
        let container = read_container(&bytes);
        assert_eq!(container.record_count, 0, "レコード数は 0 である");
        assert!(container.block.is_empty(), "ブロックのバイト数は 0 である");
        assert!(read_entries(&bytes, false).is_empty());
        // 末尾の同期マーカーはブロックのあとに必ず付く
        assert_eq!(
            &bytes[bytes.len() - 16..],
            &SYNC,
            "末尾の同期マーカーが違う"
        );
    }

    #[test]
    fn manifest_list_writes_deleted_counts_and_null_first_row_id() {
        let files = read_manifest_files(&write_manifest_list(&manifest_list(), &SYNC_LIST), false);
        assert_eq!(files.len(), 1);
        let file = &files[0];
        assert_eq!(
            file.manifest_path,
            "opfs://ake/tables/events/metadata/00000-m0-42.avro"
        );
        assert_eq!(file.manifest_length, 128);
        assert_eq!((file.partition_spec_id, file.content), (0, 0));
        assert_eq!(file.sequence_number, 5);
        assert_eq!(file.min_sequence_number, 2);
        assert_eq!(file.added_snapshot_id, 42);
        // 削除だけのスナップショットでも、追加と以前からあるファイルの数は required である
        assert_eq!(file.added_data_files, 0);
        assert_eq!(file.existing_data_files, 1);
        assert_eq!(file.deleted_data_files, 2);
        assert_eq!(file.added_rows, 0);
        assert_eq!(file.existing_rows, 3);
        assert_eq!(file.deleted_rows, 7);
        // 削除だけのスナップショットでは、row ID を割り当てない
        assert_eq!(file.first_row_id, None);
    }

    #[test]
    fn manifest_list_writes_first_row_id_when_files_are_added() {
        let mut input = manifest_list();
        let entry = &mut input.manifests[0];
        entry.added_data_files = 2;
        entry.existing_data_files = 0;
        entry.deleted_data_files = 0;
        entry.added_rows = 3;
        entry.existing_rows = 0;
        entry.deleted_rows = 0;
        entry.min_sequence_number = 5;
        entry.first_row_id = Some(100);
        let files = read_manifest_files(&write_manifest_list(&input, &SYNC_LIST), false);
        assert_eq!(files[0].first_row_id, Some(100));
    }

    #[test]
    fn manifest_list_header_describes_the_snapshot() {
        let container = read_container(&write_manifest_list(&manifest_list(), &SYNC_LIST));
        let text = |key: &str| {
            String::from_utf8(
                container
                    .metadata
                    .get(key)
                    .unwrap_or_else(|| panic!("{key} が無い"))
                    .clone(),
            )
            .expect("UTF-8 である")
        };
        assert_eq!(text("snapshot-id"), "42");
        assert_eq!(text("sequence-number"), "5");
        assert_eq!(text("format-version"), "3");
        assert_eq!(text("avro.schema"), MANIFEST_LIST_SCHEMA);
        assert_eq!(
            container.sync,
            SYNC_LIST.to_vec(),
            "渡した同期マーカーを使う"
        );
        assert_eq!(
            container.record_count, 1,
            "manifest list のレコードは 1 つである"
        );
    }

    #[test]
    fn manifest_list_writes_partition_bounds_for_scan_planning() {
        // 根拠: Apache Iceberg Table Spec の "Manifest Lists" 節の 507 と
        // "Scan Planning" 節。identity partition の値の範囲を書くと、読み手が
        // manifest を丸ごと読まずに済む
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(
            false,
            Some(PartitionBounds::int(1_000, 9_000)),
        )];
        let files = read_manifest_files(&write_manifest_list(&input, &[0x33; 16]), false);
        assert_eq!(files[0].partition_bounds, Some((1_000, 9_000)));
    }

    /// manifest list は、データ manifest と削除 manifest を並べられる。
    #[test]
    fn manifest_list_writes_data_and_delete_manifests() {
        let mut input = manifest_list();
        input.manifests.push(ManifestListEntry {
            content: 1,
            partition_spec_id: 1,
            manifest_path: "opfs://ake/tables/events/metadata/00000-d0-42.avro",
            manifest_length: 64,
            sequence_number: 5,
            added_snapshot_id: 42,
            added_data_files: 1,
            existing_data_files: 0,
            deleted_data_files: 0,
            added_rows: 3,
            existing_rows: 0,
            deleted_rows: 0,
            min_sequence_number: 5,
            first_row_id: None,
            partition_summaries: Vec::new(),
        });
        let files = read_manifest_files(&write_manifest_list(&input, &SYNC_LIST), false);
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].content, 0);
        assert_eq!(files[1].content, 1);
        // manifest list の partition_spec_id は、manifest ごとに書く
        assert_eq!(files[0].partition_spec_id, 0);
        assert_eq!(files[1].partition_spec_id, 1);
        assert_eq!(
            files[1].manifest_path,
            "opfs://ake/tables/events/metadata/00000-d0-42.avro"
        );
        assert_eq!(files[1].added_data_files, 1);
        assert_eq!(files[1].added_rows, 3);
    }

    /// 削除 manifest のエントリーは、Puffin の参照情報を持つ。
    #[test]
    fn delete_manifest_entry_has_puffin_reference() {
        let mut file = data_file(FileStatus::Added);
        file.content = 1;
        file.file_format = "puffin";
        file.referenced_data_file = Some("opfs://ake/data.parquet");
        file.content_offset = Some(4);
        file.content_size_in_bytes = Some(50);
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &partition_spec(),
                spec_id: 0,
                field_ids: &[1000],
            },
            "deletes",
            &[file],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");
        let entries = read_entries(&bytes, false);
        assert_eq!(entries[0].content, 1);
        assert_eq!(entries[0].file_format, "puffin");
        assert_eq!(
            entries[0].referenced_data_file.as_deref(),
            Some("opfs://ake/data.parquet")
        );
        assert_eq!(entries[0].content_offset, Some(4));
        assert_eq!(entries[0].content_size_in_bytes, Some(50));
    }

    /// 固定ファイルの Avro スキーマが、JSON の record として読める。
    #[test]
    fn fixed_avro_schemas_are_valid_json_records() {
        for (schema, expected_name) in [
            (MANIFEST_ENTRY_SCHEMA, "manifest_entry"),
            (MANIFEST_LIST_SCHEMA, "manifest_file"),
        ] {
            let json = nojson::RawJson::parse(schema).expect("固定スキーマは JSON である");
            let root = json.value();
            let name: String = root
                .to_member("name")
                .expect("name がある")
                .required()
                .expect("name は必須である")
                .try_into()
                .expect("name は文字列である");
            assert_eq!(name, expected_name);
            let fields: Vec<nojson::RawJsonValue<'_, '_>> = root
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である")
                .try_into()
                .expect("fields は配列である");
            assert!(!fields.is_empty(), "fields が空である");
            if expected_name == "manifest_file" {
                // v2/v3 の標準名と field ID を固定する。レコードは名前ではなく位置で
                // 書いているため、スキーマの名前だけが誤っても書き出しは成功してしまう。
                for expected in [
                    "\"name\":\"added_files_count\",\"type\":\"int\",\"field-id\":504",
                    "\"name\":\"existing_files_count\",\"type\":\"int\",\"field-id\":505",
                    "\"name\":\"deleted_files_count\",\"type\":\"int\",\"field-id\":506",
                ] {
                    assert!(
                        MANIFEST_LIST_SCHEMA.contains(expected),
                        "manifest list の標準フィールド定義がない: {expected}"
                    );
                }
            }
        }
    }

    /// split_offsets は、行グループの開始オフセットとして manifest に書かれる。
    #[test]
    fn manifest_writes_split_offsets() {
        const OFFSETS: [i64; 2] = [4, 2_048];
        let mut file = data_file(FileStatus::Existing);
        file.split_offsets = Some(&OFFSETS);
        let entries = read_entries(&manifest_of(&[file]), false);
        assert_eq!(entries[0].split_offsets, Some(vec![4, 2_048]));
    }

    /// 書き直した ADDED ファイルは、manifest の継承ではなく行 ID を明示する。
    #[test]
    fn added_rewritten_file_writes_explicit_first_row_id() {
        let mut file = data_file(FileStatus::Added);
        file.first_row_id = Some(0);
        file.explicit_first_row_id = true;
        let entries = read_entries(&manifest_of(&[file]), false);
        assert_eq!(entries[0].first_row_id, Some(0));
        assert_eq!(entries[0].status, 1);
    }

    /// identity transform の manifest は、partition 値を long で書く。
    #[test]
    fn identity_manifest_writes_the_partition_value_as_long() {
        let mut file = data_file(FileStatus::Added);
        file.partition_values = alloc::vec![Some(PartitionValue::Long(-1))];
        let bytes = identity_manifest_of(&[file]);
        let entries = read_entries(&bytes, true);
        assert_eq!(entries[0].partition_value, Some(-1));

        // Avro スキーマの partition フィールドは long であり、ソースのカラム名を持つ
        let container = read_container(&bytes);
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert!(
            avro_schema
                .contains(r#""name":"_ake_partition_1000","type":["null","long"],"default":null,"field-id":1000"#),
            "partition が long ではない: {avro_schema}"
        );
        assert!(
            !avro_schema.contains(r#""name":"_ake_partition_1000","type":"int""#),
            "時間 transform の partition が残っている: {avro_schema}"
        );
        // manifest の partition spec も、ソースの field ID と identity transform になる
        let partition_spec = String::from_utf8(
            container
                .metadata
                .get("partition-spec")
                .expect("partition-spec がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert_eq!(
            partition_spec,
            r#"[{"source-id":2,"field-id":1000,"name":"_ake_partition_1000","transform":"identity"}]"#
        );
    }

    /// identity transform の manifest list は、境界を 8 バイトで書く。
    #[test]
    fn manifest_list_writes_identity_bounds_as_eight_bytes() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(
            false,
            Some(PartitionBounds::long(-1, 9_007_199_254_740_993)),
        )];
        let files = read_manifest_files(&write_manifest_list(&input, &[0x33; 16]), true);
        assert_eq!(
            files[0].partition_bounds,
            Some((-1, 9_007_199_254_740_993)),
            "8 バイトの long の境界を読み戻せる"
        );
    }

    /// String の identity transform の manifest は、partition 値を string で書く。
    #[test]
    fn string_identity_manifest_writes_the_partition_value_as_string() {
        let mut file = data_file(FileStatus::Added);
        // Unicode を含む値も、そのまま UTF-8 の文字列として書く
        file.partition_values = alloc::vec![Some(PartitionValue::Str(String::from("あ/b")))];
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &PartitionLayout::string_identity(2),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            &[file],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");
        let entries = read_entries_of_kind(&bytes, PartitionValueKind::String, true);
        assert_eq!(
            entries[0].partition_string_value.as_deref(),
            Some("あ/b"),
            "string の partition 値を読み戻せる"
        );
        assert_eq!(entries[0].partition_value, None);

        let container = read_container(&bytes);
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        // Avro の partition フィールドは string であり、ソースのカラム名を持つ
        assert!(
            avro_schema.contains(
                r#""name":"_ake_partition_1000","type":["null","string"],"default":null,"field-id":1000"#
            ),
            "partition が string ではない: {avro_schema}"
        );
        // partition spec は Int64 の identity transform と同じ形になる
        let partition_spec = String::from_utf8(
            container
                .metadata
                .get("partition-spec")
                .expect("partition-spec がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert_eq!(
            partition_spec,
            r#"[{"source-id":2,"field-id":1000,"name":"_ake_partition_1000","transform":"identity"}]"#
        );
    }

    /// String の identity transform の manifest list は、境界を UTF-8 のバイト列で書く。
    #[test]
    fn manifest_list_writes_string_bounds_as_utf8_bytes() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(
            false,
            Some(PartitionBounds::string(
                String::from("あ"),
                String::from("😀"),
            )),
        )];
        let files = read_manifest_files_of_kind(
            &write_manifest_list(&input, &[0x33; 16]),
            PartitionValueKind::String,
        );
        assert_eq!(
            files[0].partition_string_bounds,
            Some((String::from("あ"), String::from("😀"))),
            "UTF-8 のバイト列の境界を読み戻せる"
        );
        // 数値の境界としては読まない
        assert_eq!(files[0].partition_bounds, None);
        assert!(!files[0].partition_contains_null);
    }

    /// String の境界の最小値と最大値は、UTF-8 のバイト列の順で決まる。
    #[test]
    fn string_partition_values_are_ordered_by_utf8_bytes() {
        let smaller = PartitionValue::Str(String::from("a"));
        let larger = PartitionValue::Str(String::from("あ"));
        assert_eq!(
            smaller.clone().minimum(larger.clone()),
            Some(PartitionValue::Str(String::from("a")))
        );
        assert_eq!(
            smaller.clone().maximum(larger.clone()),
            Some(PartitionValue::Str(String::from("あ")))
        );
        assert_eq!(smaller.kind(), PartitionValueKind::String);
        // 型の違う値とは範囲を作らない
        assert_eq!(smaller.minimum(PartitionValue::Long(1)), None);
        assert_eq!(larger.maximum(PartitionValue::Int(1)), None);
    }

    /// bucket transform の manifest は、partition 値を int で書く。
    #[test]
    fn bucket_manifest_writes_the_partition_value_as_int() {
        let mut file = data_file(FileStatus::Added);
        file.partition_values = alloc::vec![Some(PartitionValue::Int(3))];
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &PartitionLayout::bucket(2, 16),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            &[file],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");
        let entries = read_entries_of_kind(&bytes, PartitionValueKind::Int, true);
        assert_eq!(entries[0].partition_value, Some(3));

        let container = read_container(&bytes);
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert!(
            avro_schema.contains(
                r#""name":"_ake_partition_1000","type":["null","int"],"default":null,"field-id":1000"#
            ),
            "partition が int ではない: {avro_schema}"
        );
        let partition_spec = String::from_utf8(
            container
                .metadata
                .get("partition-spec")
                .expect("partition-spec がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert_eq!(
            partition_spec,
            r#"[{"source-id":2,"field-id":1000,"name":"_ake_partition_1000","transform":"bucket[16]"}]"#
        );
    }

    /// int の範囲を超えた partition 値は、丸めずにエラーにする。
    ///
    /// 削除したファイルの partition 値も同じ扱いである。丸めて書くと、別のパーティションの
    /// 値として読まれてしまう。
    #[test]
    fn manifest_rejects_an_out_of_range_int_partition_value() {
        // 削除したファイルでも、int で書く transform の値は同じ検査を受ける
        let mut file = data_file(FileStatus::Deleted);
        file.partition_values = alloc::vec![Some(PartitionValue::Int(i64::from(i32::MAX) + 1))];
        let error = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &partition_spec(),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            &[file],
            0,
            &SYNC,
        )
        .expect_err("int の範囲を超えた partition 値を書いてしまう");
        assert!(
            error.contains("exceeds the int range"),
            "エラーメッセージが違う: {error}"
        );
    }

    /// long で書く transform の partition 値が欠けている場合は、0 で埋めずにエラーにする。
    ///
    /// 0 で埋めて書くと、値を持たないファイルが別のパーティションの値として読まれてしまう。
    /// int で書く transform と同じ扱いにする。spec と値の型が合うことは書き込みの入口で
    /// 確かめているため、この防衛経路は partition 値の書き込みを直接呼んで確かめる。
    #[test]
    fn manifest_rejects_a_missing_long_partition_value() {
        let mut buffer = AvroBuffer::default();
        // long で書くフィールドに、long の値を持たない void の値を渡す
        let error = write_partition_value(
            &mut buffer,
            PartitionValueKind::Long,
            true,
            Some(&PartitionValue::Void),
        )
        .expect_err("long の partition 値が欠けているのに書いてしまう");
        assert!(
            error.contains("missing a long value"),
            "エラーメッセージが違う: {error}"
        );
    }

    /// string で書く transform の partition 値が欠けている場合は、空文字で埋めずにエラーにする。
    ///
    /// 空文字で埋めて書くと、値を持たないファイルが空文字のパーティションとして読まれて
    /// しまう。int や long で書く transform と同じ扱いにする。
    #[test]
    fn manifest_rejects_a_missing_string_partition_value() {
        let mut buffer = AvroBuffer::default();
        // string で書くフィールドに、string の値を持たない void の値を渡す
        let error = write_partition_value(
            &mut buffer,
            PartitionValueKind::String,
            true,
            Some(&PartitionValue::Void),
        )
        .expect_err("string の partition 値が欠けているのに書いてしまう");
        assert!(
            error.contains("missing a string value"),
            "エラーメッセージが違う: {error}"
        );
    }

    /// void transform の manifest は、partition 値を union [null, long] の null で書く。
    #[test]
    fn void_manifest_writes_a_null_partition_value() {
        let mut file = data_file(FileStatus::Added);
        file.partition_values = alloc::vec![Some(PartitionValue::Void)];
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &PartitionLayout::void(2),
                spec_id: 0,
                field_ids: &[1000],
            },
            "data",
            &[file],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");
        let entries = read_entries_of_kind(&bytes, PartitionValueKind::Void, true);
        assert_eq!(entries[0].partition_value, None);

        let container = read_container(&bytes);
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert!(
            avro_schema
                .contains(r#""name":"_ake_partition_1000","type":["null","long"],"default":null"#),
            "partition が union [null, long] ではない: {avro_schema}"
        );
    }

    /// void transform の manifest list は、contains_null だけを真にして境界を書かない。
    #[test]
    fn manifest_list_writes_null_partition_summary_for_void() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(
            false,
            Some(PartitionBounds::void()),
        )];
        let files = read_manifest_files_of_kind(
            &write_manifest_list(&input, &[0x33; 16]),
            PartitionValueKind::Void,
        );
        assert!(
            files[0].partition_contains_null,
            "contains_null が真ではない"
        );
        assert_eq!(
            files[0].partition_bounds, None,
            "void transform の境界は読まない"
        );
    }

    /// NULL のパーティションの manifest エントリーは、union の null を書く。
    #[test]
    fn identity_manifest_writes_a_null_partition_value() {
        let mut null_file = data_file(FileStatus::Added);
        null_file.partition_values = alloc::vec![None];
        let mut value_file = data_file(FileStatus::Added);
        value_file.partition_values = alloc::vec![Some(PartitionValue::Long(-1))];
        let bytes = identity_manifest_of(&[null_file, value_file]);
        let entries = read_entries_of_kind(&bytes, PartitionValueKind::Long, true);
        // NULL のパーティションは値を持たず、値のパーティションは値を持つ
        assert_eq!(entries[0].partition_value, None);
        assert_eq!(entries[1].partition_value, Some(-1));

        // partition フィールドは union [null, long] であり、null を既定値にする
        let container = read_container(&bytes);
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert!(
            avro_schema
                .contains(r#""name":"_ake_partition_1000","type":["null","long"],"default":null"#),
            "partition が union [null, long] ではない: {avro_schema}"
        );
    }

    /// NULL のパーティションがあっても、manifest list の境界は NULL でない値だけで求める。
    #[test]
    fn manifest_list_writes_contains_null_with_the_bounds_of_non_null_partitions() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(
            true,
            Some(PartitionBounds::long(-10, 9)),
        )];
        let files = read_manifest_files(&write_manifest_list(&input, &[0x33; 16]), true);
        assert!(
            files[0].partition_contains_null,
            "contains_null が真ではない"
        );
        assert_eq!(
            files[0].partition_bounds,
            Some((-10, 9)),
            "境界が NULL でない値だけになっていない"
        );
    }

    /// 複数フィールドの spec の manifest は、partition をフィールドの並び順のタプルで書く。
    #[test]
    fn manifest_writes_a_composite_partition_tuple() {
        // 時間 transform と Int64 の identity transform を組み合わせた spec
        let spec = PartitionLayout::new(alloc::vec![
            crate::iceberg::schema::PartitionField::time(PartitionTransform::Hour),
            crate::iceberg::schema::PartitionField::identity(2),
        ]);
        let mut file = data_file(FileStatus::Added);
        file.partition_values =
            alloc::vec![Some(PartitionValue::Int(1)), Some(PartitionValue::Long(-1)),];
        let bytes = write_manifest(
            EMPTY_SCHEMA,
            PartitionSpecHeader {
                spec: &spec,
                spec_id: 0,
                field_ids: &[1000, 1001],
            },
            "data",
            &[file],
            0,
            &SYNC,
        )
        .expect("manifest を組み立てられる");

        // partition-spec の fields は、2 つのフィールドを field-id 1000 から連番で並べる
        let container = read_container(&bytes);
        let partition_spec = String::from_utf8(
            container
                .metadata
                .get("partition-spec")
                .expect("partition-spec がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert_eq!(
            partition_spec,
            r#"[{"source-id":3,"field-id":1000,"name":"_ake_partition_1000","transform":"hour"},{"source-id":2,"field-id":1001,"name":"_ake_partition_1001","transform":"identity"}]"#
        );
        // Avro スキーマの partition は、2 つのフィールドを持つ record になる。時間 transform の
        // フィールドは int、Int64 の identity transform のフィールドは union [null, long] である
        let avro_schema = String::from_utf8(
            container
                .metadata
                .get("avro.schema")
                .expect("avro.schema がある")
                .clone(),
        )
        .expect("UTF-8 である");
        assert!(
            avro_schema.contains(r#""name":"_ake_partition_1000","type":"int","field-id":1000"#),
            "時間 transform のフィールドが int ではない: {avro_schema}"
        );
        assert!(
            avro_schema
                .contains(r#""name":"_ake_partition_1001","type":["null","long"],"default":null,"field-id":1001"#),
            "identity transform のフィールドが union [null, long] ではない: {avro_schema}"
        );
        // partition のタプルは、フィールドの並び順に値が並ぶ。時間 transform のフィールドは
        // そのまま int、Int64 の identity transform のフィールドは union の添字 1 の long である
        let mut cursor = Cursor::new(&container.block);
        assert_eq!(cursor.int(), 1, "status が違う");
        cursor.union_long();
        // 追加したファイルの data sequence number は manifest から継承するため null である
        if cursor.long() == 1 {
            cursor.long();
        }
        if cursor.long() == 1 {
            cursor.long();
        }
        cursor.int();
        cursor.string();
        cursor.string();
        assert_eq!(cursor.int(), 1, "時間 transform の値が違う");
        assert_eq!(
            cursor.long(),
            1,
            "identity transform の値が union の long ではない"
        );
        assert_eq!(cursor.long(), -1, "identity transform の値が違う");
    }

    /// 複数フィールドの spec の manifest list は、フィールドごとに要約を並べる。
    #[test]
    fn manifest_list_writes_a_summary_per_field() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![
            // 時間 transform のフィールド。NULL を含まず、境界は int
            PartitionFieldSummary::new(false, Some(PartitionBounds::int(1, 3))),
            // bucket transform のフィールド。NULL を含み、境界は int
            PartitionFieldSummary::new(true, Some(PartitionBounds::int(-1, 2))),
        ];
        let files = read_manifest_files_of_kind(
            &write_manifest_list(&input, &[0x33; 16]),
            PartitionValueKind::Int,
        );
        assert_eq!(
            files[0].summaries,
            vec![(false, Some((1, 3)), None), (true, Some((-1, 2)), None),],
            "フィールドごとの要約が並んでいない"
        );
    }

    /// NULL のパーティションしか無い manifest list は、contains_null だけを真にして境界を書かない。
    #[test]
    fn manifest_list_writes_contains_null_without_bounds() {
        let mut input = manifest_list();
        input.manifests[0].partition_summaries = vec![PartitionFieldSummary::new(true, None)];
        let files = read_manifest_files(&write_manifest_list(&input, &[0x33; 16]), true);
        assert!(
            files[0].partition_contains_null,
            "contains_null が真ではない"
        );
        assert_eq!(
            files[0].partition_bounds, None,
            "NULL のパーティションしか無いのに境界を書いた"
        );
    }
}

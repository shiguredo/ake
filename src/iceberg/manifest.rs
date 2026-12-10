//! Iceberg v3 の manifest と manifest list を、Avro の OCF として組み立てる。
//!
//! 根拠: Apache Iceberg Table Spec の "Manifests" 節と "Manifest Lists" 節、および
//! Apache Avro Specification 1.12.0。スキーマは Iceberg v3 の manifest で使うフィールドのうち、
//! Ake が必要とするものを並べる。仕様はバージョン付きだが、将来変更される可能性はある。
//!
//! パーティションは `_ake_partition_start_ms` の identity transform で表す。データファイル
//! 1 つにつき 1 つのパーティション値を持つ。
//!
//! この実装では、次の制限を置いている。
//!
//! - 1 つの manifest に、そのスナップショットのすべてのデータファイルを入れる
//! - manifest list のレコードは 1 つであり、manifest も 1 つだけである

use alloc::collections::BTreeMap;
use alloc::string::ToString;
use alloc::vec::Vec;

use crate::avro::{AvroBuffer, ObjectContainerFile, write_object_container_file};

/// manifest list の Avro スキーマ。
///
/// Iceberg v3 の manifest_file のフィールドを、field ID 付きで並べている。
const MANIFEST_LIST_SCHEMA: &str = concat!(
    r#"{"type":"record","name":"manifest_file","fields":["#,
    r#"{"name":"manifest_path","type":"string","field-id":500},"#,
    r#"{"name":"manifest_length","type":"long","field-id":501},"#,
    r#"{"name":"partition_spec_id","type":"int","field-id":502},"#,
    r#"{"name":"content","type":"int","field-id":517},"#,
    r#"{"name":"sequence_number","type":"long","field-id":515},"#,
    r#"{"name":"min_sequence_number","type":"long","field-id":516},"#,
    r#"{"name":"added_snapshot_id","type":"long","field-id":503},"#,
    r#"{"name":"added_data_files_count","type":"int","field-id":504},"#,
    r#"{"name":"existing_data_files_count","type":"int","field-id":505},"#,
    r#"{"name":"deleted_data_files_count","type":"int","field-id":506},"#,
    r#"{"name":"added_rows_count","type":"long","field-id":512},"#,
    r#"{"name":"existing_rows_count","type":"long","field-id":513},"#,
    r#"{"name":"deleted_rows_count","type":"long","field-id":514},"#,
    r#"{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":["#,
    r#"{"name":"contains_null","type":"boolean","field-id":509},"#,
    r#"{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},"#,
    r#"{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},"#,
    r#"{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}"#,
    r#"]},"element-id":508}],"default":null,"field-id":507},"#,
    r#"{"name":"first_row_id","type":["null","long"],"default":null,"field-id":520}"#,
    r#"]}"#,
);

/// manifest の Avro スキーマ。
///
/// Iceberg v3 の manifest_entry のフィールドを、field ID 付きで並べている。
/// パーティションは `_ake_partition_start_ms` の identity partition を表す。
const MANIFEST_ENTRY_SCHEMA: &str = concat!(
    r#"{"type":"record","name":"manifest_entry","fields":["#,
    r#"{"name":"status","type":"int","field-id":0},"#,
    r#"{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},"#,
    r#"{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},"#,
    r#"{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},"#,
    r#"{"name":"data_file","type":{"type":"record","name":"r2","fields":["#,
    r#"{"name":"content","type":"int","field-id":134},"#,
    r#"{"name":"file_path","type":"string","field-id":100},"#,
    r#"{"name":"file_format","type":"string","field-id":101},"#,
    r#"{"name":"partition","type":{"type":"record","name":"r102","fields":["#,
    r#"{"name":"_ake_partition_start_ms","type":"long","field-id":1000}"#,
    r#"]},"field-id":102},"#,
    r#"{"name":"record_count","type":"long","field-id":103},"#,
    r#"{"name":"file_size_in_bytes","type":"long","field-id":104},"#,
    r#"{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":["#,
    r#"{"name":"key","type":"int","field-id":117},"#,
    r#"{"name":"value","type":"long","field-id":118}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":108},"#,
    r#"{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":["#,
    r#"{"name":"key","type":"int","field-id":119},"#,
    r#"{"name":"value","type":"long","field-id":120}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":109},"#,
    r#"{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":["#,
    r#"{"name":"key","type":"int","field-id":121},"#,
    r#"{"name":"value","type":"long","field-id":122}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":110},"#,
    r#"{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":["#,
    r#"{"name":"key","type":"int","field-id":138},"#,
    r#"{"name":"value","type":"long","field-id":139}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":137},"#,
    r#"{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":["#,
    r#"{"name":"key","type":"int","field-id":126},"#,
    r#"{"name":"value","type":"bytes","field-id":127}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":125},"#,
    r#"{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":["#,
    r#"{"name":"key","type":"int","field-id":129},"#,
    r#"{"name":"value","type":"bytes","field-id":130}"#,
    r#"]},"logicalType":"map"}],"default":null,"field-id":128},"#,
    r#"{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},"#,
    r#"{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},"#,
    r#"{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},"#,
    r#"{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140},"#,
    r#"{"name":"first_row_id","type":["null","long"],"default":null,"field-id":142}"#,
    r#"]},"field-id":2}"#,
    r#"]}"#,
);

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
    /// データファイルの場所。Iceberg の location と同じく URI で書く。
    pub(crate) path: &'a str,
    /// ファイルのバイト数。
    pub(crate) size_in_bytes: i64,
    /// ファイルの行数。
    pub(crate) record_count: i64,
    /// パーティションの開始時刻 (エポックミリ秒)。
    pub(crate) partition_start_ms: i64,
    /// カラムの統計情報。求められない場合は `None`。
    pub(crate) statistics: Option<&'a ColumnStatistics>,
}

/// manifest list に書く manifest 1 つ分の情報。
#[derive(Debug)]
pub(crate) struct ManifestList<'a> {
    /// スナップショットの ID。
    pub(crate) snapshot_id: i64,
    /// スナップショットの sequence number。
    pub(crate) sequence_number: i64,
    /// manifest の場所。
    pub(crate) manifest_path: &'a str,
    /// manifest のバイト数。
    pub(crate) manifest_length: i64,
    /// manifest に含まれる、追加されたデータファイルの数。
    pub(crate) added_data_files: i32,
    /// manifest に含まれる、以前からあるデータファイルの数。
    pub(crate) existing_data_files: i32,
    /// manifest に含まれる、削除されたデータファイルの数。
    pub(crate) deleted_data_files: i32,
    /// 追加されたデータファイルの行数の合計。
    pub(crate) added_rows: i64,
    /// 以前からあるデータファイルの行数の合計。
    pub(crate) existing_rows: i64,
    /// 削除されたデータファイルの行数の合計。
    pub(crate) deleted_rows: i64,
    /// manifest に含まれるデータファイルの sequence number の最小値。
    pub(crate) min_sequence_number: i64,
    /// manifest の先頭の row ID。割り当てない場合は `None`。
    pub(crate) first_row_id: Option<i64>,
    /// 含まれるデータファイルのパーティション開始時刻の最小値と最大値。
    ///
    /// manifest list の partition 要約に書き、読み手が走査する manifest を絞り込めるようにする。
    pub(crate) partition_bounds: Option<(i64, i64)>,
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
fn write_manifest_entry(file: &ManifestDataFile<'_>) -> Vec<u8> {
    let mut buffer = AvroBuffer::default();

    // status: 1 は追加されたファイル、0 は以前からあるファイル、2 は削除されたファイルを表す
    buffer.write_int(file.status.code());
    // snapshot_id: union [null, long] の long
    buffer.write_long(1);
    buffer.write_long(file.snapshot_id);
    // sequence_number: union [null, long] の long
    buffer.write_long(1);
    buffer.write_long(file.data_sequence_number);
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

    // data_file
    // content の 0 はデータファイルである
    buffer.write_int(0);
    buffer.write_string(file.path);
    buffer.write_string("PARQUET");
    // partition: identity partition の値を 1 つ書く
    buffer.write_long(file.partition_start_ms);
    buffer.write_long(file.record_count);
    buffer.write_long(file.size_in_bytes);
    // 108: column_sizes、109: value_counts、110: null_value_counts、137: nan_value_counts、
    // 125: lower_bounds、128: upper_bounds
    write_statistics_maps(&mut buffer, file.statistics);
    // 131: key_metadata、132: split_offsets、135: equality_ids、140: sort_order_id
    buffer.write_null();
    buffer.write_null();
    buffer.write_null();
    buffer.write_null();
    // 142: first_row_id。追加されたファイルは manifest の first_row_id から継承し、
    // 以前からあるファイルと削除されたファイルは割り当て済みの値を明示する
    let first_row_id = file
        .first_row_id
        .filter(|_| file.status != FileStatus::Added);
    match first_row_id {
        Some(first_row_id) => {
            buffer.write_long(1);
            buffer.write_long(first_row_id);
        }
        None => buffer.write_null(),
    }

    buffer.into_vec()
}

/// manifest を組み立てる。
///
/// `partition_fields` は partition spec の `fields` 配列だけを JSON にしたものである。
/// 根拠: Apache Iceberg Table Spec の "Manifests" 節。manifest のヘッダーの
/// `partition-spec` には spec ID を持たない fields 配列を書き、`partition-spec-id` に
/// 別途 spec の ID を書く。
pub(crate) fn write_manifest(
    schema: &str,
    partition_fields: &str,
    files: &[ManifestDataFile<'_>],
    sync: &[u8; 16],
) -> Vec<u8> {
    let records: Vec<Vec<u8>> = files.iter().map(write_manifest_entry).collect();
    write_object_container_file(&ObjectContainerFile {
        schema: MANIFEST_ENTRY_SCHEMA,
        metadata: &[
            ("schema", schema),
            // この manifest を書いたスキーマの ID。Ake はスキーマを進化させない
            ("schema-id", "0"),
            ("partition-spec", partition_fields),
            ("partition-spec-id", "0"),
            // Ake は Iceberg v3 のテーブルだけを書く
            ("format-version", "3"),
            ("content", "data"),
        ],
        records: &records,
        sync,
    })
}

/// manifest list を組み立てる。
pub(crate) fn write_manifest_list(input: &ManifestList<'_>, sync: &[u8; 16]) -> Vec<u8> {
    let mut buffer = AvroBuffer::default();

    buffer.write_string(input.manifest_path);
    buffer.write_long(input.manifest_length);
    // partition_spec_id と content (0 はデータ)
    buffer.write_int(0);
    buffer.write_int(0);
    // manifest を作ったスナップショットの sequence number と、含まれるデータの最小値
    buffer.write_long(input.sequence_number);
    buffer.write_long(input.min_sequence_number);
    // 追加したスナップショットの ID
    buffer.write_long(input.snapshot_id);
    // 追加・以前からある・削除したデータファイルの数
    buffer.write_int(input.added_data_files);
    buffer.write_int(input.existing_data_files);
    buffer.write_int(input.deleted_data_files);
    // 追加・以前からある・削除した行数
    buffer.write_long(input.added_rows);
    buffer.write_long(input.existing_rows);
    buffer.write_long(input.deleted_rows);
    // 507: partitions。identity partition が 1 つだけなので、その範囲を要約する
    match input.partition_bounds {
        Some((minimum, maximum)) => {
            // union の非 null (array) を選び、要素を 1 つ書く
            buffer.write_long(1);
            buffer.write_array_start(1);
            // contains_null: パーティションの値は常にある
            buffer.write_boolean(false);
            // contains_nan: long のパーティションに NaN はない
            buffer.write_null();
            // lower_bound / upper_bound は、long を little-endian 8 バイトで表す
            buffer.write_long(1);
            buffer.write_long(8);
            buffer.write_bytes(&minimum.to_le_bytes());
            buffer.write_long(1);
            buffer.write_long(8);
            buffer.write_bytes(&maximum.to_le_bytes());
            buffer.write_array_end();
        }
        None => buffer.write_null(),
    }
    // 520: first_row_id
    if let Some(first_row_id) = input.first_row_id {
        buffer.write_long(1);
        buffer.write_long(first_row_id);
    } else {
        buffer.write_null();
    }

    // ヘッダーのメタデータの値は bytes であり、数値を 10 進数の文字列にする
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
        records: &[buffer.into_vec()],
        sync,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        ColumnStatistics, FileStatus, MANIFEST_ENTRY_SCHEMA, MANIFEST_LIST_SCHEMA,
        ManifestDataFile, ManifestList, write_manifest, write_manifest_list,
    };
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    /// テストで使う manifest のスキーマ (Iceberg のテーブルスキーマ)。
    const EMPTY_SCHEMA: &str = r#"{"type":"struct","schema-id":0,"fields":[]}"#;

    /// テストで使う partition spec の fields 配列。
    const PARTITION_FIELDS: &str = r#"[{"source-id":1,"field-id":1000,"name":"_ake_partition_start_ms","transform":"identity"}]"#;

    /// テストで使う同期マーカー。
    const SYNC: [u8; 16] = [0x11; 16];

    /// manifest list 用の別の同期マーカー (manifest と取り違えていないことの確認に使う)。
    const SYNC_LIST: [u8; 16] = [0x22; 16];

    /// テストで使うデータファイルの場所。
    const FILE_PATH: &str =
        "opfs://ake/tables/events/partition_ms=3600000/partition_start_ms=0/000001.parquet";

    /// テストで使うデータファイル 1 つ分の情報を作る。
    fn data_file(status: FileStatus) -> ManifestDataFile<'static> {
        ManifestDataFile {
            status,
            snapshot_id: 7,
            data_sequence_number: 2,
            first_row_id: None,
            path: FILE_PATH,
            size_in_bytes: 1024,
            record_count: 3,
            partition_start_ms: 0,
            statistics: None,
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
        write_manifest(EMPTY_SCHEMA, PARTITION_FIELDS, files, &SYNC)
    }

    /// manifest のエントリー 1 つを読む。
    struct Entry {
        status: i32,
        snapshot_id: i64,
        data_sequence_number: i64,
        file_sequence_number: Option<i64>,
        content: i32,
        path: String,
        file_format: String,
        partition_start_ms: i64,
        record_count: i64,
        size_in_bytes: i64,
        column_sizes: BTreeMap<i32, i64>,
        value_counts: BTreeMap<i32, i64>,
        null_value_counts: BTreeMap<i32, i64>,
        lower_bounds: BTreeMap<i32, Vec<u8>>,
        upper_bounds: BTreeMap<i32, Vec<u8>>,
        first_row_id: Option<i64>,
    }

    /// manifest のエントリーを 1 つ読み、カーソルを次へ進める。
    fn read_entry(cursor: &mut Cursor<'_>) -> Entry {
        let status = cursor.int();
        let snapshot_id = cursor.union_long();
        let data_sequence_number = cursor.union_long();
        let file_sequence_number = if cursor.long() == 0 {
            None
        } else {
            Some(cursor.long())
        };
        let content = cursor.int();
        let path = cursor.string();
        let file_format = cursor.string();
        let partition_start_ms = cursor.long();
        let record_count = cursor.long();
        let size_in_bytes = cursor.long();
        let column_sizes = cursor.long_map();
        let value_counts = cursor.long_map();
        let null_value_counts = cursor.long_map();
        // 137: nan_value_counts は書かない
        cursor.null();
        let lower_bounds = cursor.bytes_map();
        let upper_bounds = cursor.bytes_map();
        // 131: key_metadata、132: split_offsets、135: equality_ids、140: sort_order_id
        cursor.null();
        cursor.null();
        cursor.null();
        cursor.null();
        let first_row_id = if cursor.long() == 0 {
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
            partition_start_ms,
            record_count,
            size_in_bytes,
            column_sizes,
            value_counts,
            null_value_counts,
            lower_bounds,
            upper_bounds,
            first_row_id,
        }
    }

    /// manifest のバイト列から、エントリーをすべて読む。
    fn read_entries(bytes: &[u8]) -> Vec<Entry> {
        let container = read_container(bytes);
        let mut cursor = Cursor::new(&container.block);
        let mut entries = Vec::new();
        for _ in 0..container.record_count {
            entries.push(read_entry(&mut cursor));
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
    }

    /// manifest list のバイト列から、レコードをすべて読む。
    fn read_manifest_files(bytes: &[u8]) -> Vec<ManifestFile> {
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
            // 507: partitions。null か、要素 1 つの配列である
            let mut partition_bounds = None;
            let partitions = cursor.long();
            if partitions == 1 {
                let count = cursor.long();
                assert_eq!(count, 1, "partition 要約の要素数が違う");
                let contains_null = cursor.raw(1)[0];
                assert_eq!(contains_null, 0, "contains_null は false である");
                cursor.null(); // contains_nan
                let mut bounds = [0_i64; 2];
                for bound in &mut bounds {
                    assert_eq!(cursor.long(), 1, "bound は非 null である");
                    let length = usize::try_from(cursor.long()).expect("長さが負でない");
                    assert_eq!(length, 8, "long の bound は 8 バイトである");
                    let bytes: [u8; 8] = cursor.raw(length).try_into().expect("8 バイトである");
                    *bound = i64::from_le_bytes(bytes);
                }
                partition_bounds = Some((bounds[0], bounds[1]));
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
            manifest_path: "opfs://ake/tables/events/metadata/00000-m0-42.avro",
            manifest_length: 128,
            added_data_files: 0,
            existing_data_files: 1,
            deleted_data_files: 2,
            added_rows: 0,
            existing_rows: 3,
            deleted_rows: 7,
            min_sequence_number: 2,
            first_row_id: None,
            partition_bounds: None,
        }
    }

    #[test]
    fn manifest_writes_added_existing_and_deleted_status_codes() {
        // 根拠: Apache Iceberg Table Spec の "Manifests" 節。0 が EXISTING、1 が ADDED、
        // 2 が DELETED である
        let entries = read_entries(&manifest_of(&[
            data_file(FileStatus::Added),
            data_file(FileStatus::Existing),
            data_file(FileStatus::Deleted),
        ]));
        assert_eq!(
            entries.iter().map(|entry| entry.status).collect::<Vec<_>>(),
            vec![1, 0, 2],
            "status は ADDED=1、EXISTING=0、DELETED=2 である"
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
        assert_eq!(text("partition-spec"), PARTITION_FIELDS);
        assert_eq!(text("avro.codec"), "null");
        assert_eq!(text("avro.schema"), MANIFEST_ENTRY_SCHEMA);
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
        let entries = read_entries(&manifest_of(&[
            data_file(FileStatus::Added),
            existing,
            deleted,
        ]));

        // 追加されたファイルの row ID は manifest の first_row_id から継承する
        assert_eq!(entries[0].first_row_id, None);
        // 以前からあるファイルと削除されたファイルは、割り当て済みの値を明示する
        assert_eq!(entries[1].first_row_id, Some(11));
        assert_eq!(entries[2].first_row_id, Some(11));
        // 削除されたファイルの snapshot_id は、削除したスナップショットの ID である
        assert_eq!(entries[2].snapshot_id, 42);
        // データの sequence number は、ファイルを追加したときの値のままである
        assert_eq!(entries[2].data_sequence_number, 2);
    }

    #[test]
    fn first_row_id_is_null_when_the_allocation_is_unknown() {
        // 行 ID を持たない古い記録のファイルは、manifest の first_row_id からの継承に任せる
        let entries = read_entries(&manifest_of(&[data_file(FileStatus::Existing)]));
        assert_eq!(entries[0].first_row_id, None);
    }

    #[test]
    fn file_sequence_number_is_null_for_added_and_equal_to_data_for_others() {
        // 根拠: Apache Iceberg Table Spec の "Sequence Number Inheritance" 節。追加された
        // ファイルは manifest の sequence number から継承し、それ以外は元の値のままにする
        let mut existing = data_file(FileStatus::Existing);
        existing.first_row_id = Some(11);
        let mut deleted = data_file(FileStatus::Deleted);
        deleted.first_row_id = Some(11);
        deleted.snapshot_id = 42;
        let entries = read_entries(&manifest_of(&[
            data_file(FileStatus::Added),
            existing,
            deleted,
        ]));
        assert_eq!(entries[0].file_sequence_number, None);
        assert_eq!(entries[1].file_sequence_number, Some(2));
        assert_eq!(entries[2].file_sequence_number, Some(2));
        // Ake はファイルを追加した時点の version を data と file の両方に使う
        assert_eq!(entries[1].data_sequence_number, 2);
        assert_eq!(entries[2].data_sequence_number, 2);
    }

    #[test]
    fn data_file_fields_are_written_in_the_spec_order() {
        // data_file の content と形式とパーティションの値も、仕様どおりに書く
        let mut file = data_file(FileStatus::Deleted);
        file.record_count = 9;
        file.size_in_bytes = 2048;
        file.partition_start_ms = 3_600_000;
        let entries = read_entries(&manifest_of(&[file]));
        assert_eq!(entries[0].content, 0, "content の 0 はデータファイルである");
        assert_eq!(entries[0].path, FILE_PATH);
        assert_eq!(entries[0].file_format, "PARQUET");
        assert_eq!(entries[0].partition_start_ms, 3_600_000);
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
        let entries = read_entries(&manifest_of(&[file]));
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
        let entries = read_entries(&manifest_of(&[file]));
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
        assert!(read_entries(&bytes).is_empty());
        // 末尾の同期マーカーはブロックのあとに必ず付く
        assert_eq!(
            &bytes[bytes.len() - 16..],
            &SYNC,
            "末尾の同期マーカーが違う"
        );
    }

    #[test]
    fn manifest_list_writes_deleted_counts_and_null_first_row_id() {
        let files = read_manifest_files(&write_manifest_list(&manifest_list(), &SYNC_LIST));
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
        input.added_data_files = 2;
        input.existing_data_files = 0;
        input.deleted_data_files = 0;
        input.added_rows = 3;
        input.existing_rows = 0;
        input.deleted_rows = 0;
        input.min_sequence_number = 5;
        input.first_row_id = Some(100);
        let files = read_manifest_files(&write_manifest_list(&input, &SYNC_LIST));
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
        input.partition_bounds = Some((1_000, 9_000));
        let files = read_manifest_files(&write_manifest_list(&input, &[0x33; 16]));
        assert_eq!(files[0].partition_bounds, Some((1_000, 9_000)));
    }
}

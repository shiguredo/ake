// Iceberg の manifest と manifest list を、Avro の OCF として組み立てる。
//
// 根拠: Apache Iceberg Table Spec の "Manifests" 節と "Manifest Lists" 節、および
// Apache Avro Specification 1.12.0。スキーマは Iceberg v3 の manifest で使うフィールドのうち、ake が必要とするものを並べる。
// 仕様はバージョン付きだが、将来変更される可能性はある。
//
// パーティションは `_ake_partition_start_ms` の identity transform で表す。データファイル
// 1 つにつき 1 つのパーティション値を持つ。
//
// この実装では、次の制限を置く。
//
// - カラムの統計 (column_sizes, value_counts, lower_bounds など) は書かない
// - 1 つの manifest に、そのスナップショットのすべてのデータファイルを入れる

import { AvroBuffer, writeObjectContainerFile } from "./avro.ts";

/**
 * manifest list の Avro スキーマ
 *
 * Iceberg v3 の manifest_file のフィールドを、field ID 付きで並べている。
 */
const MANIFEST_LIST_SCHEMA = `{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_data_files_count","type":"int","field-id":504},{"name":"existing_data_files_count","type":"int","field-id":505},{"name":"deleted_data_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}`;

/**
 * manifest の Avro スキーマ
 *
 * Iceberg v3 の manifest_entry のフィールドを、field ID 付きで並べている。
 * パーティションは `_ake_partition_start_ms` の identity partition を表す。
 */
const MANIFEST_ENTRY_SCHEMA = `{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"_ake_partition_start_ms","type":"long","field-id":1000}]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]},"field-id":2}]}`;

/**
 * manifest の data_file の中で、値を持たないフィールドの数
 *
 * column_sizes、value_counts、null_value_counts、nan_value_counts、lower_bounds、
 * upper_bounds、key_metadata、split_offsets、equality_ids、sort_order_id の 10 個である。
 * すべて union の null として書く。
 */
const MANIFEST_OPTIONAL_FIELD_COUNT = 10;

/** manifest に書くデータファイル 1 つ分の情報 */
export interface ManifestDataFile {
  /** データファイルの場所。Iceberg の location と同じく URI で書く */
  readonly path: string;
  /** ファイルのバイト数 */
  readonly sizeInBytes: bigint;
  /** ファイルの行数 */
  readonly recordCount: bigint;
  /** パーティションの開始時刻 (エポックミリ秒) */
  readonly partitionStartMs: bigint;
}

/** manifest を書くときに渡す内容 */
export interface ManifestInput {
  /** Iceberg のテーブルスキーマを JSON にしたもの */
  readonly schema: string;
  /** 未パーティションを表す partition spec の JSON */
  readonly partitionSpec: string;
  /** スナップショットの ID */
  readonly snapshotId: number;
  /** スナップショットの sequence number */
  readonly sequenceNumber: number;
  /** manifest に入れるデータファイル */
  readonly files: readonly ManifestDataFile[];
  /** Iceberg の format version。3 のみ対応する */
  readonly formatVersion?: 3;
}

/** manifest list を書くときに渡す内容 */
export interface ManifestListInput {
  /** スナップショットの ID */
  readonly snapshotId: number;
  /** スナップショットの sequence number */
  readonly sequenceNumber: number;
  /** manifest の場所 */
  readonly manifestPath: string;
  /** manifest のバイト数 */
  readonly manifestLength: number;
  /** manifest に含まれるデータファイルの数 */
  readonly fileCount: number;
  /** manifest に含まれる行数の合計 */
  readonly rowCount: bigint;
  /** Iceberg の format version。3 のみ対応する */
  readonly formatVersion?: 3;
}

/** manifest のエントリ 1 つを書く */
function writeManifestEntry(
  snapshotId: number,
  sequenceNumber: number,
  file: ManifestDataFile,
): Uint8Array {
  const buffer = new AvroBuffer();

  // status: 0 は、このスナップショットで追加されたファイルを表す
  buffer.writeInt(0);
  // snapshot_id: union [null, long] の long
  buffer.writeLong(1n);
  buffer.writeLong(BigInt(snapshotId));
  // sequence_number: union [null, long] の long
  buffer.writeLong(1n);
  buffer.writeLong(BigInt(sequenceNumber));

  // data_file
  buffer.writeInt(0);
  buffer.writeString(file.path);
  buffer.writeString("PARQUET");
  // partition: identity partition の値を 1 つ書く
  buffer.writeLong(file.partitionStartMs);
  buffer.writeLong(file.recordCount);
  buffer.writeLong(file.sizeInBytes);
  for (let index = 0; index < MANIFEST_OPTIONAL_FIELD_COUNT; index += 1) {
    buffer.writeNull();
  }

  return buffer.toUint8Array();
}

/** manifest を組み立てる */
export function writeManifest(input: ManifestInput): Uint8Array {
  const records = input.files.map((file) =>
    writeManifestEntry(input.snapshotId, input.sequenceNumber, file),
  );
  return writeObjectContainerFile({
    schema: MANIFEST_ENTRY_SCHEMA,
    metadata: new Map([
      ["schema", input.schema],
      ["partition-spec", input.partitionSpec],
      ["partition-spec-id", "0"],
      ["format-version", String(input.formatVersion ?? 3)],
      ["content", "data"],
    ]),
    records,
  });
}

/** manifest list を組み立てる */
export function writeManifestList(input: ManifestListInput): Uint8Array {
  const buffer = new AvroBuffer();

  buffer.writeString(input.manifestPath);
  buffer.writeLong(BigInt(input.manifestLength));
  buffer.writeInt(0);
  buffer.writeInt(0);
  buffer.writeLong(BigInt(input.sequenceNumber));
  buffer.writeLong(BigInt(input.sequenceNumber));
  buffer.writeLong(BigInt(input.snapshotId));
  buffer.writeInt(input.fileCount);
  buffer.writeInt(0);
  buffer.writeInt(0);
  buffer.writeLong(input.rowCount);
  buffer.writeLong(0n);
  buffer.writeLong(0n);
  // partitions: 未パーティションなので null を書く
  buffer.writeNull();

  return writeObjectContainerFile({
    schema: MANIFEST_LIST_SCHEMA,
    metadata: new Map([
      ["snapshot-id", String(input.snapshotId)],
      ["format-version", String(input.formatVersion ?? 3)],
      ["sequence-number", String(input.sequenceNumber)],
    ]),
    records: [buffer.toUint8Array()],
  });
}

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
// - 1 つの manifest に、そのスナップショットのすべてのデータファイルを入れる

import { AvroBuffer, writeObjectContainerFile } from "./avro.ts";

/**
 * manifest list の Avro スキーマ
 *
 * Iceberg v3 の manifest_file のフィールドを、field ID 付きで並べている。
 */
const MANIFEST_LIST_SCHEMA = `{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_data_files_count","type":"int","field-id":504},{"name":"existing_data_files_count","type":"int","field-id":505},{"name":"deleted_data_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507},{"name":"first_row_id","type":["null","long"],"default":null,"field-id":520}]}`;

/**
 * manifest の Avro スキーマ
 *
 * Iceberg v3 の manifest_entry のフィールドを、field ID 付きで並べている。
 * パーティションは `_ake_partition_start_ms` の identity partition を表す。
 */
const MANIFEST_ENTRY_SCHEMA = `{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"_ake_partition_start_ms","type":"long","field-id":1000}]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140},{"name":"first_row_id","type":["null","long"],"default":null,"field-id":142}]},"field-id":2}]}`;

/** manifest に書くデータファイル 1 つ分の情報 */
export interface ManifestDataFile {
  /**
   * このスナップショットでの状態
   *
   * `added` はこのスナップショットで追加されたファイル、`existing` は以前からある
   * ファイルである。Iceberg の status は 1 が ADDED、0 が EXISTING である。
   */
  readonly status: "added" | "existing";
  /** ファイルが追加されたスナップショットの ID */
  readonly addedSnapshotId: number;
  /** ファイルが追加されたときの sequence number */
  readonly dataSequenceNumber: number;
  /** データファイルの場所。Iceberg の location と同じく URI で書く */
  readonly path: string;
  /** ファイルのバイト数 */
  readonly sizeInBytes: bigint;
  /** ファイルの行数 */
  readonly recordCount: bigint;
  /**
   * このファイルの先頭の行に割り当てる row ID
   *
   * 追加されたファイルは manifest の first_row_id から継承するため、manifest には null を
   * 書く。以前からあるファイルには、割り当て済みの値を明示する。
   */
  readonly firstRowId: bigint;
  /** パーティションの開始時刻 (エポックミリ秒) */
  readonly partitionStartMs: bigint;
  /** カラムの統計情報。求められない場合は `undefined` */
  readonly statistics: ManifestColumnStatistics | undefined;
}

/** データファイル 1 つ分の、カラムの統計情報。キーは Iceberg の field ID である */
export interface ManifestColumnStatistics {
  /** カラムごとの、圧縮後のバイト数 */
  readonly columnSizes: ReadonlyMap<number, bigint>;
  /** カラムごとの値の数 (NULL を含む) */
  readonly valueCounts: ReadonlyMap<number, bigint>;
  /** カラムごとの NULL の数 */
  readonly nullValueCounts: ReadonlyMap<number, bigint>;
  /** カラムごとの最小値。Parquet の PLAIN エンコードのバイト列 */
  readonly lowerBounds: ReadonlyMap<number, Uint8Array>;
  /** カラムごとの最大値 */
  readonly upperBounds: ReadonlyMap<number, Uint8Array>;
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
  /** manifest に含まれる、追加されたデータファイルの数 */
  readonly addedDataFiles: number;
  /** manifest に含まれる、以前からあるデータファイルの数 */
  readonly existingDataFiles: number;
  /** 追加されたデータファイルの行数の合計 */
  readonly addedRows: bigint;
  /** 以前からあるデータファイルの行数の合計 */
  readonly existingRows: bigint;
  /** manifest に含まれるデータファイルの sequence number の最小値 */
  readonly minSequenceNumber: number;
  /** 追加されたデータファイルの先頭の row ID */
  readonly firstRowId: bigint;
}

/**
 * union の map を書く。値は long である
 *
 * 空または未指定の場合は null を書く。統計情報を求められないカラムがある場合に、
 * そのカラムだけを省くのではなく、map 全体を null にするためである。
 */
function writeLongMap(buffer: AvroBuffer, entries: ReadonlyMap<number, bigint> | undefined): void {
  if (entries === undefined || entries.size === 0) {
    buffer.writeNull();
    return;
  }
  // union の非 null を選ぶ
  buffer.writeLong(1n);
  buffer.writeArrayStart(entries.size);
  for (const [key, value] of entries) {
    buffer.writeInt(key);
    buffer.writeLong(value);
  }
  buffer.writeArrayEnd();
}

/** union の map を書く。値は bytes である */
function writeBytesMap(
  buffer: AvroBuffer,
  entries: ReadonlyMap<number, Uint8Array> | undefined,
): void {
  if (entries === undefined || entries.size === 0) {
    buffer.writeNull();
    return;
  }
  // union の非 null を選ぶ
  buffer.writeLong(1n);
  buffer.writeArrayStart(entries.size);
  for (const [key, value] of entries) {
    buffer.writeInt(key);
    // Avro の bytes は、長さを書いてから本体を書く
    buffer.writeLong(BigInt(value.length));
    buffer.writeBytes(value);
  }
  buffer.writeArrayEnd();
}

/** manifest のエントリ 1 つを書く */
function writeManifestEntry(file: ManifestDataFile): Uint8Array {
  const buffer = new AvroBuffer();

  // status: 1 は追加されたファイル、0 は以前からあるファイルを表す
  buffer.writeInt(file.status === "added" ? 1 : 0);
  // snapshot_id: union [null, long] の long
  buffer.writeLong(1n);
  buffer.writeLong(BigInt(file.addedSnapshotId));
  // sequence_number: union [null, long] の long
  buffer.writeLong(1n);
  buffer.writeLong(BigInt(file.dataSequenceNumber));

  // data_file
  buffer.writeInt(0);
  buffer.writeString(file.path);
  buffer.writeString("PARQUET");
  // partition: identity partition の値を 1 つ書く
  buffer.writeLong(file.partitionStartMs);
  buffer.writeLong(file.recordCount);
  buffer.writeLong(file.sizeInBytes);
  // 108: column_sizes、109: value_counts、110: null_value_counts
  writeLongMap(buffer, file.statistics?.columnSizes);
  writeLongMap(buffer, file.statistics?.valueCounts);
  writeLongMap(buffer, file.statistics?.nullValueCounts);
  // 137: nan_value_counts (NaN は値の比較から外しているため書かない)
  buffer.writeNull();
  // 125: lower_bounds、128: upper_bounds
  writeBytesMap(buffer, file.statistics?.lowerBounds);
  writeBytesMap(buffer, file.statistics?.upperBounds);
  // 131: key_metadata、132: split_offsets、135: equality_ids、140: sort_order_id
  buffer.writeNull();
  buffer.writeNull();
  buffer.writeNull();
  buffer.writeNull();
  // 142: first_row_id。追加されたファイルは manifest の first_row_id から継承する
  if (file.status === "added") {
    buffer.writeNull();
  } else {
    buffer.writeLong(1n);
    buffer.writeLong(file.firstRowId);
  }

  return buffer.toUint8Array();
}

/** manifest を組み立てる */
export function writeManifest(input: ManifestInput): Uint8Array {
  const records = input.files.map((file) => writeManifestEntry(file));
  return writeObjectContainerFile({
    schema: MANIFEST_ENTRY_SCHEMA,
    metadata: new Map([
      ["schema", input.schema],
      // この manifest を書いたスキーマの ID。Ake はスキーマを進化させない
      ["schema-id", "0"],
      ["partition-spec", input.partitionSpec],
      ["partition-spec-id", "0"],
      // Ake は Iceberg v3 のテーブルだけを書く
      ["format-version", "3"],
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
  // partition_spec_id と content (0 はデータ)
  buffer.writeInt(0);
  buffer.writeInt(0);
  // manifest を作ったスナップショットの sequence number と、含まれるデータの最小値
  buffer.writeLong(BigInt(input.sequenceNumber));
  buffer.writeLong(BigInt(input.minSequenceNumber));
  // 追加したスナップショットの ID
  buffer.writeLong(BigInt(input.snapshotId));
  // 追加・以前からある・削除したデータファイルの数
  buffer.writeInt(input.addedDataFiles);
  buffer.writeInt(input.existingDataFiles);
  buffer.writeInt(0);
  // 追加・以前からある・削除した行数
  buffer.writeLong(input.addedRows);
  buffer.writeLong(input.existingRows);
  buffer.writeLong(0n);
  // partitions: 未パーティションなので null を書く
  buffer.writeNull();
  // 520: first_row_id
  buffer.writeLong(1n);
  buffer.writeLong(input.firstRowId);

  return writeObjectContainerFile({
    schema: MANIFEST_LIST_SCHEMA,
    metadata: new Map([
      ["snapshot-id", String(input.snapshotId)],
      // Ake は Iceberg v3 のテーブルだけを書く
      ["format-version", "3"],
      ["sequence-number", String(input.sequenceNumber)],
    ]),
    records: [buffer.toUint8Array()],
  });
}

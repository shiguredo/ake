// 確定済みのセグメントから、Iceberg のテーブルメタデータを組み立てる。
//
// このモジュールは実験用である。Iceberg の metadata を ake の書き込み経路から切り離し、
// 確定済みのセグメント一覧から後付けで作れることを確かめるために置いている。
//
// - データファイルは書き換えず、既存の Parquet をそのまま参照する
// - 1 つのスナップショットに、そのテーブルの確定済みセグメントをすべて入れる
// - 履歴は持たない。次に組み立てるときは、また一覧から作り直す
// - メタデータはバイト列として返す。OPFS に書くか、IndexedDB に入れるかは呼び出し側が決める
//
// パスの組み立ては src/partition_path.rs と同じ規則を、実験用にここへ写している。
// 本体では、エンジンが持つパスをそのまま渡せるようにするべきである。

import { numRows } from "../api/parquet.ts";
import type { JsonSchema } from "../json-types.ts";
import type { Schema } from "../schema.ts";
import type { SegmentInfo, Snapshot } from "../store.ts";
import { writeManifest, writeManifestList } from "./manifest.ts";
import type { ManifestDataFile } from "./manifest.ts";
import { buildTableMetadata } from "./metadata.ts";
import type { MetadataLogEntry, PartitionField, SnapshotHistoryEntry } from "./metadata.ts";
import { buildIcebergJsonSchema, buildIcebergSchema } from "./schema.ts";
import type { IcebergSchema } from "./schema.ts";

/** Iceberg の metadata を組み立てるときに渡す内容 */
export interface BuildIcebergOptions {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** テーブルのスキーマ */
  readonly schema: Schema;
  /** 組み立ての対象にするスナップショット */
  readonly snapshot: Snapshot;
  /** メタデータのバージョン。省略した場合は 1 にする */
  readonly version?: number;
  /** テーブルの UUID。省略した場合は作る */
  readonly tableUuid?: string;
  /** 保持している過去のスナップショットの履歴。古い順に並べる */
  readonly history?: readonly SnapshotHistoryEntry[];
  /** 過去の metadata.json の履歴。古い順に並べる */
  readonly metadataLog?: readonly MetadataLogEntry[];
}

/** JSON テーブルの Iceberg メタデータを組み立てるときに渡す内容 */
export interface BuildIcebergJsonOptions {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** JSON テーブルのスキーマ */
  readonly jsonSchema: JsonSchema;
  /** 組み立ての対象にするスナップショット */
  readonly snapshot: Snapshot;
  /** メタデータのバージョン。省略した場合は 1 にする */
  readonly version?: number;
  /** テーブルの UUID。省略した場合は作る */
  readonly tableUuid?: string;
  /** 保持している過去のスナップショットの履歴。古い順に並べる */
  readonly history?: readonly SnapshotHistoryEntry[];
  /** 過去の metadata.json の履歴。古い順に並べる */
  readonly metadataLog?: readonly MetadataLogEntry[];
}

/** パーティションを表すカラムの名前 */
const PARTITION_COLUMN_NAME = "_ake_partition_start_ms";

/** パーティション自体の field ID。partition spec の field ID と揃える */
const PARTITION_FIELD_ID = 1000;

/** Iceberg のデータファイル 1 つ分の情報 */
export interface IcebergDataFile {
  /** Iceberg のメタデータに書く場所。opfs:// で始まる */
  readonly path: string;
  /** ストアのディレクトリからの相対パス */
  readonly relativePath: string;
  /** ファイルのバイト数 */
  readonly sizeInBytes: bigint;
  /** ファイルの行数 */
  readonly recordCount: bigint;
  /** パーティションの開始時刻 (エポックミリ秒) */
  readonly partitionStartMs: number;
  /** DuckDB-Wasm に登録する File。OPFS から取得したスナップショットである */
  readonly file: File;
}

/** 組み立てた Iceberg テーブルの情報 */
export interface IcebergTableData {
  /** テーブルの場所。iceberg_scan() に渡す */
  readonly tablePath: string;
  /** メタデータのバージョン */
  readonly version: number;
  /** metadata.json の場所 */
  readonly metadataPath: string;
  /** manifest list の場所 */
  readonly manifestListPath: string;
  /** manifest の場所 */
  readonly manifestPath: string;
  /** metadata.json の内容 */
  readonly metadataBytes: Uint8Array;
  /** manifest list の内容 */
  readonly manifestListBytes: Uint8Array;
  /** manifest の内容 */
  readonly manifestBytes: Uint8Array;
  /** データファイルの一覧。連番の昇順に並ぶ */
  readonly dataFiles: readonly IcebergDataFile[];
}

/** OPFS に書き出した Iceberg テーブルの情報 */
export interface IcebergExport {
  /** テーブルの場所。iceberg_scan() に渡す */
  readonly tablePath: string;
  /** 書き出した metadata のバージョン */
  readonly version: number;
  /**
   * DuckDB-Wasm に登録するファイルの一覧
   *
   * Iceberg の metadata、manifest list、manifest、データファイルの順に並ぶ。
   * version-hint.text は含めない。バージョンを明示して読むため、登録する必要がない。
   */
  readonly files: readonly string[];
}

/** 連番を、ファイル名と同じ 6 桁ゼロ詰めの文字列にする */
function formatSequence(sequence: bigint): string {
  return sequence.toString().padStart(6, "0");
}

/**
 * セグメントの OPFS 上の相対パスを作る
 *
 * パスの規則は src/partition_path.rs の segment_path() と同じである。コンパクションで
 * まとめたセグメントは、まとめた範囲をファイル名に持つ。
 */
export function segmentRelativePathOf(segment: SegmentInfo): string {
  const first = formatSequence(segment.sequence);
  const last = formatSequence(segment.lastSequence);
  const name =
    segment.sequence === segment.lastSequence ? `${first}.parquet` : `${first}-${last}.parquet`;
  return `tables/${segment.table}/partition_ms=${segment.partitionMs}/partition_start_ms=${segment.partitionStartMs}/${name}`;
}

/** 0 でない安全な整数のスナップショット ID を作る */
function randomSnapshotId(): number {
  const values = crypto.getRandomValues(new Uint32Array(2));
  const high = (values[0] ?? 0) % 2 ** 21;
  const low = values[1] ?? 0;
  const id = high * 2 ** 32 + low;
  return id === 0 ? 1 : id;
}

/** Iceberg のスキーマとスナップショットからメタデータを組み立てる */
interface BuildFromSchemaOptions {
  readonly directory: string;
  readonly table: string;
  readonly snapshot: Snapshot;
  readonly version: number;
  readonly formatVersion: 3;
  readonly icebergSchema: IcebergSchema;
  readonly tableUuid: string;
  readonly history: readonly SnapshotHistoryEntry[];
  readonly metadataLog: readonly MetadataLogEntry[];
}

async function buildFromSchema(options: BuildFromSchemaOptions): Promise<IcebergTableData> {
  const segments = options.snapshot.segments
    .filter((segment) => segment.table === options.table)
    .toSorted((left, right) => {
      if (left.sequence < right.sequence) {
        return -1;
      }
      if (left.sequence > right.sequence) {
        return 1;
      }
      return 0;
    });

  const dataFiles: IcebergDataFile[] = [];
  for (const segment of segments) {
    const file = await options.snapshot.getFile(segment);
    // 起動時に復旧したセグメントは行数が分からない。Parquet の Footer から読む
    const recordCount = segment.rows ?? BigInt(await numRows(file));
    const relativePath = segmentRelativePathOf(segment);
    dataFiles.push({
      path: `opfs://${options.directory}/${relativePath}`,
      relativePath,
      sizeInBytes: segment.bytes,
      recordCount,
      partitionStartMs: segment.partitionStartMs,
      file,
    });
  }
  const manifestFiles: ManifestDataFile[] = dataFiles.map((file) => ({
    path: file.path,
    sizeInBytes: file.sizeInBytes,
    recordCount: file.recordCount,
    partitionStartMs: BigInt(file.partitionStartMs),
  }));
  const rowCount = dataFiles.reduce((total, file) => total + file.recordCount, 0n);

  const snapshotId = randomSnapshotId();
  const timestampMs = Date.now();
  const { tableUuid } = options;
  const tableLocation = `opfs://${options.directory}/tables/${options.table}`;
  const manifestFileName = `${tableUuid}-m0.avro`;
  const manifestListFileName = `snap-${snapshotId}-${options.version}-${tableUuid}.avro`;
  const metadataFileName = `v${options.version}.metadata.json`;
  const manifestPath = `${tableLocation}/metadata/${manifestFileName}`;
  const manifestListPath = `${tableLocation}/metadata/${manifestListFileName}`;

  const partitionColumnId = options.icebergSchema.fields.length + 1;
  const icebergSchema: IcebergSchema = {
    ...options.icebergSchema,
    fields: [
      ...options.icebergSchema.fields,
      {
        id: partitionColumnId,
        name: PARTITION_COLUMN_NAME,
        required: false,
        type: "long",
      },
    ],
  };
  const partitionField: PartitionField = {
    sourceId: partitionColumnId,
    fieldId: PARTITION_FIELD_ID,
    name: PARTITION_COLUMN_NAME,
  };
  const partitionSpec = {
    "spec-id": 0,
    fields: [
      {
        "source-id": partitionField.sourceId,
        "field-id": partitionField.fieldId,
        name: partitionField.name,
        transform: "identity",
      },
    ],
  };
  // Parquet の field ID と Iceberg の field ID を名前で対応付ける
  const nameMapping = JSON.stringify(
    icebergSchema.fields.map((field) => ({
      "field-id": field.id,
      names: [field.name],
    })),
  );

  const manifestBytes = writeManifest({
    schema: JSON.stringify(icebergSchema),
    partitionSpec: JSON.stringify(partitionSpec),
    snapshotId,
    sequenceNumber: options.version,
    files: manifestFiles,
    formatVersion: options.formatVersion,
  });
  const manifestListBytes = writeManifestList({
    snapshotId,
    sequenceNumber: options.version,
    manifestPath,
    manifestLength: manifestBytes.length,
    fileCount: manifestFiles.length,
    rowCount,
    formatVersion: options.formatVersion,
  });
  const metadataBytes = new TextEncoder().encode(
    JSON.stringify(
      buildTableMetadata({
        tableUuid,
        location: tableLocation,
        schema: icebergSchema,
        nameMapping,
        snapshotId,
        sequenceNumber: options.version,
        timestampMs,
        manifestListPath,
        files: manifestFiles,
        rowCount,
        partitionField,
        history: options.history,
        metadataLog: options.metadataLog,
        formatVersion: options.formatVersion,
      }),
      undefined,
      2,
    ),
  );

  return {
    tablePath: tableLocation,
    version: options.version,
    metadataPath: `${tableLocation}/metadata/${metadataFileName}`,
    manifestListPath,
    manifestPath,
    metadataBytes,
    manifestListBytes,
    manifestBytes,
    dataFiles,
  };
}

/** スカラーカラムのテーブルから Iceberg のメタデータを組み立てる */
export function buildIcebergTable(options: BuildIcebergOptions): Promise<IcebergTableData> {
  return buildFromSchema({
    directory: options.directory,
    table: options.table,
    snapshot: options.snapshot,
    version: options.version ?? 1,
    formatVersion: 3,
    icebergSchema: buildIcebergSchema(options.schema),
    tableUuid: options.tableUuid ?? crypto.randomUUID(),
    history: options.history ?? [],
    metadataLog: options.metadataLog ?? [],
  });
}

/** JSON テーブルから Iceberg v3 のメタデータを組み立てる */
export function buildIcebergJsonTable(options: BuildIcebergJsonOptions): Promise<IcebergTableData> {
  return buildFromSchema({
    directory: options.directory,
    table: options.table,
    snapshot: options.snapshot,
    version: options.version ?? 1,
    formatVersion: 3,
    icebergSchema: buildIcebergJsonSchema(options.jsonSchema),
    tableUuid: options.tableUuid ?? crypto.randomUUID(),
    history: options.history ?? [],
    metadataLog: options.metadataLog ?? [],
  });
}

/** OPFS にファイルを書く */
async function writeFile(
  storeDirectory: string,
  relativePath: string,
  bytes: Uint8Array,
): Promise<void> {
  const parts = [storeDirectory, ...relativePath.split("/")];
  const name = parts.pop();
  if (name === undefined) {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await navigator.storage.getDirectory();
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part, { create: true });
  }
  const handle = await directory.getFileHandle(name, { create: true });
  const stream = await handle.createWritable({ keepExistingData: false });
  // createWritable() は SharedArrayBuffer の上のバイト列を受け付けない。ここで作る
  // バイト列は ArrayBuffer の上にあるが、型を絞るために新しい配列へ写す
  const data = new Uint8Array(bytes.byteLength);
  data.set(bytes);
  await stream.write(data);
  await stream.close();
}

/** パスの最後の要素をファイル名として返す */
function fileNameOf(path: string): string {
  const name = path.split("/").at(-1);
  if (name === undefined || name === "") {
    throw new Error(`invalid path: path=${JSON.stringify(path)}`);
  }
  return name;
}

/** Iceberg のメタデータを OPFS に書き出す */
export async function writeIcebergTable(
  storeDirectory: string,
  table: IcebergTableData,
): Promise<void> {
  const tableName = table.tablePath.split("/").at(-1);
  if (tableName === undefined || tableName === "") {
    throw new Error(`invalid table path: path=${JSON.stringify(table.tablePath)}`);
  }
  const directory = `tables/${tableName}/metadata`;
  await writeFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.manifestPath)}`,
    table.manifestBytes,
  );
  await writeFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.manifestListPath)}`,
    table.manifestListBytes,
  );
  await writeFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.metadataPath)}`,
    table.metadataBytes,
  );
  await writeFile(
    storeDirectory,
    `${directory}/version-hint.text`,
    new TextEncoder().encode(`${table.version}\n`),
  );
}

/** スナップショットのセグメントから Iceberg のテーブルメタデータを OPFS に書き出す */
export async function exportIceberg(options: BuildIcebergOptions): Promise<IcebergExport> {
  const table = await buildIcebergTable(options);
  await writeIcebergTable(options.directory, table);
  return {
    tablePath: table.tablePath,
    version: table.version,
    files: [
      table.metadataPath,
      table.manifestListPath,
      table.manifestPath,
      ...table.dataFiles.map((file) => file.path),
    ],
  };
}

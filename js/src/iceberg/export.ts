// 確定済みのセグメントから、Iceberg のテーブルメタデータを組み立てる。
//
// IcebergStore が、カタログに保存するレコードを組み立てるために使う。
//
// - データファイルは書き換えず、既存の Parquet をそのまま参照する
// - 1 つのスナップショットに、そのテーブルの確定済みセグメントをすべて入れる
// - 過去のスナップショットの履歴と metadata-log を引き継ぐ
// - メタデータはバイト列として返す。OPFS に書くか、IndexedDB に入れるかは呼び出し側が決める
//
// パスの組み立ては src/partition_path.rs と同じ規則を写している。両者の一致は単体テストと
// E2E で確かめている。

import { readParquetFooter } from "../api/parquet.ts";
import type { ParquetFooter } from "../api/parquet.ts";
import type { JsonSchema } from "../json-types.ts";
import type { Schema } from "../schema.ts";
import type { SegmentInfo, Snapshot } from "../store.ts";
import { writeManifest, writeManifestList } from "./manifest.ts";
import type { ManifestColumnStatistics, ManifestDataFile } from "./manifest.ts";
import { buildTableMetadata } from "./metadata.ts";
import type { MetadataLogEntry, PartitionField, SnapshotHistoryEntry } from "./metadata.ts";
import { buildIcebergJsonSchema, buildIcebergSchema } from "./schema.ts";
import type { IcebergSchema } from "./schema.ts";

export type { IcebergField, IcebergSchema } from "./schema.ts";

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
  /** 前のスナップショットにあったデータファイルと、追加時の情報 */
  readonly previousFiles?: ReadonlyMap<string, DataFileOrigin>;
  /** 前のスナップショットの後の next-row-id。省略した場合は 0 にする */
  readonly nextRowId?: bigint;
  /** スナップショットの操作。省略した場合は append にする */
  readonly operation?: "append" | "replace";
  /** 置き換えで削除したデータファイルの概要 */
  readonly deleted?: {
    readonly fileCount: number;
    readonly rowCount: bigint;
    readonly fileSize: bigint;
  };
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
  /** 前のスナップショットにあったデータファイルと、追加時の情報 */
  readonly previousFiles?: ReadonlyMap<string, DataFileOrigin>;
  /** 前のスナップショットの後の next-row-id。省略した場合は 0 にする */
  readonly nextRowId?: bigint;
  /** スナップショットの操作。省略した場合は append にする */
  readonly operation?: "append" | "replace";
  /** 置き換えで削除したデータファイルの概要 */
  readonly deleted?: {
    readonly fileCount: number;
    readonly rowCount: bigint;
    readonly fileSize: bigint;
  };
}

/** パーティションを表すカラムの名前 */
const PARTITION_COLUMN_NAME = "_ake_partition_start_ms";

/** パーティション自体の field ID。partition spec の field ID と揃える */
const PARTITION_FIELD_ID = 1000;

/**
 * ユーザーのスキーマに、パーティションを表すカラムを加えた Iceberg のスキーマを作る
 *
 * パーティションのカラムは、ユーザーのカラムの後ろに field ID を続けて置く。
 * 同じスキーマで登録し直したかを確かめるためにも使う。
 */
export function icebergSchemaWithPartition(schema: IcebergSchema): IcebergSchema {
  return {
    ...schema,
    fields: [
      ...schema.fields,
      {
        id: schema.fields.length + 1,
        name: PARTITION_COLUMN_NAME,
        required: false,
        type: "long",
      },
    ],
  };
}

/** スカラーカラムのテーブルのスキーマを、パーティション列を含む Iceberg のスキーマにする */
export function icebergSchemaForTable(schema: Schema): IcebergSchema {
  return icebergSchemaWithPartition(buildIcebergSchema(schema));
}

/** JSON テーブルのスキーマを、パーティション列を含む Iceberg のスキーマにする */
export function icebergSchemaForJson(schema: JsonSchema): IcebergSchema {
  return icebergSchemaWithPartition(buildIcebergJsonSchema(schema));
}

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
  /** このファイルの先頭の行に割り当てる row ID */
  readonly firstRowId: bigint;
  /** パーティションの開始時刻 (エポックミリ秒) */
  readonly partitionStartMs: number;
  /** DuckDB-Wasm に登録する File。OPFS から取得したスナップショットである */
  readonly file: File;
  /** カラムの統計情報。求められない場合は `undefined` */
  readonly statistics: ManifestColumnStatistics | undefined;
  /** このスナップショットでの状態 */
  readonly status: "added" | "existing";
  /** ファイルが追加されたスナップショットの ID */
  readonly addedSnapshotId: number;
  /** ファイルが追加されたときの sequence number */
  readonly dataSequenceNumber: number;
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

/** Footer のキャッシュの上限。データファイルは書き換えないため、読んだ結果を使い回せる */
const FOOTER_CACHE_LIMIT = 4096;

/** 読み込んだ Footer。キーは OPFS 上の場所と、ファイルのバイト数である */
const footerCache = new Map<string, ParquetFooter>();

/**
 * データファイルの Footer を読む
 *
 * データファイルは書き換えないため、一度読んだ Footer を使い回す。同じ場所に別の
 * ファイルが書かれる可能性に備えて、バイト数もキーに含める。
 */
async function footerOf(
  directory: string,
  relativePath: string,
  file: File,
): Promise<ParquetFooter> {
  const key = `${directory}/${relativePath}/${file.size}`;
  const cached = footerCache.get(key);
  if (cached !== undefined) {
    return cached;
  }
  const footer = await readParquetFooter(file);
  if (footerCache.size >= FOOTER_CACHE_LIMIT) {
    const oldest = footerCache.keys().next().value;
    if (oldest !== undefined) {
      footerCache.delete(oldest);
    }
  }
  footerCache.set(key, footer);
  return footer;
}

/** Footer のカラムの統計を、Iceberg の field ID ごとの統計にする */
function columnStatisticsOf(
  footer: ParquetFooter,
  schema: IcebergSchema,
): ManifestColumnStatistics | undefined {
  const fieldIds = new Map(schema.fields.map((field) => [field.name, field.id]));
  const columnSizes = new Map<number, bigint>();
  const valueCounts = new Map<number, bigint>();
  const nullValueCounts = new Map<number, bigint>();
  const lowerBounds = new Map<number, Uint8Array>();
  const upperBounds = new Map<number, Uint8Array>();
  for (const column of footer.columns) {
    const id = fieldIds.get(column.name);
    const { statistics } = column;
    // 統計情報を書いていないカラム (Variant など) は飛ばす
    if (id !== undefined && statistics !== undefined) {
      columnSizes.set(id, BigInt(statistics.compressedBytes));
      valueCounts.set(id, BigInt(statistics.numValues));
      if (statistics.nullCount !== undefined) {
        nullValueCounts.set(id, BigInt(statistics.nullCount));
      }
      if (statistics.minValue !== undefined) {
        lowerBounds.set(id, statistics.minValue);
      }
      if (statistics.maxValue !== undefined) {
        upperBounds.set(id, statistics.maxValue);
      }
    }
  }
  if (columnSizes.size === 0) {
    return undefined;
  }
  return { columnSizes, valueCounts, nullValueCounts, lowerBounds, upperBounds };
}

/** 0 でない安全な整数のスナップショット ID を作る */
function randomSnapshotId(): number {
  const values = crypto.getRandomValues(new Uint32Array(2));
  const high = (values[0] ?? 0) % 2 ** 21;
  const low = values[1] ?? 0;
  const id = high * 2 ** 32 + low;
  return id === 0 ? 1 : id;
}

/** データファイルが追加されたときの情報 */
export interface DataFileOrigin {
  /** ファイルが追加されたスナップショットの ID */
  readonly addedSnapshotId: number;
  /** ファイルが追加されたときの sequence number */
  readonly dataSequenceNumber: number;
  /** ファイルの先頭の行に割り当て済みの row ID。古い記録にはない */
  readonly firstRowId?: bigint;
  /** ファイルの行数。古い記録にはない */
  readonly recordCount?: bigint;
  /** カラムの統計情報。古い記録にはない */
  readonly statistics?: ManifestColumnStatistics;
}

/** データファイルの、このスナップショットでの状態 */
export interface DataFileState extends DataFileOrigin {
  /** このスナップショットで追加されたか、以前からあるか */
  readonly status: "added" | "existing";
}

/**
 * データファイルの状態を、前のスナップショットの一覧と突き合わせて決める
 *
 * 前のスナップショットに同じファイルがあれば、追加時の情報を引き継いで既存のファイルと
 * する。なければ、このスナップショットで追加されたファイルとする。
 */
export function dataFileStateOf(
  previousFiles: ReadonlyMap<string, DataFileOrigin> | undefined,
  relativePath: string,
  version: number,
  snapshotId: number,
): DataFileState {
  const previous = previousFiles?.get(relativePath);
  if (previous !== undefined) {
    return {
      status: "existing",
      addedSnapshotId: previous.addedSnapshotId,
      dataSequenceNumber: previous.dataSequenceNumber,
      ...(previous.firstRowId === undefined ? {} : { firstRowId: previous.firstRowId }),
    };
  }
  return { status: "added", addedSnapshotId: snapshotId, dataSequenceNumber: version };
}

/** データファイルに割り当てる row ID の範囲 */
export interface RowIdAllocation {
  /** データファイルごとの先頭の row ID。ファイルの並びと同じ順である */
  readonly firstRowIds: readonly bigint[];
  /** このスナップショットの先頭の row ID */
  readonly firstRowId: bigint;
  /** このスナップショットで割り当てた row ID の数の上限 */
  readonly addedRows: bigint;
  /** このスナップショットの後の next-row-id */
  readonly nextRowId: bigint;
}

/**
 * データファイルの row ID を割り当てる
 *
 * 追加されたファイルは manifest の first_row_id から継承するため、manifest には値を
 * 書かないが、並び順どおりに連番を消費する。以前からあるファイルは、割り当て済みの値を
 * 引き継ぎ、ない場合は追加されたファイルの後ろに続けて割り当てて manifest に明示する。
 */
export function allocateRowIds(
  files: readonly {
    readonly status: "added" | "existing";
    readonly recordCount: bigint;
    readonly firstRowId?: bigint;
  }[],
  nextRowId: bigint,
): RowIdAllocation {
  const firstRowIds = files.map(() => 0n);
  let allocated = nextRowId;
  // 追加されたファイルの row ID は、manifest の first_row_id からの継承で決まる
  for (const [index, file] of files.entries()) {
    if (file.status === "added") {
      firstRowIds[index] = allocated;
      allocated += file.recordCount;
    }
  }
  // 以前からあるファイルは、割り当て済みの値を使う。ない場合は後ろに続けて割り当てる
  for (const [index, file] of files.entries()) {
    if (file.status !== "added") {
      firstRowIds[index] = file.firstRowId ?? allocated;
      if (file.firstRowId === undefined) {
        allocated += file.recordCount;
      }
    }
  }
  return {
    firstRowIds,
    firstRowId: nextRowId,
    addedRows: allocated - nextRowId,
    nextRowId: allocated,
  };
}

/** Iceberg のスキーマとスナップショットからメタデータを組み立てる */
interface BuildFromSchemaOptions {
  readonly directory: string;
  readonly table: string;
  readonly snapshot: Snapshot;
  readonly version: number;
  readonly icebergSchema: IcebergSchema;
  readonly tableUuid: string;
  readonly history: readonly SnapshotHistoryEntry[];
  readonly metadataLog: readonly MetadataLogEntry[];
  /** 前のスナップショットにあったデータファイルと、追加時の情報 */
  readonly previousFiles?: ReadonlyMap<string, DataFileOrigin>;
  /** 前のスナップショットの後の next-row-id */
  readonly nextRowId: bigint;
  /** このスナップショットの操作 */
  readonly operation: "append" | "replace";
  /** 置き換えで削除したデータファイルの概要 */
  readonly deleted?: {
    readonly fileCount: number;
    readonly rowCount: bigint;
    readonly fileSize: bigint;
  };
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

  const snapshotId = randomSnapshotId();
  const entries: {
    readonly segment: SegmentInfo;
    readonly file: File;
    readonly relativePath: string;
    readonly recordCount: bigint;
    readonly statistics: ManifestColumnStatistics | undefined;
    readonly state: DataFileState;
  }[] = [];
  for (const segment of segments) {
    const file = await options.snapshot.getFile(segment);
    const relativePath = segmentRelativePathOf(segment);
    const state = dataFileStateOf(options.previousFiles, relativePath, options.version, snapshotId);
    // 前のスナップショットからあるファイルは、保存しておいた行数と統計情報を使う。
    // 起動時に復旧したセグメントなど、情報がない場合だけ Footer を読む
    const origin = options.previousFiles?.get(relativePath);
    let recordCount: bigint;
    let statistics: ManifestColumnStatistics | undefined;
    if (origin?.recordCount !== undefined && origin.statistics !== undefined) {
      ({ recordCount, statistics } = origin);
    } else {
      const footer = await footerOf(options.directory, relativePath, file);
      recordCount = segment.rows ?? BigInt(footer.numRows);
      statistics = columnStatisticsOf(footer, options.icebergSchema);
    }
    entries.push({
      segment,
      file,
      relativePath,
      recordCount,
      statistics,
      state,
    });
  }
  const allocation = allocateRowIds(
    entries.map((entry) => ({
      status: entry.state.status,
      recordCount: entry.recordCount,
      ...(entry.state.firstRowId === undefined ? {} : { firstRowId: entry.state.firstRowId }),
    })),
    options.nextRowId,
  );
  const dataFiles: IcebergDataFile[] = entries.map((entry, index) => ({
    path: `opfs://${options.directory}/${entry.relativePath}`,
    relativePath: entry.relativePath,
    sizeInBytes: entry.segment.bytes,
    recordCount: entry.recordCount,
    firstRowId: allocation.firstRowIds[index] ?? 0n,
    partitionStartMs: entry.segment.partitionStartMs,
    file: entry.file,
    statistics: entry.statistics,
    status: entry.state.status,
    addedSnapshotId: entry.state.addedSnapshotId,
    dataSequenceNumber: entry.state.dataSequenceNumber,
  }));
  const manifestFiles: ManifestDataFile[] = dataFiles.map((file) => ({
    status: file.status,
    addedSnapshotId: file.addedSnapshotId,
    dataSequenceNumber: file.dataSequenceNumber,
    firstRowId: file.firstRowId,
    path: file.path,
    sizeInBytes: file.sizeInBytes,
    recordCount: file.recordCount,
    partitionStartMs: BigInt(file.partitionStartMs),
    statistics: file.statistics,
  }));
  const rowCount = dataFiles.reduce((total, file) => total + file.recordCount, 0n);
  const addedFiles = dataFiles.filter((file) => file.status === "added");
  const existingFiles = dataFiles.filter((file) => file.status === "existing");
  const addedRowCount = addedFiles.reduce((total, file) => total + file.recordCount, 0n);
  const addedFileSize = addedFiles.reduce((total, file) => total + file.sizeInBytes, 0n);
  const existingRowCount = existingFiles.reduce((total, file) => total + file.recordCount, 0n);
  // データファイルがない場合は、このスナップショットの sequence number を使う
  const minSequenceNumber = dataFiles.reduce(
    (minimum, file) => Math.min(minimum, file.dataSequenceNumber),
    options.version,
  );
  const timestampMs = Date.now();
  const { tableUuid } = options;
  const tableLocation = `opfs://${options.directory}/tables/${options.table}`;
  // 公開済みの manifest を上書きしないよう、スナップショットごとに別のファイルにする
  const manifestFileName = `${tableUuid}-m0-${snapshotId}.avro`;
  const manifestListFileName = `snap-${snapshotId}-${options.version}-${tableUuid}.avro`;
  const metadataFileName = `v${options.version}.metadata.json`;
  const manifestPath = `${tableLocation}/metadata/${manifestFileName}`;
  const manifestListPath = `${tableLocation}/metadata/${manifestListFileName}`;

  const partitionColumnId = options.icebergSchema.fields.length + 1;
  const icebergSchema = icebergSchemaWithPartition(options.icebergSchema);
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
  });
  const manifestListBytes = writeManifestList({
    snapshotId,
    sequenceNumber: options.version,
    manifestPath,
    manifestLength: manifestBytes.length,
    addedDataFiles: addedFiles.length,
    existingDataFiles: existingFiles.length,
    addedRows: addedRowCount,
    existingRows: existingRowCount,
    minSequenceNumber,
    firstRowId: allocation.firstRowId,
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
        operation: options.operation,
        ...(options.deleted === undefined
          ? {}
          : {
              deletedFileCount: options.deleted.fileCount,
              deletedRowCount: options.deleted.rowCount,
              deletedFileSize: options.deleted.fileSize,
            }),
        firstRowId: allocation.firstRowId,
        addedRows: allocation.addedRows,
        nextRowId: allocation.nextRowId,
        addedFileCount: addedFiles.length,
        addedRowCount,
        addedFileSize,
        partitionField,
        history: options.history,
        metadataLog: options.metadataLog,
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
    icebergSchema: buildIcebergSchema(options.schema),
    tableUuid: options.tableUuid ?? crypto.randomUUID(),
    history: options.history ?? [],
    metadataLog: options.metadataLog ?? [],
    nextRowId: options.nextRowId ?? 0n,
    operation: options.operation ?? "append",
    ...(options.deleted === undefined ? {} : { deleted: options.deleted }),
    ...(options.previousFiles === undefined ? {} : { previousFiles: options.previousFiles }),
  });
}

/** JSON テーブルから Iceberg v3 のメタデータを組み立てる */
export function buildIcebergJsonTable(options: BuildIcebergJsonOptions): Promise<IcebergTableData> {
  return buildFromSchema({
    directory: options.directory,
    table: options.table,
    snapshot: options.snapshot,
    version: options.version ?? 1,
    icebergSchema: buildIcebergJsonSchema(options.jsonSchema),
    tableUuid: options.tableUuid ?? crypto.randomUUID(),
    history: options.history ?? [],
    metadataLog: options.metadataLog ?? [],
    nextRowId: options.nextRowId ?? 0n,
    operation: options.operation ?? "append",
    ...(options.deleted === undefined ? {} : { deleted: options.deleted }),
    ...(options.previousFiles === undefined ? {} : { previousFiles: options.previousFiles }),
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

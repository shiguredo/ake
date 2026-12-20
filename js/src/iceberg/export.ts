// 確定済みの Parquet とカタログを、Rust の Iceberg スナップショット生成に接続する。
// データの読み取りと OPFS への書き出しは、この層が担当する。

import { readParquetFooter } from "../api/parquet.ts";
import type { ParquetFooter } from "../api/parquet.ts";
import { decryptParquet } from "../encryption/parquet.ts";
import type { JsonSchema } from "../json_types.ts";
import { fieldsOf, PARTITION_COLUMN_NAME } from "../schema.ts";
import type { PartitionSpec, Schema } from "../schema.ts";
import type { SegmentInfo, Snapshot } from "../store.ts";
import { fromCatalogStatistics, toCatalogStatistics } from "./catalog.ts";
import type {
  IcebergCatalogDataFile,
  CatalogRecord,
  ManifestColumnStatistics,
  CatalogDeleteFile,
} from "./catalog.ts";
import {
  ensureShreddingMatches,
  resolvedSchemaOfMetadata,
  storedShreddingProperties,
} from "./catalog_schema.ts";
import { encodeIcebergSnapshot, fieldsForJson, matchesIcebergSchema, originOf } from "./encode.ts";
import type {
  DeleteFileForEncoding,
  FileForEncoding,
  IcebergFieldDefinition,
  ReplacedFileTotals,
  ResolvedIcebergSchema,
} from "./encode.ts";
import { SchemaMismatchError } from "./errors.ts";

// Iceberg のスキーマ照合は生成処理と同じ境界を使うため、このモジュールからも参照できる。
export { fieldsForJson, matchesIcebergSchema, resolvedSchemaOf } from "./encode.ts";
export type { IcebergFieldDefinition } from "./encode.ts";

/** Iceberg の組み立てに必要な、テーブルの種類に依存しない情報 */
interface BuildOptions {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** Iceberg のメタデータに書くストアの場所。省略した場合は OPFS の場所 */
  readonly storePath?: string;
  /** メタデータと manifest に書くスキーマ ID。省略した場合はスキーマから計算する */
  readonly schemaId?: number;
  /** テーブルの名前 */
  readonly table: string;
  /** メタデータのバージョン。省略した場合は 1 にする */
  readonly version?: number;
  /** テーブルの UUID。省略した場合は作る */
  readonly tableUuid?: string;
  /** 前のスナップショットにあったデータファイルと、追加時の情報 */
  readonly previousFiles?: ReadonlyMap<string, DataFileOrigin>;
  /** 前の版の manifest list のエントリー。リモートの manifest を引き継ぐときに使う */
  readonly previousManifests?: string;
  /**
   * リモートの partition spec に合わせる partition field ID
   *
   * previousManifests でリモートの manifest を引き継ぐときは必須であり、省略すると
   * 失敗する。単一の partition spec のテーブルに限る
   */
  readonly partitionFieldIds?: readonly number[];
  /** コンパクションで書き直した出力の、先頭行 ID とデータ sequence number */
  readonly rewrittenFiles?: ReadonlyMap<
    string,
    { readonly firstRowId: bigint; readonly dataSequenceNumber: number }
  >;
  /** 前のスナップショットの後の next-row-id。省略した場合は 0 にする */
  readonly nextRowId?: bigint;
  /** metadata.json の properties に、名前の対応表に加えて書く値 */
  readonly properties?: Readonly<Record<string, string>>;
  /** このスナップショットの操作。省略した場合は append にする */
  readonly operation?: "append" | "replace" | "delete";
  /** 置き換えで削除したデータファイルの概要 */
  readonly deleted?: ReplacedFileTotals;
  /** 置き換えで外した、以前のカタログのデータファイル */
  readonly deletedFiles?: readonly IcebergCatalogDataFile[];
  /** このスナップショットで追加する削除ベクター */
  readonly deleteFiles?: readonly CatalogDeleteFile[];
  /** パーティションの指定。省略した場合は受け付けた時刻の 1 時間ごとになる */
  readonly partition?: PartitionSpec;
  /**
   * partition spec の履歴。spec ID の昇順に並ぶ
   *
   * 省略した場合は `partition` を spec 0 だけの履歴として扱う。
   */
  readonly partitions?: readonly PartitionSpec[];
  /** 新しい書き込みに使う spec の ID。省略した場合は履歴の最後の spec を使う */
  readonly defaultSpecId?: number;
}

/** 再出力には、対象版のデータファイルと同じ時点のカタログが必要になる */
interface RebuildOptions extends BuildOptions {
  /** Store.snapshot() の戻り値。暗号化したストアでは復号せずに取得する */
  readonly snapshot: Snapshot & { readonly records: ReadonlyMap<string, CatalogRecord> };
}

/** スカラーカラムのテーブルの metadata を組み立てるときに渡す内容 */
export interface BuildIcebergOptions extends RebuildOptions {
  /** テーブルのスキーマ */
  readonly schema: Schema;
}

/** JSON テーブルの metadata を組み立てるときに渡す内容 */
export interface BuildIcebergJsonOptions extends RebuildOptions {
  /** JSON テーブルのスキーマ */
  readonly jsonSchema: JsonSchema;
}

/** Iceberg のデータファイル 1 つ分の情報 */
export interface IcebergDataFile {
  /** Iceberg のメタデータに書く場所。storePath と relativePath を連結したもの */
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
  /** Parquet の行グループの開始オフセット */
  readonly splitOffsets: readonly string[];
  /** このスナップショットでの状態 */
  readonly status: "added" | "existing";
  /** ファイルが追加されたスナップショットの ID */
  readonly addedSnapshotId: number;
  /** ファイルが追加されたときの sequence number */
  readonly dataSequenceNumber: number;
}

/** 組み立てた Iceberg テーブルの情報 */
export interface IcebergTableData {
  /** テーブルの場所。ストアの場所とテーブル名から決まる */
  readonly tablePath: string;
  /** メタデータのバージョン */
  readonly version: number;
  /** metadata.json の場所 */
  readonly metadataPath: string;
  /** manifest list の場所 */
  readonly manifestListPath: string;
  /** manifest の場所 */
  readonly manifestPath: string;
  /** version-hint.text の場所 */
  readonly versionHintPath: string;
  /** version-hint.text の内容。版番号だけで、改行を含めない */
  readonly versionHint: string;
  /** metadata.json の内容 */
  readonly metadataBytes: Uint8Array;
  /** manifest list の内容 */
  readonly manifestListBytes: Uint8Array;
  /** manifest の内容 */
  readonly manifestBytes: Uint8Array;
  /** 新しく書いたデータ manifest のパスと内容。spec ID の昇順に並ぶ */
  readonly manifests: readonly { readonly path: string; readonly bytes: Uint8Array }[];
  /** manifest list のエントリー。JSON のテキスト */
  readonly manifestEntriesJson: string;
  /** manifest list が参照する manifest のパス */
  readonly manifestPaths: readonly string[];
  /** 前の版の manifest list のエントリー */
  readonly previousManifestsJson?: string;
  /** 前の版の、manifest のパスごとの内容 */
  readonly previousManifestBytes?: Readonly<Record<string, Uint8Array>>;
  /** 削除 manifest の相対パス。削除ベクターが無い場合はない */
  readonly deleteManifestPath?: string;
  /** 削除 manifest の内容。削除ベクターが無い場合はない */
  readonly deleteManifestBytes?: Uint8Array;
  /** 新しく書いた削除 manifest のパスと内容。無い場合は空である */
  readonly deleteManifests: readonly { readonly path: string; readonly bytes: Uint8Array }[];
  /** このスナップショットの削除ベクター */
  readonly deleteFiles?: readonly CatalogDeleteFile[];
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
   * Iceberg の metadata、manifest list、manifest、データファイル、version-hint.text の
   * 順に並ぶ。version-hint.text を最後に登録することで、指す先の metadata が揃ってから
   * 最新版が公開される。
   */
  readonly files: readonly string[];
}

// push で ID だけを書き換えた File は、元のファイルとパスもバイト数も同じことがある。
// 同一の File から読み取った Footer だけを再利用する。
const footerCache = new WeakMap<File, ParquetFooter>();

async function footerOf(file: File): Promise<ParquetFooter> {
  const cached = footerCache.get(file);
  if (cached !== undefined) {
    return cached;
  }
  const footer = await readParquetFooter(file);
  footerCache.set(file, footer);
  return footer;
}

// Apache Iceberg Table Spec v3 の "Reserved Field IDs" 節で行リネージ用に予約された ID。
// 将来の仕様変更時には、Rust 側の行リネージ列の定義と合わせて見直す。
const ROW_ID_FIELD_ID = 2_147_483_540;
const LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2_147_483_539;

/** Footer は確定済みのスキーマと照合するだけで、採番や ID の復元には使わない */
function assertFooterIds(ids: ReadonlyMap<string, number>, footer: ParquetFooter): void {
  const remaining = new Map(ids);
  for (const { name, fieldId } of footer.columns) {
    // コンパクションで加えた Iceberg の行リネージ列はテーブルのスキーマに含まれない。
    const lineage =
      (name === "_row_id" && fieldId === ROW_ID_FIELD_ID) ||
      (name === "_last_updated_sequence_number" &&
        fieldId === LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID);
    if (!lineage) {
      const expected = remaining.get(name);
      if (expected === undefined || expected !== fieldId) {
        throw new Error(
          `parquet field id mismatch: name=${name}, expected=${expected}, actual=${fieldId}`,
        );
      }
      remaining.delete(name);
    }
  }
  if (remaining.size > 0) {
    throw new Error(`missing parquet field ids: columns=${[...remaining.keys()].join(",")}`);
  }
}

/** Footer のカラムの統計を、Iceberg の field ID ごとの統計にする */
function columnStatisticsOf(
  footer: ParquetFooter,
  fieldIds: ReadonlyMap<string, number>,
): ManifestColumnStatistics | undefined {
  const columnSizes = new Map<number, bigint>();
  const valueCounts = new Map<number, bigint>();
  const nullValueCounts = new Map<number, bigint>();
  const lowerBounds = new Map<number, Uint8Array>();
  const upperBounds = new Map<number, Uint8Array>();
  for (const column of footer.columns) {
    const { name, statistics } = column;
    const id = fieldIds.get(name);
    // 統計情報を書いていないカラム (Variant など) は飛ばす
    if (id !== undefined && statistics !== undefined && name !== PARTITION_COLUMN_NAME) {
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

/** データファイルが追加されたときの情報 */
export interface DataFileOrigin {
  /** ファイルが追加されたスナップショットの ID */
  readonly addedSnapshotId: number;
  /** ファイルが追加されたときの sequence number */
  readonly dataSequenceNumber: number;
  /** ファイルの先頭の行に割り当て済みの行 ID。古い記録にはない */
  readonly firstRowId?: bigint;
  /** ファイルの行数。古い記録にはない */
  readonly recordCount?: bigint;
  /** カラムの統計情報。古い記録にはない */
  readonly statistics?: ManifestColumnStatistics;
  /** Parquet の行グループの開始オフセット。古い記録にはない */
  readonly splitOffsets?: readonly string[];
}

/**
 * 既存のデータファイルの来歴を取り出す
 *
 * 古いカタログの記録では来歴が欠けていることがある。追加時の情報を新しい
 * スナップショットの追加として扱うと、実際とは異なる来歴を捏造してしまう。
 * 先頭の行 ID も、新しい値で補うと既存の行の来歴が変わる。来歴を作らずに
 * 失敗させる。
 */
function requireDataFileLineage(
  file: IcebergCatalogDataFile,
  table: string,
): {
  readonly addedSnapshotId: number;
  readonly dataSequenceNumber: number;
  readonly firstRowId: bigint;
} {
  if (file.addedSnapshotId === undefined || file.dataSequenceNumber === undefined) {
    throw new Error(`data file is missing lineage: path=${file.relativePath}, table=${table}`);
  }
  if (file.firstRowId === undefined) {
    throw new Error(`data file is missing first row id: path=${file.relativePath}, table=${table}`);
  }
  return {
    addedSnapshotId: file.addedSnapshotId,
    dataSequenceNumber: file.dataSequenceNumber,
    firstRowId: BigInt(file.firstRowId),
  };
}

/**
 * 削除ベクターを wasm に渡す形にする
 *
 * このスナップショットで新しく作った削除ベクターだけは来歴を持たない。既存の
 * 削除ベクターの来歴が欠けている古い記録を新しい削除ベクターとして渡すと、
 * wasm が現在のスナップショットと版を追加時の来歴として書き込む。
 * 新しい来歴を作らずに失敗させる。
 */
function encodedDeleteFileOf(file: CatalogDeleteFile, table: string): DeleteFileForEncoding {
  const encoded: DeleteFileForEncoding = {
    relativePath: file.puffinRelativePath,
    sizeInBytes: file.puffinSizeInBytes,
    referencedDataFile: file.referencedDataFile,
    contentOffset: file.contentOffset,
    contentSizeInBytes: file.contentSizeInBytes,
    cardinality: file.cardinality,
    partitionStartMs: String(file.partitionStartMs),
  };
  if (file.newlyAdded === true) {
    return encoded;
  }
  if (file.addedSnapshotId === undefined || file.dataSequenceNumber === undefined) {
    throw new Error(
      `existing deletion vector is missing lineage: path=${file.puffinRelativePath}, referenced=${file.referencedDataFile}, table=${table}`,
    );
  }
  return {
    ...encoded,
    addedSnapshotId: file.addedSnapshotId.toString(),
    dataSequenceNumber: file.dataSequenceNumber.toString(),
  };
}

/** カタログから既存ファイルの情報を復元する */
function previousFilesOf(record: CatalogRecord): Map<string, DataFileOrigin> {
  const files = new Map<string, DataFileOrigin>();
  for (const file of record.dataFiles) {
    files.set(file.relativePath, {
      ...requireDataFileLineage(file, record.table),
      recordCount: BigInt(file.recordCount),
      ...(file.statistics === undefined
        ? {}
        : { statistics: fromCatalogStatistics(file.statistics) }),
      ...(file.splitOffsets === undefined ? {} : { splitOffsets: file.splitOffsets }),
    });
  }
  return files;
}

/** IndexedDB への公開に使う版の情報を加えた組み立てオプション */
interface BuildFromFieldsOptions extends BuildOptions, ResolvedIcebergSchema {
  readonly snapshot: Snapshot;
  readonly encryption?: CryptoKey | undefined;
  readonly previous?: CatalogRecord;
  readonly retained?: readonly CatalogRecord[];
}

// getFile はスナップショットごとに作られ、返すファイルが復号済みかどうかもこの関数で決まる。
// スナップショットを展開して渡されても、公開オブジェクトに鍵を持たせずに区別できる。
const encryptedSnapshots = new WeakMap<
  Snapshot["getFile"],
  ReadonlyMap<string, CatalogRecord> | "decrypted"
>();

/** 暗号化したストアの公開スナップショットを、同じ時点のカタログに結び付ける */
export function registerEncryptedSnapshot(
  snapshot: RebuildOptions["snapshot"],
  decrypt: boolean,
): void {
  encryptedSnapshots.set(snapshot.getFile, decrypt ? "decrypted" : snapshot.records);
}

/** 暗号化した Parquet の行数は、公開後はカタログ、公開前は必要に応じて Footer から取得する */
type EncryptedSource = { readonly rows: ReadonlyMap<string, bigint> } | { readonly key: CryptoKey };

function encryptedSourceOf(options: BuildFromFieldsOptions): EncryptedSource | undefined {
  const records = encryptedSnapshots.get(options.snapshot.getFile);
  if (records === "decrypted") {
    // OPFS にあるのは暗号文であり、復号済みの File の長さやオフセットでは参照できない。
    throw new TypeError(
      "cannot build Iceberg metadata from a decrypted snapshot; use Store.snapshot() without decrypt",
    );
  }
  if (records !== undefined) {
    const files = records.get(options.table)?.dataFiles;
    return { rows: new Map(files?.map((file) => [file.relativePath, BigInt(file.recordCount)])) };
  }
  return options.encryption === undefined ? undefined : { key: options.encryption };
}

/** File と、Rust へ渡す確定済みの情報を組み合わせる */
interface FileEntry {
  readonly wire: FileForEncoding;
  readonly segment: SegmentInfo;
  readonly file: File;
  readonly recordCount: bigint;
  readonly statistics: ManifestColumnStatistics | undefined;
  readonly splitOffsets: readonly string[];
}

/** 既存ファイルまたは書き直したファイルの、Iceberg の行リネージ情報を作る */
function lineageFieldsOf(
  rewritten: { readonly firstRowId: bigint; readonly dataSequenceNumber: number } | undefined,
  origin: DataFileOrigin | undefined,
  version: number,
): {
  readonly addedSnapshotId?: number;
  readonly dataSequenceNumber?: number;
  readonly firstRowId?: string;
  readonly rewritten?: boolean;
} {
  if (rewritten !== undefined) {
    return {
      addedSnapshotId: version,
      dataSequenceNumber: rewritten.dataSequenceNumber,
      firstRowId: rewritten.firstRowId.toString(),
      rewritten: true,
    };
  }
  if (origin === undefined) {
    return {};
  }
  return {
    addedSnapshotId: origin.addedSnapshotId,
    dataSequenceNumber: origin.dataSequenceNumber,
    ...(origin.firstRowId === undefined ? {} : { firstRowId: origin.firstRowId.toString() }),
  };
}

async function collectFiles(
  options: BuildFromFieldsOptions,
  encrypted: EncryptedSource | undefined,
  fieldIds: ReadonlyMap<string, number>,
): Promise<FileEntry[]> {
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
  const previousFiles =
    options.previous === undefined ? options.previousFiles : previousFilesOf(options.previous);
  const files: FileEntry[] = [];
  for (const segment of segments) {
    const file = await options.snapshot.getFile(segment);
    const origin = previousFiles?.get(segment.path);
    const rewritten = options.rewrittenFiles?.get(segment.path);
    // 既存ファイルはカタログの統計を使い、情報がない場合だけ Footer を読む。
    let footer: ParquetFooter | undefined;
    // 暗号化した列の最小値や最大値を平文の manifest とカタログに複製しない。
    // 復号したファイルのオフセットも、保存したファイルの位置とは異なるため使わない。
    let splitOffsets = encrypted === undefined ? origin?.splitOffsets : [];
    if (splitOffsets === undefined) {
      footer = await footerOf(file);
      splitOffsets = footer.rowGroupOffsets.map(String);
    }
    let recordCount: bigint;
    let statistics: ManifestColumnStatistics | undefined;
    if (encrypted !== undefined && "rows" in encrypted) {
      // 公開スナップショットの全セグメントには、再起動直後でもカタログに行数がある。
      const rows = encrypted.rows.get(segment.path);
      if (rows === undefined) {
        throw new Error(`missing encrypted data file in snapshot catalog: path=${segment.path}`);
      }
      recordCount = rows;
    } else if (encrypted !== undefined && origin === undefined) {
      // 未公開のセグメントには、別のタブが新しいカラムを追加した後に書いたものもある。
      // 行数が既知でも復号して ID を照合し、古い定義のまま公開しない。復号した Footer は
      // ファイルの照合と行数の取得だけに使い、統計やオフセットには使わない。
      footer = await readParquetFooter(await decryptParquet(file, encrypted.key));
      recordCount = BigInt(footer.numRows);
    } else if (encrypted !== undefined) {
      recordCount =
        segment.rows ??
        origin?.recordCount ??
        (await readRecordCountOf(options.directory, segment, encrypted.key));
    } else if (origin?.recordCount !== undefined && origin.statistics !== undefined) {
      ({ recordCount, statistics } = origin);
    } else {
      footer ??= await footerOf(file);
      recordCount = segment.rows ?? BigInt(footer.numRows);
      statistics = columnStatisticsOf(footer, fieldIds);
    }
    if (footer !== undefined) {
      assertFooterIds(fieldIds, footer);
    }
    files.push({
      file,
      segment,
      recordCount,
      statistics,
      splitOffsets,
      wire: {
        relativePath: segment.path,
        sizeInBytes: segment.bytes.toString(),
        recordCount: recordCount.toString(),
        ...(statistics === undefined ? {} : { statistics: toCatalogStatistics(statistics) }),
        ...(splitOffsets.length === 0 ? {} : { splitOffsets }),
        ...lineageFieldsOf(rewritten, origin, options.version ?? 1),
      },
    });
  }
  return files;
}

/** 確定済みの Parquet から Iceberg の公開用ファイルを生成する */
export async function buildIcebergFromFields(
  options: BuildFromFieldsOptions,
): Promise<IcebergTableData> {
  const { deleteFiles: buildDeleteFiles, ...encodeOptions } = options;
  const storePath = options.storePath ?? `opfs://${options.directory}`;
  const encrypted = encryptedSourceOf(options);
  const fieldIds = new Map([
    ...options.fields.map(({ name, id }) => [name, id] as const),
    [PARTITION_COLUMN_NAME, options.partitionColumnId] as const,
  ]);
  const entries = await collectFiles(options, encrypted, fieldIds);
  const version = options.version ?? 1;
  const deletedFiles: FileForEncoding[] = [];
  for (const file of options.deletedFiles ?? []) {
    const lineage = requireDataFileLineage(file, options.table);
    deletedFiles.push({
      relativePath: file.relativePath,
      sizeInBytes: file.sizeInBytes,
      recordCount: file.recordCount,
      firstRowId: lineage.firstRowId.toString(),
      ...(encrypted !== undefined || file.statistics === undefined
        ? {}
        : { statistics: file.statistics }),
      addedSnapshotId: lineage.addedSnapshotId,
      dataSequenceNumber: lineage.dataSequenceNumber,
      deleted: true,
    });
  }
  const { fileOrigins, deleteManifestPath, deleteManifestBytes, ...artifacts } =
    await encodeIcebergSnapshot({
      ...encodeOptions,
      files: entries.map((entry) => entry.wire),
      deletedFiles,
      ...(buildDeleteFiles === undefined
        ? {}
        : {
            deleteFiles: buildDeleteFiles.map((file) => encodedDeleteFileOf(file, options.table)),
          }),
      version,
      operation: options.operation ?? "append",
      ...(options.partitions === undefined ? {} : { partitions: options.partitions }),
      ...(options.defaultSpecId === undefined ? {} : { defaultSpecId: options.defaultSpecId }),
      ...(options.deleted === undefined ? {} : { replaced: options.deleted }),
    });
  const dataFiles: IcebergDataFile[] = entries.map(
    ({ wire, segment, file, recordCount, statistics, splitOffsets }, index) => {
      const origin = originOf(fileOrigins, index);
      return {
        path: `${storePath}/${wire.relativePath}`,
        relativePath: wire.relativePath,
        sizeInBytes: BigInt(wire.sizeInBytes),
        recordCount,
        firstRowId: origin.firstRowId,
        partitionStartMs: segment.partitionStartMs,
        file,
        statistics,
        splitOffsets,
        status: origin.dataSequenceNumber === version ? "added" : "existing",
        addedSnapshotId: origin.addedSnapshotId,
        dataSequenceNumber: origin.dataSequenceNumber,
      };
    },
  );
  return {
    ...artifacts,
    version,
    dataFiles,
    ...(options.previous === undefined
      ? {}
      : {
          previousManifestsJson: options.previous.manifestsJson,
          previousManifestBytes: options.previous.manifestBytesByPath,
        }),
    ...(deleteManifestPath === undefined ? {} : { deleteManifestPath }),
    ...(deleteManifestBytes === undefined ? {} : { deleteManifestBytes }),
    ...(buildDeleteFiles === undefined ? {} : { deleteFiles: buildDeleteFiles }),
  };
}

/** 現行版からパーティションを除き、Parquet を開かずに公開用の新しい版を作る */
export function buildDeleteSnapshot(
  record: CatalogRecord,
  removedPaths: ReadonlySet<string>,
  retained: readonly CatalogRecord[] = [],
  partition?: PartitionSpec,
  partitions?: readonly PartitionSpec[],
  defaultSpecId?: number,
): Promise<CatalogRecord> {
  return buildMaintenanceSnapshot(
    record,
    "delete",
    removedPaths,
    retained,
    partition,
    partitions,
    defaultSpecId,
  );
}

/** 期限切れのデータが過去版だけに残っている場合、現行版の行を変えずに履歴を更新する */
export function buildHistorySnapshot(
  record: CatalogRecord,
  retained: readonly CatalogRecord[],
  partition?: PartitionSpec,
  partitions?: readonly PartitionSpec[],
  defaultSpecId?: number,
): Promise<CatalogRecord> {
  return buildMaintenanceSnapshot(
    record,
    "replace",
    new Set(),
    retained,
    partition,
    partitions,
    defaultSpecId,
  );
}

/** 既存の行 ID とスキーマを引き継ぎ、期限切れ処理後の manifest とメタデータを書き出す */
async function buildMaintenanceSnapshot(
  record: CatalogRecord,
  operation: "delete" | "replace",
  removedPaths: ReadonlySet<string>,
  retained: readonly CatalogRecord[],
  partition?: PartitionSpec,
  partitions?: readonly PartitionSpec[],
  defaultSpecId?: number,
): Promise<CatalogRecord> {
  const remaining = record.dataFiles.filter((file) => !removedPaths.has(file.relativePath));
  if (
    (operation === "delete" && removedPaths.size === 0) ||
    record.dataFiles.length - remaining.length !== removedPaths.size
  ) {
    throw new Error(
      `delete snapshot must remove files from the current table: table=${record.table}`,
    );
  }
  const prefix = "opfs://";
  const suffix = `/tables/${record.table}`;
  if (!record.tablePath.startsWith(prefix) || !record.tablePath.endsWith(suffix)) {
    throw new Error(`invalid iceberg catalog table path: path=${record.tablePath}`);
  }
  const directory = record.tablePath.slice(prefix.length, record.tablePath.length - suffix.length);
  if (directory === "") {
    throw new Error(`invalid iceberg catalog table path: path=${record.tablePath}`);
  }
  const version = record.version + 1;
  // 古いカタログの記録でデータファイルの来歴が欠けていると、wasm が前の版の
  // スナップショットと sequence number で補ったり、先頭の行 ID を割り当てたりする。
  // 来歴を作らずに失敗させる
  for (const file of record.dataFiles) {
    requireDataFileLineage(file, record.table);
  }
  const deleteFiles = (record.deleteFiles ?? []).filter(
    (file) => !removedPaths.has(file.referencedDataFile),
  );
  const { fileOrigins, deleteManifestPath, deleteManifestBytes, ...artifacts } =
    await encodeIcebergSnapshot({
      retained,
      directory,
      table: record.table,
      previous: record,
      // スキーマだけでは JSON の Shredding 構成を復元できない。期限切れ処理や鍵の移行でも引き継ぐ。
      properties: storedShreddingProperties(record),
      version,
      operation,
      ...(partition === undefined ? {} : { partition }),
      ...(partitions === undefined ? {} : { partitions }),
      ...(defaultSpecId === undefined ? {} : { defaultSpecId }),
      ...(deleteFiles.length === 0
        ? {}
        : {
            deleteFiles: deleteFiles.map((file) => encodedDeleteFileOf(file, record.table)),
          }),
      files: record.dataFiles.map((file) => ({
        ...file,
        deleted: removedPaths.has(file.relativePath),
      })),
    });
  const dataFiles = remaining.map((file, index) =>
    liveCatalogFileOf(file, originOf(fileOrigins, index)),
  );
  // 期限切れ処理では manifest を書き直すため、新しい manifest だけを参照する。
  // spec を変えたテーブルでは、spec ごとに manifest が分かれる
  const manifestBytesByPath: Record<string, Uint8Array> = {};
  for (const manifest of artifacts.manifests) {
    manifestBytesByPath[manifest.path] = manifest.bytes;
  }
  for (const manifest of artifacts.deleteManifests) {
    manifestBytesByPath[manifest.path] = manifest.bytes;
  }
  if (artifacts.manifestPath !== undefined && artifacts.manifestBytes !== undefined) {
    manifestBytesByPath[artifacts.manifestPath] = artifacts.manifestBytes;
  }
  if (deleteManifestPath !== undefined && deleteManifestBytes !== undefined) {
    manifestBytesByPath[deleteManifestPath] = deleteManifestBytes;
  }
  return {
    ...artifacts,
    table: record.table,
    version,
    dataFiles,
    manifestsJson: artifacts.manifestEntriesJson,
    manifestBytesByPath,
    ...(deleteManifestPath === undefined ? {} : { deleteManifestPath }),
    ...(deleteManifestBytes === undefined ? {} : { deleteManifestBytes }),
    // 新しい Puffin を書いた場合も、次の公開時には既存の削除ベクターとして扱う。
    ...(deleteFiles.length === 0
      ? {}
      : {
          deleteFiles: deleteFiles.map(({ newlyAdded: _newlyAdded, ...file }) => file),
        }),
  };
}

/** 対象版のカタログを正本とし、空のテーブルでもスキーマ全体を照合する */
async function buildFromSnapshot(
  options: BuildIcebergOptions | BuildIcebergJsonOptions,
  fields: readonly IcebergFieldDefinition[],
): Promise<IcebergTableData> {
  const record = options.snapshot.records.get(options.table);
  if (record === undefined) {
    throw new Error(`missing snapshot catalog record: table=${options.table}`);
  }
  const schema = resolvedSchemaOfMetadata(record.metadataBytes, "reject");
  if (schema === undefined) {
    throw new SchemaMismatchError(options.table);
  }
  if (!(await matchesIcebergSchema(record, fields))) {
    throw new SchemaMismatchError(options.table);
  }
  if ("jsonSchema" in options) {
    const shredding = ensureShreddingMatches(record, options.jsonSchema, options.properties);
    return buildIcebergFromFields({
      ...options,
      ...schema,
      properties: { ...options.properties, ...shredding },
    });
  }
  return buildIcebergFromFields({ ...options, ...schema });
}

/** スカラーカラムのテーブルから Iceberg v3 のメタデータを組み立てる */
export function buildIcebergTable(options: BuildIcebergOptions): Promise<IcebergTableData> {
  return buildFromSnapshot(options, fieldsOf(options.schema));
}

/** JSON テーブルから Iceberg v3 のメタデータを組み立てる */
export function buildIcebergJsonTable(options: BuildIcebergJsonOptions): Promise<IcebergTableData> {
  return buildFromSnapshot(options, fieldsForJson(options.jsonSchema));
}

/** 削除した版に残るファイルを、新しい来歴でカタログの形に組み直す */
function liveCatalogFileOf(
  file: IcebergCatalogDataFile,
  origin: {
    readonly firstRowId: bigint;
    readonly addedSnapshotId: number;
    readonly dataSequenceNumber: number;
  },
): IcebergCatalogDataFile {
  return {
    path: file.path,
    relativePath: file.relativePath,
    sizeInBytes: file.sizeInBytes,
    recordCount: file.recordCount,
    firstRowId: origin.firstRowId.toString(),
    ...(file.partitionStartMs === undefined ? {} : { partitionStartMs: file.partitionStartMs }),
    ...(file.statistics === undefined ? {} : { statistics: file.statistics }),
    ...(file.splitOffsets === undefined ? {} : { splitOffsets: file.splitOffsets }),
    addedSnapshotId: origin.addedSnapshotId,
    dataSequenceNumber: origin.dataSequenceNumber,
  };
}

/** OPFS にファイルを書く */
export async function writeIcebergFile(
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

/** OPFS からファイルを読む */
export async function readIcebergFile(
  storeDirectory: string,
  relativePath: string,
): Promise<Uint8Array> {
  const parts = [storeDirectory, ...relativePath.split("/")];
  const name = parts.pop();
  if (name === undefined) {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await navigator.storage.getDirectory();
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part);
  }
  const handle = await directory.getFileHandle(name);
  const file = await handle.getFile();
  return new Uint8Array(await file.arrayBuffer());
}

/** パスの最後の要素をファイル名として返す */
function fileNameOf(path: string): string {
  const name = path.split("/").at(-1);
  if (name === undefined || name === "") {
    throw new Error(`invalid path: path=${JSON.stringify(path)}`);
  }
  return name;
}

/**
 * セグメントの行数を、Parquet の Footer から読む
 *
 * エンジンが行数を持たないセグメント (再起動の復旧で読み込んだもの) に使う。
 */
export async function readRecordCountOf(
  storeDirectory: string,
  segment: SegmentInfo,
  encryption?: CryptoKey,
): Promise<bigint> {
  const file = await readStoreFile(storeDirectory, segment.path);
  const source = encryption === undefined ? file : await decryptParquet(file, encryption);
  const footer = await readParquetFooter(source);
  return BigInt(footer.numRows);
}

/** OPFS からファイルを読む */
async function readStoreFile(storeDirectory: string, relativePath: string): Promise<File> {
  const parts = [storeDirectory, ...relativePath.split("/")];
  const name = parts.pop();
  if (name === undefined) {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await navigator.storage.getDirectory();
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part);
  }
  const handle = await directory.getFileHandle(name);
  const file = await handle.getFile();
  return file;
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
  // spec を変えたテーブルでは、manifest が spec ごとに分かれる。すべて書き出す
  for (const manifest of table.manifests) {
    await writeIcebergFile(
      storeDirectory,
      `${directory}/${fileNameOf(manifest.path)}`,
      manifest.bytes,
    );
  }
  await writeIcebergFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.manifestListPath)}`,
    table.manifestListBytes,
  );
  for (const manifest of table.deleteManifests) {
    await writeIcebergFile(
      storeDirectory,
      `${directory}/${fileNameOf(manifest.path)}`,
      manifest.bytes,
    );
  }
  await writeIcebergFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.metadataPath)}`,
    table.metadataBytes,
  );
  await writeIcebergFile(
    storeDirectory,
    `${directory}/${fileNameOf(table.versionHintPath)}`,
    new TextEncoder().encode(table.versionHint),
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
      ...table.manifests.map((manifest) => manifest.path),
      ...table.deleteManifests.map((manifest) => manifest.path),
      ...(table.deleteFiles ?? []).map((file) => `opfs://${file.puffinRelativePath}`),
      ...table.dataFiles.map((file) => file.path),
      table.versionHintPath,
    ],
  };
}

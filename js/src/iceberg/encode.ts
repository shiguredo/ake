// Iceberg の生成に必要な情報を、スナップショット単位で Rust へ渡す。
// バイト列と行 ID は Wasm から型付き配列で取り出し、JS の number を経由させない。

import { jsonColumnsOf } from "../json.ts";
import type { JsonSchema } from "../json_types.ts";
import { normalizePartition } from "../partition.ts";
import { resolvedFieldsOf } from "../schema.ts";
import type { PartitionSpec, TableFieldIds, ValueType } from "../schema.ts";
import { callInitializedWasm, fieldIdArray } from "../wasm.ts";
import { icebergSchemaMatches, icebergSnapshot, planParquetPushFile } from "../wasm/ake_wasm.js";
import { ensurePackagedWasm } from "../wasm_loader.ts";
import type { CatalogColumnStatistics, CatalogRecord } from "./catalog.ts";

/** Iceberg v3 以外のメタデータを読んだときに、Rust が返すメッセージの先頭 */
const UNSUPPORTED_VERSION_PREFIX = "unsupported iceberg format version: expected=3, actual=";

/** Iceberg v3 以外のメタデータを読んだ */
export class UnsupportedFormatError extends Error {
  constructor(actual: unknown) {
    super(`${UNSUPPORTED_VERSION_PREFIX}${String(actual)}`);
    this.name = "UnsupportedFormatError";
  }
}

/** 登録とスキーマ照合に使う、JSON テーブルにも対応したカラム定義 */
export interface IcebergFieldDefinition {
  readonly name: string;
  readonly type: ValueType | "timestamp" | "variant";
  readonly nullable: boolean;
  /** 登録時のスキーマ照合では ID がまだないことがある */
  readonly id?: number;
}

/** 書き出す時点では JSON の payload を含む全カラムに ID がある */
export type ResolvedIcebergField = IcebergFieldDefinition & { readonly id: number };

/** エンジンまたは対象版のカタログが確定した、合成カラムを含むスキーマ */
export interface ResolvedIcebergSchema {
  readonly fields: readonly ResolvedIcebergField[];
  readonly partitionColumnId: number;
}

export function resolvedSchemaOf(
  fields: readonly IcebergFieldDefinition[],
  ids: TableFieldIds,
): ResolvedIcebergSchema {
  return { fields: resolvedFieldsOf(fields, ids), partitionColumnId: ids.partitionColumnId };
}

/** 型付きのカラムに加え、JSON 全体が入る VARIANT カラムの定義を渡す */
export function fieldsForJson(schema: JsonSchema): IcebergFieldDefinition[] {
  const fields = jsonColumnsOf(schema).map(({ name, type, nullable }): IcebergFieldDefinition => ({
    name,
    type:
      type === "timestampRfc3339" ||
      type === "timestampUnixSeconds" ||
      type === "timestampUnixMilliseconds"
        ? "timestamp"
        : type,
    nullable,
  }));
  fields.push({ name: schema.payload, type: "variant", nullable: false });
  return fields;
}

/** Wasm に渡すファイルの情報。行数とバイト数は桁落ちしない 10 進文字列で渡す */
export interface FileForEncoding {
  readonly relativePath: string;
  readonly sizeInBytes: string;
  readonly recordCount: string;
  readonly firstRowId?: string;
  readonly statistics?: CatalogColumnStatistics;
  readonly splitOffsets?: readonly string[];
  readonly rewritten?: boolean;
  readonly addedSnapshotId?: number;
  readonly dataSequenceNumber?: number;
  readonly deleted?: boolean;
}

/** Wasm に渡す削除ベクターの情報。64 bit の値は 10 進文字列で渡す */
export interface DeleteFileForEncoding {
  readonly relativePath: string;
  readonly sizeInBytes: string;
  readonly referencedDataFile: string;
  readonly contentOffset: string;
  readonly contentSizeInBytes: string;
  readonly cardinality: string;
  readonly partitionStartMs: string;
  readonly addedSnapshotId?: string;
  readonly dataSequenceNumber?: string;
}

/** 外したコンパクション入力の集計 */
export interface ReplacedFileTotals {
  readonly fileCount: number;
  readonly rowCount: bigint;
  readonly fileSize: bigint;
}

/** Wasm の生成処理に渡す、現在と保持中の版の情報 */
interface SnapshotOptions {
  readonly directory: string;
  /** Iceberg のメタデータに書くストアの場所。省略した場合は OPFS の場所 */
  readonly storePath?: string;
  /** メタデータと manifest に書くスキーマ ID。省略した場合はスキーマから計算する */
  readonly schemaId?: number;
  /** 単一の partition spec の field ID。省略した場合は Ake の既定値から採番する */
  readonly partitionFieldIds?: readonly number[];
  readonly table: string;
  readonly version: number;
  readonly operation: "append" | "replace" | "delete";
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
  readonly files: readonly FileForEncoding[];
  readonly deletedFiles?: readonly FileForEncoding[];
  readonly deleteFiles?: readonly DeleteFileForEncoding[];
  readonly tableUuid?: string;
  readonly nextRowId?: bigint;
  /** 前の版の manifest list のエントリー。リモートの manifest を引き継ぐときに使う */
  readonly previousManifests?: string;
  readonly retained?: readonly CatalogRecord[];
  readonly replaced?: ReplacedFileTotals;
  /** metadata.json の properties に、名前の対応表に加えて書く値 */
  readonly properties?: Readonly<Record<string, string>>;
}

// 保守処理に限って、直前の版からスキーマ全体を引き継ぐ。新規の採番はここでは行わない。
export type EncodeIcebergOptions = SnapshotOptions &
  (
    | (ResolvedIcebergSchema & { readonly previous?: CatalogRecord })
    | {
        readonly previous: CatalogRecord;
        readonly operation: "delete" | "replace";
        readonly fields?: never;
        readonly partitionColumnId?: never;
      }
  );

/** Wasm で生成した、読み手へ公開する 3 ファイルの情報 */
export interface EncodedIcebergSnapshot {
  readonly tablePath: string;
  readonly metadataPath: string;
  readonly manifestListPath: string;
  readonly manifestPath: string;
  /** 新しく書いたデータ manifest のパスとバイト列。spec ID の昇順に並ぶ */
  readonly manifests: readonly { readonly path: string; readonly bytes: Uint8Array }[];
  /** カタログを持たない読み手が最新版を解決するための hint の場所 */
  readonly versionHintPath: string;
  /** hint の内容。版番号だけで、改行を含めない */
  readonly versionHint: string;
  readonly metadataBytes: Uint8Array;
  readonly manifestListBytes: Uint8Array;
  readonly manifestBytes: Uint8Array;
  readonly deleteManifestPath: string | undefined;
  readonly deleteManifestBytes: Uint8Array | undefined;
  /** 新しく書いた削除 manifest のパスとバイト列。spec ID の昇順に並ぶ */
  readonly deleteManifests: readonly { readonly path: string; readonly bytes: Uint8Array }[];
  /** 残るファイルごとに、先頭の行 ID、追加時のスナップショット ID、sequence number を持つ */
  readonly fileOrigins: BigInt64Array;
  /** この版の manifest list のエントリー。次の版へ引き継ぐ */
  readonly manifestEntriesJson: string;
  /** この版の manifest list が参照する manifest のパス */
  readonly manifestPaths: readonly string[];
}

/** 0 でない安全な整数のスナップショット ID を作る */
function randomSnapshotId(): number {
  const values = crypto.getRandomValues(new Uint32Array(2));
  const high = (values[0] ?? 0) % 2 ** 21;
  const low = values[1] ?? 0;
  return high * 2 ** 32 + low || 1;
}

/** Rust が検出した形式の非対応を、ストアの公開エラー型へ戻す */
function callIceberg<Result>(body: () => Result): Result {
  try {
    return callInitializedWasm(body);
  } catch (error) {
    if (error instanceof Error && error.message.startsWith(UNSUPPORTED_VERSION_PREFIX)) {
      throw new UnsupportedFormatError(error.message.slice(UNSUPPORTED_VERSION_PREFIX.length));
    }
    throw error;
  }
}

/** カタログにある定義と、登録する Parquet のカラム定義を照合する */
export async function matchesIcebergSchema(
  record: CatalogRecord,
  fields: readonly IcebergFieldDefinition[],
): Promise<boolean> {
  await ensurePackagedWasm();
  const metadata = new TextDecoder().decode(record.metadataBytes);
  const definitions = JSON.stringify(fields);
  return callIceberg(() => icebergSchemaMatches(metadata, definitions));
}

/**
 * 列 ID の変換と行リネージの除去を Footer の情報だけで計画する
 *
 * `dataEnd` は元の Footer の開始位置。元のファイルを送れる場合は undefined を返す。
 * それ以外では、残す半開区間の開始位置と終了位置を交互に並べた配列と、
 * 連結後のオフセットを使った Footer メタデータを返す。
 */
export async function planParquetForPush(
  metadata: Uint8Array,
  dataEnd: bigint,
  fromIds: readonly number[],
  toIds: readonly number[],
): Promise<{ readonly metadata: Uint8Array; readonly ranges: BigUint64Array } | undefined> {
  await ensurePackagedWasm();
  return callIceberg(() => {
    const plan = planParquetPushFile(metadata, dataEnd, fieldIdArray(fromIds), fieldIdArray(toIds));
    if (plan === undefined) {
      return;
    }
    try {
      return { metadata: plan.takeMetadata(), ranges: plan.takeRanges() };
    } finally {
      plan.free();
    }
  });
}

/** Iceberg v3 の生成を 1 回で依頼し、公開前に Wasm の作業領域を解放する */
export async function encodeIcebergSnapshot(
  options: EncodeIcebergOptions,
): Promise<EncodedIcebergSnapshot> {
  await ensurePackagedWasm();
  const snapshotId = randomSnapshotId();
  const decoder = new TextDecoder();
  const request = {
    storePath: options.storePath ?? `opfs://${options.directory}`,
    schemaId: options.schemaId,
    partitionColumnId: options.partitionColumnId,
    partitionFieldIds: options.partitionFieldIds,
    table: options.table,
    tableUuid:
      options.previous === undefined ? (options.tableUuid ?? crypto.randomUUID()) : undefined,
    fields: options.fields,
    version: options.version,
    timestampMs: Date.now(),
    snapshotId,
    operation: options.operation,
    // spec の履歴を渡す。省略した場合は、現在のパーティションの指定だけの履歴になる
    partitionSpecs: (options.partitions ?? [options.partition]).map((spec, specId) => ({
      specId,
      fields: normalizePartition(spec),
    })),
    defaultSpecId:
      options.defaultSpecId ??
      (options.partitions === undefined ? 0 : options.partitions.length - 1),
    files: [...options.files, ...(options.deletedFiles ?? [])],
    deleteFiles: options.deleteFiles,
    // 前の版の manifest list のエントリーを、そのまま次の版へ引き継ぐ
    previousManifests: options.previousManifests ?? options.previous?.manifestsJson ?? "[]",
    properties: JSON.stringify(options.properties ?? {}),
    nextRowId: options.nextRowId?.toString(),
    // 保持版を JS で JSON として読んで作り直すと、64 bit の行 ID が丸められる。
    previousMetadata:
      options.previous === undefined ? undefined : decoder.decode(options.previous.metadataBytes),
    retainedVersions: options.retained?.map((record) => ({
      metadata: decoder.decode(record.metadataBytes),
      metadataPath: record.metadataPath,
      manifestListPath: record.manifestListPath,
    })),
    replaced:
      options.replaced === undefined
        ? undefined
        : {
            fileCount: options.replaced.fileCount,
            rowCount: options.replaced.rowCount.toString(),
            fileSize: options.replaced.fileSize.toString(),
          },
  };
  const json = JSON.stringify(request);
  const markers = crypto.getRandomValues(new Uint8Array(32));
  return callIceberg(() => {
    const artifacts = icebergSnapshot(json, markers);
    try {
      const [tablePath, metadataPath, manifestListPath, manifestPath] = artifacts.paths();
      if (
        tablePath === undefined ||
        metadataPath === undefined ||
        manifestListPath === undefined ||
        manifestPath === undefined
      ) {
        throw new Error("iceberg snapshot has missing artifact paths");
      }
      // spec ごとに分かれた manifest を、パスとバイト列の組として取り出す
      const manifests = artifacts.writtenManifestPaths().map((path, index) => ({
        path,
        bytes: artifacts.takeWrittenManifest(index),
      }));
      const deleteManifests = artifacts
        .writtenDeleteManifestPaths()
        .map((deleteManifestPath, index) => ({
          path: deleteManifestPath,
          bytes: artifacts.takeWrittenDeleteManifest(index),
        }));
      const [firstManifest] = manifests;
      const [firstDeleteManifest] = deleteManifests;
      return {
        tablePath,
        metadataPath,
        manifestListPath,
        manifestPath,
        manifests,
        versionHintPath: artifacts.versionHintPath(),
        versionHint: artifacts.versionHint(),
        metadataBytes: artifacts.takeMetadata(),
        manifestListBytes: artifacts.takeManifestList(),
        manifestBytes: firstManifest?.bytes ?? artifacts.takeManifest(),
        deleteManifestPath: firstDeleteManifest?.path ?? artifacts.deleteManifestPath(),
        deleteManifestBytes: firstDeleteManifest?.bytes ?? artifacts.takeDeleteManifest(),
        deleteManifests,
        fileOrigins: artifacts.takeFileOrigins(),
        manifestEntriesJson: artifacts.manifests(),
        manifestPaths: artifacts.manifestPaths(),
      };
    } finally {
      artifacts.free();
    }
  });
}

/** Wasm が返した、残るファイル 1 つの来歴を読む */
export function originOf(
  origins: BigInt64Array,
  index: number,
): {
  readonly firstRowId: bigint;
  readonly addedSnapshotId: number;
  readonly dataSequenceNumber: number;
} {
  const offset = index * 3;
  const firstRowId = origins[offset];
  const addedSnapshotId = Number(origins[offset + 1]);
  const dataSequenceNumber = Number(origins[offset + 2]);
  if (
    firstRowId === undefined ||
    firstRowId < 0n ||
    !Number.isSafeInteger(addedSnapshotId) ||
    !Number.isSafeInteger(dataSequenceNumber)
  ) {
    throw new Error(`invalid iceberg file lineage: index=${index}`);
  }
  return { firstRowId, addedSnapshotId, dataSequenceNumber };
}

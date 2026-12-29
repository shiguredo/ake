// IndexedDB を Iceberg のカタログとして使う実装。
//
// Iceberg の metadata.json、manifest list、manifest を IndexedDB に置き、
// スナップショットの公開を IndexedDB のトランザクションで行う。metadata は OPFS に
// 書かないため、Parquet の File と metadata の bytes を DuckDB などの仮想ファイル
// システムへ直接登録できる。
//
// テーブルごとに現在のスナップショットを tables に、バージョンごとのスナップショットを
// snapshots に保存する。削除が確定したファイルは、OPFS の削除が済むまで retired-files に残す。

import { normalizePartitionHistory } from "../partition.ts";
import type { PartitionHistory, PartitionSpec } from "../partition.ts";
import type { IcebergTableData } from "./export.ts";

/** IndexedDB に保存するデータファイル 1 つ分の情報 */
export interface IcebergCatalogDataFile {
  /** Iceberg のメタデータに書く場所 */
  readonly path: string;
  /** ストアのディレクトリからの相対パス */
  readonly relativePath: string;
  /** ファイルのバイト数。IndexedDB で扱いやすいよう文字列にする */
  readonly sizeInBytes: string;
  /** ファイルの行数。IndexedDB で扱いやすいよう文字列にする */
  readonly recordCount: string;
  /** ファイルの先頭の行に割り当てた row ID。古い記録にはない */
  readonly firstRowId?: string;
  /** パーティションの開始時刻 (エポックミリ秒)。古い記録にはない */
  readonly partitionStartMs?: number;
  /** カラムの統計情報。古い記録にはない */
  readonly statistics?: CatalogColumnStatistics;
  /** Parquet の行グループの開始オフセット。古い記録にはない */
  readonly splitOffsets?: readonly string[];
  /** ファイルが追加されたスナップショットの ID。古い記録にはない */
  readonly addedSnapshotId?: number;
  /** ファイルが追加されたときの sequence number。古い記録にはない */
  readonly dataSequenceNumber?: number;
}

/** IndexedDB に保存する、削除ベクター 1 つ分の情報 */
export interface CatalogDeleteFile {
  /** Iceberg のメタデータに書く場所。opfs:// で始まる */
  readonly puffinPath: string;
  /** Puffin ファイルの、ストアのディレクトリからの相対パス */
  readonly puffinRelativePath: string;
  /** Puffin ファイルのバイト数 */
  readonly puffinSizeInBytes: string;
  /** 削除ベクターが参照するデータファイルの、相対パス */
  readonly referencedDataFile: string;
  /** Puffin ファイル内での削除ベクターの開始オフセット */
  readonly contentOffset: string;
  /** Puffin ファイル内での削除ベクターの長さ */
  readonly contentSizeInBytes: string;
  /** 削除する行数 */
  readonly cardinality: string;
  /** 参照するデータファイルのパーティション開始時刻 */
  readonly partitionStartMs: number;
  /** 削除ベクターが追加されたスナップショットの ID。古い記録にはない */
  readonly addedSnapshotId?: number;
  /** 削除ベクターが追加されたときの sequence number。古い記録にはない */
  readonly dataSequenceNumber?: number;
  /**
   * このスナップショットで新しく作った削除ベクターかどうか
   *
   * カタログへ保存するときには外し、次回以降は既存の削除ベクターとして扱う。
   */
  readonly newlyAdded?: boolean;
}

/** IndexedDB に保存する、データファイルのカラム統計。キーは field ID の文字列 */
export interface CatalogColumnStatistics {
  readonly columnSizes?: Readonly<Record<string, string>>;
  readonly valueCounts?: Readonly<Record<string, string>>;
  readonly nullValueCounts?: Readonly<Record<string, string>>;
  readonly lowerBounds?: Readonly<Record<string, string>>;
  readonly upperBounds?: Readonly<Record<string, string>>;
}

/** Parquet の Footer から取り出した、Iceberg の field ID ごとのカラム統計 */
export interface ManifestColumnStatistics {
  readonly columnSizes: ReadonlyMap<number, bigint>;
  readonly valueCounts: ReadonlyMap<number, bigint>;
  readonly nullValueCounts: ReadonlyMap<number, bigint>;
  readonly lowerBounds: ReadonlyMap<number, Uint8Array>;
  readonly upperBounds: ReadonlyMap<number, Uint8Array>;
}

/** 数値の map を、IndexedDB に保存できるオブジェクトにする */
function longMapToRecord(
  map: ReadonlyMap<number, bigint> | undefined,
): Record<string, string> | undefined {
  if (map === undefined || map.size === 0) {
    return undefined;
  }
  const record: Record<string, string> = {};
  for (const [key, value] of map) {
    record[String(key)] = value.toString();
  }
  return record;
}

/** バイト列の map を、IndexedDB に保存できるオブジェクトにする */
function bytesMapToRecord(
  map: ReadonlyMap<number, Uint8Array> | undefined,
): Record<string, string> | undefined {
  if (map === undefined || map.size === 0) {
    return undefined;
  }
  const record: Record<string, string> = {};
  for (const [key, value] of map) {
    record[String(key)] = hexOfBytes(value);
  }
  return record;
}

/** バイト列を 16 進数にする */
function hexOfBytes(bytes: Uint8Array): string {
  let text = "";
  for (const byte of bytes) {
    text += byte.toString(16).padStart(2, "0");
  }
  return text;
}

/** 16 進数をバイト列にする */
function bytesOfHex(text: string): Uint8Array {
  const bytes = new Uint8Array(text.length / 2);
  for (let index = 0; index < bytes.length; index += 1) {
    bytes[index] = Number.parseInt(text.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
}

/** 統計情報を、IndexedDB に保存する形へ変換する */
export function toCatalogStatistics(statistics: ManifestColumnStatistics): CatalogColumnStatistics {
  const columnSizes = longMapToRecord(statistics.columnSizes);
  const valueCounts = longMapToRecord(statistics.valueCounts);
  const nullValueCounts = longMapToRecord(statistics.nullValueCounts);
  const lowerBounds = bytesMapToRecord(statistics.lowerBounds);
  const upperBounds = bytesMapToRecord(statistics.upperBounds);
  return {
    ...(columnSizes === undefined ? {} : { columnSizes }),
    ...(valueCounts === undefined ? {} : { valueCounts }),
    ...(nullValueCounts === undefined ? {} : { nullValueCounts }),
    ...(lowerBounds === undefined ? {} : { lowerBounds }),
    ...(upperBounds === undefined ? {} : { upperBounds }),
  };
}

/** IndexedDB に保存した統計情報を、manifest に書く形へ戻す */
export function fromCatalogStatistics(
  statistics: CatalogColumnStatistics,
): ManifestColumnStatistics {
  return {
    columnSizes: longRecordToMap(statistics.columnSizes),
    valueCounts: longRecordToMap(statistics.valueCounts),
    nullValueCounts: longRecordToMap(statistics.nullValueCounts),
    lowerBounds: bytesRecordToMap(statistics.lowerBounds),
    upperBounds: bytesRecordToMap(statistics.upperBounds),
  };
}

/** 数値の map を戻す */
function longRecordToMap(
  record: Readonly<Record<string, string>> | undefined,
): Map<number, bigint> {
  const map = new Map<number, bigint>();
  for (const [key, value] of Object.entries(record ?? {})) {
    map.set(Number(key), BigInt(value));
  }
  return map;
}

/** バイト列の map を戻す */
function bytesRecordToMap(
  record: Readonly<Record<string, string>> | undefined,
): Map<number, Uint8Array> {
  const map = new Map<number, Uint8Array>();
  for (const [key, value] of Object.entries(record ?? {})) {
    map.set(Number(key), bytesOfHex(value));
  }
  return map;
}

/** IndexedDB に保存するテーブル 1 つ分の情報 */
export interface CatalogRecord {
  /** テーブルの名前。オブジェクトストアのキーである */
  readonly table: string;
  /** メタデータのバージョン */
  readonly version: number;
  /** テーブルの場所 */
  readonly tablePath: string;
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
  /** manifest list が参照するデータ manifest のエントリー。JSON のテキスト */
  readonly manifestsJson?: string;
  /** manifest list が参照する manifest のパスごとの内容 */
  readonly manifestBytesByPath?: Readonly<Record<string, Uint8Array>>;
  /** データファイルの一覧 */
  readonly dataFiles: readonly IcebergCatalogDataFile[];
  /** 削除 manifest の相対パス。削除ベクターが無い場合はない */
  readonly deleteManifestPath?: string;
  /** 削除 manifest のバイト列。削除ベクターが無い場合はない */
  readonly deleteManifestBytes?: Uint8Array;
  /** このスナップショットの削除ベクター */
  readonly deleteFiles?: readonly CatalogDeleteFile[];
}

/**
 * 容量で落としたが、まだエンジンにセグメントが残っている時間ウィンドウ
 *
 * タブ間と再起動をまたいで共有するため、カタログの configuration に保存する。
 * 容量で落としたときに publishMaintenance と同じトランザクションで記録し、commit の
 * 2 回目の期限判定でセグメントを削除待ちにした後に消す。再起動で時計が戻り、再び追記
 * できる場合は、起動時に復旧したファイルの削除待ちに置き換える。どちらも更新に失敗した
 * 場合は記録が残るため、再試行できる。
 */
export interface RetiredCapacityWindow {
  /** ウィンドウが属するテーブル */
  readonly table: string;
  /** パーティションが使う partition spec の ID */
  readonly specId: number;
  /** 時間 transform のウィンドウの開始時刻 (エポックミリ秒) */
  readonly startMs: number;
}

/** 保存した partition spec の履歴を検証して返す。壊れている場合は undefined を返す */
export function storedPartitionHistoryOf(value: unknown): PartitionHistory | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  const specs: unknown = Reflect.get(value, "specs");
  const currentSpecId: unknown = Reflect.get(value, "currentSpecId");
  if (!Array.isArray(specs) || typeof currentSpecId !== "number") {
    return undefined;
  }
  try {
    const history = normalizePartitionHistory(specs as readonly PartitionSpec[], currentSpecId);
    for (const spec of history.specs) {
      for (const field of spec) {
        if (field.column !== undefined && typeof field.column !== "string") {
          return undefined;
        }
      }
    }
    return history;
  } catch {
    return undefined;
  }
}

/** 保存したテーブル名の集合を検証して返す */
function tableNamesOf(value: unknown, label: string): readonly string[] {
  if (value === undefined) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new TypeError(`invalid ${label} in iceberg catalog`);
  }
  const tables: string[] = [];
  for (const table of value) {
    if (typeof table !== "string" || table === "") {
      throw new TypeError(`invalid ${label} in iceberg catalog`);
    }
    tables.push(table);
  }
  return tables;
}

/** 保存した、配置履歴を証明できないテーブル名を検証して返す */
export function unverifiedPartitionTablesOf(value: unknown): readonly string[] {
  return tableNamesOf(value, "unverified partition histories");
}

/** 保存した、初回公開前に期限切れで除いたテーブル名を検証して返す */
export function expiredBeforeFirstPublicationTablesOf(value: unknown): readonly string[] {
  return tableNamesOf(value, "expired before first publication");
}

/**
 * 容量で落としたウィンドウの保存値を検証して返す
 *
 * 保存されていない場合は空の配列を返す。壊れた記録は、データを早く消さないよう拒否する。
 */
export function retiredCapacityWindowsOf(value: unknown): RetiredCapacityWindow[] {
  if (value === undefined) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new TypeError(
      `invalid retired capacity windows in iceberg catalog: expected an array, actual=${typeof value}`,
    );
  }
  const windows: RetiredCapacityWindow[] = [];
  for (const [index, entry] of value.entries()) {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, expected an object, actual=${typeof entry}`,
      );
    }
    const table: unknown = Reflect.get(entry, "table");
    const specId: unknown = Reflect.get(entry, "specId");
    const startMs: unknown = Reflect.get(entry, "startMs");
    if (typeof table !== "string") {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, field=table, expected=a string, actual=${typeof table}`,
      );
    }
    if (typeof specId !== "number") {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, field=specId, expected=a non-negative safe integer, actual=${typeof specId}`,
      );
    }
    if (!Number.isSafeInteger(specId) || specId < 0) {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, field=specId, expected=a non-negative safe integer, actual=${specId}`,
      );
    }
    if (typeof startMs !== "number") {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, field=startMs, expected=a non-negative safe integer, actual=${typeof startMs}`,
      );
    }
    if (!Number.isSafeInteger(startMs) || startMs < 0) {
      throw new TypeError(
        `invalid retired capacity windows in iceberg catalog: index=${index}, field=startMs, expected=a non-negative safe integer, actual=${startMs}`,
      );
    }
    windows.push({ table, specId, startMs });
  }
  return windows;
}

/** メタデータの JSON を復号する */
const metadataDecoder = new TextDecoder();

/**
 * カタログのレコードから、メタデータを最後に更新した時刻を返す
 *
 * Iceberg の表記は `last-updated-ms` であり、そのスナップショットを公開した時刻である。
 */
export function lastUpdatedMsOf(record: CatalogRecord): number {
  const parsed: unknown = JSON.parse(metadataDecoder.decode(record.metadataBytes));
  if (typeof parsed !== "object" || parsed === null) {
    throw new Error(
      `iceberg metadata is not an object: table=${record.table}, version=${record.version}`,
    );
  }
  const value: unknown = Reflect.get(parsed, "last-updated-ms");
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new TypeError(
      `iceberg metadata has no last-updated-ms: table=${record.table}, version=${record.version}`,
    );
  }
  return value;
}

/** 次の版へ引き継ぐ、manifest のパスごとの内容を集める */
function manifestBytesOf(table: IcebergTableData): Readonly<Record<string, Uint8Array>> {
  const candidates: Record<string, Uint8Array> = { ...table.previousManifestBytes };
  // spec を変えたテーブルでは、データ manifest も削除 manifest も spec ごとに分かれる
  for (const manifest of table.manifests) {
    candidates[manifest.path] = manifest.bytes;
  }
  for (const manifest of table.deleteManifests) {
    candidates[manifest.path] = manifest.bytes;
  }
  // 古い呼び出し側が単数形の manifest だけを渡した場合にも対応する
  candidates[table.manifestPath] = table.manifestBytes;
  if (table.deleteManifestPath !== undefined && table.deleteManifestBytes !== undefined) {
    candidates[table.deleteManifestPath] = table.deleteManifestBytes;
  }
  // 前の版の manifest のうち、新しい manifest list が参照しないものは引き継がない
  const bytes: Record<string, Uint8Array> = {};
  for (const path of table.manifestPaths) {
    const data = candidates[path];
    if (data === undefined) {
      throw new Error(`manifest bytes are missing: path=${path}`);
    }
    bytes[path] = data;
  }
  return bytes;
}

export function toIcebergCatalogRecord(table: IcebergTableData): CatalogRecord {
  return {
    table: table.tablePath.split("/").at(-1) ?? "",
    version: table.version,
    tablePath: table.tablePath,
    metadataPath: table.metadataPath,
    manifestListPath: table.manifestListPath,
    manifestPath: table.manifestPath,
    versionHintPath: table.versionHintPath,
    versionHint: table.versionHint,
    metadataBytes: table.metadataBytes,
    manifestListBytes: table.manifestListBytes,
    manifestBytes: table.manifestBytes,
    manifestsJson: table.manifestEntriesJson,
    manifestBytesByPath: manifestBytesOf(table),
    ...(table.deleteManifestPath === undefined
      ? {}
      : { deleteManifestPath: table.deleteManifestPath }),
    ...(table.deleteManifestBytes === undefined
      ? {}
      : { deleteManifestBytes: table.deleteManifestBytes }),
    ...(table.deleteFiles === undefined
      ? {}
      : {
          deleteFiles: table.deleteFiles.map(({ newlyAdded: _newlyAdded, ...file }) => file),
        }),
    dataFiles: table.dataFiles.map((file) => ({
      path: file.path,
      relativePath: file.relativePath,
      sizeInBytes: file.sizeInBytes.toString(),
      recordCount: file.recordCount.toString(),
      firstRowId: file.firstRowId.toString(),
      partitionStartMs: file.partitionStartMs,
      ...(file.statistics === undefined
        ? {}
        : { statistics: toCatalogStatistics(file.statistics) }),
      splitOffsets: file.splitOffsets,
      addedSnapshotId: file.addedSnapshotId,
      dataSequenceNumber: file.dataSequenceNumber,
    })),
  };
}

/** IndexedDB に保存するときの、スナップショットの識別子を持つレコード */
interface StoredCatalogRecord extends CatalogRecord {
  /** テーブル名とバージョンから作る識別子 */
  readonly id: string;
}

/** カタログのレコードに、スナップショットの識別子を付ける */
function toStoredRecord(record: CatalogRecord): StoredCatalogRecord {
  return { ...record, id: `${record.table}@${record.version}` };
}

/** IndexedDB のトランザクションの完了を待つ */
function transactionDone(transaction: IDBTransaction): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  transaction.addEventListener(
    "complete",
    () => {
      resolve();
    },
    { once: true },
  );
  transaction.addEventListener(
    "error",
    () => {
      reject(transaction.error ?? new Error("indexeddb transaction failed"));
    },
    { once: true },
  );
  transaction.addEventListener(
    "abort",
    () => {
      reject(transaction.error ?? new Error("indexeddb transaction aborted"));
    },
    { once: true },
  );
  return promise;
}

/** IndexedDB のリクエストの結果を待つ */
function requestResult<Value>(request: IDBRequest<Value>): Promise<Value> {
  const { promise, resolve, reject } = Promise.withResolvers<Value>();
  request.addEventListener(
    "success",
    () => {
      resolve(request.result);
    },
    { once: true },
  );
  request.addEventListener(
    "error",
    () => {
      reject(request.error ?? new Error("indexeddb request failed"));
    },
    { once: true },
  );
  return promise;
}

/**
 * IndexedDB のデータベースを開く
 *
 * ほかのタブが古い接続を閉じるまで待ち続けると、どちらのタブも進めなくなる。
 * 更新が妨げられている場合は、待たずにエラーにする。
 */
function openDatabase(request: IDBOpenDBRequest, name: string): Promise<IDBDatabase> {
  const { promise, resolve, reject } = Promise.withResolvers<IDBDatabase>();
  let settled = false;
  request.addEventListener(
    "success",
    () => {
      const database = request.result;
      if (settled) {
        // 待つのをやめた後に開けた接続は使わないため、そのまま閉じる
        database.close();
        return;
      }
      settled = true;
      resolve(database);
    },
    { once: true },
  );
  request.addEventListener(
    "error",
    () => {
      settled = true;
      reject(request.error ?? new Error(`indexeddb open failed: name=${name}`));
    },
    { once: true },
  );
  request.addEventListener(
    "blocked",
    () => {
      settled = true;
      reject(new Error(`indexeddb open is blocked by another connection: name=${name}`));
    },
    { once: true },
  );
  return promise;
}

/** カタログの保存形式の版。オブジェクトストアの構成を変えたら上げる */
export const CATALOG_VERSION = 4;

/** IndexedDB から読んだ値が、カタログのレコードかどうかを判定する */
function isCatalogRecord(value: unknown): value is CatalogRecord {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const table: unknown = Reflect.get(value, "table");
  const version: unknown = Reflect.get(value, "version");
  const metadataBytes: unknown = Reflect.get(value, "metadataBytes");
  const dataFiles: unknown = Reflect.get(value, "dataFiles");
  return (
    typeof table === "string" &&
    typeof version === "number" &&
    metadataBytes instanceof Uint8Array &&
    Array.isArray(dataFiles)
  );
}

/**
 * 古い記録に version-hint が無い場合、version と tablePath から補う
 *
 * hint を記録に持たせるようにする前のバージョンで保存したレコードは、この 2 つを
 * 持っていない。読み込みの境界で補い、呼び出し側は常に同じ形で扱えるようにする。
 */
export function withVersionHint(record: CatalogRecord): CatalogRecord {
  const hintPath: unknown = Reflect.get(record, "versionHintPath");
  const hint: unknown = Reflect.get(record, "versionHint");
  if (typeof hintPath === "string" && typeof hint === "string") {
    return record;
  }
  return {
    ...record,
    versionHintPath: `${record.tablePath}/metadata/version-hint.text`,
    versionHint: String(record.version),
  };
}

/** IndexedDB を使うカタログ */
export class IcebergCatalog {
  readonly #database: IDBDatabase;

  private constructor(database: IDBDatabase) {
    this.#database = database;
  }

  /** カタログの IndexedDB データベースを削除する */
  static delete(name: string): Promise<void> {
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const request = indexedDB.deleteDatabase(name);
    request.addEventListener(
      "success",
      () => {
        resolve();
      },
      { once: true },
    );
    request.addEventListener(
      "error",
      () => {
        reject(request.error ?? new Error("indexeddb delete failed"));
      },
      { once: true },
    );
    request.addEventListener(
      "blocked",
      () => {
        reject(new Error("indexeddb delete is blocked by an open connection"));
      },
      { once: true },
    );
    return promise;
  }

  /**
   * カタログを開く
   *
   * はじめて開くときは、テーブルを保存するオブジェクトストアを作る。
   */
  static async open(name: string, mode?: "existing" | "new"): Promise<IcebergCatalog> {
    const request = indexedDB.open(name, CATALOG_VERSION);
    let created = false;
    // 更新前の版。0 は新規作成、つまりカタログが無いことを表す。中断の理由を区別するために残す
    let previousVersion = 0;
    request.addEventListener(
      "upgradeneeded",
      (event) => {
        // 移行元が消失していても空のカタログを作らない。旧版の更新も通常の open に任せる。
        created = event.oldVersion === 0;
        previousVersion = event.oldVersion;
        if (mode === "existing" || (mode === "new" && !created)) {
          request.transaction?.abort();
          return;
        }
        const database = request.result;
        if (!database.objectStoreNames.contains("tables")) {
          database.createObjectStore("tables", { keyPath: "table" });
        }
        if (database.objectStoreNames.contains("snapshots")) {
          // v2 以前から更新した場合は、テーブル名の索引を追加する
          const store = request.transaction?.objectStore("snapshots");
          if (store !== undefined && !store.indexNames.contains("table")) {
            store.createIndex("table", "table");
          }
        } else {
          const store = database.createObjectStore("snapshots", { keyPath: "id" });
          store.createIndex("table", "table");
        }
        if (!database.objectStoreNames.contains("retired-files")) {
          database.createObjectStore("retired-files");
        }
        if (!database.objectStoreNames.contains("configuration")) {
          database.createObjectStore("configuration");
        }
      },
      { once: true },
    );
    const database = await openDatabase(request, name).catch(async (error: unknown) => {
      // より新しい版のカタログは、どの入口でも開けない。実際の版は、開き直さずに一覧から読む
      if (error instanceof DOMException && error.name === "VersionError") {
        const databases = await indexedDB.databases();
        const actual = databases.find((entry) => entry.name === name)?.version;
        throw new Error(
          `iceberg catalog was created by a newer Ake version: name=${name}, expected=${CATALOG_VERSION}, actual=${actual ?? "unknown"}; open the store with that Ake version`,
          { cause: error },
        );
      }
      if (mode !== "existing") {
        throw error;
      }
      // 移行元を開けなかった理由を分けて伝える。旧版と不在では、利用者が行うことが違う
      if (error instanceof DOMException && error.name === "AbortError" && previousVersion > 0) {
        // 移行元を開くときは自分で中断するため、ここに来る中断は旧版によるものである
        throw new Error(
          `iceberg catalog was created by an older Ake version: name=${name}, expected=${CATALOG_VERSION}, actual=${previousVersion}; open the store once with this Ake version`,
          { cause: error },
        );
      }
      if (error instanceof DOMException && error.name === "AbortError") {
        // 更新前の版が 0 の中断は、カタログが無いことを表す
        throw new Error(
          `iceberg catalog is missing: name=${name}, expected=an existing catalog, actual=missing`,
          { cause: error },
        );
      }
      throw error;
    });
    if (mode === "new" && !created) {
      database.close();
      throw new Error(`iceberg catalog already exists: name=${name}`);
    }
    // ほかのタブがデータベースを更新しようとしたら、この接続を閉じて邪魔をしない。
    // 閉じた後の操作は失敗するため、呼び出し側は開き直す
    database.addEventListener("versionchange", () => {
      database.close();
    });
    return new IcebergCatalog(database);
  }

  /** カタログを 1 つの OPFS ディレクトリに結び付ける。中断した移行先は破棄だけを許す */
  async bindDirectory(directory: string, mode: "open" | "destroy" = "open"): Promise<void> {
    // 以前のカタログを引き継ぐ場合も、別ディレクトリのデータを誤って使わない。
    for (const table of await this.listTables()) {
      const record = await this.load(table);
      if (record !== undefined && record.tablePath !== `opfs://${directory}/tables/${table}`) {
        throw new Error(
          `iceberg catalog table belongs to a different directory: location=${record.tablePath}`,
        );
      }
    }
    // 読み込みと書き込みを同じトランザクション内で行う。
    const transaction = this.#database.transaction("configuration", "readwrite", {
      durability: "strict",
    });
    const done = transactionDone(transaction);
    const configuration = transaction.objectStore("configuration");
    const key = "directory";
    let actual: unknown;
    const request = configuration.get(key);
    request.addEventListener(
      "success",
      () => {
        actual = request.result;
        // 破棄では記録を書かない。カタログ名を取り違えた場合に、別のディレクトリを
        // このカタログへ結び付けてしまうためである
        if (actual === undefined && mode === "open") {
          configuration.put(directory, key);
        }
      },
      { once: true },
    );
    await done;
    if (actual === `copying:${directory}`) {
      if (mode === "destroy") {
        return;
      }
      throw new Error(`incomplete encrypted copy: directory=${directory}`);
    }
    if (actual !== undefined && actual !== directory) {
      throw new Error(
        `iceberg catalog belongs to a different directory: expected=${directory}, actual=${JSON.stringify(actual)}`,
      );
    }
  }

  /** 移行元の確認では、空のカタログであっても新しく設定を書き込まない */
  async verifyComplete(directory: string): Promise<void> {
    const transaction = this.#database.transaction("configuration", "readonly");
    const configuration = transaction.objectStore("configuration");
    const [actual] = await Promise.all([
      requestResult<unknown>(configuration.get("directory")),
      transactionDone(transaction),
    ]);
    if (actual === `copying:${directory}`) {
      throw new Error(`incomplete encrypted copy: directory=${directory}`);
    }
    if (actual !== directory) {
      throw new Error(
        `iceberg catalog directory mismatch: expected=${directory}, actual=${JSON.stringify(actual)}`,
      );
    }
  }

  /** 最初のファイルを書く前に、移行先と中断を検出するための印を保存する */
  async beginCopy(directory: string): Promise<void> {
    const transaction = this.#database.transaction("configuration", "readwrite", {
      durability: "strict",
    });
    const configuration = transaction.objectStore("configuration");
    // 「:」はディレクトリ名に使えない。旧版のストアにも別のディレクトリとして拒否させる。
    configuration.add(`copying:${directory}`, "directory");
    await transactionDone(transaction);
  }

  /** 全テーブルと個別の保持期間を一括公開し、同じトランザクションで中断検出用の印を外す */
  async finishCopy(
    directory: string,
    records: readonly CatalogRecord[],
    ages: ReadonlyMap<string, number>,
    unverifiedPartitionHistories: readonly string[] = [],
  ): Promise<void> {
    const stored = records.map((record) => toStoredRecord(record));
    const transaction = this.#database.transaction(
      ["tables", "snapshots", "configuration"],
      "readwrite",
      { durability: "strict" },
    );
    const configuration = transaction.objectStore("configuration");
    const tables = transaction.objectStore("tables");
    const snapshots = transaction.objectStore("snapshots");
    for (const record of stored) {
      tables.add(record);
      snapshots.add(record);
    }
    configuration.add(ages, "tableRetention");
    const unverified = unverifiedPartitionTablesOf(unverifiedPartitionHistories);
    if (unverified.length > 0) {
      configuration.add(unverified, "unverifiedPartitionHistories");
    }
    configuration.put(directory, "directory");
    await transactionDone(transaction);
  }

  /** まだ一度も公開していないテーブルも含め、個別に指定した保持期間を読む */
  async loadTableRetention(): Promise<Map<string, number>> {
    const transaction = this.#database.transaction("configuration", "readonly");
    const request = transaction.objectStore("configuration").get("tableRetention");
    const value: unknown = await requestResult(request);
    await transactionDone(transaction);
    if (value === undefined) {
      return new Map();
    }
    // 壊れた設定を無視してストア全体の期間に戻すと、データを早く消すおそれがある
    if (!(value instanceof Map)) {
      throw new TypeError("invalid table retention in iceberg catalog");
    }
    for (const [table, age] of value) {
      if (typeof table !== "string" || !Number.isSafeInteger(age) || age < 1) {
        throw new TypeError("invalid table retention in iceberg catalog");
      }
    }
    return value;
  }

  /** 呼び出し側は読み込みから保存までカタログの書き込みロックを保持する */
  async saveTableRetention(ages: ReadonlyMap<string, number>): Promise<void> {
    const transaction = this.#database.transaction("configuration", "readwrite", {
      durability: "strict",
    });
    transaction.objectStore("configuration").put(ages, "tableRetention");
    await transactionDone(transaction);
  }

  /**
   * 初回の公開前に使う partition spec の履歴を、まだ無ければ保存する
   *
   * 確定したファイルの Footer には書き込み時の spec ID が残らないため、再起動時に
   * 登録時の spec を当て直すと、時間 transform の幅が違う場合に期限を誤って判定する。
   * 最初の登録で履歴を永続化し、別の spec で再登録された場合は呼び出し側が拒否する。
   */
  async ensurePartitionHistory(
    table: string,
    history: PartitionHistory,
  ): Promise<{ readonly history: PartitionHistory; readonly created: boolean }> {
    const key = `partitionHistory:${table}`;
    const transaction = this.#database.transaction("configuration", "readwrite", {
      durability: "strict",
    });
    const configuration = transaction.objectStore("configuration");
    const value: unknown = await requestResult(configuration.get(key));
    if (value !== undefined) {
      const parsed = storedPartitionHistoryOf(value);
      if (parsed === undefined) {
        transaction.abort();
        await transactionDone(transaction).catch(() => {});
        throw new TypeError(`invalid partition history in iceberg catalog: table=${table}`);
      }
      await transactionDone(transaction);
      return { history: parsed, created: false };
    }
    configuration.put(history, key);
    await transactionDone(transaction);
    return { history, created: true };
  }

  /** 初回の公開前に保存した partition spec の履歴を読む。保存されていない場合は undefined */
  async loadPartitionHistory(table: string): Promise<PartitionHistory | undefined> {
    const transaction = this.#database.transaction("configuration", "readonly");
    const value: unknown = await requestResult(
      transaction.objectStore("configuration").get(`partitionHistory:${table}`),
    );
    await transactionDone(transaction);
    if (value === undefined) {
      return undefined;
    }
    const parsed = storedPartitionHistoryOf(value);
    if (parsed === undefined) {
      throw new TypeError(`invalid partition history in iceberg catalog: table=${table}`);
    }
    return parsed;
  }

  /** 配置履歴を証明できないとして自動回収から除外したテーブルを読む */
  loadUnverifiedPartitionHistories(): Promise<readonly string[]> {
    return this.#loadTableNames("unverifiedPartitionHistories", unverifiedPartitionTablesOf);
  }

  /** 配置履歴を証明できないテーブルを、自動回収から除外するかどうか保存する */
  async setPartitionHistoryUnverified(table: string, unverified: boolean): Promise<void> {
    await this.#setTableNames(
      "unverifiedPartitionHistories",
      table,
      unverified,
      unverifiedPartitionTablesOf,
    );
  }

  /** 初回公開前に期限切れで除いた未公開セグメントを持つテーブルを読む */
  loadExpiredBeforeFirstPublication(): Promise<readonly string[]> {
    return this.#loadTableNames(
      "expiredBeforeFirstPublication",
      expiredBeforeFirstPublicationTablesOf,
    );
  }

  /** 初回公開前に期限切れで除いた未公開セグメントを持つテーブルを保存する */
  async setExpiredBeforeFirstPublication(table: string, expired: boolean): Promise<void> {
    await this.#setTableNames(
      "expiredBeforeFirstPublication",
      table,
      expired,
      expiredBeforeFirstPublicationTablesOf,
    );
  }

  async #loadTableNames(
    key: string,
    parse: (value: unknown) => readonly string[],
  ): Promise<readonly string[]> {
    const transaction = this.#database.transaction("configuration", "readonly");
    const value: unknown = await requestResult(transaction.objectStore("configuration").get(key));
    await transactionDone(transaction);
    return parse(value);
  }

  async #setTableNames(
    key: string,
    table: string,
    included: boolean,
    parse: (value: unknown) => readonly string[],
  ): Promise<void> {
    const transaction = this.#database.transaction("configuration", "readwrite", {
      durability: "strict",
    });
    const configuration = transaction.objectStore("configuration");
    const value: unknown = await requestResult(configuration.get(key));
    let existing: readonly string[];
    try {
      existing = parse(value);
    } catch (error) {
      transaction.abort();
      await transactionDone(transaction).catch(() => {});
      throw error;
    }
    const tables = new Set(existing);
    if (included) {
      tables.add(table);
    } else {
      tables.delete(table);
    }
    if (tables.size === 0) {
      configuration.delete(key);
    } else {
      configuration.put([...tables], key);
    }
    await transactionDone(transaction);
  }

  /**
   * 容量で落としたが、まだエンジンにセグメントが残っている時間ウィンドウを読む
   *
   * 保存されていない場合は空の配列を返す。壊れた記録は、データを早く消さないよう拒否する。
   */
  async loadRetiredCapacityWindows(): Promise<RetiredCapacityWindow[]> {
    const transaction = this.#database.transaction("configuration", "readonly");
    const request = transaction.objectStore("configuration").get("retiredCapacityWindows");
    const value: unknown = await requestResult(request);
    await transactionDone(transaction);
    return retiredCapacityWindowsOf(value);
  }

  /**
   * テーブルのスナップショットを公開する
   *
   * durability を strict にして、永続化を優先する。ただし、これはブラウザへのヒントで
   * あり、物理的な障害に対する絶対的な保証ではない。
   */
  async publish(record: CatalogRecord): Promise<void> {
    await this.publishMany([record]);
  }

  /**
   * 複数のテーブルのスナップショットを、1 つのトランザクションでまとめて公開する
   *
   * 複数テーブルの公開を原子的にしたい場合に使う。
   */
  async publishMany(records: readonly CatalogRecord[]): Promise<void> {
    await this.publishMaintenance(records, new Map(), new Set());
  }

  /**
   * 新しい版の公開、過去版の期限切れ、削除待ちへの追加をまとめて確定する
   *
   * `retiredCapacityWindows` を渡した場合は、容量で落とした時間ウィンドウの記録も同じ
   * トランザクションで更新する。undefined の場合は記録を変更しない。
   */
  async publishMaintenance(
    records: readonly CatalogRecord[],
    expiredVersions: ReadonlyMap<string, readonly number[]>,
    retiredPaths: ReadonlySet<string>,
    retiredCapacityWindows?: readonly RetiredCapacityWindow[],
  ): Promise<void> {
    const transaction = this.#database.transaction(
      retiredCapacityWindows === undefined
        ? ["tables", "snapshots", "retired-files"]
        : ["tables", "snapshots", "retired-files", "configuration"],
      "readwrite",
      { durability: "strict" },
    );
    const currentStore = transaction.objectStore("tables");
    const snapshotStore = transaction.objectStore("snapshots");
    const retiredStore = transaction.objectStore("retired-files");
    // ストレージがひっ迫している場合に備え、削除してから新しい版を入れる。
    for (const [table, versions] of expiredVersions) {
      for (const version of versions) {
        snapshotStore.delete(`${table}@${version}`);
      }
    }
    for (const record of records) {
      const stored = toStoredRecord(record);
      currentStore.put(stored);
      snapshotStore.put(stored);
    }
    for (const path of retiredPaths) {
      retiredStore.put(path, path);
    }
    if (retiredCapacityWindows !== undefined) {
      transaction
        .objectStore("configuration")
        .put(retiredCapacityWindows, "retiredCapacityWindows");
    }
    await transactionDone(transaction);
  }

  /** OPFS からまだ削除できていないパスを返す */
  async retiredFiles(): Promise<readonly string[]> {
    const transaction = this.#database.transaction("retired-files", "readonly");
    const keys = await requestResult(transaction.objectStore("retired-files").getAllKeys());
    await transactionDone(transaction);
    return keys.filter((key): key is string => typeof key === "string");
  }

  /** OPFS で削除を確認できたパスを再試行の対象から外す */
  async forgetRetiredFiles(paths: readonly string[]): Promise<void> {
    if (paths.length === 0) {
      return;
    }
    const transaction = this.#database.transaction("retired-files", "readwrite", {
      durability: "strict",
    });
    const retiredStore = transaction.objectStore("retired-files");
    for (const path of paths) {
      retiredStore.delete(path);
    }
    await transactionDone(transaction);
  }

  /** テーブルの現在のスナップショットを読む */
  async load(table: string): Promise<CatalogRecord | undefined> {
    const transaction = this.#database.transaction("tables", "readonly");
    const request = transaction.objectStore("tables").get(table);
    const record: unknown = await requestResult(request);
    await transactionDone(transaction);
    if (record === undefined) {
      return undefined;
    }
    if (!isCatalogRecord(record)) {
      throw new Error("indexeddb record is not an iceberg catalog record");
    }
    return withVersionHint(record);
  }

  /** カタログにあるテーブルの名前をすべて返す */
  async listTables(): Promise<readonly string[]> {
    const transaction = this.#database.transaction("tables", "readonly");
    const request = transaction.objectStore("tables").getAllKeys();
    const keys: unknown = await requestResult(request);
    await transactionDone(transaction);
    const tables: string[] = [];
    if (Array.isArray(keys)) {
      for (const key of keys) {
        if (typeof key === "string") {
          tables.push(key);
        }
      }
    }
    return tables;
  }

  /** 指定したバージョンのスナップショットを読む */
  async loadVersion(table: string, version: number): Promise<CatalogRecord | undefined> {
    const transaction = this.#database.transaction("snapshots", "readonly");
    const request = transaction.objectStore("snapshots").get(`${table}@${version}`);
    const record: unknown = await requestResult(request);
    await transactionDone(transaction);
    if (record === undefined) {
      return undefined;
    }
    if (!isCatalogRecord(record)) {
      throw new Error("indexeddb record is not an iceberg catalog record");
    }
    return withVersionHint(record);
  }

  /** テーブルのすべてのバージョンのスナップショットを、バージョンの昇順で返す */
  async listVersions(table: string): Promise<readonly CatalogRecord[]> {
    const transaction = this.#database.transaction("snapshots", "readonly");
    // テーブル名の索引を使い、ほかのテーブルの版を読まない
    const request = transaction.objectStore("snapshots").index("table").getAll(table);
    const records: unknown = await requestResult(request);
    await transactionDone(transaction);
    if (!Array.isArray(records)) {
      throw new TypeError("indexeddb records are not an array");
    }
    const versions: CatalogRecord[] = [];
    for (const record of records) {
      if (!isCatalogRecord(record)) {
        throw new Error("indexeddb record is not an iceberg catalog record");
      }
      versions.push(withVersionHint(record));
    }
    return versions.toSorted((left, right) => left.version - right.version);
  }

  /** カタログを閉じる */
  close(): void {
    this.#database.close();
  }
}

/** 名前を指定してカタログを開く */
export function openCatalog(name: string): Promise<IcebergCatalog> {
  return IcebergCatalog.open(name);
}

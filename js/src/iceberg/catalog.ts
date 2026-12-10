// IndexedDB を Iceberg のカタログとして使う実装。
//
// Iceberg の metadata.json、manifest list、manifest を IndexedDB に置き、
// スナップショットの公開を IndexedDB のトランザクションで行う。metadata は OPFS に
// 書かないため、Parquet の File と metadata の bytes を DuckDB などの仮想ファイル
// システムへ直接登録できる。
//
// テーブルごとに現在のスナップショットを tables に、バージョンごとのスナップショットを
// snapshots に保存する。複数のテーブルを 1 つのトランザクションで公開できる。

import type { IcebergTableData } from "./export.ts";
/** IndexedDB に保存するデータファイル 1 つ分の情報 */
export interface CatalogDataFile {
  /** Iceberg のメタデータに書く場所 */
  readonly path: string;
  /** ストアのディレクトリからの相対パス */
  readonly relativePath: string;
  /** ファイルのバイト数。IndexedDB で扱いやすいよう文字列にする */
  readonly sizeInBytes: string;
  /** ファイルの行数。IndexedDB で扱いやすいよう文字列にする */
  readonly recordCount: string;
  /** ファイルが追加されたスナップショットの ID。古い記録にはない */
  readonly addedSnapshotId?: number;
  /** ファイルが追加されたときの sequence number。古い記録にはない */
  readonly dataSequenceNumber?: number;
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
  /** metadata.json の内容 */
  readonly metadataBytes: Uint8Array;
  /** manifest list の内容 */
  readonly manifestListBytes: Uint8Array;
  /** manifest の内容 */
  readonly manifestBytes: Uint8Array;
  /** データファイルの一覧 */
  readonly dataFiles: readonly CatalogDataFile[];
}

/** 組み立てた Iceberg テーブルを、IndexedDB に保存する形へ変換する */
export function toCatalogRecord(table: IcebergTableData): CatalogRecord {
  return {
    table: table.tablePath.split("/").at(-1) ?? "",
    version: table.version,
    tablePath: table.tablePath,
    metadataPath: table.metadataPath,
    manifestListPath: table.manifestListPath,
    manifestPath: table.manifestPath,
    metadataBytes: table.metadataBytes,
    manifestListBytes: table.manifestListBytes,
    manifestBytes: table.manifestBytes,
    dataFiles: table.dataFiles.map((file) => ({
      path: file.path,
      relativePath: file.relativePath,
      sizeInBytes: file.sizeInBytes.toString(),
      recordCount: file.recordCount.toString(),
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
  static async open(name: string): Promise<IcebergCatalog> {
    const request = indexedDB.open(name, 2);
    request.addEventListener(
      "upgradeneeded",
      () => {
        const database = request.result;
        if (!database.objectStoreNames.contains("tables")) {
          database.createObjectStore("tables", { keyPath: "table" });
        }
        if (!database.objectStoreNames.contains("snapshots")) {
          database.createObjectStore("snapshots", { keyPath: "id" });
        }
      },
      { once: true },
    );
    const database = await openDatabase(request, name);
    // ほかのタブがデータベースを更新しようとしたら、この接続を閉じて邪魔をしない。
    // 閉じた後の操作は失敗するため、呼び出し側は開き直す
    database.addEventListener("versionchange", () => {
      database.close();
    });
    return new IcebergCatalog(database);
  }

  /**
   * テーブルのスナップショットを公開する
   *
   * durability を strict にして、永続化を優先する。ただし、これはブラウザへのヒントで
   * あり、物理的な障害に対する絶対的な保証ではない。
   */
  async publish(record: CatalogRecord): Promise<void> {
    const transaction = this.#database.transaction(["tables", "snapshots"], "readwrite", {
      durability: "strict",
    });
    const stored = toStoredRecord(record);
    transaction.objectStore("tables").put(stored);
    transaction.objectStore("snapshots").put(stored);
    await transactionDone(transaction);
  }

  /**
   * 複数のテーブルのスナップショットを、1 つのトランザクションでまとめて公開する
   *
   * 複数テーブルの公開を原子的にしたい場合に使う。
   */
  async publishMany(records: readonly CatalogRecord[]): Promise<void> {
    const transaction = this.#database.transaction(["tables", "snapshots"], "readwrite", {
      durability: "strict",
    });
    const currentStore = transaction.objectStore("tables");
    const snapshotStore = transaction.objectStore("snapshots");
    for (const record of records) {
      const stored = toStoredRecord(record);
      currentStore.put(stored);
      snapshotStore.put(stored);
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
    return record;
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
    return record;
  }

  /** テーブルのすべてのバージョンのスナップショットを、バージョンの昇順で返す */
  async listVersions(table: string): Promise<readonly CatalogRecord[]> {
    const transaction = this.#database.transaction("snapshots", "readonly");
    const request = transaction.objectStore("snapshots").getAll();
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
      if (record.table === table) {
        versions.push(record);
      }
    }
    return versions.toSorted((left, right) => left.version - right.version);
  }

  /** 指定したバージョンのスナップショットを削除する */
  async deleteVersions(table: string, versions: readonly number[]): Promise<void> {
    if (versions.length === 0) {
      return;
    }
    const transaction = this.#database.transaction("snapshots", "readwrite");
    const store = transaction.objectStore("snapshots");
    for (const version of versions) {
      store.delete(`${table}@${version}`);
    }
    await transactionDone(transaction);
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

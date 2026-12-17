// push の再試行に使う状態を IndexedDB に保存する。
//
// Idempotency-Key と commit のリクエスト本文は、同じ論理操作を再試行する間は
// 変えてはいけない。kikyo-local などの Iceberg REST Catalog は、キーと操作内容の
// SHA-256 を保存して再送時に応答を再生するためである。成功したら確定済みの
// スナップショットを残し、再試行待ちのリクエストを消す。

import type { CommitTableRequest } from "./iceberg_rest_types.ts";

/** データベースの名前。ローカルカタログの `ake-<directory>` と衝突しないようにする */
const DATABASE_NAME = "ake:remote-push";

/** データベースの版 */
const DATABASE_VERSION = 1;

/** 状態を入れるオブジェクトストアの名前 */
const STORE_NAME = "states";

/** 再試行待ちの push */
export interface PendingPush {
  /** 送ろうとしているローカルのスナップショット ID */
  readonly localSnapshotId: bigint;
  /** commit すると決めたリモートのスナップショット ID */
  readonly remoteSnapshotId: bigint;
  /** 再送に使い回す Idempotency-Key */
  readonly idempotencyKey: string;
  /** 再送する commit のリクエスト本文 */
  readonly request: CommitTableRequest;
  /** この操作でテーブルを新しく作ったか */
  readonly created: boolean;
  /** このスナップショットに含まれるローカルのデータファイルの相対パス */
  readonly files: readonly string[];
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** 完了した push の結果 */
export interface CompletedPush {
  /** この操作でテーブルを新しく作ったか */
  readonly created: boolean;
  /** このスナップショットに含まれるローカルのデータファイルの相対パス */
  readonly files: readonly string[];
  /** push したローカルのスナップショット ID */
  readonly localSnapshotId: bigint;
  /** commit したリモートのスナップショット ID */
  readonly remoteSnapshotId: bigint;
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** push 先ごとの状態 */
export interface PushState {
  /** このローカルストアと接続先に固有の書き込み者 ID */
  readonly writerId?: string;
  /** 最後に成功した push */
  readonly last?: CompletedPush;
  /** 確定応答を待っている push */
  readonly pending?: PendingPush;
}

/** push の状態を保存する先 */
export interface PushStateStore {
  /** 状態を読む。まだない場合は undefined を返す */
  readonly get: (id: string) => Promise<PushState | undefined>;
  /** 状態を保存する */
  readonly put: (id: string, state: PushState) => Promise<void>;
}

/** IndexedDB に保存する状態 */
interface StoredPushState extends PushState {
  /** push 先を識別するキー */
  readonly id: string;
}

/** トランザクションの完了を待つ */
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

/** リクエストの結果を待つ */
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

/** 値がオブジェクトかどうかを返す */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 完了した push の状態かどうかを返す */
function isCompletedPush(value: unknown): value is CompletedPush {
  if (!isRecord(value)) {
    return false;
  }
  return (
    typeof value["created"] === "boolean" &&
    Array.isArray(value["files"]) &&
    value["files"].every((file) => typeof file === "string") &&
    typeof value["localSnapshotId"] === "bigint" &&
    typeof value["remoteSnapshotId"] === "bigint" &&
    typeof value["tableUuid"] === "string" &&
    typeof value["location"] === "string"
  );
}

/** 保留中の push の状態かどうかを返す */
function isPendingPush(value: unknown): value is PendingPush {
  if (!isCompletedPush(value)) {
    return false;
  }
  const idempotencyKey: unknown = Reflect.get(value, "idempotencyKey");
  const request: unknown = Reflect.get(value, "request");
  if (typeof idempotencyKey !== "string" || !isRecord(request)) {
    return false;
  }
  return (
    Array.isArray(Reflect.get(request, "requirements")) &&
    Array.isArray(Reflect.get(request, "updates"))
  );
}

/** 読み込んだ値が push の状態かどうかを返す */
function isPushState(value: unknown): value is PushState {
  if (!isRecord(value)) {
    return false;
  }
  const { writerId, last, pending } = value;
  return (
    (writerId === undefined || typeof writerId === "string") &&
    (last === undefined || isCompletedPush(last)) &&
    (pending === undefined || isPendingPush(pending))
  );
}

/** IndexedDB に push の状態を保存する */
export class IndexedDbPushStateStore implements PushStateStore {
  #database: Promise<IDBDatabase> | undefined;

  /** データベースを開く */
  #open(): Promise<IDBDatabase> {
    if (this.#database !== undefined) {
      return this.#database;
    }
    const { promise, resolve, reject } = Promise.withResolvers<IDBDatabase>();
    this.#database = promise;
    const request = indexedDB.open(DATABASE_NAME, DATABASE_VERSION);
    request.addEventListener("upgradeneeded", () => {
      const database = request.result;
      if (!database.objectStoreNames.contains(STORE_NAME)) {
        database.createObjectStore(STORE_NAME, { keyPath: "id" });
      }
    });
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
        reject(request.error ?? new Error("indexeddb open failed"));
      },
      { once: true },
    );
    request.addEventListener(
      "blocked",
      () => {
        reject(new Error("indexeddb open is blocked by another connection"));
      },
      { once: true },
    );
    return this.#database;
  }

  async get(id: string): Promise<PushState | undefined> {
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readonly");
    const value: unknown = await requestResult(transaction.objectStore(STORE_NAME).get(id));
    await transactionDone(transaction);
    if (value === undefined) {
      return undefined;
    }
    if (!isPushState(value)) {
      throw new Error(`invalid remote push state: id=${id}`);
    }
    return value;
  }

  async put(id: string, state: PushState): Promise<void> {
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readwrite");
    const stored: StoredPushState = { id, ...state };
    transaction.objectStore(STORE_NAME).put(stored);
    await transactionDone(transaction);
  }
}

// push の再試行に使う状態を IndexedDB に保存する。
//
// Idempotency-Key と commit のリクエスト本文は、同じ論理操作を再試行する間は
// 変えてはいけない。kikyo-local などの Iceberg REST Catalog は、キーと操作内容の
// SHA-256 を保存して再送時に応答を再生するためである。成功したら確定済みの
// スナップショットを残し、再試行待ちのリクエストを消す。

import { isTimeTransform, partitionTransformOf } from "../partition.ts";
import { isValidFieldId, PARTITION_COLUMN_NAME } from "../schema.ts";
import type { CommitTableRequest } from "./iceberg_rest_types.ts";
import { isUuid } from "./uuid.ts";

/** データベースの名前。ローカルカタログの `ake-<directory>` と衝突しないようにする */
const DATABASE_NAME = "ake:remote-push";

/** データベースの版 */
const DATABASE_VERSION = 1;

/** 状態を入れるオブジェクトストアの名前 */
const STORE_NAME = "states";

/** 同じ列を指す、独立に採番された 2 つの ID */
interface IdPair {
  readonly localId: number;
  readonly remoteId: number;
}

/**
 * 初回の push で確定したテーブルと field ID の対応。
 * ファイルの差分も再送要求もこの組にだけ有効であり、commit の競合後も残す。
 */
export interface PushBinding {
  readonly localTableUuid: string;
  readonly remoteTableUuid: string;
  /** 合成列を含む。ユーザーが列を末尾に追加した後も、合成列は最後に来る */
  readonly fields: readonly (IdPair & { readonly name: string })[];
  /** sourceId はローカルの列 ID。リモートのソースは fields の対応で決まる */
  readonly partitionFields: readonly (IdPair & {
    readonly sourceId: number;
    readonly transform: string;
  })[];
}

/** 再試行待ちの push */
export interface PendingPush extends CompletedPush {
  /** 再送に使い回す Idempotency-Key */
  readonly idempotencyKey: string;
  /** 再送する commit のリクエスト本文 */
  readonly request: CommitTableRequest;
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
  readonly writerId: string;
  /** 差分の計算と commit の再送に先立って照合する対応 */
  readonly binding: PushBinding;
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

/** partition field の ID はカラムの予約範囲を持たない、正の 32 ビット符号付き整数 */
function isPartitionId(value: unknown): value is number {
  return (
    typeof value === "number" && Number.isInteger(value) && value > 0 && value <= 2_147_483_647
  );
}

/** 列と partition field の ID 空間を混ぜず、それぞれの対応が 1 対 1 か確かめる */
function isIdMapping(
  value: unknown,
  valid: (id: unknown) => id is number,
): value is readonly (IdPair & Record<string, unknown>)[] {
  if (!Array.isArray(value) || value.length === 0) {
    return false;
  }
  const local = new Set<number>();
  const remote = new Set<number>();
  for (const pair of value) {
    if (!isRecord(pair)) {
      return false;
    }
    const { localId, remoteId } = pair;
    if (!valid(localId) || !valid(remoteId) || local.has(localId) || remote.has(remoteId)) {
      return false;
    }
    local.add(localId);
    remote.add(remoteId);
  }
  return true;
}

/** 保存していなかった ID を現在の列名から推測して補うことはしない */
function isPushBinding(value: unknown): value is PushBinding {
  if (!isRecord(value)) {
    return false;
  }
  const { localTableUuid, remoteTableUuid, fields, partitionFields } = value;
  if (
    !isUuid(localTableUuid) ||
    !isUuid(remoteTableUuid) ||
    !isIdMapping(fields, isValidFieldId) ||
    !isIdMapping(partitionFields, isPartitionId) ||
    // 合成列だけではなく、少なくとも 1 つのユーザー列 (JSON なら payload) が必ずある。
    fields.length < 2 ||
    fields.at(-1)?.["name"] !== PARTITION_COLUMN_NAME
  ) {
    return false;
  }
  const names = new Set<string>();
  for (const { name } of fields) {
    if (typeof name !== "string" || name === "" || names.has(name)) {
      return false;
    }
    names.add(name);
  }
  return partitionFields.every(({ sourceId, transform }) => {
    const source = fields.find((field) => field.localId === sourceId);
    const parsed = typeof transform === "string" ? partitionTransformOf(transform) : undefined;
    return (
      source !== undefined &&
      parsed !== undefined &&
      isTimeTransform(parsed) === (source["name"] === PARTITION_COLUMN_NAME)
    );
  });
}

/** 完了した push の状態かどうかを返す */
function isCompletedPush(value: unknown, tableUuid: string): value is CompletedPush {
  if (!isRecord(value)) {
    return false;
  }
  return (
    typeof value["created"] === "boolean" &&
    Array.isArray(value["files"]) &&
    value["files"].every((file) => typeof file === "string") &&
    typeof value["localSnapshotId"] === "bigint" &&
    typeof value["remoteSnapshotId"] === "bigint" &&
    value["tableUuid"] === tableUuid &&
    typeof value["location"] === "string"
  );
}

/** 保留中の操作と再送する本文が、同じテーブルと snapshot を指すか確かめる */
function isPendingPush(value: unknown, tableUuid: string): value is PendingPush {
  if (!isCompletedPush(value, tableUuid)) {
    return false;
  }
  const idempotencyKey: unknown = Reflect.get(value, "idempotencyKey");
  const request: unknown = Reflect.get(value, "request");
  if (!isUuid(idempotencyKey) || !isRecord(request)) {
    return false;
  }
  const { requirements, updates } = request;
  if (
    !Array.isArray(requirements) ||
    requirements.length !== 4 ||
    !Array.isArray(updates) ||
    updates.length !== 2
  ) {
    return false;
  }
  // 古い前提条件のまま別のテーブルに書き込まないよう、push が送る順に照合する。
  const conditions: readonly unknown[] = requirements;
  const [uuid, parent, schema, spec] = conditions;
  const actions: readonly unknown[] = updates;
  const [add, main] = actions;
  return (
    isRecord(uuid) &&
    uuid["type"] === "assert-table-uuid" &&
    uuid["uuid"] === tableUuid &&
    isRecord(parent) &&
    parent["type"] === "assert-ref-snapshot-id" &&
    parent["ref"] === "main" &&
    (parent["snapshotId"] === null || typeof parent["snapshotId"] === "bigint") &&
    isRecord(schema) &&
    schema["type"] === "assert-current-schema-id" &&
    Number.isInteger(schema["currentSchemaId"]) &&
    isRecord(spec) &&
    spec["type"] === "assert-default-spec-id" &&
    spec["defaultSpecId"] === 0 &&
    isRecord(add) &&
    add["action"] === "add-snapshot" &&
    isRecord(add["snapshot"]) &&
    add["snapshot"]["snapshotId"] === value.remoteSnapshotId &&
    add["snapshot"]["schemaId"] === schema["currentSchemaId"] &&
    isRecord(main) &&
    main["action"] === "set-snapshot-ref" &&
    main["refName"] === "main" &&
    main["type"] === "branch" &&
    main["snapshotId"] === value.remoteSnapshotId
  );
}

/** 読み込んだ値が push の状態かどうかを返す */
export function isPushState(value: unknown): value is PushState {
  if (!isRecord(value)) {
    return false;
  }
  const { writerId, binding, last, pending } = value;
  return (
    isUuid(writerId) &&
    isPushBinding(binding) &&
    (last === undefined || isCompletedPush(last, binding.remoteTableUuid)) &&
    (pending === undefined || isPendingPush(pending, binding.remoteTableUuid))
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
    if (!isPushState(state)) {
      throw new Error(`invalid remote push state: id=${id}`);
    }
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readwrite");
    const stored: StoredPushState = { ...state, id };
    transaction.objectStore(STORE_NAME).put(stored);
    await transactionDone(transaction);
  }
}

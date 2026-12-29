// push の再試行に使う状態を IndexedDB に保存する。
//
// Idempotency-Key と commit のリクエスト本文は、同じ論理操作を再試行する間は
// 変えてはいけない。kikyo-local などの Iceberg REST Catalog は、キーと操作内容の
// SHA-256 を保存して再送時に応答を再生するためである。成功したら確定済みの
// スナップショットを残し、再試行待ちのリクエストを消す。
//
// 根拠: Apache Iceberg REST Catalog OpenAPI の CommitTableRequest と
// Apache Iceberg Table Spec の「Snapshots」「Row Lineage」節 (v3)。
// 節番号はなく、必須フィールドや更新の条件は将来変更される可能性がある。

import { isTimeTransform, partitionTransformOf } from "../partition.ts";
import { isValidFieldId, PARTITION_COLUMN_NAME } from "../schema.ts";
import { isNonNegativeLong } from "./iceberg_rest_types.ts";
import type {
  AddSnapshotUpdate,
  AssertCurrentSchemaId,
  AssertDefaultSpecId,
  AssertRefSnapshotId,
  AssertTableUUID,
  SetSnapshotRefUpdate,
  Snapshot,
  TableMetadata,
} from "./iceberg_rest_types.ts";
import { PushStateResetRequiredError } from "./push_errors.ts";
import { isUuid } from "./uuid.ts";

/** データベースの名前。ローカルカタログの `ake-<directory>` と衝突しないようにする */
const DATABASE_NAME = "ake:remote-push";

/**
 * データベースの版
 *
 * 保存形式の互換性は保証しない。読めない状態は移行せず、リセットが必要なものとして扱う。
 * object store の構成を変えるときだけ上げる。レコードの形だけが変わるときは上げない。
 */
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
  readonly request: {
    readonly requirements: readonly [
      AssertTableUUID,
      AssertRefSnapshotId,
      AssertCurrentSchemaId,
      AssertDefaultSpecId,
    ];
    readonly updates: readonly [AddSnapshotUpdate, SetSnapshotRefUpdate];
  };
}

/** 完了した push の結果 */
export interface CompletedPush {
  /** この操作でテーブルを新しく作ったか */
  readonly created: boolean;
  /** このスナップショットに含まれるローカルのデータファイルの相対パス */
  readonly files: readonly string[];
  /**
   * `files` と同じ順序の、ファイルの同一性を表す値
   *
   * 相対パスは回収後に再利用され得る。同じパスに別の内容が入ったファイルを
   * 送信済みとみなさないよう、追加時の snapshot ID や行 ID を記録する。
   */
  readonly fileIdentities: readonly string[];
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
export function isValidPartitionFieldId(value: unknown): value is number {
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
    !isIdMapping(partitionFields, isValidPartitionFieldId) ||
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

/** 差分計算の前提となるファイル一覧の欠落や重複を検出する */
function isFileList(value: unknown): value is string[] {
  if (!Array.isArray(value) || value.length === 0) {
    return false;
  }
  // every は疎な配列の空き要素を飛ばすので、反復子で全要素を確認する。
  const seen = new Set<string>();
  for (const file of value) {
    if (typeof file !== "string" || file === "" || seen.has(file)) {
      return false;
    }
    seen.add(file);
  }
  return true;
}

/** 完了した push の状態かどうかを返す */
function isCompletedPush(value: unknown, tableUuid: string): value is CompletedPush {
  if (!isRecord(value)) {
    return false;
  }
  const files: unknown = value["files"];
  const fileIdentities: unknown = value["fileIdentities"];
  return (
    typeof value["created"] === "boolean" &&
    isFileList(files) &&
    isFileList(fileIdentities) &&
    files.length === fileIdentities.length &&
    isNonNegativeLong(value["localSnapshotId"]) &&
    isNonNegativeLong(value["remoteSnapshotId"]) &&
    value["tableUuid"] === tableUuid &&
    typeof value["location"] === "string" &&
    value["location"] !== ""
  );
}

/** カタログが返す過去の snapshot と違い、再送するのは必ず v3 の追記である */
function isAppendSnapshot(value: unknown): value is Snapshot {
  if (!isRecord(value)) {
    return false;
  }
  const {
    snapshotId,
    parentSnapshotId,
    schemaId,
    sequenceNumber,
    timestampMs,
    manifestList,
    summary,
    firstRowId,
    addedRows,
  } = value;
  return (
    isNonNegativeLong(snapshotId) &&
    (parentSnapshotId === undefined || isNonNegativeLong(parentSnapshotId)) &&
    typeof schemaId === "number" &&
    Number.isInteger(schemaId) &&
    schemaId >= 0 &&
    schemaId <= 2_147_483_647 &&
    isNonNegativeLong(sequenceNumber) &&
    sequenceNumber > 0n &&
    isNonNegativeLong(timestampMs) &&
    typeof manifestList === "string" &&
    manifestList.startsWith("s3://") &&
    manifestList.length > 5 &&
    isRecord(summary) &&
    summary["operation"] === "append" &&
    Object.values(summary).every((entry) => typeof entry === "string") &&
    isNonNegativeLong(firstRowId) &&
    isNonNegativeLong(addedRows) &&
    isNonNegativeLong(firstRowId + addedRows)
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
    (parent["snapshotId"] === null || isNonNegativeLong(parent["snapshotId"])) &&
    parent["snapshotId"] !== value.remoteSnapshotId &&
    isRecord(schema) &&
    schema["type"] === "assert-current-schema-id" &&
    isRecord(spec) &&
    spec["type"] === "assert-default-spec-id" &&
    spec["defaultSpecId"] === 0 &&
    isRecord(add) &&
    add["action"] === "add-snapshot" &&
    isAppendSnapshot(add["snapshot"]) &&
    add["snapshot"].snapshotId === value.remoteSnapshotId &&
    add["snapshot"].parentSnapshotId === (parent["snapshotId"] ?? undefined) &&
    add["snapshot"].schemaId === schema["currentSchemaId"] &&
    isRecord(main) &&
    main["action"] === "set-snapshot-ref" &&
    main["refName"] === "main" &&
    main["type"] === "branch" &&
    main["minSnapshotsToKeep"] === undefined &&
    main["maxSnapshotAgeMs"] === undefined &&
    main["maxRefAgeMs"] === undefined &&
    main["snapshotId"] === value.remoteSnapshotId
  );
}

/**
 * 応答を失った追記が main に取り込まれたかを調べる。
 *
 * Idempotency-Key の保持期間が過ぎると、成功済みの操作を再送しても競合になる。
 * 競合応答や配列上の位置だけで未反映とは判断せず、親を辿って同じ版を確かめる。
 * 履歴が失われていて成功と失敗を区別できないときは、二重追記を避けるため停止する。
 */
export function pendingCommitStatus(
  metadata: TableMetadata,
  pending: Snapshot,
): "committed" | "retry" | "conflict" {
  const byId = new Map(metadata.snapshots.map((snapshot) => [snapshot.snapshotId, snapshot]));
  if (byId.size !== metadata.snapshots.length) {
    throw new Error(
      `cannot resolve pending snapshot: expected=unique snapshot IDs, actual=${byId.size} distinct IDs for ${metadata.snapshots.length} snapshots`,
    );
  }
  let id: bigint | undefined = metadata.currentSnapshotId ?? undefined;
  const recorded = byId.has(pending.snapshotId);
  if (
    !recorded &&
    id === pending.parentSnapshotId &&
    (id === undefined || byId.has(id)) &&
    metadata.lastSequenceNumber + 1n === pending.sequenceNumber
  ) {
    // 親と連番が同じなら、送信時に manifest に割り当てた先頭の行 ID も変わらない。
    if (pending.firstRowId !== metadata.nextRowId) {
      throw new Error(
        `pending snapshot first row id differs: expected=${metadata.nextRowId}, actual=${String(pending.firstRowId)}`,
      );
    }
    // スキーマだけが変わった場合も、元の前提条件では commit できない。
    return metadata.currentSchemaId === pending.schemaId ? "retry" : "conflict";
  }
  while (id !== undefined) {
    const snapshot = byId.get(id);
    if (snapshot === undefined) {
      break;
    }
    // 同じ親に戻ってきても、循環を正常な履歴とみなさない。
    byId.delete(id);
    if (snapshot.snapshotId === pending.snapshotId) {
      if (
        snapshot.manifestList === pending.manifestList &&
        snapshot.parentSnapshotId === pending.parentSnapshotId &&
        snapshot.sequenceNumber === pending.sequenceNumber &&
        snapshot.firstRowId === pending.firstRowId &&
        snapshot.addedRows === pending.addedRows
      ) {
        return "committed";
      }
      break;
    }
    if (
      !recorded &&
      snapshot.sequenceNumber === pending.sequenceNumber &&
      snapshot.parentSnapshotId === pending.parentSnapshotId
    ) {
      // 同じ親から同じ版を取った別の commit がある。新しいキーで作り直せる。
      return "conflict";
    }
    id = snapshot.parentSnapshotId;
  }
  throw new PushStateResetRequiredError(
    `cannot resolve pending snapshot: expected=${pending.snapshotId} on main or a known conflict, actual current=${String(metadata.currentSnapshotId)}; the pending request is kept, and initializing discards it and may duplicate rows`,
  );
}

/**
 * 前回の push のスナップショットが、現在の main の祖先にあるかを調べる
 *
 * 期限切れや履歴の欠落で判定できない場合は "unknown" を返す。main から外れていると
 * 確認できた場合だけ "removed" を返す。removed は main の巻き戻しや、別の main への
 * 差し替えを意味する。
 */
export function lastPushStatus(
  metadata: TableMetadata,
  lastSnapshotId: bigint,
): "present" | "unknown" | "removed" {
  const byId = new Map(metadata.snapshots.map((snapshot) => [snapshot.snapshotId, snapshot]));
  if (byId.size !== metadata.snapshots.length) {
    throw new Error(
      `cannot verify the last pushed snapshot: expected=unique snapshot IDs, actual=${byId.size} distinct IDs for ${metadata.snapshots.length} snapshots`,
    );
  }
  if (metadata.currentSnapshotId === lastSnapshotId) {
    return "present";
  }
  if (metadata.currentSnapshotId === null) {
    // 前回の push が成功していれば main はそのスナップショットを指していた。空に戻った
    // 時点で、履歴に残っているかどうかにかかわらず main からは外れている
    return "removed";
  }
  let id: bigint | undefined = metadata.currentSnapshotId ?? undefined;
  const visited = new Set<bigint>();
  while (id !== undefined) {
    if (visited.has(id)) {
      // 履歴の循環は判定不能として扱う。main から外れたと確定しない
      return "unknown";
    }
    visited.add(id);
    const snapshot = byId.get(id);
    if (snapshot === undefined) {
      // 途中の祖先が期限切れで残っていない。前回の版がその先にあっても判定できない
      return "unknown";
    }
    if (snapshot.snapshotId === lastSnapshotId) {
      return "present";
    }
    id = snapshot.parentSnapshotId;
  }
  return byId.has(lastSnapshotId) ? "removed" : "unknown";
}

/** 状態のキーや要求本文には接続先が含まれるため、壊れた項目と値の種別だけを示す */
function invalidState(field: string, expected: string, value: unknown): Error {
  const actual = value === undefined ? "missing" : `invalid ${typeof value}`;
  return new Error(`invalid remote push state: ${field}: expected=${expected}, actual=${actual}`);
}

/** 保存時と読み出し時に、差分の計算と再送に必要な条件を同じ順序で確かめる */
export function assertPushState(value: unknown): asserts value is PushState {
  if (!isRecord(value)) {
    throw invalidState("state", "object", value);
  }
  const { writerId, binding, last, pending } = value;
  if (!isUuid(writerId)) {
    throw invalidState("writerId", "UUID", writerId);
  }
  if (!isPushBinding(binding)) {
    throw invalidState("binding", "table UUIDs and field ID mappings", binding);
  }
  if (last !== undefined && !isCompletedPush(last, binding.remoteTableUuid)) {
    throw invalidState("last", "completed push for the bound table", last);
  }
  if (pending === undefined) {
    return;
  }
  if (!isPendingPush(pending, binding.remoteTableUuid)) {
    throw invalidState("pending", "append request for the bound table", pending);
  }
  if (last !== undefined) {
    // 成功時に pending で last を置き換える。送信済みファイルが消えると次回に二重送信する。
    const files = new Set(pending.files);
    if (files.size <= last.files.length || !last.files.every((file) => files.has(file))) {
      throw new Error(
        `invalid remote push state: pending.files: expected=all ${last.files.length} previous files and new files, actual=${files.size} files without a valid increment`,
      );
    }
    const pendingIdentities = new Map(
      pending.files.map((file, index) => [file, pending.fileIdentities[index]] as const),
    );
    if (
      !last.files.every((file, index) => pendingIdentities.get(file) === last.fileIdentities[index])
    ) {
      throw new Error(
        "invalid remote push state: pending.fileIdentities: expected=the same identities as last",
      );
    }
    if (
      pending.localSnapshotId === last.localSnapshotId ||
      pending.remoteSnapshotId === last.remoteSnapshotId
    ) {
      throw new Error(
        `invalid remote push state: pending: expected=new snapshot IDs, actual=previous local or remote ID`,
      );
    }
  }
}

/** データベースを開く。無ければ作る */
function openPushStateDatabase(): Promise<IDBDatabase> {
  const { promise, resolve, reject } = Promise.withResolvers<IDBDatabase>();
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
  return promise;
}

/**
 * ディレクトリの push 状態をすべて削除する
 *
 * データベースが無い場合は作らない。キーは JSON の配列で、先頭がディレクトリである。
 * 壊れたキーは対象にしない。
 */
export async function deletePushStatesForDirectory(directory: string): Promise<void> {
  const databases = await indexedDB.databases();
  if (!databases.some((database) => database.name === DATABASE_NAME)) {
    return;
  }
  const database = await openPushStateDatabase();
  try {
    // ストアの破棄はカタログのロックの中から呼ばれ、同じディレクトリへの push は
    // ストアを開いている間はできない。読み出しと削除を 2 つのトランザクションに
    // 分けても、この間に同じディレクトリの状態が増えることはない。
    const read = database.transaction(STORE_NAME, "readonly");
    const keys = await requestResult(read.objectStore(STORE_NAME).getAllKeys());
    await transactionDone(read);
    const targets = keys.filter(
      (key): key is string => typeof key === "string" && pushStateKeyHasDirectory(key, directory),
    );
    if (targets.length === 0) {
      return;
    }
    const write = database.transaction(STORE_NAME, "readwrite", { durability: "strict" });
    const store = write.objectStore(STORE_NAME);
    for (const key of targets) {
      store.delete(key);
    }
    await transactionDone(write);
  } finally {
    database.close();
  }
}

/** 保存キーの先頭のディレクトリが一致するかを返す。壊れたキーは対象にしない */
function pushStateKeyHasDirectory(key: string, directory: string): boolean {
  try {
    const parsed: unknown = JSON.parse(key);
    return Array.isArray(parsed) && parsed[0] === directory;
  } catch {
    return false;
  }
}

/** IndexedDB に push の状態を保存する */
export class IndexedDbPushStateStore {
  #database: Promise<IDBDatabase> | undefined;

  /** データベースを開く */
  #open(): Promise<IDBDatabase> {
    if (this.#database === undefined) {
      const opening = openPushStateDatabase();
      this.#database = opening;
      // 開けなかった Promise を残すと、同じインスタンスからの再試行が失敗し続ける。
      // 失敗した場合だけ捨てて、次の呼び出しで開き直す
      void (async () => {
        try {
          await opening;
        } catch {
          if (this.#database === opening) {
            this.#database = undefined;
          }
        }
      })();
    }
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
    try {
      assertPushState(value);
    } catch (error) {
      throw new PushStateResetRequiredError(
        error instanceof Error ? error.message : String(error),
        { cause: error },
      );
    }
    return value;
  }

  /** 保存されている状態のキーをすべて返す */
  async listKeys(): Promise<readonly string[]> {
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readonly");
    const keys = await requestResult(transaction.objectStore(STORE_NAME).getAllKeys());
    await transactionDone(transaction);
    return keys.filter((key): key is string => typeof key === "string");
  }

  async put(id: string, state: PushState): Promise<void> {
    assertPushState(state);
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readwrite", { durability: "strict" });
    const stored: StoredPushState = { ...state, id };
    transaction.objectStore(STORE_NAME).put(stored);
    await transactionDone(transaction);
  }

  /** 状態を削除する */
  async delete(id: string): Promise<void> {
    const database = await this.#open();
    const transaction = database.transaction(STORE_NAME, "readwrite", { durability: "strict" });
    transaction.objectStore(STORE_NAME).delete(id);
    await transactionDone(transaction);
  }
}

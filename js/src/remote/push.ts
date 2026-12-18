// 確定済みのローカルの Iceberg テーブルを、S3 と Iceberg REST Catalog へ push する。
//
// ローカルのデータファイルと、リモートの場所を持つ manifest、manifest list を
// アップロードし、Iceberg REST の updateTable で snapshot を commit する。初回は
// namespace とテーブルを作り、2 回目以降は既存のテーブルを読み込んで commit する。
//
// 根拠: Apache Iceberg REST Catalog OpenAPI の updateTable と TableUpdate、
// Apache Iceberg Table Spec の Snapshot と Manifest。仕様は将来変更される可能性がある。

// oxlint-disable import/max-dependencies -- リモートの公開 API と再試行を 1 か所で扱うため

import type { CatalogRecord } from "../iceberg/catalog.ts";
import { buildIcebergFromFields } from "../iceberg/export.ts";
import type { IcebergTableData } from "../iceberg/export.ts";
import type { CatalogSnapshot } from "../iceberg/store.ts";
import type { Snapshot } from "../store.ts";
import {
  assertSameTableShape,
  remoteBindingOf,
  snapshotWithRemoteIds,
  tableShapeOf,
} from "./field_ids.ts";
import type { TableShape } from "./field_ids.ts";
import { IcebergRestCatalogError } from "./iceberg_rest_catalog.ts";
import type { IcebergRestCatalogClient } from "./iceberg_rest_catalog.ts";
import type {
  AddSnapshotUpdate,
  CommitTableRequest,
  LoadTableResult,
  Snapshot as IcebergSnapshot,
  TableRequirement,
  TableMetadata,
  TableUpdate,
} from "./iceberg_rest_types.ts";
import { parseTableMetadataBytes } from "./iceberg_rest_types.ts";
import { parseJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import { readManifestList } from "./manifest_list.ts";
import { IndexedDbPushStateStore } from "./push_state.ts";
import type { CompletedPush, PendingPush, PushState } from "./push_state.ts";
import type { S3ObjectClient } from "./s3.ts";
import { uuidV7 } from "./uuid.ts";

/** push の状態を保存する IndexedDB のストア */
const defaultPushStateStore = new IndexedDbPushStateStore();

/** push 先の Iceberg REST Catalog と S3 */
export interface RemotePushTarget {
  /** 書き込み先のカタログクライアント */
  readonly catalog: IcebergRestCatalogClient;
  /** オブジェクトをアップロードするクライアント */
  readonly storage: S3ObjectClient;
  /** 書き込み先の名前空間 */
  readonly namespace: readonly string[];
  /** 書き込み先のテーブル名 */
  readonly table: string;
  /** 末尾のスラッシュを除いたストアのルート。省略した場合はカタログが保存先を決める */
  readonly storePath?: string;
}

/** 1 回分の push の指定 */
export interface PushTableOptions {
  /** push するローカルのカタログスナップショット */
  readonly snapshot: CatalogSnapshot;
  /** ローカルのテーブル名 */
  readonly table: string;
  /** push 先 */
  readonly target: RemotePushTarget;
  /** push 状態をカタログやストレージの接続先ごとに分けるためのキー */
  readonly stateScope?: string;
  /** カタログ競合時の再試行設定 */
  readonly conflictRetry?: ConflictRetryOptions;
}

/** カタログ競合時の再試行設定 */
export interface ConflictRetryOptions {
  /** 合計の試行回数。1 以上。既定は 3 */
  readonly maxAttempts?: number;
  /** 最初の再試行までの待ち時間 (ミリ秒)。既定は 100 */
  readonly initialDelayMs?: number;
}

/** 1 回分の push の結果 */
export interface PushTableResult {
  /** カタログにテーブルが無かったので作ったか */
  readonly created: boolean;
  /** push したローカルのスナップショット ID */
  readonly localSnapshotId: bigint;
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
  /** commit したリモートのスナップショット ID */
  readonly remoteSnapshotId: bigint;
}

/** JSON の値がオブジェクトかどうかを返す */
function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** JSON のオブジェクトを取り出す。存在しなければ失敗する */
function objectOf(value: JsonValue | undefined, path: string): JsonObject {
  if (!isJsonObject(value)) {
    throw new Error(`iceberg metadata is not an object: path=${path}`);
  }
  return value;
}

/** JSON の整数を bigint にする。安全な整数と bigint だけを受け付ける */
function bigintOf(value: JsonValue | undefined, path: string): bigint {
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  throw new Error(`iceberg metadata has no integer: path=${path}`);
}

/** JSON の整数を number にする */
function numberValueOf(value: JsonValue | undefined, path: string): number {
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    return value;
  }
  throw new Error(`iceberg metadata has no integer: path=${path}`);
}

/** JSON の文字列を取り出す */
function stringValueOf(value: JsonValue | undefined, path: string): string {
  if (typeof value === "string") {
    return value;
  }
  throw new Error(`iceberg metadata has no string: path=${path}`);
}

/** JSON の値が配列かどうかを返す */
function isJsonArray(value: JsonValue | undefined): value is readonly JsonValue[] {
  return Array.isArray(value);
}

/** JSON の配列を取り出す */
function arrayOf(value: JsonValue | undefined, path: string): readonly JsonValue[] {
  if (!isJsonArray(value)) {
    throw new TypeError(`iceberg metadata has no array: path=${path}`);
  }
  return value;
}

/** JSON の任意の整数を bigint にする */
function optionalBigintOf(value: JsonValue | undefined, path: string): bigint | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return bigintOf(value, path);
}

/** スナップショットの summary を読む */
function summaryOf(value: JsonValue | undefined, path: string): Readonly<Record<string, string>> {
  const object = objectOf(value, path);
  const summary: Record<string, string> = {};
  for (const [name, entry] of Object.entries(object)) {
    summary[name] = stringValueOf(entry, `${path}.${name}`);
  }
  return summary;
}

/** 生成した metadata の現在のスナップショットを、REST の型に変換する */
function snapshotOfMetadata(metadataBytes: Uint8Array): IcebergSnapshot {
  const root = objectOf(parseJson(new TextDecoder().decode(metadataBytes)), "metadata");
  const currentSnapshotId = bigintOf(root["current-snapshot-id"], "metadata.current-snapshot-id");
  const snapshots = arrayOf(root["snapshots"], "metadata.snapshots");
  let snapshot: JsonObject | undefined;
  for (const entry of snapshots) {
    if (
      isJsonObject(entry) &&
      bigintOf(entry["snapshot-id"], "metadata.snapshots.snapshot-id") === currentSnapshotId
    ) {
      snapshot = entry;
      break;
    }
  }
  if (snapshot === undefined) {
    throw new Error(
      `iceberg metadata has no current snapshot: snapshot-id=${currentSnapshotId.toString()}`,
    );
  }
  const parentSnapshotId = optionalBigintOf(
    snapshot["parent-snapshot-id"],
    "metadata.snapshots.parent-snapshot-id",
  );
  const schemaIdValue = snapshot["schema-id"];
  const schemaId =
    schemaIdValue === undefined
      ? undefined
      : numberValueOf(schemaIdValue, "metadata.snapshots.schema-id");
  const firstRowId = optionalBigintOf(snapshot["first-row-id"], "metadata.snapshots.first-row-id");
  const addedRows = optionalBigintOf(snapshot["added-rows"], "metadata.snapshots.added-rows");
  return {
    snapshotId: currentSnapshotId,
    sequenceNumber: bigintOf(snapshot["sequence-number"], "metadata.snapshots.sequence-number"),
    timestampMs: bigintOf(snapshot["timestamp-ms"], "metadata.snapshots.timestamp-ms"),
    manifestList: stringValueOf(snapshot["manifest-list"], "metadata.snapshots.manifest-list"),
    summary: summaryOf(snapshot["summary"], "metadata.snapshots.summary"),
    ...(parentSnapshotId === undefined ? {} : { parentSnapshotId }),
    ...(schemaId === undefined ? {} : { schemaId }),
    ...(firstRowId === undefined ? {} : { firstRowId }),
    ...(addedRows === undefined ? {} : { addedRows }),
  };
}

/** ローカルのテーブルのストアのディレクトリを返す */
function localDirectoryOf(record: CatalogRecord): string {
  const prefix = "opfs://";
  const suffix = `/tables/${record.table}`;
  if (!record.tablePath.startsWith(prefix) || !record.tablePath.endsWith(suffix)) {
    throw new Error(`local table path is not an OPFS table: path=${record.tablePath}`);
  }
  const directory = record.tablePath.slice(prefix.length, record.tablePath.length - suffix.length);
  if (directory === "") {
    throw new Error(`local table path has no directory: path=${record.tablePath}`);
  }
  return directory;
}

/** リモートへ作るテーブルのプロパティを、ローカルの metadata から取り出す */
function propertiesOf(metadata: TableMetadata): Readonly<Record<string, string>> {
  const properties: Record<string, string> = {};
  for (const [name, value] of Object.entries(metadata.properties)) {
    // 名前の対応表はローカルのフィールド ID を参照するため、リモートへは渡さない
    if (name !== "schema.name-mapping.default") {
      properties[name] = value;
    }
  }
  return properties;
}

/** カタログへの接続前に、テーブル作成と増分管理に使うルートをそろえる */
export function normalizePushStorePath(storePath?: string): string | undefined {
  if (storePath === undefined) {
    return undefined;
  }
  if (typeof storePath !== "string") {
    throw new TypeError(`Store.push.storePath must be a string: actual=${typeof storePath}`);
  }
  // 空の指定を省略とみなすと、意図せずカタログが選んだ場所にテーブルを作ってしまう
  const normalized = storePath.replace(/\/+$/u, "");
  if (normalized === "") {
    throw new TypeError("Store.push.storePath must not be empty after removing trailing slashes");
  }
  return normalized;
}

/** リモートのテーブルを読み込む。初回だけ、無ければ namespace とテーブルを作る */
async function loadOrCreateTable(
  options: PushTableOptions,
  localMetadata: TableMetadata,
  shape: TableShape,
  state: PushState | undefined,
): Promise<{ readonly result: LoadTableResult; readonly created: boolean }> {
  const { catalog, namespace, table, storePath } = options.target;
  try {
    const result = await catalog.loadTable(namespace, table);
    return { result, created: false };
  } catch (error) {
    if (!(error instanceof IcebergRestCatalogError) || error.status !== 404) {
      throw error;
    }
    if (state !== undefined) {
      // 前回の宛先を見失っても、同名のテーブルを新設して差分だけを送ってはいけない。
      throw new Error(`previously bound remote table is missing: table=${options.target.table}`, {
        cause: error,
      });
    }
  }
  if (!(await catalog.namespaceExists(namespace))) {
    await catalog.createNamespace(namespace, { owner: "ake" });
  }
  // Apache Iceberg REST Catalog OpenAPI の CreateTableRequest では location は任意。
  // Amazon S3 Tables などが保存先を決める場合は送らない。仕様は将来変更される可能性がある。
  const result = await catalog.createTable(namespace, {
    name: table,
    ...(storePath === undefined ? {} : { location: `${storePath}/tables/${table}` }),
    // ローカルの ID をそのまま送る。カタログが採番し直した場合だけ送信分を変換する。
    schema: shape.schema,
    partitionSpec: shape.partitionSpec,
    properties: propertiesOf(localMetadata),
  });
  return { result, created: true };
}

/** リモートの場所へデータファイルと manifest をアップロードする */
async function uploadTable(table: IcebergTableData, storage: S3ObjectClient): Promise<void> {
  for (const dataFile of table.dataFiles) {
    const bytes = new Uint8Array(await dataFile.file.arrayBuffer());
    await storage.put(dataFile.path, bytes);
  }
  for (const manifest of table.manifests) {
    await storage.put(manifest.path, manifest.bytes);
  }
  for (const manifest of table.deleteManifests) {
    await storage.put(manifest.path, manifest.bytes);
  }
  await storage.put(table.manifestListPath, table.manifestListBytes);
}

/** 生成したリモート用の metadata を、REST の update にする */
function updatesOf(
  snapshot: IcebergSnapshot,
  remoteMetadata: TableMetadata,
): readonly TableUpdate[] {
  const withParent: IcebergSnapshot = {
    ...snapshot,
    ...(remoteMetadata.currentSnapshotId === null
      ? {}
      : { parentSnapshotId: remoteMetadata.currentSnapshotId }),
  };
  const addSnapshot: AddSnapshotUpdate = { action: "add-snapshot", snapshot: withParent };
  return [
    addSnapshot,
    {
      action: "set-snapshot-ref",
      refName: "main",
      snapshotId: withParent.snapshotId,
      type: "branch",
    },
  ];
}

/**
 * リモートの現在のスナップショットが参照する manifest を、引き継ぎ用の JSON にする
 *
 * リモートにデータが無い場合は空の配列を返す。削除 manifest を引き継ぐと
 * 削除ベクターまで正しく扱う必要があるため、現時点では明示的に拒否する。
 */
async function remoteManifestEntriesOf(
  options: PushTableOptions,
  remoteMetadata: TableMetadata,
): Promise<string> {
  if (remoteMetadata.currentSnapshotId === null) {
    return "[]";
  }
  const current = remoteMetadata.snapshots.find(
    (snapshot) => snapshot.snapshotId === remoteMetadata.currentSnapshotId,
  );
  if (current === undefined) {
    throw new Error(
      `remote current snapshot is missing from metadata: table=${options.target.table}, snapshot-id=${remoteMetadata.currentSnapshotId.toString()}`,
    );
  }
  if (!current.manifestList.startsWith("s3://")) {
    throw new Error(
      `remote manifest list must be an s3 URI: table=${options.target.table}, path=${current.manifestList}`,
    );
  }
  const manifestListBytes = await options.target.storage.get(current.manifestList);
  if (manifestListBytes === undefined) {
    throw new Error(
      `remote manifest list is missing: table=${options.target.table}, path=${current.manifestList}`,
    );
  }
  const entries = readManifestList(manifestListBytes);
  if (entries.some((entry) => entry.content !== 0)) {
    throw new Error(
      `remote table has deletion manifests, which push does not support: table=${options.target.table}`,
    );
  }
  return JSON.stringify(entries);
}

/** ローカルの現在のスナップショットに含まれるデータファイルの相対パスを返す */
function localFilesOf(record: CatalogRecord): readonly string[] {
  return record.dataFiles.map((file) => file.relativePath).toSorted();
}

/** 指定したデータファイルだけを含むスナップショットを作る */
function snapshotOfFiles(options: PushTableOptions, filePaths: readonly string[]): Snapshot {
  const wanted = new Set(filePaths);
  const segments = options.snapshot.segments.filter(
    (segment) => segment.table === options.table && wanted.has(segment.path),
  );
  if (segments.length !== filePaths.length) {
    throw new Error(
      `local snapshot is missing data files: table=${options.table}, expected=${filePaths.length}, actual=${segments.length}`,
    );
  }
  return {
    segments,
    getFile: (segment) => options.snapshot.getFile(segment),
    close: () => Promise.resolve(),
  };
}

/** push 先を識別する状態のキーを返す */
function pushStateIdOf(directory: string, target: RemotePushTarget, stateScope: string): string {
  // 配列内の undefined は JSON の null になり、明示したルートの文字列と区別できる
  return JSON.stringify([directory, stateScope, target.storePath, target.namespace, target.table]);
}

/** 競合時の再試行設定を既定値で補う */
function normalizeConflictRetry(
  options: ConflictRetryOptions | undefined,
): Required<ConflictRetryOptions> {
  const maxAttempts = options?.maxAttempts ?? 3;
  const initialDelayMs = options?.initialDelayMs ?? 100;
  if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
    throw new TypeError(
      `conflictRetry.maxAttempts must be a positive integer: actual=${String(maxAttempts)}`,
    );
  }
  if (!Number.isSafeInteger(initialDelayMs) || initialDelayMs < 0) {
    throw new TypeError(
      `conflictRetry.initialDelayMs must be a non-negative integer: actual=${String(initialDelayMs)}`,
    );
  }
  return { maxAttempts, initialDelayMs };
}

/** 指定した時間だけ待つ */
function delay(milliseconds: number): Promise<void> {
  if (milliseconds === 0) {
    return Promise.resolve();
  }
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, milliseconds);
  return promise;
}

/** 初送と再送で同じ経路を使い、応答を確認するまでは pending を残す */
async function commitPendingPush(
  target: RemotePushTarget,
  local: TableShape,
  stateId: string,
  state: PushState,
  pending: PendingPush,
  alreadyCommitted: boolean,
): Promise<CompletedPush> {
  if (!alreadyCommitted) {
    try {
      const committed = await target.catalog.updateTable(
        target.namespace,
        target.table,
        pending.request,
        {
          idempotencyKey: pending.idempotencyKey,
        },
      );
      // commit で別のテーブルや列の情報が返っても、保存済みの対応は上書きしない。
      remoteBindingOf(local, tableShapeOf(committed.metadata), state.binding);
      if (committed.metadata.currentSnapshotId !== pending.remoteSnapshotId) {
        throw new Error(`remote commit returned a different snapshot: table=${target.table}`);
      }
    } catch (error) {
      if (error instanceof IcebergRestCatalogError && error.status >= 400 && error.status < 500) {
        // 確定した 4xx の後は新しいキーを使う。競合した初回の push でも対応表は残す。
        await defaultPushStateStore.put(stateId, state);
      }
      throw error;
    }
  }
  const completed: CompletedPush = {
    created: pending.created,
    files: pending.files,
    localSnapshotId: pending.localSnapshotId,
    tableUuid: pending.tableUuid,
    location: pending.location,
    remoteSnapshotId: pending.remoteSnapshotId,
  };
  await defaultPushStateStore.put(stateId, { ...state, last: completed });
  return completed;
}

/** 1 回分の push を試す */
async function pushTableAttempt(
  options: PushTableOptions,
  localMetadata: TableMetadata,
  localSnapshotId: bigint,
  record: CatalogRecord,
  stateId: string,
  attempt: { created: boolean },
): Promise<PushTableResult> {
  // 同じ snapshot の再 push と pending の解決でも、差分の有無を判定する前に必ず照合する。
  const saved = await defaultPushStateStore.get(stateId);
  const local = tableShapeOf(localMetadata);
  const loaded = await loadOrCreateTable(options, localMetadata, local, saved);
  if (loaded.created) {
    attempt.created = true;
  }
  const remoteMetadata = loaded.result.metadata;
  const remote = tableShapeOf(remoteMetadata);
  const binding = remoteBindingOf(local, remote, saved?.binding);
  const state: PushState = {
    writerId: saved?.writerId ?? uuidV7(),
    binding: binding.identity,
    ...(saved?.last === undefined ? {} : { last: saved.last }),
  };
  if (saved?.binding.fields.length !== binding.identity.fields.length) {
    // 初回と末尾追加時は、アップロード失敗後にも ID の変更を検出できるよう先に保存する。
    await defaultPushStateStore.put(stateId, { ...saved, ...state });
  }
  if (saved?.pending !== undefined) {
    const completed = await commitPendingPush(
      options.target,
      local,
      stateId,
      state,
      saved.pending,
      remoteMetadata.currentSnapshotId === saved.pending.remoteSnapshotId,
    );
    if (completed.localSnapshotId === localSnapshotId) {
      return completed;
    }
    // 保留していた commit の後にもローカルの更新がある。確定後の metadata で差分を計算する。
    return pushTableAttempt(options, localMetadata, localSnapshotId, record, stateId, attempt);
  }
  if (state.last?.localSnapshotId === localSnapshotId) {
    return state.last;
  }
  const currentFiles = localFilesOf(record);
  let newFiles = currentFiles;
  if (state.last !== undefined) {
    const previousFiles = new Set(state.last.files);
    const currentFileSet = new Set(currentFiles);
    const removedFiles = [...previousFiles].filter((path) => !currentFileSet.has(path));
    if (removedFiles.length > 0) {
      throw new Error(
        `local table files were replaced since the last push: table=${options.table}, files=${removedFiles.join(",")}`,
      );
    }
    newFiles = currentFiles.filter((path) => !previousFiles.has(path));
    if (newFiles.length === 0) {
      return state.last;
    }
  }
  if (newFiles.length === 0) {
    throw new Error(`local table has no data files to push: table=${options.table}`);
  }
  const remoteManifests = await remoteManifestEntriesOf(options, remoteMetadata);
  const remoteLocation = remoteMetadata.location.replace(/\/+$/u, "");
  const writerStorePath = `${remoteLocation}/writers/${state.writerId}`;
  const nextSequence = remoteMetadata.lastSequenceNumber + 1n;
  if (nextSequence > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new Error(`remote table sequence number is too large: table=${options.target.table}`);
  }
  const localSnapshot = snapshotOfFiles(options, newFiles);
  const snapshotToUpload = await snapshotWithRemoteIds(localSnapshot, binding.fieldIdMapping);
  const table = await buildIcebergFromFields({
    directory: localDirectoryOf(record),
    storePath: writerStorePath,
    schemaId: remoteMetadata.currentSchemaId,
    partitionColumnId: binding.partitionColumnId,
    partitionFieldIds: binding.partitionFieldIds,
    table: options.table,
    snapshot: snapshotToUpload,
    fields: binding.fields,
    partition: remote.partition,
    version: Number(nextSequence),
    nextRowId: remoteMetadata.nextRowId,
    properties: propertiesOf(localMetadata),
    previousManifests: remoteManifests,
    tableUuid: remoteMetadata.tableUuid,
  });
  const generatedMetadata = parseTableMetadataBytes(table.metadataBytes);
  assertSameTableShape(remote, tableShapeOf(generatedMetadata));
  const snapshot = snapshotOfMetadata(table.metadataBytes);
  if (snapshot.schemaId !== remoteMetadata.currentSchemaId) {
    throw new Error(
      `remote snapshot schema differs from the table: expected=${remoteMetadata.currentSchemaId}, actual=${String(snapshot.schemaId)}`,
    );
  }
  await uploadTable(table, options.target.storage);
  const request: CommitTableRequest = {
    requirements: [
      { type: "assert-table-uuid", uuid: remoteMetadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: remoteMetadata.currentSnapshotId },
      { type: "assert-current-schema-id", currentSchemaId: remoteMetadata.currentSchemaId },
      { type: "assert-default-spec-id", defaultSpecId: remoteMetadata.defaultSpecId },
    ] satisfies readonly TableRequirement[],
    updates: updatesOf(snapshot, remoteMetadata),
  };
  const pendingPush: PendingPush = {
    created: loaded.created,
    files: currentFiles,
    localSnapshotId,
    remoteSnapshotId: snapshot.snapshotId,
    idempotencyKey: uuidV7(),
    request,
    tableUuid: remoteMetadata.tableUuid,
    location: remoteMetadata.location,
  };
  await defaultPushStateStore.put(stateId, { ...state, pending: pendingPush });
  return commitPendingPush(options.target, local, stateId, state, pendingPush, false);
}

/**
 * 1 回分の push を行う
 *
 * カタログの競合時は、最新のリモートの状態を読み込み直して新しい
 * Idempotency-Key で再試行する。競合以外の失敗では再試行せず、保留中の
 * commit を残して呼び出し側の再試行に任せる。
 */
export async function pushTable(options: PushTableOptions): Promise<PushTableResult> {
  const record = options.snapshot.records.get(options.table);
  if (record === undefined) {
    throw new Error(`local table is not in the snapshot: table=${options.table}`);
  }
  if (options.target.table !== options.table) {
    throw new Error(
      `remote table name must match local table name: local=${options.table}, remote=${options.target.table}`,
    );
  }
  if ((record.deleteFiles ?? []).length > 0) {
    throw new Error(`remote push does not support deletion vectors yet: table=${options.table}`);
  }
  const localMetadata = parseTableMetadataBytes(record.metadataBytes);
  if (localMetadata.currentSnapshotId === null) {
    throw new Error(`local table has no snapshot to push: table=${options.table}`);
  }
  const localSnapshotId = localMetadata.currentSnapshotId;
  const stateId = pushStateIdOf(localDirectoryOf(record), options.target, options.stateScope ?? "");
  const retry = normalizeConflictRetry(options.conflictRetry);
  // 同じ保存先への並行した初回 push が、互いの対応表や pending を上書きしないようにする。
  const pushed = await navigator.locks.request(`ake:remote-push:${stateId}`, async () => {
    const attempt = { created: false };
    for (let attemptNumber = 1; ; attemptNumber += 1) {
      try {
        const result = await pushTableAttempt(
          options,
          localMetadata,
          localSnapshotId,
          record,
          stateId,
          attempt,
        );
        return attempt.created && !result.created ? { ...result, created: true } : result;
      } catch (error) {
        if (
          !(error instanceof IcebergRestCatalogError) ||
          error.kind !== "conflict" ||
          attemptNumber >= retry.maxAttempts
        ) {
          throw error;
        }
        await delay(retry.initialDelayMs * 2 ** (attemptNumber - 1));
      }
    }
  });
  return pushed;
}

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
import type { IcebergFieldDefinition, IcebergTableData } from "../iceberg/export.ts";
import type { CatalogSnapshot } from "../iceberg/store.ts";
import { isTimeTransform, partitionTransformOf } from "../partition.ts";
import type { PartitionDefinition, PartitionSpec as AkePartitionSpec } from "../partition.ts";
import { IcebergRestCatalogError } from "./iceberg_rest_catalog.ts";
import type { IcebergRestCatalogClient } from "./iceberg_rest_catalog.ts";
import type {
  AddSnapshotUpdate,
  CommitTableResponse,
  CommitTableRequest,
  LoadTableResult,
  PartitionSpec as IcebergPartitionSpec,
  Schema as IcebergSchema,
  Snapshot as IcebergSnapshot,
  TableRequirement,
  TableMetadata,
  TableUpdate,
} from "./iceberg_rest_types.ts";
import { parseTableMetadata } from "./iceberg_rest_types.ts";
import { parseJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import { readManifestList } from "./manifest_list.ts";
import { IndexedDbPushStateStore } from "./push_state.ts";
import type { CompletedPush, PendingPush, PushState, PushStateStore } from "./push_state.ts";
import type { S3ObjectClient } from "./s3.ts";
import { uuidV7 } from "./uuid.ts";

/** ローカルの Iceberg がパーティション用に追加するカラム名 */
const PARTITION_COLUMN_NAME = "_ake_partition_start";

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

/** 現在のスキーマを返す */
function currentSchemaOf(metadata: TableMetadata): IcebergSchema {
  const schema = metadata.schemas.find(
    (candidate) => candidate.schemaId === metadata.currentSchemaId,
  );
  if (schema === undefined) {
    throw new Error(
      `iceberg metadata has no current schema: schema-id=${metadata.currentSchemaId}`,
    );
  }
  return schema;
}

/** 現在の partition spec を返す */
function currentPartitionSpecOf(metadata: TableMetadata): IcebergPartitionSpec {
  const spec = metadata.partitionSpecs.find(
    (candidate) => candidate.specId === metadata.defaultSpecId,
  );
  if (spec === undefined) {
    throw new Error(
      `iceberg metadata has no default partition spec: spec-id=${metadata.defaultSpecId}`,
    );
  }
  return spec;
}

/** Iceberg の型名を、Ake の Iceberg フィールドの型に変換する */
function fieldTypeOf(type: JsonValue): IcebergFieldDefinition["type"] {
  if (typeof type !== "string") {
    throw new TypeError(`unsupported iceberg field type for push: type=${JSON.stringify(type)}`);
  }
  switch (type) {
    case "boolean": {
      return "boolean";
    }
    case "int": {
      return "int32";
    }
    case "long": {
      return "int64";
    }
    case "float": {
      return "float32";
    }
    case "double": {
      return "float64";
    }
    case "binary": {
      return "binary";
    }
    case "string": {
      return "string";
    }
    case "timestamptz": {
      return "timestamp";
    }
    case "variant": {
      return "variant";
    }
    default: {
      throw new Error(`unsupported iceberg field type for push: type=${type}`);
    }
  }
}

/** ローカルの現在のスキーマから、Iceberg の生成に渡すフィールドを作る */
function fieldsOf(metadata: TableMetadata): readonly IcebergFieldDefinition[] {
  return currentSchemaOf(metadata)
    .fields.filter((field) => field.name !== PARTITION_COLUMN_NAME)
    .map((field) => ({
      name: field.name,
      type: fieldTypeOf(field.type),
      nullable: !field.required,
    }));
}

/** ローカルの partition spec の履歴を、Iceberg の生成に渡す指定を作る */
function partitionsOf(metadata: TableMetadata): readonly AkePartitionSpec[] {
  const schema = currentSchemaOf(metadata);
  const columnNames = new Map(schema.fields.map((field) => [field.id, field.name]));
  return metadata.partitionSpecs
    .toSorted((left, right) => (left.specId ?? 0) - (right.specId ?? 0))
    .map((spec, index) => {
      if (spec.specId !== index) {
        throw new Error(
          `iceberg partition spec ids are not contiguous: expected=${index}, actual=${String(spec.specId)}`,
        );
      }
      return spec.fields.map((field): PartitionDefinition => {
        const transform = partitionTransformOf(field.transform);
        if (transform === undefined) {
          throw new Error(`unsupported partition transform for push: transform=${field.transform}`);
        }
        if (isTimeTransform(transform)) {
          return { transform };
        }
        const column = columnNames.get(field.sourceId);
        if (column === undefined || column === PARTITION_COLUMN_NAME) {
          throw new Error(`unsupported partition source for push: source-id=${field.sourceId}`);
        }
        return { column, transform };
      });
    });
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

/** リモートのテーブルと生成した metadata のスキーマと partition spec が同じか確かめる */
function assertSameTableShape(
  remote: TableMetadata,
  generated: TableMetadata,
  table: string,
): void {
  if (
    JSON.stringify(currentSchemaOf(remote)) !== JSON.stringify(currentSchemaOf(generated)) ||
    JSON.stringify(remote.partitionSpecs) !== JSON.stringify(generated.partitionSpecs) ||
    JSON.stringify(currentPartitionSpecOf(remote)) !==
      JSON.stringify(currentPartitionSpecOf(generated))
  ) {
    throw new Error(
      `remote table schema or partition spec differs from the local table: table=${table}`,
    );
  }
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

/** リモートのテーブルを読み込む。無ければ namespace とテーブルを作る */
async function loadOrCreateTable(
  options: PushTableOptions,
  localMetadata: TableMetadata,
): Promise<{ readonly result: LoadTableResult; readonly created: boolean }> {
  const { catalog, namespace, table, storePath } = options.target;
  try {
    const result = await catalog.loadTable(namespace, table);
    return { result, created: false };
  } catch (error) {
    if (!(error instanceof IcebergRestCatalogError) || error.status !== 404) {
      throw error;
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
    schema: currentSchemaOf(localMetadata),
    partitionSpec: currentPartitionSpecOf(localMetadata),
    properties: {
      ...propertiesOf(localMetadata),
      // Ake は v3 の snapshot を書くため、テーブルも v3 で作る
      "format-version": String(localMetadata.formatVersion),
    },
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
function snapshotOfFiles(options: PushTableOptions, filePaths: readonly string[]): CatalogSnapshot {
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
    records: options.snapshot.records,
    getDeleteFile: (file) => options.snapshot.getDeleteFile(file),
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

/** 再試行待ちの状態だけを消す */
function withoutPending(state: PushState | undefined): PushState {
  return {
    ...(state?.writerId === undefined ? {} : { writerId: state.writerId }),
    ...(state?.last === undefined ? {} : { last: state.last }),
  };
}

/** 保留中の commit を、同じキーと同じ本文で再送する */
async function replayPendingPush(
  options: PushTableOptions,
  pending: PendingPush,
): Promise<CompletedPush> {
  const committed: CommitTableResponse = await options.target.catalog.updateTable(
    options.target.namespace,
    options.target.table,
    pending.request,
    { idempotencyKey: pending.idempotencyKey },
  );
  return {
    created: pending.created,
    files: pending.files,
    localSnapshotId: pending.localSnapshotId,
    tableUuid: committed.metadata.tableUuid,
    location: pending.location,
    remoteSnapshotId: pending.remoteSnapshotId,
  };
}

/** 再試行待ちの push を解決する。同じローカルのスナップショットなら結果を返す */
async function resolvePendingPush(
  options: PushTableOptions,
  stateStore: PushStateStore,
  stateId: string,
  state: PushState | undefined,
  pending: PendingPush,
  localSnapshotId: bigint,
): Promise<{ readonly state: PushState; readonly result?: PushTableResult }> {
  let remote: LoadTableResult | undefined;
  try {
    remote = await options.target.catalog.loadTable(options.target.namespace, options.target.table);
  } catch (error) {
    if (!(error instanceof IcebergRestCatalogError) || error.status !== 404) {
      throw error;
    }
    // 保留中の push が指すテーブルが無い場合は、再送対象を破棄して最初から作り直す
    const cleared = withoutPending(state);
    await stateStore.put(stateId, cleared);
    return { state: cleared };
  }
  if (remote.metadata.currentSnapshotId === pending.remoteSnapshotId) {
    // 応答だけを失った場合、既に commit が通っている。再送しない
    const completed: CompletedPush = {
      created: pending.created,
      files: pending.files,
      localSnapshotId: pending.localSnapshotId,
      remoteSnapshotId: pending.remoteSnapshotId,
      tableUuid: pending.tableUuid,
      location: pending.location,
    };
    const nextState: PushState = {
      ...(state?.writerId === undefined ? {} : { writerId: state.writerId }),
      last: completed,
    };
    await stateStore.put(stateId, nextState);
    return pending.localSnapshotId === localSnapshotId
      ? { state: nextState, result: completed }
      : { state: nextState };
  }
  try {
    const completed = await replayPendingPush(options, pending);
    const nextState: PushState = {
      ...(state?.writerId === undefined ? {} : { writerId: state.writerId }),
      last: completed,
    };
    await stateStore.put(stateId, nextState);
    return pending.localSnapshotId === localSnapshotId
      ? { state: nextState, result: completed }
      : { state: nextState };
  } catch (error) {
    if (error instanceof IcebergRestCatalogError && error.status >= 400 && error.status < 500) {
      const cleared = withoutPending(state);
      await stateStore.put(stateId, cleared);
    }
    throw error;
  }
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
  const stateStore = defaultPushStateStore;
  let state = await stateStore.get(stateId);
  if (state?.pending !== undefined) {
    const resolved = await resolvePendingPush(
      options,
      stateStore,
      stateId,
      state,
      state.pending,
      localSnapshotId,
    );
    if (resolved.result !== undefined) {
      return resolved.result;
    }
    const { state: resolvedState } = resolved;
    state = resolvedState;
  }
  if (state?.last !== undefined && state.last.localSnapshotId === localSnapshotId) {
    // 前回の push と同じローカルのスナップショットなので、リモートへは送らない
    return state.last;
  }
  const loaded = await loadOrCreateTable(options, localMetadata);
  if (loaded.created) {
    attempt.created = true;
  }
  const remoteMetadata = loaded.result.metadata;
  if (remoteMetadata.formatVersion > 3) {
    throw new Error(
      `remote table format version is newer than Ake supports: table=${options.target.table}, actual=${remoteMetadata.formatVersion}`,
    );
  }
  if (localMetadata.partitionSpecs.length > 1) {
    throw new Error(
      `remote push does not support partition spec history yet: table=${options.table}, specs=${String(localMetadata.partitionSpecs.length)}`,
    );
  }
  const currentFiles = localFilesOf(record);
  let newFiles = currentFiles;
  if (state?.last !== undefined) {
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
  let writerId = state?.writerId;
  if (writerId === undefined) {
    writerId = uuidV7();
    state = { ...state, writerId };
    await stateStore.put(stateId, state);
  }
  const remoteManifests = await remoteManifestEntriesOf(options, remoteMetadata);
  const remoteLocation = remoteMetadata.location.replace(/\/+$/u, "");
  const writerStorePath = `${remoteLocation}/writers/${writerId}`;
  const nextSequence = remoteMetadata.lastSequenceNumber + 1n;
  if (nextSequence > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new Error(`remote table sequence number is too large: table=${options.target.table}`);
  }
  const table = await buildIcebergFromFields({
    directory: localDirectoryOf(record),
    storePath: writerStorePath,
    schemaId: remoteMetadata.currentSchemaId,
    table: options.table,
    snapshot: snapshotOfFiles(options, newFiles),
    fields: fieldsOf(localMetadata),
    partitions: partitionsOf(localMetadata),
    defaultSpecId: localMetadata.defaultSpecId,
    version: Number(nextSequence),
    nextRowId: remoteMetadata.nextRowId,
    properties: propertiesOf(localMetadata),
    previousManifests: remoteManifests,
    tableUuid: remoteMetadata.tableUuid,
  });
  const generatedMetadata = parseTableMetadata(
    parseJson(new TextDecoder().decode(table.metadataBytes)),
  );
  assertSameTableShape(remoteMetadata, generatedMetadata, options.target.table);
  const snapshot = snapshotOfMetadata(table.metadataBytes);
  if (snapshot.schemaId !== remoteMetadata.currentSchemaId) {
    throw new Error(
      `remote snapshot schema differs from the table: expected=${remoteMetadata.currentSchemaId}, actual=${String(snapshot.schemaId)}`,
    );
  }
  await uploadTable(table, options.target.storage);
  const updates: TableUpdate[] = [];
  if (remoteMetadata.formatVersion < 3) {
    // すでに v2 で作られたテーブルも、v3 の snapshot を commit する前に v3 へ上げる
    updates.push({ action: "upgrade-format-version", formatVersion: 3 });
  }
  updates.push(...updatesOf(snapshot, remoteMetadata));
  const request: CommitTableRequest = {
    requirements: [
      { type: "assert-table-uuid", uuid: remoteMetadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: remoteMetadata.currentSnapshotId },
      { type: "assert-current-schema-id", currentSchemaId: remoteMetadata.currentSchemaId },
      { type: "assert-default-spec-id", defaultSpecId: remoteMetadata.defaultSpecId },
    ] satisfies readonly TableRequirement[],
    updates,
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
  state = {
    writerId,
    ...(state?.last === undefined ? {} : { last: state.last }),
    pending: pendingPush,
  };
  await stateStore.put(stateId, state);
  let committed: CommitTableResponse;
  try {
    committed = await options.target.catalog.updateTable(
      options.target.namespace,
      options.target.table,
      pendingPush.request,
      { idempotencyKey: pendingPush.idempotencyKey },
    );
  } catch (error) {
    if (error instanceof IcebergRestCatalogError && error.status >= 400 && error.status < 500) {
      // 確定した 4xx はサーバーが応答を保存している。次の操作では新しいキーを使う
      state = withoutPending(state);
      await stateStore.put(stateId, state);
    }
    throw error;
  }
  const completed: CompletedPush = {
    created: loaded.created,
    files: pendingPush.files,
    localSnapshotId: pendingPush.localSnapshotId,
    remoteSnapshotId: pendingPush.remoteSnapshotId,
    tableUuid: committed.metadata.tableUuid,
    location: pendingPush.location,
  };
  await stateStore.put(stateId, { writerId, last: completed });
  return completed;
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
  const localMetadata = parseTableMetadata(
    parseJson(new TextDecoder().decode(record.metadataBytes)),
  );
  if (localMetadata.currentSnapshotId === null) {
    throw new Error(`local table has no snapshot to push: table=${options.table}`);
  }
  if (localMetadata.formatVersion !== 3) {
    throw new Error(
      `local table format version must be 3: table=${options.table}, actual=${localMetadata.formatVersion}`,
    );
  }
  const localSnapshotId = localMetadata.currentSnapshotId;
  const stateId = pushStateIdOf(localDirectoryOf(record), options.target, options.stateScope ?? "");
  const retry = normalizeConflictRetry(options.conflictRetry);
  let tableCreated = false;
  let attemptNumber = 0;
  while (true) {
    attemptNumber += 1;
    const attempt = { created: false };
    try {
      const result = await pushTableAttempt(
        options,
        localMetadata,
        localSnapshotId,
        record,
        stateId,
        attempt,
      );
      if (attempt.created) {
        tableCreated = true;
      }
      return tableCreated && !result.created ? { ...result, created: true } : result;
    } catch (error) {
      if (attempt.created) {
        tableCreated = true;
      }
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
}

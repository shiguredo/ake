// 確定済みのローカルの Iceberg テーブルを、S3 と Iceberg REST Catalog へ push する。
//
// ローカルのデータファイルと、リモートの場所を持つ manifest、manifest list を
// アップロードし、Iceberg REST の updateTable で snapshot を commit する。初回は
// namespace とテーブルを作り、2 回目以降は既存のテーブルを読み込んで commit する。
//
// 根拠: Apache Iceberg REST Catalog OpenAPI の updateTable と TableUpdate、
// Apache Iceberg Table Spec の「Snapshots」「Manifest Lists」節 (v3)。
// これらの節には番号がなく、仕様は将来変更される可能性がある。

// oxlint-disable import/max-dependencies -- リモートの公開 API と再試行を 1 か所で扱うため

import type { CatalogRecord } from "../iceberg/catalog.ts";
import { SchemaMismatchError } from "../iceberg/errors.ts";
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
import { IcebergRestCatalogError, icebergRestCatalogBaseUri } from "./iceberg_rest_catalog.ts";
import type { IcebergRestCatalogClient } from "./iceberg_rest_catalog.ts";
import type {
  CommitTableResponse,
  LoadTableResult,
  Snapshot as IcebergSnapshot,
  TableMetadata,
} from "./iceberg_rest_types.ts";
import { IcebergRestProtocolError, parseTableMetadataBytes } from "./iceberg_rest_types.ts";
import { readManifestList } from "./manifest_list.ts";
import type { PartitionSummaryKind, RemoteManifestListEntry } from "./manifest_list.ts";
import { PushStateResetRequiredError } from "./push_errors.ts";
import { IndexedDbPushStateStore, lastPushStatus, pendingCommitStatus } from "./push_state.ts";
import type { CompletedPush, PendingPush, PushBinding, PushState } from "./push_state.ts";
import type { S3ObjectClient } from "./s3.ts";
import { uuidV7 } from "./uuid.ts";

/** push の状態を保存する IndexedDB のストア */
const defaultPushStateStore = new IndexedDbPushStateStore();

/** partition spec の各フィールドについて、引き継ぐ manifest list の要約の値の型を返す */
export function partitionSummaryKindsOf(shape: TableShape): readonly PartitionSummaryKind[] {
  return shape.partition.map((definition) => {
    if (definition.transform === "void") {
      return "void";
    }
    // 時間 transform と bucket の結果は int である
    if (definition.column === undefined || definition.transform !== "identity") {
      return "int";
    }
    const field = shape.schema.fields.find((candidate) => candidate.name === definition.column);
    if (field === undefined) {
      throw new Error(`partition source column is missing: column=${definition.column}`);
    }
    if (field.type === "int") {
      return "int";
    }
    if (field.type === "long") {
      return "long";
    }
    if (field.type === "string") {
      return "string";
    }
    const type = typeof field.type === "string" ? field.type : "structured";
    throw new Error(
      `unsupported partition source type for push: column=${definition.column}, type=${type}`,
    );
  });
}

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

/** 追記元または生成した metadata から現在のスナップショットを選ぶ */
function currentSnapshotOf(metadata: TableMetadata): IcebergSnapshot {
  const snapshot = metadata.snapshots.find(
    (entry) => entry.snapshotId === metadata.currentSnapshotId,
  );
  if (snapshot === undefined) {
    throw new Error(
      `iceberg current snapshot is missing: table=${metadata.tableUuid}, expected=${String(metadata.currentSnapshotId)}, actual=absent`,
    );
  }
  return snapshot;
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
  // 名前の対応表はローカルのフィールド ID を参照するため、リモートへは渡さない
  return Object.fromEntries(
    Object.entries(metadata.properties).filter(([key]) => key !== "schema.name-mapping.default"),
  );
}

/** カタログへの接続前に、テーブル作成と増分管理に使うルートをそろえる */
export function normalizePushStorePath(
  storePath?: string,
  method = "Store.push",
): string | undefined {
  if (storePath === undefined) {
    return undefined;
  }
  if (typeof storePath !== "string") {
    throw new TypeError(`${method}.storePath must be a string: actual=${typeof storePath}`);
  }
  // 空の指定を省略とみなすと、意図せずカタログが選んだ場所にテーブルを作ってしまう
  const normalized = storePath.replace(/\/+$/u, "");
  if (normalized === "") {
    throw new TypeError(
      `${method}.storePath after trimming slashes: expected=non-empty path, actual=empty`,
    );
  }
  return normalized;
}

/** push 状態のキーに使う S3 の接続先を、末尾のスラッシュを除いた URL にそろえる */
export function normalizePushStorageEndpoint(endpoint: string): string {
  const url = new URL(endpoint);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError(`unsupported S3 endpoint protocol: protocol=${url.protocol}`);
  }
  if (url.search !== "" || url.hash !== "") {
    throw new TypeError("S3 endpoint must not have a query or fragment");
  }
  const path = url.pathname === "/" ? "" : url.pathname.replace(/\/+$/u, "");
  return `${url.origin}${path}`;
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
      throw new PushStateResetRequiredError(
        `previously bound remote table is missing: table=${options.target.table}, expected=${state.binding.remoteTableUuid}, actual=not found`,
        {
          cause: error,
        },
      );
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

/**
 * 差分ファイルだけを渡したビルダーの総計に、引き継いだファイルを加える。
 *
 * Iceberg Table Spec「Manifest Lists」節の added と existing は互いに重複せず、
 * deleted は既に除かれている。親の summary に集計がなくても行数とファイル数を
 * 復元できる。データファイルのバイト数は manifest の長さからは分からない。
 */
export function appendSnapshot(
  added: IcebergSnapshot,
  parent: IcebergSnapshot,
  manifests: readonly RemoteManifestListEntry[],
): IcebergSnapshot {
  const summary = { ...added.summary };
  const addedRecords = summary["added-records"];
  const addedFiles = summary["added-data-files"];
  const addedBytes = summary["added-files-size"];
  if (addedRecords === undefined || addedFiles === undefined || addedBytes === undefined) {
    throw new Error(
      `incomplete append summary: expected=added-records,added-data-files,added-files-size, actual=${Object.keys(summary).join(",")}`,
    );
  }
  let records = BigInt(addedRecords);
  let files = BigInt(addedFiles);
  for (const manifest of manifests) {
    records += BigInt(manifest.addedRows) + BigInt(manifest.existingRows);
    files += BigInt(manifest.addedDataFiles) + BigInt(manifest.existingDataFiles);
  }
  const previousBytes = parent.summary["total-files-size"];
  if (previousBytes !== undefined && /^\d+$/u.test(previousBytes)) {
    summary["total-files-size"] = (BigInt(previousBytes) + BigInt(addedBytes)).toString();
  } else {
    delete summary["total-files-size"];
  }
  return {
    ...added,
    parentSnapshotId: parent.snapshotId,
    summary: {
      ...summary,
      "total-records": records.toString(),
      "total-data-files": files.toString(),
    },
  };
}

/**
 * リモートの現在のスナップショットが参照する manifest を取得する
 *
 * リモートにデータが無い場合は空の配列を返す。削除 manifest を引き継ぐと
 * 削除ベクターまで正しく扱う必要があるため、現時点では明示的に拒否する。
 */
async function remoteManifestEntriesOf(
  options: PushTableOptions,
  current: IcebergSnapshot | undefined,
  partitionKinds: readonly PartitionSummaryKind[],
): Promise<readonly RemoteManifestListEntry[]> {
  if (current === undefined) {
    return [];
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
  const entries = await readManifestList(manifestListBytes, { partitionKinds });
  if (entries.some((entry) => entry.content !== 0)) {
    throw new Error(
      `remote table has deletion manifests, which push does not support: table=${options.target.table}`,
    );
  }
  return entries;
}

/** ローカルの現在のスナップショットに含まれるデータファイルの相対パスを返す */
function localFilesOf(record: CatalogRecord): readonly string[] {
  return record.dataFiles.map((file) => file.relativePath).toSorted();
}

/**
 * ローカルのデータファイルの同一性を、パスの並びと同じ順序で返す
 *
 * 回収後に同じ相対パスへ別の内容のファイルが書かれると、追加時の snapshot ID や
 * 行 ID が変わる。送信済みのファイルと誤認しないよう、それらをまとめて記録する。
 */
function localFileIdentitiesOf(record: CatalogRecord): readonly string[] {
  return record.dataFiles
    .toSorted((left, right) => {
      if (left.relativePath < right.relativePath) {
        return -1;
      }
      if (left.relativePath > right.relativePath) {
        return 1;
      }
      return 0;
    })
    .map((file) =>
      JSON.stringify([
        file.relativePath,
        file.addedSnapshotId,
        file.dataSequenceNumber,
        file.firstRowId,
        file.sizeInBytes,
        file.recordCount,
      ]),
    );
}

/** 前回送信時と同じパスに、別の同一性のファイルが現れたパスを返す */
export function replacedFilePathsOf(
  previousFiles: readonly string[],
  previousIdentities: readonly string[],
  currentFiles: readonly string[],
  currentIdentities: readonly string[],
): readonly string[] {
  const previous = new Map(
    previousFiles.map((file, index) => [file, previousIdentities[index]] as const),
  );
  const replaced: string[] = [];
  for (const [index, file] of currentFiles.entries()) {
    const before = previous.get(file);
    if (before !== undefined && before !== currentIdentities[index]) {
      replaced.push(file);
    }
  }
  return replaced;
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

/** push 状態のキーを決める対象の指定 */
interface PushStateTarget {
  readonly namespace: readonly string[];
  readonly table: string;
  readonly storePath?: string;
}

/** push 先を識別する状態のキーを返す */
function pushStateIdOf(directory: string, target: PushStateTarget, stateScope: string): string {
  // 配列内の undefined は JSON の null になり、明示したルートの文字列と区別できる
  return JSON.stringify([directory, stateScope, target.storePath, target.namespace, target.table]);
}

/** 状態スコープの文字列を、カタログ URI、warehouse、S3 エンドポイント、リージョンに分ける */
function scopePartsOf(scope: string): readonly [string, string, string, string] | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(scope);
  } catch {
    return undefined;
  }
  if (!Array.isArray(parsed) || parsed.length !== 4) {
    return undefined;
  }
  const catalogUri: unknown = Reflect.get(parsed, 0);
  const warehouse: unknown = Reflect.get(parsed, 1);
  const endpoint: unknown = Reflect.get(parsed, 2);
  const region: unknown = Reflect.get(parsed, 3);
  if (
    typeof catalogUri !== "string" ||
    typeof warehouse !== "string" ||
    typeof endpoint !== "string" ||
    typeof region !== "string"
  ) {
    return undefined;
  }
  return [catalogUri, warehouse, endpoint, region];
}

/** 状態スコープの接続先を、現在のキーの表記に正規化する */
function normalizedStateScopeOf(scope: string): string | undefined {
  const parts = scopePartsOf(scope);
  if (parts === undefined) {
    return undefined;
  }
  try {
    return JSON.stringify([
      icebergRestCatalogBaseUri(parts[0]),
      parts[1],
      normalizePushStorageEndpoint(parts[2]),
      parts[3],
    ]);
  } catch {
    return undefined;
  }
}

/** 2 つの状態スコープが、接続先の URL 表記を除いて同じ宛先を指すかどうかを返す */
function stateScopesMatch(left: string, right: string): boolean {
  const normalizedLeft = normalizedStateScopeOf(left);
  return normalizedLeft !== undefined && normalizedLeft === normalizedStateScopeOf(right);
}

/** 状態キーの配列を分解する */
function parseStateKey(key: string):
  | {
      readonly directory: string;
      readonly scope: string;
      readonly storePath?: string;
      readonly namespace: readonly string[];
      readonly table: string;
    }
  | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(key);
  } catch {
    return undefined;
  }
  if (!Array.isArray(parsed) || parsed.length !== 5) {
    return undefined;
  }
  const directory: unknown = Reflect.get(parsed, 0);
  const scope: unknown = Reflect.get(parsed, 1);
  const storePathValue: unknown = Reflect.get(parsed, 2);
  const namespace: unknown = Reflect.get(parsed, 3);
  const table: unknown = Reflect.get(parsed, 4);
  if (
    typeof directory !== "string" ||
    typeof scope !== "string" ||
    !Array.isArray(namespace) ||
    typeof table !== "string"
  ) {
    return undefined;
  }
  const namespaceParts: string[] = [];
  for (let index = 0; index < namespace.length; index += 1) {
    const part: unknown = Reflect.get(namespace, index);
    if (typeof part !== "string") {
      return undefined;
    }
    namespaceParts.push(part);
  }
  return {
    directory,
    scope,
    ...(typeof storePathValue === "string" ? { storePath: storePathValue } : {}),
    namespace: namespaceParts,
    table,
  };
}

/**
 * 状態キーが、指定した宛先の同じ接続先を指すかどうかを返す
 *
 * 接続先の URL は、既定ポート、ホスト名の大文字小文字、相対パスを正規化してから比べる。
 */
export function pushStateKeyMatches(
  key: string,
  directory: string,
  target: {
    readonly namespace: readonly string[];
    readonly table: string;
    readonly storePath?: string;
  },
  stateScope: string,
): boolean {
  const parts = parseStateKey(key);
  if (
    parts === undefined ||
    parts.directory !== directory ||
    parts.table !== target.table ||
    parts.storePath !== target.storePath ||
    parts.namespace.length !== target.namespace.length ||
    parts.namespace.some((part, index) => part !== target.namespace[index])
  ) {
    return false;
  }
  return stateScopesMatch(parts.scope, stateScope);
}

/** 現在のキー以外で、同じ宛先の旧い表記を持つ状態キーを返す */
async function legacyStateIdsOf(
  directory: string,
  target: PushStateTarget,
  stateScope: string,
  stateId: string,
): Promise<readonly string[]> {
  const keys = await defaultPushStateStore.listKeys();
  return keys
    .filter((key) => key !== stateId && pushStateKeyMatches(key, directory, target, stateScope))
    .toSorted();
}

/**
 * 宛先の push 状態を削除する
 *
 * 次の push は初回として扱われ、すべてのファイルを送る。ローカルのデータには触れず、
 * リモートにも通信しない。保存先の状態キーごとに push と同じ Web Lock を取るため、
 * 同じ宛先の実行中の push とは直列になる。接続先の正規化前のキーが残っている場合も、
 * その旧キーのロックも取る。
 */
export async function clearPushState(
  directory: string,
  target: PushStateTarget,
  stateScope: string,
): Promise<void> {
  const currentStateId = pushStateIdOf(directory, target, stateScope);
  const stateIds = new Set([
    currentStateId,
    ...(await legacyStateIdsOf(directory, target, stateScope, currentStateId)),
  ]);
  const sortedStateIds = [...stateIds].toSorted();
  const withLocks = async (index: number, action: () => Promise<void>): Promise<void> => {
    const stateId = sortedStateIds[index];
    if (stateId === undefined) {
      await action();
      return;
    }
    await navigator.locks.request(`ake:remote-push:${stateId}`, () => withLocks(index + 1, action));
  };
  await withLocks(0, async () => {
    for (const id of sortedStateIds) {
      await defaultPushStateStore.delete(id);
    }
  });
}

/** 保存している完了状態から、公開する push の結果だけを取り出す */
function pushResultOf(completed: CompletedPush): PushTableResult {
  return {
    created: completed.created,
    localSnapshotId: completed.localSnapshotId,
    tableUuid: completed.tableUuid,
    location: completed.location,
    remoteSnapshotId: completed.remoteSnapshotId,
  };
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

/** 応答の現在の ID だけでは、送った manifest と同じ追記だと確定できない */
export function assertCommitResponse(metadata: TableMetadata, pending: IcebergSnapshot): void {
  if (metadata.currentSnapshotId !== pending.snapshotId) {
    throw new Error(
      `remote commit returned a different snapshot: expected=${pending.snapshotId}, actual=${String(metadata.currentSnapshotId)}`,
    );
  }
  // 現在の ID が一致する場合、履歴に同じ追記が 1 件だけあれば成功し、それ以外は例外になる。
  pendingCommitStatus(metadata, pending);
}

/** カタログが要求そのものを拒否したと確定できるエラーかを返す */
export function isDefinitiveCommitRejection(error: unknown): boolean {
  // 4xx のうち、408 のタイムアウト、409 の競合、425 の再試行、429 の流量制限は、
  // 送信の成否が確定していない。それ以外の 4xx は要求自体が拒否されたとみなす。
  // 5xx とネットワークの失敗でも成否は確定しない。
  if (!(error instanceof IcebergRestCatalogError)) {
    return false;
  }
  if (error.status < 400 || error.status >= 500) {
    return false;
  }
  return (
    error.status !== 408 && error.status !== 409 && error.status !== 425 && error.status !== 429
  );
}

/**
 * リモートの metadata の形状とローカルのテーブルの対応を、公開できるエラー型にそろえて返す
 *
 * 形状や ID の対応が合わない場合は `SchemaMismatchError` にする。プロトコルの未対応や
 * 保存済みの状態の不一致は、それぞれの公開エラー型のまま伝える。
 */
function remoteShapeAndBindingForPush(
  table: string,
  local: TableShape,
  metadata: TableMetadata,
  binding?: PushBinding,
): { readonly remote: TableShape; readonly binding: ReturnType<typeof remoteBindingOf> } {
  try {
    const remote = tableShapeOf(metadata);
    return { remote, binding: remoteBindingOf(local, remote, binding) };
  } catch (error) {
    if (
      error instanceof SchemaMismatchError ||
      error instanceof IcebergRestProtocolError ||
      error instanceof PushStateResetRequiredError
    ) {
      throw error;
    }
    throw new SchemaMismatchError(table, error instanceof Error ? error.message : String(error));
  }
}

/**
 * 初送と再送で同じ経路を使う
 *
 * 応答を確認するまでは pending を残す。ただし、カタログが要求自体を拒否したと確定できる
 * 場合は、同じ要求を再送しても成功しないため pending だけを外す。
 */
async function commitPendingPush(
  target: RemotePushTarget,
  local: TableShape,
  stateId: string,
  state: PushState,
  pending: PendingPush,
  alreadyCommitted: boolean,
): Promise<CompletedPush> {
  if (!alreadyCommitted) {
    let committed: CommitTableResponse;
    try {
      // 再送に対する 409 は初送が失敗した証拠ではない。次の読み込みまで pending を残す。
      committed = await target.catalog.updateTable(
        target.namespace,
        target.table,
        pending.request,
        {
          idempotencyKey: pending.idempotencyKey,
        },
      );
    } catch (error) {
      // 408/409/425/429 を除く 4xx は、要求そのものがカタログに拒否されたと確定できる。
      // 同じ要求を再送し続けても永久に失敗するため、pending だけを外して保存する。
      if (isDefinitiveCommitRejection(error)) {
        await defaultPushStateStore.put(stateId, state);
      }
      throw error;
    }
    remoteShapeAndBindingForPush(target.table, local, committed.metadata, state.binding);
    assertCommitResponse(committed.metadata, pending.request.updates[0].snapshot);
  }
  const completed: CompletedPush = {
    created: pending.created,
    files: pending.files,
    fileIdentities: pending.fileIdentities,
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
  // 接続先の URL を正規化する前の状態が残っていれば、初回として送信し直さずリセットを求める
  const legacyStateIds = await legacyStateIdsOf(
    localDirectoryOf(record),
    options.target,
    options.stateScope ?? "",
    stateId,
  );
  for (const legacyStateId of legacyStateIds) {
    const legacyState = await defaultPushStateStore.get(legacyStateId);
    if (legacyState !== undefined) {
      throw new PushStateResetRequiredError(
        `push state uses an old destination key: expected=${stateId}, actual=${legacyStateId}`,
      );
    }
  }
  const local = tableShapeOf(localMetadata);
  const loaded = await loadOrCreateTable(options, localMetadata, local, saved);
  if (loaded.created) {
    attempt.created = true;
  }
  const remoteMetadata = loaded.result.metadata;
  const { remote, binding } = remoteShapeAndBindingForPush(
    options.table,
    local,
    remoteMetadata,
    saved?.binding,
  );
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
    const status = pendingCommitStatus(remoteMetadata, saved.pending.request.updates[0].snapshot);
    if (status !== "conflict") {
      const completed = await commitPendingPush(
        options.target,
        local,
        stateId,
        state,
        saved.pending,
        status === "committed",
      );
      if (completed.localSnapshotId === localSnapshotId) {
        return pushResultOf(completed);
      }
      // 保留していた commit の後にもローカルの更新がある。確定後の metadata で差分を計算する。
      return pushTableAttempt(options, localMetadata, localSnapshotId, record, stateId, attempt);
    }
    // 未反映を確認できた。このときだけ元の対応表と最終成功分を残し、要求を作り直す。
    await defaultPushStateStore.put(stateId, state);
  }
  if (state.last !== undefined) {
    const lastStatus = lastPushStatus(remoteMetadata, state.last.remoteSnapshotId);
    if (lastStatus === "removed") {
      // 前回送った行が main から外れている。差分だけを送ると、欠落したまま成功する。
      throw new PushStateResetRequiredError(
        `remote main no longer contains the last pushed snapshot: table=${options.target.table}, expected=${state.last.remoteSnapshotId}, actual=${String(remoteMetadata.currentSnapshotId)}`,
      );
    }
  }
  const currentFiles = localFilesOf(record);
  const currentIdentities = localFileIdentitiesOf(record);
  if (state.last !== undefined) {
    const replaced = replacedFilePathsOf(
      state.last.files,
      state.last.fileIdentities,
      currentFiles,
      currentIdentities,
    );
    if (replaced.length > 0) {
      throw new PushStateResetRequiredError(
        `local file at the same path was replaced since the last push: table=${options.table}, files=${replaced.join(",")}`,
      );
    }
  }
  if (state.last?.localSnapshotId === localSnapshotId) {
    return pushResultOf(state.last);
  }
  let newFiles = currentFiles;
  if (state.last !== undefined) {
    const previousFiles = new Set(state.last.files);
    const currentFileSet = new Set(currentFiles);
    const removedFiles = [...previousFiles].filter((path) => !currentFileSet.has(path));
    if (removedFiles.length > 0) {
      throw new PushStateResetRequiredError(
        `local table files were replaced since the last push: table=${options.table}, files=${removedFiles.join(",")}`,
      );
    }
    newFiles = currentFiles.filter((path) => !previousFiles.has(path));
    if (newFiles.length === 0) {
      // 期限切れ処理が履歴だけを進めると、ファイルが同じでもローカルの snapshot だけが
      // 変わる。送信済みのファイルは変わらないため、前回の結果を返す
      return pushResultOf(state.last);
    }
  }
  if (newFiles.length === 0) {
    throw new Error(`local table has no data files to push: table=${options.table}`);
  }
  const parent =
    remoteMetadata.currentSnapshotId === null ? undefined : currentSnapshotOf(remoteMetadata);
  const remoteManifests = await remoteManifestEntriesOf(
    options,
    parent,
    partitionSummaryKindsOf(remote),
  );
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
    previousManifests: JSON.stringify(remoteManifests),
    tableUuid: remoteMetadata.tableUuid,
  });
  const generatedMetadata = parseTableMetadataBytes(table.metadataBytes);
  assertSameTableShape(remote, tableShapeOf(generatedMetadata));
  const added = currentSnapshotOf(generatedMetadata);
  const snapshot = parent === undefined ? added : appendSnapshot(added, parent, remoteManifests);
  if (snapshot.schemaId !== remoteMetadata.currentSchemaId) {
    throw new Error(
      `remote snapshot schema differs from the table: expected=${remoteMetadata.currentSchemaId}, actual=${String(snapshot.schemaId)}`,
    );
  }
  await uploadTable(table, options.target.storage);
  const request: PendingPush["request"] = {
    requirements: [
      { type: "assert-table-uuid", uuid: remoteMetadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: remoteMetadata.currentSnapshotId },
      { type: "assert-current-schema-id", currentSchemaId: remoteMetadata.currentSchemaId },
      { type: "assert-default-spec-id", defaultSpecId: remoteMetadata.defaultSpecId },
    ],
    updates: [
      { action: "add-snapshot", snapshot },
      {
        action: "set-snapshot-ref",
        refName: "main",
        snapshotId: snapshot.snapshotId,
        type: "branch",
      },
    ],
  };
  const pendingPush: PendingPush = {
    created: loaded.created,
    files: currentFiles,
    fileIdentities: currentIdentities,
    localSnapshotId,
    remoteSnapshotId: snapshot.snapshotId,
    idempotencyKey: uuidV7(),
    request,
    tableUuid: remoteMetadata.tableUuid,
    location: remoteMetadata.location,
  };
  await defaultPushStateStore.put(stateId, { ...state, pending: pendingPush });
  return pushResultOf(
    await commitPendingPush(options.target, local, stateId, state, pendingPush, false),
  );
}

/**
 * 1 回分の push を行う
 *
 * カタログの競合時は、リモートの状態を読み直す。別の commit が先に反映された
 * ことを確認できた場合にだけ新しい Idempotency-Key を発行する。要求自体が拒否された
 * 場合は保留中の commit を外してエラーを返す。それ以外の失敗では、保留中の commit を
 * 残して呼び出し側の再試行に任せる。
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

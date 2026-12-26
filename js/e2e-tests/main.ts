// Playwright の E2E テストで使うテストページ。
//
// @shiguredo/ake でデータを溜め、DuckDB-Wasm で読み戻すための関数を window.akeTest として
// 公開する。検証そのものはスペックの側で行う。

import { openStore as openConfiguredStore } from "@ake/open_store";
import { AsyncDuckDB, DuckDBDataProtocol, VoidLogger } from "@duckdb/duckdb-wasm";
import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import duckdbWorkerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";
import duckdbWasmUrl from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import type {
  DroppedRows,
  JsonSchema,
  PartitionDefinition,
  Schema,
  SegmentInfo,
  Snapshot,
  StorageStatus,
  Table,
} from "@shiguredo/ake";

import { snapshotLockName } from "../src/lock.ts";
import { storeInternalOperations } from "../src/store.ts";
import type {
  AkeTestApi,
  HeldSnapshotRead,
  LowLevelDrop,
  LowLevelDropFailure,
  LowLevelOptions,
  LowLevelSegmentFailure,
  LowLevelSegment,
  OpfsFile,
  QueryParquetFilesOptions,
  QueryRow,
  QueryValue,
  RetentionDropSummary,
  SegmentSummary,
  StartupExpiryCandidatesSummary,
  StoreTestOptions,
  WebRtcCollectOptions,
  WebRtcTally,
} from "./api.ts";
import {
  EngineRunner,
  OpfsStorage,
  Store,
  isStoreRetentionConflictError,
  loadWasm,
} from "./internal.ts";
import type { EngineOptions, StorageBackend } from "./internal.ts";
import {
  DATE_TIME_ROWS,
  DATE_TIME_SCHEMA,
  NULLABLE_SCHEMA,
  SAMPLE_SCHEMA,
  nullableRow,
  sampleRow,
} from "./sample.ts";

/**
 * WebRTC の統計情報を溜めるテーブルのスキーマ
 *
 * getStats() が返す項目は種類や時点によって異なるため、1 項目を 1 行にした縦持ちにする。
 * 数値と真偽値は value に、文字列などは text に入れる。
 */
const WEBRTC_STATS_SCHEMA = {
  // getStats() を呼び出した回の通し番号
  sample: "int32",
  // getStats() を呼び出した時刻 (UNIX 時刻、ミリ秒)
  collected_at_ms: "int64",
  // RTCStats.timestamp
  timestamp_ms: "float64",
  // どちらの接続の統計情報か ("caller" または "callee")
  connection: "string",
  // RTCStats.type
  type: "string",
  // RTCStats.id
  id: "string",
  // 項目の名前
  name: "string",
  // 数値と真偽値の項目の値。それ以外は NaN
  value: "float64",
  // 文字列などの項目の値。数値と真偽値の項目では空文字列
  text: "string",
} as const;

/** 大きなバイナリを書き込むテーブルのスキーマ */
const LARGE_PAYLOAD_SCHEMA = {
  sequence: "int64",
  payload: "binary",
} as const;

/**
 * 行番号から決まる、圧縮されにくいバイト列を作る
 *
 * OPFS への中間フラッシュが起こる大きさの書き込みを作るため、同じ並びが繰り返されない
 * 疑似乱数にする。値そのものはテストの期待値に使わず、長さだけを確かめる。
 */
function largePayload(index: number, size: number): Uint8Array {
  const bytes = new Uint8Array(size);
  let state = (index + 1) * 2_654_435_769;
  for (let offset = 0; offset < size; offset += 1) {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    bytes[offset] = state & 255;
  }
  return bytes;
}

/** RTCStats のうち、行の列として別に持つため項目としては保存しないもの */
const STATS_KEY_NAMES: ReadonlySet<string> = new Set(["id", "type", "timestamp"]);

/** DuckDB-Wasm のデータベースと接続 */
interface Duckdb {
  readonly database: AsyncDuckDB;
  readonly connection: AsyncDuckDBConnection;
}

/** WebRTC の統計情報の収集結果を数えるための、書き換え可能な集計 */
interface MutableTally {
  rows: number;
  readonly rowsByType: Record<string, number>;
  callerDataChannelBytesSent: number;
}

/** 開いているストア。開いていない間は undefined */
let store: Store | undefined;

/** 保存できずに捨てた行数の合計 */
let droppedRows = 0;

/** 期限切れで削除したパーティションの一覧 */
let retentionDrops: RetentionDropSummary[] = [];

/** 低レベル API のエンジン */
let lowLevelRunner: EngineRunner | undefined;

/** 指定した操作を失敗させるストレージ */
class FailingStorage implements StorageBackend {
  readonly #inner: StorageBackend;
  /** sync を失敗させるかどうか */
  failSync: boolean;
  /** rename を失敗させるかどうか */
  failRename: boolean;
  /** deleteDirectory を失敗させるかどうか */
  failDeleteDirectory: boolean;

  constructor(
    inner: StorageBackend,
    options: {
      readonly failSync: boolean;
      readonly failRename: boolean;
      readonly failDeleteDirectory: boolean;
    },
  ) {
    this.#inner = inner;
    this.failSync = options.failSync;
    this.failRename = options.failRename;
    this.failDeleteDirectory = options.failDeleteDirectory;
  }

  list(): ReturnType<StorageBackend["list"]> {
    return this.#inner.list();
  }

  create(path: string): ReturnType<StorageBackend["create"]> {
    return this.#inner.create(path);
  }

  write(path: string, offset: number, bytes: Uint8Array): ReturnType<StorageBackend["write"]> {
    return this.#inner.write(path, offset, bytes);
  }

  async sync(path: string): Promise<void> {
    if (this.failSync) {
      throw new Error(`sync failed: path=${path}`);
    }
    await this.#inner.sync(path);
  }

  async rename(from: string, to: string): Promise<void> {
    if (this.failRename) {
      throw new Error(`rename failed: from=${from}, to=${to}`);
    }
    await this.#inner.rename(from, to);
  }

  read(path: string): ReturnType<StorageBackend["read"]> {
    return this.#inner.read(path);
  }

  delete(path: string): ReturnType<StorageBackend["delete"]> {
    return this.#inner.delete(path);
  }

  async deleteDirectory(path: string): Promise<void> {
    if (this.failDeleteDirectory) {
      throw new Error(`deleteDirectory failed: path=${path}`);
    }
    await this.#inner.deleteDirectory(path);
  }

  close(): ReturnType<StorageBackend["close"]> {
    return this.#inner.close();
  }
}

/** 低レベル API で観測したパーティションドロップ */
let lowLevelDrops: LowLevelDrop[] = [];

/** 低レベル API で観測したパーティションドロップの失敗 */
let lowLevelFailures: LowLevelDropFailure[] = [];

/** 低レベル API で観測したセグメントの失敗 */
let lowLevelSegmentFailures: LowLevelSegmentFailure[] = [];

/** 低レベル API のストレージ。失敗する操作を切り替えるために保持する */
let lowLevelStorage: FailingStorage | undefined;

/** 低レベル API へ最後に通知した単調時計 */
let lowLevelMonotonicMs = 0;

/** ストアを閉じた後も保持する、確定済みセグメントの一覧 */
let heldSnapshot: Snapshot | undefined;

/** ストアを閉じた後も操作を試すために保持する、テーブル */
let heldSampleTable: Table<typeof SAMPLE_SCHEMA> | undefined;

/** 行を保存できずに捨てた理由。知らされた順に並ぶ */
const droppedReasons: string[] = [];

/** JSON のテキストを行として取り込むテーブルの定義 */
const JSON_SCHEMA: JsonSchema = {
  columns: {
    event_time: { key: "time", type: "timestampRfc3339" },
    sampled_at: { key: "ts", type: "timestampUnixMilliseconds?" },
    status: { key: "status", type: "int64?" },
  },
  payload: "payload",
};

/** DuckDB-Wasm のデータベースと接続。最初に使うときに初期化する */
let duckdb: Promise<Duckdb> | undefined;

/** DuckDB-Wasm に登録したファイルの通し番号 */
let registeredFiles = 0;

/** 開いているストアを返す。開いていなければ例外を投げる */
function requireStore(): Store {
  if (store === undefined) {
    throw new Error("store is not open");
  }
  return store;
}

/** 指定した時間だけ待つ */
function sleep(durationMs: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, durationMs);
  return promise;
}

/** Promise が一定の時間内に解決しなければ失敗させる */
async function withTimeout<Value>(promise: Promise<Value>, timeoutMs: number): Promise<Value> {
  const { promise: expired, reject } = Promise.withResolvers<never>();
  const timer = setTimeout(() => {
    reject(new Error("timed out reading the held snapshot"));
  }, timeoutMs);
  try {
    return await Promise.race([promise, expired]);
  } finally {
    clearTimeout(timer);
  }
}

/** DuckDB-Wasm を初期化する */
async function startDuckdb(): Promise<Duckdb> {
  const worker = new Worker(duckdbWorkerUrl);
  const database = new AsyncDuckDB(new VoidLogger(), worker);
  await database.instantiate(duckdbWasmUrl);
  const connection = await database.connect();
  return { database, connection };
}

/** DuckDB-Wasm のデータベースと接続を返す。初期化していなければ初期化する */
function connectDuckdb(): Promise<Duckdb> {
  duckdb ??= startDuckdb();
  return duckdb;
}

/** クエリの結果の値を、page.evaluate() で受け渡せる形にする */
function normalize(value: unknown): QueryValue {
  if (value === null || value === undefined) {
    // SQL の NULL は、JSON として扱える null で表す
    // oxlint-disable-next-line unicorn/no-null
    return null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  if (value instanceof Uint8Array) {
    return [...value];
  }
  // リストなどの入れ子の値は、検証しやすいよう JSON にする
  return JSON.stringify(value);
}

/** クエリの結果の 1 行から、指定した列の値を取り出す */
function columnOf(row: unknown, columnName: string): unknown {
  if (typeof row !== "object" || row === null) {
    return undefined;
  }
  return Reflect.get(row, columnName);
}

/** SQL の文字列リテラルにする */
function quote(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/** セグメントの情報を、page.evaluate() で受け渡せる形にする */
function summarize(segment: SegmentInfo): SegmentSummary {
  return {
    table: segment.table,
    partitionStartMs: segment.partitionStartMs.toString(),
    sequence: segment.sequence.toString(),
    bytes: segment.bytes.toString(),
    rows: segment.rows?.toString(),
  };
}

/** ファイルのサイズを返す。書き込み用に開かれていて読めない場合は 0 を返す */
async function sizeOf(handle: FileSystemFileHandle): Promise<number> {
  try {
    const file = await handle.getFile();
    return file.size;
  } catch {
    return 0;
  }
}

/** OPFS のディレクトリの中のファイルを再帰的に列挙する */
async function walk(
  directory: FileSystemDirectoryHandle,
  prefix: string,
  files: OpfsFile[],
): Promise<void> {
  for await (const [name, handle] of directory.entries()) {
    const path = `${prefix}${name}`;
    if (handle.kind === "directory") {
      await walk(handle, `${path}/`, files);
    } else {
      files.push({ path, size: await sizeOf(handle) });
    }
  }
}

/** OPFS のディレクトリの下のファイルを再帰的に列挙する。存在しない場合は例外を投げる */
async function listDirectoryFiles(directoryName: string): Promise<OpfsFile[]> {
  const origin = await navigator.storage.getDirectory();
  const files: OpfsFile[] = [];
  const root = await origin.getDirectoryHandle(directoryName);
  await walk(root, "", files);
  return files.toSorted((left, right) => left.path.localeCompare(right.path));
}

/** OPFS のファイルを、DuckDB-Wasm に登録できる File として返す */
async function opfsFile(directoryName: string, path: string): Promise<File> {
  const origin = await navigator.storage.getDirectory();
  let current = await origin.getDirectoryHandle(directoryName);
  const names = path.split("/");
  const fileName = names.pop();
  if (fileName === undefined) {
    throw new RangeError(`invalid path: path=${JSON.stringify(path)}`);
  }
  for (const name of names) {
    current = await current.getDirectoryHandle(name);
  }
  const handle = await current.getFileHandle(fileName);
  return handle.getFile();
}

/** RTCStats の 1 項目を、テーブルの value と text の組にする */
function statValue(value: unknown): { value: number; text: string } {
  if (typeof value === "number") {
    return { value, text: "" };
  }
  if (typeof value === "boolean") {
    return { value: Number(value), text: "" };
  }
  if (typeof value === "string") {
    return { value: Number.NaN, text: value };
  }
  // オブジェクトや配列の項目は JSON にして保存する
  return { value: Number.NaN, text: JSON.stringify(value) };
}

/** ICE の候補を相手の接続へ渡す */
async function relayCandidate(to: RTCPeerConnection, candidate: RTCIceCandidate): Promise<void> {
  try {
    await to.addIceCandidate(candidate);
  } catch {
    // 接続を閉じた後に届いた候補の追加は失敗するが、収集には影響しない
  }
}

/**
 * ループバックのテストのために、mDNS の名前を使う候補を 127.0.0.1 に置き換える
 *
 * WebKit は、ホストの ICE 候補のアドレスを mDNS の名前 (.local) にして隠す。mDNS を
 * 解決できる環境ではそのまま接続できるが、CI のコンテナのように解決できない環境では
 * 接続できない。2 つの接続は同じページの中にあるため、127.0.0.1 に置き換えた候補でも届く
 * ことがある。ただし、OS によっては 127.0.0.1 宛ての通信が届かないため、置き換えた候補は
 * 元の候補と一緒に渡す。
 *
 * 候補の文字列は `candidate:<foundation> <component> <protocol> <priority> <address>
 * <port> typ ...` の形式である。Chromium と Firefox は mDNS の名前を使わないため、
 * この置き換えは起きない。
 */
function loopbackCandidate(candidate: RTCIceCandidate): RTCIceCandidate {
  const fields = candidate.candidate.split(" ");
  const address = fields.at(4);
  if (address === undefined || !address.endsWith(".local")) {
    return candidate;
  }
  fields[4] = "127.0.0.1";
  return new RTCIceCandidate({
    candidate: fields.join(" "),
    sdpMid: candidate.sdpMid,
    sdpMLineIndex: candidate.sdpMLineIndex,
    usernameFragment: candidate.usernameFragment,
  });
}

/** ICE の候補が見つかるたびに、相手の接続へ渡すようにする */
function relayCandidates(from: RTCPeerConnection, to: RTCPeerConnection): void {
  from.addEventListener("icecandidate", (event) => {
    if (event.candidate !== null) {
      // 失敗は relayCandidate の中で処理しているため、完了は待たない
      void relayCandidate(to, event.candidate);
      const loopback = loopbackCandidate(event.candidate);
      if (loopback !== event.candidate) {
        void relayCandidate(to, loopback);
      }
    }
  });
}

/**
 * Data Channel が開くのを待つ時間の上限 (ミリ秒)
 *
 * CI のランナーは手元より遅く、ICE の候補の収集に時間がかかることがあるため、余裕を持たせる。
 */
const CHANNEL_OPEN_TIMEOUT_MS = 10_000;

/**
 * Data Channel が開くまで待つ
 *
 * 接続を確立できない環境で待ち続けないよう、一定の時間で諦めて例外を投げる。
 */
function waitForOpen(channel: RTCDataChannel, peer: RTCPeerConnection): Promise<void> {
  if (channel.readyState === "open") {
    return Promise.resolve();
  }
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const timer = setTimeout(() => {
    reject(
      new Error(
        `data channel did not open: timeout=${CHANNEL_OPEN_TIMEOUT_MS}ms, iceConnectionState=${peer.iceConnectionState}, iceGatheringState=${peer.iceGatheringState}`,
      ),
    );
  }, CHANNEL_OPEN_TIMEOUT_MS);
  channel.addEventListener(
    "open",
    () => {
      clearTimeout(timer);
      resolve();
    },
    { once: true },
  );
  return promise;
}

/**
 * getStats() が返した統計情報 1 つ分を、1 項目 1 行としてテーブルへ追加する
 *
 * RTCStatsReport の値は型が付いていないため、unknown として受け取って確かめる。
 */
function appendReport(
  table: Table<typeof WEBRTC_STATS_SCHEMA>,
  tally: MutableTally,
  sample: number,
  collectedAt: bigint,
  connection: string,
  entry: unknown,
): void {
  if (typeof entry !== "object" || entry === null) {
    return;
  }
  const report = new Map<string, unknown>(Object.entries(entry));
  const type = String(report.get("type"));
  const id = String(report.get("id"));
  const timestamp = Number(report.get("timestamp"));
  for (const [name, raw] of report) {
    if (!STATS_KEY_NAMES.has(name)) {
      const { value, text } = statValue(raw);
      table.append({
        sample,
        collected_at_ms: collectedAt,
        timestamp_ms: timestamp,
        connection,
        type,
        id,
        name,
        value,
        text,
      });
      tally.rows += 1;
      tally.rowsByType[type] = (tally.rowsByType[type] ?? 0) + 1;
      if (connection === "caller" && type === "data-channel" && name === "bytesSent") {
        tally.callerDataChannelBytesSent = value;
      }
    }
  }
}

/** 低レベル API のエンジンを返す */
function requireLowLevel(): EngineRunner {
  if (lowLevelRunner === undefined) {
    throw new Error("low level engine is not open");
  }
  return lowLevelRunner;
}

/** 低レベル API でエンジンを起動する */
async function openLowLevel(options: LowLevelOptions): Promise<void> {
  const storage = await OpfsStorage.open(options.directory);
  const engineOptions: EngineOptions = {
    rowGroupTargetBytes: 256 * 1024,
    rowGroupIntervalMs: 5000,
    segmentMaxBytes: 32 * 1024 * 1024,
    segmentIntervalMs: 5000,
    maxPendingIoBytes: 16 * 1024 * 1024,
    compactionMinSegments: 12,
    compression: "zstd",
    statistics: true,
    // exactOptionalPropertyTypes のため、指定がある場合だけ渡す
    ...(options.initialClock === undefined ? {} : { initialClock: options.initialClock }),
    ...(options.retention === undefined ? {} : { retention: options.retention }),
  };
  lowLevelDrops = [];
  lowLevelFailures = [];
  lowLevelSegmentFailures = [];
  const failSync = options.failSync === true;
  const failRename = options.failRename === true;
  const failDeleteDirectory = options.failDeleteDirectory === true;
  lowLevelStorage =
    failSync || failRename || failDeleteDirectory
      ? new FailingStorage(storage, { failSync, failRename, failDeleteDirectory })
      : undefined;
  const { runner } = await EngineRunner.start(
    await loadWasm(),
    lowLevelStorage ?? storage,
    engineOptions,
    {
      onSegmentFailed: (path) => {
        lowLevelSegmentFailures.push({ path });
      },
      onPartitionDropped: (dropped) => {
        lowLevelDrops.push({
          table: dropped.table,
          partitionStartMs: dropped.partitionStartMs.toString(),
          segments: dropped.segments,
          bytes: dropped.bytes.toString(),
        });
      },
      onPartitionDropFailed: (failed) => {
        lowLevelFailures.push({
          table: failed.table,
          partitionStartMs: failed.partitionStartMs.toString(),
          segments: failed.segments,
          bytes: failed.bytes.toString(),
        });
      },
    },
  );
  runner.createTable("low", [{ name: "value", type: "int64", nullable: false }]);
  lowLevelRunner = runner;
  // 時計の起点を省略した場合は、エンジンが起動時に取得した単調時計より後の値から始める
  lowLevelMonotonicMs = options.initialClock?.monotonicMs ?? performance.now();
}

/** 低レベル API のテーブルへ行を追加する */
function appendLowLevelRows(count: number): Promise<void> {
  const values = BigInt64Array.from({ length: count }, (_, index) => BigInt(index));
  const status = requireLowLevel().append("low", [{ type: "int64", values }], lowLevelMonotonicMs);
  if (status !== "ok") {
    throw new Error(`low level append was rejected: status=${status}`);
  }
  return Promise.resolve();
}

/** 低レベル API でコミットする */
async function commitLowLevel(): Promise<void> {
  await requireLowLevel().commit();
}

/** 低レベル API へ時刻を通知し、I/O を進める */
async function tickLowLevel(monotonicMs: number): Promise<void> {
  const runner = requireLowLevel();
  runner.tick(monotonicMs);
  lowLevelMonotonicMs = monotonicMs;
  await runner.pump();
}

/** 低レベル API でコンパクションする */
async function compactLowLevel(): Promise<{
  readonly compacted: number;
  readonly replaced: number;
}> {
  // 出力のパスは環境で変わるため、テストの比較用に数だけを返す
  const { compacted, replaced } = await requireLowLevel().compact();
  return { compacted, replaced };
}

/** 低レベル API のセグメント一覧を返す */
function snapshotLowLevel(): readonly LowLevelSegment[] {
  return requireLowLevel()
    .segments()
    .map((segment) => ({
      path: segment.path,
      table: segment.table,
      partitionStartMs: segment.partitionStartMs.toString(),
      sequence: segment.sequence.toString(),
      bytes: segment.bytes.toString(),
      rows: segment.rows?.toString(),
    }));
}

/** 低レベル API のパーティションドロップを返す */
function dropsLowLevel(): readonly LowLevelDrop[] {
  return lowLevelDrops;
}

/** 低レベル API のパーティションドロップの失敗を返す */
function failuresLowLevel(): readonly LowLevelDropFailure[] {
  return lowLevelFailures;
}

/** 低レベル API の deleteDirectory の失敗を切り替える */
function setLowLevelFailDeleteDirectory(fail: boolean): void {
  if (lowLevelStorage === undefined) {
    throw new Error("low level storage is not failing");
  }
  lowLevelStorage.failDeleteDirectory = fail;
}

/** 低レベル API で観測したセグメントの失敗を返す */
function segmentFailuresLowLevel(): readonly LowLevelSegmentFailure[] {
  return lowLevelSegmentFailures;
}

/** 低レベル API を閉じる */
async function closeLowLevel(): Promise<void> {
  await requireLowLevel().close();
  lowLevelRunner = undefined;
}

/** ワーカーの共有を確かめるテーブルの名前 */
const HISTORY_TABLE = "history_events";

/** 履歴付きの登録で使う、最小のスキーマ */
const HISTORY_SCHEMA = { kind: "int64" } as const;

/** 履歴付きの登録で、末尾にカラムを追加したスキーマ */
const EXTENDED_HISTORY_SCHEMA = { kind: "int64", note: "string?" } as const;

/**
 * 共有しているエンジンへ、partition spec の履歴を指定してテーブルを登録する
 *
 * 登録できた場合は空文字列を返し、失敗した場合は例外の名前を返す。別のタブが登録した
 * 履歴と同じかを、ワーカーが照合することを確かめるために使う。
 */
async function registerHistoryTable(
  partitions: readonly (readonly PartitionDefinition[])[],
  defaultSpecId: number,
  extended: boolean,
): Promise<string> {
  try {
    await requireStore().table(HISTORY_TABLE, extended ? EXTENDED_HISTORY_SCHEMA : HISTORY_SCHEMA, {
      partitions,
      defaultSpecId,
    });
    return "";
  } catch (error) {
    return error instanceof Error ? error.name : String(error);
  }
}

/** 指定したテーブルだけで、確定済みのセグメントを書き換える */
async function rewriteStoreTables(tables: readonly string[]): Promise<{
  readonly compacted: number;
  readonly replaced: number;
  readonly path: string | undefined;
}> {
  const result = await requireStore().rewrite(tables);
  return { compacted: result.compacted, replaced: result.replaced, path: result.path };
}

/** テスト専用: ワーカーとの接続が失われたときの後始末を呼ぶ */
function terminateStore(): void {
  storeInternalOperations(requireStore()).terminate();
}

/** スナップショットの排他ロックを取得できるかどうかを返す */
function snapshotLockAvailable(directory: string): Promise<boolean> {
  return navigator.locks.request(
    snapshotLockName(directory),
    { ifAvailable: true },
    (lock) => lock !== null,
  );
}

const api: AkeTestApi = {
  async openStore(options: StoreTestOptions): Promise<void> {
    // すでに開いているストアを、別のストアで誤って上書きしないようにする
    if (store !== undefined) {
      throw new Error("store is already open in the test page");
    }
    retentionDrops = [];
    const opened = await openConfiguredStore(options);
    opened.onDropped = (dropped: DroppedRows): void => {
      droppedRows += dropped.rows;
      droppedReasons.push(dropped.reason);
    };
    opened.onRetentionDrop = (dropped): void => {
      retentionDrops.push({
        table: dropped.table,
        segments: dropped.segments,
        bytes: dropped.bytes.toString(),
        droppedBeforeMs: dropped.droppedBeforeMs,
      });
    };
    store = opened;
  },

  async openStoreError(options: StoreTestOptions): Promise<string> {
    // 開いたストアを閉じるだけのために使い、開いているストアの状態には触れない
    let opened: Store | undefined;
    try {
      opened = await openConfiguredStore(options);
    } catch (error) {
      const name = error instanceof Error ? error.name : "Error";
      const message = error instanceof Error ? error.message : String(error);
      return `${name}|${String(isStoreRetentionConflictError(error))}|${message}`;
    }
    await opened.close();
    return "";
  },

  async closeStore(): Promise<void> {
    await requireStore().close();
    store = undefined;
  },

  async destroyStore(directory: string): Promise<void> {
    await Store.destroy(directory);
  },

  storageStatus(): Promise<StorageStatus> {
    return Store.storageStatus();
  },

  async appendSampleRows(
    tableName: string,
    start: number,
    count: number,
    useBatch: boolean,
  ): Promise<void> {
    const table = await requireStore().table(tableName, SAMPLE_SCHEMA);
    const rows = Array.from({ length: count }, (_, offset) => sampleRow(start + offset));
    if (!useBatch) {
      for (const row of rows) {
        table.append(row);
      }
      return;
    }
    table.appendBatch({
      sequence: BigInt64Array.from(rows, (row) => row.sequence),
      timestamp_ns: BigInt64Array.from(rows, (row) => row.timestamp_ns),
      sample_rate: Int32Array.from(rows, (row) => row.sample_rate),
      rms: Float32Array.from(rows, (row) => row.rms),
      clock_drift: Float64Array.from(rows, (row) => row.clock_drift),
      vad: rows.map((row) => row.vad),
      kind: rows.map((row) => row.kind),
      payload: rows.map((row) => row.payload),
    });
  },

  async appendNullableRows(
    tableName: string,
    start: number,
    count: number,
    useBatch: boolean,
  ): Promise<void> {
    const table = await requireStore().table(tableName, NULLABLE_SCHEMA);
    const rows = Array.from({ length: count }, (_, offset) => nullableRow(start + offset));
    if (!useBatch) {
      for (const row of rows) {
        // NULL のカラムは、値が undefined のプロパティとして渡す
        table.append(row);
      }
      return;
    }
    table.appendBatch({
      sequence: BigInt64Array.from(rows, (row) => row.sequence),
      rtt_ms: rows.map((row) => row.rtt_ms),
      label: rows.map((row) => row.label),
      flag: rows.map((row) => row.flag),
      count: rows.map((row) => row.count),
      total: rows.map((row) => row.total),
      ratio: rows.map((row) => row.ratio),
      payload: rows.map((row) => row.payload),
    });
  },

  async appendDateTimeRows(tableName: string): Promise<void> {
    const table = await requireStore().table(tableName, DATE_TIME_SCHEMA);
    table.appendBatch({
      day: Int32Array.from(DATE_TIME_ROWS, (row) => row.day),
      clock: BigInt64Array.from(DATE_TIME_ROWS, (row) => row.clock),
    });
  },

  async appendLargePayloadRows(
    tableName: string,
    count: number,
    payloadSize: number,
  ): Promise<void> {
    const table = await requireStore().table(tableName, LARGE_PAYLOAD_SCHEMA);
    const rows = Array.from({ length: count }, (_, index) => ({
      sequence: BigInt(index),
      payload: largePayload(index, payloadSize),
    }));
    table.appendBatch({
      sequence: BigInt64Array.from(rows, (row) => row.sequence),
      payload: rows.map((row) => row.payload),
    });
  },

  async appendPrototypeBatchRows(tableName: string): Promise<void> {
    // スキーマを Schema として扱い、値を省略したバッチを渡せるようにする。カラム名が
    // Object.prototype と同名でも、省略したカラムを NULL または既定値にする
    const schema = {
      id: "int32",
      toString: "string?",
      constructor: "string",
      ["__proto__"]: "string?",
    } as const satisfies Schema;
    const table = await requireStore().table<Schema>(tableName, schema, {
      // constructor と同名のカラムにも、自身のプロパティとして既定値を渡す
      defaults: { constructor: "fallback" },
    });
    // toString と __proto__ は NULL を許容するカラムであり、プロパティごと省略して NULL に
    // する。constructor は NULL を許容しないカラムであり、省略して既定値にする
    table.appendBatch({ id: Int32Array.of(1, 2) });
  },

  async appendJsonTexts(tableName: string, texts: readonly string[]): Promise<void> {
    const table = await requireStore().jsonTable(tableName, JSON_SCHEMA);
    for (const text of texts) {
      table.appendJson(text);
    }
  },

  async commit(): Promise<void> {
    await requireStore().commit();
  },

  async compact(): Promise<{ readonly compacted: number; readonly replaced: number }> {
    // 出力のパスは環境で変わるため、テストの比較用に数だけを返す
    const { compacted, replaced } = await requireStore().compact();
    return { compacted, replaced };
  },

  async snapshot(): Promise<SegmentSummary[]> {
    const snapshot = await requireStore().snapshot();
    try {
      return snapshot.segments.map((segment) => summarize(segment));
    } finally {
      await snapshot.close();
    }
  },

  async holdSnapshot(): Promise<number> {
    heldSnapshot = await requireStore().snapshot();
    return heldSnapshot.segments.length;
  },

  async readHeldSnapshot(): Promise<HeldSnapshotRead> {
    const snapshot = heldSnapshot;
    heldSnapshot = undefined;
    if (snapshot === undefined) {
      throw new Error("snapshot is not held");
    }
    const [segment] = snapshot.segments;
    try {
      if (segment === undefined) {
        return { segments: 0, read: "missing" };
      }
      // 閉じたストアの一覧からファイルを取得しようとした場合に、待ち続けないようにする
      await withTimeout(snapshot.getFile(segment), 5000);
      return { segments: snapshot.segments.length, read: "returned" };
    } catch (error) {
      return {
        segments: snapshot.segments.length,
        read: error instanceof Error ? error.message : String(error),
      };
    } finally {
      await snapshot.close();
    }
  },

  async holdSampleTable(tableName: string): Promise<void> {
    heldSampleTable = await requireStore().table(tableName, SAMPLE_SCHEMA);
  },

  appendHeldTableRow(): string {
    const table = heldSampleTable;
    if (table === undefined) {
      throw new Error("held table is not set");
    }
    try {
      table.append(sampleRow(0));
      return "";
    } catch (error) {
      return error instanceof Error ? error.message : String(error);
    }
  },

  retentionDrops(): readonly RetentionDropSummary[] {
    return retentionDrops;
  },

  retentionMaxAgeMs(): number | undefined {
    return requireStore().retention?.maxAgeMs;
  },

  startupExpiryCandidates(): StartupExpiryCandidatesSummary {
    // 期限切れに見えるパーティションの概要は、テーブルの登録で増えるため、呼ばれた時点の
    // ストアの値を使う
    const candidates = requireStore().startupExpiryCandidates;
    return {
      partitions: candidates.partitions,
      segments: candidates.segments,
      bytes: candidates.bytes.toString(),
    };
  },

  async advanceClock(ms: number): Promise<void> {
    await storeInternalOperations(requireStore()).advanceClock(ms);
  },

  async queryParquetFiles(options: QueryParquetFilesOptions): Promise<QueryRow[]> {
    const { database, connection } = await connectDuckdb();
    const files = await listDirectoryFiles(options.directory);
    const prefix = `tables/${options.table}/`;
    const tableFiles = files.filter(
      (file) => file.path.startsWith(prefix) && file.path.endsWith(".parquet"),
    );
    if (tableFiles.length === 0) {
      throw new Error(
        `no parquet files found: directory=${options.directory}, table=${options.table}`,
      );
    }
    registeredFiles += 1;
    const root = `stored-${registeredFiles}`;
    const names: string[] = [];
    for (const file of tableFiles) {
      const opened = await opfsFile(options.directory, file.path);
      const name = `${root}/${file.path}`;
      await database.registerFileHandle(name, opened, DuckDBDataProtocol.BROWSER_FILEREADER, true);
      names.push(name);
    }
    const source =
      options.glob === true
        ? quote(`${root}/tables/${options.table}/**/*.parquet`)
        : `[${names.map((name) => quote(name)).join(", ")}]`;
    await connection.query(
      `CREATE OR REPLACE VIEW t AS SELECT * FROM read_parquet(${source}, union_by_name = true)`,
    );
    const result = await connection.query(options.sql);
    const columnNames = result.schema.fields.map((field) => field.name);
    const resultRows: readonly unknown[] = result.toArray();
    return resultRows.map((row) => {
      const normalized: Record<string, QueryValue> = {};
      for (const columnName of columnNames) {
        normalized[columnName] = normalize(columnOf(row, columnName));
      }
      return normalized;
    });
  },

  async query(tableName: string, sql: string): Promise<QueryRow[]> {
    const { database, connection } = await connectDuckdb();
    const snapshot = await requireStore().snapshot();
    try {
      // 確定済みのセグメントを、ファイル全体をメモリへ読み込まない File として登録する
      const names: string[] = [];
      for (const segment of snapshot.segments) {
        if (segment.table === tableName) {
          const file = await snapshot.getFile(segment);
          registeredFiles += 1;
          const name = `segment-${registeredFiles}.parquet`;
          await database.registerFileHandle(
            name,
            file,
            DuckDBDataProtocol.BROWSER_FILEREADER,
            true,
          );
          names.push(name);
        }
      }
      const list = `[${names.map((name) => quote(name)).join(", ")}]`;
      await connection.query(
        `CREATE OR REPLACE VIEW t AS SELECT * FROM read_parquet(${list}, file_row_number = true)`,
      );
      await connection.query(
        `CREATE OR REPLACE VIEW files AS SELECT * FROM parquet_metadata(${list})`,
      );
      const result = await connection.query(sql);
      const columnNames = result.schema.fields.map((field) => field.name);
      // 行と値の型は SQL によって実行時に決まるため、unknown として受け取って変換する
      const resultRows: readonly unknown[] = result.toArray();
      return resultRows.map((row) => {
        const normalized: Record<string, QueryValue> = {};
        for (const columnName of columnNames) {
          normalized[columnName] = normalize(columnOf(row, columnName));
        }
        return normalized;
      });
    } finally {
      await snapshot.close();
    }
  },

  async listOpfs(directory: string): Promise<OpfsFile[]> {
    const origin = await navigator.storage.getDirectory();
    const files: OpfsFile[] = [];
    try {
      const root = await origin.getDirectoryHandle(directory);
      await walk(root, "", files);
    } catch (error) {
      // まだ一度も開いていないディレクトリは、ファイルがないものとして扱う
      if (!(error instanceof DOMException && error.name === "NotFoundError")) {
        throw error;
      }
    }
    return files.toSorted((left, right) => left.path.localeCompare(right.path));
  },

  droppedRows(): number {
    return droppedRows;
  },

  droppedReasons(): string[] {
    return [...droppedReasons];
  },

  async loopbackAvailable(): Promise<boolean> {
    const peer = new RTCPeerConnection();
    try {
      const { promise: gathered, resolve: resolveGathered } = Promise.withResolvers<boolean>();
      const timer = setTimeout(() => {
        resolveGathered(false);
      }, CHANNEL_OPEN_TIMEOUT_MS);
      peer.addEventListener("icecandidate", (event) => {
        // 候補が 1 つでも集まれば、ループバックの接続を張れる見込みがある
        clearTimeout(timer);
        resolveGathered(event.candidate !== null);
      });
      peer.createDataChannel("probe");
      await peer.setLocalDescription(await peer.createOffer());
      return await gathered;
    } finally {
      peer.close();
    }
  },

  async collectWebRtcStats(options: WebRtcCollectOptions): Promise<WebRtcTally> {
    const table = await requireStore().table("webrtc-stats", WEBRTC_STATS_SCHEMA);

    // 同じページの中で 2 つの接続をつなぐ (ループバック)
    const caller = new RTCPeerConnection();
    const callee = new RTCPeerConnection();
    relayCandidates(caller, callee);
    relayCandidates(callee, caller);

    // 映像: 色を変え続ける canvas を送る。カメラの権限を必要としない
    const canvas = document.createElement("canvas");
    canvas.width = 320;
    canvas.height = 240;
    const context = canvas.getContext("2d");
    let frame = 0;
    const drawTimer = setInterval(() => {
      frame += 1;
      if (context !== null) {
        context.fillStyle = `hsl(${(frame * 7) % 360} 80% 50%)`;
        context.fillRect(0, 0, canvas.width, canvas.height);
      }
    }, 33);
    const stream = canvas.captureStream(30);
    for (const track of stream.getTracks()) {
      caller.addTrack(track, stream);
    }

    // データ: Data Channel で一定の間隔でメッセージを送り続ける
    const channel = caller.createDataChannel("ake");
    const offer = await caller.createOffer();
    await caller.setLocalDescription(offer);
    await callee.setRemoteDescription(offer);
    const answer = await callee.createAnswer();
    await callee.setLocalDescription(answer);
    await caller.setRemoteDescription(answer);
    await waitForOpen(channel, caller);
    const sendTimer = setInterval(() => {
      channel.send("x".repeat(256));
    }, 20);

    let samples = 0;
    const tally: MutableTally = { rows: 0, rowsByType: {}, callerDataChannelBytesSent: 0 };
    const connections: readonly (readonly [string, RTCPeerConnection])[] = [
      ["caller", caller],
      ["callee", callee],
    ];
    const deadline = performance.now() + options.durationMs;
    try {
      while (performance.now() < deadline) {
        const collectedAt = BigInt(Date.now());
        for (const [connection, peer] of connections) {
          const stats = await peer.getStats();
          for (const entry of stats.values()) {
            appendReport(table, tally, samples, collectedAt, connection, entry);
          }
        }
        samples += 1;
        await sleep(options.intervalMs);
      }
    } finally {
      clearInterval(sendTimer);
      clearInterval(drawTimer);
      for (const track of stream.getTracks()) {
        track.stop();
      }
      caller.close();
      callee.close();
    }
    return {
      samples,
      rows: tally.rows,
      rowsByType: tally.rowsByType,
      callerDataChannelBytesSent: tally.callerDataChannelBytesSent,
    };
  },

  openLowLevel,
  appendLowLevelRows,
  commitLowLevel,
  tickLowLevel,
  compactLowLevel,
  snapshotLowLevel,
  dropsLowLevel,
  failuresLowLevel,
  setLowLevelFailDeleteDirectory,
  segmentFailuresLowLevel,
  closeLowLevel,
  registerHistoryTable,
  rewriteStoreTables,
  terminateStore,
  snapshotLockAvailable,
};

window.akeTest = api;

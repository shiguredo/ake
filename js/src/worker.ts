// SharedWorker のエントリ。
//
// エンジン (Wasm) と OPFS への書き込みをワーカーの中で動かし、圧縮や I/O が
// メインスレッドのリアルタイム処理を妨げないようにする。同じストアを開いたタブは、
// すべて同じワーカーにつながり、1 つのエンジンを共有する。
//
// 根拠: HTML Standard (WHATWG Living Standard) の 10.2.6.4 節 "Shared workers and the
// SharedWorker interface"。同じオリジンの、スクリプトの URL と名前が同じ SharedWorker は、
// 1 つのワーカーを共有する。Living Standard であり、将来変更される可能性がある。

import { EngineRunner } from "./engine.ts";
import { snapshotLockName } from "./lock.ts";
import { WORKER_PROTOCOL_VERSION, tableDefinitionConflict, tableDefinitionOf } from "./messages.ts";
import type {
  AppendJsonRequest,
  AppendRequest,
  CreateJsonTableRequest,
  CreateTableRequest,
  GetFileRequest,
  OpenRequest,
  ResultValue,
  WorkerRequest,
  WorkerResponse,
} from "./messages.ts";
import { DEFAULT_PARTITION_MS } from "./retention.ts";
import type { RetentionOptions } from "./retention.ts";
import { OpfsStorage } from "./storage/opfs.ts";
import { messageOf, nameOf } from "./strings.ts";
import type { EngineOptions, StartupExpiryCandidates } from "./wasm.ts";

/** 開いているストアの状態 */
interface OpenStore {
  readonly directory: string;
  readonly runner: EngineRunner;
  readonly storage: OpfsStorage;
  /** エンジンを起動したときの設定。後から開くタブの設定と比べる */
  readonly options: OpenRequest["options"];
  readonly retention: RetentionOptions | undefined;
  readonly startupExpiryCandidates: StartupExpiryCandidates;
  readonly tickIntervalMs: number;
  /** エンジンを起動したときの、置き換え済みセグメントを残すかどうか */
  readonly keepSupersededSegments: boolean;
  /** エンジンへ時刻を通知するタイマーの ID */
  readonly timer: ReturnType<typeof setInterval>;
  /** ポートごとの、完了の応答を待つコミット */
  readonly clients: Map<MessagePort, Set<Promise<void>>>;
  /** 作成済みのテーブルの定義 (キーは名前、値は定義を文字列にしたもの) */
  readonly tables: Map<string, string>;
}

/** 起動済みのエンジンと異なるリテンションが明示された */
class RetentionConflictError extends Error {
  override name = "RetentionConflictError";
}

/** 開いているストア。開いているタブがない間は undefined */
let store: OpenStore | undefined;

/** タブへメッセージを送る */
function respond(port: MessagePort, response: WorkerResponse): void {
  port.postMessage(response);
}

/** エンジンを起動し、ストアを開く */
async function start(
  request: OpenRequest,
  retention: RetentionOptions | undefined,
): Promise<OpenStore> {
  const response = await fetch(request.wasmUrl);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${request.wasmUrl}, status=${response.status}`);
  }
  const wasm = await response.arrayBuffer();
  const storage = await OpfsStorage.open(request.directory);
  // 起動に失敗した場合も、ストレージと排他ロックの解放は runner に任せる
  const { options } = request;
  const clients = new Map<MessagePort, Set<Promise<void>>>();
  const partitionMs = options.partitionMs ?? DEFAULT_PARTITION_MS;
  // ファイルの削除は、スナップショットの読み取りロックと排他にする。読み取り中に
  // OPFS のファイルが消えて、登録済みの File が読めなくなるのを防ぐ
  const deleteLock = snapshotLockName(request.directory);
  const deleteGuard = (operation: () => Promise<void>): Promise<void> =>
    navigator.locks.request(deleteLock, { mode: "exclusive" }, operation);
  // 復旧で置き換え済みのセグメントを残すかどうかは、エンジンを起動するときにだけ使う。
  // 設定の一致の判定からは外し、ここでエンジンの設定へ渡す
  const engineOptions: EngineOptions = {
    ...options,
    keepSupersededSegments: request.keepSupersededSegments,
    ...(retention === undefined ? {} : { retention }),
  };
  const { runner, startupExpiryCandidates } = await EngineRunner.start(
    wasm,
    storage,
    engineOptions,
    {
      onSegmentFailed: (path, lostRows) => {
        // 破棄したセグメントの行が、どのタブのものかは分からない。開いているすべてのタブへ知らせる
        for (const client of clients.keys()) {
          respond(client, {
            type: "dropped",
            table: "",
            rows: Number(lostRows),
            reason: `segment was discarded because of an I/O failure: path=${path}`,
          });
        }
      },
      onIoFailed: (error, path) => {
        // 容量不足など、利用者に知らせるべき原因を、開いているすべてのタブへ知らせる
        const event: WorkerResponse = {
          type: "storageError",
          name: nameOf(error),
          message: messageOf(error),
          path,
        };
        for (const client of clients.keys()) {
          respond(client, event);
        }
      },
      onPartitionDropped: (dropped) => {
        for (const client of clients.keys()) {
          respond(client, {
            type: "retentionDrop",
            table: dropped.table,
            segments: dropped.segments,
            bytes: dropped.bytes,
            droppedBeforeMs: dropped.partitionStartMs + partitionMs,
          });
        }
      },
      onPartitionDropFailed: (failed) => {
        for (const client of clients.keys()) {
          respond(client, {
            type: "retentionDropFailed",
            table: failed.table,
            segments: failed.segments,
            bytes: failed.bytes,
            droppedBeforeMs: failed.partitionStartMs + partitionMs,
          });
        }
      },
    },
    deleteGuard,
  );
  // エンジンの起動時と同じワーカーにある単調時計を使う
  const timer = setInterval(() => {
    try {
      runner.tick(performance.now());
    } catch (error) {
      clearInterval(timer);
      // 継続できないときは、開いているタブの操作に失敗理由を返す
      runner.fail(new Error(`engine tick failed: ${messageOf(error)}`));
    }
  }, request.tickIntervalMs);
  return {
    directory: request.directory,
    runner,
    storage,
    options,
    retention,
    startupExpiryCandidates,
    tickIntervalMs: request.tickIntervalMs,
    keepSupersededSegments: request.keepSupersededSegments,
    timer,
    clients,
    tables: new Map(),
  };
}

/**
 * 後から開くタブの設定が、起動済みのエンジンの設定と同じであることを確かめる
 *
 * エンジンの設定は、起動した後には変えられない。違う設定を黙って無視すると、タブは自分の
 * 設定で動いていると誤解するため、エラーにする。
 */
function ensureSameOptions(current: OpenStore, request: OpenRequest): void {
  const expected: Record<string, unknown> = {
    ...current.options,
    directory: current.directory,
    tickIntervalMs: current.tickIntervalMs,
    keepSupersededSegments: current.keepSupersededSegments,
  };
  const actual: Record<string, unknown> = {
    ...request.options,
    directory: request.directory,
    tickIntervalMs: request.tickIntervalMs,
    keepSupersededSegments: request.keepSupersededSegments,
  };
  const different = Object.keys(expected).filter((key) => expected[key] !== actual[key]);
  if (different.length > 0) {
    const details = different
      .map((key) => `${key}: expected=${String(expected[key])}, actual=${String(actual[key])}`)
      .join("; ");
    throw new Error(`store is already open with different options: ${details}`);
  }
}

/**
 * タブがいなくなったら、そのタブを切り離す
 *
 * タブは、開いている間、自分だけが知っている名前のロックを保持している。閉じるか、
 * 読み込み直すか、異常終了すると、ロックは解放される。同じ名前のロックを要求しておくと、
 * そのときに取得できる。ポートには、相手がいなくなったことを確実に知る手段がない。
 */
function watchClient(port: MessagePort, clientLock: string): void {
  const watch = async (): Promise<void> => {
    try {
      await navigator.locks.request(clientLock, () => {
        enqueue(() => detachSilently(port));
      });
    } catch {
      // ロックを要求できない場合は、タブからの閉じる依頼だけで切り離す
    }
  };
  // タブがいなくなるまで完了しないため、完了は待たない。失敗は watch の中で処理している
  void watch();
}

/** ストアを開く。エンジンが起動済みであれば、それを共有する */
async function open(port: MessagePort, request: OpenRequest): Promise<ResultValue> {
  if (request.protocolVersion !== WORKER_PROTOCOL_VERSION) {
    throw new Error("incompatible store worker: reload the application with matching assets");
  }
  if (store?.clients.has(port) === true) {
    throw new Error("store is already open in this tab");
  }
  // 入力はメイン側で正規化済み。false と省略は、合流の可否を判断するまで区別する
  const retention = request.retention === false ? undefined : request.retention;
  if (store === undefined) {
    store = await start(request, retention);
  } else {
    ensureSameOptions(store, request);
    const expected = JSON.stringify(store.retention ?? false);
    const actual = JSON.stringify(retention ?? false);
    if (request.retention !== undefined && expected !== actual) {
      throw new RetentionConflictError(
        `store retention differs from the already open store: expected=${expected}, actual=${actual}`,
      );
    }
  }
  store.clients.set(port, new Set());
  watchClient(port, request.clientLock);
  return {
    kind: "opened",
    protocolVersion: WORKER_PROTOCOL_VERSION,
    startupExpiryCandidates: store.startupExpiryCandidates,
    retention: store.retention,
  };
}

/** タブが開いているストアを返す。開いていなければ例外を投げる */
function openStore(port: MessagePort): OpenStore {
  if (store?.clients.has(port) !== true) {
    throw new Error("store is not open");
  }
  return store;
}

/**
 * テーブルを作る。同じ定義で作成済みであれば、何もしない
 *
 * 複数のタブが同じテーブルを使うためである。違う定義で作成済みの場合は例外を投げる。
 */
function createTable(
  current: OpenStore,
  request: CreateTableRequest | CreateJsonTableRequest,
): void {
  const definition = tableDefinitionOf(request);
  const existing = current.tables.get(request.name);
  if (existing !== undefined) {
    if (existing !== definition) {
      throw tableDefinitionConflict(request.name);
    }
    return;
  }
  if (request.type === "createTable") {
    current.runner.createTable(request.name, request.fields);
  } else {
    current.runner.createJsonTable(request.name, request.columns, request.payload);
  }
  current.tables.set(request.name, definition);
}

/** 行を追加する。追加できなかった場合は、捨てた行数をタブへ知らせる */
function append(port: MessagePort, request: AppendRequest): void {
  try {
    const current = openStore(port);
    const status = current.runner.append(request.table, request.columns, performance.now());
    if (status === "backpressure") {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: request.rowCount,
        reason: "too many pending writes",
      });
    }
  } catch (error) {
    respond(port, {
      type: "dropped",
      table: request.table,
      rows: request.rowCount,
      reason: messageOf(error),
    });
  }
}

/**
 * JSON のテキストを行として追加する
 *
 * 行にできなかったテキストは、1 件ごとに理由を付けてタブへ知らせる。
 * 行にできたテキストを追加できなかった場合は、その行数をまとめて知らせる。
 */
function appendJson(port: MessagePort, request: AppendJsonRequest): void {
  try {
    const current = openStore(port);
    const result = current.runner.appendJsonEncoded(
      request.table,
      request.data,
      request.lengths,
      performance.now(),
    );
    for (const rejected of result.rejected) {
      respond(port, { type: "dropped", table: request.table, rows: 1, reason: rejected.reason });
    }
    const accepted = request.lengths.length - result.rejected.length;
    if (result.status === "backpressure" && accepted > 0) {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: accepted,
        reason: "too many pending writes",
      });
    }
  } catch (error) {
    respond(port, {
      type: "dropped",
      table: request.table,
      rows: request.lengths.length,
      reason: messageOf(error),
    });
  }
}

/**
 * タブを切り離す。ストアを開いているタブがなくなったら、エンジンを止める
 *
 * すでに切り離したタブに対しては、何もしない。
 */
async function detach(port: MessagePort): Promise<void> {
  const current = store;
  if (current?.clients.delete(port) !== true || current.clients.size > 0) {
    return;
  }
  store = undefined;
  clearInterval(current.timer);
  // 次の open が同じディレクトリを取得する前に排他の解放まで待つ
  await current.runner.close();
}

/** いなくなったタブを切り離す。エンジンを止めるときの失敗は、知らせる相手がいないため無視する */
async function detachSilently(port: MessagePort): Promise<void> {
  try {
    await detach(port);
  } catch {
    // 開いているタブがないため、失敗を知らせる相手がいない
  }
}

/** 応答を返す依頼を処理する */
function handle(
  port: MessagePort,
  request: Extract<
    WorkerRequest,
    { type: "open" | "createTable" | "createJsonTable" | "snapshot" }
  >,
): ResultValue | Promise<ResultValue> {
  switch (request.type) {
    case "open": {
      return open(port, request);
    }
    case "createTable":
    case "createJsonTable": {
      createTable(openStore(port), request);
      return { kind: "done" };
    }
    case "snapshot": {
      return { kind: "snapshot", segments: openStore(port).runner.segments() };
    }
  }
}

/** ストアを開き直して別の世代から読まないよう、取得の前後で所有者を確認する */
async function getFile(port: MessagePort, request: GetFileRequest): Promise<ResultValue> {
  const current = openStore(port);
  const file = await current.storage.getFile(request.path);
  if (openStore(port) !== current) {
    throw new Error("store was closed while opening a segment");
  }
  // File API §4 では File を構造化複製できる。バイト列を明示的に読み込まずにタブへ返す。
  return { kind: "file", file };
}

/** 操作できなかった理由をタブへ返す */
function respondError(port: MessagePort, id: number, error: unknown): void {
  const message = messageOf(error);
  if (error instanceof RetentionConflictError) {
    respond(port, { type: "error", id, message, code: "retentionConflict" });
  } else {
    respond(port, { type: "error", id, message });
  }
}

/** 結果を待ち、操作の受け付けとは独立して応答する */
async function reply(
  port: MessagePort,
  id: number,
  handleRequest: () => ResultValue | Promise<ResultValue>,
): Promise<void> {
  try {
    const value = await handleRequest();
    respond(port, { type: "result", id, value });
  } catch (error) {
    respondError(port, id, error);
  }
}

/** コミットを受信順で登録し、完了の応答だけを後から送る */
function commit(port: MessagePort, id: number): void {
  const current = openStore(port);
  const pending = current.clients.get(port);
  if (pending === undefined) {
    throw new Error("store is not open");
  }
  const completed = reply(port, id, async () => {
    await current.runner.commit();
    return { kind: "done" };
  });
  pending.add(completed);
  const forget = async (): Promise<void> => {
    try {
      await completed;
    } catch {
      // タブへの応答が失敗しても、応答待ちの一覧から外す
    } finally {
      pending.delete(completed);
    }
  };
  void forget();
}

/** タブからのメッセージを処理する */
async function dispatch(port: MessagePort, request: WorkerRequest): Promise<void> {
  if (request.type === "append") {
    append(port, request);
    return;
  }
  if (request.type === "appendJson") {
    appendJson(port, request);
    return;
  }
  try {
    switch (request.type) {
      case "commit": {
        commit(port, request.id);
        break;
      }
      case "close": {
        const pending = openStore(port).clients.get(port);
        await detach(port);
        // このタブへのコミットの応答を先に送る。他のタブの操作は待たせない
        void reply(port, request.id, async () => {
          if (pending !== undefined) {
            await Promise.allSettled(pending);
          }
          return { kind: "done" };
        });
        break;
      }
      case "compact": {
        void reply(port, request.id, async () => ({
          kind: "compacted",
          result: await openStore(port).runner.compact(),
        }));
        break;
      }
      case "rewrite": {
        void reply(port, request.id, async () => ({
          kind: "compacted",
          result: await openStore(port).runner.rewrite(request.tables),
        }));
        break;
      }
      case "finalize": {
        void reply(port, request.id, async () => ({
          kind: "finalized",
          removed: await openStore(port).runner.finalize(request.paths),
        }));
        break;
      }
      case "removeSealed": {
        void reply(port, request.id, async () => ({
          kind: "removedSealed",
          removed: await openStore(port).runner.removeSealed(request.paths),
        }));
        break;
      }
      case "getFile": {
        void reply(port, request.id, () => getFile(port, request));
        break;
      }
      case "open":
      case "createTable":
      case "createJsonTable":
      case "snapshot": {
        await reply(port, request.id, () => handle(port, request));
        break;
      }
    }
  } catch (error) {
    respondError(port, request.id, error);
  }
}

/**
 * 最後に受け取ったメッセージの処理
 *
 * メッセージは、どのタブから届いたものも、届いた順に 1 つずつ処理する。ストアを開き終える
 * 前に届いたテーブルの作成や行の追加を、開き終えた後に実行するためである。
 */
let queue: Promise<void> = Promise.resolve();

/** 前の処理が終わってから、次の処理を実行する */
function enqueue(task: () => Promise<void>): void {
  const run = async (previous: Promise<void>): Promise<void> => {
    try {
      await previous;
    } catch {
      // 前の処理の失敗で、この処理を止めない
    }
    await task();
  };
  queue = run(queue);
}

globalThis.addEventListener("connect", (event) => {
  if (!(event instanceof MessageEvent)) {
    return;
  }
  const [port] = event.ports;
  if (port === undefined) {
    return;
  }
  port.addEventListener("message", (message: MessageEvent<WorkerRequest>) => {
    enqueue(() => dispatch(port, message.data));
  });
  port.start();
});

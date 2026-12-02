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
import type {
  AppendJsonRequest,
  AppendRequest,
  CompactRequest,
  OpenRequest,
  ResultValue,
  WorkerRequest,
  WorkerResponse,
} from "./messages.ts";
import { OpfsStorage } from "./storage/opfs.ts";
import type { EngineOptions } from "./wasm.ts";

/** 同じストアを複数のワーカーから同時に開かないための、ロックの名前の接頭辞 */
const LOCK_PREFIX = "ake:";

/** 省略されたセッションの名前に付ける、乱数部分の基数 */
const RANDOM_RADIX = 36;

/** 省略されたセッションの名前に付ける、乱数部分のバイト数 */
const RANDOM_BYTES = 4;

/** エンジンを起動するたびに異なるセッションの名前を作る */
function newSessionName(): string {
  const random = crypto.getRandomValues(new Uint8Array(RANDOM_BYTES));
  const suffix = [...random].map((byte) => byte.toString(RANDOM_RADIX)).join("");
  return `${Date.now().toString(RANDOM_RADIX)}-${suffix}`;
}

/** 開いているストアの状態 */
interface OpenStore {
  readonly directory: string;
  readonly runner: EngineRunner;
  /** エンジンを起動したときの設定。後から開くタブの設定と比べる */
  readonly options: EngineOptions;
  readonly tickIntervalMs: number;
  /** エンジンへ時刻を通知するタイマーの ID */
  readonly timer: ReturnType<typeof setInterval>;
  /** ロックを解放する関数 */
  readonly releaseLock: () => void;
  /** ストアを開いているタブにつながるポート */
  readonly clients: Set<MessagePort>;
  /** 作成済みのテーブルの定義 (キーは名前、値は定義を文字列にしたもの) */
  readonly tables: Map<string, string>;
}

/** 開いているストア。開いているタブがない間は undefined */
let store: OpenStore | undefined;

/** タブへメッセージを送る */
function respond(port: MessagePort, response: WorkerResponse): void {
  port.postMessage(response);
}

/** 例外をメッセージの文字列にする */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** ロックを取得できなかったことを表す値 */
const UNAVAILABLE = "unavailable";

/**
 * ストアのディレクトリに対する排他ロックを取得する
 *
 * 取得できた場合はロックを解放する関数を返す。他のワーカーが保持している場合は
 * "unavailable" を返す。
 *
 * 同じストアを開くタブは同じワーカーにつながるが、スクリプトの URL が異なると別のワーカーに
 * なる。ページを更新している途中で、古いスクリプトのタブと新しいスクリプトのタブが
 * 混ざった場合などである。そのときに 2 つのエンジンが同じストアへ書き込まないようにする。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 3.2.1 節 "The request() method"。
 * `ifAvailable` を指定すると、取得できない場合に待たずに null でコールバックが呼ばれる。
 * Working Draft であり、将来変更される可能性がある。
 */
function acquireLock(directory: string): Promise<(() => void) | typeof UNAVAILABLE> {
  const { promise: acquired, resolve: resolveAcquired } = Promise.withResolvers<
    (() => void) | typeof UNAVAILABLE
  >();
  // コールバックが返した Promise が解決するまで、ロックは保持され続ける
  const hold = async (lock: Lock | null): Promise<void> => {
    if (lock === null) {
      resolveAcquired(UNAVAILABLE);
      return;
    }
    const { promise: released, resolve: release } = Promise.withResolvers<void>();
    resolveAcquired(release);
    await released;
  };
  const request = async (): Promise<void> => {
    try {
      await navigator.locks.request(`${LOCK_PREFIX}${directory}`, { ifAvailable: true }, hold);
    } catch {
      // ロックの取得自体に失敗した場合も、取得できなかったものとして扱う
      resolveAcquired(UNAVAILABLE);
    }
  };
  // ロックを解放するまで完了しないため、完了は待たない。失敗は request の中で処理している
  void request();
  return acquired;
}

/** エンジンを起動し、ストアを開く */
async function start(request: OpenRequest): Promise<{ opened: OpenStore; deleted: number }> {
  const releaseLock = await acquireLock(request.directory);
  if (releaseLock === UNAVAILABLE) {
    throw new Error(`store is already open in another worker: directory=${request.directory}`);
  }
  try {
    const response = await fetch(request.wasmUrl);
    if (!response.ok) {
      throw new Error(
        `wasm could not be fetched: url=${request.wasmUrl}, status=${response.status}`,
      );
    }
    const wasm = await response.arrayBuffer();
    const storage = await OpfsStorage.open(request.directory);
    const options: EngineOptions = {
      ...request.options,
      session: request.session ?? newSessionName(),
    };
    const clients = new Set<MessagePort>();
    const { runner, deletedIncompleteSegments } = await EngineRunner.start(wasm, storage, options, {
      onSegmentFailed: (path, lostRows) => {
        // 破棄したセグメントの行が、どのタブのものかは分からない。開いているすべてのタブへ知らせる
        for (const client of clients) {
          respond(client, {
            type: "dropped",
            table: "",
            rows: Number(lostRows),
            reason: `segment was discarded because of an I/O failure: path=${path}`,
          });
        }
      },
    });
    // エンジンは時計を持たないため、単調に増加する時刻を定期的に通知する
    runner.tick(performance.now());
    const timer = setInterval(() => {
      runner.tick(performance.now());
    }, request.tickIntervalMs);
    const opened: OpenStore = {
      directory: request.directory,
      runner,
      options,
      tickIntervalMs: request.tickIntervalMs,
      timer,
      releaseLock,
      clients,
      tables: new Map(),
    };
    return { opened, deleted: deletedIncompleteSegments };
  } catch (error) {
    releaseLock();
    throw error;
  }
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
  };
  const actual: Record<string, unknown> = {
    ...request.options,
    // セッションの名前を省略した場合は、起動済みのエンジンのセッションを使う
    session: request.session ?? current.options.session,
    directory: request.directory,
    tickIntervalMs: request.tickIntervalMs,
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
  if (store?.clients.has(port) === true) {
    throw new Error("store is already open in this tab");
  }
  let deletedIncompleteSegments = 0;
  if (store === undefined) {
    const { opened, deleted } = await start(request);
    store = opened;
    deletedIncompleteSegments = deleted;
  } else {
    ensureSameOptions(store, request);
  }
  store.clients.add(port);
  watchClient(port, request.clientLock);
  return { kind: "opened", deletedIncompleteSegments };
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
  name: string,
  definition: unknown,
  create: () => void,
): void {
  const serialized = JSON.stringify(definition);
  const existing = current.tables.get(name);
  if (existing === undefined) {
    create();
    current.tables.set(name, serialized);
    return;
  }
  if (existing !== serialized) {
    throw new Error(
      `table is already created with a different definition: name=${name}, expected=${existing}, actual=${serialized}`,
    );
  }
}

/** 行を追加する。追加できなかった場合は、捨てた行数をタブへ知らせる */
function append(port: MessagePort, request: AppendRequest): void {
  try {
    const status = openStore(port).runner.append(request.table, request.columns);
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
    const result = openStore(port).runner.appendJsonEncoded(
      request.table,
      request.data,
      request.lengths,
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
  try {
    await current.runner.close();
  } finally {
    current.releaseLock();
  }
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
async function handle(
  port: MessagePort,
  request: Exclude<WorkerRequest, AppendRequest | AppendJsonRequest | CompactRequest>,
): Promise<ResultValue> {
  switch (request.type) {
    case "open": {
      return open(port, request);
    }
    case "createTable": {
      const current = openStore(port);
      createTable(current, request.name, { fields: request.fields }, () => {
        current.runner.createTable(request.name, request.fields);
      });
      return { kind: "done" };
    }
    case "createJsonTable": {
      const current = openStore(port);
      const definition = { columns: request.columns, payload: request.payload };
      createTable(current, request.name, definition, () => {
        current.runner.createJsonTable(request.name, request.columns, request.payload);
      });
      return { kind: "done" };
    }
    case "commit": {
      await openStore(port).runner.commit();
      return { kind: "done" };
    }
    case "snapshot": {
      return { kind: "snapshot", segments: openStore(port).runner.segments() };
    }
    case "close": {
      openStore(port);
      await detach(port);
      return { kind: "done" };
    }
  }
}

/**
 * 小さなセグメントをまとめて書き直し、終わったら応答を返す
 *
 * 例外は投げない。失敗は応答として返す。
 */
async function compact(port: MessagePort, request: CompactRequest): Promise<void> {
  try {
    const result = await openStore(port).runner.compact();
    respond(port, { type: "result", id: request.id, value: { kind: "compacted", result } });
  } catch (error) {
    respond(port, { type: "error", id: request.id, message: messageOf(error) });
  }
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
  if (request.type === "compact") {
    // 終わるまでに時間がかかる。その間も行の追加やコミットを処理できるよう、終了を待たない。
    // 失敗は compact の中で応答として返している
    void compact(port, request);
    return;
  }
  try {
    const value = await handle(port, request);
    respond(port, { type: "result", id: request.id, value });
  } catch (error) {
    respond(port, { type: "error", id: request.id, message: messageOf(error) });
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
    await previous;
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

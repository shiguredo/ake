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
import { messageOf } from "./strings.ts";
import type { EngineOptions, StartupDrops } from "./wasm.ts";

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
  /** 定義の不一致で作成に失敗したテーブル。ポートごとに、以後の追加を拒否する */
  readonly failedTables: Map<MessagePort, Set<string>>;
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
): Promise<{ opened: OpenStore; deleted: number; startupDrops: StartupDrops }> {
  let storage: OpfsStorage | undefined;
  try {
    const response = await fetch(request.wasmUrl);
    if (!response.ok) {
      throw new Error(
        `wasm could not be fetched: url=${request.wasmUrl}, status=${response.status}`,
      );
    }
    const wasm = await response.arrayBuffer();
    // ストアの排他ロックは OpfsStorage.open が取得する。ここで二重に取ると自分自身と衝突する
    storage = await OpfsStorage.open(request.directory);
    const releaseLock = (): void => {
      void storage?.close();
    };
    const options: EngineOptions = { ...request.options };
    const clients = new Set<MessagePort>();
    const { runner, deletedIncompleteSegments, startupDrops } = await EngineRunner.start(
      wasm,
      storage,
      options,
      {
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
        onPartitionDropped: (dropped) => {
          for (const client of clients) {
            respond(client, {
              type: "retentionDrop",
              table: dropped.table,
              segments: dropped.segments,
              bytes: dropped.bytes,
              droppedBeforeMs: dropped.partitionStartMs + (options.partitionMs ?? 3_600_000),
            });
          }
        },
        onPartitionDropFailed: (failed) => {
          for (const client of clients) {
            respond(client, {
              type: "retentionDropFailed",
              table: failed.table,
              segments: failed.segments,
              bytes: failed.bytes,
              droppedBeforeMs: failed.partitionStartMs + (options.partitionMs ?? 3_600_000),
            });
          }
        },
      },
    );
    // エンジンは時計を持たないため、単調に増加する時刻を定期的に通知する
    runner.tick(performance.now(), Date.now());
    const timer = setInterval(() => {
      runner.tick(performance.now(), Date.now());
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
      failedTables: new Map(),
    };
    return { opened, deleted: deletedIncompleteSegments, startupDrops };
  } catch (error) {
    await storage?.close();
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
    // 起動時刻は開くタブごとに異なるため、設定の比較には使わない
    initialWallMs: 0,
    directory: current.directory,
    tickIntervalMs: current.tickIntervalMs,
  };
  const actual: Record<string, unknown> = {
    ...request.options,
    initialWallMs: 0,
    directory: request.directory,
    tickIntervalMs: request.tickIntervalMs,
  };
  // 2 つ目のタブの指定は Store 側で実効値と比べるため、ここでは比較しない
  delete expected["retentionMaxAgeMs"];
  delete actual["retentionMaxAgeMs"];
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
  let startupDrops: StartupDrops = { partitions: 0, segments: 0, bytes: 0n };
  if (store === undefined) {
    const { opened, deleted, startupDrops: drops } = await start(request);
    store = opened;
    deletedIncompleteSegments = deleted;
    startupDrops = drops;
  } else {
    ensureSameOptions(store, request);
  }
  store.clients.add(port);
  watchClient(port, request.clientLock);
  return {
    kind: "opened",
    deletedIncompleteSegments,
    startupDrops,
    retentionMaxAgeMs: store.options.retentionMaxAgeMs ?? 0,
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
  port: MessagePort,
  name: string,
  definition: unknown,
  create: () => void,
): void {
  const serialized = JSON.stringify(definition);
  const existing = current.tables.get(name);
  if (existing === undefined) {
    create();
    current.tables.set(name, serialized);
    current.failedTables.get(port)?.delete(name);
    return;
  }
  if (existing !== serialized) {
    // このポートでは、このテーブルへの追加を受け付けない
    let failed = current.failedTables.get(port);
    if (failed === undefined) {
      failed = new Set<string>();
      current.failedTables.set(port, failed);
    }
    failed.add(name);
    throw new Error(
      `table is already created with a different definition: name=${name}, expected=${existing}, actual=${serialized}`,
    );
  }
  // 定義が一致したため、このポートの失敗状態を解除する
  current.failedTables.get(port)?.delete(name);
}

/** 行を追加する。追加できなかった場合は、捨てた行数をタブへ知らせる */
function append(port: MessagePort, request: AppendRequest): void {
  try {
    const current = openStore(port);
    if (current.failedTables.get(port)?.has(request.table) === true) {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: request.rowCount,
        reason: "table could not be created",
      });
      return;
    }
    const status = current.runner.append(request.table, request.columns);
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
    if (current.failedTables.get(port)?.has(request.table) === true) {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: request.lengths.length,
        reason: "table could not be created",
      });
      return;
    }
    const result = current.runner.appendJsonEncoded(request.table, request.data, request.lengths);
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
  current?.failedTables.delete(port);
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
      const definition = {
        fields: request.fields,
        retentionMaxAgeMs: request.retentionMaxAgeMs,
      };
      createTable(current, port, request.name, definition, () => {
        current.runner.createTable(request.name, request.fields, request.retentionMaxAgeMs);
      });
      return { kind: "done" };
    }
    case "createJsonTable": {
      const current = openStore(port);
      const definition = {
        columns: request.columns,
        payload: request.payload,
        retentionMaxAgeMs: request.retentionMaxAgeMs,
      };
      createTable(current, port, request.name, definition, () => {
        current.runner.createJsonTable(
          request.name,
          request.columns,
          request.payload,
          request.retentionMaxAgeMs,
        );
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

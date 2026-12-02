// サンプルの状態と、ストアに対する操作を定義する。
//
// 状態は signal で持ち、画面は値を読むだけにする。

import { signal } from "@preact/signals";
import { Store } from "@shiguredo/ake";
import type { JsonSchema, JsonTable, SegmentInfo } from "@shiguredo/ake";

import { forgetSegments, runQuery } from "./duckdb.ts";
import type { QueryResult } from "./duckdb.ts";
import { startLoopback } from "./webrtc.ts";
import type { Loopback } from "./webrtc.ts";

/** OPFS の直下に作る、ストアのディレクトリの名前 */
const DIRECTORY = "ake-example";

/**
 * このサンプルのタブが、ストアを開いている間だけ共有モードで持つロックの名前
 *
 * 保存したファイルを削除するタブは、このロックを排他モードで取る。排他のロックは、すべての
 * タブがストアを閉じて共有のロックを手放すまで取れない。取れた時点で、ストアを開いている
 * タブがなく、ワーカーの中のエンジンも止まっていることが分かる。
 */
const OPEN_LOCK = "ake-example:open";

/** 統計情報を入れるテーブルの名前 */
const TABLE = "rtc_stats";

/** SQL の中でテーブルを参照する名前 */
export const VIEW = "stats";

/** getStats() を呼び出す間隔 (ミリ秒) */
const COLLECT_INTERVAL_MS = 1000;

/**
 * セグメントを自動で確定する間隔 (ミリ秒)
 *
 * ストアは、コミットしなくても、この間隔でセグメントを確定済みのファイルとして公開する。
 * 既定値は 5 分である。サンプルでは、ファイルができる様子がすぐ見えるように短くしている。
 */
export const SEGMENT_INTERVAL_MS = 5000;

/**
 * コンパクションを自動で始める、まとめられるセグメントの数
 *
 * 小さなセグメントがこの数だけたまると、ストアが自動で 1 つのセグメントへ書き直す。
 * 既定では自動で始めない。サンプルでは、ファイルがまとまる様子が見えるように有効にしている。
 */
export const COMPACTION_MIN_SEGMENTS = 6;

/** 確定済みのセグメントの一覧を読み直す間隔 (ミリ秒) */
const REFRESH_INTERVAL_MS = 1000;

/** 画面に残す、行を捨てた理由の件数 */
const DROPPED_REASONS_LIMIT = 5;

/** ほかのタブがストアを閉じるのを待つ時間 (ミリ秒) */
const CLEAR_LOCK_TIMEOUT_MS = 10_000;

/**
 * 統計情報を取り込むテーブルの定義
 *
 * getStats() が返す統計情報は、種類ごとに項目が違う。全体を VARIANT のカラムに入れ、
 * どの種類にも共通する項目だけを型付きのカラムにも写す。
 * `timestamp` は、小数つきのミリ秒である。
 */
const SCHEMA: JsonSchema = {
  columns: {
    stats_time: { key: "timestamp", type: "timestampUnixMilliseconds" },
    connection: { key: "connection", type: "string" },
    type: { key: "type", type: "string" },
    id: { key: "id", type: "string" },
  },
  payload: "payload",
};

/** あらかじめ用意した SQL */
export const PRESETS: readonly { readonly label: string; readonly sql: string }[] = [
  {
    label: "種類ごとの行数",
    sql: `SELECT type, count(*) AS rows, CAST(min(stats_time) AS VARCHAR) AS first_time, CAST(max(stats_time) AS VARCHAR) AS last_time
FROM ${VIEW}
GROUP BY type
ORDER BY rows DESC`,
  },
  {
    label: "Data Channel の送信量",
    sql: `-- 型付きのカラムで絞り込み、VARIANT のカラムから値を取り出す
SELECT CAST(stats_time AS VARCHAR) AS stats_time,
       CAST(payload.bytesSent AS BIGINT) AS bytes_sent,
       CAST(payload.messagesSent AS BIGINT) AS messages_sent
FROM ${VIEW}
WHERE type = 'data-channel' AND connection = 'caller'
ORDER BY stats_time DESC
LIMIT 10`,
  },
  {
    label: "送信した映像",
    sql: `SELECT CAST(stats_time AS VARCHAR) AS stats_time,
       CAST(payload.framesEncoded AS BIGINT) AS frames_encoded,
       CAST(payload.bytesSent AS BIGINT) AS bytes_sent,
       CAST(payload.framesPerSecond AS DOUBLE) AS frames_per_second
FROM ${VIEW}
WHERE type = 'outbound-rtp'
ORDER BY stats_time DESC
LIMIT 10`,
  },
];

/** ストアの状態。"opening" は開いている途中、"failed" は開けなかったことを表す */
export const storeStatus = signal<"opening" | "ready" | "failed">("opening");

/** 直近の失敗の内容。失敗していなければ空文字列 */
export const errorMessage = signal("");

/** 統計情報を収集しているかどうか */
export const collecting = signal(false);

/** 操作を実行している途中かどうか。途中の間はボタンを押せなくする */
export const busy = signal(false);

/** 追加した行数の合計 */
export const appendedRows = signal(0);

/** 保存できずに捨てた行数の合計 */
export const droppedRows = signal(0);

/** 行を捨てた理由。新しいものが先頭に並ぶ */
export const droppedReasons = signal<readonly string[]>([]);

/** 確定済みのセグメントの一覧 */
export const segments = signal<readonly SegmentInfo[]>([]);

/** 入力中の SQL */
export const queryText = signal(PRESETS[0]?.sql ?? "");

/**
 * 結果を表示している SQL
 *
 * ファイルが確定されるたびに、この SQL を自動で実行し直す。入力中の SQL は、
 * 「今すぐ実行する」を押すまでここへ反映しない。
 */
export const activeQuery = signal(PRESETS[0]?.sql ?? "");

/** 直近のクエリの結果。確定済みのセグメントがまだなければ undefined */
export const queryResult = signal<QueryResult | undefined>();

/** 開いているストア。開いていない間は undefined */
let store: Store | undefined;

/** 統計情報を入れるテーブル。ストアを開いた後に取得する */
let table: JsonTable | undefined;

/** 統計情報の取得元の接続。収集していない間は undefined */
let loopback: Loopback | undefined;

/** getStats() を呼び出すタイマー。収集していない間は undefined */
let collectTimer: ReturnType<typeof setInterval> | undefined;

/** 確定済みのセグメントの一覧を読み直すタイマー。最初にストアを開いたときに始める */
let refreshTimer: ReturnType<typeof setInterval> | undefined;

/** 自動で実行している途中のクエリ。実行していない間は undefined */
let autoQuery: Promise<void> | undefined;

/** ストアを開いている印として持っている共有のロックを手放す関数 */
const openLocks = new Set<() => void>();

/**
 * ストアの開閉を直列に実行するための、最後に始めた操作の完了を待つ Promise
 *
 * タブを開いている途中にほかのタブから削除の依頼が届くなど、開く操作と閉じる操作が
 * 重なると、ロックとストアの状態が食い違う。開閉は必ずこの Promise につないで 1 つずつ行う。
 */
let storeOperation: Promise<void> = Promise.resolve();

/** 保存したファイルの削除を、このサンプルを開いているほかのタブへ知らせるチャンネル */
const clearChannel = new BroadcastChannel("ake-example:clear");

/** 例外を Error にする */
function errorOf(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/** 例外をメッセージの文字列にする */
function messageOf(error: unknown): string {
  return errorOf(error).message;
}

/** 操作を実行し、失敗した場合はその内容を画面の状態へ反映する */
async function run(operation: () => Promise<void>): Promise<void> {
  busy.value = true;
  errorMessage.value = "";
  try {
    await operation();
  } catch (error) {
    errorMessage.value = messageOf(error);
  } finally {
    busy.value = false;
  }
}

/** 確定済みのセグメントの一覧を読み直す。一覧が変わった場合は true を返す */
async function refreshSegments(): Promise<boolean> {
  if (store === undefined) {
    return false;
  }
  const snapshot = await store.snapshot();
  try {
    const previous = segments.value;
    const next = snapshot.segments.filter((segment) => segment.table === TABLE);
    segments.value = next;
    return (
      next.length !== previous.length ||
      next.some((segment, index) => segment.path !== previous[index]?.path)
    );
  } finally {
    await snapshot.close();
  }
}

/** 確定済みのセグメントに対して SQL を実行し、結果を画面の状態へ反映する */
async function queryCommitted(sql: string): Promise<void> {
  if (store === undefined) {
    return;
  }
  const snapshot = await store.snapshot();
  try {
    queryResult.value = await runQuery(snapshot, TABLE, VIEW, sql);
    activeQuery.value = sql;
  } finally {
    await snapshot.close();
  }
}

/** 結果を表示している SQL を実行し直す。失敗した場合は、その内容を画面の状態へ反映する */
async function rerunActiveQuery(): Promise<void> {
  try {
    await queryCommitted(activeQuery.value);
  } catch (error) {
    errorMessage.value = messageOf(error);
  } finally {
    autoQuery = undefined;
  }
}

/** 実行している途中の自動のクエリがあれば、その終了を待つ */
async function waitForAutoQuery(): Promise<void> {
  if (autoQuery !== undefined) {
    await autoQuery;
  }
}

/**
 * 確定済みのセグメントの一覧を読み直し、新しいファイルが確定されていればクエリを実行し直す
 *
 * 一覧の読み直しに失敗しても、次の周期で読み直すため何もしない。
 * ボタンによる操作の途中は、その操作が結果を更新するため、クエリを実行しない。
 */
async function refreshQuietly(): Promise<void> {
  try {
    const changed = await refreshSegments();
    if (changed && !busy.value) {
      autoQuery ??= rerunActiveQuery();
    }
  } catch {
    // 次の周期で読み直す
  }
}

/**
 * すべての接続から統計情報を取得し、1 つの統計情報を 1 行として追加する
 *
 * 失敗した場合は、その内容を画面の状態へ反映する。
 */
async function collect(): Promise<void> {
  if (loopback === undefined || table === undefined) {
    return;
  }
  try {
    for (const [connection, peer] of loopback.peers) {
      const report = await peer.getStats();
      // RTCStatsReport の値は型が付いていないため、unknown として受け取って確かめる
      const entries: readonly unknown[] = [...report.values()];
      for (const entry of entries) {
        if (typeof entry === "object" && entry !== null) {
          // 統計情報をそのまま JSON にする。どちらの接続のものかだけを足す
          table.appendJson(JSON.stringify({ connection, ...entry }));
          appendedRows.value += 1;
        }
      }
    }
  } catch (error) {
    errorMessage.value = messageOf(error);
  }
}

/**
 * ストアの開閉を直列に実行する
 *
 * 前の操作が失敗しても、後から依頼された操作は実行する。
 */
function serializeStoreOperation(operation: () => Promise<void>): Promise<void> {
  const previous = storeOperation;
  const next = (async (): Promise<void> => {
    try {
      await previous;
    } catch {
      // 前の操作の失敗は、その操作の呼び出し側が処理する
    }
    await operation();
  })();
  storeOperation = next;
  return next;
}

/**
 * ストアを開いている印として、共有のロックを取り、手放す関数を返す
 *
 * ほかのタブが保存したファイルを削除している間は、削除が終わるまで待つ。
 * ロックを取れなかった場合は reject する。
 */
function holdOpenLock(): Promise<() => void> {
  const {
    promise: held,
    resolve: resolveHeld,
    reject: rejectHeld,
  } = Promise.withResolvers<() => void>();
  const request = async (): Promise<void> => {
    try {
      // コールバックが返した Promise が解決するまで、ロックは保持され続ける
      await navigator.locks.request(OPEN_LOCK, { mode: "shared" }, async () => {
        const { promise: released, resolve: release } = Promise.withResolvers<void>();
        let dropped = false;
        resolveHeld(() => {
          // 手放す関数が 2 回呼ばれても、ロックの解放は 1 回だけにする
          if (!dropped) {
            dropped = true;
            release();
          }
        });
        await released;
      });
    } catch (error) {
      rejectHeld(errorOf(error));
    }
  };
  // ロックを手放すまで完了しないため、完了は待たない
  void request();
  return held;
}

/** 持っている共有のロックをすべて手放す */
function dropOpenLocks(): void {
  for (const release of openLocks) {
    release();
  }
  openLocks.clear();
}

/** ストアを開く */
export function openStore(): Promise<void> {
  return serializeStoreOperation(openStoreNow);
}

/** ストアを開く。ほかの開閉と重ならないように、呼び出し側で直列化する */
async function openStoreNow(): Promise<void> {
  // すでに開いている場合は、二重に開かない
  if (store !== undefined) {
    return;
  }
  storeStatus.value = "opening";
  try {
    const release = await holdOpenLock();
    openLocks.add(release);
    const opened = await Store.open({
      directory: DIRECTORY,
      segmentIntervalMs: SEGMENT_INTERVAL_MS,
      compactionMinSegments: COMPACTION_MIN_SEGMENTS,
    });
    opened.onDropped = (dropped): void => {
      droppedRows.value += dropped.rows;
      droppedReasons.value = [dropped.reason, ...droppedReasons.value].slice(
        0,
        DROPPED_REASONS_LIMIT,
      );
    };
    store = opened;
    table = opened.jsonTable(TABLE, SCHEMA);
    storeStatus.value = "ready";
    // セグメントは自動で確定されるため、一覧を定期的に読み直す
    refreshTimer ??= setInterval(() => {
      // 失敗は refreshQuietly の中で処理しているため、完了は待たない
      void refreshQuietly();
    }, REFRESH_INTERVAL_MS);
    await refreshQuietly();
  } catch (error) {
    // 開けなかったタブが、ほかのタブによる削除を妨げないようにする
    dropOpenLocks();
    storeStatus.value = "failed";
    errorMessage.value = messageOf(error);
  }
}

/**
 * ストアを閉じ、画面の状態を空に戻す
 *
 * 確定していない行は失われる。ほかの開閉と重ならないように、呼び出し側で直列化する。
 */
async function closeStoreNow(): Promise<void> {
  stopCollecting();
  try {
    await store?.close();
  } finally {
    store = undefined;
    table = undefined;
    storeStatus.value = "opening";
    try {
      // 読んでいる途中のファイルが削除されないように、クエリの終了を待ってから手放す
      await waitForAutoQuery();
      await forgetSegments();
    } finally {
      segments.value = [];
      appendedRows.value = 0;
      droppedRows.value = 0;
      droppedReasons.value = [];
      queryResult.value = undefined;
      // 失敗しても手放す。持ったままにすると、削除するタブが待ち続ける
      dropOpenLocks();
    }
  }
}

/** OPFS にあるストアのディレクトリを、まるごと削除する */
async function removeDirectory(): Promise<void> {
  const root = await navigator.storage.getDirectory();
  try {
    await root.removeEntry(DIRECTORY, { recursive: true });
  } catch (error) {
    // まだ何も保存していない場合は、削除するディレクトリがない
    if (!(error instanceof DOMException && error.name === "NotFoundError")) {
      throw error;
    }
  }
}

/**
 * ほかのタブがストアを閉じるのを待って、ディレクトリを削除する
 *
 * 待ち時間を超えた場合は削除せずに失敗させる。閉じないタブがあるまま削除すると、
 * そのタブは削除されたディレクトリへ書き込み続けて失敗する。
 */
async function removeDirectoryAfterTabsClose(): Promise<void> {
  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort();
  }, CLEAR_LOCK_TIMEOUT_MS);
  try {
    await navigator.locks.request(
      OPEN_LOCK,
      { mode: "exclusive", signal: controller.signal },
      async () => {
        // ロックを取れた時点で、ほかのタブを待つ時間は終わる
        clearTimeout(timer);
        await removeDirectory();
      },
    );
  } catch (error) {
    if (controller.signal.aborted) {
      throw new Error(
        `timed out waiting for other tabs to close the store: timeoutMs=${CLEAR_LOCK_TIMEOUT_MS}`,
        { cause: error },
      );
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

// ほかのタブが保存したファイルを削除するときは、このタブもストアを閉じる。開いたままにすると、
// ワーカーの中のエンジンが止まらず、削除されたディレクトリへ書き込み続けて失敗する
clearChannel.addEventListener("message", () => {
  void run(() =>
    serializeStoreOperation(async () => {
      try {
        await closeStoreNow();
      } finally {
        // 共有のロックは削除が終わるまで取れないため、開き直すのは削除の後になる
        await openStoreNow();
      }
    }),
  );
});

/** 統計情報の収集を始める */
export function startCollecting(): Promise<void> {
  return run(async () => {
    loopback = await startLoopback();
    collecting.value = true;
    collectTimer = setInterval(() => {
      // 失敗は collect の中で画面の状態へ反映するため、完了は待たない
      void collect();
    }, COLLECT_INTERVAL_MS);
  });
}

/** 統計情報の収集を止める */
export function stopCollecting(): void {
  clearInterval(collectTimer);
  collectTimer = undefined;
  loopback?.stop();
  loopback = undefined;
  collecting.value = false;
}

/**
 * これまでに追加した行を、今すぐ確定済みのセグメントとして公開する
 *
 * 自動の確定を待たずにファイルを作りたいときに使う。
 */
export function commit(): Promise<void> {
  return run(async () => {
    await store?.commit();
    await refreshSegments();
    await waitForAutoQuery();
    await queryCommitted(activeQuery.value);
  });
}

/**
 * 小さなセグメントを、今すぐまとめて書き直す
 *
 * 自動のコンパクションを待たずに、ファイルをまとめたいときに使う。行は失われず、
 * 内容も変わらない。
 */
export function compact(): Promise<void> {
  return run(async () => {
    await store?.compact();
    await refreshSegments();
    await waitForAutoQuery();
    await queryCommitted(activeQuery.value);
  });
}

/**
 * 入力中の SQL を、今すぐ実行する
 *
 * 追加したばかりの行も集計に含めるため、先にコミットしてから確定済みのセグメントを読む。
 * 実行できた SQL は、以後、ファイルが確定されるたびに自動で実行し直す。
 */
export function executeQuery(): Promise<void> {
  return run(async () => {
    await store?.commit();
    await refreshSegments();
    await waitForAutoQuery();
    await queryCommitted(queryText.value);
  });
}

/**
 * あらかじめ用意した SQL を選び、確定済みのセグメントに対して実行する
 *
 * 選んだだけではコミットしない。
 */
export function selectPreset(sql: string): Promise<void> {
  queryText.value = sql;
  return run(async () => {
    await waitForAutoQuery();
    await queryCommitted(sql);
  });
}

/**
 * 保存したファイルをすべて削除し、空のストアを開き直す
 *
 * @shiguredo/ake には保存したファイルを削除する機能がないため、ストアを閉じてから、OPFS の
 * ストアのディレクトリをまるごと削除する。確定していない行も失われる。
 *
 * ストアは複数のタブから開けるため、このサンプルを開いているほかのタブにも閉じてもらう。
 * すべてのタブが閉じるまで削除を待ち、待ち時間を超えた場合は削除せずに失敗する。
 */
export function clearStorage(): Promise<void> {
  return run(() => serializeStoreOperation(clearStorageNow));
}

/**
 * 保存したファイルをすべて削除し、空のストアを開き直す
 *
 * ほかの開閉と重ならないように、呼び出し側で直列化する。
 */
async function clearStorageNow(): Promise<void> {
  // ほかのタブに、ストアを閉じて削除の完了を待つよう知らせる
  clearChannel.postMessage("clear");
  // 排他の要求は、ほかのタブが開き直すために要求する共有のロックより先に並べる
  const removal = removeDirectoryAfterTabsClose();
  let removalError: Error | undefined;
  const removalFinished = (async (): Promise<void> => {
    try {
      await removal;
    } catch (error) {
      removalError = errorOf(error);
    }
  })();
  let closeError: Error | undefined;
  try {
    await closeStoreNow();
  } catch (error) {
    closeError = errorOf(error);
  }
  // 削除できなかった場合も、このタブは使える状態へ戻す
  await removalFinished;
  await openStoreNow();
  if (closeError !== undefined) {
    throw closeError;
  }
  if (removalError !== undefined) {
    throw removalError;
  }
}

/** セグメントの Parquet ファイルをダウンロードする */
export function download(segment: SegmentInfo): Promise<void> {
  return run(async () => {
    if (store === undefined) {
      return;
    }
    const snapshot = await store.snapshot();
    try {
      const file = await snapshot.getFile(segment);
      const url = URL.createObjectURL(file);
      const anchor = document.createElement("a");
      anchor.href = url;
      // パスの区切りをファイル名に使える文字へ置き換える
      anchor.download = segment.path.replaceAll("/", "_");
      anchor.click();
      URL.revokeObjectURL(url);
    } finally {
      await snapshot.close();
    }
  });
}

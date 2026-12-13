// サンプルの状態と、ストアに対する操作を定義する。
//
// 状態は signal で持ち、画面は値を読むだけにする。

import { signal } from "@preact/signals";
import type { JsonSchema, JsonTable, SegmentInfo } from "@shiguredo/ake";
import { Store } from "@shiguredo/ake";

import { runCompositePartitionDemo } from "./composite_partition.ts";
import type { CompositePartitionRow } from "./composite_partition.ts";
import { ICEBERG_SCAN, forgetFiles, runQuery } from "./duckdb.ts";
import type { QueryResult } from "./duckdb.ts";
import { NO_SHOWN_ERROR, clearedShownErrorOf, shownErrorOf } from "./error_display.ts";
import type { ErrorSource, ShownError } from "./error_display.ts";
import { runNullPartitionDemo } from "./null_partition.ts";
import type { NullPartitionRow } from "./null_partition.ts";
import { runPartitionEvolutionDemo } from "./partition_evolution.ts";
import type { PartitionEvolutionRow } from "./partition_evolution.ts";
import { runStringIdentityDemo } from "./string_identity.ts";
import type { StringIdentityRow } from "./string_identity.ts";
import { startLoopback } from "./webrtc.ts";
import type { Loopback } from "./webrtc.ts";

/** OPFS の直下に作る、ストアのディレクトリの名前。examples-tests のスペックも同じ値を使う */
const DIRECTORY = "ake-example";

/**
 * このサンプルのタブが、ストアを開いている間だけ共有モードで保持するロックの名前
 *
 * 保存したファイルを削除するタブは、このロックを排他モードで取得してから削除する。各タブは
 * ストアを閉じ終えてから共有のロックを解放するため、排他のロックを取得できた時点で、
 * ストアを開いているタブはなく、ワーカーの中のエンジンも止まっている。
 *
 * ただし、タブそのものが閉じられたり読み込み直されたりした場合は、ブラウザがそのタブの
 * ロックをすぐに解放する。エンジンは、その後でワーカーがタブの切り離しに気づいてから
 * 止まるため、削除がエンジンの停止と重なることがある。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 2.3 節 "Modes and Scheduling" と
 * 2.6 節 "Termination of Locks"。Working Draft であり、将来変更される可能性がある。
 */
const OPEN_LOCK = "ake-example:open";

/**
 * 保存したファイルを削除している間、削除するタブが排他モードで保持するロックの名前
 *
 * 各タブは、ストアを開く前にこのロックを共有モードで取得し、すぐに解放する。削除の途中に
 * 開こうとしたタブは、削除が終わるまで待つ。削除するタブは、`OPEN_LOCK` の排他のロックを
 * 待ち行列に並べずに `ifAvailable` で試す。待ち行列に並べて時間切れで中断する方法は、
 * Chromium では使えない。中断した排他の要求の後ろに並んだ共有の要求が、ほかのロックが
 * 解放されるまで付与されないためである。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 2.5 節 "Lock Requests" と 3.2.1 節
 * "The request() method"。Working Draft であり、将来変更される可能性がある。
 */
const CLEAR_LOCK = "ake-example:clearing";

/**
 * 保存したファイルの削除を、このサンプルを開いているほかのタブへ知らせるチャンネルの名前
 *
 * 根拠: HTML Standard (WHATWG Living Standard) の 9.5 節 "Broadcasting to other browsing
 * contexts"。送信したタブ自身には届かない。Living Standard であり、将来変更される可能性がある。
 */
const CLEAR_CHANNEL = "ake-example:clear";

/** 削除を知らせるメッセージ */
const CLEAR_MESSAGE = "clear";

/** 統計情報を入れるテーブルの名前 */
const TABLE = "rtc_stats";

/** SQL の中でテーブルを参照する名前 */
export const VIEW = "stats";

/** データがない間に画面へ出す iceberg_scan の例 */
const EXAMPLE_SOURCE = `iceberg_scan('opfs://${DIRECTORY}/tables/${TABLE}')`;

/** プリセットの目印を、画面表示用の iceberg_scan に置き換える */
function displaySql(sql: string): string {
  return sql.replaceAll(ICEBERG_SCAN, EXAMPLE_SOURCE);
}

/** getStats() を呼び出す間隔 (ミリ秒) */
const COLLECT_INTERVAL_MS = 1000;

/**
 * セグメントを自動で確定する間隔 (ミリ秒)
 *
 * ストアは、コミットしなくても、この間隔でセグメントを確定済みのファイルとして公開する。
 * 既定値と同じ 5 秒である。画面の説明にも使う。
 */
export const SEGMENT_INTERVAL_MS = 5000;

/**
 * コンパクションを自動で始める、まとめられるセグメントの数
 *
 * 小さなセグメントがこの数だけたまると、ストアが自動で 1 つのセグメントへ書き直す。
 * 既定値と同じ 12 である。画面の説明にも使う。
 */
export const COMPACTION_MIN_SEGMENTS = 12;

/** テーブルごとに保持する最新のスナップショット数。画面の説明にも使う */
export const SNAPSHOT_RETENTION_COUNT = 2;

/** ログを保存する期間 (分)。パーティション (1 時間) の終了から数える */
export const RETENTION_MINUTES = 60;

/** 確定済みのセグメントの一覧を読み直す間隔 (ミリ秒) */
const REFRESH_INTERVAL_MS = 1000;

/** 画面に残す、行を捨てた理由の件数 */
const DROPPED_REASONS_LIMIT = 5;

/** 画面に表示する、OPFS の項目数の上限 */
const OPFS_ENTRY_LIMIT = 500;

/**
 * ほかのタブがストアを閉じるのを待つ時間 (ミリ秒)
 *
 * このタブがストアを閉じ終えてから数える。
 */
const CLEAR_TIMEOUT_MS = 10_000;

/** ほかのタブがストアを閉じたかを確かめ直す間隔 (ミリ秒) */
const CLEAR_RETRY_INTERVAL_MS = 50;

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
FROM ${ICEBERG_SCAN}
GROUP BY type
ORDER BY rows DESC`,
  },
  {
    label: "パーティションごとの行数",
    sql: `SELECT CAST(_ake_partition_start AS VARCHAR) AS partition_start_utc,
       epoch_ms(_ake_partition_start) AS partition_start_ms, count(*) AS rows
FROM ${ICEBERG_SCAN}
GROUP BY _ake_partition_start
ORDER BY _ake_partition_start DESC`,
  },
  {
    label: "Data Channel の送信量",
    sql: `-- 型付きのカラムで絞り込み、VARIANT のカラムから値を取り出す
SELECT CAST(stats_time AS VARCHAR) AS stats_time,
       CAST(payload.bytesSent AS BIGINT) AS bytes_sent,
       CAST(payload.messagesSent AS BIGINT) AS messages_sent
FROM ${ICEBERG_SCAN}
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
FROM ${ICEBERG_SCAN}
WHERE type = 'outbound-rtp'
ORDER BY stats_time DESC
LIMIT 10`,
  },
];

/**
 * ストアの状態
 *
 * "opening" は開いている途中、"clearing" は保存したファイルの削除を待っている途中、
 * "failed" は開けなかったことを表す。
 */
export const storeStatus = signal<"opening" | "ready" | "clearing" | "failed">("opening");

/** 直近の失敗の内容。失敗していなければ空文字列 */
export const errorMessage = signal("");

/** 操作の結果のうち、失敗ではない知らせ */
export const notice = signal("");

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

/**
 * String の identity transform のデモの結果
 *
 * まだ実行していなければ undefined である。
 */
export const stringIdentityRows = signal<readonly StringIdentityRow[] | undefined>();

/** String の identity transform のデモを実行しているかどうか */
export const stringIdentityRunning = signal(false);

/**
 * NULL を含む値 transform のデモの結果
 *
 * まだ実行していなければ undefined である。
 */
export const nullPartitionRows = signal<readonly NullPartitionRow[] | undefined>();

/** NULL を含む値 transform のデモを実行しているかどうか */
export const nullPartitionRunning = signal(false);

/**
 * 複数フィールドのパーティションのデモの結果
 *
 * まだ実行していなければ undefined である。
 */
export const compositePartitionRows = signal<readonly CompositePartitionRow[] | undefined>();

/** 複数フィールドのパーティションのデモを実行しているかどうか */
export const compositePartitionRunning = signal(false);

/**
 * partition spec の変更のデモの結果
 *
 * まだ実行していなければ undefined である。
 */
export const partitionEvolutionRows = signal<readonly PartitionEvolutionRow[] | undefined>();

/** partition spec の変更のデモを実行しているかどうか */
export const partitionEvolutionRunning = signal(false);

/** OPFS のストアのディレクトリの中の 1 件 */
interface OpfsEntry {
  /** ストアのディレクトリからの相対パス */
  readonly path: string;
  /** ディレクトリかファイルか */
  readonly kind: "directory" | "file";
  /** ファイルのサイズ (バイト)。取得できなかった場合は undefined */
  readonly size: number | undefined;
}

/** OPFS のストアのディレクトリの中身。パスの順に並ぶ */
export const opfsEntries = signal<readonly OpfsEntry[]>([]);

/** OPFS の一覧を上限で打ち切ったかどうか */
export const opfsTruncated = signal(false);

/** 入力中の SQL */
export const queryText = signal(displaySql(PRESETS[0]?.sql ?? ""));

/**
 * 結果を表示している SQL
 *
 * ファイルが確定されるたびに、この SQL を自動で実行し直す。入力中の SQL は、
 * 「今すぐ実行する」を押すまでここへ反映しない。
 */
export const activeQuery = signal(displaySql(PRESETS[0]?.sql ?? ""));

/** 画面に出している SQL。ユーザーが編集していなければ、実行結果に合わせて更新する */
let displayedSql = activeQuery.value;

/** 直近のクエリの結果。確定済みのセグメントがまだなければ undefined */
export const queryResult = signal<QueryResult | undefined>();

/** 開いているストア。開いていない間は undefined */
let store: Store | undefined;

/** 統計情報を入れるテーブル。ストアを開いている間だけ値を持つ */
let table: JsonTable | undefined;

/** 統計情報の取得元の接続。収集していない間は undefined */
let loopback: Loopback | undefined;

/** getStats() を呼び出すタイマー。収集していない間は undefined */
let collectTimer: ReturnType<typeof setInterval> | undefined;

/** 確定済みのセグメントの一覧を読み直すタイマー。最初にストアを開いたときに始める */
let refreshTimer: ReturnType<typeof setInterval> | undefined;

/** 自動で実行している途中のクエリ。実行していない間は undefined */
let autoQuery: Promise<void> | undefined;
/** 実行中の定期更新。実行していない間は undefined */
let refreshOperation: Promise<void> | undefined;

/** 実行している途中の操作の数。0 になるまでボタンを押せなくする */
let runningOperations = 0;

/** ストアを開いている印として取得した共有のロックを解放する関数。取得していない間は undefined */
let releaseOpenLock: (() => void) | undefined;

/**
 * ストアを使う操作を直列に実行するための、最後に始めた操作の完了を待つ Promise
 *
 * ほかのタブから削除の依頼が届いたときに、コミットやクエリの途中でストアを閉じると、
 * その操作が失敗する。ストアの開閉と、ストアを使うボタンの操作は、必ずこの Promise に
 * つないで 1 つずつ行う。
 */
let storeOperation: Promise<void> = Promise.resolve();

/** 保存したファイルの削除を、このサンプルを開いているほかのタブへ知らせるチャンネル */
const clearChannel = new BroadcastChannel(CLEAR_CHANNEL);

/** 例外を Error にする */
function errorOf(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/** 例外をメッセージの文字列にする */
function messageOf(error: unknown): string {
  return errorOf(error).message;
}

/** 画面に出している失敗と、その発生源 */
let shownError: ShownError = NO_SHOWN_ERROR;

/** 失敗を画面の状態へ反映し、その発生源を記録する */
function showError(source: ErrorSource, error: unknown): void {
  shownError = shownErrorOf(source, messageOf(error));
  errorMessage.value = shownError.message;
}

/**
 * 指定した発生源の失敗を表示していれば消す
 *
 * 別の発生源の失敗は消さない。利用者の操作の失敗を、自動のクエリや統計情報の収集の
 * 成功で消さないためである。
 */
function clearShownError(source: ErrorSource): void {
  shownError = clearedShownErrorOf(shownError, source);
  errorMessage.value = shownError.message;
}

/** 発生源によらず、表示している失敗を消す */
function resetShownError(): void {
  shownError = NO_SHOWN_ERROR;
  errorMessage.value = "";
}

/** 処理の完了を待つ。失敗した場合は、その例外を Error にして返す */
async function captureError(operation: Promise<void>): Promise<Error | undefined> {
  try {
    await operation;
    return undefined;
  } catch (error) {
    return errorOf(error);
  }
}

/** 操作を実行し、失敗した場合はその内容を画面の状態へ反映する */
async function run(operation: () => Promise<void>): Promise<void> {
  runningOperations += 1;
  busy.value = true;
  resetShownError();
  notice.value = "";
  try {
    await operation();
  } catch (error) {
    showError("operation", error);
  } finally {
    // 操作が重なった場合は、すべて終わるまでボタンを押せないままにする
    runningOperations -= 1;
    busy.value = runningOperations > 0;
  }
}

/**
 * ストアを使う操作を直列に実行する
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
      next.some((segment, index) => {
        const before = previous[index];
        // 前回の一覧にないセグメントは、新しいセグメントとして扱う
        return before === undefined || segment.id !== before.id;
      })
    );
  } finally {
    await snapshot.close();
  }
}

/** ファイルのサイズを返す。読めない場合は undefined を返す */
async function sizeOf(handle: FileSystemFileHandle): Promise<number | undefined> {
  try {
    const file = await handle.getFile();
    return file.size;
  } catch {
    // 書き込み中のファイルなど、読めないことがある
    return undefined;
  }
}

/**
 * OPFS のディレクトリの中身を、パスの順に集める
 *
 * 上限に達した場合は true を返す。
 */
async function walkOpfs(
  directory: FileSystemDirectoryHandle,
  prefix: string,
  entries: OpfsEntry[],
  limit: number,
): Promise<boolean> {
  for await (const [name, handle] of directory.entries()) {
    if (entries.length >= limit) {
      return true;
    }
    const path = prefix === "" ? name : `${prefix}/${name}`;
    if (handle.kind === "directory") {
      entries.push({ path, kind: "directory", size: undefined });
      if (await walkOpfs(handle, path, entries, limit)) {
        return true;
      }
    } else {
      entries.push({ path, kind: "file", size: await sizeOf(handle) });
    }
  }
  return false;
}

/** OPFS のストアのディレクトリの中身を読み直す */
async function refreshOpfsEntries(): Promise<void> {
  const entries: OpfsEntry[] = [];
  let truncated = false;
  try {
    const origin = await navigator.storage.getDirectory();
    const root = await origin.getDirectoryHandle(DIRECTORY);
    truncated = await walkOpfs(root, "", entries, OPFS_ENTRY_LIMIT);
  } catch {
    // ストアのディレクトリがない場合は、空の一覧にする
  }
  entries.sort((left, right) => left.path.localeCompare(right.path));
  opfsEntries.value = entries;
  opfsTruncated.value = truncated;
}

/** 確定済みのセグメントに対して SQL を実行し、結果を画面の状態へ反映する */
async function queryCommitted(sql: string): Promise<void> {
  if (store === undefined) {
    return;
  }
  const snapshot = await store.snapshot();
  try {
    const result = await runQuery(snapshot, TABLE, VIEW, sql);
    queryResult.value = result;
    if (result !== undefined) {
      activeQuery.value = result.sql;
      // ユーザーが編集していなければ、画面の SQL も実行した内容に合わせる
      if (queryText.value === displayedSql) {
        queryText.value = result.sql;
      }
      displayedSql = result.sql;
    }
  } finally {
    await snapshot.close();
  }
}

/** 結果を表示している SQL を実行し直す。失敗した場合は、その内容を画面の状態へ反映する */
async function rerunActiveQuery(): Promise<void> {
  try {
    await queryCommitted(activeQuery.value);
    // 削除の途中などで一度失敗しても、次のクエリが成功したら失敗の表示を消す。
    // 利用者の操作が設定した失敗は、自動のクエリの成功で消さない
    clearShownError("autoQuery");
  } catch (error) {
    showError("autoQuery", error);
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
 * 定期更新を 1 回始める。すでに実行中なら何もしない
 *
 * ボタンの操作の途中は始めない。定期更新は確定済みの一覧を読むためにスナップショットを
 * 開く。そのスナップショットが開いている間に commit や compact がカタログの書き込み
 * ロックを取ろうとすると、同じタブが保持している読み取りロックを待たずに
 * SnapshotOpenError で拒否されるためである。操作の途中に始まらないようにし、操作の側は
 * 始めに waitForRefresh() で実行中の定期更新を待つ。
 */
function startRefresh(): void {
  if (refreshOperation !== undefined || busy.value) {
    return;
  }
  refreshOperation = (async (): Promise<void> => {
    try {
      await refreshQuietly();
    } finally {
      refreshOperation = undefined;
    }
  })();
}

/** 実行している途中の定期更新があれば、その終了を待つ */
async function waitForRefresh(): Promise<void> {
  if (refreshOperation !== undefined) {
    await refreshOperation;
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
    await refreshOpfsEntries();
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
  const target = table;
  if (loopback === undefined || target === undefined) {
    return;
  }
  try {
    for (const [connection, peer] of loopback.peers) {
      const report = await peer.getStats();
      // 取得を待つ間にストアが閉じられた場合は、閉じたストアのテーブルへ追加しない
      if (table !== target) {
        return;
      }
      // RTCStatsReport の値は型が付いていないため、unknown として受け取って確かめる
      const entries: readonly unknown[] = [...report.values()];
      for (const entry of entries) {
        if (typeof entry === "object" && entry !== null) {
          // 統計情報をそのまま JSON にする。どちらの接続のものかだけを足す
          target.appendJson(JSON.stringify({ connection, ...entry }));
          appendedRows.value += 1;
        }
      }
    }
    // 前の周期の失敗は、この周期で取得できた時点で解消している
    clearShownError("collect");
  } catch (error) {
    // 取得できなかったことを自動のクエリの失敗と取り違えないよう、発生源を記録する
    showError("collect", error);
  }
}

/**
 * ストアを開いている印として、共有のロックを取得し、それを解放する関数を返す
 *
 * 取得できなかった場合はリジェクトする。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 3.2.1 節 "The request() method"。
 * コールバックが返した Promise が解決するまで、ロックは解放されない。
 * Working Draft であり、将来変更される可能性がある。
 */
function holdOpenLock(): Promise<() => void> {
  const {
    promise: acquired,
    resolve: resolveAcquired,
    reject: rejectAcquired,
  } = Promise.withResolvers<() => void>();
  const request = async (): Promise<void> => {
    try {
      await navigator.locks.request(OPEN_LOCK, { mode: "shared" }, async () => {
        const { promise: released, resolve: release } = Promise.withResolvers<void>();
        resolveAcquired(release);
        await released;
      });
    } catch (error) {
      rejectAcquired(errorOf(error));
    }
  };
  // ロックを解放するまで完了しないため、完了は待たない。失敗は request の中で処理している
  void request();
  return acquired;
}

/**
 * ほかのタブが保存したファイルを削除している途中であれば、削除が終わるまで待つ
 *
 * 削除するタブは、削除の間 `CLEAR_LOCK` を排他モードで保持する。共有モードで取得できた
 * 時点で削除は終わっているため、取得したロックはすぐに解放する。
 */
async function waitForClearToFinish(): Promise<void> {
  await navigator.locks.request(CLEAR_LOCK, { mode: "shared" }, () => {
    // 取得できたことだけが必要であり、保持し続けない
  });
}

/** 共有のロックを取得していれば解放する */
function releaseHeldOpenLock(): void {
  releaseOpenLock?.();
  releaseOpenLock = undefined;
}

/**
 * String の identity transform のデモを実行する
 *
 * このデモは本体のデータと混ぜないよう、別の、保持期間を設定しないストアを使う。値
 * transform だけのパーティションは時間では期限切れにならない。結果は値ごとのパスと行数で
 * ある。
 */
export async function runStringIdentityDemoOnce(): Promise<void> {
  if (stringIdentityRunning.value) {
    return;
  }
  stringIdentityRunning.value = true;
  resetShownError();
  notice.value = "";
  try {
    stringIdentityRows.value = await runStringIdentityDemo();
  } catch (error) {
    showError("operation", error);
  } finally {
    stringIdentityRunning.value = false;
  }
}

/**
 * 複数フィールドのパーティションのデモを実行する
 *
 * 時間 transform と値 transform の複合は保持期間と併用できるが、このデモは本体のデータと
 * 混ぜないよう、別の、保持期間を設定しないストアを使う。結果は複合キーごとのパスと行数で
 * ある。
 */
export async function runCompositePartitionDemoOnce(): Promise<void> {
  if (compositePartitionRunning.value) {
    return;
  }
  compositePartitionRunning.value = true;
  resetShownError();
  notice.value = "";
  try {
    compositePartitionRows.value = await runCompositePartitionDemo();
  } catch (error) {
    showError("operation", error);
  } finally {
    compositePartitionRunning.value = false;
  }
}

/**
 * partition spec の変更のデモを実行する
 *
 * 古い spec のデータファイルと新しい spec のデータファイルが、1 つのテーブルに残ることを
 * 見せる。時間 transform と値 transform の複合は保持期間と併用できるが、このデモは本体の
 * データと混ぜないよう、別の、保持期間を設定しないストアを使う。
 */
export async function runPartitionEvolutionDemoOnce(): Promise<void> {
  if (partitionEvolutionRunning.value) {
    return;
  }
  partitionEvolutionRunning.value = true;
  resetShownError();
  notice.value = "";
  try {
    partitionEvolutionRows.value = await runPartitionEvolutionDemo();
  } catch (error) {
    showError("operation", error);
  } finally {
    partitionEvolutionRunning.value = false;
  }
}

/**
 * NULL を含む値 transform のデモを実行する
 *
 * このデモは本体のデータと混ぜないよう、別の、保持期間を設定しないストアを使う。値
 * transform だけのパーティションは時間では期限切れにならない。結果は transform の結果ごとの
 * パスと行数であり、NULL の行だけのパーティションには `p/null` が付く。
 */
export async function runNullPartitionDemoOnce(): Promise<void> {
  if (nullPartitionRunning.value) {
    return;
  }
  nullPartitionRunning.value = true;
  resetShownError();
  notice.value = "";
  try {
    nullPartitionRows.value = await runNullPartitionDemo();
  } catch (error) {
    showError("operation", error);
  } finally {
    nullPartitionRunning.value = false;
  }
}

/** ストアを開く */
export function openStore(): Promise<void> {
  return serializeStoreOperation(async () => {
    resetShownError();
    // 開けなかった理由は openStoreNow が画面の状態へ反映する
    await openStoreNow();
  });
}

/**
 * ストアを開く
 *
 * 失敗した場合は、その内容を画面の状態へ反映する。
 * `serializeStoreOperation` の中から呼び出すこと。
 */
async function openStoreNow(): Promise<void> {
  if (store !== undefined) {
    return;
  }
  let opened: Store | undefined;
  try {
    await waitForClearToFinish();
    releaseOpenLock = await holdOpenLock();
    storeStatus.value = "opening";
    opened = await Store.open({
      directory: DIRECTORY,
      snapshotRetentionCount: SNAPSHOT_RETENTION_COUNT,
      retention: { maxAgeMs: RETENTION_MINUTES * 60_000 },
    });
    opened.onDropped = (dropped): void => {
      droppedRows.value += dropped.rows;
      droppedReasons.value = [dropped.reason, ...droppedReasons.value].slice(
        0,
        DROPPED_REASONS_LIMIT,
      );
    };
    // テーブルを取得できてから、開いたストアとして扱う
    const openedTable = await opened.jsonTable(TABLE, SCHEMA);
    store = opened;
    table = openedTable;
    storeStatus.value = "ready";
  } catch (error) {
    storeStatus.value = "failed";
    showError("operation", error);
    if (opened !== undefined) {
      try {
        // ロックを解放する前に閉じる。開いたまま解放すると、エンジンが動いている間に
        // ほかのタブが削除を始める
        await opened.close();
      } catch {
        // 開けなかった理由のほうを画面に残す
      }
    }
    // 開けなかったタブが、ほかのタブによる削除を妨げないようにする
    releaseHeldOpenLock();
    return;
  }
  // セグメントは自動で確定されるため、一覧を定期的に読み直す
  refreshTimer ??= setInterval(startRefresh, REFRESH_INTERVAL_MS);
  await refreshQuietly();
}

/**
 * ストアを閉じ、画面の状態を空に戻す
 *
 * 保存したファイルを削除するときに使う。確定していない行は失われる。
 * `serializeStoreOperation` の中から呼び出すこと。
 */
async function closeStoreNow(): Promise<void> {
  stopCollecting();
  if (refreshTimer !== undefined) {
    clearInterval(refreshTimer);
    refreshTimer = undefined;
  }
  await waitForRefresh();
  storeStatus.value = "clearing";
  const closing = store;
  // 以後、一覧の読み直しと自動のクエリが、閉じるストアを使わないようにする
  store = undefined;
  table = undefined;
  try {
    // 自動のクエリが確定済みのファイルを読み終えるのを待ってから閉じる
    await waitForAutoQuery();
    await closing?.close();
    // 削除するファイルを、DuckDB-Wasm に登録したままにしない
    await forgetFiles();
  } finally {
    segments.value = [];
    appendedRows.value = 0;
    droppedRows.value = 0;
    droppedReasons.value = [];
    queryResult.value = undefined;
    // 閉じるのに失敗しても解放する。解放しないと、削除するタブは待ち時間を超えて失敗する
    releaseHeldOpenLock();
  }
}

/**
 * ストアの OPFS のディレクトリと、IndexedDB のカタログを削除する
 *
 * ストアの排他は Store.destroy が取得する。開いているストアがある間は削除しない。
 */
async function removeDirectory(): Promise<void> {
  await Store.destroy(DIRECTORY);
}

/** 指定した時間だけ待つ */
function sleep(milliseconds: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, milliseconds);
  return promise;
}

/**
 * ストアを開いているすべてのタブが閉じるのを待って、ディレクトリを削除する
 *
 * `OPEN_LOCK` の排他のロックを、待ち行列に並べずに一定の間隔で試す。待ち時間を超えた場合は
 * 削除せずに失敗する。ストアを閉じないタブがあるまま削除すると、そのタブのエンジンが、
 * 削除されたディレクトリへ書き込み続けて失敗するためである。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 3.2.1 節 "The request() method"。`ifAvailable`
 * を指定した要求は、すぐに付与できない場合に待たずに null で完了する。Working Draft であり、
 * 将来変更される可能性がある。
 */
async function removeDirectoryWhenStoresClosed(): Promise<void> {
  const deadline = Date.now() + CLEAR_TIMEOUT_MS;
  for (;;) {
    const removed = await navigator.locks.request(
      OPEN_LOCK,
      { mode: "exclusive", ifAvailable: true },
      async (lock) => {
        if (lock === null) {
          return false;
        }
        await removeDirectory();
        return true;
      },
    );
    if (removed) {
      return;
    }
    if (Date.now() >= deadline) {
      throw new Error(
        `timed out waiting for other tabs to close the store: timeoutMs=${CLEAR_TIMEOUT_MS}`,
      );
    }
    await sleep(CLEAR_RETRY_INTERVAL_MS);
  }
}

/**
 * ストアを閉じ、ほかのタブによる削除が終わってから開き直す
 *
 * `serializeStoreOperation` の中から呼び出すこと。
 */
async function reopenAfterClear(): Promise<void> {
  try {
    await closeStoreNow();
  } finally {
    // 開く前に、削除しているタブが CLEAR_LOCK を解放するのを待つ
    await openStoreNow();
  }
}

// ほかのタブが保存したファイルを削除するときは、このタブもストアを閉じる。開いたままにすると、
// ワーカーの中のエンジンが止まらず、削除されたディレクトリへ書き込み続けて失敗する
clearChannel.addEventListener("message", (event) => {
  if (event.data !== CLEAR_MESSAGE) {
    return;
  }
  void run(() => serializeStoreOperation(reopenAfterClear));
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
  return run(() =>
    serializeStoreOperation(async () => {
      // 定期更新と自動のクエリが開いているスナップショットを閉じてから、
      // カタログの書き込みロックを取る
      await waitForRefresh();
      await waitForAutoQuery();
      await store?.commit();
      await refreshSegments();
      await refreshOpfsEntries();
      await waitForAutoQuery();
      await queryCommitted(activeQuery.value);
    }),
  );
}

/**
 * 小さなセグメントを、今すぐまとめて書き直す
 *
 * 自動のコンパクションを待たずに、ファイルをまとめたいときに使う。コンパクション自体では
 * 行は失われず、
 * 内容も変わらない。
 */
export function compact(): Promise<void> {
  return run(() =>
    serializeStoreOperation(async () => {
      // 定期更新と自動のクエリが開いているスナップショットを閉じてから、
      // カタログの書き込みロックを取る
      await waitForRefresh();
      await waitForAutoQuery();
      // 押した時点までの行もまとめる対象に含めるため、先に公開する
      await store?.commit();
      await refreshSegments();
      await refreshOpfsEntries();
      await waitForAutoQuery();
      if (segments.value.length <= 1) {
        notice.value = "まとめる対象がありません";
        await queryCommitted(activeQuery.value);
        return;
      }
      const result = await store?.compact();
      notice.value =
        (result?.compacted ?? 0) > 0 ? "ファイルをまとめました" : "まとめる対象がありません";
      await refreshSegments();
      await refreshOpfsEntries();
      await waitForAutoQuery();
      await queryCommitted(activeQuery.value);
    }),
  );
}

/**
 * 入力中の SQL を、今すぐ実行する
 *
 * 追加したばかりの行も集計に含めるため、先にコミットしてから確定済みのセグメントを読む。
 * 実行できた SQL は、以後、ファイルが確定されるたびに自動で実行し直す。
 */
export function executeQuery(): Promise<void> {
  return run(() =>
    serializeStoreOperation(async () => {
      // 定期更新と自動のクエリが開いているスナップショットを閉じてから、
      // カタログの書き込みロックを取る
      await waitForRefresh();
      await waitForAutoQuery();
      await store?.commit();
      await refreshSegments();
      await refreshOpfsEntries();
      await waitForAutoQuery();
      await queryCommitted(queryText.value);
    }),
  );
}

/**
 * あらかじめ用意した SQL を選び、確定済みのセグメントに対して実行する
 *
 * 選んだだけではコミットしない。
 */
export function selectPreset(sql: string): Promise<void> {
  queryText.value = displaySql(sql);
  displayedSql = queryText.value;
  return run(() =>
    serializeStoreOperation(async () => {
      await waitForAutoQuery();
      await queryCommitted(sql);
    }),
  );
}

/**
 * 保存したファイルをすべて削除し、空のストアを開き直す
 *
 * 複数タブの状態を調整する必要があるため、すべてのタブがストアを閉じるのを待ってから
 * Store.destroy を呼び、OPFS のディレクトリと IndexedDB のカタログを削除する。
 * 確定していない行も失われる。
 *
 * ストアは複数のタブから開けるため、このサンプルを開いているほかのタブにもストアを閉じて
 * もらい、すべてのタブがストアを閉じてから削除する。ほかのタブは、収集を止めて開き直す。
 * 待ち時間を超えた場合は削除せずに失敗する。そのときも、ほかのタブの確定していない行は
 * 失われ、収集も止まったままになる。
 */
export function clearStorage(): Promise<void> {
  return run(() => serializeStoreOperation(clearStorageNow));
}

/** 削除を終えた後に投げる例外を組み立てる。失敗がなければ undefined */
function clearError(
  closeError: Error | undefined,
  removalError: Error | undefined,
): Error | undefined {
  if (closeError !== undefined && removalError !== undefined) {
    return new AggregateError(
      [closeError, removalError],
      `failed to close the store and to remove the directory: close=${closeError.message}, remove=${removalError.message}`,
    );
  }
  return closeError ?? removalError;
}

/** ほかのタブが、保存したファイルを削除している途中かどうか */
async function anotherTabIsClearing(): Promise<boolean> {
  const { held = [] } = await navigator.locks.query();
  return held.some((lock) => lock.name === CLEAR_LOCK && lock.mode === "exclusive");
}

/** `CLEAR_LOCK` を取得して削除を試みた結果 */
type ClearAttempt =
  | { readonly acquired: false }
  | { readonly acquired: true; readonly failure: Error | undefined };

/**
 * `CLEAR_LOCK` を排他モードで取得できれば、ほかのタブに知らせてストアを閉じ、ディレクトリを
 * 削除する。取得できなければ何もしない
 */
function tryClear(): Promise<ClearAttempt> {
  return navigator.locks.request(
    CLEAR_LOCK,
    { mode: "exclusive", ifAvailable: true },
    async (lock): Promise<ClearAttempt> => {
      if (lock === null) {
        return { acquired: false };
      }
      clearChannel.postMessage(CLEAR_MESSAGE);
      const closeError = await captureError(closeStoreNow());
      const removalError = await captureError(removeDirectoryWhenStoresClosed());
      return { acquired: true, failure: clearError(closeError, removalError) };
    },
  );
}

/**
 * ほかのタブに知らせてストアを閉じ、ディレクトリを削除してから開き直す
 *
 * ほかのタブが削除している途中であれば、その削除に任せ、このタブは閉じて開き直すだけにする。
 * 削除できなかった場合も、このタブは開き直してからリジェクトする。
 * `serializeStoreOperation` の中から呼び出すこと。
 */
async function clearStorageNow(): Promise<void> {
  for (;;) {
    const attempt = await tryClear();
    if (attempt.acquired) {
      // 削除できなかった場合も、このタブは使える状態へ戻す
      await openStoreNow();
      if (attempt.failure !== undefined) {
        throw attempt.failure;
      }
      return;
    }
    if (await anotherTabIsClearing()) {
      await reopenAfterClear();
      return;
    }
    // ストアを開こうとしているタブが、共有のロックを一時的に保持している。すぐに解放される
    await sleep(CLEAR_RETRY_INTERVAL_MS);
  }
}

/** データファイルの Parquet をダウンロードする */
export function downloadSegments(dataFiles: readonly SegmentInfo[]): Promise<void> {
  return run(() =>
    serializeStoreOperation(async () => {
      if (store === undefined) {
        return;
      }
      const snapshot = await store.snapshot();
      try {
        for (const segment of dataFiles) {
          // 画面の一覧は前のスナップショットから来ている。最新の一覧で取得し直す
          const current = snapshot.segments.find(({ id }) => id === segment.id);
          if (current === undefined) {
            throw new Error(`segment is no longer available: id=${segment.id}`);
          }
          const file = await snapshot.getFile(current);
          const url = URL.createObjectURL(file);
          const anchor = document.createElement("a");
          anchor.href = url;
          anchor.download = `${segment.id.replaceAll("/", "-")}.parquet`;
          anchor.click();
          URL.revokeObjectURL(url);
        }
      } finally {
        await snapshot.close();
      }
    }),
  );
}

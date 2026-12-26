// サンプルの SQL の実行方法と、画面に出す文言を、モードごとに切り替える。
//
// メインのページは Ake SQL で集計し、DuckDB-Wasm のページは JSON テーブルと
// DuckDB-Wasm で集計する。

import type { Store } from "@shiguredo/ake";

import { sampleMode } from "./mode.ts";
import { displayQueryResultOf } from "./query_display.ts";
import type { DisplayQueryResult } from "./query_display.ts";
import { ICEBERG_SCAN } from "./sql_placeholders.ts";
import { STATS_SCHEMA, STATS_TABLE, statsRowsOf } from "./stats.ts";
import { STATS_SQL_SCHEMA, statsSqlRowsOf } from "./stats_sql.ts";
import type { StatsSqlRow } from "./stats_sql.ts";
import type { Loopback } from "./webrtc.ts";

/** SQL の中でテーブルを参照する名前。DuckDB-Wasm のビュー名 */
const VIEW = "stats";

/** モードごとのストアのディレクトリ */
export const DIRECTORY = sampleMode() === "ake" ? "ake-example-sql" : "ake-example";

/** あらかじめ用意した SQL */
export const PRESETS: readonly { readonly label: string; readonly sql: string }[] =
  sampleMode() === "ake"
    ? [
        {
          label: "種類ごとの行数",
          sql: `SELECT type, count(*) AS rows,
       CAST(min(stats_time) AS BIGINT) AS first_time,
       CAST(max(stats_time) AS BIGINT) AS last_time
FROM ${STATS_TABLE}
GROUP BY type
ORDER BY rows DESC`,
        },
        {
          label: "種類と接続ごとの行数",
          sql: `SELECT type, connection, count(*) AS rows
FROM ${STATS_TABLE}
GROUP BY type, connection
ORDER BY rows DESC`,
        },
        {
          label: "Data Channel の送信量",
          sql: `SELECT CAST(stats_time AS BIGINT) AS stats_time,
       CAST(bytes_sent AS BIGINT) AS bytes_sent,
       CAST(messages_sent AS BIGINT) AS messages_sent
FROM ${STATS_TABLE}
WHERE type = 'data-channel' AND connection = 'caller'
ORDER BY stats_time DESC
LIMIT 10`,
        },
        {
          label: "送信した映像",
          sql: `SELECT CAST(stats_time AS BIGINT) AS stats_time,
       CAST(frames_encoded AS BIGINT) AS frames_encoded,
       CAST(bytes_sent AS BIGINT) AS bytes_sent,
       frames_per_second
FROM ${STATS_TABLE}
WHERE type = 'outbound-rtp'
ORDER BY stats_time DESC
LIMIT 10`,
        },
      ]
    : [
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

/** データがない間に画面へ出す iceberg_scan の例 */
function exampleSource(): string {
  return `iceberg_scan('opfs://${DIRECTORY}/tables/${STATS_TABLE}')`;
}

/** プリセットの目印を、画面表示用の iceberg_scan に置き換える */
export function displaySql(sql: string): string {
  if (sampleMode() === "ake") {
    return sql;
  }
  return sql.replaceAll(ICEBERG_SCAN, exampleSource());
}

/** サンプルの画面に出す文言 */
export interface SampleInfo {
  readonly title: string;
  readonly description: string;
  readonly querySectionTitle: string;
  readonly encryptionHref: string;
  readonly otherSampleHref: string;
  readonly otherSampleLabel: string;
}

/** サンプルの画面に出す文言 */
export const sampleInfo: SampleInfo =
  sampleMode() === "ake"
    ? {
        title: "Browser Data Lake Ake のサンプル",
        description:
          "WebRTC の統計情報を Browser Data Lake Ake で保存し、集計します。データはブラウザの外へ送りません。",
        querySectionTitle: "4. Ake SQL で集計する",
        encryptionHref: "./encryption/",
        otherSampleHref: "./duckdb-wasm/",
        otherSampleLabel: "DuckDB-Wasm で集計するサンプル",
      }
    : {
        title: "DuckDB-Wasm で集計するサンプル",
        description:
          "WebRTC の統計情報を Ake に保存し、DuckDB-Wasm で集計します。データはブラウザの外へ送りません。",
        querySectionTitle: "4. DuckDB-Wasm で集計する",
        encryptionHref: "../encryption/",
        otherSampleHref: "../",
        otherSampleLabel: "Browser Data Lake Ake のサンプル",
      };

/** 収集した 1 行。Ake SQL では型付きの行、DuckDB-Wasm では JSON の文字列である */
export type StatsRow = StatsSqlRow | string;

/** 統計情報を追加するテーブルの操作 */
export interface StatsTableHandle {
  /** 収集した行を追加する */
  appendRows: (rows: readonly StatsRow[]) => void;
}

/**
 * 統計情報を入れるテーブルを開く
 *
 * Ake SQL のページは、SQL で読める型付きのカラムだけを持つスカラーテーブルを使う。
 * DuckDB-Wasm のページは、JSON を VARIANT に保存する JSON テーブルを使う。
 */
export async function openStatsTable(store: Store): Promise<StatsTableHandle> {
  if (sampleMode() === "ake") {
    const table = await store.openTable(STATS_TABLE, STATS_SQL_SCHEMA);
    return {
      appendRows: (rows) => {
        for (const row of rows) {
          if (typeof row === "string") {
            throw new TypeError("unexpected JSON row in Ake SQL mode");
          }
          table.append(row);
        }
      },
    };
  }
  const table = await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
  return {
    appendRows: (rows) => {
      for (const row of rows) {
        if (typeof row !== "string") {
          throw new TypeError("unexpected scalar row in DuckDB-Wasm mode");
        }
        table.appendJson(row);
      }
    },
  };
}

/** すべての接続から統計情報を取得し、1 統計 1 行として返す */
export function collectRows(loopback: Loopback): Promise<readonly StatsRow[]> {
  return sampleMode() === "ake" ? statsSqlRowsOf(loopback) : statsRowsOf(loopback);
}

/**
 * 確定済みのセグメントに対して SQL を実行する
 *
 * データファイルがない場合は、何も実行せずに undefined を返す。
 */
export async function runSampleQuery(
  store: Store,
  sql: string,
): Promise<DisplayQueryResult | undefined> {
  if (sampleMode() === "ake") {
    const snapshot = await store.snapshot();
    let hasData = false;
    try {
      const record = snapshot.records.get(STATS_TABLE);
      hasData = record !== undefined && record.dataFiles.length > 0;
    } finally {
      await snapshot.close();
    }
    if (!hasData) {
      return undefined;
    }
    return displayQueryResultOf(await store.query(sql), sql);
  }
  const { runQuery } = await import("./duckdb.ts");
  const snapshot = await store.snapshot();
  try {
    return await runQuery(snapshot, STATS_TABLE, VIEW, sql);
  } finally {
    await snapshot.close();
  }
}

/**
 * DuckDB-Wasm のサンプルで登録したファイルを取り消す
 *
 * Ake SQL のページでは何もしない。
 */
export async function forgetFiles(): Promise<void> {
  if (sampleMode() === "duckdb-wasm") {
    const { forgetFiles: forgetDuckdbFiles } = await import("./duckdb.ts");
    await forgetDuckdbFiles();
  }
}

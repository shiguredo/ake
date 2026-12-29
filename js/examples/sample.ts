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
          label: "接続の最新状態",
          sql: `-- 種類ごとに最後の統計情報を取り出し、接続ごとに 1 行へまとめる
-- 候補ペアは複数返ることがあるため、成功したものだけを使う
WITH latest AS (
  SELECT DISTINCT ON (connection, type, id)
    connection, type, id, kind, label, state,
    current_round_trip_time, available_outgoing_bitrate,
    frames_per_second, messages_sent, messages_received, jitter,
    quality_limitation_reason, ice_state, dtls_state
  FROM ${STATS_TABLE}
  WHERE type <> 'candidate-pair' OR state = 'succeeded'
  ORDER BY connection, type, id, stats_time DESC
)
SELECT connection,
       max(CASE WHEN type = 'transport' THEN ice_state END) AS ice_state,
       max(CASE WHEN type = 'transport' THEN dtls_state END) AS dtls_state,
       max(CASE WHEN type = 'candidate-pair' THEN state END) AS candidate_pair_state,
       max(CASE WHEN type = 'candidate-pair' THEN current_round_trip_time END) AS rtt_seconds,
       max(CASE WHEN type = 'candidate-pair' THEN available_outgoing_bitrate END)
         AS available_outgoing_bitrate,
       max(CASE WHEN type = 'data-channel' THEN label END) AS channel_label,
       max(CASE WHEN type = 'data-channel' THEN state END) AS channel_state,
       max(CASE WHEN type = 'data-channel' THEN messages_sent END) AS messages_sent,
       max(CASE WHEN type = 'data-channel' THEN messages_received END) AS messages_received,
       max(CASE WHEN type = 'outbound-rtp' AND kind = 'video' THEN frames_per_second END)
         AS outbound_fps,
       max(CASE WHEN type = 'outbound-rtp' AND kind = 'video'
                THEN quality_limitation_reason END) AS quality_limitation_reason,
       max(CASE WHEN type = 'inbound-rtp' AND kind = 'video' THEN frames_per_second END)
         AS inbound_fps,
       max(CASE WHEN type = 'inbound-rtp' AND kind = 'video' THEN jitter END) AS inbound_jitter
FROM latest
GROUP BY connection
ORDER BY connection`,
        },
        {
          label: "Data Channel のスループット",
          sql: `-- 直前の観測との差分から、1 秒あたりの送信量を計算する
WITH samples AS (
  SELECT stats_time,
         bytes_sent,
         messages_sent,
         lag(stats_time) OVER (ORDER BY stats_time) AS prev_time,
         lag(bytes_sent) OVER (ORDER BY stats_time) AS prev_bytes,
         lag(messages_sent) OVER (ORDER BY stats_time) AS prev_messages
  FROM ${STATS_TABLE}
  WHERE type = 'data-channel' AND connection = 'caller'
),
rates AS (
  SELECT stats_time,
         bytes_sent,
         bytes_sent - prev_bytes AS delta_bytes,
         messages_sent - prev_messages AS delta_messages,
         CASE
           WHEN stats_time > prev_time
             THEN (bytes_sent - prev_bytes) * CAST(1000 AS DOUBLE)
                  / (stats_time - prev_time)
         END AS bytes_per_second
  FROM samples
  WHERE prev_time IS NOT NULL
)
SELECT CAST(stats_time AS BIGINT) AS stats_time,
       bytes_sent,
       delta_bytes,
       delta_messages,
       CAST(bytes_per_second AS BIGINT) AS bytes_per_second
FROM rates
ORDER BY stats_time DESC
LIMIT 10`,
        },
        {
          label: "送信と受信の突き合わせ",
          sql: `-- 送信側の outbound-rtp と受信側の inbound-rtp を kind で結合し、codec の情報も付ける
-- kind を返さないブラウザでは video とみなす
WITH latest AS (
  SELECT DISTINCT ON (connection, type, id)
    connection, type, id, kind, codec_id, mime_type,
    bytes_sent, bytes_received, packets_sent, packets_received, packets_lost,
    frames_encoded, frames_decoded, frames_per_second,
    frame_width, frame_height, total_encode_time, total_decode_time, jitter
  FROM ${STATS_TABLE}
  ORDER BY connection, type, id, stats_time DESC
)
SELECT o.kind,
       c.mime_type,
       o.bytes_sent,
       i.bytes_received,
       o.packets_sent,
       i.packets_received,
       o.frames_encoded,
       i.frames_decoded,
       o.frames_per_second AS sent_fps,
       i.frames_per_second AS received_fps,
       o.frame_width,
       o.frame_height,
       i.jitter,
       i.packets_lost,
       o.total_encode_time,
       i.total_decode_time
FROM latest AS o
JOIN latest AS i
  ON i.type = 'inbound-rtp' AND i.connection = 'callee'
 AND COALESCE(i.kind, 'video') = COALESCE(o.kind, 'video')
LEFT JOIN latest AS c
  ON c.type = 'codec' AND c.connection = o.connection AND c.id = o.codec_id
WHERE o.type = 'outbound-rtp' AND o.connection = 'caller'
ORDER BY o.kind`,
        },
        {
          label: "送信側の品質",
          sql: `-- 送信側の outbound-rtp の最新の値を、エンコードの品質を中心に表示する
WITH latest AS (
  SELECT DISTINCT ON (connection, type, id)
    connection, type, id, kind,
    frames_encoded, key_frames_encoded, frames_per_second,
    frame_width, frame_height, target_bitrate,
    total_encode_time, total_packet_send_delay,
    retransmitted_bytes_sent, retransmitted_packets_sent,
    nack_count, pli_count, fir_count,
    quality_limitation_reason
  FROM ${STATS_TABLE}
  WHERE type = 'outbound-rtp'
  ORDER BY connection, type, id, stats_time DESC
)
SELECT connection,
       kind,
       frames_encoded,
       key_frames_encoded,
       frames_per_second,
       frame_width,
       frame_height,
       target_bitrate,
       total_encode_time,
       total_packet_send_delay,
       retransmitted_bytes_sent,
       retransmitted_packets_sent,
       nack_count,
       pli_count,
       fir_count,
       quality_limitation_reason
FROM latest
ORDER BY connection, kind`,
        },
        {
          label: "種類ごとの項目の埋まり具合",
          sql: `-- count(カラム) は NULL でない行数である。種類ごとにどの項目があるかを確かめる
SELECT type,
       count(*) AS rows,
       count(bytes_sent) AS bytes_sent,
       count(bytes_received) AS bytes_received,
       count(packets_sent) AS packets_sent,
       count(packets_lost) AS packets_lost,
       count(frames_encoded) AS frames_encoded,
       count(frames_decoded) AS frames_decoded,
       count(jitter) AS jitter,
       count(round_trip_time) AS rtt,
       count(quality_limitation_reason) AS quality_limit,
       count(candidate_type) AS candidate_type,
       count(mime_type) AS mime_type,
       count(codec_id) AS codec_id,
       count(state) AS state
FROM ${STATS_TABLE}
GROUP BY type
ORDER BY rows DESC, type`,
        },
        {
          label: "1 秒ごとのスループット",
          sql: `-- 収集した時刻を 1 秒ごとのバケットにまとめ、その秒に観測した件数を数える
SELECT CAST(time_bucket(INTERVAL '1 second', recorded_at) AS VARCHAR) AS bucket,
       connection,
       count(*) AS rows,
       count(DISTINCT type) AS types,
       sum(packets_sent) AS packets_sent,
       max(bytes_sent) AS max_bytes_sent
FROM ${STATS_TABLE}
GROUP BY time_bucket(INTERVAL '1 second', recorded_at), connection
ORDER BY bucket DESC, connection
LIMIT 10`,
        },
        {
          label: "送信と受信の一覧",
          sql: `-- 送信側と受信側の最新の統計情報を、UNION ALL で縦に並べる
WITH latest AS (
  SELECT DISTINCT ON (connection, type, id)
    connection, type, id, kind,
    bytes_sent, bytes_received, frames_encoded, frames_decoded,
    packets_sent, packets_received
  FROM ${STATS_TABLE}
  ORDER BY connection, type, id, stats_time DESC
)
SELECT connection,
       type,
       kind,
       bytes_sent AS bytes,
       frames_encoded AS frames,
       packets_sent AS packets
FROM latest
WHERE type = 'outbound-rtp'
UNION ALL
SELECT connection,
       type,
       kind,
       bytes_received,
       frames_decoded,
       packets_received
FROM latest
WHERE type = 'inbound-rtp'
ORDER BY connection, type`,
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

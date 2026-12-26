// WebRTC の統計情報を Ake の JSON テーブルへ入れるための共通部分。
//
// DuckDB-Wasm のサンプルと暗号化のサンプルは、同じ形のテーブルへ同じように統計情報を追記する。

import type { JsonSchema } from "@shiguredo/ake";

import type { Loopback } from "./webrtc.ts";

/** 統計情報を入れるテーブルの名前 */
export const STATS_TABLE = "rtc_stats";

/**
 * 統計情報を取り込むテーブルの定義
 *
 * getStats() が返す統計情報は、種類ごとに項目が違う。全体を VARIANT のカラムに入れ、
 * どの種類にも共通する項目だけを型付きのカラムにも写す。
 * `timestamp` は、小数つきのミリ秒である。
 */
export const STATS_SCHEMA: JsonSchema = {
  columns: {
    stats_time: { key: "timestamp", type: "timestampUnixMilliseconds" },
    connection: { key: "connection", type: "string" },
    type: { key: "type", type: "string" },
    id: { key: "id", type: "string" },
  },
  payload: "payload",
};

/**
 * すべての接続から統計情報を取得し、1 つの統計情報を 1 行の JSON として返す
 *
 * RTCStatsReport の値は型が付いていないため、unknown として受け取って確かめる。
 * 統計情報をそのまま JSON にし、どちらの接続のものかだけを足す。
 */
export async function statsRowsOf(loopback: Loopback): Promise<readonly string[]> {
  const rows: string[] = [];
  for (const [connection, peer] of loopback.peers) {
    const report = await peer.getStats();
    const entries: readonly unknown[] = [...report.values()];
    for (const entry of entries) {
      if (typeof entry === "object" && entry !== null) {
        rows.push(JSON.stringify({ connection, ...entry }));
      }
    }
  }
  return rows;
}

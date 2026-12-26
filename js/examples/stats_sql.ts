// Ake SQL のサンプルで使う、型付きの統計情報のテーブル。
//
// WebRTC の統計情報は種類ごとに項目が違う。Ake SQL が読める型に、必要な項目だけを写す。

import type { RowOf, Schema } from "@shiguredo/ake";

import type { Loopback } from "./webrtc.ts";

/**
 * Ake SQL のサンプルで使うテーブルの定義
 *
 * `stats_time` は getStats() が返す、ページの読み込みからの相対ミリ秒である。時間の型は
 * Ake SQL が読めないため、float64 として保存する。
 */
export const STATS_SQL_SCHEMA = {
  stats_time: "float64",
  connection: "string",
  type: "string",
  id: "string",
  bytes_sent: "float64?",
  messages_sent: "float64?",
  frames_encoded: "float64?",
  frames_per_second: "float64?",
} as const satisfies Schema;

/** Ake SQL のサンプルで使うテーブルの行 */
export type StatsSqlRow = RowOf<typeof STATS_SQL_SCHEMA>;

/** 数値の項目を取り出す。数値でない場合は undefined を返す */
function numberOf(value: unknown): number | undefined {
  return typeof value === "number" ? value : undefined;
}

/** 必須の数値の項目を取り出す。数値でない場合は例外を投げる */
function requiredNumberOf(value: unknown, name: string): number {
  if (typeof value !== "number") {
    throw new TypeError(`stats field is not a number: field=${name}, actual=${typeof value}`);
  }
  return value;
}

/** 必須の文字列の項目を取り出す。文字列でない場合は例外を投げる */
function requiredStringOf(value: unknown, name: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`stats field is not a string: field=${name}, actual=${typeof value}`);
  }
  return value;
}

/**
 * すべての接続から統計情報を取得し、1 つの統計情報を 1 行として返す
 *
 * `timestamp` はページの読み込みからの相対ミリ秒である。VARIANT を使わず、Ake SQL で集計できる
 * 型付きのカラムへ写す。
 */
export async function statsSqlRowsOf(loopback: Loopback): Promise<readonly StatsSqlRow[]> {
  const rows: StatsSqlRow[] = [];
  for (const [connection, peer] of loopback.peers) {
    const report = await peer.getStats();
    const entries: readonly unknown[] = [...report.values()];
    for (const entry of entries) {
      if (typeof entry === "object" && entry !== null) {
        rows.push({
          stats_time: requiredNumberOf(Reflect.get(entry, "timestamp"), "timestamp"),
          connection,
          type: requiredStringOf(Reflect.get(entry, "type"), "type"),
          id: requiredStringOf(Reflect.get(entry, "id"), "id"),
          bytes_sent: numberOf(Reflect.get(entry, "bytesSent")),
          messages_sent: numberOf(Reflect.get(entry, "messagesSent")),
          frames_encoded: numberOf(Reflect.get(entry, "framesEncoded")),
          frames_per_second: numberOf(Reflect.get(entry, "framesPerSecond")),
        });
      }
    }
  }
  return rows;
}

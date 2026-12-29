// Ake SQL のサンプルで使う、型付きの統計情報のテーブル。
//
// WebRTC の統計情報は種類ごとに項目が違う。Ake SQL が読める型に、主要な項目を写す。
// 種類によって存在しない項目は NULL になるため、共通の必須項目以外は NULL を許容する。

import type { RowOf, Schema } from "@shiguredo/ake";

import type { Loopback } from "./webrtc.ts";

/**
 * Ake SQL のサンプルで使うテーブルの定義
 *
 * 数え上げや順序の対象になる値 (バイト数、パケット数、フレーム数など) は int64、
 * 比率や秒数 (フレームレート、ジッター、往復遅延など) は float64、文字列の項目は
 * string、収集した時刻は timestamp で保存する。
 *
 * `stats_time` は getStats() が返す `timestamp` である。ブラウザによって、ページの
 * 読み込みからの相対ミリ秒か、UNIX エポックからのミリ秒になる。時間の差を取って
 * レートを計算する用途にはどちらでも使えるため、そのまま float64 で保存する。
 * 収集した時刻は `recorded_at` に UTC のマイクロ秒で入れる。SQL では TIMESTAMPTZ として
 * 読める。
 */
export const STATS_SQL_SCHEMA = {
  // すべての統計情報に共通する項目
  stats_time: "float64",
  connection: "string",
  type: "string",
  id: "string",

  // 送信側の値。バイト数・メッセージ数・フレーム数はカウンタであり、値が大きくなっても
  // 正確に集計できるよう int64 で保存する
  bytes_sent: "int64?",
  messages_sent: "int64?",
  frames_encoded: "int64?",
  frames_per_second: "float64?",

  // ここから下は WebRTC stats の種類ごとの項目を写した列である

  // 収集した時刻 (UTC のマイクロ秒)
  recorded_at: "timestamp?",

  // バイト数・パケット数・パケットロス率
  bytes_received: "int64?",
  packets_sent: "int64?",
  packets_received: "int64?",
  packets_lost: "int64?",
  fraction_lost: "float64?",

  // メッセージ数
  messages_received: "int64?",

  // フレーム数と解像度
  frames_decoded: "int64?",
  frames_sent: "int64?",
  frames_dropped: "int64?",
  key_frames_encoded: "int64?",
  key_frames_decoded: "int64?",
  frame_width: "int64?",
  frame_height: "int64?",

  // 品質と遅延
  jitter: "float64?",
  round_trip_time: "float64?",
  current_round_trip_time: "float64?",
  total_round_trip_time: "float64?",
  available_outgoing_bitrate: "int64?",
  target_bitrate: "int64?",
  total_encode_time: "float64?",
  total_decode_time: "float64?",
  total_packet_send_delay: "float64?",
  nack_count: "int64?",
  pli_count: "int64?",
  fir_count: "int64?",
  retransmitted_bytes_sent: "int64?",
  retransmitted_packets_sent: "int64?",
  quality_limitation_reason: "string?",

  // 統計情報の種類ごとに固有の項目
  data_channel_identifier: "int64?",
  payload_type: "int64?",
  clock_rate: "int64?",
  kind: "string?",
  state: "string?",
  label: "string?",
  protocol: "string?",
  mime_type: "string?",
  candidate_type: "string?",
  network_type: "string?",
  dtls_state: "string?",
  ice_state: "string?",
  // ほかの統計情報の id を参照する列であり、JOIN の手がかりになる
  codec_id: "string?",
  selected_candidate_pair_id: "string?",
  local_id: "string?",
} as const satisfies Schema;

/** Ake SQL のサンプルで使うテーブルの行 */
export type StatsSqlRow = RowOf<typeof STATS_SQL_SCHEMA>;

/** 統計情報から、名前で項目を取り出す */
function fieldOf(entry: object, name: string): unknown {
  return Reflect.get(entry, name);
}

/** 数値の項目を取り出す。数値でない場合は undefined を返す */
function numberOf(value: unknown): number | undefined {
  return typeof value === "number" ? value : undefined;
}

/**
 * 整数の項目を取り出す。整数でない場合は undefined を返す
 *
 * WebRTC stats のカウンタは JavaScript では number で返る。Ake の int64 カラムへ
 * 入れるには bigint にする必要がある。2 の 53 乗を超えると number では整数を正確に
 * 表せないため、安全な整数のときだけ bigint に変換する。
 */
function bigintOf(value: unknown): bigint | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) ? BigInt(value) : undefined;
}

/** 文字列の項目を取り出す。文字列でない場合は undefined を返す */
function stringOf(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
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
 * `timestamp` はブラウザによって基準が異なるため、そのまま `stats_time` に float64 で
 * 保存する。収集した時刻は `Date.now()` から作った UTC のマイクロ秒を `recorded_at` に
 * 入れる。同じ `getStats()` の結果に含まれる行には、同じ収集時刻を入れる。
 *
 * VARIANT を使わず、Ake SQL で集計できる型付きのカラムへ写す。存在しない項目は
 * undefined のままにし、保存時に NULL になるようにする。
 */
export async function statsSqlRowsOf(loopback: Loopback): Promise<readonly StatsSqlRow[]> {
  const rows: StatsSqlRow[] = [];
  for (const [connection, peer] of loopback.peers) {
    const report = await peer.getStats();
    // Date.now() はミリ秒なので、1000 倍してマイクロ秒にする
    const recordedAt = BigInt(Date.now()) * 1000n;
    const entries: readonly unknown[] = [...report.values()];
    for (const entry of entries) {
      if (typeof entry === "object" && entry !== null) {
        rows.push({
          stats_time: requiredNumberOf(fieldOf(entry, "timestamp"), "timestamp"),
          connection,
          type: requiredStringOf(fieldOf(entry, "type"), "type"),
          id: requiredStringOf(fieldOf(entry, "id"), "id"),
          bytes_sent: bigintOf(fieldOf(entry, "bytesSent")),
          messages_sent: bigintOf(fieldOf(entry, "messagesSent")),
          frames_encoded: bigintOf(fieldOf(entry, "framesEncoded")),
          frames_per_second: numberOf(fieldOf(entry, "framesPerSecond")),
          recorded_at: recordedAt,
          bytes_received: bigintOf(fieldOf(entry, "bytesReceived")),
          packets_sent: bigintOf(fieldOf(entry, "packetsSent")),
          packets_received: bigintOf(fieldOf(entry, "packetsReceived")),
          packets_lost: bigintOf(fieldOf(entry, "packetsLost")),
          fraction_lost: numberOf(fieldOf(entry, "fractionLost")),
          messages_received: bigintOf(fieldOf(entry, "messagesReceived")),
          frames_decoded: bigintOf(fieldOf(entry, "framesDecoded")),
          frames_sent: bigintOf(fieldOf(entry, "framesSent")),
          frames_dropped: bigintOf(fieldOf(entry, "framesDropped")),
          key_frames_encoded: bigintOf(fieldOf(entry, "keyFramesEncoded")),
          key_frames_decoded: bigintOf(fieldOf(entry, "keyFramesDecoded")),
          frame_width: bigintOf(fieldOf(entry, "frameWidth")),
          frame_height: bigintOf(fieldOf(entry, "frameHeight")),
          jitter: numberOf(fieldOf(entry, "jitter")),
          round_trip_time: numberOf(fieldOf(entry, "roundTripTime")),
          current_round_trip_time: numberOf(fieldOf(entry, "currentRoundTripTime")),
          total_round_trip_time: numberOf(fieldOf(entry, "totalRoundTripTime")),
          available_outgoing_bitrate: bigintOf(fieldOf(entry, "availableOutgoingBitrate")),
          target_bitrate: bigintOf(fieldOf(entry, "targetBitrate")),
          total_encode_time: numberOf(fieldOf(entry, "totalEncodeTime")),
          total_decode_time: numberOf(fieldOf(entry, "totalDecodeTime")),
          total_packet_send_delay: numberOf(fieldOf(entry, "totalPacketSendDelay")),
          nack_count: bigintOf(fieldOf(entry, "nackCount")),
          pli_count: bigintOf(fieldOf(entry, "pliCount")),
          fir_count: bigintOf(fieldOf(entry, "firCount")),
          retransmitted_bytes_sent: bigintOf(fieldOf(entry, "retransmittedBytesSent")),
          retransmitted_packets_sent: bigintOf(fieldOf(entry, "retransmittedPacketsSent")),
          quality_limitation_reason: stringOf(fieldOf(entry, "qualityLimitationReason")),
          data_channel_identifier: bigintOf(fieldOf(entry, "dataChannelIdentifier")),
          payload_type: bigintOf(fieldOf(entry, "payloadType")),
          clock_rate: bigintOf(fieldOf(entry, "clockRate")),
          kind: stringOf(fieldOf(entry, "kind")),
          state: stringOf(fieldOf(entry, "state")),
          label: stringOf(fieldOf(entry, "label")),
          protocol: stringOf(fieldOf(entry, "protocol")),
          mime_type: stringOf(fieldOf(entry, "mimeType")),
          candidate_type: stringOf(fieldOf(entry, "candidateType")),
          network_type: stringOf(fieldOf(entry, "networkType")),
          dtls_state: stringOf(fieldOf(entry, "dtlsState")),
          ice_state: stringOf(fieldOf(entry, "iceState")),
          codec_id: stringOf(fieldOf(entry, "codecId")),
          selected_candidate_pair_id: stringOf(fieldOf(entry, "selectedCandidatePairId")),
          local_id: stringOf(fieldOf(entry, "localId")),
        });
      }
    }
  }
  return rows;
}

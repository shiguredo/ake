// WebRTC の統計情報 (getStats) を溜め込むときの、追加の速度と保存容量を計測するページ。
//
// 実際のループバック接続から採取した getStats() の出力を、接続の数だけ一定の間隔で
// @shiguredo/ake へ投入する。計測の手順は Playwright のスクリプトが制御する。

import { Store } from "@shiguredo/ake";
import type { Schema, Table } from "@shiguredo/ake";

import type {
  CaptureOptions,
  CaptureSummary,
  AkeBenchApi,
  RunOptions,
  RunResult,
  TickResult,
} from "./api.ts";

/** 1 つの統計 (RTCStats)。項目の名前から値への対応である */
type Report = Readonly<Record<string, unknown>>;

/** 1 回の getStats() の結果 (統計の並び) */
type Sample = readonly Report[];

/** 縦持ちのテーブルの名前 */
const LONG_TABLE = "rtc-stats";

/**
 * 縦持ちのテーブルのスキーマ
 *
 * 1 項目を 1 行とし、数値と真偽値は value に、それ以外は text に入れる。
 */
const LONG_SCHEMA = {
  tick: "int32",
  collected_at_ms: "int64",
  timestamp_ms: "float64",
  connection: "string",
  type: "string",
  id: "string",
  name: "string",
  value: "float64?",
  text: "string?",
} as const;

/** 横持ちのテーブルが、すべての統計の種類に共通して持つカラム */
const WIDE_COMMON_SCHEMA = {
  tick: "int32",
  collected_at_ms: "int64",
  timestamp_ms: "float64",
  connection: "string",
  id: "string",
} as const;

/** RTCStats のうち、共通のカラムとして別に持つため項目としては扱わないもの */
const COMMON_MEMBER_NAMES: ReadonlySet<string> = new Set(["id", "type", "timestamp"]);

/** 接続ごとに、採取した統計情報の参照位置をずらす幅 */
const PHASE_STEP = 7;

/**
 * 採取した統計情報
 *
 * 添字は「getStats() を呼び出した回」「接続 (0 が送信側、1 が受信側)」の順である。
 */
let captured: readonly (readonly [Sample, Sample])[] = [];

/** 計測ごとに異なるディレクトリを使うための通し番号 */
let runCount = 0;

/** 指定した時間だけ待つ */
function sleep(durationMs: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, Math.max(0, durationMs));
  return promise;
}

/** ICE の候補を相手の接続へ渡す */
async function relayCandidate(to: RTCPeerConnection, candidate: RTCIceCandidate): Promise<void> {
  try {
    await to.addIceCandidate(candidate);
  } catch {
    // 接続を閉じた後に届いた候補の追加は失敗するが、採取には影響しない
  }
}

/** ICE の候補が見つかるたびに、相手の接続へ渡すようにする */
function relayCandidates(from: RTCPeerConnection, to: RTCPeerConnection): void {
  from.addEventListener("icecandidate", (event) => {
    if (event.candidate !== null) {
      // 失敗は relayCandidate の中で処理しているため、完了は待たない
      void relayCandidate(to, event.candidate);
    }
  });
}

/** Data Channel が開くまで待つ */
function waitForOpen(channel: RTCDataChannel): Promise<void> {
  if (channel.readyState === "open") {
    return Promise.resolve();
  }
  const { promise, resolve } = Promise.withResolvers<void>();
  channel.addEventListener(
    "open",
    () => {
      resolve();
    },
    { once: true },
  );
  return promise;
}

/** getStats() の結果を、統計の並びにする */
async function readStats(peer: RTCPeerConnection): Promise<Sample> {
  const stats = await peer.getStats();
  const reports: Report[] = [];
  for (const entry of stats.values()) {
    // RTCStatsReport の値は型が付いていないため、unknown として受け取って確かめる
    const report: unknown = entry;
    if (typeof report === "object" && report !== null) {
      reports.push(Object.fromEntries(Object.entries(report)));
    }
  }
  return reports;
}

/** 統計の項目を、テーブルに入れる値にする。数値・真偽値・文字列以外は JSON にする */
function memberValue(value: unknown): number | boolean | string {
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  return JSON.stringify(value);
}

/** 採取したすべての統計を、採取した順に 1 つずつ関数へ渡す */
function forEachReport(visit: (report: Report) => void): void {
  for (const sample of captured) {
    for (const reports of sample) {
      for (const report of reports) {
        visit(report);
      }
    }
  }
}

/** 統計の項目のうち、まだスキーマにないものをカラムとして加える */
function addColumns(schema: Record<string, Schema[string]>, report: Report): void {
  for (const [name, raw] of Object.entries(report)) {
    if (!COMMON_MEMBER_NAMES.has(name) && schema[name] === undefined) {
      // 項目は時点によって現れたり消えたりするため、すべて NULL を許容する
      const value = memberValue(raw);
      if (typeof value === "number") {
        schema[name] = "float64?";
      } else if (typeof value === "boolean") {
        schema[name] = "boolean?";
      } else {
        schema[name] = "string?";
      }
    }
  }
}

/** 採取したすべての統計から、統計の種類ごとの横持ちのテーブルのスキーマを作る */
function wideSchemas(): Map<string, Schema> {
  const schemas = new Map<string, Record<string, Schema[string]>>();
  forEachReport((report) => {
    const type = String(report["type"]);
    const schema = schemas.get(type) ?? { ...WIDE_COMMON_SCHEMA };
    schemas.set(type, schema);
    addColumns(schema, report);
  });
  return schemas;
}

/** 採取した統計情報の概要を求める */
function summarize(): CaptureSummary {
  let reports = 0;
  let members = 0;
  const namesByType = new Map<string, Set<string>>();
  forEachReport((report) => {
    reports += 1;
    const type = String(report["type"]);
    const names = namesByType.get(type) ?? new Set<string>();
    namesByType.set(type, names);
    for (const name of Object.keys(report)) {
      if (!COMMON_MEMBER_NAMES.has(name)) {
        names.add(name);
        members += 1;
      }
    }
  });
  // 1 回の採取につき、送信側と受信側の 2 つの接続の統計がある
  const connections = captured.length * 2;
  return {
    samples: captured.length,
    reportsPerConnection: reports / connections,
    membersPerConnection: members / connections,
    membersByType: Object.fromEntries([...namesByType].map(([type, names]) => [type, names.size])),
  };
}

/** 投入する回と接続の番号から、その接続がその回に報告する統計の並びを選ぶ */
function reportsFor(tick: number, connection: number): Sample {
  // 接続ごとに参照位置をずらし、同じ回でも接続によって異なる時点の統計になるようにする。
  // 1 つの接続に注目すると、回が進むごとに採取した順で統計が進む
  const sample = captured[(tick + connection * PHASE_STEP) % captured.length];
  return sample?.[connection % 2] ?? [];
}

/** 1 つの統計を、横持ちのテーブルへ 1 行として追加する */
function appendWide(
  tables: ReadonlyMap<string, Table<Schema>>,
  tick: number,
  collectedAt: bigint,
  connection: string,
  report: Report,
): number {
  const table = tables.get(String(report["type"]));
  if (table === undefined) {
    return 0;
  }
  const row: Record<string, number | bigint | boolean | string> = {
    tick,
    collected_at_ms: collectedAt,
    timestamp_ms: Number(report["timestamp"]),
    connection,
    id: String(report["id"]),
  };
  for (const [name, raw] of Object.entries(report)) {
    if (!COMMON_MEMBER_NAMES.has(name)) {
      row[name] = memberValue(raw);
    }
  }
  table.append(row);
  return 1;
}

/** 1 つの統計を、縦持ちのテーブルへ 1 項目 1 行として追加する */
function appendLong(
  table: Table<typeof LONG_SCHEMA>,
  tick: number,
  collectedAt: bigint,
  connection: string,
  report: Report,
): number {
  let rows = 0;
  const type = String(report["type"]);
  const id = String(report["id"]);
  const timestamp = Number(report["timestamp"]);
  for (const [name, raw] of Object.entries(report)) {
    if (!COMMON_MEMBER_NAMES.has(name)) {
      const value = memberValue(raw);
      table.append({
        tick,
        collected_at_ms: collectedAt,
        timestamp_ms: timestamp,
        connection,
        type,
        id,
        name,
        value: typeof value === "string" ? undefined : Number(value),
        text: typeof value === "string" ? value : undefined,
      });
      rows += 1;
    }
  }
  return rows;
}

/** バイト列を gzip で圧縮したときのサイズを返す */
async function gzipSize(bytes: Uint8Array<ArrayBuffer>): Promise<number> {
  const stream = new Blob([bytes]).stream().pipeThrough(new CompressionStream("gzip"));
  const compressed = await new Response(stream).arrayBuffer();
  return compressed.byteLength;
}

/**
 * 同じ内容を JSON Lines で保存した場合のサイズを求める
 *
 * 1 つの統計を 1 行の JSON にし、投入 1 回分ごとに gzip で圧縮した場合のサイズも求める。
 */
async function jsonSizes(options: RunOptions): Promise<{ jsonBytes: number; gzipBytes: number }> {
  const encoder = new TextEncoder();
  let jsonBytes = 0;
  let gzipBytes = 0;
  for (let tick = 0; tick < options.ticks; tick += 1) {
    const lines: string[] = [];
    for (let connection = 0; connection < options.connections; connection += 1) {
      for (const report of reportsFor(tick, connection)) {
        lines.push(JSON.stringify({ tick, connection: `c${connection}`, ...report }));
      }
    }
    const bytes = encoder.encode(`${lines.join("\n")}\n`);
    jsonBytes += bytes.length;
    gzipBytes += await gzipSize(bytes);
  }
  return { jsonBytes, gzipBytes };
}

const api: AkeBenchApi = {
  async captureStats(options: CaptureOptions): Promise<CaptureSummary> {
    // 同じページの中で 2 つの接続をつなぐ (ループバック)
    const caller = new RTCPeerConnection();
    const callee = new RTCPeerConnection();
    relayCandidates(caller, callee);
    relayCandidates(callee, caller);

    // 映像と音声: ブラウザが生成する代替のカメラとマイクを使う
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true, video: true });
    for (const track of stream.getTracks()) {
      caller.addTrack(track, stream);
    }
    // 受信した映像と音声を再生し、受信側の統計 (デコードなど) が進むようにする
    const player = document.createElement("video");
    player.muted = true;
    player.autoplay = true;
    document.body.append(player);
    callee.addEventListener("track", (event) => {
      const [received] = event.streams;
      if (received !== undefined) {
        player.srcObject = received;
      }
    });

    // データ: Data Channel で一定の間隔でメッセージを送り続ける
    const channel = caller.createDataChannel("ake");
    const offer = await caller.createOffer();
    await caller.setLocalDescription(offer);
    await callee.setRemoteDescription(offer);
    const answer = await callee.createAnswer();
    await callee.setLocalDescription(answer);
    await caller.setRemoteDescription(answer);
    await waitForOpen(channel);
    const sendTimer = setInterval(() => {
      channel.send("x".repeat(256));
    }, 20);

    const samples: (readonly [Sample, Sample])[] = [];
    try {
      // 接続の確立直後は項目が出揃っていないため、少し待ってから採取を始める
      await sleep(1000);
      for (let index = 0; index < options.samples; index += 1) {
        samples.push([await readStats(caller), await readStats(callee)]);
        await sleep(options.intervalMs);
      }
    } finally {
      clearInterval(sendTimer);
      for (const track of stream.getTracks()) {
        track.stop();
      }
      caller.close();
      callee.close();
      player.remove();
    }
    captured = samples;
    return summarize();
  },

  async run(options: RunOptions): Promise<RunResult> {
    runCount += 1;
    const store = await Store.open(
      { directory: `bench-${runCount}` },
      { rowGroupIntervalMs: options.rowGroupIntervalMs },
    );
    let droppedRows = 0;
    store.onDropped = (dropped): void => {
      droppedRows += dropped.rows;
    };

    const wideTables = new Map<string, Table<Schema>>();
    if (options.format === "wide") {
      for (const [type, schema] of wideSchemas()) {
        wideTables.set(type, store.table(`rtc-${type}`, schema));
      }
    }
    const longTable = store.table(LONG_TABLE, LONG_SCHEMA);

    const ticks: TickResult[] = [];
    let totalRows = 0;
    const startedAt = performance.now();
    for (let tick = 0; tick < options.ticks; tick += 1) {
      // 前の回の処理が長引いても間隔がずれていかないよう、開始からの時刻で待つ
      const scheduledAt = startedAt + tick * options.intervalMs;
      await sleep(scheduledAt - performance.now());
      const tickStartedAt = performance.now();
      const collectedAt = BigInt(Date.now());

      let rows = 0;
      for (let connection = 0; connection < options.connections; connection += 1) {
        const label = `c${connection}`;
        for (const report of reportsFor(tick, connection)) {
          rows +=
            options.format === "wide"
              ? appendWide(wideTables, tick, collectedAt, label, report)
              : appendLong(longTable, tick, collectedAt, label, report);
        }
      }
      const appendedAt = performance.now();

      // ワーカーはメッセージを届いた順に処理するため、この応答が返った時点で、
      // この回に追加した行のうち送信済みのものはすべて取り込まれている
      for (const table of wideTables.values()) {
        table.flush();
      }
      longTable.flush();
      const flushedAt = performance.now();
      const snapshotStartedAt = performance.now();
      const snapshot = await store.snapshot();
      await snapshot.close();
      const snapshotEndedAt = performance.now();
      const ingestedAt = performance.now();

      totalRows += rows;
      ticks.push({
        rows,
        appendMs: appendedAt - tickStartedAt,
        flushMs: flushedAt - appendedAt,
        snapshotMs: snapshotEndedAt - snapshotStartedAt,
        ingestMs: ingestedAt - tickStartedAt,
        lateMs: tickStartedAt - scheduledAt,
      });
    }

    const commitStartedAt = performance.now();
    await store.commit();
    const commitMs = performance.now() - commitStartedAt;

    const snapshot = await store.snapshot();
    let parquetBytes = 0;
    for (const segment of snapshot.segments) {
      parquetBytes += Number(segment.bytes);
    }
    const segments = snapshot.segments.length;
    await snapshot.close();
    await store.close();

    const { jsonBytes, gzipBytes } = await jsonSizes(options);
    return {
      format: options.format,
      connections: options.connections,
      rowGroupIntervalMs: options.rowGroupIntervalMs,
      ticks,
      tables: options.format === "wide" ? wideTables.size : 1,
      rows: totalRows,
      commitMs,
      segments,
      parquetBytes,
      jsonBytes,
      gzipBytes,
      droppedRows,
    };
  },
};

window.akeBench = api;

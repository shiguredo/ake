// AkeEngine を直接使い、JS の値の変換と wasm の append / flush をブラウザで測る。
//
// worker と OPFS は含まない。エンジン単体の wasm の計測であり、end-to-end の計測は
// 既存の webrtc_stats.bench.ts が担当する。

import { columnsFromBatch } from "../src/schema.ts";
import type { ColumnData, FieldDefinition } from "../src/schema.ts";
import { AkeEngine } from "../src/wasm.ts";
import type { Compression, EngineOptions } from "../src/wasm.ts";

/** 1 ケースの計測結果 */
interface CaseResult {
  readonly compression: Compression;
  readonly statistics: boolean;
  readonly appendMs: number;
  readonly flushMs: number;
}

/** ベンチマーク全体の結果 */
export interface WasmProfileResult {
  readonly rows: number;
  readonly fields: number;
  readonly cases: readonly CaseResult[];
}

/** 計測に使う行数 */
const ROWS = 1024;

/** 1 ケースの計測回数 */
const SAMPLES = 31;

/** 1 サンプルの中で append と flush を繰り返す回数 */
const REPEATS = 8;

/** 13 カラムに近い、wasm のエンジン単体を測るためのスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "id", type: "int64", nullable: false },
  { name: "sequence", type: "int64", nullable: true },
  { name: "count", type: "int32", nullable: true },
  { name: "ratio", type: "float64", nullable: true },
  { name: "jitter", type: "float32", nullable: true },
  { name: "flag", type: "boolean", nullable: true },
  { name: "peer", type: "string", nullable: true },
  { name: "kind", type: "string", nullable: true },
  { name: "codec", type: "string", nullable: true },
  { name: "blob", type: "binary", nullable: true },
  { name: "extra", type: "string", nullable: true },
];

/** 1,024 行分の値を、カラム単位のデータにする */
function makeColumns(): readonly ColumnData[] {
  const values = {
    id: BigInt64Array.from({ length: ROWS }, (_, index) => BigInt(index)),
    sequence: Array.from({ length: ROWS }, (_, index) =>
      index % 7 === 0 ? undefined : BigInt(index * 3),
    ),
    count: Int32Array.from({ length: ROWS }, (_, index) => index % 97),
    ratio: Float64Array.from({ length: ROWS }, (_, index) => index * 1.25),
    jitter: Float32Array.from({ length: ROWS }, (_, index) => (index % 13) * 0.125),
    flag: Array.from({ length: ROWS }, (_, index) => index % 2 === 0),
    peer: Array.from(
      { length: ROWS },
      (_, index) => `peer-connection-${String(index % 1_000_000).padStart(6, "0")}`,
    ),
    kind: Array.from({ length: ROWS }, (_, index) =>
      index % 3 === 0 ? "inbound-rtp" : "outbound-rtp",
    ),
    codec: Array.from({ length: ROWS }, (_, index) => `codec-${index % 32}`),
    blob: Array.from({ length: ROWS }, (_, index) =>
      Uint8Array.of(index % 251, 1, 2, 3, 4, 5, 6, 7),
    ),
    extra: Array.from({ length: ROWS }, (_, index) => (index % 5 === 0 ? "audio" : "video")),
  };
  return columnsFromBatch(FIELDS, values).columns;
}

const COLUMNS = makeColumns();

/** エンジンの設定を作る */
function options(compression: Compression, statistics: boolean): EngineOptions {
  return {
    // 実時刻と単調時計の起点を固定し、パーティションの開始時刻を再現できるようにする
    initialClock: { wallMs: 0, monotonicMs: 0 },
    rowGroupTargetBytes: 1024 * 1024 * 1024,
    rowGroupIntervalMs: 0,
    segmentMaxBytes: 1024 * 1024 * 1024,
    segmentIntervalMs: 1000,
    maxPendingIoBytes: 1024 * 1024 * 1024,
    compactionMinSegments: 0,
    compression,
    statistics,
  };
}

/** 起動時の復旧の I/O を、メモリ上の空のストレージとして完了させる */
function completeRecovery(engine: AkeEngine): void {
  for (;;) {
    const action = engine.pollAction();
    if (action === undefined) {
      break;
    }
    switch (action.kind) {
      case "list": {
        engine.listed(action.operation, []);
        break;
      }
      case "read": {
        engine.ioFailed(action.operation);
        break;
      }
      case "create":
      case "delete":
      case "deleteDirectory":
      case "rename":
      case "sync":
      case "write": {
        engine.ioCompleted(action.operation);
        break;
      }
    }
  }
  for (;;) {
    const notification = engine.pollNotification();
    if (notification === undefined) {
      break;
    }
  }
}

/** エンジンとテーブルを作る。復旧は計測の外で完了させる */
async function createEngine(
  wasm: BufferSource,
  compression: Compression,
  statistics: boolean,
): Promise<{ engine: AkeEngine; table: number }> {
  const engine = await AkeEngine.create(wasm, options(compression, statistics), (message) => {
    throw new Error(message);
  });
  completeRecovery(engine);
  return { engine, table: engine.createTable("t", FIELDS) };
}

/** サンプルの中央値を返す */
function median(samples: readonly number[]): number {
  const sorted = samples.toSorted((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

/** append だけを測る */
async function measureAppend(
  wasm: BufferSource,
  compression: Compression,
  statistics: boolean,
): Promise<number> {
  const samples: number[] = [];
  for (let sample = 0; sample < SAMPLES; sample += 1) {
    const { engine, table } = await createEngine(wasm, compression, statistics);
    const start = performance.now();
    let monotonicMs = 0;
    for (let repeat = 0; repeat < REPEATS; repeat += 1) {
      monotonicMs += 1;
      const status = engine.append(table, COLUMNS, monotonicMs);
      if (status !== "ok") {
        throw new Error(`append: ${status}`);
      }
    }
    samples.push((performance.now() - start) / REPEATS);
    engine.free();
  }
  return median(samples);
}

/** append の後に tick で row group を確定する時間を測る */
async function measureFlush(
  wasm: BufferSource,
  compression: Compression,
  statistics: boolean,
): Promise<number> {
  const samples: number[] = [];
  for (let sample = 0; sample < SAMPLES; sample += 1) {
    const { engine, table } = await createEngine(wasm, compression, statistics);
    let total = 0;
    let monotonicMs = 0;
    for (let repeat = 0; repeat < REPEATS; repeat += 1) {
      monotonicMs += 1;
      const status = engine.append(table, COLUMNS, monotonicMs);
      if (status !== "ok") {
        throw new Error(`append: ${status}`);
      }
      const start = performance.now();
      monotonicMs += 1;
      engine.tick(monotonicMs);
      total += performance.now() - start;
    }
    samples.push(total / REPEATS);
    engine.free();
  }
  return median(samples);
}

/** wasm のバイト列を取得する */
async function loadWasm(): Promise<ArrayBuffer> {
  const response = await fetch(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
  if (!response.ok) {
    throw new Error(`wasm: ${response.status}`);
  }
  return response.arrayBuffer();
}

/** ブラウザ上でエンジン単体の計測を実行する */
async function run(): Promise<WasmProfileResult> {
  const wasm = await loadWasm();
  const cases: CaseResult[] = [];
  for (const statistics of [true, false]) {
    for (const compression of ["uncompressed", "zstd"] as const) {
      const appendMs = await measureAppend(wasm, compression, statistics);
      const flushMs = await measureFlush(wasm, compression, statistics);
      cases.push({ compression, statistics, appendMs, flushMs });
    }
  }
  return { rows: ROWS, fields: FIELDS.length, cases };
}

declare global {
  interface Window {
    runWasmProfile?: () => Promise<WasmProfileResult>;
  }
}

window.runWasmProfile = run;

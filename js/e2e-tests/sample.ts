// 全データ型のテーブルのスキーマと、行番号から値を決める式を定義する。
//
// テストページ (書き込む側) と Playwright のスペック (期待値を計算する側) の両方から
// 参照し、同じ式で値を求める。

/** 全データ型を 1 つずつ持つテーブルのスキーマ */
export const SAMPLE_SCHEMA = {
  sequence: "int64",
  timestamp_ns: "int64",
  sample_rate: "int32",
  rms: "float32",
  clock_drift: "float64",
  vad: "boolean",
  kind: "string",
  payload: "binary",
} as const;

/** 文字列カラムに入れる値。行番号を 3 で割った余りで選ぶ */
const KINDS = ["audio", "video", "データ"] as const;

/** タイムスタンプの起点 (ナノ秒) */
const TIMESTAMP_BASE_NS = 1_700_000_000_000_000_000n;

/** 1 行ごとのタイムスタンプの増分 (ナノ秒) */
const TIMESTAMP_STEP_NS = 20_000_000n;

/** 行番号から決まる 1 行分の値 */
export interface SampleRow {
  readonly sequence: bigint;
  readonly timestamp_ns: bigint;
  readonly sample_rate: number;
  readonly rms: number;
  readonly clock_drift: number;
  readonly vad: boolean;
  readonly kind: string;
  readonly payload: Uint8Array;
}

/** 行番号から 1 行分の値を求める */
export function sampleRow(index: number): SampleRow {
  return {
    sequence: BigInt(index),
    timestamp_ns: TIMESTAMP_BASE_NS + BigInt(index) * TIMESTAMP_STEP_NS,
    sample_rate: index % 2 === 0 ? 48_000 : 44_100,
    // FLOAT32 のカラムへ入れたときに丸められる値を、あらかじめ 32 bit の精度にしておく
    rms: Math.fround((index % 100) / 100),
    clock_drift: index * 1e-6 - 0.002,
    vad: index % 3 === 0,
    kind: KINDS[index % KINDS.length] ?? "",
    // 行番号を 5 で割った余りの長さを持つ、行番号の下位バイトの並び
    payload: Uint8Array.from({ length: index % 5 }, (_, offset) => (index + offset) % 256),
  };
}

/** すべてのデータ型について、NULL を許容するカラムを 1 つずつ持つテーブルのスキーマ */
export const NULLABLE_SCHEMA = {
  sequence: "int64",
  rtt_ms: "float64?",
  label: "string?",
  flag: "boolean?",
  count: "int32?",
  total: "int64?",
  ratio: "float32?",
  payload: "binary?",
} as const;

/** 行番号から決まる、NULL を含む 1 行分の値。undefined は NULL を表す */
export interface NullableRow {
  readonly sequence: bigint;
  readonly rtt_ms: number | undefined;
  readonly label: string | undefined;
  readonly flag: boolean | undefined;
  readonly count: number | undefined;
  readonly total: bigint | undefined;
  readonly ratio: number | undefined;
  readonly payload: Uint8Array | undefined;
}

/**
 * 行番号から、NULL を含む 1 行分の値を求める
 *
 * カラムごとに異なる周期で NULL にし、NULL の位置がカラム間で揃わないようにする。
 */
export function nullableRow(index: number): NullableRow {
  return {
    sequence: BigInt(index),
    rtt_ms: index % 3 === 0 ? undefined : index * 0.25,
    label: index % 4 === 0 ? undefined : `label-${index}`,
    flag: index % 5 === 0 ? undefined : index % 2 === 0,
    count: index % 6 === 0 ? undefined : index - 1000,
    total: index % 7 === 0 ? undefined : BigInt(index) * 1_000_000_000_000n,
    ratio: index % 8 === 0 ? undefined : Math.fround(index / 7),
    payload: index % 9 === 0 ? undefined : Uint8Array.of(index % 256, 255),
  };
}

/** DATE と TIME のカラムを持つテーブルのスキーマ */
export const DATE_TIME_SCHEMA = {
  day: "date",
  clock: "time",
} as const;

/** DATE と TIME のカラムに入れる 2 行分の値 */
export const DATE_TIME_ROWS = [
  { day: 19_862, clock: 45_296_789_123n },
  { day: -1, clock: 0n },
] as const;

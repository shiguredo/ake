// 既定値があるカラムを省略したときの振る舞いを確かめる。

import { assert, test } from "vite-plus/test";

import {
  RowBuffer,
  columnsFromBatch,
  defaultsOf,
  fieldsOf,
  wireDefaultsOf,
} from "../src/schema.ts";
import type { ColumnData } from "../src/schema.ts";

/** INT64 の値と、既定値を持つ STRING のカラム */
const FIELDS = fieldsOf({ value: "int64", label: "string" });

/** 省略したときに使う既定値 */
const DEFAULTS = new Map([["label", "unknown"]]);

/** STRING のカラムの値を返す */
function stringValues(column: ColumnData | undefined): readonly string[] {
  assert.ok(column !== undefined, "カラムがない");
  assert.equal(column.type, "string");
  if (column.type !== "string") {
    throw new Error("expected a string column");
  }
  return column.values;
}

/** カラムが STRING で、すべての行が NULL であることを確かめる */
function assertNullStrings(column: ColumnData | undefined, count: number): void {
  assert.ok(column !== undefined, "カラムがない");
  assert.equal(column.type, "string");
  if (column.type !== "string") {
    throw new Error("expected a string column");
  }
  assert.equal(column.values.length, count);
  assert.deepEqual(
    [...column.values],
    Array.from({ length: count }, () => ""),
    "NULL の行に既定値が入っている",
  );
  const { validity } = column;
  assert.ok(validity !== undefined, "NULL の有効フラグがない");
  assert.deepEqual(
    [...validity],
    Array.from({ length: count }, () => 0),
    "省略した行が NULL になっていない",
  );
}

test("行で省略したカラムは既定値になる", () => {
  const buffer = new RowBuffer(FIELDS, DEFAULTS);
  buffer.append({ value: 1n });
  const [, label] = buffer.take();
  assert.deepEqual([...stringValues(label)], ["unknown"]);
});

test("バッチで省略したカラムは既定値で埋まる", () => {
  const { rowCount, columns } = columnsFromBatch(FIELDS, { value: [1n, 2n] }, DEFAULTS);
  assert.equal(rowCount, 2);
  const [, label] = columns;
  assert.deepEqual([...stringValues(label)], ["unknown", "unknown"]);
});

test("既定値のない必須カラムを省略すると例外になる", () => {
  const buffer = new RowBuffer(FIELDS);
  assert.throws(() => {
    buffer.append({ value: 1n });
  }, /label/u);
});

test("NULL を許容するカラムを省略した場合は、既定値があっても NULL になる", () => {
  // 既定値は、行を追加するときに NULL を許容しないカラムを省略した場合と、
  // スキーマを広げたときの書き直しに使う。NULL を許容するカラムの省略は NULL であり、
  // 行の追加とバッチの追加で同じ結果にする
  const fields = fieldsOf({ value: "int64", label: "string?" });
  const defaults = new Map([["label", "unknown"]]);
  const buffer = new RowBuffer(fields, defaults);
  buffer.append({ value: 1n });
  const [, rowLabel] = buffer.take();
  assertNullStrings(rowLabel, 1);

  const { rowCount, columns } = columnsFromBatch(fields, { value: [1n, 2n] }, defaults);
  assert.equal(rowCount, 2);
  const [, batchLabel] = columns;
  assertNullStrings(batchLabel, 2);
});

test("timestamp の既定値は bigint のマイクロ秒として行とバッチに埋まる", () => {
  const fields = fieldsOf({ value: "int64", observed_at: "timestamp" });
  const defaults = new Map([["observed_at", 1_000_000n]]);

  const buffer = new RowBuffer(fields, defaults);
  buffer.append({ value: 1n });
  const [, rowColumn] = buffer.take();
  assert.deepEqual(rowColumn, {
    type: "timestamp",
    values: BigInt64Array.of(1_000_000n),
  });

  const { rowCount, columns } = columnsFromBatch(fields, { value: [1n, 2n] }, defaults);
  assert.equal(rowCount, 2);
  const [, batchColumn] = columns;
  assert.deepEqual(batchColumn, {
    type: "timestamp",
    values: BigInt64Array.of(1_000_000n, 1_000_000n),
  });
});

test("timestamp の既定値は bigint の i64 範囲だけを受け付け、登録用の文字列にする", () => {
  const fields = fieldsOf({ value: "int64", observed_at: "timestamp" });
  // number からの暗黙の変換は行わない
  assert.throws(() => {
    defaultsOf(fields, { observed_at: 1 });
  }, TypeError);
  // i64 の範囲外は拒否する
  assert.throws(() => {
    defaultsOf(fields, { observed_at: 2n ** 63n });
  }, RangeError);

  // Wasm へは 10 進表記の文字列で渡す
  const defaults = defaultsOf(fields, { observed_at: 1_000_000n });
  assert.deepEqual(wireDefaultsOf(fields, defaults), { observed_at: "1000000" });
});

test("date と time の既定値は日数とマイクロ秒として行とバッチに埋まる", () => {
  const fields = fieldsOf({ value: "int64", day: "date", clock: "time" });
  const defaults = new Map<string, number | bigint>([
    ["day", 19_862],
    ["clock", 1_000_000n],
  ]);

  const buffer = new RowBuffer(fields, defaults);
  buffer.append({ value: 1n });
  const [, rowDay, rowClock] = buffer.take();
  assert.deepEqual(rowDay, { type: "date", values: Int32Array.of(19_862) });
  assert.deepEqual(rowClock, { type: "time", values: BigInt64Array.of(1_000_000n) });

  const { rowCount, columns } = columnsFromBatch(fields, { value: [1n, 2n] }, defaults);
  assert.equal(rowCount, 2);
  const [, batchDay, batchClock] = columns;
  assert.deepEqual(batchDay, { type: "date", values: Int32Array.of(19_862, 19_862) });
  assert.deepEqual(batchClock, {
    type: "time",
    values: BigInt64Array.of(1_000_000n, 1_000_000n),
  });
});

test("date と time の既定値はそれぞれの範囲だけを受け付け、登録用の文字列にする", () => {
  const fields = fieldsOf({ value: "int64", day: "date", clock: "time" });
  // date は i32 の整数だけを受け付ける
  assert.throws(() => {
    defaultsOf(fields, { day: 1.5 });
  }, TypeError);
  assert.throws(() => {
    defaultsOf(fields, { day: 2 ** 31 });
  }, RangeError);
  // time は bigint の i64 範囲だけを受け付ける
  assert.throws(() => {
    defaultsOf(fields, { clock: 1 });
  }, TypeError);
  assert.throws(() => {
    defaultsOf(fields, { clock: 2n ** 63n });
  }, RangeError);

  // Wasm へは 10 進表記の文字列で渡す
  const defaults = defaultsOf(fields, { day: 19_862, clock: 1_000_000n });
  assert.deepEqual(wireDefaultsOf(fields, defaults), { day: "19862", clock: "1000000" });
});

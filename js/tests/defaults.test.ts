// 既定値があるカラムを省略したときの振る舞いを確かめる。

import { assert, test } from "vite-plus/test";

import { RowBuffer, columnsFromBatch, fieldsOf } from "../src/schema.ts";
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

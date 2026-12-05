// JSON のテキストを行として取り込むテーブルの、定義の検証を確かめる単体テスト。
//
// テキストが行になることは engine.test.ts で、ストアを通した動作は Playwright の
// E2E テストで確かめる。

import { assert, test } from "vite-plus/test";

import { jsonColumnsOf } from "../src/json.ts";
import type { JsonSchema } from "../src/json.ts";

test("定義は、列挙した順の型付きのカラムの並びになる", () => {
  const columns = jsonColumnsOf({
    columns: {
      event_time: { key: "time", type: "timestampRfc3339" },
      sampled_at: { key: "ts", type: "timestampUnixMilliseconds?" },
      started_at: { key: "start", type: "timestampUnixSeconds" },
      // カラム名とキーは同じでもよく、キーは空文字列や ASCII 以外の文字でもよい
      status: { key: "status", type: "int64?" },
      ratio: { key: "", type: "float64" },
      ok: { key: "成功", type: "boolean?" },
      kind: { key: "kind", type: "string" },
    },
    payload: "payload",
  });
  assert.deepEqual(columns, [
    { name: "event_time", key: "time", type: "timestampRfc3339", nullable: false },
    { name: "sampled_at", key: "ts", type: "timestampUnixMilliseconds", nullable: true },
    { name: "started_at", key: "start", type: "timestampUnixSeconds", nullable: false },
    { name: "status", key: "status", type: "int64", nullable: true },
    { name: "ratio", key: "", type: "float64", nullable: false },
    { name: "ok", key: "成功", type: "boolean", nullable: true },
    { name: "kind", key: "kind", type: "string", nullable: false },
  ]);
  // 型付きのカラムは、なくてもよい
  assert.deepEqual(jsonColumnsOf({ columns: {}, payload: "payload" }), []);
});

/**
 * 型の検査をすり抜けた定義を作る
 *
 * JavaScript から呼び出された場合など、型に合わない値が渡された場合を確かめるために使う。
 */
function unchecked(schema: unknown): JsonSchema {
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion
  return schema as JsonSchema;
}

test("VARIANT のカラムの名前が正しくない定義は例外になる", () => {
  assert.throws(
    () => {
      jsonColumnsOf({ columns: {}, payload: "" });
    },
    RangeError,
    'invalid payload column name: expected a non-empty string, actual=""',
  );
  assert.throws(
    () => {
      jsonColumnsOf(unchecked({ columns: {}, payload: 1 }));
    },
    RangeError,
    "invalid payload column name: expected a non-empty string, actual=1",
  );
});

test("カラム名が正しくない定義は例外になる", () => {
  assert.throws(
    () => {
      jsonColumnsOf({ columns: { "": { key: "time", type: "string" } }, payload: "payload" });
    },
    RangeError,
    "invalid column name: expected a non-empty string, actual=''",
  );
  // VARIANT のカラムと同じ名前は使えない
  assert.throws(
    () => {
      jsonColumnsOf({ columns: { payload: { key: "time", type: "string" } }, payload: "payload" });
    },
    RangeError,
    'invalid column name: expected a name other than the payload column, actual="payload"',
  );
});

test("キーまたはデータ型が正しくない定義は例外になる", () => {
  assert.throws(
    () => {
      jsonColumnsOf(
        unchecked({ columns: { value: { key: 1, type: "string" } }, payload: "payload" }),
      );
    },
    TypeError,
    "invalid json key: column=value, expected a string, actual=number",
  );
  // テーブルのスキーマでは使えるが JSON から写す先としては使えないデータ型と、正しくない書き方
  for (const type of ["int32", "float32", "binary", "timestamp", "string??", "", 1]) {
    assert.throws(
      () => {
        jsonColumnsOf(unchecked({ columns: { value: { key: "path", type } }, payload: "payload" }));
      },
      TypeError,
      `invalid column type: column=value, expected one of boolean|int64|float64|string|timestampRfc3339|timestampUnixSeconds|timestampUnixMilliseconds with an optional "?" suffix, actual=${JSON.stringify(type)}`,
    );
  }
});

test("payload と型付きカラムの予約名は拒否する", () => {
  // パーティションの列名は、JSON の payload 名と型付きカラム名のどちらでも予約されている
  assert.throws(() => {
    jsonColumnsOf({ columns: {}, payload: "partition_ms" });
  }, /reserved by Ake/u);
  assert.throws(() => {
    jsonColumnsOf({
      columns: { PARTITION_START_MS: { key: "x", type: "int64" } },
      payload: "payload",
    });
  }, /reserved by Ake/u);
});

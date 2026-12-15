// JSON の読み書きが、任意の値と 64 bit の整数を変えないことを確かめる PBT。

import { fc, test } from "@fast-check/vitest";
import { assert } from "vite-plus/test";

import { parseJson, stringifyJson } from "../src/remote/json.ts";
import type { JsonValue } from "../src/remote/json.ts";

/** 読み取った値を 64 bit の整数にする */
function integerOf(value: JsonValue): bigint {
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number") {
    return BigInt(value);
  }
  throw new Error(`expected an integer: actual=${typeof value}`);
}

test.prop([fc.jsonValue()])("JSON の値は書き出して読み戻しても同じ文字列になる", (value) => {
  const text = stringifyJson(value);
  assert.equal(stringifyJson(parseJson(text)), text);
});

test.prop([fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n })])(
  "64 bit の整数は読み書きで値が変わらない",
  (value) => {
    const parsed = parseJson(stringifyJson(value));
    assert.equal(integerOf(parsed), value);
  },
);

// UUIDv7 の生成を確かめる単体テスト。

import { assert, test } from "vite-plus/test";

import { uuidV7 } from "../src/remote/uuid.ts";

test("UUIDv7 に時刻、version、variant を書く", () => {
  const now = 1_700_000_000_123;
  const value = uuidV7(now);
  // RFC 9562 の UUIDv7 は、時刻 48 bit、version 7、variant 10xx を持つ
  assert.match(value, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u);
  assert.equal(value.slice(0, 13).replaceAll("-", ""), now.toString(16).padStart(12, "0"));
  assert.equal(value, value.toLowerCase());
});

test("同じ時刻でも UUIDv7 は毎回異なる", () => {
  const now = 1_700_000_000_123;
  const first = uuidV7(now);
  const second = uuidV7(now);
  assert.notEqual(first, second);
});

test("範囲外の時刻では UUIDv7 を作らない", () => {
  assert.throws(() => {
    uuidV7(-1);
  }, RangeError);
  assert.throws(() => {
    uuidV7(Number.NaN);
  }, RangeError);
});

// 文字列を worker へ渡す形にしたときの、バイト列と値ごとの長さを確かめる。

import { assert, test } from "vite-plus/test";

import { encodeStrings } from "../src/strings.ts";

test("ASCII の文字列は UTF-16 の長さと UTF-8 の長さが一致する", () => {
  const { data, lengths } = encodeStrings(["a", "bc", ""]);
  assert.deepEqual([...data], [0x61, 0x62, 0x63]);
  assert.deepEqual([...lengths], [1, 2, 0]);
});

test("複数バイトの文字列は、値ごとの UTF-8 のバイト数になる", () => {
  const { data, lengths } = encodeStrings(["あ", "a", "😀"]);
  assert.deepEqual([...lengths], [3, 1, 4]);
  assert.equal(data.length, 8);
  assert.deepEqual([...data], [227, 129, 130, 97, 240, 159, 152, 128]);
});

test("空の並びは空のバイト列と長さの並びになる", () => {
  const { data, lengths } = encodeStrings([]);
  assert.equal(data.length, 0);
  assert.equal(lengths.length, 0);
});

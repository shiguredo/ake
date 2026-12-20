// 文字列を worker へ渡す形にしたときの、バイト列と値ごとの長さを確かめる。

import { assert, test } from "vite-plus/test";

import { encodeStrings } from "../src/strings.ts";

/** 連結したバイト列を、値ごとの長さに従って切り分け、UTF-8 として読む */
function decodeStrings(data: Uint8Array, lengths: Uint32Array): string[] {
  const decoder = new TextDecoder();
  const values: string[] = [];
  let offset = 0;
  for (const length of lengths) {
    const end = offset + length;
    assert.isAtMost(end, data.length, "値ごとの長さがバイト列の長さを超えている");
    values.push(decoder.decode(data.subarray(offset, end)));
    offset = end;
  }
  assert.equal(offset, data.length, "値ごとの長さの合計がバイト列の長さと一致する");
  return values;
}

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

test("高位サロゲートで終わる値と低位サロゲートで始まる値は、値をまたいで 1 文字にならない", () => {
  // 前の値の末尾が高位サロゲート、次の値の先頭が低位サロゲートである。
  // 連結してからエンコードすると 1 つのサロゲートペア (😀) になり、値ごとの長さと
  // バイト列が食い違う。値ごとにエンコードすると、それぞれ U+FFFD になる
  const { data, lengths } = encodeStrings(["\uD83D", "\uDE00"]);
  assert.deepEqual([...lengths], [3, 3]);
  // 期待するバイト列は U+FFFD を 2 つ並べた UTF-8 である
  assert.deepEqual([...data], [...new TextEncoder().encode("\uFFFD\uFFFD")]);
  assert.deepEqual(decodeStrings(data, lengths), ["\uFFFD", "\uFFFD"]);
});

test("通常のサロゲートペアは 1 つのコードポイントとしてエンコードする", () => {
  const { data, lengths } = encodeStrings(["😀", "a😀b"]);
  assert.deepEqual([...lengths], [4, 6]);
  assert.deepEqual(decodeStrings(data, lengths), ["😀", "a😀b"]);
});

test("孤立サロゲートを含む値は、置換文字として値ごとに復元できる", () => {
  // UTF-8 は孤立サロゲートを表せないため、TextEncoder は U+FFFD に置き換える。
  // 値の境界が崩れず、それぞれの値が個別に置換されることを確かめる
  const { data, lengths } = encodeStrings(["a\uD83Db", "\uDE00", "c\uD83D"]);
  assert.deepEqual([...lengths], [5, 3, 4]);
  assert.deepEqual(decodeStrings(data, lengths), ["a\uFFFDb", "\uFFFD", "c\uFFFD"]);
});

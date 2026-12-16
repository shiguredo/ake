// 64 bit の整数を失わない JSON の読み書きを確かめる単体テスト。
//
// Iceberg の metadata には、number で正確に表せない整数が含まれる。読み書きの
// どちらでも値が変わらないこと、壊れた入力を拒否することを確認する。

import { assert, test } from "vite-plus/test";

import { parseJson, stringifyJson } from "../src/remote/json.ts";
import type { JsonObject, JsonValue } from "../src/remote/json.ts";

/** JSON の値がオブジェクトかどうか */
function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 読み取った値がオブジェクトであることを確かめて返す */
function objectOf(value: JsonValue): JsonObject {
  if (!isJsonObject(value)) {
    throw new Error("expected a JSON object");
  }
  return value;
}

test("安全な整数の範囲を超える整数を bigint のまま読む", () => {
  // 9,007,199,254,740,993 は number にすると 9,007,199,254,740,992 になる。
  const value = objectOf(
    parseJson('{"next-row-id":9007199254740993,"small":42,"negative":-9007199254740993}'),
  );
  assert.equal(value["next-row-id"], 9_007_199_254_740_993n);
  assert.equal(value["small"], 42);
  assert.equal(value["negative"], -9_007_199_254_740_993n);
});

test("安全な整数は number として読み、負の 0 も保つ", () => {
  assert.equal(parseJson("42"), 42);
  assert.isTrue(Object.is(parseJson("-0"), -0));
});

test("文字列のエスケープと Unicode を読める", () => {
  const value = parseJson(String.raw`"a\n\t\"\u3042\ud83d\ude00"`);
  assert.equal(value, 'a\n\t"あ😀');
});

test("配列とオブジェクトの末尾のカンマを拒否する", () => {
  assert.throws(() => {
    parseJson("[1,]");
  }, SyntaxError);
  assert.throws(() => {
    parseJson('{"a":1,}');
  }, SyntaxError);
});

test("制御文字を含む文字列と壊れた数値を拒否する", () => {
  assert.throws(() => {
    parseJson('"a\u0001b"');
  }, SyntaxError);
  assert.throws(() => {
    parseJson("01");
  }, SyntaxError);
  assert.throws(() => {
    parseJson("1e");
  }, SyntaxError);
  assert.throws(() => {
    parseJson('{"a":}');
  }, SyntaxError);
  assert.throws(() => {
    parseJson("");
  }, SyntaxError);
  assert.throws(() => {
    parseJson("[1] trailing");
  }, SyntaxError);
});

test("__proto__ というキーでもプロトタイプを変えない", () => {
  const value = objectOf(parseJson('{"__proto__":{"polluted":true}}'));
  assert.isTrue(Object.hasOwn(value, "__proto__"));
  assert.isFalse(Object.hasOwn(Object.prototype, "polluted"));
});

test("bigint を引用符なしの整数として書き出す", () => {
  assert.equal(
    stringifyJson({ id: 9_007_199_254_740_993n, negative: -1n }),
    '{"id":9007199254740993,"negative":-1}',
  );
});

test("undefined のプロパティを省き、配列では null にする", () => {
  assert.equal(
    stringifyJson({ kept: 1, omitted: undefined, list: [undefined, 2] }),
    '{"kept":1,"list":[null,2]}',
  );
});

test("書き出せない値と循環参照を拒否する", () => {
  assert.throws(() => {
    stringifyJson(Number.NaN);
  }, TypeError);
  assert.throws(() => {
    stringifyJson(Number.POSITIVE_INFINITY);
  }, TypeError);
  const circular: Record<string, unknown> = {};
  circular["self"] = circular;
  assert.throws(() => {
    stringifyJson(circular);
  }, TypeError);
});

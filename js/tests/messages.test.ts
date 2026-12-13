// 末尾へのカラム追加で、既定値が要るカラムを特定できることを確かめる。
//
// 共有しているエンジンの既存の登録を広げるとき、ワーカーは NULL を許容しない追加カラムに
// 既定値があるかを `alterTable` の前に確かめる。低レベル API も同じ判定を使う。

import { assert, test } from "vite-plus/test";

import { missingDefaultsOf } from "../src/messages.ts";
import type { FieldDefinition } from "../src/schema.ts";

/** 登録済みのカラム */
const CURRENT: readonly FieldDefinition[] = [
  { name: "id", type: "int32", nullable: false },
  { name: "name", type: "string", nullable: false },
];

/** 追加するカラム */
const ADDED: readonly FieldDefinition[] = [
  { name: "note", type: "string", nullable: false },
  { name: "level", type: "int32", nullable: true },
];

test("NULL を許容しない追加カラムに既定値が無ければ、その名前を返す", () => {
  // 既定値を持たない note だけを不足として返し、NULL を許容する level は返さない
  const missing = missingDefaultsOf(CURRENT, [...CURRENT, ...ADDED], () => false);
  assert.deepEqual(missing, ["note"], `不足の判定が違う: ${JSON.stringify(missing)}`);
});

test("NULL を許容しない追加カラムに既定値があれば、不足として返さない", () => {
  // 追加する 2 つのカラムの両方に既定値があるため、不足は無い
  const missing = missingDefaultsOf(CURRENT, [...CURRENT, ...ADDED], (name) => name === "note");
  assert.deepEqual(missing, [], `不足の判定が違う: ${JSON.stringify(missing)}`);
});

test("登録済みのカラムに既定値が無くても、追加カラムでなければ不足として返さない", () => {
  // id と name は登録済みであり、既存の行はすでに値を持つ。既定値の有無を見ない
  const missing = missingDefaultsOf(CURRENT, CURRENT, () => false);
  assert.deepEqual(missing, [], `不足の判定が違う: ${JSON.stringify(missing)}`);
});

test("追加カラムが無ければ、常に不足として返さない", () => {
  const missing = missingDefaultsOf([], [], () => false);
  assert.deepEqual(missing, [], `不足の判定が違う: ${JSON.stringify(missing)}`);
});

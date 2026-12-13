// 末尾へのカラム追加で、既定値が要るカラムを特定できることを確かめる。
//
// 共有しているエンジンの既存の登録を広げるとき、ワーカーは NULL を許容しない追加カラムに
// 既定値があるかを `alterTable` の前に確かめる。低レベル API も同じ判定を使う。
//
// 既定値の有無は、必ず自身のプロパティで判定する。`toString` などの継承したプロパティを
// 既定値と取り違えると、既定値が無いのに登録を通してしまう。

import { assert, test } from "vite-plus/test";

import { jsonColumnsOf, jsonShreddedKeysOf } from "../src/json.ts";
import type { JsonSchema } from "../src/json.ts";
import {
  jsonTableSchemaDefinitionOf,
  missingDefaultsOf,
  tableSchemaDefinitionOf,
} from "../src/messages.ts";
import {
  defaultsOf,
  ensureRewritableDefaults,
  hasDefaultValue,
  mergeDefaults,
  wireDefaultsOf,
} from "../src/schema.ts";
import type { ColumnDefaults, FieldDefinition } from "../src/schema.ts";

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

/** Object.prototype と同名になるカラムの名前 */
const PROTOTYPE_NAMES = ["toString", "constructor", "__proto__"] as const;

/** Object.prototype と同名のカラムを追加する前のスキーマ */
const PROTOTYPE_CURRENT: readonly FieldDefinition[] = [
  { name: "id", type: "int32", nullable: false },
];

/** Object.prototype と同名のカラムだけを追加するスキーマ */
const PROTOTYPE_ADDED: readonly FieldDefinition[] = PROTOTYPE_NAMES.map((name) => ({
  name,
  type: "string" as const,
  nullable: false,
}));

/** Object.prototype と同名のカラムを追加したスキーマ */
const PROTOTYPE_EXTENDED: readonly FieldDefinition[] = [...PROTOTYPE_CURRENT, ...PROTOTYPE_ADDED];

/** Object.prototype と同名のカラムに明示した既定値 */
const PROTOTYPE_DEFAULTS: ColumnDefaults = {
  toString: "t",
  constructor: "c",
  ["__proto__"]: "p",
};

test("NULL を許容しない追加カラムに既定値が無ければ、その名前を返す", () => {
  // 既定値を持たない note だけを不足として返し、NULL を許容する level は返さない
  const missing = missingDefaultsOf(CURRENT, [...CURRENT, ...ADDED], () => false);
  assert.deepEqual(missing, ["note"], `不足の判定が違う: ${JSON.stringify(missing)}`);
});

test("NULL を許容しない追加カラムに既定値があれば、不足として返さない", () => {
  // NULL を許容しない note に既定値があり、NULL を許容する level は既定値を必要としない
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

test("Object.prototype と同名の追加カラムも、既定値が無ければ不足として返す", () => {
  // 既定値の対応が通常のオブジェクトだと、toString などが継承されて既定値があるように
  // 見えてしまう。自身のプロパティだけを見ることで、不足を見逃さない
  const defaults = defaultsOf(PROTOTYPE_EXTENDED);
  const missing = missingDefaultsOf(PROTOTYPE_CURRENT, PROTOTYPE_EXTENDED, (name) =>
    hasDefaultValue(defaults, name),
  );
  assert.deepEqual(
    missing,
    [...PROTOTYPE_NAMES],
    `継承したプロパティを既定値と取り違えている: ${JSON.stringify(missing)}`,
  );
});

test("Object.prototype と同名の追加カラムに明示的な既定値があれば、不足として返さない", () => {
  // __proto__ への代入は通常のオブジェクトでは無視されるため、既定値の対応は
  // プロトタイプを持たないオブジェクトで作る。3 つとも自身のプロパティとして残る
  const defaults = defaultsOf(PROTOTYPE_EXTENDED, PROTOTYPE_DEFAULTS);
  assert.isNull(Object.getPrototypeOf(defaults), "既定値の対応にプロトタイプが設定されている");
  for (const name of PROTOTYPE_NAMES) {
    assert.ok(Object.hasOwn(defaults, name), `既定値が自身のプロパティになっていない: ${name}`);
  }
  const missing = missingDefaultsOf(PROTOTYPE_CURRENT, PROTOTYPE_EXTENDED, (name) =>
    hasDefaultValue(defaults, name),
  );
  assert.deepEqual(missing, [], `明示した既定値を不足として返している: ${JSON.stringify(missing)}`);
});

test("Object.prototype と同名のカラムの既定値も、ワーカーへ送る文字列になる", () => {
  // ワーカーへ送る対応も、プロトタイプを持たないオブジェクトにして継承値の混入を防ぐ
  const wire = wireDefaultsOf(
    PROTOTYPE_EXTENDED,
    defaultsOf(PROTOTYPE_EXTENDED, PROTOTYPE_DEFAULTS),
  );
  assert.isNull(
    Object.getPrototypeOf(wire),
    "ワーカーへ送る既定値の対応にプロトタイプが設定されている",
  );
  assert.equal(wire["toString"], "t", `toString の既定値が違う: ${JSON.stringify(wire)}`);
  assert.equal(wire["constructor"], "c", `constructor の既定値が違う: ${JSON.stringify(wire)}`);
  assert.equal(wire["__proto__"], "p", `__proto__ の既定値が違う: ${JSON.stringify(wire)}`);
});

test("Object.prototype と同名のカラムの既定値を、再登録で引き継げる", () => {
  // 未公開のスキーマ変更がある間は、前に登録した既定値を引き継ぐ。__proto__ と同名の
  // カラムの既定値も、プロトタイプを持たない対応にまとめることで失わない
  const merged = mergeDefaults({ note: "previous" }, { ["__proto__"]: "p" });
  assert.equal(merged["__proto__"], "p", "__proto__ と同名のカラムの既定値が失われている");
  assert.equal(merged["note"], "previous", "以前の既定値が失われている");
  assert.isNull(
    Object.getPrototypeOf(merged),
    "引き継いだ既定値の対応にプロトタイプが設定されている",
  );
});

test("Object.prototype と同名の binary カラムに既定値が無ければ、登録を拒否しない", () => {
  // defaults[field.name] で判定すると、toString では継承した関数が見つかり、既定値が
  // あるように見えてしまう。通常のオブジェクトを渡しても、自身のプロパティだけを見て
  // 拒否しないことを確かめる
  const fields: readonly FieldDefinition[] = PROTOTYPE_NAMES.map((name) => ({
    name,
    type: "binary" as const,
    nullable: false,
  }));
  const defaults: ColumnDefaults = {};
  // 例外が起きればテストが失敗する。継承した toString を既定値と取り違えていれば、
  // binary の既定値として拒否されてしまう
  ensureRewritableDefaults(fields, defaults);
  assert.equal(
    hasDefaultValue(defaults, "toString"),
    false,
    "継承したプロパティを既定値として見ている",
  );
});

test("通常のオブジェクトを既定値の対応として渡しても、Object.prototype の継承値を既定値と見なさない", () => {
  // ワーカーを経由した既定値の対応や、呼び出し側が渡した既定値の対応は、プロトタイプを
  // 持つ通常のオブジェクトであることがある。toString、constructor、__proto__ は
  // 継承したプロパティを持つため、自身のプロパティだけを見なければ既定値があるように
  // 見えてしまう
  const defaults: ColumnDefaults = {};
  for (const name of PROTOTYPE_NAMES) {
    assert.equal(hasDefaultValue(defaults, name), false, `継承した ${name} を既定値と見ている`);
  }
  // 自身のプロパティとして持てば、値が undefined でなければ既定値として見る
  assert.equal(hasDefaultValue({ toString: "t" }, "toString"), true, "自身の既定値を見ていない");
  // 自身のプロパティでも undefined は、値を省略したのと同じ扱いにする
  assert.equal(
    hasDefaultValue({ toString: undefined }, "toString"),
    false,
    "undefined を既定値として見ている",
  );
});

test("JSON テーブルのスキーマの定義が、ワーカーと高レベル API で一致する", () => {
  // ワーカーは createJsonTable の依頼から、高レベル API は JsonSchema から、それぞれ
  // スキーマの照合に使う文字列表現を作る。2 つの実装が食い違うと、同じスキーマでも
  // 登録のたびに不一致として拒否される。共通の定義から作っていることを確かめる
  const schema: JsonSchema = {
    columns: {
      sampled_at: { key: "timestamp", type: "timestampUnixMilliseconds" },
      status: { key: "status", type: "int64?" },
    },
    payload: "payload",
    shredded: ["status"],
  };
  const columns = jsonColumnsOf(schema);
  const shredded = jsonShreddedKeysOf(schema, columns);
  const workerDefinition = tableSchemaDefinitionOf({
    type: "createJsonTable",
    name: "json_logs",
    columns,
    payload: schema.payload,
    shredded,
  });
  const highLevelDefinition = jsonTableSchemaDefinitionOf(schema);
  assert.equal(
    highLevelDefinition,
    workerDefinition,
    `JSON テーブルのスキーマの定義が一致しない: highLevel=${highLevelDefinition}, worker=${workerDefinition}`,
  );
});

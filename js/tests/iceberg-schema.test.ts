// Iceberg のスキーマへの変換を確かめる単体テスト。
//
// スキーマは Iceberg のメタデータに保存され、field ID でカラムを識別する。変換の結果が
// 変わると、過去のデータと field ID の対応が崩れるため、カラムの並びと型を固定する。

import { assert, test } from "vite-plus/test";

import { icebergSchemaForJson, icebergSchemaForTable } from "../src/iceberg/export.ts";
import {
  buildIcebergJsonSchema,
  buildIcebergSchema,
  buildNameMapping,
} from "../src/iceberg/schema.ts";
import type { Schema } from "../src/schema.ts";

/** 型の検査をすり抜けたスキーマを作る。JavaScript から呼ばれた場合を再現する */
function uncheckedSchema(value: unknown): Schema {
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion
  return value as Schema;
}

test("スカラーカラムの型は Iceberg の型になり、NULL を許容するかどうかは required で表される", () => {
  const schema = buildIcebergSchema({
    id: "int32",
    value: "float64?",
    name: "string",
    flag: "boolean",
    blob: "binary",
    small: "int64?",
    ratio: "float32",
  });
  // カラムの並びは渡した順であり、field ID は 1 から始まる
  assert.deepEqual(schema, {
    type: "struct",
    "schema-id": 0,
    fields: [
      { id: 1, name: "id", required: true, type: "int" },
      { id: 2, name: "value", required: false, type: "double" },
      { id: 3, name: "name", required: true, type: "string" },
      { id: 4, name: "flag", required: true, type: "boolean" },
      { id: 5, name: "blob", required: true, type: "binary" },
      { id: 6, name: "small", required: false, type: "long" },
      { id: 7, name: "ratio", required: true, type: "float" },
    ],
  });
});

test("対応していないカラムの型は例外になる", () => {
  assert.throws(() => {
    buildIcebergSchema(uncheckedSchema({ value: "decimal" }));
  }, /unsupported column type: type="decimal"/u);
});

test("JSON テーブルのスキーマは、型付きのカラムの後ろに VARIANT のカラムを置く", () => {
  const schema = buildIcebergJsonSchema({
    columns: {
      time: { key: "time", type: "timestampRfc3339" },
      status: { key: "status", type: "int64?" },
    },
    payload: "payload",
  });
  assert.deepEqual(schema, {
    type: "struct",
    "schema-id": 0,
    fields: [
      { id: 1, name: "time", required: true, type: "timestamptz" },
      { id: 2, name: "status", required: false, type: "long" },
      { id: 3, name: "payload", required: true, type: "variant" },
    ],
  });
});

test("パーティションのカラムは、ユーザーのカラムの後ろに field ID を続けて置く", () => {
  const scalar = icebergSchemaForTable({ id: "int32" });
  assert.deepEqual(scalar.fields.at(-1), {
    id: 2,
    name: "_ake_partition_start_ms",
    required: false,
    type: "long",
  });

  const json = icebergSchemaForJson({
    columns: { status: { key: "status", type: "int64" } },
    payload: "payload",
  });
  assert.deepEqual(json.fields.at(-1), {
    id: 3,
    name: "_ake_partition_start_ms",
    required: false,
    type: "long",
  });
});

test("名前の対応表は、field ID とカラム名の対応を JSON で表す", () => {
  const mapping: unknown = JSON.parse(
    buildNameMapping({ id: "int32", name: "string?" }, ["_ake_partition_start_ms"]),
  );
  assert.deepEqual(mapping, [
    { "field-id": 1, names: ["id"] },
    { "field-id": 2, names: ["name"] },
    { "field-id": 3, names: ["_ake_partition_start_ms"] },
  ]);
});

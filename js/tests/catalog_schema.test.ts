// カタログのスキーマからユーザーのカラム定義を取り出す判定を確かめる単体テスト。
//
// Iceberg の timestamp は UTC の instant であり、JS の timestamp として扱う。
// timestamp カラムを持つスカラーテーブルを拒否しないことを固定する。
// variant は引き続き JSON テーブルの目印として拒否する。

import { assert, test } from "vite-plus/test";

import { tableKindOfMetadata, userFieldsOfMetadata } from "../src/iceberg/catalog_schema.ts";

/** テストで使う、partition 用の合成カラム */
const PARTITION_FIELD = {
  name: "_ake_partition_start",
  id: 2,
  type: "timestamptz",
  required: false,
} as const;

/** 現在のスキーマだけを持つ、最小の metadata.json を組み立てる */
function metadataOf(fields: readonly unknown[]): Uint8Array {
  return new TextEncoder().encode(
    JSON.stringify({
      "format-version": 3,
      "current-schema-id": 0,
      // 合成カラムを含む最大の field ID と一致させる
      "last-column-id": PARTITION_FIELD.id,
      schemas: [{ "schema-id": 0, type: "struct", fields }],
    }),
  );
}

test("timestamp カラムを持つスカラーテーブルを JS のスキーマとして受け付ける", () => {
  const metadata = metadataOf([
    { name: "recorded_at", id: 1, type: "timestamptz", required: false },
    PARTITION_FIELD,
  ]);
  // Iceberg の timestamptz は UTC の instant であり、Ake の timestamp 型へ戻す
  assert.deepEqual(userFieldsOfMetadata(metadata), [
    { name: "recorded_at", id: 1, type: "timestamp", nullable: true },
  ]);
  // JSON テーブルではなく、スカラーテーブルとして扱う
  assert.equal(tableKindOfMetadata(metadata), "scalar");
});

test("date と time カラムを持つスカラーテーブルを JS のスキーマとして受け付ける", () => {
  const day = metadataOf([{ name: "day", id: 1, type: "date", required: true }, PARTITION_FIELD]);
  // Iceberg の date は日数の number として扱う
  assert.deepEqual(userFieldsOfMetadata(day), [
    { name: "day", id: 1, type: "date", nullable: false },
  ]);
  assert.equal(tableKindOfMetadata(day), "scalar");

  const clock = metadataOf([
    { name: "clock", id: 1, type: "time", required: false },
    PARTITION_FIELD,
  ]);
  // Iceberg の time は真夜中からのマイクロ秒の bigint として扱う
  assert.deepEqual(userFieldsOfMetadata(clock), [
    { name: "clock", id: 1, type: "time", nullable: true },
  ]);
  assert.equal(tableKindOfMetadata(clock), "scalar");
});

test("variant カラムを持つテーブルは引き続きスカラーテーブルとして扱わない", () => {
  const metadata = metadataOf([
    { name: "payload", id: 1, type: "variant", required: false },
    PARTITION_FIELD,
  ]);
  // JSON 固有の型を含むため、スカラーテーブルのユーザーカラムとしては返さない
  assert.isUndefined(userFieldsOfMetadata(metadata));
  // JSON テーブルとして判定する
  assert.equal(tableKindOfMetadata(metadata), "json");
});

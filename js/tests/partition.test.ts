// 複数フィールドのパーティションの指定の検証。
//
// 単一の指定と配列の両方を受け付け、時間 transform のフィールドは 1 つまでであること、
// 重複したフィールドを拒否することを固定する。partition spec に書くフィールド名は、
// Rust 側と同じ規則で一意にする。

import { assert, test } from "vite-plus/test";

import {
  isSamePartitionDefinition,
  isSingleTimePartition,
  normalizePartition,
  partitionFieldNames,
  validatePartition,
} from "../src/partition.ts";
import type { FieldDefinition } from "../src/schema.ts";

/** テストで使うスキーマ。kind は Int64 で、label は String である */
const FIELDS: readonly FieldDefinition[] = [
  { name: "kind", type: "int64", nullable: false },
  { name: "label", type: "string", nullable: false },
];

test("パーティションの指定は、単一でも配列でも受け付ける", () => {
  // 省略した場合は、受け付けた時刻の 1 時間ごとになる
  assert.deepEqual(normalizePartition(), [{ transform: "hour" }]);
  assert.deepEqual(normalizePartition("day"), [{ transform: "day" }]);
  // 単一の指定は、1 フィールドの spec になる
  assert.deepEqual(normalizePartition({ column: "kind", transform: "identity" }), [
    { column: "kind", transform: "identity" },
  ]);
  // 配列は、並び順のまま複数フィールドの spec になる
  const composite = [{ transform: "hour" }, { column: "kind", transform: "identity" }] as const;
  assert.deepEqual(normalizePartition(composite), composite);
  // 空の配列は受け付けない
  assert.throws(() => {
    normalizePartition([]);
  }, /requires at least one field/u);

  // 検証も単一と配列の両方を受け付ける
  validatePartition("hour", FIELDS);
  validatePartition(composite, FIELDS);
  // 複合キーでも、時間 transform のフィールドは 1 つまでである
  assert.throws(() => {
    validatePartition([{ transform: "hour" }, { transform: "day" }], FIELDS);
  }, /at most one time transform/u);
  // 同じソースと同じ transform の組は、フィールド名が重複するため拒否する
  assert.throws(() => {
    validatePartition(
      [
        { column: "kind", transform: "identity" },
        { column: "kind", transform: "identity" },
      ],
      FIELDS,
    );
  }, /duplicate field/u);
  // 値を transform するフィールドのソースは、それぞれの型で検証する
  assert.throws(() => {
    validatePartition(
      [{ transform: "hour" }, { column: "label", transform: "bucket[16]" }],
      FIELDS,
    );
  }, /must be int64/u);
});

test("パーティションのフィールド名は、spec の中で一意にする", () => {
  // 単一フィールドでは、ソースのカラム名に transform の接尾辞を付けた名前になる
  assert.deepEqual(partitionFieldNames([{ column: "kind", transform: "identity" }]), ["kind"]);
  assert.deepEqual(partitionFieldNames([{ column: "kind", transform: "bucket[16]" }]), [
    "kind_bucket",
  ]);
  // 時間 transform のフィールド名は空文字列になる。名前は metadata.json で
  // `_ake_partition_start` に置き換わる
  assert.deepEqual(partitionFieldNames([{ transform: "hour" }]), [""]);
  // 名前が重複した場合は、transform の名前を付けて区別する
  assert.deepEqual(
    partitionFieldNames([
      { column: "kind", transform: "bucket[16]" },
      { column: "kind", transform: "bucket[8]" },
    ]),
    ["kind_bucket", "kind_bucket_bucket_8"],
  );
});

test("単一の時間 transform の spec だけが、リテンションを適用できる", () => {
  assert.isTrue(isSingleTimePartition("hour"));
  assert.isTrue(isSingleTimePartition([{ transform: "day" }]));
  assert.isFalse(isSingleTimePartition([{ transform: "hour" }, { transform: "day" }]));
  assert.isFalse(isSingleTimePartition({ column: "kind", transform: "identity" }));
  assert.isFalse(
    isSingleTimePartition([{ transform: "hour" }, { column: "kind", transform: "identity" }]),
  );
});

test("パーティションの指定の比較は、フィールドの並び順も見る", () => {
  const left = [{ transform: "hour" }, { column: "kind", transform: "identity" }] as const;
  const right = [{ column: "kind", transform: "identity" }, { transform: "hour" }] as const;
  assert.isTrue(isSamePartitionDefinition(left, [...left]));
  // 並び順が違えば別の spec である
  assert.isFalse(isSamePartitionDefinition(left, right));
  assert.isFalse(isSamePartitionDefinition([{ transform: "hour" }], []));
});

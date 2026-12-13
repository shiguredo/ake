// 複数フィールドのパーティションの指定の検証。
//
// 単一の指定と配列の両方を受け付け、時間 transform のフィールドは 1 つまでであること、
// 重複したフィールドを拒否することを固定する。partition spec に書くフィールド名は、
// Rust 側と同じ規則で一意にする。

import { assert, test } from "vite-plus/test";

import { expectedPartitionSpecs } from "../src/iceberg/catalog_schema.ts";
import type { PartitionInput, PartitionSpec } from "../src/index.ts";
import {
  isSamePartitionDefinition,
  isSingleTimePartition,
  normalizePartition,
  partitionFieldName,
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

test("パーティションのフィールド名は field ID から作り、Avro の識別子規則を満たす", () => {
  // 名前はユーザーのカラム名ではなく field ID だけで決まる
  assert.equal(partitionFieldName(1000), "_ake_partition_1000");
  assert.equal(partitionFieldName(1001), "_ake_partition_1001");

  // 非 ASCII やハイフンを含むカラム名でも、manifest に書く名前は Avro の識別子規則を満たす
  const fields: readonly FieldDefinition[] = [
    { name: "あ-a", type: "string", nullable: false },
    { name: "id", type: "int64", nullable: false },
  ];
  const specs = expectedPartitionSpecs(
    [
      [{ column: "あ-a", transform: "identity" }],
      [
        { column: "あ-a", transform: "identity" },
        { column: "id", transform: "bucket[16]" },
      ],
    ],
    fields,
  );
  assert.deepEqual(specs[0], [
    { sourceId: 1, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" },
  ]);
  // 同じソースと transform の組は、履歴を通して同じ field ID と名前を再利用する
  assert.deepEqual(specs[1], [
    { sourceId: 1, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" },
    { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "bucket[16]" },
  ]);
  for (const spec of specs) {
    for (const field of spec) {
      assert.match(
        field.name,
        /^[A-Za-z_][A-Za-z0-9_]*$/u,
        `Avro の識別子として不正な名前になった: name=${field.name}`,
      );
    }
  }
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

test("公開エントリから、パーティションの指定の型を利用できる", () => {
  // 公開 API の型エクスポートに PartitionSpec と PartitionInput が含まれていることを、
  // 実際に型を付けて確かめる
  const input: PartitionInput = { column: "kind", transform: "identity" };
  const spec: PartitionSpec = [input, "hour"];
  assert.deepEqual(normalizePartition(spec), [input, { transform: "hour" }]);
});

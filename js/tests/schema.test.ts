// schema モジュールの検証 (エラーパスと境界値) を確かめる単体テスト。
//
// 正しい入力が追加した内容のまま変換されることは、schema.prop.ts で確かめる。

import { assert, test } from "vite-plus/test";

import { RowBuffer, columnsFromBatch, fieldsOf, validateName } from "../src/schema.ts";
import type { FieldDefinition, Schema } from "../src/schema.ts";

/** INT32 と INT64 のカラムを 1 つずつ持つスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "count", type: "int32", nullable: false },
  { name: "sequence", type: "int64", nullable: false },
];

/** NULL を許容するカラムと許容しないカラムを 1 つずつ持つスキーマ */
const NULLABLE_FIELDS: readonly FieldDefinition[] = [
  { name: "sequence", type: "int64", nullable: false },
  { name: "rtt", type: "float64", nullable: true },
];

test("ファイル名として安全でない名前は拒否される", () => {
  for (const name of ["", "a/b", "..", "a b", "日本語", "x".repeat(65)]) {
    assert.throws(
      () => {
        validateName("table name", name);
      },
      RangeError,
      "invalid table name",
      `名前 ${JSON.stringify(name)} が受理された`,
    );
  }
  // 上限ちょうどの 64 文字は使える
  validateName("table name", "x".repeat(64));
});

test("カラムのないスキーマと未定義のデータ型は拒否される", () => {
  assert.throws(
    () => {
      fieldsOf({});
    },
    RangeError,
    "expected at least one column",
  );
  assert.throws(
    () => {
      // JavaScript から呼び出された場合など、型の検査をすり抜けた値を想定する
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion
      fieldsOf({ value: "uint64" } as unknown as Schema);
    },
    TypeError,
    "invalid column type",
  );
});

test("INT32 は範囲の両端を受け付け、範囲外と小数を拒否する", () => {
  const buffer = new RowBuffer(FIELDS);
  buffer.append({ count: -2_147_483_648, sequence: 0n });
  buffer.append({ count: 2_147_483_647, sequence: 0n });
  assert.equal(buffer.rowCount, 2);

  for (const count of [-2_147_483_649, 2_147_483_648, 0.5, Number.NaN]) {
    assert.throws(
      () => {
        buffer.append({ count, sequence: 0n });
      },
      Error,
      "column=count",
      `値 ${count} が受理された`,
    );
  }
  assert.equal(buffer.rowCount, 2, "拒否した行が追加されている");
});

test("INT64 は bigint だけを受け付け、number からの暗黙の変換を行わない", () => {
  const buffer = new RowBuffer(FIELDS);
  buffer.append({ count: 0, sequence: -(2n ** 63n) });
  buffer.append({ count: 0, sequence: 2n ** 63n - 1n });

  assert.throws(
    () => {
      buffer.append({ count: 0, sequence: 1 });
    },
    TypeError,
    "expected bigint, actual=number",
  );
  assert.throws(
    () => {
      buffer.append({ count: 0, sequence: 2n ** 63n });
    },
    RangeError,
    "value out of range",
  );
  assert.equal(buffer.rowCount, 2, "拒否した行が追加されている");
});

test("後ろのカラムの値が不正な行は、前のカラムも含めて追加されない", () => {
  const buffer = new RowBuffer(FIELDS);
  buffer.append({ count: 1, sequence: 1n });
  assert.throws(() => {
    buffer.append({ count: 2, sequence: "2" });
  }, TypeError);

  // 先頭のカラムだけが 2 行になっていないことを、取り出した内容で確かめる
  const columns = buffer.take();
  assert.deepEqual(columns, [
    { type: "int32", values: Int32Array.of(1) },
    { type: "int64", values: BigInt64Array.of(1n) },
  ]);
  assert.equal(buffer.rowCount, 0, "取り出した後もバッファに行が残っている");
});

test("行数の揃っていないバッチと、型の合わない配列は拒否される", () => {
  assert.throws(
    () => {
      columnsFromBatch(FIELDS, {
        count: Int32Array.of(1, 2),
        sequence: BigInt64Array.of(1n),
      });
    },
    RangeError,
    "row count mismatch: column=sequence, expected=2, actual=1",
  );
  assert.throws(
    () => {
      columnsFromBatch(FIELDS, {
        count: Float64Array.of(1),
        sequence: BigInt64Array.of(1n),
      });
    },
    TypeError,
    "expected Int32Array, actual=Float64Array",
  );
});

test("NULL を許容しないカラムの null と省略は拒否される", () => {
  const buffer = new RowBuffer(NULLABLE_FIELDS);
  assert.throws(
    () => {
      buffer.append({ rtt: 0.5 });
    },
    TypeError,
    "column=sequence, type=int64, expected bigint, actual=undefined",
  );
  assert.throws(
    () => {
      // oxlint-disable-next-line unicorn/no-null -- null が拒否されることを確かめる
      buffer.append({ sequence: null, rtt: 0.5 });
    },
    TypeError,
    "expected bigint, actual=null",
  );
  assert.equal(buffer.rowCount, 0, "拒否した行が追加されている");
});

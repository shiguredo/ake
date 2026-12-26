// schema モジュールの検証 (エラーパスと境界値) を確かめる単体テスト。
//
// 正しい入力が追加した内容のまま変換されることは、schema.prop.ts で確かめる。

import { assert, test } from "vite-plus/test";

import {
  RowBuffer,
  columnsFromBatch,
  fieldsOf,
  isValidFieldId,
  registrationFieldsOf,
  resolvedFieldsOf,
  validateName,
} from "../src/schema.ts";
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

/** すべてのデータ型を、NULL を許容するカラムとして並べたスキーマ */
const NULLABLE_ALL_FIELDS: readonly FieldDefinition[] = [
  { name: "flag", type: "boolean", nullable: true },
  { name: "count", type: "int32", nullable: true },
  { name: "sequence", type: "int64", nullable: true },
  { name: "recorded_at", type: "timestamp", nullable: true },
  { name: "ratio", type: "float32", nullable: true },
  { name: "rtt", type: "float64", nullable: true },
  { name: "blob", type: "binary", nullable: true },
  { name: "label", type: "string", nullable: true },
];

test("Iceberg の field ID は予約範囲の直前までの正の整数に限る", () => {
  assert.isTrue(isValidFieldId(1));
  assert.isTrue(isValidFieldId(2_147_483_447));
  for (const id of [0, -1, 1.5, "1", 2_147_483_448, 2_147_483_647]) {
    assert.isFalse(isValidFieldId(id), `不正な field ID を受理した: id=${JSON.stringify(id)}`);
  }
});

test("保存済みの列の順序と ID を守り、未採番の末尾追加は登録時だけ認める", () => {
  // 列順からの採番と区別するため、保存済みの ID は昇順にしない。
  const ids = {
    fields: [
      { name: "count", id: 42 },
      { name: "sequence", id: 7 },
    ],
    partitionColumnId: 20,
  };
  const extended = [...FIELDS, ...fieldsOf({ label: "string?" })];
  assert.deepEqual(
    registrationFieldsOf(extended, ids).map((field) => field.id),
    [42, 7, undefined],
  );
  assert.throws(
    () => {
      resolvedFieldsOf(extended, ids);
    },
    RangeError,
    /expected=2, actual=3/u,
  );
  assert.throws(
    () => {
      registrationFieldsOf(FIELDS.toReversed(), ids);
    },
    RangeError,
    /index=0, expected=count, actual=sequence/u,
  );
  assert.throws(
    () => {
      resolvedFieldsOf([{ name: "count" }, { name: "sequence", id: 2 }], ids);
    },
    RangeError,
    /name=sequence, expected=7, actual=2/u,
  );
});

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

test("Ake が予約しているカラム名と同じ名前のカラムは拒否される", () => {
  // Ake は保存したデータの一部を内部の情報から復元するため、
  // 同名のカラムがあるとユーザーの値と衝突する。
  for (const name of [
    "partition_ms",
    "partition_start_ms",
    "PARTITION_START_MS",
    "_ake_partition_start",
    "_row_id",
    "_last_updated_sequence_number",
    "_ROW_ID",
  ]) {
    const schema: Schema = { [name]: "int64" };
    assert.throws(
      () => {
        fieldsOf(schema);
      },
      RangeError,
      "reserved by Ake",
      `カラム名 ${JSON.stringify(name)} が受理された`,
    );
  }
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

test("TIMESTAMP は UTC のマイクロ秒を bigint で受け付け、i64 の範囲外と number を拒否する", () => {
  const fields: readonly FieldDefinition[] = [
    { name: "observed_at", type: "timestamp", nullable: false },
  ];
  const buffer = new RowBuffer(fields);
  buffer.append({ observed_at: -(2n ** 63n) });
  buffer.append({ observed_at: 2n ** 63n - 1n });

  assert.throws(
    () => {
      buffer.append({ observed_at: 1 });
    },
    TypeError,
    "column=observed_at, type=timestamp, expected bigint, actual=number",
  );
  assert.throws(
    () => {
      buffer.append({ observed_at: 2n ** 63n });
    },
    RangeError,
    "value out of range",
  );
  assert.equal(buffer.rowCount, 2, "拒否した行が追加されている");

  // バッチでは BigInt64Array を受け付け、別の型付き配列は拒否する
  assert.deepEqual(columnsFromBatch(fields, { observed_at: BigInt64Array.of(1n, -1n) }), {
    rowCount: 2,
    columns: [{ type: "timestamp", values: BigInt64Array.of(1n, -1n) }],
  });
  assert.throws(
    () => {
      columnsFromBatch(fields, { observed_at: Float64Array.of(1) });
    },
    TypeError,
    "expected BigInt64Array, actual=Float64Array",
  );
});

test("DATE は日数を number で、TIME はマイクロ秒を bigint で受け付け、範囲外を拒否する", () => {
  const fields: readonly FieldDefinition[] = [
    { name: "day", type: "date", nullable: false },
    { name: "clock", type: "time", nullable: false },
  ];
  const buffer = new RowBuffer(fields);
  buffer.append({ day: -2_147_483_648, clock: -(2n ** 63n) });
  buffer.append({ day: 2_147_483_647, clock: 2n ** 63n - 1n });
  assert.equal(buffer.rowCount, 2);

  assert.throws(
    () => {
      buffer.append({ day: 0.5, clock: 0n });
    },
    TypeError,
    "column=day, type=date, expected an integer number, actual=number",
  );
  assert.throws(
    () => {
      buffer.append({ day: 2_147_483_648, clock: 0n });
    },
    RangeError,
    "value out of range",
  );
  assert.throws(
    () => {
      buffer.append({ day: 0, clock: 1 });
    },
    TypeError,
    "column=clock, type=time, expected bigint, actual=number",
  );
  assert.throws(
    () => {
      buffer.append({ day: 0, clock: 2n ** 63n });
    },
    RangeError,
    "value out of range",
  );
  assert.equal(buffer.rowCount, 2, "拒否した行が追加されている");

  // バッチでは date に Int32Array、time に BigInt64Array を受け付ける
  assert.deepEqual(
    columnsFromBatch(fields, {
      day: Int32Array.of(1, -1),
      clock: BigInt64Array.of(1n, -1n),
    }),
    {
      rowCount: 2,
      columns: [
        { type: "date", values: Int32Array.of(1, -1) },
        { type: "time", values: BigInt64Array.of(1n, -1n) },
      ],
    },
  );
  assert.throws(
    () => {
      columnsFromBatch(fields, { day: BigInt64Array.of(1n), clock: BigInt64Array.of(1n) });
    },
    TypeError,
    "expected Int32Array, actual=BigInt64Array",
  );
  assert.throws(
    () => {
      columnsFromBatch(fields, { day: Int32Array.of(1), clock: Float64Array.of(1) });
    },
    TypeError,
    "expected BigInt64Array, actual=Float64Array",
  );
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

test("NULL を許容するカラムでも、NULL の行がなければ有効フラグを省略する", () => {
  const buffer = new RowBuffer(NULLABLE_ALL_FIELDS);
  // true と false、正の値と負の値、32 bit で丸められる値を入れる
  buffer.append({
    flag: true,
    count: 7,
    sequence: 8n,
    recorded_at: 1_000_000n,
    ratio: 0.1,
    rtt: 0.1,
    blob: Uint8Array.of(1, 2),
    label: "first",
  });
  buffer.append({
    flag: false,
    count: -7,
    sequence: -8n,
    recorded_at: -1_000_000n,
    ratio: -2.5,
    rtt: -0.1,
    blob: Uint8Array.of(),
    label: "",
  });

  const columns = buffer.take();
  // 有効フラグがなくても、エンジンは全行有効として扱う
  for (const column of columns) {
    assert.isUndefined(
      column.validity,
      `カラム ${column.type} に NULL の行がないのに有効フラグが付いている`,
    );
  }
  assert.deepEqual(columns, [
    { type: "boolean", values: Uint8Array.of(1, 0) },
    { type: "int32", values: Int32Array.of(7, -7) },
    { type: "int64", values: BigInt64Array.of(8n, -8n) },
    { type: "timestamp", values: BigInt64Array.of(1_000_000n, -1_000_000n) },
    { type: "float32", values: Float32Array.of(0.1, -2.5) },
    { type: "float64", values: Float64Array.of(0.1, -0.1) },
    { type: "binary", values: [Uint8Array.of(1, 2), Uint8Array.of()] },
    { type: "string", values: ["first", ""] },
  ]);
});

test("NULL の行があるカラムには有効フラグが付き、NULL の行には仮の値が入る", () => {
  const buffer = new RowBuffer(NULLABLE_ALL_FIELDS);
  buffer.append({
    flag: true,
    count: 1,
    sequence: 2n,
    recorded_at: 3_000_000n,
    ratio: 3.5,
    rtt: 4.5,
    blob: Uint8Array.of(5),
    label: "x",
  });
  // すべてのカラムを省略した行は、すべて NULL になる
  buffer.append({});
  buffer.append({
    flag: false,
    count: -1,
    sequence: -2n,
    recorded_at: -3_000_000n,
    ratio: -3.5,
    rtt: -4.5,
    blob: Uint8Array.of(6),
    label: "y",
  });

  // NULL の行の値は、保存されない仮の値 (0、0n、空文字列、空のバイト列) になる
  assert.deepEqual(buffer.take(), [
    { type: "boolean", values: Uint8Array.of(1, 0, 0), validity: Uint8Array.of(1, 0, 1) },
    { type: "int32", values: Int32Array.of(1, 0, -1), validity: Uint8Array.of(1, 0, 1) },
    { type: "int64", values: BigInt64Array.of(2n, 0n, -2n), validity: Uint8Array.of(1, 0, 1) },
    {
      type: "timestamp",
      values: BigInt64Array.of(3_000_000n, 0n, -3_000_000n),
      validity: Uint8Array.of(1, 0, 1),
    },
    { type: "float32", values: Float32Array.of(3.5, 0, -3.5), validity: Uint8Array.of(1, 0, 1) },
    { type: "float64", values: Float64Array.of(4.5, 0, -4.5), validity: Uint8Array.of(1, 0, 1) },
    {
      type: "binary",
      values: [Uint8Array.of(5), Uint8Array.of(), Uint8Array.of(6)],
      validity: Uint8Array.of(1, 0, 1),
    },
    { type: "string", values: ["x", "", "y"], validity: Uint8Array.of(1, 0, 1) },
  ]);
});

test("行の継承プロパティと列挙できないプロパティは読まない", () => {
  const buffer = new RowBuffer(NULLABLE_FIELDS);

  // プロトタイプ上にある値は、自身のプロパティではないため読まない
  const fromPrototype: Record<string, unknown> = { sequence: 1n };
  Object.setPrototypeOf(fromPrototype, { rtt: 1.5 });
  buffer.append(fromPrototype);

  // 列挙できない自身のプロパティも読まない
  const nonEnumerable: Record<string, unknown> = { sequence: 2n };
  Object.defineProperty(nonEnumerable, "rtt", { value: 2.5, enumerable: false });
  buffer.append(nonEnumerable);

  // スキーマにないキーは無視する
  buffer.append({ sequence: 3n, rtt: 3.5, unknown: 4 });

  assert.deepEqual(buffer.take(), [
    { type: "int64", values: BigInt64Array.of(1n, 2n, 3n) },
    // 継承プロパティと列挙できないプロパティは NULL として扱う
    { type: "float64", values: Float64Array.of(0, 0, 3.5), validity: Uint8Array.of(0, 0, 1) },
  ]);
});

test("NULL を許容しないカラムの欠落は、継承プロパティや列挙できないプロパティでは補えない", () => {
  const buffer = new RowBuffer(NULLABLE_FIELDS);

  const fromPrototype: Record<string, unknown> = { rtt: 1.5 };
  Object.setPrototypeOf(fromPrototype, { sequence: 1n });
  assert.throws(
    () => {
      buffer.append(fromPrototype);
    },
    TypeError,
    "column=sequence, type=int64, expected bigint, actual=undefined",
  );

  const nonEnumerable: Record<string, unknown> = { rtt: 1.5 };
  Object.defineProperty(nonEnumerable, "sequence", { value: 1n, enumerable: false });
  assert.throws(
    () => {
      buffer.append(nonEnumerable);
    },
    TypeError,
    "column=sequence, type=int64, expected bigint, actual=undefined",
  );

  assert.equal(buffer.rowCount, 0, "拒否した行が追加されている");
});

test("検証に失敗した行は、キーの順に検証しても 1 行も追加しない", () => {
  const buffer = new RowBuffer(NULLABLE_FIELDS);
  buffer.append({ sequence: 1n, rtt: 1.5 });

  // 先にキー rtt を検証し、後ろのキー sequence で失敗する
  assert.throws(
    () => {
      buffer.append({ rtt: 2.5, sequence: "2" });
    },
    TypeError,
    "column=sequence, type=int64, expected bigint, actual=string",
  );
  // 検証の途中で失敗しても、先に検証した rtt はどのカラムにも追加されない
  assert.throws(
    () => {
      buffer.append({ rtt: 3.5 });
    },
    TypeError,
    "column=sequence, type=int64, expected bigint, actual=undefined",
  );
  assert.equal(buffer.rowCount, 1, "拒否した行が追加されている");

  // 失敗した行の rtt が作業領域に残っていないことを、次に追加した行が NULL になることで確かめる
  buffer.append({ sequence: 4n });
  assert.deepEqual(buffer.take(), [
    { type: "int64", values: BigInt64Array.of(1n, 4n) },
    { type: "float64", values: Float64Array.of(1.5, 0), validity: Uint8Array.of(1, 0) },
  ]);
});

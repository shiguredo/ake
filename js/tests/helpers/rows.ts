// Property-Based Testing で共有する、スキーマと行の生成、およびカラム単位のデータから
// 行への復元を定義する。

import { fc } from "@fast-check/vitest";

import type {
  ColumnData,
  ColumnType,
  FieldDefinition,
  Schema,
  ValueType,
} from "../../src/schema.ts";

/** 行の中の値。NULL は undefined で表す */
export type Cell = boolean | number | bigint | string | Uint8Array | undefined;

/** NULL ではない値 */
export type Value = Exclude<Cell, undefined>;

/** 行の中での NULL の書き方 (null を書く・undefined を書く・プロパティごと省略する) */
export type NullStyle = "null" | "undefined" | "omitted";

/** 生成した値。値そのものか、NULL の書き方を持つ */
export type GeneratedCell =
  | { readonly kind: "value"; readonly value: Value }
  | { readonly kind: "null"; readonly style: NullStyle };

/** 生成した 1 行。カラムの並びの順に値を持つ */
export type GeneratedRow = readonly GeneratedCell[];

/** すべてのデータ型 */
const VALUE_TYPES: readonly ValueType[] = [
  "boolean",
  "int32",
  "int64",
  "timestamp",
  "date",
  "time",
  "float32",
  "float64",
  "binary",
  "string",
];

/**
 * カラム名の先頭に付ける文字列
 *
 * カラム名はファイル名にならないため、空白・記号・ASCII 以外の文字も使える。
 */
const NAME_PREFIXES: readonly string[] = ["column", "列", "a b.c"];

/** NULL を許容するカラムで、値が NULL になる割合の重み (値あり・NULL) */
const NULL_WEIGHTS = { value: 3, null: 1 };

/** 行が 1 つもない並びを生成する割合の重み (行なし・行あり) */
const EMPTY_WEIGHTS = { empty: 1, filled: 9 };

/**
 * カラムの並びを生成する
 *
 * カラム数は 1 から 6 とし、すべてのデータ型と、NULL を許容するかどうかの両方を混ぜる。
 */
export const fieldsArbitrary: fc.Arbitrary<FieldDefinition[]> = fc
  .array(
    fc.record({
      prefix: fc.constantFrom(...NAME_PREFIXES),
      type: fc.constantFrom(...VALUE_TYPES),
      nullable: fc.boolean(),
    }),
    { minLength: 1, maxLength: 6 },
  )
  .map((columns) =>
    // 名前が重複しないよう、位置を付ける
    columns.map((column, index) => ({
      name: `${column.prefix}_${index}`,
      type: column.type,
      nullable: column.nullable,
    })),
  );

/**
 * 文字列の値を生成する
 *
 * asciiOnly が false の場合は、複数バイトになる文字、サロゲートペア、対になっていない
 * サロゲートを含める。
 */
function stringArbitrary(asciiOnly: boolean): fc.Arbitrary<string> {
  if (asciiOnly) {
    return fc.string({ unit: "binary-ascii", maxLength: 20 });
  }
  return fc.oneof(
    fc.string({ unit: "binary", maxLength: 20 }),
    fc.string({ unit: "grapheme", maxLength: 8 }),
    fc.constantFrom("データ", "\u{1F600}", "\uD800", "a\uDFFFb"),
  );
}

/** 指定したデータ型の、NULL ではない値を生成する */
function valueArbitrary(type: ValueType, asciiOnly: boolean): fc.Arbitrary<Value> {
  switch (type) {
    case "boolean": {
      return fc.boolean();
    }
    case "int32": {
      return fc.integer({ min: -2_147_483_648, max: 2_147_483_647 });
    }
    case "int64":
    case "timestamp": {
      return fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n });
    }
    case "date": {
      return fc.integer({ min: -2_147_483_648, max: 2_147_483_647 });
    }
    case "time": {
      return fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n });
    }
    case "float32": {
      // 32 bit で表せる値だけを生成する。NaN、符号付きのゼロ、無限大を含む
      return fc.float();
    }
    case "float64": {
      return fc.double();
    }
    case "binary": {
      return fc.uint8Array({ maxLength: 40 });
    }
    case "string": {
      return stringArbitrary(asciiOnly);
    }
  }
}

/** 行の生成の設定 */
export interface RowsConstraints {
  /** 文字列を ASCII の文字だけにするかどうか */
  readonly asciiOnly: boolean;
  /**
   * NULL を許容するカラムで NULL を生成するかどうか
   *
   * 行ごとに NULL を選ぶだけでは、行数が増えると「NULL を許容するが NULL のないカラム」が
   * ほとんど現れなくなるため、ケース単位で NULL を生成しない場合を作れるようにしている。
   */
  readonly allowNull: boolean;
  /** 行数の上限 */
  readonly maxRows: number;
}

/** カラム 1 つ分の値を生成する。NULL を許容するカラムでは、NULL とその書き方も生成する */
function cellArbitrary(
  field: FieldDefinition,
  constraints: RowsConstraints,
): fc.Arbitrary<GeneratedCell> {
  const value = valueArbitrary(field.type, constraints.asciiOnly).map(
    (generated): GeneratedCell => ({ kind: "value", value: generated }),
  );
  if (!field.nullable || !constraints.allowNull) {
    return value;
  }
  const missing = fc
    .constantFrom<NullStyle>("null", "undefined", "omitted")
    .map((style): GeneratedCell => ({ kind: "null", style }));
  return fc.oneof(
    { weight: NULL_WEIGHTS.value, arbitrary: value },
    { weight: NULL_WEIGHTS.null, arbitrary: missing },
  );
}

/**
 * カラムの並びに合う行の並びを生成する
 *
 * 行が 1 つもない並びも、一定の割合で生成する。
 */
export function rowsArbitrary(
  fields: readonly FieldDefinition[],
  constraints: RowsConstraints,
): fc.Arbitrary<GeneratedRow[]> {
  const row = fc.tuple(...fields.map((field) => cellArbitrary(field, constraints)));
  return fc.oneof(
    { weight: EMPTY_WEIGHTS.empty, arbitrary: fc.constant<GeneratedRow[]>([]) },
    { weight: EMPTY_WEIGHTS.filled, arbitrary: fc.array(row, { maxLength: constraints.maxRows }) },
  );
}

/** カラムの並びを、スキーマの表記 (NULL を許容するデータ型は末尾に ? を付ける) にする */
export function schemaOf(fields: readonly FieldDefinition[]): Schema {
  const entries = fields.map((field): [string, ColumnType] => [
    field.name,
    field.nullable ? `${field.type}?` : field.type,
  ]);
  return Object.fromEntries(entries);
}

/** 生成した値から、行の中の値 (NULL は undefined) を求める */
export function cellOf(generated: GeneratedCell): Cell {
  return generated.kind === "value" ? generated.value : undefined;
}

/** 生成した 1 行を、行単位の追加へ渡すオブジェクトにする */
export function rowObjectOf(
  fields: readonly FieldDefinition[],
  row: GeneratedRow,
): Record<string, unknown> {
  const object: Record<string, unknown> = {};
  for (const [index, field] of fields.entries()) {
    const generated = row[index];
    if (generated?.kind === "value") {
      object[field.name] = generated.value;
    } else if (generated?.style === "null") {
      // oxlint-disable-next-line unicorn/no-null -- null を NULL として渡す
      object[field.name] = null;
    } else if (generated?.style === "undefined") {
      object[field.name] = undefined;
    }
    // omitted の場合は、プロパティごと書かない
  }
  return object;
}

/** 値の並びを、データ型に対応する型付き配列にする。型付き配列のないデータ型は undefined を返す */
function typedArrayOf(
  type: ValueType,
  values: readonly Cell[],
): Int32Array | BigInt64Array | Float32Array | Float64Array | undefined {
  const numbers = values.filter((value) => typeof value === "number");
  switch (type) {
    case "int32": {
      return Int32Array.from(numbers);
    }
    case "date": {
      return Int32Array.from(numbers);
    }
    case "int64":
    case "timestamp": {
      return BigInt64Array.from(values.filter((value) => typeof value === "bigint"));
    }
    case "time": {
      return BigInt64Array.from(values.filter((value) => typeof value === "bigint"));
    }
    case "float32": {
      return Float32Array.from(numbers);
    }
    case "float64": {
      return Float64Array.from(numbers);
    }
    case "boolean":
    case "binary":
    case "string": {
      return undefined;
    }
  }
}

/**
 * 生成した行の並びを、カラム単位の追加へ渡すバッチにする
 *
 * NULL を許容しない数値のカラムは、型付き配列で渡す。NULL を許容する数値のカラムは、
 * NULL がなく preferTyped が true の場合に型付き配列で、それ以外は配列で渡す。
 * 配列の中の NULL は、行ごとの書き方に従って null または undefined にする。
 */
export function batchOf(
  fields: readonly FieldDefinition[],
  rows: readonly GeneratedRow[],
  preferTyped: boolean,
): Record<string, unknown> {
  const batch: Record<string, unknown> = {};
  for (const [index, field] of fields.entries()) {
    const column = rows.map((row) => row[index]);
    const hasNull = column.some((generated) => generated?.kind !== "value");
    const typed =
      !field.nullable || (preferTyped && !hasNull)
        ? typedArrayOf(
            field.type,
            column.map((generated) => (generated === undefined ? undefined : cellOf(generated))),
          )
        : undefined;
    batch[field.name] =
      typed ??
      column.map((generated) => {
        if (generated?.kind === "value") {
          return generated.value;
        }
        // oxlint-disable-next-line unicorn/no-null -- null を NULL として渡す
        return generated?.style === "null" ? null : undefined;
      });
  }
  return batch;
}

/** カラム単位のデータを、行ごとの値の並びへ戻す。NULL の行は undefined にする */
export function cellsOf(column: ColumnData): Cell[] {
  const { validity } = column;
  const valid = (index: number): boolean => validity === undefined || validity[index] !== 0;
  switch (column.type) {
    case "boolean": {
      return Array.from(column.values, (value, index) => (valid(index) ? value !== 0 : undefined));
    }
    case "int32":
    case "float32":
    case "float64": {
      return Array.from(column.values, (value, index) => (valid(index) ? value : undefined));
    }
    case "date": {
      return Array.from(column.values, (value, index) => (valid(index) ? value : undefined));
    }
    case "int64":
    case "timestamp": {
      return Array.from(column.values, (value, index) => (valid(index) ? value : undefined));
    }
    case "time": {
      return Array.from(column.values, (value, index) => (valid(index) ? value : undefined));
    }
    case "binary": {
      return column.values.map((value, index) => (valid(index) ? value : undefined));
    }
    case "string": {
      return column.values.map((value, index) => (valid(index) ? value : undefined));
    }
  }
}

/**
 * 2 つの値が同じかどうかを判定する
 *
 * NaN どうしは同じとし、+0 と -0 は区別する。バイト列は内容で比べる。
 */
export function sameCell(left: Cell, right: Cell): boolean {
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return left.length === right.length && left.every((byte, index) => byte === right[index]);
  }
  return Object.is(left, right);
}

/** 文字列が ASCII の文字だけでできているかどうかを判定する。空文字列は true とする */
export function isAscii(value: string): boolean {
  return /^\p{ASCII}*$/u.test(value);
}

/** 値を、失敗時のメッセージに載せる文字列にする */
export function describeCell(cell: Cell): string {
  if (cell instanceof Uint8Array) {
    return `Uint8Array[${cell.join(",")}]`;
  }
  if (typeof cell === "string") {
    return JSON.stringify(cell);
  }
  if (typeof cell === "bigint") {
    return `${cell}n`;
  }
  return Object.is(cell, -0) ? "-0" : String(cell);
}

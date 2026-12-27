// 読み取りのフィルタと、統計によるファイルのプルーニング。
//
// フィルタはカラムと値の比較の組み合わせである。ファイルの統計から、一致する行が
// ないと分かるファイルは読まない。値の比較は、カラムの型に合わせて行う。
// 比較と論理演算の規則は Iceberg の仕様に従う。仕様は将来変更される可能性がある。

import type { FieldDefinition, ResolvedFieldDefinition, ValueType } from "../schema.ts";
import type { ManifestColumnStatistics } from "./catalog.ts";

/** フィルタで比べる値 */
export type FilterScalar = boolean | number | bigint | string | Uint8Array;

/** 読み取りのフィルタ */
export type ReadFilter =
  | {
      readonly column: string;
      readonly op: "eq" | "lt" | "lte" | "gt" | "gte";
      readonly value: FilterScalar;
    }
  | { readonly column: string; readonly op: "isNull" | "notNull" }
  | { readonly and: readonly ReadFilter[] }
  | { readonly or: readonly ReadFilter[] }
  | { readonly not: ReadFilter };

/** 32 bit 符号付き整数の最小値 */
const INT32_MIN = -2_147_483_648;

/** 32 bit 符号付き整数の最大値 */
const INT32_MAX = 2_147_483_647;

/** UTF-16 で 1 つのコード単位に収まる Unicode の最大のコードポイント (U+FFFF) */
const MAX_BMP_CODE_POINT = 65_535;

/** フィルタで比べられる値かどうかを返す */
function isFilterScalar(value: unknown): value is FilterScalar {
  return (
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string" ||
    value instanceof Uint8Array
  );
}

/** カラムの型に合う値かどうかを返す */
function valueMatchesType(type: ValueType, value: unknown): value is FilterScalar {
  switch (type) {
    case "boolean": {
      return typeof value === "boolean";
    }
    case "int32": {
      // int32 のカラムは整数だけを取る。小数や範囲外の値は一致しない
      return (
        typeof value === "number" &&
        Number.isInteger(value) &&
        value >= INT32_MIN &&
        value <= INT32_MAX
      );
    }
    case "date": {
      // date は 1970-01-01 からの日数を表す i32 と同じ範囲の整数を受け付ける
      return (
        typeof value === "number" &&
        Number.isInteger(value) &&
        value >= INT32_MIN &&
        value <= INT32_MAX
      );
    }
    case "float32":
    case "float64": {
      return typeof value === "number";
    }
    case "int64":
    case "timestamp": {
      // timestamp は UTC のマイクロ秒を表す int64 と同じ範囲の bigint を受け付ける
      return typeof value === "bigint" && BigInt.asIntN(64, value) === value;
    }
    case "time": {
      // time は真夜中からのマイクロ秒を表す int64 と同じ範囲の bigint を受け付ける
      return typeof value === "bigint" && BigInt.asIntN(64, value) === value;
    }
    case "string": {
      return typeof value === "string";
    }
    case "binary": {
      return value instanceof Uint8Array;
    }
    default: {
      return false;
    }
  }
}

/**
 * 文字列を Unicode コードポイント順で比べる
 *
 * 根拠: Iceberg Expressions の "Comparisons"。string は UTF-8 のバイト列の符号なしの
 * 辞書順で比べる。これは有効な文字列では Unicode コードポイント順と一致する。
 * JavaScript の `<` は UTF-16 のコード単位で比べるため、BMP 外の文字と BMP の文字の
 * 順序が逆になる。
 */
function compareStringsByCodePoint(left: string, right: string): number {
  let leftIndex = 0;
  let rightIndex = 0;
  while (leftIndex < left.length && rightIndex < right.length) {
    const leftPoint = left.codePointAt(leftIndex) ?? 0;
    const rightPoint = right.codePointAt(rightIndex) ?? 0;
    if (leftPoint !== rightPoint) {
      return leftPoint < rightPoint ? -1 : 1;
    }
    // サロゲートペアは 2 つの UTF-16 コード単位で 1 つのコードポイントである
    leftIndex += leftPoint > MAX_BMP_CODE_POINT ? 2 : 1;
    rightIndex += rightPoint > MAX_BMP_CODE_POINT ? 2 : 1;
  }
  if (leftIndex < left.length) {
    return 1;
  }
  if (rightIndex < right.length) {
    return -1;
  }
  return 0;
}

/**
 * 同じ型の値どうしを比べる
 *
 * NaN どうしは等しく、NaN と数値は順序を持たないため `undefined` を返す。
 */
function compareSameType(left: FilterScalar, right: FilterScalar): number | undefined {
  if (typeof left === "bigint" && typeof right === "bigint") {
    if (left < right) {
      return -1;
    }
    return left > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "number") {
    const leftNaN = Number.isNaN(left);
    const rightNaN = Number.isNaN(right);
    if (leftNaN || rightNaN) {
      // 根拠: Iceberg Expressions の "Comparisons"。NaN どうしは等しく、
      // NaN と数値の大小比較は偽になる
      return leftNaN && rightNaN ? 0 : undefined;
    }
    if (left < right) {
      return -1;
    }
    return left > right ? 1 : 0;
  }
  if (typeof left === "boolean" && typeof right === "boolean") {
    if (left === right) {
      return 0;
    }
    return left ? 1 : -1;
  }
  if (typeof left === "string" && typeof right === "string") {
    return compareStringsByCodePoint(left, right);
  }
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    const length = Math.min(left.length, right.length);
    for (let index = 0; index < length; index += 1) {
      const difference = (left[index] ?? 0) - (right[index] ?? 0);
      if (difference !== 0) {
        return difference < 0 ? -1 : 1;
      }
    }
    if (left.length === right.length) {
      return 0;
    }
    return left.length < right.length ? -1 : 1;
  }
  throw new TypeError("filter values have different types");
}

/** フィルタの評価結果。NULL との比較は真でも偽でもなく不明になる */
type FilterTruth = true | false | undefined;

/**
 * 行がフィルタに一致するかを、SQL と Iceberg の三値論理で評価する
 *
 * NULL との比較は不明 (undefined) になる。比較が不明なものへの `not` も不明であり、
 * `and` / `or` / `not` は三値論理で計算する。最終的に true のときだけ、行はフィルタに一致する。
 */
function evaluateFilter(row: Readonly<Record<string, unknown>>, filter: ReadFilter): FilterTruth {
  if ("and" in filter) {
    let result: FilterTruth = true;
    for (const child of filter.and) {
      const childResult = evaluateFilter(row, child);
      if (childResult === false) {
        // false と何かの AND は false である
        return false;
      }
      if (childResult === undefined) {
        result = undefined;
      }
    }
    return result;
  }
  if ("or" in filter) {
    let result: FilterTruth = false;
    for (const child of filter.or) {
      const childResult = evaluateFilter(row, child);
      if (childResult === true) {
        // true と何かの OR は true である
        return true;
      }
      if (childResult === undefined) {
        result = undefined;
      }
    }
    return result;
  }
  if ("not" in filter) {
    const childResult = evaluateFilter(row, filter.not);
    if (childResult === undefined) {
      return undefined;
    }
    return !childResult;
  }
  const value = row[filter.column];
  if (filter.op === "isNull") {
    return value === null || value === undefined;
  }
  if (filter.op === "notNull") {
    return value !== null && value !== undefined;
  }
  if (!("value" in filter)) {
    return false;
  }
  if (value === null || value === undefined) {
    // NULL との比較は不明である。行は一致しない
    return undefined;
  }
  if (
    typeof value !== typeof filter.value ||
    value instanceof Uint8Array !== filter.value instanceof Uint8Array
  ) {
    // int64 の値は bigint で、フィルタの値も bigint である。型が違う場合は一致しない
    return false;
  }
  if (!isFilterScalar(value)) {
    return false;
  }
  const order = compareSameType(value, filter.value);
  switch (filter.op) {
    case "eq": {
      return order === 0;
    }
    case "lt": {
      return order !== undefined && order < 0;
    }
    case "lte": {
      return order !== undefined && order <= 0;
    }
    case "gt": {
      return order !== undefined && order > 0;
    }
    case "gte": {
      return order !== undefined && order >= 0;
    }
    default: {
      return false;
    }
  }
}

/**
 * 行がフィルタに一致するかどうかを返す
 *
 * float32 のカラムを比べるときは、`normalizeFilter` でフィルタの値を 32 bit に
 * 丸めてから渡す。
 */
export function matchesFilter(row: Readonly<Record<string, unknown>>, filter: ReadFilter): boolean {
  // 比較が不明 (NULL) の行は一致しない
  return evaluateFilter(row, filter) === true;
}

/**
 * フィルタの値を、カラムの型に合わせた形にする
 *
 * float32 のカラムの値は 32 bit の浮動小数点数に丸められている。フィルタの値も同じ
 * 32 bit に丸めないと、`0.1` のような値がカラムの値と等しくならず、大小の比較も
 * 境界でずれる。他の型は値をそのまま使う。
 */
function normalizeValueForType(type: ValueType, value: FilterScalar): FilterScalar {
  if (type === "float32" && typeof value === "number") {
    return Math.fround(value);
  }
  return value;
}

/**
 * フィルタの値を、カラムの型に合わせて正規化する
 *
 * float32 のカラムを比べる前に呼ぶ。`validateFilter` を通したフィルタを渡す前提であり、
 * 存在しないカラムはそのまま返す。
 */
export function normalizeFilter(
  fields: readonly FieldDefinition[],
  filter: ReadFilter,
): ReadFilter {
  if ("and" in filter) {
    return { and: filter.and.map((child) => normalizeFilter(fields, child)) };
  }
  if ("or" in filter) {
    return { or: filter.or.map((child) => normalizeFilter(fields, child)) };
  }
  if ("not" in filter) {
    return { not: normalizeFilter(fields, filter.not) };
  }
  if (!("value" in filter)) {
    return filter;
  }
  const field = fields.find((candidate) => candidate.name === filter.column);
  if (field === undefined) {
    return filter;
  }
  const value = normalizeValueForType(field.type, filter.value);
  if (Object.is(value, filter.value)) {
    return filter;
  }
  return { ...filter, value };
}

/** NaN かどうかを返す。数値以外は NaN ではない */
function isNaNValue(value: FilterScalar): boolean {
  return typeof value === "number" && Number.isNaN(value);
}

/** エラーメッセージに載せる、フィルタの値の短い表現 */
function describeFilterValue(value: FilterScalar): string {
  if (typeof value === "string") {
    return JSON.stringify(value);
  }
  if (typeof value === "bigint") {
    return `${value}n`;
  }
  if (value instanceof Uint8Array) {
    const hex = Array.from(value, (byte) => byte.toString(16).padStart(2, "0")).join("");
    return `0x${hex}`;
  }
  return String(value);
}

/** フィルタの値がカラムの型に合うことを確かめる */
function assertValueMatchesType(column: string, type: ValueType, value: FilterScalar): void {
  if (valueMatchesType(type, value)) {
    return;
  }
  throw new RangeError(
    `filter value does not match the column type: column=${column}, type=${type}, value=${describeFilterValue(value)}`,
  );
}

/**
 * 統計の文字列を UTF-8 として読むデコーダ
 *
 * 既定の `ignoreBOM: false` は先頭の U+FEFF を除去し、統計の下限と上限を実際の値と
 * 異なる文字列にしてしまう。文字列の比較では U+FEFF も値の一部であるため、保持する。
 */
const BOUND_TEXT_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });

/** 統計の下限と上限から、カラムの値を読む */
function decodeBound(type: ValueType, bytes: Uint8Array): FilterScalar | undefined {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  switch (type) {
    case "boolean": {
      // 長さ 0 の壊れた統計を「真」と解釈しない
      return bytes.byteLength >= 1 ? bytes[0] !== 0 : undefined;
    }
    case "int32": {
      return bytes.byteLength >= 4 ? view.getInt32(0, true) : undefined;
    }
    case "date": {
      return bytes.byteLength >= 4 ? view.getInt32(0, true) : undefined;
    }
    case "int64":
    case "timestamp": {
      // timestamp の統計境界も 8 バイトのリトルエンディアンのマイクロ秒である
      return bytes.byteLength >= 8 ? view.getBigInt64(0, true) : undefined;
    }
    case "time": {
      // time の統計境界も 8 バイトのリトルエンディアンのマイクロ秒である
      return bytes.byteLength >= 8 ? view.getBigInt64(0, true) : undefined;
    }
    case "float32": {
      return bytes.byteLength >= 4 ? view.getFloat32(0, true) : undefined;
    }
    case "float64": {
      return bytes.byteLength >= 8 ? view.getFloat64(0, true) : undefined;
    }
    case "string": {
      return BOUND_TEXT_DECODER.decode(bytes);
    }
    case "binary": {
      return new Uint8Array(bytes);
    }
    default: {
      return undefined;
    }
  }
}

/** 統計が、フィルタに一致する行を含みうるかどうかを返す */
export function mayMatchStatistics(
  statistics: ManifestColumnStatistics | undefined,
  fields: readonly ResolvedFieldDefinition[],
  filter: ReadFilter,
): boolean {
  if (statistics === undefined) {
    return true;
  }
  if ("and" in filter) {
    return filter.and.every((child) => mayMatchStatistics(statistics, fields, child));
  }
  if ("or" in filter) {
    return filter.or.some((child) => mayMatchStatistics(statistics, fields, child));
  }
  if ("not" in filter) {
    // 否定は、ファイル全体が一致するかどうかを決められないため、常に読み取る
    return true;
  }
  const field = fields.find((candidate) => candidate.name === filter.column);
  if (field === undefined) {
    throw new RangeError(`unknown filter column: column=${filter.column}`);
  }
  // manifest の統計のキーは列番号ではなく、対象版のカタログが持つ ID。
  const fieldId = field.id;
  if (filter.op === "isNull") {
    const nullCount = statistics.nullValueCounts.get(fieldId);
    return nullCount === undefined || nullCount > 0n;
  }
  if (filter.op === "notNull") {
    const valueCount = statistics.valueCounts.get(fieldId);
    const nullCount = statistics.nullValueCounts.get(fieldId);
    return valueCount === undefined || nullCount === undefined || valueCount > nullCount;
  }
  if (!("value" in filter)) {
    return true;
  }
  assertValueMatchesType(filter.column, field.type, filter.value);
  // float32 のカラムは値を 32 bit に丸めて比べる
  const filterValue = normalizeValueForType(field.type, filter.value);
  const lowerBytes = statistics.lowerBounds.get(fieldId);
  const upperBytes = statistics.upperBounds.get(fieldId);
  if (lowerBytes === undefined || upperBytes === undefined) {
    return true;
  }
  const lower = decodeBound(field.type, lowerBytes);
  const upper = decodeBound(field.type, upperBytes);
  if (lower === undefined || upper === undefined) {
    return true;
  }
  // 統計とフィルタの値の型が合わない場合は、判断できないため読み取る
  if (!valueMatchesType(field.type, lower) || !valueMatchesType(field.type, upper)) {
    return true;
  }
  if (isNaNValue(lower) || isNaNValue(upper)) {
    // 根拠: Apache Iceberg Table Spec の "Field-level Metrics and Statistics"。
    // NaN は統計の下限と上限に含まれない。壊れた統計の NaN からは一致の有無を判断できない
    return true;
  }
  if (isNaNValue(filterValue)) {
    // 根拠: Iceberg Expressions の "Comparisons"。NaN と数値の大小比較は偽であり、
    // NaN どうしは等しい。lt と gt に一致する行はないが、eq / lte / gte は
    // NaN の行があれば一致する。NaN の行の有無は統計から分からない
    return filter.op === "eq" || filter.op === "lte" || filter.op === "gte";
  }
  switch (filter.op) {
    case "eq": {
      const lowerOrder = compareSameType(lower, filterValue);
      const upperOrder = compareSameType(upper, filterValue);
      return (
        lowerOrder !== undefined && upperOrder !== undefined && lowerOrder <= 0 && upperOrder >= 0
      );
    }
    case "lt": {
      const lowerOrder = compareSameType(lower, filterValue);
      return lowerOrder !== undefined && lowerOrder < 0;
    }
    case "lte": {
      const lowerOrder = compareSameType(lower, filterValue);
      return lowerOrder !== undefined && lowerOrder <= 0;
    }
    case "gt": {
      const upperOrder = compareSameType(upper, filterValue);
      return upperOrder !== undefined && upperOrder > 0;
    }
    case "gte": {
      const upperOrder = compareSameType(upper, filterValue);
      return upperOrder !== undefined && upperOrder >= 0;
    }
    default: {
      return true;
    }
  }
}

/**
 * フィルタが、テーブルのカラムと型に対して正しいことを確かめる
 *
 * 統計の有無にかかわらず、読み取りの開始時に 1 回だけ呼ぶ。ファイルごとの統計判定で
 * 検証すると、統計のないファイルだけ不正なフィルタが素通りしたり、`and` の前段で
 * ファイルが刈られた後段が検証されなかったりする。
 */
export function validateFilter(fields: readonly FieldDefinition[], filter: ReadFilter): void {
  if ("and" in filter) {
    for (const child of filter.and) {
      validateFilter(fields, child);
    }
    return;
  }
  if ("or" in filter) {
    for (const child of filter.or) {
      validateFilter(fields, child);
    }
    return;
  }
  if ("not" in filter) {
    validateFilter(fields, filter.not);
    return;
  }
  const field = fields.find((candidate) => candidate.name === filter.column);
  if (field === undefined) {
    throw new RangeError(`unknown filter column: column=${filter.column}`);
  }
  // isNull と notNull は値を取らない
  if (!("value" in filter)) {
    return;
  }
  assertValueMatchesType(filter.column, field.type, filter.value);
}

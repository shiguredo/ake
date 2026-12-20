// 読み取りのフィルタと、統計によるファイルのプルーニング。
//
// フィルタはカラムと値の比較の組み合わせである。ファイルの統計から、一致する行が
// ないと分かるファイルは読まない。値の比較は、カラムの型に合わせて行う。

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
    case "int32":
    case "float32":
    case "float64": {
      return typeof value === "number";
    }
    case "int64": {
      return typeof value === "bigint";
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

/** 同じ型の値どうしを比べる */
function compareSameType(left: FilterScalar, right: FilterScalar): number {
  if (typeof left === "bigint" && typeof right === "bigint") {
    if (left < right) {
      return -1;
    }
    return left > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "number") {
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
    if (left < right) {
      return -1;
    }
    return left > right ? 1 : 0;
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

/** 行がフィルタに一致するかどうかを返す */
export function matchesFilter(row: Readonly<Record<string, unknown>>, filter: ReadFilter): boolean {
  if ("and" in filter) {
    return filter.and.every((child) => matchesFilter(row, child));
  }
  if ("or" in filter) {
    return filter.or.some((child) => matchesFilter(row, child));
  }
  if ("not" in filter) {
    return !matchesFilter(row, filter.not);
  }
  const value = row[filter.column];
  if (filter.op === "isNull") {
    return value === null || value === undefined;
  }
  if (filter.op === "notNull") {
    return value !== null && value !== undefined;
  }
  if (value === null || value === undefined || !("value" in filter)) {
    return false;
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
      return order < 0;
    }
    case "lte": {
      return order <= 0;
    }
    case "gt": {
      return order > 0;
    }
    case "gte": {
      return order >= 0;
    }
    default: {
      return false;
    }
  }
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
    case "int64": {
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
  if (!valueMatchesType(field.type, filter.value)) {
    throw new RangeError(
      `filter value does not match the column type: column=${filter.column}, type=${field.type}`,
    );
  }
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
  switch (filter.op) {
    case "eq": {
      return compareSameType(lower, filter.value) <= 0 && compareSameType(upper, filter.value) >= 0;
    }
    case "lt": {
      return compareSameType(lower, filter.value) < 0;
    }
    case "lte": {
      return compareSameType(lower, filter.value) <= 0;
    }
    case "gt": {
      return compareSameType(upper, filter.value) > 0;
    }
    case "gte": {
      return compareSameType(upper, filter.value) >= 0;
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
  if (!valueMatchesType(field.type, filter.value)) {
    throw new RangeError(
      `filter value does not match the column type: column=${filter.column}, type=${field.type}`,
    );
  }
}

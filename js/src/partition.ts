// テーブルのパーティションの指定。
//
// Ake が扱うのは、受け付けた時刻の時間 transform (hour / day / month / year) と、
// ユーザーのカラムの値を使う値 transform (identity / bucket[N] / truncate[W] / void) である。
// 時間 transform のソースは Ake が付ける合成の timestamp カラムだけである。値 transform の
// ソースは NULL を許容しないユーザーのカラムであり、identity transform は Int64 と String、
// bucket / truncate / void は Int64 だけを受け付ける。
//
// 根拠: Apache Iceberg Table Spec の "Partition Transforms" 節。bucket の N と truncate の W
// は 32 bit の符号付き整数として扱う。仕様はバージョン付きだが、将来変更される可能性がある。

import type { FieldDefinition, PartitionDefinition, PartitionTransform } from "./schema.ts";

export type { PartitionDefinition, PartitionTransform } from "./schema.ts";

/** 時間 transform の名前 */
const TIME_TRANSFORMS: readonly PartitionTransform[] = ["hour", "day", "month", "year"];

/** transform のパラメータ (N と W) の上限 */
const MAX_TRANSFORM_PARAMETER = 2_147_483_647;

/** transform の名前から、パラメータを取り出すための正規表現 */
const TRANSFORM_PARAMETER_PATTERN = /^(?<transform>bucket|truncate)\[(?<parameter>[^[\]]+)\]$/u;

/** 時間 transform かどうかを返す */
export function isTimeTransform(transform: PartitionTransform): boolean {
  return isTimeTransformName(transform);
}

/** transform の名前が時間 transform かどうかを返す */
export function isTimeTransformName(transform: string): boolean {
  return TIME_TRANSFORMS.some((candidate) => candidate === transform);
}

/** パーティションの指定を正規化する。文字列は transform の省略形として扱う */
export function normalizePartition(
  partition?: PartitionTransform | PartitionDefinition,
): PartitionDefinition {
  if (partition === undefined) {
    return { transform: "hour" };
  }
  const definition = typeof partition === "string" ? { transform: partition } : partition;
  if (!isPartitionTransform(definition.transform)) {
    throw new RangeError(`unknown partition transform: transform=${String(definition.transform)}`);
  }
  if (definition.column === undefined) {
    return { transform: definition.transform };
  }
  return { column: definition.column, transform: definition.transform };
}

/** 値が transform の名前かどうかを返す */
function isPartitionTransform(value: unknown): value is PartitionTransform {
  if (typeof value !== "string") {
    return false;
  }
  if (value === "identity" || value === "void") {
    return true;
  }
  if (TIME_TRANSFORMS.some((transform) => transform === value)) {
    return true;
  }
  const match = TRANSFORM_PARAMETER_PATTERN.exec(value);
  if (match === null) {
    return false;
  }
  return isTransformParameter(match.groups?.["parameter"]);
}

/**
 * transform のパラメータとして正しい文字列かどうかを返す
 *
 * 先頭に 0 を付けない 10 進表記であり、1 以上 32 bit の符号付き整数の最大値以下だけを
 * 受け付ける。Rust 側の `PartitionTransform::from_name` と同じ規則である。
 */
function isTransformParameter(parameter: string | undefined): boolean {
  if (parameter === undefined || parameter === "") {
    return false;
  }
  if (!/^[0-9]+$/u.test(parameter) || (parameter.length > 1 && parameter.startsWith("0"))) {
    return false;
  }
  const value = Number(parameter);
  return Number.isSafeInteger(value) && value > 0 && value <= MAX_TRANSFORM_PARAMETER;
}

/**
 * パーティションの指定を、スキーマと突き合わせて検証する
 *
 * 値 transform のソースは NULL を許容しないカラムでなければならない。identity transform は
 * Int64 か String のカラムを受け付け、bucket / truncate / void は Int64 のカラムだけを
 * 受け付ける。時間 transform のソースは Ake が付ける合成カラムだけであるため、カラムを
 * 指定できない。
 */
export function validatePartition(
  partition: PartitionDefinition,
  fields: readonly FieldDefinition[],
): void {
  if (isTimeTransform(partition.transform)) {
    if (partition.column !== undefined) {
      throw new RangeError(
        `a time transform must not have a source column: column=${partition.column}`,
      );
    }
    return;
  }
  if (partition.column === undefined) {
    throw new RangeError(
      `value transform requires a source column: transform=${partition.transform}`,
    );
  }
  const field = fields.find((candidate) => candidate.name === partition.column);
  if (field === undefined) {
    throw new RangeError(`unknown partition column: column=${partition.column}`);
  }
  // identity transform だけが String のカラムをソースにできる
  if (partition.transform === "identity") {
    if (field.type !== "int64" && field.type !== "string") {
      throw new RangeError(
        `partition source column must be int64 or string: column=${partition.column}, type=${field.type}`,
      );
    }
  } else if (field.type !== "int64") {
    throw new RangeError(
      `partition source column must be int64: column=${partition.column}, type=${field.type}`,
    );
  }
  if (field.nullable) {
    throw new RangeError(
      `partition source column must not be nullable: column=${partition.column}`,
    );
  }
}

/**
 * partition spec に書くパーティションのフィールド名を返す
 *
 * identity transform はソースのカラム名をそのまま使い、ほかの値 transform はカラム名に
 * transform を表す接尾辞を付ける。Rust 側の `PartitionTransform::partition_field_name` と
 * 同じ規則である。
 */
export function partitionFieldName(partition: PartitionDefinition): string {
  const { column } = partition;
  if (column === undefined) {
    return "";
  }
  if (partition.transform === "identity") {
    return column;
  }
  if (partition.transform === "void") {
    return `${column}_void`;
  }
  const match = TRANSFORM_PARAMETER_PATTERN.exec(partition.transform);
  if (match?.groups?.["transform"] === "bucket") {
    return `${column}_bucket`;
  }
  if (match?.groups?.["transform"] === "truncate") {
    return `${column}_trunc`;
  }
  return column;
}

/** 2 つのパーティションの指定が同じかどうかを返す */
export function isSamePartitionDefinition(
  left: PartitionDefinition | undefined,
  right: PartitionDefinition | undefined,
): boolean {
  return left?.transform === right?.transform && left?.column === right?.column;
}

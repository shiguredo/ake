// テーブルのパーティションの指定。
//
// Ake が扱うのは、受け付けた時刻の時間 transform (hour / day / month / year) と、
// ユーザーの Int64 カラムの値を使う identity transform である。時間 transform の
// ソースは Ake が付ける合成の timestamp カラムだけであり、identity transform の
// ソースは Int64 で NULL を許容しないユーザーのカラムだけである。

import type { FieldDefinition, PartitionDefinition, PartitionTransform } from "./schema.ts";

export type { PartitionDefinition, PartitionTransform } from "./schema.ts";

/** 時間 transform の名前 */
const TIME_TRANSFORMS: readonly PartitionTransform[] = ["hour", "day", "month", "year"];

/** パーティションの指定を正規化する。文字列は時間 transform の省略形として扱う */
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
  return (
    typeof value === "string" &&
    (value === "identity" || TIME_TRANSFORMS.some((transform) => transform === value))
  );
}

/**
 * パーティションの指定を、スキーマと突き合わせて検証する
 *
 * identity transform のソースは Int64 で NULL を許容しないカラムでなければならない。
 * 時間 transform のソースは Ake が付ける合成カラムだけであるため、カラムを指定できない。
 */
export function validatePartition(
  partition: PartitionDefinition,
  fields: readonly FieldDefinition[],
): void {
  if (partition.transform !== "identity") {
    if (partition.column !== undefined) {
      throw new RangeError(
        `a time transform must not have a source column: column=${partition.column}`,
      );
    }
    return;
  }
  if (partition.column === undefined) {
    throw new RangeError("identity partition requires a source column");
  }
  const field = fields.find((candidate) => candidate.name === partition.column);
  if (field === undefined) {
    throw new RangeError(`unknown partition column: column=${partition.column}`);
  }
  if (field.type !== "int64") {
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

/** 2 つのパーティションの指定が同じかどうかを返す */
export function isSamePartitionDefinition(
  left: PartitionDefinition | undefined,
  right: PartitionDefinition | undefined,
): boolean {
  return left?.transform === right?.transform && left?.column === right?.column;
}

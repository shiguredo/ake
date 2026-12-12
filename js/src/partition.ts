// テーブルのパーティションの指定。
//
// Ake が扱うのは、受け付けた時刻の時間 transform (hour / day / month / year) と、
// ユーザーのカラムの値を使う値 transform (identity / bucket[N] / truncate[W] / void) である。
// 時間 transform のソースは Ake が付ける合成の timestamp カラムだけである。値 transform の
// ソースはユーザーのカラムであり、identity transform は Int64 と String、bucket / truncate /
// void は Int64 だけを受け付ける。ソースのカラムは NULL を許容でき、NULL の行は transform を
// 適用せずにそのフィールドを NULL のコンポーネント (`null`) にする。
//
// パーティションは 1 つ以上のフィールドからなる。指定は 1 つだけでも、配列でもよい。
// 配列の場合は、並び順のまま複数フィールドのパーティションになる。時間 transform の
// フィールドは 1 つまでである。
//
// 根拠: Apache Iceberg Table Spec の "Partition Transforms" 節。bucket の N と truncate の W
// は 32 bit の符号付き整数として扱う。仕様はバージョン付きだが、将来変更される可能性がある。

import type {
  FieldDefinition,
  PartitionDefinition,
  PartitionInput,
  PartitionSpec,
  PartitionTransform,
} from "./schema.ts";

export type {
  PartitionDefinition,
  PartitionInput,
  PartitionSpec,
  PartitionTransform,
} from "./schema.ts";

/**
 * テーブルの partition spec の履歴
 *
 * spec ID は履歴の添字であり 0 から連番である。既存のテーブルは spec 0 だけの履歴として
 * 扱う。新しい spec は履歴の末尾へ追加し、過去の spec とその ID は変えない。古いデータは
 * 作成時の spec ID のまま読める。
 */
export interface PartitionHistory {
  /** spec ID の昇順に並ぶ履歴。空にはならない */
  readonly specs: readonly (readonly PartitionDefinition[])[];
  /** 新しい書き込みに使う spec の ID。`specs` の添字である */
  readonly currentSpecId: number;
}

/** 時間 transform の名前 */
const TIME_TRANSFORMS: readonly PartitionTransform[] = ["hour", "day", "month", "year"];

/** transform のパラメータ (N と W) の上限 */
const MAX_TRANSFORM_PARAMETER = 2_147_483_647;

/** パーティションのフィールドの最大の数。Rust 側の `MAX_PARTITION_FIELDS` と同じ値である */
const MAX_PARTITION_FIELDS = 32;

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

/**
 * パーティションの指定を正規化する
 *
 * 省略した場合は受け付けた時刻の 1 時間ごとのパーティションになる。文字列は transform の
 * 省略形として扱う。配列の場合は、並び順のまま複数フィールドの指定になる。
 */
export function normalizePartition(partition?: PartitionSpec): readonly PartitionDefinition[] {
  if (partition === undefined) {
    return [{ transform: "hour" }];
  }
  const inputs: readonly PartitionInput[] =
    typeof partition === "string" || !Array.isArray(partition) ? [partition] : partition;
  if (inputs.length === 0) {
    throw new RangeError("a partition spec requires at least one field");
  }
  if (inputs.length > MAX_PARTITION_FIELDS) {
    throw new RangeError(`a partition spec has too many fields: count=${inputs.length}`);
  }
  return inputs.map((input) => normalizePartitionField(input));
}

/** パーティションの指定 1 つを正規化する */
function normalizePartitionField(input: PartitionInput): PartitionDefinition {
  const definition = typeof input === "string" ? { transform: input } : input;
  if (!isPartitionTransform(definition.transform)) {
    throw new RangeError(`unknown partition transform: transform=${String(definition.transform)}`);
  }
  if (definition.column === undefined) {
    return { transform: definition.transform };
  }
  return { column: definition.column, transform: definition.transform };
}

/** 文字列を transform として解釈する。未知の名前の場合は undefined を返す */
export function partitionTransformOf(value: string): PartitionTransform | undefined {
  return isPartitionTransform(value) ? value : undefined;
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
 * 値 transform のソースはユーザーのカラムでなければならない。identity transform は Int64 か
 * String のカラムを受け付け、bucket / truncate / void は Int64 のカラムだけを受け付ける。
 * NULL を許容するカラムも受け付ける (NULL の行は NULL のコンポーネントへ送る)。時間 transform
 * のソースは Ake が付ける合成カラムだけであるため、カラムを指定できない。時間 transform の
 * フィールドは 1 つまでであり、同じソースと transform の組を 2 回指定できない。
 */
export function validatePartition(
  partition: PartitionSpec,
  fields: readonly FieldDefinition[],
): void {
  // 単一の指定でも配列でも受け付ける
  const normalized = normalizePartition(partition);
  if (normalized.length === 0) {
    throw new RangeError("a partition spec requires at least one field");
  }
  if (normalized.length > MAX_PARTITION_FIELDS) {
    throw new RangeError(`a partition spec has too many fields: count=${normalized.length}`);
  }
  const timeFields = normalized.filter((field) => isTimeTransform(field.transform));
  if (timeFields.length > 1) {
    throw new RangeError("a partition spec allows at most one time transform");
  }
  const seen = new Set<string>();
  for (const field of normalized) {
    const key = `${field.transform}\u0000${field.column ?? ""}`;
    if (seen.has(key)) {
      throw new RangeError(
        `a partition spec has a duplicate field: transform=${field.transform}, column=${field.column ?? ""}`,
      );
    }
    seen.add(key);
    validatePartitionField(field, fields);
  }
}

/** パーティションの指定 1 つを、スキーマと突き合わせて検証する */
function validatePartitionField(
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
}

/** 単一の時間 transform のフィールドだけの指定かどうかを返す */
export function isSingleTimePartition(partition: PartitionSpec): boolean {
  const normalized = normalizePartition(partition);
  return normalized.length === 1 && isTimeTransform(normalized[0]?.transform ?? "identity");
}

/** 単一の時間 transform のフィールドだけの spec かどうかを返す */
export function isSingleTimePartitionDefinition(
  partition: readonly PartitionDefinition[],
): boolean {
  return partition.length === 1 && isTimeTransform(partition[0]?.transform ?? "identity");
}

/**
 * パーティションの指定を、spec 1 つだけの履歴にする
 *
 * 省略した場合は受け付けた時刻の 1 時間ごとの spec になる。
 */
export function partitionHistoryOf(partition?: PartitionSpec): PartitionHistory {
  return { specs: [normalizePartition(partition)], currentSpecId: 0 };
}

/** 履歴の現在の spec を返す */
export function currentPartitionOf(history: PartitionHistory): readonly PartitionDefinition[] {
  const current = history.specs[history.currentSpecId];
  if (current === undefined) {
    throw new RangeError(
      `partition spec history has no current spec: specId=${history.currentSpecId}, count=${history.specs.length}`,
    );
  }
  return current;
}

/**
 * パーティションの指定の履歴を正規化する
 *
 * 現在の spec ID を省略した場合は、履歴の最後の spec を使う。履歴が空の場合と、現在の
 * spec ID が範囲外の場合は例外を投げる。
 */
export function normalizePartitionHistory(
  specs: readonly PartitionSpec[],
  currentSpecId?: number,
): PartitionHistory {
  if (specs.length === 0) {
    throw new RangeError("a partition spec history requires at least one spec");
  }
  const current = currentSpecId ?? specs.length - 1;
  if (!Number.isSafeInteger(current) || current < 0 || current >= specs.length) {
    throw new RangeError(
      `partition spec id is out of range: specId=${current}, count=${specs.length}`,
    );
  }
  return {
    specs: specs.map((spec) => normalizePartition(spec)),
    currentSpecId: current,
  };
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

/**
 * partition spec に書く、パーティションのフィールド名の並びを返す
 *
 * 名前は partition spec の中で一意にする。重複した場合は transform の名前を付け、それでも
 * 重複する場合はフィールドの位置を付ける。Rust 側の `PartitionSpec::new` と同じ規則である。
 */
export function partitionFieldNames(partition: readonly PartitionDefinition[]): readonly string[] {
  const used = new Set<string>();
  const names: string[] = [];
  for (const field of partition) {
    const base = partitionFieldName(field);
    let name = base;
    if (used.has(name)) {
      name = `${base}_${transformSuffix(field.transform)}`;
      if (used.has(name)) {
        let index = 2;
        while (used.has(`${base}_${index}`)) {
          index += 1;
        }
        name = `${base}_${index}`;
      }
    }
    used.add(name);
    names.push(name);
  }
  return names;
}

/** transform の名前を、Avro のフィールド名に使える形にしたものを返す */
function transformSuffix(transform: PartitionTransform): string {
  return transform.replace("[", "_").replace("]", "");
}

/** 2 つのパーティションの指定が同じかどうかを返す */
export function isSamePartitionDefinition(
  left: readonly PartitionDefinition[],
  right: readonly PartitionDefinition[],
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (field, index) =>
        field.transform === right[index]?.transform && field.column === right[index]?.column,
    )
  );
}

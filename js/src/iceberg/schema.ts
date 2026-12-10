// ake のスキーマを、Iceberg のテーブルスキーマへ変換する。
//
// 根拠: Apache Iceberg Table Spec の "Schemas and Data Types" 節。field ID はスキーマの
// 中のカラムを一意に識別し、Parquet の Footer に記録された field ID と対応する。
// 仕様はバージョン付きだが、将来変更される可能性はある。
//
// この実験では、カラムの並び順をそのまま field ID にする。スキーマの変更は扱わない。

import type { ColumnType, Schema } from "../schema.ts";

/** Iceberg のスキーマに含まれるカラム 1 つ分の定義 */
export interface IcebergField {
  /** スキーマの中で一意な field ID */
  readonly id: number;
  /** カラム名 */
  readonly name: string;
  /** NULL を許容しないかどうか */
  readonly required: boolean;
  /** Iceberg のデータ型 */
  readonly type: string;
}

/** Iceberg のテーブルスキーマ */
export interface IcebergSchema {
  readonly type: "struct";
  readonly "schema-id": number;
  readonly fields: readonly IcebergField[];
}

/**
 * ake のカラム型を Iceberg のデータ型にする
 *
 * NULL を許容するかどうかは型の末尾の `?` で表されるため、ここでは取り除いてから
 * データ型だけを変換する。
 */
function icebergDataTypeOf(columnType: ColumnType): string {
  const base = columnType.endsWith("?") ? columnType.slice(0, -1) : columnType;
  switch (base) {
    case "boolean": {
      return "boolean";
    }
    case "int32": {
      return "int";
    }
    case "int64": {
      return "long";
    }
    case "float32": {
      return "float";
    }
    case "float64": {
      return "double";
    }
    case "binary": {
      return "binary";
    }
    case "string": {
      return "string";
    }
    default: {
      throw new Error(`unsupported column type: type=${JSON.stringify(columnType)}`);
    }
  }
}

/** ake のスキーマから Iceberg のスキーマを作る */
export function buildIcebergSchema(schema: Schema): IcebergSchema {
  const fields = Object.entries(schema).map(([name, columnType], index) => ({
    id: index + 1,
    name,
    required: !columnType.endsWith("?"),
    type: icebergDataTypeOf(columnType),
  }));
  return {
    type: "struct",
    "schema-id": 0,
    fields,
  };
}

/**
 * Parquet の field ID を持たないファイルを読むための、名前の対応表を作る
 *
 * Iceberg の `schema.name-mapping.default` プロパティに JSON 文字列として入れる。
 * ake が書く Parquet には field ID がまだ無いため、この対応表が実験では必要になる。
 */
export function buildNameMapping(schema: Schema): string {
  return JSON.stringify(
    Object.keys(schema).map((name, index) => ({
      "field-id": index + 1,
      names: [name],
    })),
  );
}

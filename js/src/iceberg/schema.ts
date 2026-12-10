// ake のスキーマを、Iceberg のテーブルスキーマへ変換する。
//
// 根拠: Apache Iceberg Table Spec の "Schemas and Data Types" 節。field ID はスキーマの
// 中のカラムを一意に識別し、Parquet の Footer に記録された field ID と対応する。
// 仕様はバージョン付きだが、将来変更される可能性はある。
//
// この実験では、カラムの並び順をそのまま field ID にする。スキーマの変更は扱わない。

import type { JsonSchema } from "../json-types.ts";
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

/**
 * JSON の型付きカラムの型を、Iceberg のデータ型にする
 *
 * 時刻は UTC のマイクロ秒として保存されているため、timestamptz にする。
 */
function icebergJsonTypeOf(columnType: string): string {
  switch (columnType) {
    case "boolean": {
      return "boolean";
    }
    case "int64": {
      return "long";
    }
    case "float64": {
      return "double";
    }
    case "string": {
      return "string";
    }
    case "timestampRfc3339":
    case "timestampUnixSeconds":
    case "timestampUnixMilliseconds": {
      return "timestamptz";
    }
    default: {
      throw new Error(`unsupported json column type: type=${JSON.stringify(columnType)}`);
    }
  }
}

/**
 * JSON テーブルのスキーマから、Iceberg v3 のスキーマを作る
 *
 * 型付きのカラムが先に並び、最後に VARIANT のカラムを置く。カラムの順序は、エンジンが
 * Parquet に書く順序と同じである。
 */
export function buildIcebergJsonSchema(schema: JsonSchema): IcebergSchema {
  const fields: IcebergField[] = [];
  for (const [name, column] of Object.entries(schema.columns)) {
    const nullable = column.type.endsWith("?");
    const base = nullable ? column.type.slice(0, -1) : column.type;
    fields.push({
      id: fields.length + 1,
      name,
      required: !nullable,
      type: icebergJsonTypeOf(base),
    });
  }
  fields.push({
    id: fields.length + 1,
    name: schema.payload,
    required: true,
    type: "variant",
  });
  return {
    type: "struct",
    "schema-id": 0,
    fields,
  };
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
 * Iceberg のスキーマと Parquet のカラムを、名前で対応付ける表を作る
 *
 * Iceberg の `schema.name-mapping.default` プロパティに JSON 文字列として入れる。
 * Parquet の field ID が正しくても、名前で読む実装との互換性のために入れておく。
 * extraNames は、ユーザーのカラムの後ろに追加するカラムの名前である。
 */
export function buildNameMapping(schema: Schema, extraNames: readonly string[] = []): string {
  const entries = Object.keys(schema).map((name, index) => ({
    "field-id": index + 1,
    names: [name],
  }));
  for (const name of extraNames) {
    entries.push({ "field-id": entries.length + 1, names: [name] });
  }
  return JSON.stringify(entries);
}

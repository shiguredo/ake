// カタログのレコードとスキーマから、読み書きに必要な値を取り出す。
//
// Iceberg の metadata.json は Wasm が組み立てる。ここでは、保存済みの metadata.json を
// 読み直して、カラム定義や shredding の構成を取り出す。

import { jsonColumnsOf, jsonShreddedKeysOf } from "../json.ts";
import type { JsonSchema } from "../json.ts";
import { fieldsOf } from "../schema.ts";
import type { ColumnDefaults, FieldDefinition, Schema, ValueType } from "../schema.ts";
import type { SegmentInfo } from "../store.ts";
import type { CatalogRecord } from "./catalog.ts";

/** IcebergStore で登録したテーブルの種別 */
export type RegisteredTable =
  | {
      readonly kind: "scalar";
      readonly schema: Schema;
      readonly defaults: ColumnDefaults;
      readonly partition: "hour" | "day" | "month" | "year";
    }
  | {
      readonly kind: "json";
      readonly schema: JsonSchema;
      readonly partition: "hour" | "day" | "month" | "year";
    };

/**
 * JSON テーブルの shredding 構成を、metadata.json の properties に書く形にする
 *
 * この構成を変えると、既存ファイルと新しいファイルで `typed_value` の持ち方が変わる。
 * 再起動後に黙って変えられないよう、metadata に残して照合する。
 */
export function shreddingPropertiesOf(
  registered: RegisteredTable,
): Readonly<Record<string, string>> {
  if (registered.kind !== "json") {
    return {};
  }
  const keys = [...jsonShreddedKeysOf(registered.schema, jsonColumnsOf(registered.schema))];
  return keys.length === 0 ? {} : { "ake.shredded-columns": keys.join(",") };
}

/**
 * カタログに保存しているスキーマのカラム定義を返す
 *
 * 登録済みのスキーマは、まだコミットしていないカラム追加を反映している。そのスキーマで
 * ファイルを読むと、書き直していないファイルに無いカラムを要求して失敗する。カタログから
 * 読めない場合は、登録済みのスキーマを使う。
 */
export function catalogFieldsOf(record: CatalogRecord, schema: Schema): readonly FieldDefinition[] {
  return userFieldsOfMetadata(record.metadataBytes) ?? fieldsOf(schema);
}

/** 置き換えたセグメントの概要を返す */
export function deletedFilesOf(segments: readonly SegmentInfo[]): {
  readonly fileCount: number;
  readonly rowCount: bigint;
  readonly fileSize: bigint;
} {
  return {
    fileCount: segments.length,
    rowCount: segments.reduce((total, segment) => total + (segment.rows ?? 0n), 0n),
    fileSize: segments.reduce((total, segment) => total + segment.bytes, 0n),
  };
}

/** metadata.json の properties から、Shredding したカラムの並びを返す */
export function shreddedColumnsOf(metadataBytes: Uint8Array): readonly string[] | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(metadataBytes));
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return undefined;
  }
  const properties: unknown = Reflect.get(parsed, "properties");
  if (typeof properties !== "object" || properties === null) {
    return undefined;
  }
  const value: unknown = Reflect.get(properties, "ake.shredded-columns");
  if (typeof value !== "string" || value === "") {
    return undefined;
  }
  return value.split(",");
}

/** Iceberg の型を、Ake のスカラーカラムの型へ戻す */
const ICEBERG_VALUE_TYPES: Readonly<Record<string, ValueType>> = {
  boolean: "boolean",
  int: "int32",
  long: "int64",
  float: "float32",
  double: "float64",
  binary: "binary",
  string: "string",
};

/** パーティション用のカラムの名前 */
const PARTITION_COLUMN_NAME = "_ake_partition_start";

/** metadata.json のスキーマから、ユーザーのカラム定義を読む */
export function userFieldsOfMetadata(metadataBytes: Uint8Array): FieldDefinition[] | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(metadataBytes));
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return undefined;
  }
  const schemasValue: unknown = Reflect.get(parsed, "schemas");
  const currentIdValue: unknown = Reflect.get(parsed, "current-schema-id");
  if (!Array.isArray(schemasValue)) {
    return undefined;
  }
  const currentId = typeof currentIdValue === "number" ? currentIdValue : 0;
  const current: unknown = schemasValue.find(
    (candidate) =>
      typeof candidate === "object" &&
      candidate !== null &&
      Reflect.get(candidate, "schema-id") === currentId,
  );
  if (typeof current !== "object" || current === null) {
    return undefined;
  }
  const rawFields: unknown = Reflect.get(current, "fields");
  if (!Array.isArray(rawFields)) {
    return undefined;
  }
  const fields: FieldDefinition[] = [];
  for (const raw of rawFields) {
    if (typeof raw !== "object" || raw === null) {
      return undefined;
    }
    const name: unknown = Reflect.get(raw, "name");
    const required: unknown = Reflect.get(raw, "required");
    const typeName: unknown = Reflect.get(raw, "type");
    if (typeof name !== "string" || typeof required !== "boolean" || typeof typeName !== "string") {
      return undefined;
    }
    // パーティション用のカラムは、ユーザーのカラムではない
    if (name !== PARTITION_COLUMN_NAME) {
      const type = ICEBERG_VALUE_TYPES[typeName];
      if (type === undefined) {
        // timestamp や variant を含むテーブルは、スキーマの拡張をまだ受け付けない
        return undefined;
      }
      fields.push({ name, type, nullable: !required });
    }
  }
  return fields;
}

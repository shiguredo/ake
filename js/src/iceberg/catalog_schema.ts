// カタログのレコードとスキーマから、読み書きに必要な値を取り出す。
//
// Iceberg の metadata.json は Wasm が組み立てる。ここでは、保存済みの metadata.json を
// 読み直して、カラム定義や shredding の構成を取り出す。

import { jsonColumnsOf, jsonShreddedKeysOf } from "../json.ts";
import type { JsonSchema } from "../json.ts";
import {
  isTimeTransform,
  normalizePartition,
  partitionFieldName,
  partitionTransformOf,
} from "../partition.ts";
import type { PartitionHistory } from "../partition.ts";
import { isValidFieldId, PARTITION_COLUMN_NAME } from "../schema.ts";
import type {
  PartitionDefinition,
  PartitionSpec,
  ColumnDefaults,
  ResolvedFieldDefinition,
  Schema,
  TableFieldIds,
} from "../schema.ts";
import type { SegmentInfo } from "../store.ts";
import type { CatalogRecord } from "./catalog.ts";
import type { ResolvedIcebergField, ResolvedIcebergSchema } from "./encode.ts";
import { SchemaMismatchError, UnsupportedFormatError } from "./errors.ts";

/** Iceberg のテーブルの種別 */
export type TableKind = "scalar" | "json";

/** IcebergStore で登録したテーブルの種別 */
export type RegisteredTable =
  | {
      readonly kind: "scalar";
      readonly schema: Schema;
      readonly fieldIds: TableFieldIds;
      readonly defaults: ColumnDefaults;
      /** partition spec の履歴と現在の spec */
      readonly partitions: PartitionHistory;
    }
  | {
      readonly kind: "json";
      readonly schema: JsonSchema;
      readonly fieldIds: TableFieldIds;
      /** partition spec の履歴と現在の spec */
      readonly partitions: PartitionHistory;
    };

// 旧形式では任意の JSON キーが値になり得る。値の先頭などではなく、プロパティ名で区別する。
const SHREDDING = "ake.shredded-columns-v2";
const LEGACY_SHREDDING = "ake.shredded-columns";
const SHREDDING_PROPERTIES = [SHREDDING, LEGACY_SHREDDING] as const;

/** エンジンが typed_value に書く順序で、キーと NULL 許容の記号を除いた型を記録する */
function encodedShredding(
  schema: JsonSchema,
  property: (typeof SHREDDING_PROPERTIES)[number],
): string | undefined {
  const columns = jsonColumnsOf(schema);
  const keys = jsonShreddedKeysOf(schema, columns);
  if (keys.length === 0) {
    return undefined;
  }
  if (property === LEGACY_SHREDDING) {
    // 旧形式では型とキーの境界を復元できない。分割せず、元の順序で連結した結果を照合する。
    return keys.join(",");
  }
  // jsonShreddedKeysOf でカラムの存在は検証済み。同じキーのカラムが複数ある場合は
  // Rust の JsonMapping::with_shredding と同じく、最初のカラムの型を使う。
  return JSON.stringify(
    keys.map((key) => ({ key, type: columns.find((column) => column.key === key)?.type })),
  );
}

/** 登録済みの構成を公開するときは、旧形式で開いたテーブルも新形式で書く */
export function shreddingPropertiesOf(
  registered: RegisteredTable,
): Readonly<Record<string, string>> {
  const value =
    registered.kind === "json" ? encodedShredding(registered.schema, SHREDDING) : undefined;
  return value === undefined ? {} : { [SHREDDING]: value };
}

/** 登録を必要としない保守処理では、記録されていない型を補わず元の形式を引き継ぐ */
export function storedShreddingProperties(record: CatalogRecord): Readonly<Record<string, string>> {
  const metadata = parseMetadataObject(record.metadataBytes);
  if (metadata === undefined) {
    throw new SchemaMismatchError(record.table);
  }
  const properties: unknown = Reflect.get(metadata, "properties");
  if (properties === undefined) {
    return {};
  }
  if (typeof properties !== "object" || properties === null || Array.isArray(properties)) {
    throw new SchemaMismatchError(record.table);
  }
  for (const name of SHREDDING_PROPERTIES) {
    const value: unknown = Reflect.get(properties, name);
    if (value !== undefined) {
      if (typeof value !== "string") {
        throw new SchemaMismatchError(record.table);
      }
      return { [name]: value };
    }
  }
  return {};
}

/** カタログと同じ形式で照合する。記録のない版は Shredding しない場合だけ開ける */
export function ensureShreddingMatches(
  record: CatalogRecord,
  schema: JsonSchema,
  additional?: Readonly<Record<string, string>>,
): Readonly<Record<string, string>> {
  const properties = storedShreddingProperties(record);
  const name = properties[LEGACY_SHREDDING] === undefined ? SHREDDING : LEGACY_SHREDDING;
  if (properties[name] !== encodedShredding(schema, name)) {
    throw new SchemaMismatchError(record.table);
  }
  // 再出力時の追加プロパティにも、カタログの記録と食い違う指定を許さない。
  for (const key of SHREDDING_PROPERTIES) {
    if (additional?.[key] !== undefined && additional[key] !== properties[key]) {
      throw new SchemaMismatchError(record.table);
    }
  }
  return properties;
}

/**
 * カタログに保存しているスキーマのカラム定義を返す
 *
 * 登録済みのスキーマは、まだコミットしていないカラム追加を反映している。そのスキーマで
 * ファイルを読むと、書き直していないファイルに無いカラムを要求してしまう。
 */
export function catalogFieldsOf(record: CatalogRecord): readonly ResolvedFieldDefinition[] {
  const fields = userFieldsOfMetadata(record.metadataBytes);
  if (fields === undefined) {
    throw new Error(`invalid scalar schema in catalog: table=${record.table}`);
  }
  return fields;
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

/** Iceberg の型を、スカラーと JSON の書き出しに使う型へ戻す */
export const ICEBERG_VALUE_TYPES: ReadonlyMap<string, ResolvedIcebergField["type"]> = new Map([
  ["boolean", "boolean"],
  ["int", "int32"],
  ["long", "int64"],
  ["float", "float32"],
  ["double", "float64"],
  ["binary", "binary"],
  ["string", "string"],
  ["timestamptz", "timestamp"],
  ["date", "date"],
  ["time", "time"],
  ["variant", "variant"],
]);

/** パーティションのフィールドの、最初の field ID。Rust 側の `PARTITION_FIELD_ID` と同じ値 */
const PARTITION_FIELD_ID = 1000;

/** metadata.json の partition spec の、Ake が書く 1 フィールド分 */
export interface MetadataPartitionField {
  /** ソースの field ID */
  readonly sourceId: number;
  /** パーティションのフィールドの field ID。履歴全体で共有する */
  readonly fieldId: number;
  /** パーティションのフィールド名。field ID から作る */
  readonly name: string;
  /** transform の名前 */
  readonly transform: string;
}

/** metadata.json の partition spec。フィールドの並び順を持つ */
export type MetadataPartitionSpec = readonly MetadataPartitionField[];

/**
 * metadata.json の partition spec を読む
 *
 * 読めない場合と、フィールドが 1 つも無い場合は undefined を返す。
 */
export function partitionSpecOfMetadata(
  metadataBytes: Uint8Array,
): MetadataPartitionSpec | undefined {
  const specs = partitionSpecsOfMetadata(metadataBytes);
  const defaultSpecId = defaultSpecIdOfMetadata(metadataBytes);
  if (specs === undefined || defaultSpecId === undefined) {
    return undefined;
  }
  return specs[defaultSpecId];
}

/**
 * metadata.json の partition spec の履歴を、spec ID の昇順で読む
 *
 * spec ID が 0 から連番でない場合と、フィールドを持たない spec がある場合は undefined を
 * 返す。古いデータファイルは作成時の spec ID の spec で読むため、履歴の順序と ID が
 * 欠けたりずれたりしてはならない。
 */
export function partitionSpecsOfMetadata(
  metadataBytes: Uint8Array,
): readonly MetadataPartitionSpec[] | undefined {
  const parsed = parseMetadataObject(metadataBytes);
  if (parsed === undefined) {
    return undefined;
  }
  const specsValue: unknown = Reflect.get(parsed, "partition-specs");
  if (!Array.isArray(specsValue)) {
    return undefined;
  }
  const candidates: readonly unknown[] = specsValue;
  const byId = new Map<number, object>();
  for (const candidate of candidates) {
    if (typeof candidate !== "object" || candidate === null) {
      return undefined;
    }
    const specId: unknown = Reflect.get(candidate, "spec-id");
    if (typeof specId !== "number" || !Number.isSafeInteger(specId) || byId.has(specId)) {
      return undefined;
    }
    byId.set(specId, candidate);
  }
  const specs: MetadataPartitionSpec[] = [];
  for (let specId = 0; specId < byId.size; specId += 1) {
    const spec = byId.get(specId);
    if (spec === undefined) {
      return undefined;
    }
    const parsedSpec = partitionFieldsOfSpec(spec);
    if (parsedSpec === undefined) {
      return undefined;
    }
    specs.push(parsedSpec);
  }
  return specs;
}

/** metadata.json の default-spec-id を返す。読めない場合は undefined を返す */
export function defaultSpecIdOfMetadata(metadataBytes: Uint8Array): number | undefined {
  const parsed = parseMetadataObject(metadataBytes);
  if (parsed === undefined) {
    return undefined;
  }
  const value: unknown = Reflect.get(parsed, "default-spec-id");
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

/**
 * metadata.json の現行スナップショットの `total-files-size` を返す
 *
 * `total-files-size` は現行スナップショットのデータファイルの合計バイト数であり、削除
 * ファイルは含まない。容量の上限を超えているかを、データファイルを 1 件ずつ集計せずに
 * 確かめるために使う。現行スナップショットがない場合や、値が読めない場合は undefined を
 * 返す。
 *
 * 根拠: Apache Iceberg Table Spec の「Optional Snapshot Summary Fields」節の
 * `total-files-size`。仕様は将来変更される可能性がある。
 */
export function currentSnapshotTotalFilesSizeOfMetadata(
  metadataBytes: Uint8Array,
): bigint | undefined {
  const parsed = parseMetadataObject(metadataBytes);
  if (parsed === undefined) {
    return undefined;
  }
  const currentId: unknown = Reflect.get(parsed, "current-snapshot-id");
  if (typeof currentId !== "number" || !Number.isSafeInteger(currentId)) {
    return undefined;
  }
  const snapshots: unknown = Reflect.get(parsed, "snapshots");
  if (!Array.isArray(snapshots)) {
    return undefined;
  }
  for (const snapshot of snapshots) {
    if (typeof snapshot === "object" && snapshot !== null) {
      const snapshotId: unknown = Reflect.get(snapshot, "snapshot-id");
      if (snapshotId === currentId) {
        const summary: unknown = Reflect.get(snapshot, "summary");
        if (typeof summary !== "object" || summary === null || Array.isArray(summary)) {
          return undefined;
        }
        const total: unknown = Reflect.get(summary, "total-files-size");
        // Iceberg の summary は文字列の map である。先頭に 0 を付けた表現は受け付けない
        if (typeof total !== "string" || !/^(?:0|[1-9][0-9]*)$/u.test(total)) {
          return undefined;
        }
        return BigInt(total);
      }
    }
  }
  return undefined;
}

/** Iceberg v3 の metadata.json のみを読み取る */
function parseMetadataObject(
  metadataBytes: Uint8Array,
  unsupportedVersion: "ignore" | "reject" = "ignore",
): object | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(metadataBytes));
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return undefined;
  }
  // Apache Iceberg Table Spec の Table Metadata Fields 節。現状は v3 のみを読み書きする。
  // 他の版に対応する際は、Wasm 側の版の検査と合わせて見直す。
  const version: unknown = Reflect.get(parsed, "format-version");
  if (version === 3) {
    return parsed;
  }
  if (version !== undefined && unsupportedVersion === "reject") {
    throw new UnsupportedFormatError(version);
  }
  return undefined;
}

/** metadata.json の spec 1 つ分から、フィールドの並びを読む */
function partitionFieldsOfSpec(spec: object): MetadataPartitionSpec | undefined {
  const fields: unknown = Reflect.get(spec, "fields");
  if (!Array.isArray(fields) || fields.length === 0) {
    return undefined;
  }
  const result: MetadataPartitionField[] = [];
  for (const field of fields) {
    if (typeof field !== "object" || field === null) {
      return undefined;
    }
    const sourceId: unknown = Reflect.get(field, "source-id");
    const fieldId: unknown = Reflect.get(field, "field-id");
    const name: unknown = Reflect.get(field, "name");
    const transform: unknown = Reflect.get(field, "transform");
    if (
      typeof sourceId !== "number" ||
      typeof fieldId !== "number" ||
      !Number.isSafeInteger(fieldId) ||
      typeof name !== "string" ||
      typeof transform !== "string"
    ) {
      return undefined;
    }
    // field ID と名前は履歴全体で共有するため、どちらも読めなければ spec を特定できない
    result.push({ sourceId, fieldId, name, transform });
  }
  return result;
}

/**
 * metadata.json の partition spec の履歴を、Ake の指定に戻す
 *
 * 値 transform のソースは、metadata.json のスキーマの field ID からカラム名を解決する。
 * 読めない場合は undefined を返す。
 */
export function partitionHistoryOfMetadata(
  metadataBytes: Uint8Array,
  ids = fieldIdsOfMetadata(metadataBytes),
): PartitionHistory | undefined {
  const specs = partitionSpecsOfMetadata(metadataBytes);
  const defaultSpecId = defaultSpecIdOfMetadata(metadataBytes);
  if (specs === undefined || defaultSpecId === undefined || ids === undefined) {
    return undefined;
  }
  const fieldNames = new Map([
    ...ids.fields.map(({ id, name }) => [id, name] as const),
    [ids.partitionColumnId, PARTITION_COLUMN_NAME] as const,
  ]);
  const definitions: (readonly PartitionDefinition[])[] = [];
  for (const spec of specs) {
    const converted: PartitionDefinition[] = [];
    for (const field of spec) {
      const transform = partitionTransformOf(field.transform);
      if (transform === undefined) {
        return undefined;
      }
      const sourceName = fieldNames.get(field.sourceId);
      if (sourceName === undefined) {
        return undefined;
      }
      if (sourceName === PARTITION_COLUMN_NAME) {
        // 時間 transform のソースは、Ake の合成 timestamp カラムだけである
        if (!isTimeTransform(transform)) {
          return undefined;
        }
        converted.push({ transform });
      } else {
        if (isTimeTransform(transform)) {
          return undefined;
        }
        converted.push({ column: sourceName, transform });
      }
    }
    try {
      definitions.push(normalizePartition(converted));
    } catch {
      return undefined;
    }
  }
  if (definitions.length === 0 || defaultSpecId >= definitions.length) {
    return undefined;
  }
  return {
    specs: definitions,
    currentSpecId: defaultSpecId,
  };
}

/**
 * 登録しようとしているパーティションの指定の履歴を、metadata.json と比べる形にする
 *
 * 値 transform のソースは、ユーザーのカラムの保存済み field ID になる。時間 transform の
 * ソースは、Ake の合成 timestamp カラムである。partition field ID は履歴全体で共有し、同じ
 * ソースと transform のフィールドには既存の ID を再利用し、新しいフィールドだけ最後の ID の
 * 次から採番する。名前は field ID から作る。Rust 側の `partition_field_ids` と
 * `partition_field_name` と同じ規則である。
 *
 * 根拠: Apache Iceberg Table Spec の "Partitioning" 節。partition field ID はテーブル全体で
 * 一意であり、同じ partition field (source-id と transform の組) には同じ ID を使う。仕様は
 * バージョン付きだが、将来変更される可能性がある。
 */
export function expectedPartitionSpecs(
  specs: readonly (readonly PartitionDefinition[])[],
  ids: TableFieldIds,
): readonly MetadataPartitionSpec[] {
  const fieldIds = new Map(ids.fields.map(({ name, id }) => [name, id]));
  const assigned = new Map<string, number>();
  let next = PARTITION_FIELD_ID;
  return specs.map((spec) =>
    normalizePartition(spec).map((field) => {
      let sourceId: number | undefined;
      if (isTimeTransform(field.transform)) {
        sourceId = ids.partitionColumnId;
      } else if (field.column !== undefined) {
        sourceId = fieldIds.get(field.column);
      }
      if (sourceId === undefined) {
        throw new RangeError(`unknown partition source column: column=${field.column}`);
      }
      // 同じソースと transform の組には、履歴で先に割り当てた ID を再利用する
      const key = `${sourceId}\u0000${field.transform}`;
      let fieldId = assigned.get(key);
      if (fieldId === undefined) {
        fieldId = next;
        next += 1;
        assigned.set(key, fieldId);
      }
      return {
        sourceId,
        fieldId,
        name: partitionFieldName(fieldId),
        transform: field.transform,
      };
    }),
  );
}

/**
 * 1 つのパーティションの指定を、metadata.json と比べる形にする
 *
 * 履歴の先頭の spec として扱う。履歴全体を比べる場合は [`expectedPartitionSpecs`] を使う。
 */
export function expectedPartitionSpec(
  partition: PartitionSpec,
  ids: TableFieldIds,
): MetadataPartitionSpec {
  return expectedPartitionSpecs([normalizePartition(partition)], ids)[0] ?? [];
}

/**
 * 対象版のスキーマ全体を検証し、読み取りと書き出しで同じ ID を使う
 *
 * 追記専用の Ake では削除済みカラムがなく、last-column-id は合成カラムを含む最大 ID と
 * 一致する。ユーザーカラムは ID 順ではなく、スキーマに記録した順序のまま返す。
 */
export function resolvedSchemaOfMetadata(
  metadataBytes: Uint8Array,
  unsupportedVersion: "ignore" | "reject" = "ignore",
): ResolvedIcebergSchema | undefined {
  return resolvedSchemaOfObject(parseMetadataObject(metadataBytes, unsupportedVersion));
}

/** 版を検査した metadata.json のオブジェクトから現在のスキーマを復元する */
function resolvedSchemaOfObject(parsed: object | undefined): ResolvedIcebergSchema | undefined {
  if (parsed === undefined) {
    return undefined;
  }
  const rawFields = currentSchemaFieldsOfMetadata(parsed);
  if (rawFields === undefined) {
    return undefined;
  }
  const names = new Set<string>();
  const ids = new Set<number>();
  const fields: ResolvedIcebergField[] = [];
  let partitionColumnId: number | undefined;
  let maximum = 0;
  for (const raw of rawFields) {
    if (typeof raw !== "object" || raw === null) {
      return undefined;
    }
    const name: unknown = Reflect.get(raw, "name");
    const id: unknown = Reflect.get(raw, "id");
    const typeName: unknown = Reflect.get(raw, "type");
    const required: unknown = Reflect.get(raw, "required");
    if (
      typeof name !== "string" ||
      name.length === 0 ||
      names.has(name) ||
      !isValidFieldId(id) ||
      ids.has(id) ||
      typeof typeName !== "string" ||
      typeof required !== "boolean"
    ) {
      return undefined;
    }
    names.add(name);
    ids.add(id);
    maximum = Math.max(maximum, id);
    if (name === PARTITION_COLUMN_NAME) {
      if (raw !== rawFields.at(-1) || typeName !== "timestamptz" || required) {
        return undefined;
      }
      partitionColumnId = id;
    } else {
      const type = ICEBERG_VALUE_TYPES.get(typeName);
      if (type === undefined) {
        return undefined;
      }
      fields.push({ name, id, type, nullable: !required });
    }
  }
  if (
    fields.length === 0 ||
    partitionColumnId === undefined ||
    Reflect.get(parsed, "last-column-id") !== maximum
  ) {
    return undefined;
  }
  return { fields, partitionColumnId };
}

/** エンジンに登録する列名と ID の対応は、検証済みのスキーマから切り出す */
export function fieldIdsOfMetadata(metadataBytes: Uint8Array): TableFieldIds | undefined {
  const schema = resolvedSchemaOfMetadata(metadataBytes);
  if (schema === undefined) {
    return undefined;
  }
  return {
    fields: schema.fields.map(({ name, id }) => ({ name, id })),
    partitionColumnId: schema.partitionColumnId,
  };
}

/**
 * ユーザーのカラム定義を返す
 *
 * JSON 固有の型を含むスキーマをスカラーテーブルとして扱わない。Iceberg の timestamp は
 * UTC の instant であり、JS の timestamp として扱えるため拒否しない。
 */
export function userFieldsOfMetadata(
  metadataBytes: Uint8Array,
): readonly ResolvedFieldDefinition[] | undefined {
  const fields = resolvedSchemaOfMetadata(metadataBytes)?.fields;
  return fields !== undefined &&
    fields.every((field): field is ResolvedFieldDefinition => field.type !== "variant")
    ? fields
    : undefined;
}

/** metadata.json の現在のスキーマの fields を、生の JSON のまま読む */
function currentSchemaFieldsOfMetadata(parsed: object): readonly unknown[] | undefined {
  const schemasValue: unknown = Reflect.get(parsed, "schemas");
  const currentId: unknown = Reflect.get(parsed, "current-schema-id");
  if (
    !Array.isArray(schemasValue) ||
    typeof currentId !== "number" ||
    !Number.isSafeInteger(currentId) ||
    currentId < 0
  ) {
    return undefined;
  }
  const matches: unknown[] = schemasValue.filter(
    (candidate) =>
      typeof candidate === "object" &&
      candidate !== null &&
      Reflect.get(candidate, "schema-id") === currentId,
  );
  const [current] = matches;
  if (
    matches.length !== 1 ||
    typeof current !== "object" ||
    current === null ||
    Reflect.get(current, "type") !== "struct"
  ) {
    return undefined;
  }
  const rawFields: unknown = Reflect.get(current, "fields");
  return Array.isArray(rawFields) ? rawFields : undefined;
}

/**
 * metadata.json から、テーブルの種別を判定する
 *
 * JSON テーブルは、JSON の全体を入れる payload を VARIANT のカラムとして持ち、その型は
 * metadata.json に `variant` として現れる。Ake のスカラーカラムのテーブルは VARIANT を
 * 持てないため、現在のスキーマに `variant` のカラムがあれば JSON テーブルと判定できる。
 * Shredding の構成は properties に記録するが、Shredding しない JSON テーブルでは記録が
 * 無いため、判定には使わない。
 */
export function tableKindOfMetadata(metadataBytes: Uint8Array): TableKind | undefined {
  // 登録時の種別判定は Wasm のスキーマ照合より先に行う。明示された版が未対応なら、
  // スキーマの破損と区別して、照合まで進んだ場合と同じエラーを呼び出し元に伝える。
  const schema = resolvedSchemaOfObject(parseMetadataObject(metadataBytes, "reject"));
  if (schema === undefined) {
    return undefined;
  }
  return schema.fields.some(({ type }) => type === "variant") ? "json" : "scalar";
}

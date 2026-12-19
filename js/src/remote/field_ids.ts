// push ではローカルの field ID を変えず、カタログから返された ID に送信分だけ合わせる。

import { readParquetTail } from "../api/parquet.ts";
import { ICEBERG_VALUE_TYPES } from "../iceberg/catalog_schema.ts";
import { planParquetForPush } from "../iceberg/encode.ts";
import type { ResolvedIcebergField } from "../iceberg/encode.ts";
import { isTimeTransform, partitionFieldName, partitionTransformOf } from "../partition.ts";
import { isValidFieldId, PARTITION_COLUMN_NAME } from "../schema.ts";
import type { PartitionDefinition } from "../schema.ts";
import type { SegmentInfo, Snapshot } from "../store.ts";
import { IcebergRestProtocolError } from "./iceberg_rest_types.ts";
import type { PartitionSpec, Schema, TableMetadata } from "./iceberg_rest_types.ts";
import type { JsonValue } from "./json.ts";
import { PushStateInitializationRequiredError } from "./push_errors.ts";
import { isValidPartitionFieldId } from "./push_state.ts";
import type { PushBinding } from "./push_state.ts";

// Apache Parquet Format の README.md "File format" に従い、末尾にはリトルエンディアンの
// メタデータ長 4 バイトと Magic Bytes 4 バイトがある。将来変更される可能性がある。
const PARQUET_TRAILER_BYTES = 8;

/** partition の要約に書く値の型 */
type PartitionSummaryKind = "int" | "long" | "string" | "void";

/** テーブル作成には ID を含む元の定義を使い、manifest の生成には Ake の指定を使う */
export interface TableShape {
  readonly tableUuid: string;
  readonly schema: Schema;
  readonly partitionSpec: PartitionSpec;
  readonly partition: readonly PartitionDefinition[];
  readonly partitionColumnId: number;
}

/** partition spec の各フィールドについて、manifest list に書く要約の値の型を返す */
export function partitionSummaryKindsOf(shape: TableShape): readonly PartitionSummaryKind[] {
  return shape.partition.map((definition) => {
    if (definition.transform === "void") {
      return "void";
    }
    // 時間 transform と bucket の結果は int である
    if (definition.column === undefined || definition.transform !== "identity") {
      return "int";
    }
    const field = shape.schema.fields.find((candidate) => candidate.name === definition.column);
    if (field === undefined) {
      throw new Error(`partition source column is missing: column=${definition.column}`);
    }
    if (field.type === "int") {
      return "int";
    }
    if (field.type === "long") {
      return "long";
    }
    if (field.type === "string") {
      return "string";
    }
    throw new Error(
      `unsupported partition source type for push: column=${definition.column}, type=${typeNameOf(field.type)}`,
    );
  });
}

/** 入れ子の型に含まれる既定値や大きな整数を展開せず、型名だけを診断に使う */
function typeNameOf(type: JsonValue | undefined): string {
  if (typeof type === "string") {
    return type;
  }
  if (
    type !== null &&
    typeof type === "object" &&
    "type" in type &&
    typeof type["type"] === "string"
  ) {
    return type["type"];
  }
  return type === undefined ? "missing" : "invalid";
}

/** ローカルとリモートの両方で、push が扱える定義かを確かめる */
export function tableShapeOf(metadata: TableMetadata): TableShape {
  if (
    metadata.hasEncryptionKeys === true ||
    metadata.snapshots.some((snapshot) => snapshot.keyId !== undefined)
  ) {
    throw new IcebergRestProtocolError("encrypted remote iceberg tables are not supported");
  }
  const matches = metadata.schemas.filter(
    (candidate) => candidate.schemaId === metadata.currentSchemaId,
  );
  const [schema] = matches;
  if (matches.length !== 1 || schema === undefined) {
    throw new Error(
      `iceberg metadata must have a unique current schema: schema-id=${metadata.currentSchemaId}, expected=1, actual=${matches.length}`,
    );
  }
  const start = schema.fields.at(-1);
  if (start?.name !== PARTITION_COLUMN_NAME || start.type !== "timestamptz" || start.required) {
    const actual =
      start === undefined
        ? "missing"
        : `${start.name}:${typeNameOf(start.type)}:${start.required ? "required" : "optional"}`;
    throw new Error(
      `table schema must end with the Ake partition column: expected=${PARTITION_COLUMN_NAME}:timestamptz:optional, actual=${actual}`,
    );
  }
  const names = new Map<number, string>();
  const seen = new Set<string>();
  for (const field of schema.fields) {
    if (!isValidFieldId(field.id) || names.has(field.id)) {
      throw new Error(
        `table schema has an invalid field id: field=${field.name}, id=${String(field.id)}`,
      );
    }
    if (field.name === "" || seen.has(field.name)) {
      throw new Error(`table schema has an invalid field name: field=${field.name}`);
    }
    seen.add(field.name);
    names.set(field.id, field.name);
  }
  const [partitionSpec] = metadata.partitionSpecs;
  if (
    metadata.partitionSpecs.length !== 1 ||
    metadata.defaultSpecId !== 0 ||
    partitionSpec?.specId !== 0
  ) {
    throw new Error(
      `remote push supports only a single partition spec: expectedCount=1, actualCount=${metadata.partitionSpecs.length}, ` +
        `expectedDefaultId=0, actualDefaultId=${metadata.defaultSpecId}, expectedId=0, actualId=${partitionSpec?.specId ?? "missing"}`,
    );
  }
  // Apache Iceberg Table Spec v3 "Partitioning" に従い、partition field の ID 空間を
  // カラムのものとは独立に扱う。将来変更される可能性がある。名前は Rust が ID から生成する。
  const ids = new Set<number>();
  const partition = partitionSpec.fields.map((field): PartitionDefinition => {
    if (!isValidPartitionFieldId(field.fieldId) || ids.has(field.fieldId)) {
      throw new Error(`invalid partition field id: field-id=${field.fieldId}`);
    }
    ids.add(field.fieldId);
    if (field.name !== partitionFieldName(field.fieldId)) {
      throw new Error(
        `unsupported partition field name: field-id=${field.fieldId}, expected=${partitionFieldName(field.fieldId)}, actual=${field.name}`,
      );
    }
    const transform = partitionTransformOf(field.transform);
    if (transform === undefined) {
      throw new Error(`unsupported partition transform for push: transform=${field.transform}`);
    }
    const column = names.get(field.sourceId);
    if (column === undefined || isTimeTransform(transform) !== (column === PARTITION_COLUMN_NAME)) {
      throw new Error(`unsupported partition source for push: source-id=${field.sourceId}`);
    }
    return column === PARTITION_COLUMN_NAME ? { transform } : { column, transform };
  });
  return {
    tableUuid: metadata.tableUuid,
    schema,
    partitionSpec,
    partition,
    partitionColumnId: start.id,
  };
}

/**
 * Iceberg の型名を、Ake のフィールドの型に変換する。
 * 根拠: Apache Iceberg Table Spec v3 "Schemas and Data Types"。
 * 将来の仕様で型の種類や対応が変更される可能性がある。
 */
function fieldTypeOf(type: JsonValue): ResolvedIcebergField["type"] {
  const resolved = typeof type === "string" ? ICEBERG_VALUE_TYPES.get(type) : undefined;
  if (resolved === undefined) {
    throw new Error(
      `unsupported iceberg field type for push: expected=primitive or variant, actual=${typeNameOf(type)}`,
    );
  }
  return resolved;
}

/**
 * 列の順、名前、型、必須性、パーティションの定義は一致させ、ID だけを対応付ける。
 * 初回に採番が違うテーブルへ送ることと、以降に同名の別の列へ送ることを区別する。
 */
export function remoteBindingOf(local: TableShape, remote: TableShape, previous?: PushBinding) {
  if (previous !== undefined) {
    if (previous.localTableUuid !== local.tableUuid) {
      throw new PushStateInitializationRequiredError(
        `local table uuid changed since the first push: expected=${previous.localTableUuid}, actual=${local.tableUuid}`,
      );
    }
    if (previous.remoteTableUuid !== remote.tableUuid) {
      throw new PushStateInitializationRequiredError(
        `remote table uuid changed since the first push: expected=${previous.remoteTableUuid}, actual=${remote.tableUuid}`,
      );
    }
    if (previous.fields.length > local.schema.fields.length) {
      throw new PushStateInitializationRequiredError(
        `a previously bound field id is missing: expectedMinimum=${previous.fields.length}, actual=${local.schema.fields.length}`,
      );
    }
    if (previous.partitionFields.length !== local.partitionSpec.fields.length) {
      throw new PushStateInitializationRequiredError(
        `partition field id count changed since the first push: expected=${previous.partitionFields.length}, actual=${local.partitionSpec.fields.length}`,
      );
    }
  }
  if (local.schema.fields.length !== remote.schema.fields.length) {
    throw new Error(
      `remote table schema differs from the local table: field count mismatch: expected=${local.schema.fields.length}, actual=${remote.schema.fields.length}`,
    );
  }
  const fieldIdMapping = new Map<number, number>();
  const fields: ResolvedIcebergField[] = [];
  const columnIds: PushBinding["fields"][number][] = [];
  // 末尾追加は以前のユーザー列より後、かつ合成列より前にだけ認める。
  const previousUserFields = previous?.fields.slice(0, -1);
  for (const [index, field] of local.schema.fields.entries()) {
    const target = remote.schema.fields[index];
    if (
      target === undefined ||
      field.name !== target.name ||
      field.required !== target.required ||
      typeNameOf(field.type) !== typeNameOf(target.type)
    ) {
      throw new Error(
        `remote table schema differs from the local table: index=${index}, expectedField=${field.name}, actualField=${target?.name}, ` +
          `expectedType=${typeNameOf(field.type)}, actualType=${typeNameOf(target?.type)}, expectedRequired=${field.required}, actualRequired=${target?.required}`,
      );
    }
    if (typeof field.type !== "string" || typeof target.type !== "string") {
      // 構造型はオブジェクトの参照で比較され、型名だけでは中身の一致を確かめられない。
      // push が扱うのは primitive と variant だけであり、未対応の型として拒否する。
      throw new TypeError(
        `unsupported iceberg field type for push: expected=primitive or variant, actual=${typeNameOf(field.type)}`,
      );
    }
    const saved =
      field.name === PARTITION_COLUMN_NAME ? previous?.fields.at(-1) : previousUserFields?.[index];
    if (
      saved !== undefined &&
      (saved.name !== field.name || saved.localId !== field.id || saved.remoteId !== target.id)
    ) {
      throw new PushStateInitializationRequiredError(
        `push field id mapping changed: index=${index}, expectedField=${saved.name}, actualField=${field.name}, ` +
          `expectedLocalId=${saved.localId}, expectedRemoteId=${saved.remoteId}, actualLocalId=${field.id}, actualRemoteId=${target.id}`,
      );
    }
    columnIds.push({ name: field.name, localId: field.id, remoteId: target.id });
    fieldIdMapping.set(field.id, target.id);
    if (target.id !== remote.partitionColumnId) {
      fields.push({
        id: target.id,
        name: target.name,
        type: fieldTypeOf(target.type),
        nullable: !target.required,
      });
    }
  }
  if (local.partitionSpec.fields.length !== remote.partitionSpec.fields.length) {
    throw new Error(
      `remote table partition spec differs from the local table: field count mismatch: expected=${local.partitionSpec.fields.length}, actual=${remote.partitionSpec.fields.length}`,
    );
  }
  const partitionFieldIds: number[] = [];
  const partitionFields: PushBinding["partitionFields"][number][] = [];
  for (const [index, field] of local.partitionSpec.fields.entries()) {
    const target = remote.partitionSpec.fields[index];
    const sourceId = fieldIdMapping.get(field.sourceId);
    if (
      target === undefined ||
      sourceId !== target.sourceId ||
      field.transform !== target.transform
    ) {
      throw new Error(
        `remote table partition spec differs from the local table: index=${index}, expectedSourceId=${sourceId}, actualSourceId=${target?.sourceId}, ` +
          `expectedTransform=${field.transform}, actualTransform=${target?.transform}`,
      );
    }
    const saved = previous?.partitionFields[index];
    if (
      saved !== undefined &&
      (saved.localId !== field.fieldId ||
        saved.remoteId !== target.fieldId ||
        saved.sourceId !== field.sourceId ||
        saved.transform !== field.transform)
    ) {
      throw new PushStateInitializationRequiredError(
        `push partition field id mapping changed: index=${index}, ` +
          `expectedLocalId=${saved.localId}, expectedRemoteId=${saved.remoteId}, actualLocalId=${field.fieldId}, actualRemoteId=${target.fieldId}, ` +
          `expectedSourceId=${saved.sourceId}, actualSourceId=${field.sourceId}, expectedTransform=${saved.transform}, actualTransform=${field.transform}`,
      );
    }
    partitionFields.push({
      localId: field.fieldId,
      remoteId: target.fieldId,
      sourceId: field.sourceId,
      transform: field.transform,
    });
    partitionFieldIds.push(target.fieldId);
  }
  const identity: PushBinding = {
    localTableUuid: local.tableUuid,
    remoteTableUuid: remote.tableUuid,
    fields: columnIds,
    partitionFields,
  };
  return {
    identity,
    fields,
    partitionColumnId: remote.partitionColumnId,
    partitionFieldIds,
    fieldIdMapping,
  };
}

/** 送信前に、生成したテーブルの定義がカタログと ID まで一致することを確かめる */
export function assertSameTableShape(remote: TableShape, generated: TableShape): void {
  if (remote.schema.schemaId !== generated.schema.schemaId) {
    throw new Error(
      `generated table schema id differs: expected=${remote.schema.schemaId}, actual=${generated.schema.schemaId}`,
    );
  }
  const { identity } = remoteBindingOf(generated, remote);
  for (const field of identity.fields) {
    if (field.localId !== field.remoteId) {
      throw new Error(
        `generated table field ids differ: field=${field.name}, expected=${field.remoteId}, actual=${field.localId}`,
      );
    }
  }
  for (const [index, field] of identity.partitionFields.entries()) {
    if (field.localId !== field.remoteId) {
      throw new Error(
        `generated table partition field ids differ: index=${index}, expected=${field.remoteId}, actual=${field.localId}`,
      );
    }
  }
}

/** 列 ID がすべて同じ場合も予約列の有無を確認し、変換不要なら元のファイルを返す */
async function fileWithRemoteIds(
  file: File,
  fromIds: readonly number[],
  toIds: readonly number[],
): Promise<File> {
  if (!Number.isSafeInteger(file.size)) {
    throw new RangeError(`parquet file size exceeds the safe integer range: size=${file.size}`);
  }
  const { tail, size } = await readParquetTail(file);
  const plan = await planParquetForPush(
    tail.subarray(0, -PARQUET_TRAILER_BYTES),
    BigInt(size - tail.byteLength),
    fromIds,
    toIds,
  );
  if (plan === undefined) {
    return file;
  }
  // Wasm が検証した元ファイル内の範囲なので、両端は size 以下の安全な整数である。
  // ページは File.slice() で参照し、バイト列をメモリに複写しない。
  const parts: BlobPart[] = [];
  for (let index = 0; index < plan.ranges.length; index += 2) {
    const start = plan.ranges[index];
    const end = plan.ranges[index + 1];
    if (start === undefined || end === undefined) {
      throw new Error(`incomplete parquet page range: index=${index}`);
    }
    parts.push(file.slice(Number(start), Number(end)));
  }
  const trailer = tail.slice(-PARQUET_TRAILER_BYTES);
  new DataView(trailer.buffer).setUint32(0, plan.metadata.byteLength, true);
  parts.push(new Uint8Array(plan.metadata), trailer);
  return new File(parts, file.name);
}

/**
 * 送信する Parquet の列 ID を変換し、ローカルで実体化した行リネージは取り除く。
 * 変換後の File と長さを同じスナップショットで渡し、manifest とアップロードで参照する
 * ファイルを一致させる。
 */
export async function snapshotWithRemoteIds(
  snapshot: Snapshot,
  mapping: ReadonlyMap<number, number>,
): Promise<Snapshot> {
  const files = new Map<SegmentInfo, File>();
  let changed = false;
  const fromIds = [...mapping.keys()];
  const toIds = [...mapping.values()];
  for (const segment of snapshot.segments) {
    const file = await snapshot.getFile(segment);
    const translated = await fileWithRemoteIds(file, fromIds, toIds);
    if (translated === file) {
      files.set(segment, file);
    } else {
      files.set({ ...segment, bytes: BigInt(translated.size) }, translated);
      changed = true;
    }
  }
  if (!changed) {
    return snapshot;
  }
  return {
    segments: [...files.keys()],
    getFile: (segment) => {
      const file = files.get(segment);
      if (file === undefined) {
        return Promise.reject(
          new Error(`no translated data file for segment: path=${segment.path}`),
        );
      }
      return Promise.resolve(file);
    },
    close: snapshot.close,
  };
}

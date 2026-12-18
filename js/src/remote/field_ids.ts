// push ではローカルの field ID を変えず、カタログから返された ID に送信分だけ合わせる。

import { readParquetTail } from "../api/parquet.ts";
import { rewriteParquetFooterFieldIds } from "../iceberg/encode.ts";
import type { ResolvedIcebergField } from "../iceberg/encode.ts";
import { isTimeTransform, partitionFieldName, partitionTransformOf } from "../partition.ts";
import { isValidFieldId, PARTITION_COLUMN_NAME } from "../schema.ts";
import type { PartitionDefinition } from "../schema.ts";
import type { SegmentInfo, Snapshot } from "../store.ts";
import type { PartitionSpec, Schema, TableMetadata } from "./iceberg_rest_types.ts";
import type { JsonValue } from "./json.ts";
import type { PushBinding } from "./push_state.ts";

/** テーブル作成には ID を含む元の定義を使い、manifest の生成には Ake の指定を使う */
export interface TableShape {
  readonly tableUuid: string;
  readonly schema: Schema;
  readonly partitionSpec: PartitionSpec;
  readonly partition: readonly PartitionDefinition[];
  readonly partitionColumnId: number;
}

/** ローカルとリモートの両方で、push が扱える定義かを確かめる */
export function tableShapeOf(metadata: TableMetadata): TableShape {
  const matches = metadata.schemas.filter(
    (candidate) => candidate.schemaId === metadata.currentSchemaId,
  );
  const [schema] = matches;
  if (matches.length !== 1 || schema === undefined) {
    throw new Error(
      `iceberg metadata must have a unique current schema: schema-id=${metadata.currentSchemaId}`,
    );
  }
  const start = schema.fields.at(-1);
  if (start?.name !== PARTITION_COLUMN_NAME || start.type !== "timestamptz" || start.required) {
    throw new Error("table schema must end with the Ake partition column");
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
    throw new Error("remote push supports only a single partition spec with id 0");
  }
  // partition field の ID 空間はカラムのものと独立している。名前は Rust が ID から生成する。
  const ids = new Set<number>();
  const partition = partitionSpec.fields.map((field): PartitionDefinition => {
    if (field.fieldId <= 0 || ids.has(field.fieldId)) {
      throw new Error(`invalid partition field id: field-id=${field.fieldId}`);
    }
    ids.add(field.fieldId);
    if (field.name !== partitionFieldName(field.fieldId)) {
      throw new Error(
        `unsupported partition field name: name=${field.name}, field-id=${field.fieldId}`,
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

/** Iceberg の型名を、Ake のフィールドの型に変換する */
function fieldTypeOf(type: JsonValue): ResolvedIcebergField["type"] {
  if (typeof type !== "string") {
    throw new TypeError("push supports only primitive and variant iceberg fields");
  }
  switch (type) {
    case "boolean":
    case "binary":
    case "string":
    case "variant": {
      return type;
    }
    case "int": {
      return "int32";
    }
    case "long": {
      return "int64";
    }
    case "float": {
      return "float32";
    }
    case "double": {
      return "float64";
    }
    case "timestamptz": {
      return "timestamp";
    }
    default: {
      throw new Error(`unsupported iceberg field type for push: type=${type}`);
    }
  }
}

/**
 * 列の順、名前、型、必須性、パーティションの定義は一致させ、ID だけを対応付ける。
 * 初回に採番が違うテーブルへ送ることと、以降に同名の別の列へ送ることを区別する。
 */
export function remoteBindingOf(local: TableShape, remote: TableShape, previous?: PushBinding) {
  if (previous !== undefined) {
    if (previous.localTableUuid !== local.tableUuid) {
      throw new Error("local table uuid changed since the first push");
    }
    if (previous.remoteTableUuid !== remote.tableUuid) {
      throw new Error("remote table uuid changed since the first push");
    }
    if (previous.fields.length > local.schema.fields.length) {
      throw new Error("a previously bound field id is missing");
    }
    if (previous.partitionFields.length !== local.partitionSpec.fields.length) {
      throw new Error("partition field id count changed since the first push");
    }
  }
  if (local.schema.fields.length !== remote.schema.fields.length) {
    throw new Error("remote table schema differs from the local table: field count mismatch");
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
      field.type !== target.type
    ) {
      throw new Error(
        `remote table schema differs from the local table: field=${field.name}, index=${index}`,
      );
    }
    const saved =
      field.name === PARTITION_COLUMN_NAME ? previous?.fields.at(-1) : previousUserFields?.[index];
    if (
      saved !== undefined &&
      (saved.name !== field.name || saved.localId !== field.id || saved.remoteId !== target.id)
    ) {
      throw new Error(`push field id mapping changed: field=${field.name}`);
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
      "remote table partition spec differs from the local table: field count mismatch",
    );
  }
  const partitionFieldIds: number[] = [];
  const partitionFields: PushBinding["partitionFields"][number][] = [];
  for (const [index, field] of local.partitionSpec.fields.entries()) {
    const target = remote.partitionSpec.fields[index];
    if (
      target === undefined ||
      fieldIdMapping.get(field.sourceId) !== target.sourceId ||
      field.transform !== target.transform
    ) {
      throw new Error(`remote table partition spec differs from the local table: index=${index}`);
    }
    const saved = previous?.partitionFields[index];
    if (
      saved !== undefined &&
      (saved.localId !== field.fieldId ||
        saved.remoteId !== target.fieldId ||
        saved.sourceId !== field.sourceId ||
        saved.transform !== field.transform)
    ) {
      throw new Error(`push partition field id mapping changed: index=${index}`);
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
  const { fieldIdMapping, partitionFieldIds } = remoteBindingOf(generated, remote);
  if (
    remote.schema.schemaId !== generated.schema.schemaId ||
    [...fieldIdMapping].some(([from, to]) => from !== to) ||
    partitionFieldIds.some((id, index) => id !== generated.partitionSpec.fields[index]?.fieldId)
  ) {
    throw new Error("generated table field ids differ from the remote table");
  }
}

/**
 * 送信する Parquet の Footer だけを変換する。ID は可変長なので、変換後の File と長さを
 * 同じスナップショットで渡し、manifest とアップロードで参照するファイルを一致させる。
 */
export async function snapshotWithRemoteIds(
  snapshot: Snapshot,
  mapping: ReadonlyMap<number, number>,
): Promise<Snapshot> {
  if ([...mapping].every(([from, to]) => from === to)) {
    return snapshot;
  }
  const files = new Map<SegmentInfo, File>();
  const fromIds = [...mapping.keys()];
  const toIds = [...mapping.values()];
  for (const segment of snapshot.segments) {
    const file = await snapshot.getFile(segment);
    const { tail } = await readParquetTail(file);
    const metadata = await rewriteParquetFooterFieldIds(tail.subarray(0, -8), fromIds, toIds);
    const trailer = tail.slice(-8);
    new DataView(trailer.buffer).setUint32(0, metadata.byteLength, true);
    // ページは元ファイルの範囲を参照し、バイト列をメモリに複写しない。
    const translated = new File(
      [file.slice(0, -tail.byteLength), new Uint8Array(metadata), trailer],
      file.name,
    );
    files.set({ ...segment, bytes: BigInt(translated.size) }, translated);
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

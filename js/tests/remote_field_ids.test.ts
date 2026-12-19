// oxlint-disable import/max-dependencies -- エンジン、Parquet、カタログ、REST の型をまたいで push の経路を検証するため
//
// 実際に書き出した Parquet と metadata を使い、REST Catalog の採番に合わせる経路を通す。

import { assert, test } from "vite-plus/test";

import {
  buildIcebergTable,
  SchemaMismatchError,
  UnsupportedFormatError,
} from "../src/api/index.ts";
import { readParquetColumns, readParquetFooter, readParquetVariants } from "../src/api/parquet.ts";
import type { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { shreddingPropertiesOf } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, fieldsForJson, resolvedSchemaOf } from "../src/iceberg/export.ts";
import { jsonColumnsOf } from "../src/json.ts";
import { normalizePartition, partitionFieldName } from "../src/partition.ts";
import {
  assertSameTableShape,
  remoteBindingOf,
  snapshotWithRemoteIds,
  tableShapeOf,
} from "../src/remote/field_ids.ts";
import {
  createTableRequestToJson,
  parseTableMetadataBytes as metadataOf,
} from "../src/remote/iceberg_rest_types.ts";
import { readManifestList } from "../src/remote/manifest_list.ts";
import { partitionSummaryKindsOf } from "../src/remote/push.ts";
import { fieldsOf, PARTITION_COLUMN_NAME } from "../src/schema.ts";
import type { FieldDefinition, PartitionDefinition, PartitionSpec } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import type { Snapshot } from "../src/store.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  readMetadata,
  SCHEMA,
  snapshotOf,
  snapshotWithAddedColumn,
  startTestEngine,
  TABLE,
} from "./helpers/iceberg_records.ts";

/** エンジンまたはカタログが確定した、合成列を含むスキーマ */
type ResolvedSchema = ReturnType<typeof resolvedSchemaOf>;

/** 実際のエンジンでテーブルを書き、確定したセグメントとストレージを返す */
async function writeTableWithEngine(
  table: string,
  fields: readonly FieldDefinition[],
  partition: readonly PartitionDefinition[],
  write: (runner: EngineRunner) => Promise<void>,
): Promise<{
  readonly storage: MemoryStorage;
  readonly written: ReturnType<EngineRunner["segments"]>;
  readonly fieldIds: ReturnType<EngineRunner["fieldIdsOf"]>;
}> {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(table, fields, partition);
    await write(runner);
    return {
      storage,
      written: runner.segments().filter((segment) => segment.table === table),
      fieldIds: runner.fieldIdsOf(table),
    };
  } finally {
    await runner.close();
  }
}

/**
 * Avro の Object Container File のヘッダーにあるメタデータを読む
 *
 * manifest のヘッダーには partition spec と Avro スキーマが文字列として入る。
 * ここではブロックを読まず、先頭のヘッダーの map<string, bytes> だけを取り出す。
 */
function avroHeaderMetadataOf(bytes: Uint8Array): ReadonlyMap<string, string> {
  // Object Container File は Magic Bytes "Obj\x01" (79, 98, 106, 1) で始まり、
  // ヘッダーの map が続く。
  if (
    bytes.length < 4 ||
    bytes[0] !== 79 ||
    bytes[1] !== 98 ||
    bytes[2] !== 106 ||
    bytes[3] !== 1
  ) {
    throw new Error("manifest is not an avro object container file");
  }
  let offset = 4;
  // Avro の長さや数値は zigzag 符号化の可変長整数である。
  const readLong = (): bigint => {
    let result = 0n;
    let shift = 0n;
    while (true) {
      const byte = bytes[offset];
      if (byte === undefined) {
        throw new Error("unexpected end of avro header");
      }
      offset += 1;
      result |= BigInt(byte & 127) << shift;
      if ((byte & 128) === 0) {
        break;
      }
      shift += 7n;
    }
    return (result >> 1n) ^ -(result & 1n);
  };
  const readBytes = (): Uint8Array => {
    const length = readLong();
    if (length < 0n || length > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error(`invalid avro length: length=${String(length)}`);
    }
    const end = offset + Number(length);
    if (end > bytes.length) {
      throw new Error("unexpected end of avro header");
    }
    const value = bytes.subarray(offset, end);
    offset = end;
    return value;
  };
  const decoder = new TextDecoder();
  const metadata = new Map<string, string>();
  while (true) {
    let count = readLong();
    if (count === 0n) {
      return metadata;
    }
    if (count < 0n) {
      count = -count;
      // 負のブロック数には、続けてブロックのバイト数が書かれる。
      readLong();
    }
    for (let index = 0n; index < count; index += 1n) {
      const key = decoder.decode(readBytes());
      const value = decoder.decode(readBytes());
      metadata.set(key, value);
    }
  }
}

/** ローカルとリモートで ID が違う metadata を作り、push の ID 変換と生成物を確かめる */
async function assertPushWithRemoteIds(options: {
  readonly table: string;
  readonly localSnapshot: Snapshot;
  readonly localFields: ResolvedSchema;
  readonly partition: PartitionSpec;
  readonly remoteFieldIds: readonly number[];
  readonly remotePartitionColumnId: number;
  readonly remotePartitionFieldIds: readonly number[];
  readonly properties?: Readonly<Record<string, string>>;
}): Promise<void> {
  const {
    table,
    localSnapshot,
    localFields,
    partition,
    remoteFieldIds,
    remotePartitionColumnId,
    remotePartitionFieldIds,
    properties = {},
  } = options;
  const localTable = await buildIcebergFromFields({
    directory: DIRECTORY,
    table,
    snapshot: localSnapshot,
    fields: localFields.fields,
    partitionColumnId: localFields.partitionColumnId,
    partition,
    properties,
  });
  const localShape = tableShapeOf(metadataOf(localTable.metadataBytes));
  // 値 transform の定義は、リモートの列 ID ではなくローカルの列名を持つ。
  for (const [index, field] of localShape.partitionSpec.fields.entries()) {
    const definition = at(localShape.partition, index);
    const sourceName = localShape.schema.fields.find(
      (candidate) => candidate.id === field.sourceId,
    )?.name;
    if (sourceName === PARTITION_COLUMN_NAME) {
      assert.notProperty(definition, "column", "時間 transform の定義にはソースの列名がない");
    } else {
      assert.equal(
        definition.column,
        sourceName,
        `値 transform の定義がソースの列名を持たない: field-id=${field.fieldId}`,
      );
    }
    assert.equal(definition.transform, field.transform);
  }
  // リモートのカタログが同じ定義を別の ID で採番した metadata を作る。
  const remoteFields = localFields.fields.map((field, index) => ({
    ...field,
    id: at(remoteFieldIds, index),
  }));
  const remoteTable = await buildIcebergFromFields({
    directory: DIRECTORY,
    table,
    snapshot: snapshotOf([], new MemoryStorage()),
    fields: remoteFields,
    partitionColumnId: remotePartitionColumnId,
    partitionFieldIds: remotePartitionFieldIds,
    partition,
    properties,
  });
  const remoteMetadata = metadataOf(remoteTable.metadataBytes);
  const remoteShape = tableShapeOf(remoteMetadata);
  const binding = remoteBindingOf(localShape, remoteShape);
  const expectedLocalFieldIds = [
    ...localFields.fields.map((field) => field.id),
    localFields.partitionColumnId,
  ];
  const expectedRemoteFieldIds = [
    ...remoteFields.map((field) => field.id),
    remotePartitionColumnId,
  ];
  assert.deepEqual(
    binding.fieldIdMapping,
    new Map(
      expectedLocalFieldIds.map((localId, index) => [localId, at(expectedRemoteFieldIds, index)]),
    ),
    "列 ID の対応がローカルとリモートの ID になっていない",
  );
  assert.equal(binding.partitionColumnId, remotePartitionColumnId);
  assert.deepEqual(binding.partitionFieldIds, remotePartitionFieldIds);
  assert.deepEqual(
    binding.fields,
    remoteFields.map(({ id, name, type, nullable }) => ({ id, name, type, nullable })),
    "push に使う列の定義がリモートの ID になっていない",
  );
  assert.deepEqual(
    binding.identity.fields,
    localShape.schema.fields.map((field, index) => ({
      name: field.name,
      localId: field.id,
      remoteId: at(remoteShape.schema.fields, index).id,
    })),
    "保存する列 ID の対応がローカルとリモートの ID になっていない",
  );
  const localPartitionFields = localShape.partitionSpec.fields;
  const remotePartitionFields = remoteMetadata.partitionSpecs[0]?.fields;
  assert.ok(remotePartitionFields !== undefined, "リモートの partition spec がない");
  assert.equal(remotePartitionFields.length, remotePartitionFieldIds.length);
  assert.deepEqual(
    binding.identity.partitionFields,
    localPartitionFields.map((field, index) => ({
      localId: field.fieldId,
      remoteId: at(remotePartitionFieldIds, index),
      sourceId: field.sourceId,
      transform: field.transform,
    })),
    "保存する partition field ID の対応が正しくない",
  );
  for (const [index, remoteField] of remotePartitionFields.entries()) {
    const localField = at(localPartitionFields, index);
    const remoteSourceId = binding.fieldIdMapping.get(localField.sourceId);
    assert.equal(
      remoteField.sourceId,
      remoteSourceId,
      "リモートの partition spec の source-id が対応するリモート列 ID になっていない",
    );
    assert.equal(remoteField.fieldId, at(remotePartitionFieldIds, index));
    assert.equal(remoteField.name, partitionFieldName(remoteField.fieldId));
  }
  const translated = await snapshotWithRemoteIds(localSnapshot, binding.fieldIdMapping);
  const pushed = await buildIcebergFromFields({
    directory: DIRECTORY,
    table,
    snapshot: translated,
    fields: binding.fields,
    partition: remoteShape.partition,
    partitionColumnId: binding.partitionColumnId,
    partitionFieldIds: binding.partitionFieldIds,
    tableUuid: remoteMetadata.tableUuid,
    schemaId: remoteMetadata.currentSchemaId,
    nextRowId: remoteMetadata.nextRowId,
    version: 1,
    properties,
  });
  const pushedMetadata = metadataOf(pushed.metadataBytes);
  assertSameTableShape(remoteShape, tableShapeOf(pushedMetadata));
  assert.deepEqual(
    pushedMetadata.partitionSpecs.map((spec) => spec.fields),
    remoteMetadata.partitionSpecs.map((spec) => spec.fields),
    "metadata の partition spec がリモートの ID になっていない",
  );
  const expectedColumns = remoteShape.schema.fields.map((field) => ({
    name: field.name,
    fieldId: field.id,
  }));
  assert.isAbove(pushed.dataFiles.length, 0, "push するデータファイルがある");
  for (const dataFile of pushed.dataFiles) {
    const footer = await readParquetFooter(dataFile.file);
    assert.deepEqual(
      footer.columns.map((column) => ({ name: column.name, fieldId: column.fieldId })),
      expectedColumns,
      `変換後の Footer の列 ID がリモートの ID になっていない: path=${dataFile.relativePath}`,
    );
  }
  const expectedManifestPartitionSpec = remoteMetadata.partitionSpecs.flatMap((spec) =>
    spec.fields.map((field) => ({
      "source-id": field.sourceId,
      "field-id": field.fieldId,
      name: field.name,
      transform: field.transform,
    })),
  );
  assert.isAbove(pushed.manifests.length, 0, "manifest が生成されている");
  for (const manifest of pushed.manifests) {
    const header = avroHeaderMetadataOf(manifest.bytes);
    assert.equal(header.get("partition-spec-id"), "0");
    const partitionSpecText = header.get("partition-spec");
    assert.ok(partitionSpecText !== undefined, "manifest のヘッダーに partition-spec がない");
    assert.deepEqual(
      JSON.parse(partitionSpecText) as unknown,
      expectedManifestPartitionSpec,
      "manifest の partition spec がリモートの ID になっていない",
    );
    const avroSchema = header.get("avro.schema");
    assert.ok(avroSchema !== undefined, "manifest のヘッダーに avro.schema がない");
    for (const field of remoteMetadata.partitionSpecs.flatMap((spec) => spec.fields)) {
      assert.include(
        avroSchema,
        `"field-id":${field.fieldId}`,
        `manifest の Avro スキーマにリモートの partition field ID がない: field-id=${field.fieldId}`,
      );
    }
  }
}

test("再出力では Parquet が揃っていても対象版のカタログがなければ拒否する", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    const rejection: unknown = await buildIcebergTable({
      ...options,
      snapshot: { ...options.snapshot, records: new Map() },
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /missing snapshot catalog record/u);
  } finally {
    await options.snapshot.close();
  }
});

test("再出力では空のテーブルでもカタログと異なる型、必須性、未公開の末尾追加を拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  const snapshot = { ...snapshotOf([], new MemoryStorage()), records: new Map([[TABLE, record]]) };
  try {
    for (const schema of [
      { id: "int64", label: "string" },
      { id: "int32", label: "string?" },
      { id: "int32", label: "string", extra: "boolean?" },
    ] as const) {
      const rejection: unknown = await buildIcebergTable({
        directory: DIRECTORY,
        table: TABLE,
        schema,
        snapshot,
      }).catch((error: unknown) => error);
      assert.instanceOf(rejection, SchemaMismatchError);
      assert.equal(rejection.name, "SchemaMismatchError");
    }
  } finally {
    await snapshot.close();
  }
});

test("再出力では v3 以外のカタログ metadata を UnsupportedFormatError で拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- v2 の metadata を作るテスト用の複製
  const metadata = JSON.parse(new TextDecoder().decode(record.metadataBytes)) as Record<
    string,
    unknown
  >;
  metadata["format-version"] = 2;
  const unsupported = {
    ...record,
    metadataBytes: new TextEncoder().encode(JSON.stringify(metadata)),
  };
  const snapshot = {
    ...snapshotOf([], new MemoryStorage()),
    records: new Map([[TABLE, unsupported]]),
  };
  const rejection: unknown = await buildIcebergTable({
    directory: DIRECTORY,
    table: TABLE,
    schema: SCHEMA,
    snapshot,
  }).catch((error: unknown) => error);
  assert.instanceOf(rejection, UnsupportedFormatError);
  assert.equal(rejection.name, "UnsupportedFormatError");
});

test("暗号化キーを持つリモート metadata は push 用の形状検証で拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = readMetadata(record.metadataBytes);
  metadata["encryption-keys"] = [{ "key-id": "key", "encrypted-by": "kms" }];
  const parsed = metadataOf(new TextEncoder().encode(JSON.stringify(metadata)));
  assert.throws(() => {
    tableShapeOf(parsed);
  }, /encrypted remote iceberg tables/u);
});

test("再出力では残る列の ID がすべて一致しても、カタログの追加列がない Parquet を拒否する", async () => {
  const options = await snapshotWithAddedColumn();
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    // 追加前のファイルには id (1) と合成列 (2) があり、追加後の label (3) だけがない。
    runner.createTable(TABLE, fieldsOf({ id: "int32" }));
    assert.equal(runner.append(TABLE, [{ type: "int32", values: Int32Array.of(11) }], 0), "ok");
    await runner.commit();
    const snapshot = snapshotOf(runner.segments(), storage);
    const rejection: unknown = await buildIcebergTable({
      ...options,
      snapshot: { ...snapshot, records: options.snapshot.records },
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /missing parquet field ids: columns=label/u);
  } finally {
    await runner.close();
    await options.snapshot.close();
  }
});

test("以前の統計とオフセットを再利用しても、カタログにある追加列の ID を保つ", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    const original = await buildIcebergTable(options);
    const metadata = metadataOf(original.metadataBytes);
    assert.deepEqual(
      tableShapeOf(metadata).schema.fields.map((field) => field.id),
      [1, 3, 2],
    );
    const file = at(original.dataFiles, 0);
    const { statistics } = file;
    assert.isDefined(statistics);
    const rebuilt = await buildIcebergTable({
      ...options,
      previousFiles: new Map([[file.relativePath, { ...file, statistics }]]),
      nextRowId: metadata.nextRowId,
      version: 2,
    });
    const rebuiltShape = tableShapeOf(metadataOf(rebuilt.metadataBytes));
    assertSameTableShape(tableShapeOf(metadata), rebuiltShape);
    assert.deepEqual(at(rebuilt.dataFiles, 0).statistics, statistics);
  } finally {
    await options.snapshot.close();
  }
});

test("公開ビルダーは引き継ぐ manifest の partition field ID を明示して再利用できる", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    const partitionFieldIds = [1500];
    const original = await buildIcebergTable({ ...options, partitionFieldIds });
    const kinds = partitionSummaryKindsOf(tableShapeOf(metadataOf(original.metadataBytes)));
    const previousEntries = await readManifestList(original.manifestListBytes, {
      partitionKinds: kinds,
    });
    const [previousEntry] = previousEntries;
    assert.ok(previousEntry !== undefined);
    assert.isAbove(previousEntry.partitionSummaries.length, 0);
    const previousManifests = JSON.stringify(previousEntries);
    // リモートの manifest を引き継ぐときは、その partition spec の field ID が必要である。
    const rejected = await buildIcebergTable({
      ...options,
      previousManifests,
    }).catch((error: unknown) => error);
    assert.instanceOf(rejected, Error);
    assert.match(rejected.message, /missing previous iceberg partition field ids/u);
    const inherited = await buildIcebergTable({
      ...options,
      previousManifests,
      partitionFieldIds,
    });
    const [inheritedSpec] = metadataOf(inherited.metadataBytes).partitionSpecs;
    assert.ok(inheritedSpec !== undefined);
    assert.deepEqual(
      inheritedSpec.fields.map((field) => field.fieldId),
      partitionFieldIds,
    );
    const inheritedEntries = await readManifestList(inherited.manifestListBytes, {
      partitionKinds: kinds,
    });
    const previousPath = previousEntries[0]?.manifestPath;
    assert.ok(previousPath !== undefined);
    assert.ok(
      inheritedEntries.some((entry) => entry.manifestPath === previousPath),
      "引き継いだ manifest が manifest list に残っていない",
    );
    const inheritedPrevious = inheritedEntries.find((entry) => entry.manifestPath === previousPath);
    assert.ok(inheritedPrevious !== undefined);
    assert.deepEqual(
      inheritedPrevious.partitionSummaries,
      previousEntry.partitionSummaries,
      "引き継いだ manifest の partition 要約が失われている",
    );
  } finally {
    await options.snapshot.close();
  }
});

test("作成要求では元の ID を送り、採番し直された場合だけ Parquet と manifest を変換する", async () => {
  // 合成列とユーザー列を離れた ID で登録する。
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  const fields = [
    { name: "id", type: "int32", nullable: false, id: 7 },
    { name: "label", type: "string", nullable: false, id: 42 },
  ] as const;
  try {
    runner.createTable(TABLE, fields, "hour", 1_000_000);
    assert.equal(
      runner.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(123) },
          { type: "string", values: ["one"] },
        ],
        0,
      ),
      "ok",
    );
    await runner.commit();
    const snapshot = snapshotOf(runner.segments(), storage);
    const original = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields,
      snapshot,
      partitionColumnId: 1_000_000,
    });
    const local = tableShapeOf(metadataOf(original.metadataBytes));
    // 公開 API に渡すスキーマには ID がない。ファイルの有無にかかわらず、対象版の
    // カタログだけから元のテーブルの ID を引き継ぐ。
    const records = new Map([[TABLE, toIcebergCatalogRecord(original)]]);
    const options = { directory: DIRECTORY, table: TABLE, schema: SCHEMA };
    const empty = { ...snapshot, records, segments: [] };
    const restoredEmpty = await buildIcebergTable({ ...options, snapshot: empty });
    assertSameTableShape(local, tableShapeOf(metadataOf(restoredEmpty.metadataBytes)));
    const rebuilt = await buildIcebergTable({ ...options, snapshot: { ...snapshot, records } });
    assertSameTableShape(local, tableShapeOf(metadataOf(rebuilt.metadataBytes)));
    assert.deepEqual(
      at(rebuilt.dataFiles, 0).statistics?.valueCounts,
      new Map([
        [7, 1n],
        [42, 1n],
      ]),
    );
    // データに付いた ID を変えずに、スキーマだけを書き換えることはできない。
    const rejection: unknown = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields,
      snapshot,
      partitionColumnId: 3,
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /field id/u);
    const request = createTableRequestToJson({
      name: TABLE,
      schema: local.schema,
      partitionSpec: local.partitionSpec,
    });
    assert.deepInclude(request["schema"], {
      fields: [
        { name: "id", id: 7, type: "int", required: true },
        { name: "label", id: 42, type: "string", required: true },
        { name: "_ake_partition_start", id: 1_000_000, type: "timestamptz", required: false },
      ],
    });
    assert.deepEqual(request["partition-spec"], {
      "spec-id": 0,
      fields: [
        {
          "source-id": 1_000_000,
          "field-id": 1000,
          name: "_ake_partition_1000",
          transform: "hour",
        },
      ],
    });
    const unchanged = remoteBindingOf(local, local).fieldIdMapping;
    assert.equal(await snapshotWithRemoteIds(snapshot, unchanged), snapshot);
    // 32 ビットに切り詰めると有効な 7 になる値を、Wasm に渡す前に拒否する。
    const overflow = new Map([...unchanged, [7, 2 ** 32 + 7]]);
    const invalidId: unknown = await snapshotWithRemoteIds(snapshot, overflow).catch(
      (error: unknown) => error,
    );
    assert.instanceOf(invalidId, Error);
    assert.match(
      invalidId.message,
      /invalid field id: expected=positive non-reserved integer, actual=4294967303/u,
    );

    // カタログが列を 1 から、partition field を独立して 1500 から採番した定義を使う。
    const target = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields: [
        { name: "id", type: "int32", nullable: false, id: 1 },
        { name: "label", type: "string", nullable: false, id: 2 },
      ],
      partitionColumnId: 3,
      partitionFieldIds: [1500],
      snapshot: snapshotOf([], storage),
    });
    const remote = tableShapeOf(metadataOf(target.metadataBytes));
    const binding = remoteBindingOf(local, remote);
    const translated = await snapshotWithRemoteIds(snapshot, binding.fieldIdMapping);
    const pushed = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: translated,
      fields: binding.fields,
      partition: remote.partition,
      partitionColumnId: binding.partitionColumnId,
      partitionFieldIds: binding.partitionFieldIds,
    });
    assertSameTableShape(remote, tableShapeOf(metadataOf(pushed.metadataBytes)));
    const before = at(original.dataFiles, 0);
    const after = at(pushed.dataFiles, 0);
    const footer = await readParquetFooter(after.file);
    assert.deepEqual(
      footer.columns.map((column) => column.fieldId),
      [1, 2, 3],
    );
    assert.isBelow(after.file.size, before.file.size, "小さな ID で可変長整数が短くなる");
    assert.equal(after.sizeInBytes, BigInt(after.file.size));
    assert.deepEqual(after.splitOffsets, before.splitOffsets);
    assert.deepEqual(
      after.statistics?.valueCounts,
      new Map([
        [1, 1n],
        [2, 1n],
      ]),
    );
    assert.deepEqual(await readParquetColumns(after.file), await readParquetColumns(before.file));
    // 列 ID が本当に書き換わっていれば、逆方向も成功して元のファイルと完全一致する。
    const restored = await snapshotWithRemoteIds(
      translated,
      remoteBindingOf(remote, local).fieldIdMapping,
    );
    const restoredFile = await restored.getFile(at(restored.segments, 0));
    assert.deepEqual(
      new Uint8Array(await restoredFile.arrayBuffer()),
      new Uint8Array(await before.file.arrayBuffer()),
    );
  } finally {
    await runner.close();
  }
});

test.each([1, 1_000_000])(
  "コンパクション後の初回 push ではローカルの行リネージを送らない (送信先の列 ID: %i)",
  async (id) => {
    const storage = new MemoryStorage();
    const runner = await startTestEngine(storage);
    try {
      // 実際に 2 セグメントをまとめ、ローカルの行 ID 0, 1 と更新順 1, 2 を実体化する。
      runner.createTable(TABLE, fieldsOf({ id: "int32" }));
      for (const value of [11, 22]) {
        assert.equal(
          runner.append(TABLE, [{ type: "int32", values: Int32Array.of(value) }], 0),
          "ok",
        );
        await runner.commit();
      }
      const inputs = runner.segments();
      const { path } = await runner.rewrite(
        [TABLE],
        {
          [at(inputs, 0).path]: ["0", "1"],
          [at(inputs, 1).path]: ["1", "2"],
        },
        2,
      );
      assert.isDefined(path);
      const local = snapshotOf(
        runner.segments().filter((segment) => segment.path === path),
        storage,
      );
      const before = await local.getFile(at(local.segments, 0));
      const lineage = await readParquetColumns(before, {
        columns: ["_row_id", "_last_updated_sequence_number"],
      });
      assert.deepEqual(at(lineage.columns, 0).values, BigInt64Array.of(0n, 1n));
      assert.deepEqual(at(lineage.columns, 1).values, BigInt64Array.of(1n, 2n));

      // 送信先では 0, 1 は既に割り当て済み。列 ID が同一でも、物理列を外して
      // manifest の first_row_id とデータシーケンス番号を継承させる必要がある。
      const translated = await snapshotWithRemoteIds(
        local,
        new Map([
          [1, id],
          [2, 2],
        ]),
      );
      const pushed = await buildIcebergFromFields({
        directory: DIRECTORY,
        table: TABLE,
        snapshot: translated,
        fields: [{ name: "id", id, type: "int32", nullable: false }],
        partitionColumnId: 2,
        nextRowId: 2n,
        version: 3,
      });
      const after = at(pushed.dataFiles, 0);
      assert.equal(after.firstRowId, 2n);
      assert.equal(after.dataSequenceNumber, 3);
      assert.equal(metadataOf(pushed.metadataBytes).nextRowId, 4n);
      const footer = await readParquetFooter(after.file);
      assert.deepEqual(
        footer.columns.map((column) => column.fieldId),
        [id, 2],
      );
      assert.deepEqual(after.splitOffsets, footer.rowGroupOffsets.map(String));
      assert.equal(after.sizeInBytes, BigInt(after.file.size));
      assert.deepEqual(
        await readParquetColumns(after.file),
        await readParquetColumns(before, {
          columns: ["id", "_ake_partition_start"],
        }),
      );
      // 送信用のファイルを作った後も、ローカルで実体化した値は変えない。
      const unchanged = await local.getFile(at(local.segments, 0));
      assert.deepEqual(
        await readParquetColumns(unchanged, {
          columns: ["_row_id", "_last_updated_sequence_number"],
        }),
        lineage,
      );
    } finally {
      await runner.close();
    }
  },
);

test("合成列と spec の不一致は、対象項目の期待値と実際の定義を示す", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = metadataOf(record.metadataBytes);
  const { schema, partitionSpec } = tableShapeOf(metadata);
  // 複数の条件を一度に満たさなくても、どの項目が異なるか分かるようにする。
  const last = { ...at(schema.fields, 0), name: "other", id: 10, required: true };
  assert.throws(() => {
    tableShapeOf({ ...metadata, schemas: [{ ...schema, fields: [last] }] });
  }, /partition column: expected=_ake_partition_start:timestamptz:optional, actual=other:int:required/u);
  assert.throws(() => {
    tableShapeOf({
      ...metadata,
      defaultSpecId: 2,
      partitionSpecs: [{ ...partitionSpec, specId: 3 }, partitionSpec],
    });
  }, /partition spec: expectedCount=1, actualCount=2, expectedDefaultId=0, actualDefaultId=2, expectedId=0, actualId=3/u);
});

test("構造型の既定値に 64 ビット整数があっても、型の不一致を報告する", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = metadataOf(record.metadataBytes);
  const local = tableShapeOf(metadata);
  const { fields } = local.schema;
  // 入れ子の既定値を含む型全体は診断に転記せず、型の種別だけを表示する。
  const type = {
    type: "struct",
    fields: [
      {
        id: 9,
        name: "ts",
        required: false,
        type: "long",
        "initial-default": 9_100_000_000_000_000n,
      },
    ],
  };
  const schema = { ...local.schema, fields: [{ ...at(fields, 0), type }, ...fields.slice(1)] };
  assert.throws(() => {
    remoteBindingOf(local, tableShapeOf({ ...metadata, schemas: [schema] }));
  }, /expectedType=int, actualType=struct, expectedRequired=/u);
  // 両側が同じ構造化型の場合、参照の比較では型名が同じまま不一致になってしまう。
  // push が扱わない型として、primitive と variant 以外であることを明示して拒否する。
  const structured = tableShapeOf({ ...metadata, schemas: [schema] });
  assert.throws(() => {
    remoteBindingOf(structured, structured);
  }, /unsupported iceberg field type for push: expected=primitive or variant, actual=struct/u);
});

test("列 ID と partition field ID は別々に照合し、不正な ID や対応関係を拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = metadataOf(record.metadataBytes);
  const local = tableShapeOf(metadata);
  const spec = local.partitionSpec;
  const partition = at(spec.fields, 0);
  const [id, label, start] = local.schema.fields;
  assert.isDefined(id);
  assert.isDefined(label);
  assert.isDefined(start);
  const remote = {
    ...metadata,
    schemas: [
      {
        ...local.schema,
        fields: [
          { ...id, id: 1500 },
          { ...label, id: 70 },
          { ...start, id: 8 },
        ],
      },
    ],
    partitionSpecs: [
      {
        ...spec,
        fields: [{ ...partition, sourceId: 8, fieldId: 1500, name: "_ake_partition_1500" }],
      },
    ],
  };
  const binding = remoteBindingOf(local, tableShapeOf(remote));
  // 現行スキーマが一意に決まらない場合は先頭の ID を採用しない。
  assert.throws(() => {
    tableShapeOf({ ...metadata, schemas: [local.schema, ...remote.schemas] });
  }, /current schema/u);
  // ID 以外が同じでも、変換前の定義をリモートへ送信することはできない。
  assert.throws(() => {
    assertSameTableShape(tableShapeOf(remote), local);
  }, /field ids differ: .*expected=1500, actual=1/u);
  // 生成した定義のスキーマ ID が違うときは、列 ID の不一致と区別できる。
  assert.throws(
    () => {
      assertSameTableShape(local, { ...local, schema: { ...local.schema, schemaId: 11 } });
    },
    new RegExp(
      `generated table schema id differs: expected=${local.schema.schemaId}, actual=11`,
      "u",
    ),
  );
  // partition field だけを再採番しても、通常の列の ID 差と混同しない。
  const differentPartition = tableShapeOf({
    ...remote,
    partitionSpecs: [{ ...spec, fields: [{ ...partition, sourceId: 8 }] }],
  });
  assert.throws(() => {
    assertSameTableShape(tableShapeOf(remote), differentPartition);
  }, /partition field ids differ: index=0, expected=1500, actual=1000/u);
  // 登録後の再採番では、変わった側の ID と保存済みの ID の両方を示す。
  assert.throws(() => {
    remoteBindingOf(local, local, binding.identity);
  }, /field id mapping changed: .*expectedRemoteId=1500, .*actualRemoteId=1/u);
  assert.throws(() => {
    remoteBindingOf(local, differentPartition, binding.identity);
  }, /partition field id mapping changed: .*expectedRemoteId=1500, .*actualRemoteId=1000/u);
  assert.deepEqual(binding.partitionFieldIds, [1500]);
  assert.equal(binding.partitionColumnId, 8);
  assert.deepEqual(
    binding.fieldIdMapping,
    new Map([
      [1, 1500],
      [2, 70],
      [3, 8],
    ]),
  );
  for (const invalid of [0, -1, label.id, 2_147_483_448]) {
    const schema = { ...local.schema, fields: [{ ...id, id: invalid }, label, start] };
    assert.throws(() => {
      tableShapeOf({ ...metadata, schemas: [schema] });
    }, /invalid field id/u);
  }
  // partition field の ID も、カラムと同じように正の 32 ビット符号付き整数だけを受け付ける。
  const maxPartitionId = 2_147_483_647;
  assert.doesNotThrow(() => {
    tableShapeOf({
      ...metadata,
      partitionSpecs: [
        {
          ...spec,
          fields: [
            {
              ...partition,
              fieldId: maxPartitionId,
              name: partitionFieldName(maxPartitionId),
            },
          ],
        },
      ],
    });
  });
  for (const invalid of [0, -1, 2_147_483_648]) {
    assert.throws(() => {
      tableShapeOf({
        ...metadata,
        partitionSpecs: [
          {
            ...spec,
            fields: [
              {
                ...partition,
                fieldId: invalid,
                name: partitionFieldName(invalid),
              },
            ],
          },
        ],
      });
    }, /invalid partition field id/u);
  }
  // spec の参照先も、単にローカルの ID と比較せずリモート側に対応する列か確認する。
  for (const invalid of [{ sourceId: id.id }, { transform: "day" }, { name: "partition" }]) {
    const partitionSpecs = [{ ...spec, fields: [{ ...partition, ...invalid }] }];
    assert.throws(() => {
      remoteBindingOf(local, tableShapeOf({ ...metadata, partitionSpecs }));
    }, /partition/u);
  }
  assert.throws(() => {
    tableShapeOf({ ...metadata, partitionSpecs: [{ fields: spec.fields }] });
  }, /partition spec/u);
  assert.throws(() => {
    tableShapeOf({ ...metadata, schemas: [{ ...local.schema, fields: [id, label] }] });
  }, /partition column/u);
});

test("値 transform と複数の partition field で、リモートの ID に合わせて metadata と manifest を作る", async () => {
  const int64Fields: readonly FieldDefinition[] = [
    { name: "kind", type: "int64", nullable: false },
    { name: "value", type: "int64", nullable: false },
  ];
  const stringFields: readonly FieldDefinition[] = [
    { name: "kind", type: "string", nullable: false },
    { name: "value", type: "int64", nullable: false },
  ];
  interface ValueTransformCase {
    readonly name: string;
    readonly fields: readonly FieldDefinition[];
    readonly partition: readonly PartitionDefinition[];
    readonly write: (runner: EngineRunner) => Promise<void>;
    readonly remoteFieldIds: readonly number[];
    readonly remotePartitionColumnId: number;
    readonly remotePartitionFieldIds: readonly number[];
  }
  const cases: readonly ValueTransformCase[] = [
    {
      name: "identity (Int64)",
      fields: int64Fields,
      partition: [{ column: "kind", transform: "identity" }],
      write: async (runner) => {
        assert.equal(
          runner.append(
            TABLE,
            [
              { type: "int64", values: BigInt64Array.of(7n, -1n) },
              { type: "int64", values: BigInt64Array.of(10n, 20n) },
            ],
            0,
          ),
          "ok",
        );
        await runner.commit();
      },
      remoteFieldIds: [701, 702],
      remotePartitionColumnId: 703,
      remotePartitionFieldIds: [1700],
    },
    {
      name: "identity (String)",
      fields: stringFields,
      partition: [{ column: "kind", transform: "identity" }],
      write: async (runner) => {
        assert.equal(
          runner.append(
            TABLE,
            [
              { type: "string", values: ["a", "b", "a"] },
              { type: "int64", values: BigInt64Array.of(1n, 2n, 3n) },
            ],
            0,
          ),
          "ok",
        );
        await runner.commit();
      },
      remoteFieldIds: [711, 712],
      remotePartitionColumnId: 713,
      remotePartitionFieldIds: [1710],
    },
    {
      name: "bucket[16]",
      fields: int64Fields,
      partition: [{ column: "kind", transform: "bucket[16]" }],
      write: async (runner) => {
        assert.equal(
          runner.append(
            TABLE,
            [
              { type: "int64", values: BigInt64Array.of(34n, 0n, 34n) },
              { type: "int64", values: BigInt64Array.of(1n, 2n, 3n) },
            ],
            0,
          ),
          "ok",
        );
        await runner.commit();
      },
      remoteFieldIds: [721, 722],
      remotePartitionColumnId: 723,
      remotePartitionFieldIds: [1720],
    },
    {
      name: "void",
      fields: int64Fields,
      partition: [{ column: "kind", transform: "void" }],
      write: async (runner) => {
        assert.equal(
          runner.append(
            TABLE,
            [
              { type: "int64", values: BigInt64Array.of(7n, 8n) },
              { type: "int64", values: BigInt64Array.of(10n, 20n) },
            ],
            0,
          ),
          "ok",
        );
        await runner.commit();
      },
      remoteFieldIds: [731, 732],
      remotePartitionColumnId: 733,
      remotePartitionFieldIds: [1730],
    },
    {
      name: "hour + identity (String)",
      fields: stringFields,
      partition: [{ transform: "hour" }, { column: "kind", transform: "identity" }],
      write: async (runner) => {
        assert.equal(
          runner.append(
            TABLE,
            [
              { type: "string", values: ["a", "b"] },
              { type: "int64", values: BigInt64Array.of(1n, 2n) },
            ],
            0,
          ),
          "ok",
        );
        await runner.commit();
      },
      remoteFieldIds: [741, 742],
      remotePartitionColumnId: 743,
      remotePartitionFieldIds: [1740, 1741],
    },
  ];
  for (const testCase of cases) {
    const writtenTable = await writeTableWithEngine(
      TABLE,
      testCase.fields,
      testCase.partition,
      testCase.write,
    );
    assert.isAbove(
      writtenTable.written.length,
      0,
      `セグメントが書かれていない: case=${testCase.name}`,
    );
    await assertPushWithRemoteIds({
      table: TABLE,
      localSnapshot: snapshotOf(writtenTable.written, writtenTable.storage),
      localFields: resolvedSchemaOf(testCase.fields, writtenTable.fieldIds),
      partition: testCase.partition,
      remoteFieldIds: testCase.remoteFieldIds,
      remotePartitionColumnId: testCase.remotePartitionColumnId,
      remotePartitionFieldIds: testCase.remotePartitionFieldIds,
    });
  }
});

test("JSON テーブルの shredding 付きでも、partition field と列の ID をリモートに合わせられる", async () => {
  const jsonSchema = {
    columns: {
      id: { key: "id", type: "int64" },
      kind: { key: "kind", type: "string" },
    },
    payload: "payload",
    shredded: ["id"],
  } as const;
  const partition: readonly PartitionDefinition[] = [
    { transform: "hour" },
    { column: "kind", transform: "identity" },
  ];
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createJsonTable(
      TABLE,
      jsonColumnsOf(jsonSchema),
      jsonSchema.payload,
      jsonSchema.shredded,
      partition,
    );
    const appended = runner.appendJson(
      TABLE,
      ['{"id":1,"kind":"a"}', '{"id":2,"kind":"b"}', '{"id":3,"kind":"a"}'],
      0,
    );
    assert.equal(appended.status, "ok", "JSON の行を取り込める");
    await runner.commit();
    const written = runner.segments().filter((segment) => segment.table === TABLE);
    assert.equal(written.length, 2, "kind の値ごとにセグメントができる");
    const fieldIds = runner.fieldIdsOf(TABLE);
    const properties = shreddingPropertiesOf({
      kind: "json",
      schema: jsonSchema,
      fieldIds,
      partitions: { specs: [normalizePartition(partition)], currentSpecId: 0 },
    });
    await assertPushWithRemoteIds({
      table: TABLE,
      localSnapshot: snapshotOf(written, storage),
      localFields: resolvedSchemaOf(fieldsForJson(jsonSchema), fieldIds),
      partition,
      remoteFieldIds: [2201, 2202, 2203],
      remotePartitionColumnId: 2300,
      remotePartitionFieldIds: [2700, 2701],
      properties,
    });
  } finally {
    await runner.close();
  }
});

test("JSON テーブルをコンパクションして行リネージを実体化しても、shredding と行の値を保って push できる", async () => {
  // push は行リネージの 2 列を送信ファイルから外す。Shredding した VARIANT の
  // 葉を数え損なうと、Footer のスキーマと実データがずれて payload が読めなくなる。
  const jsonSchema = {
    columns: {
      id: { key: "id", type: "int64" },
      kind: { key: "kind", type: "string" },
    },
    payload: "payload",
    shredded: ["id"],
  } as const;
  const partition: readonly PartitionDefinition[] = [{ transform: "hour" }];
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createJsonTable(
      TABLE,
      jsonColumnsOf(jsonSchema),
      jsonSchema.payload,
      jsonSchema.shredded,
      partition,
    );
    for (const text of ['{"id":1,"kind":"a"}', '{"id":2,"kind":"b"}']) {
      assert.equal(runner.appendJson(TABLE, [text], 0).status, "ok");
      await runner.commit();
    }
    const inputs = runner.segments().filter((segment) => segment.table === TABLE);
    assert.equal(inputs.length, 2, "2 回の commit で 2 セグメントができる");
    const { path } = await runner.rewrite(
      [TABLE],
      {
        [at(inputs, 0).path]: ["0", "1"],
        [at(inputs, 1).path]: ["1", "2"],
      },
      2,
    );
    assert.isDefined(path);
    const local = snapshotOf(
      runner.segments().filter((segment) => segment.path === path),
      storage,
    );
    const before = await local.getFile(at(local.segments, 0));
    const lineage = await readParquetColumns(before, {
      columns: ["_row_id", "_last_updated_sequence_number"],
    });
    assert.deepEqual(at(lineage.columns, 0).values, BigInt64Array.of(0n, 1n));
    assert.deepEqual(at(lineage.columns, 1).values, BigInt64Array.of(1n, 2n));

    const fieldIds = runner.fieldIdsOf(TABLE);
    const localFields = resolvedSchemaOf(fieldsForJson(jsonSchema), fieldIds);
    const properties = shreddingPropertiesOf({
      kind: "json",
      schema: jsonSchema,
      fieldIds,
      partitions: { specs: [normalizePartition(partition)], currentSpecId: 0 },
    });
    const localTable = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: local,
      fields: localFields.fields,
      partitionColumnId: localFields.partitionColumnId,
      partition,
      properties,
    });
    const localShape = tableShapeOf(metadataOf(localTable.metadataBytes));
    const remoteFields = resolvedSchemaOf(fieldsForJson(jsonSchema), {
      fields: fieldIds.fields.map((field, index) => ({
        name: field.name,
        id: at([3101, 3102, 3103], index),
      })),
      partitionColumnId: 3200,
    }).fields;
    const remoteTable = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: snapshotOf([], new MemoryStorage()),
      fields: remoteFields,
      partitionColumnId: 3200,
      partitionFieldIds: [3700],
      partition,
      properties,
    });
    const binding = remoteBindingOf(
      localShape,
      tableShapeOf(metadataOf(remoteTable.metadataBytes)),
    );
    const translated = await snapshotWithRemoteIds(local, binding.fieldIdMapping);
    const pushed = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: translated,
      fields: remoteFields,
      partitionColumnId: 3200,
      partitionFieldIds: [3700],
      partition,
      properties,
    });
    const after = at(pushed.dataFiles, 0);
    const footer = await readParquetFooter(after.file);
    assert.deepEqual(
      footer.columns.map((column) => column.fieldId),
      [3101, 3102, 3103, 3200],
      "送信ファイルの列 ID がリモートの採番になっていない",
    );
    assert.isUndefined(
      footer.columns.find((column) => column.name === "_row_id"),
      "送信ファイルに行リネージの列が残っている",
    );
    const variants = await readParquetVariants(after.file, {
      columns: [jsonSchema.payload],
    });
    assert.deepEqual(
      at(variants.columns, 0).values.map((value) => JSON.parse(value) as unknown),
      [
        { id: 1, kind: "a" },
        { id: 2, kind: "b" },
      ],
      "Shredding した VARIANT の行が送信ファイルから読み戻せない",
    );
  } finally {
    await runner.close();
  }
});

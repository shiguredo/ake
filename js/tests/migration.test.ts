// 実際の Parquet から作ったカタログで、暗号化先へ書き直すメタデータを確認する。

import { assert, test } from "vite-plus/test";

import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { shreddingPropertiesOf, tableKindOfMetadata } from "../src/iceberg/catalog_schema.ts";
import {
  buildIcebergFromFields,
  buildIcebergJsonTable,
  fieldsForJson,
  resolvedSchemaOf,
} from "../src/iceberg/export.ts";
import type { BuildIcebergJsonOptions } from "../src/iceberg/export.ts";
import { buildEncryptedCopyRecord } from "../src/iceberg/migration.ts";
import { deletionVectorPathOf } from "../src/iceberg/paths.ts";
import { buildPuffinDeletionVectors } from "../src/iceberg/puffin.ts";
import { jsonColumnsOf } from "../src/json.ts";
import type { JsonSchema } from "../src/json.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  readMetadata,
  snapshotIdsOf,
  snapshotOf,
  startTestEngine,
  stringRecordOf,
} from "./helpers/iceberg_records.ts";

test("テーブル種別の判定では未対応の Iceberg の版と v3 のスキーマ不正を区別する", async () => {
  const { metadataBytes } = await buildTwoPartitionRecord(0n);
  const metadata = readMetadata(metadataBytes);
  const encode = (changes: Record<string, unknown>) =>
    new TextEncoder().encode(JSON.stringify({ ...metadata, ...changes }));
  assert.equal(tableKindOfMetadata(metadataBytes), "scalar");
  for (const version of [1, 2, 4]) {
    assert.throws(() => {
      tableKindOfMetadata(encode({ "format-version": version }));
    }, `unsupported iceberg format version: expected=3, actual=${version}`);
  }
  // v3 のカタログが壊れている場合は、登録 API が従来どおり SchemaMismatchError にする。
  assert.isUndefined(tableKindOfMetadata(encode({ schemas: [] })));
});

test("移行後の全 manifest は移行先を指し、統計を残さずに 64 bit の行 ID を維持する", async () => {
  const firstId = 2n ** 53n + 1n;
  const source = await buildTwoPartitionRecord(firstId);
  const sizes = new Map(
    source.dataFiles.map((file) => [file.relativePath, BigInt(file.sizeInBytes) + 300n]),
  );
  const result = await buildEncryptedCopyRecord(source, "encrypted", sizes, []);
  assert.equal(result.tablePath, `opfs://encrypted/tables/${source.table}`);
  assert.equal(result.version, source.version + 1);
  assert.lengthOf(result.dataFiles, 2);
  for (const [index, file] of result.dataFiles.entries()) {
    const original = at(source.dataFiles, index);
    assert.isDefined(original.statistics);
    assert.equal(file.path, `opfs://encrypted/${original.relativePath}`);
    assert.equal(file.sizeInBytes, sizes.get(file.relativePath)?.toString());
    assert.equal(file.recordCount, original.recordCount);
    assert.equal(file.firstRowId, original.firstRowId);
    assert.isUndefined(file.statistics);
    assert.deepEqual(file.splitOffsets, []);
  }
  const metadata = readMetadata(result.metadataBytes);
  assert.deepEqual(metadata["schemas"], readMetadata(source.metadataBytes)["schemas"]);
  assert.lengthOf(snapshotIdsOf(metadata, "snapshots"), 1);
  const decoder = new TextDecoder();
  assert.include(decoder.decode(result.metadataBytes), `"next-row-id":${firstId + 5n}`);
  // 古い manifest を流用した場合、平文の統計と古いパスが残ってしまう。
  assert.isDefined(result.manifestBytesByPath);
  for (const bytes of [
    result.metadataBytes,
    result.manifestListBytes,
    ...Object.values(result.manifestBytesByPath),
  ]) {
    assert.notInclude(decoder.decode(bytes), `opfs://${DIRECTORY}/`);
  }
  assert.include(decoder.decode(result.manifestBytes), "opfs://encrypted/");
  // すべての暗号文を書き終えていなければ、欠けた版を作れない。
  sizes.delete(at(source.dataFiles, 1).relativePath);
  assert.throws(() => {
    void buildEncryptedCopyRecord(source, "encrypted", sizes, []);
  }, /missing encrypted size/u);
});

test("移行後の削除 manifest が新しい Puffin を参照し、次の版で新規扱いしない", async () => {
  const source = await buildTwoPartitionRecord(0n);
  const file = at(source.dataFiles, 0);
  assert.isDefined(file.partitionStartMs);
  const version = source.version + 1;
  const path = deletionVectorPathOf(source.table, version);
  const puffin = await buildPuffinDeletionVectors([
    {
      referencedDataFile: `opfs://encrypted/${file.relativePath}`,
      positions: [0n],
    },
  ]);
  const blob = at(puffin.blobs, 0);
  const sizes = new Map(
    source.dataFiles.map((entry) => [entry.relativePath, BigInt(entry.sizeInBytes) + 128n]),
  );
  const record = await buildEncryptedCopyRecord(source, "encrypted", sizes, [
    {
      puffinPath: `opfs://encrypted/${path}`,
      puffinRelativePath: path,
      puffinSizeInBytes: String(puffin.bytes.length),
      referencedDataFile: file.relativePath,
      contentOffset: String(blob.offset),
      contentSizeInBytes: String(blob.length),
      cardinality: String(blob.cardinality),
      partitionStartMs: file.partitionStartMs,
      addedSnapshotId: version,
      dataSequenceNumber: version,
      newlyAdded: true,
    },
  ]);
  assert.include(new TextDecoder().decode(record.deleteManifestBytes), `opfs://encrypted/${path}`);
  assert.isDefined(record.deleteFiles);
  assert.isUndefined(at(record.deleteFiles, 0).newlyAdded);
});

/** 実際のセグメントを公開し、再出力したカタログから鍵の移行先のメタデータを組み立てる */
async function migratedJsonSnapshot(jsonSchema: JsonSchema, row: string, legacy?: string) {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  const partition = [{ transform: "hour" }] as const;
  try {
    runner.createJsonTable(
      "logs",
      jsonColumnsOf(jsonSchema),
      jsonSchema.payload,
      jsonSchema.shredded ?? [],
      partition,
    );
    assert.equal(runner.appendJson("logs", [row], 0).status, "ok");
    await runner.commit();
    const fieldIds = runner.fieldIdsOf("logs");
    const snapshot = snapshotOf(runner.segments(), storage);
    const schema = resolvedSchemaOf(fieldsForJson(jsonSchema), fieldIds);
    const properties =
      legacy === undefined
        ? shreddingPropertiesOf({
            kind: "json",
            schema: jsonSchema,
            fieldIds,
            partitions: { specs: [partition], currentSpecId: 0 },
          })
        : { "ake.shredded-columns": legacy };
    const source = toIcebergCatalogRecord(
      await buildIcebergFromFields({
        directory: "original",
        table: "logs",
        ...schema,
        properties,
        snapshot,
      }),
    );
    const options = {
      directory: "original",
      table: "logs",
      snapshot: { ...snapshot, records: new Map([["logs", source]]) },
    };
    const rebuilt = toIcebergCatalogRecord(await buildIcebergJsonTable({ ...options, jsonSchema }));
    const sizes = new Map(
      rebuilt.dataFiles.map((file) => [file.relativePath, BigInt(file.sizeInBytes) + 128n]),
    );
    const copy = await buildEncryptedCopyRecord(rebuilt, "encrypted", sizes, []);
    return { options, copied: stringRecordOf(readMetadata(copy.metadataBytes), "properties") };
  } finally {
    await runner.close();
  }
}

/** 単に失敗するだけでなく、Store と同じスキーマの不一致として拒否されることを確かめる */
async function assertSchemaMismatch(options: BuildIcebergJsonOptions): Promise<void> {
  const rejection: unknown = await buildIcebergJsonTable(options).catch((error: unknown) => error);
  assert.instanceOf(rejection, Error);
  assert.equal(rejection.name, "SchemaMismatchError");
}

test("Shredding の記録がない版の再出力で、後から構成を加えることはできない", async () => {
  const jsonSchema = { columns: { id: { key: "id", type: "int64" } }, payload: "payload" } as const;
  const { options, copied } = await migratedJsonSnapshot(jsonSchema, '{"id":123}');
  assert.isUndefined(copied["ake.shredded-columns"]);
  assert.isUndefined(copied["ake.shredded-columns-v2"]);
  await assertSchemaMismatch({ ...options, jsonSchema: { ...jsonSchema, shredded: ["id"] } });
  // 任意の追加プロパティからも、ファイルにない Shredding の記録を書き込めてはならない。
  await assertSchemaMismatch({
    ...options,
    jsonSchema,
    properties: { "ake.shredded-columns": "id" },
  });
});

test("移行後も旧形式の Shredding のキーを元の順序で照合する", async () => {
  const jsonSchema = {
    columns: { id: { key: "id", type: "int64" }, name: { key: "name", type: "string?" } },
    payload: "payload",
    shredded: ["name", "id"],
  } as const;
  const { options, copied } = await migratedJsonSnapshot(jsonSchema, '{"id":123}', "name,id");
  assert.equal(copied["ake.shredded-columns"], "name,id");
  // 旧形式に型はないが、キーの順序は保存されている。カラムの宣言順に変えてはならない。
  await assertSchemaMismatch({
    ...options,
    jsonSchema: { ...jsonSchema, shredded: ["id", "name"] },
  });
});

test("再出力と鍵の移行を経ても Shredding のキー、型、並びを区別する", async () => {
  // カンマ区切りなら 1 つのキーと 2 つのキーが同じ記録になる。引用符なども復元できる必要がある。
  const escaped = 'x,"\\\n';
  const columns = {
    count: { key: "id", type: "int64" },
    label: { key: "name", type: "string?" },
    joined: { key: "id,name", type: "int64?" },
    flag: { key: escaped, type: "boolean?" },
  } as const;
  const jsonSchema = { columns, payload: "payload", shredded: ["id", "name", escaped] } as const;
  const row = JSON.stringify({ id: 1, name: "test", [escaped]: true });
  const { options, copied } = await migratedJsonSnapshot(jsonSchema, row);
  assert.equal(
    copied["ake.shredded-columns-v2"],
    JSON.stringify([
      { key: "id", type: "int64" },
      { key: "name", type: "string" },
      { key: escaped, type: "boolean" },
    ]),
  );
  // カラム名と型を保ってキーだけを入れ替えると、Iceberg のスキーマは同じでも
  // Parquet の typed_value の型が変わる。再出力の前にこの違いも検出する。
  for (const changed of [
    { ...jsonSchema, shredded: ["id,name", escaped] },
    { ...jsonSchema, shredded: ["name", "id", escaped] },
    { ...jsonSchema, shredded: [] },
    {
      ...jsonSchema,
      columns: {
        ...columns,
        count: { ...columns.count, key: "name" },
        label: { ...columns.label, key: "id" },
      },
    },
  ]) {
    await assertSchemaMismatch({ ...options, jsonSchema: changed });
  }
});

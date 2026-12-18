// 実際の Parquet から作ったカタログで、暗号化先へ書き直すメタデータを確認する。

import { assert, test } from "vite-plus/test";

import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { shreddedColumnsOf } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, fieldsForJson, resolvedSchemaOf } from "../src/iceberg/export.ts";
import { buildEncryptedCopyRecord } from "../src/iceberg/migration.ts";
import { deletionVectorPathOf } from "../src/iceberg/paths.ts";
import { buildPuffinDeletionVectors } from "../src/iceberg/puffin.ts";
import { jsonColumnsOf } from "../src/json.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  readMetadata,
  snapshotIdsOf,
  snapshotOf,
  startTestEngine,
} from "./helpers/iceberg_records.ts";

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

test("移行後も JSON テーブルの Shredding の設定を復元できる", async () => {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  const jsonSchema = {
    columns: { id: { key: "id", type: "int64" } },
    payload: "payload",
    shredded: ["id"],
  } as const;
  try {
    runner.createJsonTable(
      "logs",
      jsonColumnsOf(jsonSchema),
      jsonSchema.payload,
      ["id"],
      [{ transform: "hour" }],
    );
    assert.equal(runner.appendJson("logs", [JSON.stringify({ id: 123 })], 0).status, "ok");
    await runner.commit();
    const snapshot = snapshotOf(runner.segments(), storage);
    const schema = resolvedSchemaOf(fieldsForJson(jsonSchema), runner.fieldIdsOf("logs"));
    const source = toIcebergCatalogRecord(
      await buildIcebergFromFields({
        directory: "original",
        table: "logs",
        ...schema,
        properties: { "ake.shredded-columns": "id" },
        snapshot,
      }),
    );
    assert.deepEqual(shreddedColumnsOf(source.metadataBytes), ["id"]);
    const sizes = new Map(
      source.dataFiles.map((file) => [file.relativePath, BigInt(file.sizeInBytes) + 128n]),
    );
    const copy = await buildEncryptedCopyRecord(source, "encrypted", sizes, []);
    assert.deepEqual(shreddedColumnsOf(copy.metadataBytes), ["id"]);
  } finally {
    await runner.close();
  }
});

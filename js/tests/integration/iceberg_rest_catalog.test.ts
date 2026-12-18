// oxlint-disable unicorn/no-null -- REST の null を扱うため
//
// Iceberg REST Catalog クライアントを、実際のカタログで確かめる結合テスト。
//
// 通常の単体テストからは外し、GitHub Actions で実サービスを起動して実行する。
// 接続情報は環境変数で渡す。テーブルの metadata とデータは、同じジョブで
// 起動した kikyo-local の S3 互換 API に置かれる。

import { assert, test } from "vite-plus/test";

import { buildIcebergTable, readParquetFooter } from "../../src/api/index.ts";
import { buildIcebergFromFields } from "../../src/iceberg/export.ts";
import {
  assertSameTableShape,
  remoteBindingOf,
  snapshotWithRemoteIds,
  tableShapeOf,
} from "../../src/remote/field_ids.ts";
import { IcebergRestCatalogClient } from "../../src/remote/iceberg_rest_catalog.ts";
import { parseTableMetadataBytes } from "../../src/remote/iceberg_rest_types.ts";
import type {
  Schema,
  TableMetadata,
  TableRequirement,
} from "../../src/remote/iceberg_rest_types.ts";
import { at, DIRECTORY, snapshotWithAddedColumn, TABLE } from "../helpers/iceberg_records.ts";
import { catalogOptions } from "./catalog.ts";
import { integrationStorage, prepareCatalog, restErrorOf } from "./support.ts";

/** バケットを用意してカタログへ接続する */
async function connectCatalog(): Promise<IcebergRestCatalogClient> {
  return IcebergRestCatalogClient.connect(catalogOptions(await prepareCatalog()));
}

/** テストごとに重ならない名前空間 */
function uniqueNamespace(): readonly string[] {
  return [`ake_integration_${crypto.randomUUID().replaceAll("-", "")}`];
}

/** 最初のスキーマ */
function initialSchema(): Schema {
  return {
    type: "struct",
    fields: [
      { id: 1, name: "id", required: true, type: "long" },
      { id: 2, name: "label", required: false, type: "string" },
    ],
  };
}

/** 列を 1 つ増やしたスキーマ */
function extendedSchema(): Schema {
  return {
    type: "struct",
    fields: [
      { id: 1, name: "id", required: true, type: "long" },
      { id: 2, name: "label", required: false, type: "string" },
      { id: 3, name: "extra", required: false, type: "string" },
    ],
  };
}

/** 名前空間とテーブルを作り、読み込んだ metadata を返す */
async function tableOf(
  catalog: IcebergRestCatalogClient,
  namespace: readonly string[],
): Promise<TableMetadata> {
  await catalog.createNamespace(namespace, { owner: "ake" });
  const created = await catalog.createTable(namespace, {
    name: "events",
    schema: initialSchema(),
    properties: { owner: "ake" },
  });
  return created.metadata;
}

/** 現在のスキーマを取り出す。存在しなければテストの失敗にする */
function currentSchemaOf(metadata: TableMetadata): Schema {
  const schema = metadata.schemas.find(
    (candidate) => candidate.schemaId === metadata.currentSchemaId,
  );
  if (schema === undefined) {
    throw new Error(`current schema is missing: current-schema-id=${metadata.currentSchemaId}`);
  }
  return schema;
}

test("カタログへ接続し、名前空間とテーブルを作成して読み込める", async () => {
  const catalog = await connectCatalog();
  const namespace = uniqueNamespace();
  assert.isFalse(await catalog.namespaceExists(namespace));
  await catalog.createNamespace(namespace, { owner: "ake" });
  assert.isTrue(await catalog.namespaceExists(namespace));

  const created = await catalog.createTable(namespace, {
    name: "events",
    schema: initialSchema(),
    properties: { owner: "ake" },
  });
  assert.isString(created.metadataLocation);
  assert.equal(created.metadata.formatVersion, 3);
  assert.equal(created.metadata.schemas.length, 1);
  // location を省略すると、カタログが決めた S3 の保存先が読み直した後も維持される。
  assert.match(created.metadata.location, /^s3:\/\/[^/]+\/.+/u);
  assert.equal(created.metadata.nextRowId, 0n);

  const loaded = await catalog.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, created.metadata.tableUuid);
  assert.equal(loaded.metadata.location, created.metadata.location);
  assert.equal(loaded.metadata.schemas.length, 1);
  assert.equal(loaded.metadata.properties["owner"], "ake");
});

test("カラムを追加したテーブルを作り、カタログが確定した ID で Parquet と manifest を書ける", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    // 合成カラムの ID は 2 のまま、追加した label の ID は 3 になる。
    const original = await buildIcebergTable(options);
    const local = tableShapeOf(parseTableMetadataBytes(original.metadataBytes));
    assert.deepEqual(
      local.schema.fields.map((field) => field.id),
      [1, 3, 2],
    );

    const catalog = await connectCatalog();
    const namespace = uniqueNamespace();
    await catalog.createNamespace(namespace, { owner: "ake" });
    const created = await catalog.createTable(namespace, {
      name: TABLE,
      schema: local.schema,
      partitionSpec: local.partitionSpec,
    });
    // 受け取った ID を保存するカタログと、列順で振り直すカタログの両方に対応する。
    const { metadata } = await catalog.loadTable(namespace, TABLE);
    assert.equal(metadata.formatVersion, 3);
    const remote = tableShapeOf(metadata);
    assertSameTableShape(remote, tableShapeOf(created.metadata));
    assert.equal(at(remote.partitionSpec.fields, 0).sourceId, remote.partitionColumnId);
    const binding = remoteBindingOf(local, remote);
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      storePath: `${metadata.location}/writers/${crypto.randomUUID()}`,
      table: TABLE,
      tableUuid: metadata.tableUuid,
      version: 1,
      nextRowId: metadata.nextRowId,
      schemaId: metadata.currentSchemaId,
      fields: binding.fields,
      partition: remote.partition,
      partitionColumnId: binding.partitionColumnId,
      partitionFieldIds: binding.partitionFieldIds,
      snapshot: await snapshotWithRemoteIds(options.snapshot, binding.fieldIdMapping),
    });
    const ids = remote.schema.fields.map((field) => field.id);
    const data = at(built.dataFiles, 0);
    const footer = await readParquetFooter(data.file);
    assert.deepEqual(
      footer.columns.map((column) => column.fieldId),
      ids,
    );
    assert.isDefined(data.statistics);
    assert.deepEqual([...data.statistics.valueCounts.keys()], ids.slice(0, -1));
    const generated = parseTableMetadataBytes(built.metadataBytes);
    assertSameTableShape(remote, tableShapeOf(generated));

    // データと manifest を保存してから、カタログに最初の 1 行を公開する。
    const storage = integrationStorage();
    await storage.put(data.path, data.file);
    for (const manifest of built.manifests) {
      await storage.put(manifest.path, manifest.bytes);
    }
    await storage.put(built.manifestListPath, built.manifestListBytes);
    const snapshot = at(generated.snapshots, 0);
    await catalog.updateTable(namespace, TABLE, {
      requirements: [
        { type: "assert-table-uuid", uuid: metadata.tableUuid },
        { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
      ],
      updates: [
        { action: "add-snapshot", snapshot },
        {
          action: "set-snapshot-ref",
          refName: "main",
          snapshotId: snapshot.snapshotId,
          type: "branch",
        },
      ],
    });

    // v3 の行 ID が次の追記で重ならないように、再取得した値が進んでいることを確かめる。
    const loaded = await catalog.loadTable(namespace, TABLE);
    assert.equal(loaded.metadata.currentSnapshotId, snapshot.snapshotId);
    assert.equal(loaded.metadata.nextRowId, 1n);
    assert.equal(at(loaded.metadata.snapshots, 0).firstRowId, 0n);
    assert.equal(at(loaded.metadata.snapshots, 0).addedRows, 1n);
  } finally {
    await options.snapshot.close();
  }
});

test("requirements と updates を送ってプロパティとスキーマを更新できる", async () => {
  const catalog = await connectCatalog();
  const namespace = uniqueNamespace();
  const before = await tableOf(catalog, namespace);
  const baseRequirements: readonly TableRequirement[] = [
    { type: "assert-table-uuid", uuid: before.tableUuid },
    { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
    { type: "assert-current-schema-id", currentSchemaId: before.currentSchemaId },
    { type: "assert-default-spec-id", defaultSpecId: before.defaultSpecId },
  ];
  const withProperties = await catalog.updateTable(namespace, "events", {
    requirements: baseRequirements,
    updates: [{ action: "set-properties", updates: { "ake.push.protocol-version": "1" } }],
  });
  assert.equal(withProperties.metadata.properties["ake.push.protocol-version"], "1");
  assert.equal(withProperties.metadata.currentSchemaId, before.currentSchemaId);

  const withSchema = await catalog.updateTable(namespace, "events", {
    requirements: [
      { type: "assert-table-uuid", uuid: withProperties.metadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
      {
        type: "assert-current-schema-id",
        currentSchemaId: withProperties.metadata.currentSchemaId,
      },
      {
        type: "assert-default-spec-id",
        defaultSpecId: withProperties.metadata.defaultSpecId,
      },
    ],
    updates: [
      { action: "add-schema", schema: extendedSchema() },
      { action: "set-current-schema", schemaId: -1 },
    ],
  });
  assert.notEqual(withSchema.metadata.currentSchemaId, before.currentSchemaId);
  assert.equal(withSchema.metadata.schemas.length, 2);
  assert.equal(currentSchemaOf(withSchema.metadata).fields.length, 3);

  // 古いスキーマ ID を要求すると、カタログはコミットを拒否する。
  const conflict = await restErrorOf(
    catalog.updateTable(namespace, "events", {
      requirements: baseRequirements,
      updates: [{ action: "set-properties", updates: { "ake.push.protocol-version": "2" } }],
    }),
  );
  assert.equal(conflict.kind, "conflict");
  assert.equal(conflict.status, 409);
  assert.equal(conflict.errorType, "CommitFailedException");
});

test("存在しないテーブルと重複した名前空間をエラーとして扱う", async () => {
  const config = await prepareCatalog();
  const catalog = await IcebergRestCatalogClient.connect(catalogOptions(config));
  const namespace = uniqueNamespace();
  await catalog.createNamespace(namespace);

  const notFound = await restErrorOf(catalog.loadTable(namespace, "missing"));
  assert.equal(notFound.kind, "notFound");
  assert.equal(notFound.status, 404);
  assert.equal(notFound.errorType, "NoSuchTableException");

  const conflict = await restErrorOf(catalog.createNamespace(namespace));
  assert.equal(conflict.kind, "conflict");
  assert.equal(conflict.status, 409);
  // 名前空間の重複はどちらも 409 だが、カタログが返す例外名は異なる。
  const duplicateNamespaceError = {
    s3tables: "CommitFailedException",
    polaris: "AlreadyExistsException",
  };
  assert.equal(conflict.errorType, duplicateNamespaceError[config.type]);
});

// oxlint-disable unicorn/no-null -- REST の null を扱うため
//
// Iceberg REST Catalog クライアントを、実際のカタログで確かめる結合テスト。
//
// 通常の単体テストからは外し、GitHub Actions で実サービスを起動して実行する。
// 接続情報は環境変数で渡す。テーブルの metadata とデータは、同じジョブで
// 起動した kikyo-local の S3 互換 API に置かれる。

import { randomUUID } from "node:crypto";

import { assert, test } from "vite-plus/test";

import { bearerAuth } from "../../src/remote/auth.ts";
import {
  IcebergRestCatalogClient,
  IcebergRestCatalogError,
} from "../../src/remote/iceberg_rest_catalog.ts";
import type {
  Schema,
  TableMetadata,
  TableRequirement,
} from "../../src/remote/iceberg_rest_types.ts";
import { ensureBucket, environmentOf } from "./support.ts";

/** 結合テストで使うカタログの接続情報 */
const CATALOG_URI = environmentOf("AKE_REMOTE_REST_URI");
const WAREHOUSE = environmentOf("AKE_REMOTE_REST_WAREHOUSE");
const TOKEN = environmentOf("AKE_REMOTE_REST_TOKEN");

/** テスト用のバケットを作るための接続情報 */
const TEST_BUCKET = {
  endpoint: environmentOf("AKE_REMOTE_S3_ENDPOINT"),
  region: environmentOf("AKE_REMOTE_S3_REGION"),
  bucket: environmentOf("AKE_REMOTE_S3_BUCKET"),
  accessKeyId: environmentOf("AKE_REMOTE_S3_ACCESS_KEY_ID"),
  secretAccessKey: environmentOf("AKE_REMOTE_S3_SECRET_ACCESS_KEY"),
};

/** バケットを用意してカタログへ接続する */
async function connectCatalog(): Promise<IcebergRestCatalogClient> {
  await ensureBucket(TEST_BUCKET);
  return IcebergRestCatalogClient.connect({
    uri: CATALOG_URI,
    warehouse: WAREHOUSE,
    auth: bearerAuth(TOKEN),
  });
}

/** テストごとに重ならない名前空間 */
function uniqueNamespace(): readonly string[] {
  return [`ake_integration_${randomUUID().replaceAll("-", "")}`];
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

/** 失敗した操作から IcebergRestCatalogError を取り出す */
async function restErrorOf(operation: Promise<unknown>): Promise<IcebergRestCatalogError> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof IcebergRestCatalogError) {
      return error;
    }
    throw error;
  }
  throw new Error("REST catalog operation must fail");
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
  assert.equal(created.metadata.schemas.length, 1);
  assert.match(created.metadata.location, /\/events$/u);

  const loaded = await catalog.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, created.metadata.tableUuid);
  assert.equal(loaded.metadata.location, created.metadata.location);
  assert.equal(loaded.metadata.schemas.length, 1);
  assert.equal(loaded.metadata.properties["owner"], "ake");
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
  const catalog = await connectCatalog();
  const namespace = uniqueNamespace();
  await catalog.createNamespace(namespace);

  const notFound = await restErrorOf(catalog.loadTable(namespace, "missing"));
  assert.equal(notFound.kind, "notFound");
  assert.equal(notFound.status, 404);
  assert.equal(notFound.errorType, "NoSuchTableException");

  const conflict = await restErrorOf(catalog.createNamespace(namespace));
  assert.equal(conflict.kind, "conflict");
  assert.equal(conflict.status, 409);
  assert.equal(conflict.errorType, "AlreadyExistsException");
});

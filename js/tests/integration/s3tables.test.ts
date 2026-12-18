// S3 Tables の管理 API と Iceberg REST を kikyo-local で確かめる結合テスト。
//
// テーブルバケットは管理 API の CreateTableBucket で作り、その ARN を warehouse と
// して S3 Tables の Iceberg REST に SigV4 (service=s3tables) で接続する。

import { randomUUID } from "node:crypto";

import { assert, test } from "vite-plus/test";

import { IcebergRestCatalogClient } from "../../src/remote/iceberg_rest_catalog.ts";
import { parseTableMetadataBytes } from "../../src/remote/iceberg_rest_types.ts";
import { catalogOptions } from "./catalog.ts";
import { integrationStorage, prepareCatalog } from "./support.ts";

test("S3 Tables が保存した v3 の metadata を S3 から読み戻せる", async () => {
  const config = await prepareCatalog();
  assert.match(config.warehouse, /^arn:aws:s3tables:/u);
  const catalog = await IcebergRestCatalogClient.connect(catalogOptions(config));
  const suffix = randomUUID().replaceAll("-", "").slice(0, 12);
  const namespace = [`ake_s3tables_${suffix}`];
  await catalog.createNamespace(namespace, { owner: "ake" });

  // バケット名やテーブル名から保存先を組み立てず、カタログから受け取った場所を使う。
  const created = await catalog.createTable(namespace, {
    name: "events",
    schema: {
      type: "struct",
      fields: [{ id: 1, name: "id", required: true, type: "long" }],
    },
  });
  assert.equal(created.metadata.formatVersion, 3);
  const { metadataLocation } = await catalog.loadTable(namespace, "events");
  assert.isNotNull(metadataLocation);
  assert.isTrue(metadataLocation.startsWith(`${created.metadata.location}/metadata/`));
  const bytes = await integrationStorage().get(metadataLocation);
  assert.isDefined(bytes);
  const stored = parseTableMetadataBytes(bytes);
  assert.equal(stored.tableUuid, created.metadata.tableUuid);
  assert.equal(stored.formatVersion, 3);
  assert.equal(stored.nextRowId, 0n);
});

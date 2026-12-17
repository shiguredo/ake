// oxlint-disable unicorn/no-null -- Iceberg REST の null を扱うため
//
// S3 Tables の管理 API と Iceberg REST を kikyo-local で確かめる結合テスト。
//
// テーブルバケットは管理 API の CreateTableBucket で作り、その ARN を warehouse と
// して S3 Tables の Iceberg REST に SigV4 (service=s3tables) で接続する。

import { randomUUID } from "node:crypto";

import { assert, test } from "vite-plus/test";

import { sigV4Auth } from "../../src/remote/auth.ts";
import { IcebergRestCatalogClient } from "../../src/remote/iceberg_rest_catalog.ts";
import { createS3TablesBucket, environmentOf } from "./support.ts";

/** S3 Tables の管理 API のベース URL */
const MANAGEMENT_ENDPOINT = environmentOf("AKE_REMOTE_S3TABLES_ENDPOINT");

/** S3 Tables の Iceberg REST の URL */
const REST_URI = environmentOf("AKE_REMOTE_S3TABLES_REST_URI");

/** SigV4 のリージョン */
const REGION = environmentOf("AKE_REMOTE_S3_REGION");

/** アクセスキー ID */
const ACCESS_KEY_ID = environmentOf("AKE_REMOTE_S3_ACCESS_KEY_ID");

/** シークレットアクセスキー */
const SECRET_ACCESS_KEY = environmentOf("AKE_REMOTE_S3_SECRET_ACCESS_KEY");

test("S3 Tables の管理 API と Iceberg REST でテーブルを作成して更新できる", async () => {
  const suffix = randomUUID().replaceAll("-", "").slice(0, 12);
  const bucketArn = await createS3TablesBucket(
    {
      managementEndpoint: MANAGEMENT_ENDPOINT,
      region: REGION,
      accessKeyId: ACCESS_KEY_ID,
      secretAccessKey: SECRET_ACCESS_KEY,
    },
    `ake-${suffix}`,
  );
  assert.match(bucketArn, /^arn:aws:s3tables:/u);

  const catalog = await IcebergRestCatalogClient.connect({
    uri: REST_URI,
    warehouse: bucketArn,
    auth: sigV4Auth({
      region: REGION,
      service: "s3tables",
      credentials: {
        accessKeyId: ACCESS_KEY_ID,
        secretAccessKey: SECRET_ACCESS_KEY,
      },
    }),
  });
  const namespace = [`ake_s3tables_${suffix}`];
  await catalog.createNamespace(namespace, { owner: "ake" });
  const created = await catalog.createTable(namespace, {
    name: "events",
    schema: {
      type: "struct",
      fields: [{ id: 1, name: "id", required: true, type: "long" }],
    },
    properties: { owner: "ake" },
  });
  const loaded = await catalog.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, created.metadata.tableUuid);
  // location を指定せずに作ったテーブルは、次回も同じ S3 の保存先を参照する
  assert.match(created.metadata.location, /^s3:\/\/[^/]+/u);
  assert.equal(loaded.metadata.location, created.metadata.location);

  const updated = await catalog.updateTable(namespace, "events", {
    requirements: [
      { type: "assert-table-uuid", uuid: loaded.metadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
      {
        type: "assert-current-schema-id",
        currentSchemaId: loaded.metadata.currentSchemaId,
      },
      {
        type: "assert-default-spec-id",
        defaultSpecId: loaded.metadata.defaultSpecId,
      },
    ],
    updates: [{ action: "set-properties", updates: { "ake.s3tables.test": "ok" } }],
  });
  assert.equal(updated.metadata.tableUuid, created.metadata.tableUuid);
  assert.equal(updated.metadata.properties["ake.s3tables.test"], "ok");
});

// S3 Tables の管理 API と Iceberg REST を kikyo-local で確かめる結合テスト。
//
// テーブルバケットは管理 API の CreateTableBucket で作り、その ARN を warehouse と
// して S3 Tables の Iceberg REST に SigV4 (service=s3tables) で接続する。

import { randomUUID } from "node:crypto";

import { assert, test } from "vite-plus/test";

import { sigV4Auth } from "../../src/remote/auth.ts";
import { IcebergRestCatalogClient } from "../../src/remote/iceberg_rest_catalog.ts";
import { createS3TablesBucket, environmentOf, restErrorOf } from "./support.ts";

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

test("kikyo-local の S3 Tables に接続し、v3 非対応のときに v2 のテーブルを残さない", async () => {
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
  assert.isTrue(await catalog.namespaceExists(namespace));

  // S3 Tables では location を指定しない。kikyo-local のこの API は v3 を拒否する。
  // 作成要求の形式を落として再試行していないことを、同じ名前で読み直して確かめる。
  const rejected = await restErrorOf(
    catalog.createTable(namespace, {
      name: "events",
      schema: {
        type: "struct",
        fields: [{ id: 1, name: "id", required: true, type: "long" }],
      },
    }),
  );
  assert.equal(rejected.status, 400);
  assert.match(rejected.message, /unsupported format-version/u);
  const missing = await restErrorOf(catalog.loadTable(namespace, "events"));
  assert.equal(missing.status, 404);
  assert.equal(missing.errorType, "NoSuchTableException");
});

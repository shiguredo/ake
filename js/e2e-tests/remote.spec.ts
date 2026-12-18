// S3 クライアント、Iceberg REST Catalog クライアント、S3 Tables を、実際のブラウザから
// kikyo-local と Apache Polaris に接続して確かめる。
//
// Node.js の結合テストでは確認できない CORS のプリフライト、ブラウザの fetch、
// Web Crypto を通る経路を確認する。REST は新規にテーブルを作る経路と、既存の
// テーブルを読み込んで更新する経路の両方を確認する。S3 Tables は SigV4、
// Polaris は Bearer トークンを使い、どちらも v3 のテーブルへ書き込む。

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";

import type { Page } from "@playwright/test";

import { IcebergRestCatalogClient } from "../src/remote/iceberg_rest_catalog.ts";
import { parseS3Uri } from "../src/remote/s3.ts";
import { uuidV7 } from "../src/remote/uuid.ts";
import { catalogOptions } from "../tests/integration/catalog.ts";
import type { IntegrationCatalog } from "../tests/integration/catalog.ts";
import {
  configureBucketCors,
  environmentOf,
  integrationBucket,
  prepareCatalog,
} from "../tests/integration/support.ts";
import { test as base } from "./fixtures.ts";
import type { BrowserPushConfig } from "./remote_api.ts";

/** 結合テストで使う S3 互換サービスの接続情報 */
const STORAGE = integrationBucket();
const CATALOG_TYPE = environmentOf("AKE_REMOTE_CATALOG");

/** ブラウザに渡す設定と、同じカタログを Node.js から確認するクライアント */
interface RemoteCatalog {
  readonly config: IntegrationCatalog;
  readonly client: IcebergRestCatalogClient;
}

/** テストごとに S3 Tables のテーブルバケットを分け、CORS の設定を独立させる */
const test = base.extend<{ remote: RemoteCatalog }>({
  remote: async ({ baseURL }, use) => {
    const config = await prepareCatalog();
    const client = await IcebergRestCatalogClient.connect(catalogOptions(config));
    if (config.type === "s3tables") {
      // 同じテーブルバケット内のテーブルは、通常の S3 バケットとは別の保存先を共有する。
      // 最初のテーブルの location からバケットを取得し、ブラウザの書き込みを許可する。
      const { location } = await seedExistingTable(client, ["cors"]);
      const { bucket } = parseS3Uri(location);
      assert.ok(baseURL !== undefined);
      await configureBucketCors({ ...STORAGE, bucket }, new URL(baseURL).origin);
    }
    await use({ config, client });
  },
});

/** 名前空間とストアの名前をテストごとに分ける */
function uniqueSuffix(): string {
  return crypto.randomUUID().replaceAll("-", "").slice(0, 12);
}

/** DuckDB CLI の実行ファイル。省略した場合は PATH 上の duckdb を使う */
const DUCKDB_BIN = process.env["AKE_REMOTE_DUCKDB"] ?? "duckdb";

/** テストページを開き、リモートテスト用の API が公開されるのを待つ */
async function openRemotePage(page: Page): Promise<void> {
  await page.goto("/remote.html");
  await page.waitForFunction(() => "remoteAkeTest" in window);
}

/** DuckDB の SQL に安全に埋め込む文字列リテラルを作る */
function sqlString(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

/** DuckDB CLI でリモートの Iceberg テーブルを読み、行を JSON として返す */
function readDuckDbRows(metadataLocation: string): unknown {
  const endpoint = new URL(STORAGE.endpoint);
  const sql = [
    ".output /dev/null",
    "LOAD httpfs;",
    "LOAD iceberg;",
    "CREATE SECRET ake_s3 (",
    "  TYPE s3,",
    `  KEY_ID ${sqlString(STORAGE.accessKeyId)},`,
    `  SECRET ${sqlString(STORAGE.secretAccessKey)},`,
    `  REGION ${sqlString(STORAGE.region)},`,
    `  ENDPOINT ${sqlString(endpoint.host)},`,
    "  URL_STYLE 'path',",
    `  USE_SSL ${endpoint.protocol === "https:" ? "true" : "false"}`,
    ");",
    ".output stdout",
    // 合成列の field ID が一致しないと、Iceberg の読み取りでは NULL になってしまう。
    "SELECT id, label, _row_id, _ake_partition_start IS NOT NULL AS has_start",
    `FROM iceberg_scan(${sqlString(metadataLocation)}) ORDER BY _row_id;`,
  ].join("\n");
  let output: string;
  try {
    output = execFileSync(DUCKDB_BIN, ["-json", "-bail"], {
      input: sql,
      encoding: "utf8",
      timeout: 30_000,
      killSignal: "SIGKILL",
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`DuckDB could not read the pushed table: ${message}`, { cause: error });
  }
  const text = output.trim();
  if (text === "") {
    throw new Error("DuckDB returned no output");
  }
  const rows: unknown = JSON.parse(text);
  return rows;
}

/** カタログに名前空間とテーブルを用意し、確定した保存先や UUID を返す */
async function seedExistingTable(catalog: IcebergRestCatalogClient, namespace: readonly string[]) {
  await catalog.createNamespace(namespace, { owner: "ake" });
  const created = await catalog.createTable(namespace, {
    name: "events",
    schema: {
      type: "struct",
      fields: [{ id: 1, name: "id", required: true, type: "long" }],
    },
    properties: { owner: "ake" },
  });
  return created.metadata;
}

/** push 元のディレクトリを分け、同じ接続先にブラウザと Node.js からアクセスする */
function pushConfig(
  remote: RemoteCatalog,
  namespace: readonly string[],
  directory: string,
): BrowserPushConfig {
  return {
    directory,
    localTable: "events",
    storage: STORAGE,
    catalog: remote.config,
    namespace,
    remoteTable: "events",
  };
}

test("ブラウザから S3 互換オブジェクトを PUT して HEAD できる", async ({ page }) => {
  await openRemotePage(page);
  const text = "ake browser s3";
  const key = `browser/${crypto.randomUUID()}/object.bin`;
  const uri = `s3://${STORAGE.bucket}/${key}`;
  const result = await page.evaluate(
    (input) => window.remoteAkeTest.s3PutAndHead(input.config, input.uri, input.text),
    { config: STORAGE, uri, text },
  );
  assert.equal(result.bytesSize, String(text.length));
  assert.equal(result.blobSize, String(text.length));
});

test("ブラウザから Iceberg REST Catalog の名前空間とテーブルを操作できる", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const namespace = [`browser_${uniqueSuffix()}`];
  const result = await page.evaluate((config) => window.remoteAkeTest.restRoundTrip(config), {
    catalog: remote.config,
    namespace,
    table: "events",
  });
  assert.equal(result.namespaceExisted, false);
  assert.equal(result.namespaceExistsAfter, true);
  assert.match(result.tableUuid, /^[0-9a-f-]{36}$/iu);
  assert.equal(result.property, "ok");
});

test("ブラウザから既存の Iceberg テーブルを読み込んで更新できる", async ({ page, remote }) => {
  const namespace = [`browser_existing_${uniqueSuffix()}`];
  const seeded = await seedExistingTable(remote.client, namespace);
  await openRemotePage(page);
  // 既存テーブルの更新と、Idempotency-Key を含むプリフライトの CORS を確認する
  const result = await page.evaluate((config) => window.remoteAkeTest.restUpdateExisting(config), {
    catalog: remote.config,
    namespace,
    table: "events",
    idempotencyKey: uuidV7(),
  });
  assert.equal(result.tableUuid, seeded.tableUuid);
  assert.equal(result.property, "ok");

  // ブラウザの更新がカタログに保存されたことを、Node.js 側から読み直して確かめる
  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, seeded.tableUuid);
  assert.equal(loaded.metadata.properties["ake.browser.existing"], "ok");
});

if (CATALOG_TYPE === "s3tables") {
  test("ブラウザから S3 Tables のテーブルバケットを作り、v3 テーブルを作成して読み戻せる", async ({
    page,
  }) => {
    await openRemotePage(page);
    const suffix = uniqueSuffix();
    const result = await page.evaluate((config) => window.remoteAkeTest.s3TablesCreate(config), {
      ...STORAGE,
      managementEndpoint: environmentOf("AKE_REMOTE_S3TABLES_ENDPOINT"),
      restUri: environmentOf("AKE_REMOTE_REST_URI"),
      bucket: `ake-browser-${suffix}`,
      namespace: [`browser_s3tables_${suffix}`],
      table: "events",
    });
    assert.match(result.bucketArn, /^arn:aws:s3tables:/u);
    assert.equal(result.formatVersion, 3);
  });
}

/** テーブルの新規作成、増分の追記、同じスナップショットの再送を確かめる */
async function checkPush(
  page: Page,
  remote: RemoteCatalog,
  suffix: string,
  storePath?: string,
): Promise<void> {
  await openRemotePage(page);
  const namespace = [`push_${suffix}`];
  // カタログが location を無視する場合でも、実際に送った作成要求を検査する
  const createRequests: unknown[] = [];
  page.on("request", (request) => {
    if (request.method() === "POST" && new URL(request.url()).pathname.endsWith("/tables")) {
      createRequests.push(request.postDataJSON());
    }
  });
  const result = await page.evaluate((config) => window.remoteAkeTest.pushLocalTable(config), {
    ...pushConfig(remote, namespace, `push-${suffix}`),
    ...(storePath === undefined ? {} : { storePath }),
  });
  assert.equal(createRequests.length, 1);
  const [request] = createRequests;
  assert.ok(typeof request === "object" && request !== null);
  if (storePath === undefined) {
    assert.ok(!("location" in request));
  } else {
    assert.ok("location" in request);
    assert.equal(request.location, `${storePath}/tables/events`);
    assert.equal(result.location, request.location);
  }
  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.equal(result.third.created, false);
  assert.notEqual(result.first.localSnapshotId, result.second.localSnapshotId);
  assert.notEqual(result.first.remoteSnapshotId, result.second.remoteSnapshotId);
  assert.equal(result.third.localSnapshotId, result.second.localSnapshotId);
  assert.equal(result.third.remoteSnapshotId, result.second.remoteSnapshotId);
  assert.match(result.tableUuid, /^[0-9a-f-]{36}$/iu);

  // commit の応答だけでなく、カタログから読み直しても最新の snapshot が公開されている
  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.equal(loaded.metadata.formatVersion, 3);
  assert.equal(loaded.metadata.nextRowId, 2n);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.equal(loaded.metadata.location, result.location);

  // 初回も増分も、カタログが返した保存先の下に manifest list を置く
  const location = result.location.replace(/\/+$/u, "");
  assert.equal(loaded.metadata.snapshots.length, 2);
  for (const snapshot of loaded.metadata.snapshots) {
    assert.ok(snapshot.manifestList.startsWith(`${location}/writers/`));
  }

  // push したリモートの metadata とファイルを、実際の DuckDB から読み戻す
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
    { id: 2, label: "two", _row_id: 1, has_start: true },
  ]);
}

test("storePath を省略するとカタログが決めた保存先へ push できる", async ({ page, remote }) => {
  const suffix = uniqueSuffix();
  await checkPush(page, remote, suffix);
});

// S3 Tables の保存先はカタログが決める。明示した保存先への作成は Polaris で確かめる。
if (CATALOG_TYPE === "polaris") {
  test("storePath を指定するとその配下にテーブルを作って push できる", async ({ page, remote }) => {
    const suffix = uniqueSuffix();
    await checkPush(page, remote, suffix, `s3://${STORAGE.bucket}/push-${suffix}`);
  });
}

test("既存のリモートテーブルへ異なる field ID のまま push できる", async ({ page, remote }) => {
  const suffix = uniqueSuffix();
  const namespace = [`push_existing_${suffix}`];
  const storePath =
    remote.config.type === "polaris" ? `s3://${STORAGE.bucket}/push-existing-${suffix}` : undefined;
  // kikyo-local の S3 Tables は指定した非連番の ID を保持し、Polaris は採番し直す。
  // どちらも作成後にカタログから返された ID と保存先を使って書き込む。
  const catalog = remote.client;
  await catalog.createNamespace(namespace, { owner: "ake" });
  const created = await catalog.createTable(namespace, {
    name: "events",
    ...(storePath === undefined ? {} : { location: `${storePath}/tables/events` }),
    schema: {
      type: "struct",
      fields: [
        { id: 10, name: "id", required: true, type: "int" },
        { id: 20, name: "label", required: true, type: "string" },
        { id: 30, name: "_ake_partition_start", required: false, type: "timestamptz" },
      ],
    },
    partitionSpec: {
      specId: 0,
      fields: [{ sourceId: 30, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" }],
    },
    properties: { "format-version": "3" },
  });
  await openRemotePage(page);
  const config = {
    ...pushConfig(remote, namespace, `push-existing-${suffix}`),
    ...(storePath === undefined ? {} : { storePath }),
  };
  const result = await page.evaluate(
    (options) => window.remoteAkeTest.pushLocalTable(options),
    config,
  );
  assert.equal(result.first.created, false);
  assert.equal(result.second.created, false);
  assert.equal(result.third.created, false);
  assert.equal(result.location, created.metadata.location);

  const loaded = await catalog.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
    { id: 2, label: "two", _row_id: 1, has_start: true },
  ]);

  // メモリ上の状態を捨て、同じ snapshot でも IndexedDB の対応表を使うことを確認する。
  await openRemotePage(page);
  const pushUnchanged = () =>
    page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config);
  assert.equal(await pushUnchanged(), result.second.remoteSnapshotId);

  // 外部の書き手が label を削除し、新しい ID で同名列を追加する。
  // 必須列なので、追加前の行に対するデフォルト値も指定する。
  const { metadata } = loaded;
  const current = metadata.schemas.find((schema) => schema.schemaId === metadata.currentSchemaId);
  assert.ok(current !== undefined);
  const [, label] = current.fields;
  assert.ok(label !== undefined && label.name === "label");
  const updated = await catalog.updateTable(namespace, "events", {
    requirements: [
      { type: "assert-table-uuid", uuid: metadata.tableUuid },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: metadata.currentSnapshotId },
      { type: "assert-current-schema-id", currentSchemaId: metadata.currentSchemaId },
      { type: "assert-default-spec-id", defaultSpecId: metadata.defaultSpecId },
    ],
    updates: [
      {
        action: "add-schema",
        schema: {
          type: "struct",
          fields: current.fields.with(1, { ...label, id: 31, initialDefault: "" }),
        },
      },
      { action: "set-current-schema", schemaId: -1 },
    ],
  });
  assert.notEqual(updated.metadata.currentSchemaId, metadata.currentSchemaId);
  await assert.rejects(pushUnchanged(), /field id.*label/u);
  const after = await catalog.loadTable(namespace, "events");
  assert.equal(after.metadata.currentSnapshotId, metadata.currentSnapshotId);
});

test("push の再試行は同じ Idempotency-Key とリクエスト本文を再送する", async ({ page, remote }) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_retry_${suffix}`];
  const requests: { readonly idempotencyKey: string | undefined; readonly body: string }[] = [];

  // 最初の updateTable だけをブラウザに失敗させる。カタログには届かないので、
  // push の pending に保存した内容がそのまま再送される経路を確認できる。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    requests.push({
      idempotencyKey: route.request().headers()["idempotency-key"],
      body: route.request().postData() ?? "",
    });
    if (requests.length === 1) {
      await route.abort("failed");
      return;
    }
    await route.continue();
  });

  const result = await page.evaluate((config) => window.remoteAkeTest.pushLocalTable(config), {
    ...pushConfig(remote, namespace, `push-retry-${suffix}`),
    retryFirstPush: true,
  });

  assert.ok(result.firstError !== undefined);
  const firstRequest = requests.at(0);
  const retriedRequest = requests.at(1);
  assert.ok(firstRequest !== undefined);
  assert.ok(retriedRequest !== undefined);
  assert.match(
    firstRequest.idempotencyKey ?? "",
    /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu,
  );
  assert.equal(retriedRequest.idempotencyKey, firstRequest.idempotencyKey);
  assert.equal(retriedRequest.body, firstRequest.body);
  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
});

test("push は commit 後に応答を失っても同じ snapshot を重複して commit しない", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_lost_${suffix}`];
  let updateCount = 0;

  // カタログが最初の commit を受理したことを確かめてから、ブラウザへの応答だけを切断する。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    updateCount += 1;
    if (updateCount === 1) {
      const response = await route.fetch();
      assert.ok(response.ok());
      await route.abort("failed");
      return;
    }
    await route.continue();
  });

  const result = await page.evaluate((config) => window.remoteAkeTest.pushLocalTable(config), {
    ...pushConfig(remote, namespace, `push-lost-${suffix}`),
    retryFirstPush: true,
  });

  assert.ok(result.firstError !== undefined);
  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.equal(updateCount, 2);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.snapshots.length, 2);
  assert.equal(loaded.metadata.nextRowId, 2n);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
});

test("push はカタログの競合時に最新の状態を読み込んで再試行する", async ({
  page,
  context,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_conflict_${suffix}`];
  const requests: { readonly idempotencyKey: string | undefined; readonly body: string }[] = [];
  const paused = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let pausedFirstRequest = false;

  // 最初の updateTable をカタログへ送る前に止める。その間に別のページから
  // 同じテーブルへ push し、前提条件を古くする。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    requests.push({
      idempotencyKey: route.request().headers()["idempotency-key"],
      body: route.request().postData() ?? "",
    });
    if (!pausedFirstRequest) {
      pausedFirstRequest = true;
      paused.resolve();
      await release.promise;
    }
    await route.continue();
  });

  const pushFromOther = async () => {
    const otherPage = await context.newPage();
    try {
      await openRemotePage(otherPage);
      return await otherPage.evaluate((config) => window.remoteAkeTest.pushLocalTable(config), {
        ...pushConfig(remote, namespace, `push-conflict-other-${suffix}`),
        firstId: 10,
        secondId: 20,
      });
    } finally {
      await otherPage.close();
    }
  };

  const firstPush = page.evaluate(
    (config) => window.remoteAkeTest.pushLocalTable(config),
    pushConfig(remote, namespace, `push-conflict-${suffix}`),
  );
  await paused.promise;
  const otherResult = await pushFromOther();
  assert.equal(otherResult.first.created, false);
  release.resolve();
  const result = await firstPush;

  assert.equal(result.firstError, undefined);
  assert.equal(result.first.created, true);
  const firstRequest = requests.at(0);
  const retriedRequest = requests.at(1);
  assert.ok(firstRequest !== undefined);
  assert.ok(retriedRequest !== undefined);
  assert.match(
    firstRequest.idempotencyKey ?? "",
    /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu,
  );
  assert.notEqual(retriedRequest.idempotencyKey, firstRequest.idempotencyKey);
  assert.notEqual(retriedRequest.body, firstRequest.body);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 10, label: "one", _row_id: 0, has_start: true },
    { id: 20, label: "two", _row_id: 1, has_start: true },
    { id: 1, label: "one", _row_id: 2, has_start: true },
    { id: 2, label: "two", _row_id: 3, has_start: true },
  ]);
});

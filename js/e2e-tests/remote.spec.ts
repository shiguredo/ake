// S3 クライアント、Iceberg REST Catalog クライアント、S3 Tables を、実際のブラウザから
// kikyo-local と Apache Polaris に接続して確かめる。
//
// Node.js の結合テストでは確認できない CORS のプリフライト、ブラウザの fetch、
// Web Crypto を通る経路を確認する。REST は新規にテーブルを作る経路と、既存の
// テーブルを読み込んで更新する経路の両方を確認する。S3 Tables は SigV4、
// Polaris は Bearer トークンを使い、どちらも v3 のテーブルへ書き込む。

// oxlint-disable import/max-dependencies -- manifest の検査と統合テストのヘルパーを直接使うため

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";

import type { BrowserContext, Page } from "@playwright/test";

import { IcebergRestCatalogClient } from "../src/remote/iceberg_rest_catalog.ts";
import type { TableMetadata } from "../src/remote/iceberg_rest_types.ts";
import { readManifestList } from "../src/remote/manifest_list.ts";
import { parseS3Uri } from "../src/remote/s3.ts";
import { catalogOptions, dropPolarisTestTable } from "../tests/integration/catalog.ts";
import type { IntegrationCatalog } from "../tests/integration/catalog.ts";
import {
  configureBucketCors,
  environmentOf,
  integrationBucket,
  integrationStorage,
  prepareCatalog,
  restErrorOf,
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

/** DuckDB CLI でリモートの JSON テーブルを読み、型付きの列と行 ID を JSON として返す */
function readDuckDbJsonStatuses(metadataLocation: string): unknown {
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
    // VARIANT の payload は読まず、型付きの status と行 ID だけを選ぶ。
    "SELECT status, _row_id",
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
    throw new Error(`DuckDB could not read the pushed JSON table: ${message}`, { cause: error });
  }
  const text = output.trim();
  if (text === "") {
    throw new Error("DuckDB returned no output");
  }
  const rows: unknown = JSON.parse(text);
  return rows;
}

/**
 * Avro の Object Container File のヘッダーにあるメタデータを読む
 *
 * manifest のヘッダーには partition spec と Avro スキーマが文字列として入る。
 * ここではブロックを読まず、先頭のヘッダーの map<string, bytes> だけを取り出す。
 */
function avroHeaderMetadataOf(bytes: Uint8Array): ReadonlyMap<string, string> {
  // Object Container File は Magic Bytes "Obj\x01" で始まり、ヘッダーの map が続く。
  const decoder = new TextDecoder();
  if (bytes.length < 4 || decoder.decode(bytes.subarray(0, 4)) !== "Obj\u0001") {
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

/** 現在のスナップショットの manifest list と、データ manifest のヘッダーを S3 から読む */
async function readCurrentManifest(metadata: TableMetadata): Promise<{
  readonly manifestCount: number;
  readonly partitionSpecId: number;
  readonly partitionSpec: unknown;
  readonly avroSchema: string;
}> {
  const snapshot = metadata.snapshots.find(
    (candidate) => candidate.snapshotId === metadata.currentSnapshotId,
  );
  if (snapshot === undefined) {
    throw new Error("current snapshot is missing for manifest inspection");
  }
  const storage = integrationStorage();
  const manifestListBytes = await storage.get(snapshot.manifestList);
  if (manifestListBytes === undefined) {
    throw new Error(`manifest list is missing: path=${snapshot.manifestList}`);
  }
  // manifest list は 1 つの spec だけを使うテーブルのエントリーを持つ。
  const entries = await readManifestList(manifestListBytes);
  // 追記を重ねた snapshot では、引き継いだ manifest の後ろに今回の manifest が並ぶ。
  const dataManifest = entries.findLast((entry) => entry.content === 0);
  if (dataManifest === undefined) {
    throw new Error("manifest list has no data manifest");
  }
  const manifestBytes = await storage.get(dataManifest.manifestPath);
  if (manifestBytes === undefined) {
    throw new Error(`manifest is missing: path=${dataManifest.manifestPath}`);
  }
  const header = avroHeaderMetadataOf(manifestBytes);
  const partitionSpecText = header.get("partition-spec");
  const avroSchema = header.get("avro.schema");
  if (partitionSpecText === undefined || avroSchema === undefined) {
    throw new Error("manifest header has no partition spec or avro schema");
  }
  return {
    manifestCount: entries.length,
    partitionSpecId: dataManifest.partitionSpecId,
    partitionSpec: JSON.parse(partitionSpecText) as unknown,
    avroSchema,
  };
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
  addLabelColumn = false,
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
    ...(addLabelColumn ? { addLabelColumn: true } : {}),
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
  if (addLabelColumn) {
    // 合成列の後に label を追加したローカルの field ID は列順に [1, 3, 2] である。
    // カタログが採番し直しても、作成要求ではローカルの ID をそのまま送る。
    const {
      schema,
    }: { readonly schema?: { readonly fields?: readonly { readonly id?: unknown }[] } } =
      request as {
        readonly schema?: { readonly fields?: readonly { readonly id?: unknown }[] };
      };
    assert.deepEqual(
      schema?.fields?.map((field) => field.id),
      [1, 3, 2],
    );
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
  if (addLabelColumn) {
    // Polaris は列順に 1..3 を採番し直すが、ローカルに保存したスキーマの ID は [1, 3, 2] のまま。
    assert.deepEqual(result.localFieldIds, [1, 3, 2]);
    const current = loaded.metadata.schemas.find(
      (schema) => schema.schemaId === loaded.metadata.currentSchemaId,
    );
    assert.ok(current !== undefined);
    assert.deepEqual(
      current.fields.map((field) => ({ id: field.id, name: field.name })),
      [
        { id: 1, name: "id" },
        { id: 2, name: "label" },
        { id: 3, name: "_ake_partition_start" },
      ],
    );
    const [partitionSpec] = loaded.metadata.partitionSpecs;
    assert.ok(partitionSpec !== undefined);
    // ローカルの合成列 ID 2 が、リモートの合成列 ID 3 へ対応付けられる。
    assert.deepEqual(
      partitionSpec.fields.map(({ sourceId, fieldId, transform }) => ({
        sourceId,
        fieldId,
        transform,
      })),
      [{ sourceId: 3, fieldId: 1000, transform: "hour" }],
    );
    // manifest の partition spec もリモートの ID で書かれている。
    const manifest = await readCurrentManifest(loaded.metadata);
    // 2 回目の snapshot の manifest list は、初回と増分の 2 つの manifest を参照する。
    assert.equal(manifest.manifestCount, 2);
    assert.equal(manifest.partitionSpecId, loaded.metadata.defaultSpecId);
    assert.deepEqual(manifest.partitionSpec, [
      {
        "source-id": 3,
        "field-id": 1000,
        name: "_ake_partition_1000",
        transform: "hour",
      },
    ]);
  }

  // 初回も増分も、カタログが返した保存先の下に manifest list を置く
  const location = result.location.replace(/\/+$/u, "");
  assert.equal(loaded.metadata.snapshots.length, 2);
  for (const snapshot of loaded.metadata.snapshots) {
    assert.ok(snapshot.manifestList.startsWith(`${location}/writers/`));
  }

  // 2 回目の manifest は追記した 1 ファイルだけを含むが、summary の総計には
  // 前回から引き継いだ manifest のファイルも含める。配列の順序には依存しない。
  const first = loaded.metadata.snapshots.find(
    (snapshot) => snapshot.snapshotId === BigInt(result.first.remoteSnapshotId),
  );
  const second = loaded.metadata.snapshots.find(
    (snapshot) => snapshot.snapshotId === loaded.metadata.currentSnapshotId,
  );
  assert.ok(first !== undefined && second !== undefined);
  assert.equal(second.parentSnapshotId, first.snapshotId);
  assert.equal(second.summary["added-data-files"], "1");
  assert.equal(second.summary["added-records"], "1");
  assert.equal(second.summary["total-data-files"], "2");
  assert.equal(second.summary["total-records"], "2");
  const previousBytes = first.summary["total-files-size"];
  const addedBytes = second.summary["added-files-size"];
  assert.ok(previousBytes !== undefined && BigInt(previousBytes) > 0n);
  assert.ok(addedBytes !== undefined && BigInt(addedBytes) > 0n);
  assert.equal(previousBytes, first.summary["added-files-size"]);
  assert.equal(
    second.summary["total-files-size"],
    (BigInt(previousBytes) + BigInt(addedBytes)).toString(),
  );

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

  test("新規作成で列の field ID が採番し直されてもリモートの ID で push し DuckDB で読める", async ({
    page,
    remote,
  }) => {
    const suffix = uniqueSuffix();
    // ローカルは合成列を 2、後から追加した label を 3 にする。Polaris は作成時に
    // 列順の 1..3 へ採番し直し、partition field ID も 1000 から割り当てる。
    await checkPush(page, remote, suffix, undefined, true);
  });

  test("値 transform と複合 partition のテーブルを push し manifest と DuckDB で読み戻せる", async ({
    page,
    remote,
  }) => {
    const suffix = uniqueSuffix();
    const namespace = [`push_transform_${suffix}`];
    const storePath = `s3://${STORAGE.bucket}/push-transform-${suffix}`;
    const catalog = remote.client;
    await catalog.createNamespace(namespace, { owner: "ake" });
    // 要求には非連番の列 ID と partition field ID を渡す。Polaris は作成時に列を
    // 列順の 1..3、partition field を 1000 からの連番へ振り直すが、名前は保持する。
    // 1000 と 1001 は Ake が partition field 名を作るときの規則と一致する。
    const created = await catalog.createTable(namespace, {
      name: "events",
      location: `${storePath}/tables/events`,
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
        fields: [
          { sourceId: 30, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" },
          { sourceId: 20, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
        ],
      },
    });
    const seeded = await catalog.loadTable(namespace, "events");
    assert.equal(seeded.metadata.tableUuid, created.metadata.tableUuid);
    const seededSchema = seeded.metadata.schemas.find(
      (schema) => schema.schemaId === seeded.metadata.currentSchemaId,
    );
    assert.ok(seededSchema !== undefined);
    assert.deepEqual(
      seededSchema.fields.map((field) => ({ id: field.id, name: field.name })),
      [
        { id: 1, name: "id" },
        { id: 2, name: "label" },
        { id: 3, name: "_ake_partition_start" },
      ],
    );
    assert.equal(seeded.metadata.defaultSpecId, 0);
    const [seededPartitionSpec] = seeded.metadata.partitionSpecs;
    assert.ok(seededPartitionSpec !== undefined);
    assert.deepEqual(
      seededPartitionSpec.fields.map(({ sourceId, fieldId, name, transform }) => ({
        sourceId,
        fieldId,
        name,
        transform,
      })),
      [
        { sourceId: 3, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" },
        { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
      ],
    );

    await openRemotePage(page);
    const config = {
      ...pushConfig(remote, namespace, `push-transform-${suffix}`),
      storePath,
    };
    const result = await page.evaluate(
      (options) => window.remoteAkeTest.pushPartitionedTable(options),
      config,
    );
    // 事前に作ったテーブルへの push なので、新規作成にはならない。
    assert.equal(result.step.created, false);
    assert.equal(result.tableUuid, seeded.metadata.tableUuid);
    assert.equal(result.location, seeded.metadata.location);
    // ローカルでも時間 transform と identity transform の 2 フィールドの spec になる。
    assert.deepEqual(result.localFieldIds, [1, 2, 3]);
    assert.deepEqual(result.localPartitionSpec, {
      specId: 0,
      fields: [
        { sourceId: 3, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" },
        { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
      ],
    });

    const loaded = await catalog.loadTable(namespace, "events");
    assert.equal(loaded.metadata.tableUuid, result.tableUuid);
    assert.equal(loaded.metadata.location, result.location);
    assert.equal(loaded.metadata.location, `${storePath}/tables/events`);
    assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.step.remoteSnapshotId));
    assert.equal(loaded.metadata.snapshots.length, 1);
    assert.equal(loaded.metadata.nextRowId, 2n);
    const current = loaded.metadata.schemas.find(
      (schema) => schema.schemaId === loaded.metadata.currentSchemaId,
    );
    assert.ok(current !== undefined);
    assert.deepEqual(
      current.fields.map((field) => ({ id: field.id, name: field.name })),
      [
        { id: 1, name: "id" },
        { id: 2, name: "label" },
        { id: 3, name: "_ake_partition_start" },
      ],
    );
    const [partitionSpec] = loaded.metadata.partitionSpecs;
    assert.ok(partitionSpec !== undefined);
    assert.equal(loaded.metadata.defaultSpecId, 0);
    // 値 transform の identity はリモートの列 ID 2 をソースにし、partition field ID は 1001 である。
    assert.deepEqual(
      partitionSpec.fields.map(({ sourceId, fieldId, name, transform }) => ({
        sourceId,
        fieldId,
        name,
        transform,
      })),
      [
        { sourceId: 3, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" },
        { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
      ],
    );

    // manifest list が参照する manifest のヘッダーも、リモートの partition field ID を使う。
    const manifest = await readCurrentManifest(loaded.metadata);
    assert.equal(manifest.manifestCount, 1);
    assert.equal(manifest.partitionSpecId, loaded.metadata.defaultSpecId);
    assert.deepEqual(manifest.partitionSpec, [
      { "source-id": 3, "field-id": 1000, name: "_ake_partition_1000", transform: "hour" },
      { "source-id": 2, "field-id": 1001, name: "_ake_partition_1001", transform: "identity" },
    ]);
    assert.ok(manifest.avroSchema.includes('"field-id":1000'));
    assert.ok(manifest.avroSchema.includes('"field-id":1001'));

    // identity transform の文字列パーティションを DuckDB が読めることを確かめる。
    assert.ok(loaded.metadataLocation !== null);
    assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
      { id: 1, label: "one", _row_id: 0, has_start: true },
      { id: 2, label: "two", _row_id: 1, has_start: true },
    ]);
  });

  test("push 済みのテーブルを削除すると同じ snapshot の push でも再作成しない", async ({
    page,
    remote,
  }) => {
    await openRemotePage(page);
    const suffix = uniqueSuffix();
    const namespace = [`push_missing_${suffix}`];
    const config = pushConfig(remote, namespace, `push-missing-${suffix}`);
    const first = await page.evaluate(
      (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
      config,
    );
    assert.equal(first.created, true);

    const dropped = await dropPolarisTestTable(remote.client, remote.config, namespace);
    assert.equal(dropped.status, 204);

    // ページを開き直した後も過去の送信先として扱い、初回作成の経路へ戻らない。
    await openRemotePage(page);
    await assert.rejects(
      page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config),
      /previously bound remote table is missing/u,
    );
    const missing = await restErrorOf(remote.client.loadTable(namespace, "events"));
    assert.equal(missing.status, 404);

    // 状態を初期化すると初回として扱い、同じ名前でテーブルを作り直してデータを送れる。
    await page.evaluate((options) => window.remoteAkeTest.initializePushState(options), config);
    const recreated = await page.evaluate(
      (options) => window.remoteAkeTest.pushUnchangedTable(options),
      config,
    );
    const loaded = await remote.client.loadTable(namespace, "events");
    assert.equal(loaded.metadata.currentSnapshotId, BigInt(recreated));
    assert.equal(loaded.metadata.snapshots.length, 1);
    assert.ok(loaded.metadataLocation !== null);
    assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
      { id: 1, label: "one", _row_id: 0, has_start: true },
    ]);
  });
}

test("保存済みの状態が検証できないときは初期化を要求し、初期化後に送り直せる", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_legacy_${suffix}`];
  const config = pushConfig(remote, namespace, `push-legacy-${suffix}`);
  const first = await page.evaluate(
    (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
    config,
  );
  assert.equal(first.created, true);

  await page.evaluate((options) => window.remoteAkeTest.writeLegacyPushState(options), config);
  // 保存形式を移行せず、初期化が必要なエラーとして拒否する。
  await assert.rejects(
    page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config),
    /initialize the push state with store\.initializePushState\(options\) before pushing/u,
  );

  await page.evaluate((options) => window.remoteAkeTest.initializePushState(options), config);
  // 初期化後は初回として扱い、既存のリモートテーブルへ全ファイルを送り直す。
  const second = await page.evaluate(
    (options) => window.remoteAkeTest.pushUnchangedTable(options),
    config,
  );
  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(second));
  assert.equal(loaded.metadata.snapshots.length, 2);
});

test("接続先の末尾スラッシュ付きの旧キーが残っている場合は初期化を要求し、初期化で消す", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_old_key_${suffix}`];
  const config = pushConfig(remote, namespace, `push-old-key-${suffix}`);
  const first = await page.evaluate(
    (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
    config,
  );
  assert.equal(first.created, true);
  await page.evaluate((options) => window.remoteAkeTest.movePushStateToLegacyKey(options), config);
  // 正規化前の接続先で保存された状態を見つけ、初回として再送せず初期化を求める。
  await assert.rejects(
    page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config),
    /old destination key/u,
  );
  const before = await page.evaluate(
    (directory) => window.remoteAkeTest.listPushStateKeys(directory),
    config.directory,
  );
  assert.equal(before.length, 1);
  // 初期化すると、現在のキーだけでなく旧キーの状態も消す。
  await page.evaluate((options) => window.remoteAkeTest.initializePushState(options), config);
  const after = await page.evaluate(
    (directory) => window.remoteAkeTest.listPushStateKeys(directory),
    config.directory,
  );
  assert.equal(after.length, 0);
});

test("リモートの既存テーブルとスキーマが異なる場合は SchemaMismatchError で拒否する", async ({
  page,
  remote,
}) => {
  const suffix = uniqueSuffix();
  const namespace = [`push_schema_mismatch_${suffix}`];
  const storePath =
    remote.config.type === "polaris"
      ? `s3://${STORAGE.bucket}/push-schema-mismatch-${suffix}`
      : undefined;
  const catalog = remote.client;
  await catalog.createNamespace(namespace, { owner: "ake" });
  await catalog.createTable(namespace, {
    name: "events",
    ...(storePath === undefined ? {} : { location: `${storePath}/tables/events` }),
    schema: {
      type: "struct",
      fields: [
        { id: 10, name: "id", required: true, type: "int" },
        { id: 20, name: "other", required: true, type: "string" },
        { id: 30, name: "_ake_partition_start", required: false, type: "timestamptz" },
      ],
    },
    partitionSpec: {
      specId: 0,
      fields: [{ sourceId: 30, fieldId: 1000, name: "_ake_partition_1000", transform: "hour" }],
    },
  });
  await openRemotePage(page);
  const config = {
    ...pushConfig(remote, namespace, `push-schema-mismatch-${suffix}`),
    ...(storePath === undefined ? {} : { storePath }),
  };
  // ローカルは label、リモートは other という別の列を持つ。
  await assert.rejects(
    page.evaluate(
      (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
      config,
    ),
    /schema does not match the existing table/u,
  );
});

test("リモートのテーブル形状が push の前提と合わない場合は SchemaMismatchError で拒否する", async ({
  page,
  remote,
}) => {
  const suffix = uniqueSuffix();
  const namespace = [`push_shape_mismatch_${suffix}`];
  const catalog = remote.client;
  await catalog.createNamespace(namespace, { owner: "ake" });
  // Ake の合成列を持たない、別のクライアントが作った形のテーブル
  await catalog.createTable(namespace, {
    name: "events",
    schema: {
      type: "struct",
      fields: [
        { id: 10, name: "id", required: true, type: "int" },
        { id: 20, name: "label", required: true, type: "string" },
      ],
    },
    partitionSpec: {
      specId: 0,
      fields: [{ sourceId: 20, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" }],
    },
  });
  await openRemotePage(page);
  const config = pushConfig(remote, namespace, `push-shape-mismatch-${suffix}`);
  await assert.rejects(
    page.evaluate(
      (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
      config,
    ),
    /schema does not match the existing table/u,
  );
});

test("既存のテーブルと field ID が異なる列を Store.push で送り DuckDB で読める", async ({
  page,
  remote,
}) => {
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
  });
  await openRemotePage(page);
  const config = {
    ...pushConfig(remote, namespace, `push-existing-${suffix}`),
    // ローカルでは合成列を割り当てた後で label を追加する。リモートが列順に
    // 採番し直す Polaris でも、label と合成列の ID がローカルとは異なる。
    addLabelColumn: true,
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
  const { metadata } = loaded;
  const current = metadata.schemas.find((schema) => schema.schemaId === metadata.currentSchemaId);
  assert.ok(current !== undefined);
  assert.deepEqual(result.localFieldIds, [1, 3, 2]);
  const [, label, partitionStart] = current.fields;
  assert.ok(label?.name === "label");
  assert.ok(partitionStart?.name === "_ake_partition_start");
  assert.notEqual(label.id, result.localFieldIds[1]);
  assert.notEqual(partitionStart.id, result.localFieldIds[2]);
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

  await replaceLabelColumn(catalog, namespace, metadata);
  await assert.rejects(pushUnchanged(), /field id.*label/u);
  const after = await catalog.loadTable(namespace, "events");
  assert.equal(after.metadata.currentSnapshotId, metadata.currentSnapshotId);
});

test("JSON テーブルを 2 回 push し variant のスキーマと DuckDB の status を読める", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_json_${suffix}`];
  const config = {
    ...pushConfig(remote, namespace, `push-json-${suffix}`),
    localTable: "json_logs",
    remoteTable: "json_logs",
  };
  const result = await page.evaluate(
    (options) => window.remoteAkeTest.pushJsonTable(options),
    config,
  );
  // 1 回目でテーブルを作り 2 行を送り、2 回目は既存テーブルへ 1 行を追記する。
  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.notEqual(result.first.localSnapshotId, result.second.localSnapshotId);
  assert.notEqual(result.first.remoteSnapshotId, result.second.remoteSnapshotId);
  // 型付きの status、VARIANT の payload、合成列の field ID は変換で変わらない。
  assert.deepEqual(result.localFieldIds, [1, 2, 3]);
  assert.match(result.tableUuid, /^[0-9a-f-]{36}$/iu);

  const loaded = await remote.client.loadTable(namespace, "json_logs");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.equal(loaded.metadata.formatVersion, 3);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.equal(loaded.metadata.snapshots.length, 2);
  assert.equal(loaded.metadata.nextRowId, 3n);
  assert.equal(loaded.metadata.location, result.location);
  const current = loaded.metadata.schemas.find(
    (schema) => schema.schemaId === loaded.metadata.currentSchemaId,
  );
  assert.ok(current !== undefined);
  assert.deepEqual(
    current.fields.map((field) => ({
      id: field.id,
      name: field.name,
      type: field.type,
      required: field.required,
    })),
    [
      { id: 1, name: "status", type: "long", required: false },
      { id: 2, name: "payload", type: "variant", required: true },
      { id: 3, name: "_ake_partition_start", type: "timestamptz", required: false },
    ],
  );

  // 初回も増分も、カタログが返した保存先の下に manifest list を置く。
  const location = result.location.replace(/\/+$/u, "");
  for (const snapshot of loaded.metadata.snapshots) {
    assert.ok(snapshot.manifestList.startsWith(`${location}/writers/`));
  }

  // DuckDB が VARIANT の payload を含む表を読めるかは環境に依存するため、
  // 型付きの status と行 ID だけを選び、VARIANT 列そのものは読まない。
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbJsonStatuses(loaded.metadataLocation), [
    { status: 200, _row_id: 0 },
    { status: 404, _row_id: 1 },
    { status: 500, _row_id: 2 },
  ]);
});

/** 外部の書き手が label を削除し、新しい ID で同名列を追加する */
async function replaceLabelColumn(
  catalog: IcebergRestCatalogClient,
  namespace: readonly string[],
  metadata: TableMetadata,
): Promise<void> {
  const current = metadata.schemas.find((schema) => schema.schemaId === metadata.currentSchemaId);
  assert.ok(current !== undefined);
  const [, label] = current.fields;
  assert.ok(label?.name === "label");
  // 必須列なので、追加前の行に対するデフォルト値も指定する。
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
}

test("初回の manifest の PUT が中断しても再開時に同名列の ID 変更を検出する", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_upload_${suffix}`];
  const config = pushConfig(remote, namespace, `push-upload-${suffix}`);
  let puts = 0;
  let commits = 0;
  page.on("request", (request) => {
    if (request.method() === "PUT") {
      puts += 1;
    }
    if (request.method() === "POST" && new URL(request.url()).pathname.endsWith("/tables/events")) {
      commits += 1;
    }
  });
  // データファイルは送信するが、manifest の送信を止めて保留中の commit がない状態にする。
  let interrupted = false;
  await page.route("**/*-m0-*.avro", async (route) => {
    if (!interrupted && route.request().method() === "PUT") {
      interrupted = true;
      await route.abort("failed");
      return;
    }
    await route.continue();
  });
  await assert.rejects(
    page.evaluate(
      (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
      config,
    ),
  );
  assert.ok(interrupted);
  assert.equal(commits, 0);
  const { metadata } = await remote.client.loadTable(namespace, "events");
  assert.equal(metadata.snapshots.length, 0);

  // commit が未送信でも、アップロード前に保存した対応で再送信を止めなければならない。
  await openRemotePage(page);
  await replaceLabelColumn(remote.client, namespace, metadata);
  const previousPuts = puts;
  await assert.rejects(
    page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config),
    /field id.*label/u,
  );
  assert.equal(puts, previousPuts);
  assert.equal(commits, 0);
});

test("同じストアの同じ snapshot を並行して初回 push しても 1 回だけ追記する", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_parallel_${suffix}`];
  let updateCount = 0;
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() === "POST") {
      updateCount += 1;
      // 最初の commit を送る前に、もう片方が同じ状態のロックを待つことを確認する。
      // 2 回目が初回の完了後に始まった場合は、並行実行の検証にならない。
      if (updateCount === 1) {
        await page.waitForFunction(async () => {
          const { held = [], pending = [] } = await navigator.locks.query();
          return held.some(
            (lock) =>
              lock.name?.startsWith("ake:remote-push:") === true &&
              pending.some((waiter) => waiter.name === lock.name),
          );
        });
      }
    }
    await route.continue();
  });
  const [first, second] = await page.evaluate(
    (config) => window.remoteAkeTest.pushConcurrently(config),
    pushConfig(remote, namespace, `push-parallel-${suffix}`),
  );
  assert.equal(first, second);
  assert.equal(updateCount, 1);
  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(first));
  assert.equal(loaded.metadata.snapshots.length, 1);
  assert.equal(loaded.metadata.nextRowId, 1n);
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
  ]);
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

test("確定した 4xx 拒否の後は新しい Idempotency-Key と本文で push し直す", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_rejected_${suffix}`];
  const { origin } = new URL(page.url());
  const requests: { readonly idempotencyKey: string | undefined; readonly body: string }[] = [];
  let rejected = false;

  // 最初の updateTable だけをカタログに届く前に 400 で拒否し、2 回目は実サービスへ通す。
  // 成功応答は偽装せず、拒否応答の CORS ヘッダーだけテストページのオリジンに合わせる。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    requests.push({
      idempotencyKey: route.request().headers()["idempotency-key"],
      body: route.request().postData() ?? "",
    });
    if (!rejected) {
      rejected = true;
      await route.fulfill({
        status: 400,
        headers: {
          "content-type": "application/json",
          "access-control-allow-origin": origin,
        },
        body: JSON.stringify({
          error: {
            message: "injected rejection",
            type: "BadRequestException",
            code: "400",
          },
        }),
      });
      return;
    }
    await route.continue();
  });

  const result = await page.evaluate(
    (config) => window.remoteAkeTest.pushAfterRejectedCommit(config),
    pushConfig(remote, namespace, `push-rejected-${suffix}`),
  );

  assert.ok(rejected);
  assert.equal(requests.length, 2);
  const [firstRequest, secondRequest] = requests;
  assert.ok(firstRequest !== undefined);
  assert.ok(secondRequest !== undefined);
  assert.match(
    firstRequest.idempotencyKey ?? "",
    /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu,
  );
  assert.match(
    secondRequest.idempotencyKey ?? "",
    /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu,
  );
  // 確定した拒否では pending を捨てるため、次の push は同じキーと本文を再送しない。
  assert.notEqual(secondRequest.idempotencyKey, firstRequest.idempotencyKey);
  assert.notEqual(secondRequest.body, firstRequest.body);
  assert.match(result.firstError, /status=400/u);
  assert.match(result.firstError, /BadRequestException/u);
  assert.match(result.firstError, /injected rejection/u);
  // テーブルは最初の push で作られているので、2 回目の push は既存テーブルへの追記になる。
  assert.equal(result.second.created, false);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.equal(loaded.metadata.location, result.location);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.equal(loaded.metadata.snapshots.length, 1);
  assert.equal(loaded.metadata.nextRowId, 1n);
  // 拒否された行が重複せず 1 行だけ公開され、DuckDB から読み戻せる。
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
  ]);
});

/** 最初の commit の送信前または受理後に通信を切り、そのページからの更新要求を数える */
async function interruptFirstCommit(
  page: Page,
  lost: "request" | "response",
): Promise<() => number> {
  let updateCount = 0;
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    updateCount += 1;
    if (updateCount === 1) {
      if (lost === "response") {
        const response = await route.fetch();
        assert.ok(response.ok());
      }
      await route.abort("failed");
      return;
    }
    await route.continue();
  });
  return () => updateCount;
}

test("増分 push の再試行も同じ Idempotency-Key と本文で再送する", async ({ page, remote }) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_retry_incremental_${suffix}`];
  const requests: { readonly idempotencyKey: string | undefined; readonly body: string }[] = [];

  // 初回 push は通し、2 回目の updateTable だけをブラウザに失敗させる。pending に
  // 保存した内容が、初回の状態を保ったまま再送される経路を確認する。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    requests.push({
      idempotencyKey: route.request().headers()["idempotency-key"],
      body: route.request().postData() ?? "",
    });
    if (requests.length === 2) {
      await route.abort("failed");
      return;
    }
    await route.continue();
  });

  const result = await page.evaluate(
    (config) => window.remoteAkeTest.retryIncrementalPush(config),
    pushConfig(remote, namespace, `push-retry-incremental-${suffix}`),
  );

  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.equal(requests.length, 3);
  const retriedRequest = requests.at(1);
  const resentRequest = requests.at(2);
  assert.ok(retriedRequest !== undefined);
  assert.ok(resentRequest !== undefined);
  assert.equal(resentRequest.idempotencyKey, retriedRequest.idempotencyKey);
  assert.equal(resentRequest.body, retriedRequest.body);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.tableUuid, result.tableUuid);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.equal(loaded.metadata.snapshots.length, 2);
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
    { id: 2, label: "two", _row_id: 1, has_start: true },
  ]);
});

test("増分 push の確定 4xx 拒否後は新しいキーと本文で送り直し、初回の行を重複させない", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_rejected_incremental_${suffix}`];
  const { origin } = new URL(page.url());
  const requests: { readonly idempotencyKey: string | undefined; readonly body: string }[] = [];

  // 初回 push は通し、2 回目の updateTable だけをカタログへ届く前に 400 で拒否する。
  await page.route("**/tables/events", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    requests.push({
      idempotencyKey: route.request().headers()["idempotency-key"],
      body: route.request().postData() ?? "",
    });
    if (requests.length === 2) {
      await route.fulfill({
        status: 400,
        headers: {
          "content-type": "application/json",
          "access-control-allow-origin": origin,
        },
        body: JSON.stringify({
          error: {
            message: "injected incremental rejection",
            type: "BadRequestException",
            code: "400",
          },
        }),
      });
      return;
    }
    await route.continue();
  });

  const result = await page.evaluate(
    (config) => window.remoteAkeTest.pushAfterRejectedIncremental(config),
    pushConfig(remote, namespace, `push-rejected-incremental-${suffix}`),
  );

  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.equal(requests.length, 3);
  const rejectedRequest = requests.at(1);
  const resentRequest = requests.at(2);
  assert.ok(rejectedRequest !== undefined);
  assert.ok(resentRequest !== undefined);
  assert.notEqual(resentRequest.idempotencyKey, rejectedRequest.idempotencyKey);
  assert.notEqual(resentRequest.body, rejectedRequest.body);
  assert.match(result.error, /status=400/u);
  assert.match(result.error, /injected incremental rejection/u);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
  assert.equal(loaded.metadata.snapshots.length, 2);
  assert.equal(loaded.metadata.nextRowId, 2n);
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
    { id: 2, label: "two", _row_id: 1, has_start: true },
  ]);
});

if (CATALOG_TYPE === "polaris") {
  test("前回 push のスナップショットが main から外れたら初期化を要求する", async ({
    page,
    remote,
  }) => {
    await openRemotePage(page);
    const suffix = uniqueSuffix();
    const namespace = [`push_rollback_${suffix}`];
    const config = pushConfig(remote, namespace, `push-rollback-${suffix}`);
    const result = await page.evaluate(
      (options) => window.remoteAkeTest.pushLocalTable(options),
      config,
    );
    const loaded = await remote.client.loadTable(namespace, "events");
    // 外部の書き手が main を初回 push のスナップショットへ巻き戻す。前回送った
    // スナップショットは履歴に残るが main の祖先ではなくなる。
    const updated = await remote.client.updateTable(namespace, "events", {
      requirements: [
        { type: "assert-table-uuid", uuid: loaded.metadata.tableUuid },
        {
          type: "assert-ref-snapshot-id",
          ref: "main",
          snapshotId: loaded.metadata.currentSnapshotId,
        },
      ],
      updates: [
        {
          action: "set-snapshot-ref",
          refName: "main",
          snapshotId: BigInt(result.first.remoteSnapshotId),
          type: "branch",
        },
      ],
    });
    assert.equal(updated.metadata.currentSnapshotId, BigInt(result.first.remoteSnapshotId));
    await assert.rejects(
      page.evaluate((options) => window.remoteAkeTest.pushUnchangedTable(options), config),
      /initialize the push state with store\.initializePushState\(options\) before pushing/u,
    );
    const after = await remote.client.loadTable(namespace, "events");
    assert.equal(after.metadata.currentSnapshotId, BigInt(result.first.remoteSnapshotId));
  });
}

test("コンパクションで置き換えたローカルファイルは差分として送らず初期化を要求する", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_compacted_${suffix}`];
  const result = await page.evaluate(
    (config) => window.remoteAkeTest.pushThenCompact(config),
    pushConfig(remote, namespace, `push-compacted-${suffix}`),
  );
  assert.equal(result.first.created, true);
  assert.match(result.error, /local table files were replaced/u);
  assert.match(
    result.error,
    /initialize the push state with store\.initializePushState\(options\)/u,
  );
});

test("push 状態は宛先ごとに初期化でき、Store.destroy でディレクトリの状態も消える", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const directory = `push-state-scope-${suffix}`;
  const otherDirectory = `push-state-other-${suffix}`;
  const namespaceA = [`push_state_a_${suffix}`];
  const namespaceB = [`push_state_b_${suffix}`];
  const otherNamespace = [`push_state_other_${suffix}`];
  const configA = pushConfig(remote, namespaceA, directory);
  const configB = pushConfig(remote, namespaceB, directory);
  const otherConfig = pushConfig(remote, otherNamespace, otherDirectory);
  await page.evaluate(
    (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
    configA,
  );
  await page.evaluate(
    (options) => window.remoteAkeTest.pushRow(options, { id: 2, label: "two" }),
    configB,
  );
  await page.evaluate(
    (options) => window.remoteAkeTest.pushRow(options, { id: 3, label: "three" }),
    otherConfig,
  );
  const before = await page.evaluate(
    (name) => window.remoteAkeTest.listPushStateKeys(name),
    directory,
  );
  assert.equal(before.length, 2);
  const otherBefore = await page.evaluate(
    (name) => window.remoteAkeTest.listPushStateKeys(name),
    otherDirectory,
  );
  assert.equal(otherBefore.length, 1);

  await page.evaluate((options) => window.remoteAkeTest.initializePushState(options), configA);
  const afterInitialize = await page.evaluate(
    (name) => window.remoteAkeTest.listPushStateKeys(name),
    directory,
  );
  assert.equal(afterInitialize.length, 1);
  const remaining: unknown = JSON.parse(afterInitialize[0] ?? "[]");
  assert.ok(Array.isArray(remaining));
  assert.deepEqual(Reflect.get(remaining, 3), namespaceB);
  // 状態として読めないキーは削除の対象にせず、別ディレクトリの状態も残す。
  await page.evaluate(() => window.remoteAkeTest.writeInvalidPushState("broken-key"));

  await page.evaluate((name) => window.remoteAkeTest.destroyStore(name), directory);
  const afterDestroy = await page.evaluate(
    (name) => window.remoteAkeTest.listPushStateKeys(name),
    directory,
  );
  assert.deepEqual(afterDestroy, []);
  const otherKeys = await page.evaluate(
    (name) => window.remoteAkeTest.listPushStateKeys(name),
    otherDirectory,
  );
  assert.equal(otherKeys.length, 1);
  const otherKey: unknown = JSON.parse(otherKeys[0] ?? "[]");
  assert.ok(Array.isArray(otherKey));
  assert.deepEqual(Reflect.get(otherKey, 3), otherNamespace);
  const afterFirstDestroy = await page.evaluate(() => window.remoteAkeTest.listAllPushStateKeys());
  assert.ok(afterFirstDestroy.includes("broken-key"));
  assert.ok(afterFirstDestroy.some((key) => key.includes(JSON.stringify(otherNamespace))));
  await page.evaluate((name) => window.remoteAkeTest.destroyStore(name), otherDirectory);
  assert.deepEqual(await page.evaluate(() => window.remoteAkeTest.listAllPushStateKeys()), [
    "broken-key",
  ]);
});

test("initializePushState は閉じたストアと不正な対象指定を拒否する", async ({ page, remote }) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const config = pushConfig(remote, [`push_invalid_${suffix}`], `push-invalid-${suffix}`);
  const closed = await page.evaluate(
    (options) => window.remoteAkeTest.initializePushStateClosed(options),
    config,
  );
  assert.equal(closed, "store is closed");
  const invalid = await page.evaluate(
    (options) => window.remoteAkeTest.initializePushStateInvalid(options),
    config,
  );
  assert.match(invalid["emptyNamespace"] ?? "", /namespace/u);
  assert.match(invalid["mismatchedTable"] ?? "", /remoteTable/u);
  assert.match(invalid["slashStorePath"] ?? "", /storePath/u);
  assert.match(invalid["emptyCatalogUri"] ?? "", /catalog\.uri/u);
  assert.match(invalid["emptyStorageEndpoint"] ?? "", /storage\.endpoint/u);
});

test("push 状態のデータベースが無いときに Store.destroy を呼んでもデータベースを作らない", async ({
  page,
}) => {
  await openRemotePage(page);
  const directory = `push-state-absent-${crypto.randomUUID()}`;
  await page.evaluate((name) => window.remoteAkeTest.destroyStore(name), directory);
  const databases = await page.evaluate(() =>
    indexedDB.databases().then((entries) => entries.map((entry) => entry.name)),
  );
  assert.ok(!databases.includes("ake:remote-push"));
});

test("push は commit 後に応答を失っても同じ snapshot を重複して commit しない", async ({
  page,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_lost_${suffix}`];
  const updateCount = await interruptFirstCommit(page, "response");
  const result = await page.evaluate((config) => window.remoteAkeTest.pushLocalTable(config), {
    ...pushConfig(remote, namespace, `push-lost-${suffix}`),
    retryFirstPush: true,
  });

  assert.ok(result.firstError !== undefined);
  assert.equal(result.first.created, true);
  assert.equal(result.second.created, false);
  assert.equal(updateCount(), 2);

  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.snapshots.length, 2);
  assert.equal(loaded.metadata.nextRowId, 2n);
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(result.second.remoteSnapshotId));
});

for (const lost of ["request", "response"] as const) {
  test(`初回 commit の${lost === "request" ? "未達" : "応答喪失"}後に追記した行も次の push で一度だけ送る`, async ({
    page,
    remote,
  }) => {
    await openRemotePage(page);
    const suffix = uniqueSuffix();
    const namespace = [`push_pending_${suffix}`];
    const config = pushConfig(remote, namespace, `push-pending-${suffix}`);
    const updateCount = await interruptFirstCommit(page, lost);
    await assert.rejects(
      page.evaluate(
        (options) => window.remoteAkeTest.pushRow(options, { id: 1, label: "one" }),
        config,
      ),
    );
    assert.equal(updateCount(), 1);
    const before = await remote.client.loadTable(namespace, "events");
    assert.equal(before.metadata.snapshots.length, lost === "request" ? 0 : 1);

    // 保留中の送信と別の snapshot を作る。復旧のための push は 1 回だけ呼び、
    // その中で保留分を解決してから、新しい行だけを差分として送ったことを確かめる。
    await openRemotePage(page);
    const recovered = await page.evaluate(
      (options) => window.remoteAkeTest.pushRow(options, { id: 2, label: "two" }),
      config,
    );
    assert.equal(updateCount(), lost === "request" ? 3 : 2);
    assert.equal(recovered.created, false);
    assert.equal(recovered.localSnapshotId, recovered.currentLocalSnapshotId);
    const loaded = await remote.client.loadTable(namespace, "events");
    assert.equal(loaded.metadata.snapshots.length, 2);
    assert.equal(loaded.metadata.currentSnapshotId, BigInt(recovered.remoteSnapshotId));
    const current = loaded.metadata.snapshots.find(
      (snapshot) => snapshot.snapshotId === loaded.metadata.currentSnapshotId,
    );
    assert.equal(current?.summary["added-records"], "1");
    assert.ok(loaded.metadataLocation !== null);
    assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
      { id: 1, label: "one", _row_id: 0, has_start: true },
      { id: 2, label: "two", _row_id: 1, has_start: true },
    ]);
  });
}

/** 別のページとディレクトリから、同じリモートテーブルに 2 回追記する */
async function pushFromOther(context: BrowserContext, config: BrowserPushConfig) {
  const otherPage = await context.newPage();
  try {
    await openRemotePage(otherPage);
    return await otherPage.evaluate((options) => window.remoteAkeTest.pushLocalTable(options), {
      ...config,
      directory: `${config.directory}-other`,
      firstId: 10,
      secondId: 20,
    });
  } finally {
    await otherPage.close();
  }
}

test("応答を失った push の後に別のストアが追記しても元の commit を再送しない", async ({
  page,
  context,
  remote,
}) => {
  await openRemotePage(page);
  const suffix = uniqueSuffix();
  const namespace = [`push_ancestor_${suffix}`];
  const config = pushConfig(remote, namespace, `push-ancestor-${suffix}`);
  const updateCount = await interruptFirstCommit(page, "response");
  // ブラウザでは失敗してストアを閉じたが、カタログは最初の 1 行を受理している。
  await assert.rejects(
    page.evaluate((options) => window.remoteAkeTest.pushLocalTable(options), config),
  );
  assert.equal(updateCount(), 1);
  const committed = await remote.client.loadTable(namespace, "events");
  const committedId = committed.metadata.currentSnapshotId;
  assert.ok(committedId !== null);

  // 別の書き手が main を 2 世代進める。ページも開き直し、IndexedDB に保存された
  // 保留中の snapshot を現在の snapshot の親よりさらに前までたどって復旧する。
  const other = await pushFromOther(context, config);
  await openRemotePage(page);
  const recovered = await page.evaluate(
    (options) => window.remoteAkeTest.pushUnchangedTable(options),
    config,
  );
  assert.equal(recovered, committedId.toString());
  assert.equal(updateCount(), 1);
  const loaded = await remote.client.loadTable(namespace, "events");
  assert.equal(loaded.metadata.currentSnapshotId, BigInt(other.second.remoteSnapshotId));
  assert.equal(loaded.metadata.snapshots.length, 3);
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 1, label: "one", _row_id: 0, has_start: true },
    { id: 10, label: "one", _row_id: 1, has_start: true },
    { id: 20, label: "two", _row_id: 2, has_start: true },
  ]);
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

  const config = pushConfig(remote, namespace, `push-conflict-${suffix}`);
  const firstPush = page.evaluate(
    (options) => window.remoteAkeTest.pushLocalTable(options),
    config,
  );
  await paused.promise;
  const otherResult = await pushFromOther(context, config);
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
  // 競合後の総計にはこのストアの 2 行だけでなく、別ストアが先に書いた 2 行も含める。
  const current = loaded.metadata.snapshots.find(
    (snapshot) => snapshot.snapshotId === loaded.metadata.currentSnapshotId,
  );
  assert.equal(current?.summary["total-data-files"], "4");
  assert.equal(current?.summary["total-records"], "4");
  assert.ok(loaded.metadataLocation !== null);
  assert.deepEqual(readDuckDbRows(loaded.metadataLocation), [
    { id: 10, label: "one", _row_id: 0, has_start: true },
    { id: 20, label: "two", _row_id: 1, has_start: true },
    { id: 1, label: "one", _row_id: 2, has_start: true },
    { id: 2, label: "two", _row_id: 3, has_start: true },
  ]);
});

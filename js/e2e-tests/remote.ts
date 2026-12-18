// oxlint-disable unicorn/no-null -- Iceberg REST の null を扱うため
//
// ブラウザのリモート結合テストで使うテストページ。
//
// 公開 API の Store.push と、S3 クライアント、Iceberg REST Catalog のリクエストを
// ソースから直接読み込んで window.remoteAkeTest として公開する。ブラウザ経路の
// 検証専用の入口である。

import { Store } from "../src/index.ts";
import type { StorePushOptions, StorePushResult } from "../src/index.ts";
import { bearerAuth, sigV4Auth } from "../src/remote/auth.ts";
import {
  IcebergRestCatalogClient,
  IcebergRestCatalogError,
} from "../src/remote/iceberg_rest_catalog.ts";
import type { TableMetadata, TableRequirement } from "../src/remote/iceberg_rest_types.ts";
import { S3ObjectClient } from "../src/remote/s3.ts";
import type { BrowserPushConfig, RemoteAkeTestApi } from "./remote_api.ts";

/** カタログの現在の状態に合わせた更新の前提条件を返す */
function requirementsOf(metadata: TableMetadata): readonly TableRequirement[] {
  return [
    { type: "assert-table-uuid", uuid: metadata.tableUuid },
    { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
    { type: "assert-current-schema-id", currentSchemaId: metadata.currentSchemaId },
    { type: "assert-default-spec-id", defaultSpecId: metadata.defaultSpecId },
  ];
}

/** CreateTableBucket の応答から ARN を取り出す */
function bucketArnOf(text: string): string {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new Error(`S3 Tables bucket response is not JSON: body=${text}`);
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`S3 Tables bucket response is not an object: body=${text}`);
  }
  const { arn } = value as { readonly arn?: unknown };
  if (typeof arn !== "string") {
    throw new TypeError(`S3 Tables bucket response has no ARN: body=${text}`);
  }
  return arn;
}

/** ストアを開き直した後も同じ接続先に push する */
function pushOptions(config: BrowserPushConfig): StorePushOptions {
  return {
    table: config.localTable,
    namespace: config.namespace,
    remoteTable: config.remoteTable,
    ...(config.storePath === undefined ? {} : { storePath: config.storePath }),
    catalog: {
      uri: config.catalogUri,
      warehouse: config.warehouse,
      auth: bearerAuth(config.token),
    },
    storage: {
      endpoint: config.storageEndpoint,
      region: config.region,
      credentials: {
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
      },
    },
  };
}

const api: RemoteAkeTestApi = {
  async s3PutAndHead(config, uri, text) {
    const store = new S3ObjectClient({
      endpoint: config.endpoint,
      region: config.region,
      credentials: {
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
      },
    });
    const bytes = new TextEncoder().encode(text);
    const blobUri = `${uri}.blob`;
    await store.put(uri, bytes, { contentType: "application/octet-stream" });
    await store.put(blobUri, new Blob([text]), { payloadHash: "unsigned" });
    const bytesInfo = await store.head(uri);
    const blobInfo = await store.head(blobUri);
    return {
      bytesSize: bytesInfo?.size?.toString() ?? "missing",
      blobSize: blobInfo?.size?.toString() ?? "missing",
    };
  },

  async restRoundTrip(config) {
    const catalog = await IcebergRestCatalogClient.connect({
      uri: config.uri,
      warehouse: config.warehouse,
      auth: bearerAuth(config.token),
    });
    const namespaceExisted = await catalog.namespaceExists(config.namespace);
    await catalog.createNamespace(config.namespace, { owner: "ake" });
    const namespaceExistsAfter = await catalog.namespaceExists(config.namespace);
    const created = await catalog.createTable(config.namespace, {
      name: config.table,
      schema: {
        type: "struct",
        fields: [{ id: 1, name: "id", required: true, type: "long" }],
      },
      properties: { owner: "ake" },
    });
    const loaded = await catalog.loadTable(config.namespace, config.table);
    const updated = await catalog.updateTable(config.namespace, config.table, {
      requirements: requirementsOf(loaded.metadata),
      updates: [
        {
          action: "set-properties",
          updates: { "ake.browser.test": "ok" },
        },
      ],
    });
    return {
      namespaceExisted,
      namespaceExistsAfter,
      tableUuid: created.metadata.tableUuid,
      property: updated.metadata.properties["ake.browser.test"] ?? "missing",
    };
  },

  async restUpdateExisting(config) {
    const catalog = await IcebergRestCatalogClient.connect({
      uri: config.uri,
      warehouse: config.warehouse,
      auth: bearerAuth(config.token),
    });
    const loaded = await catalog.loadTable(config.namespace, config.table);
    const updateOptions =
      config.idempotencyKey === undefined ? {} : { idempotencyKey: config.idempotencyKey };
    const updated = await catalog.updateTable(
      config.namespace,
      config.table,
      {
        requirements: requirementsOf(loaded.metadata),
        updates: [
          {
            action: "set-properties",
            updates: { "ake.browser.existing": "ok" },
          },
        ],
      },
      updateOptions,
    );
    return {
      tableUuid: loaded.metadata.tableUuid,
      property: updated.metadata.properties["ake.browser.existing"] ?? "missing",
    };
  },

  async s3TablesCreate(config) {
    const auth = sigV4Auth({
      region: config.region,
      service: "s3tables",
      credentials: {
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
      },
    });
    const managementUrl = `${config.managementEndpoint.replace(/\/+$/u, "")}/buckets`;
    const headers = { "content-type": "application/json" };
    const body = JSON.stringify({ name: config.bucket });
    const signed = await auth.authorize({ method: "PUT", url: managementUrl, headers, body });
    const response = await fetch(managementUrl, {
      method: "PUT",
      headers: { ...headers, ...signed },
      body,
    });
    const text = await response.text();
    if (!response.ok) {
      throw new Error(`S3 Tables bucket creation failed: status=${response.status}, body=${text}`);
    }
    const bucketArn = bucketArnOf(text);
    const catalog = await IcebergRestCatalogClient.connect({
      uri: config.restUri,
      warehouse: bucketArn,
      auth,
    });
    await catalog.createNamespace(config.namespace, { owner: "ake" });
    // kikyo-local の S3 Tables は v2 が上限である。CORS や署名の失敗と区別する。
    try {
      await catalog.createTable(config.namespace, {
        name: config.table,
        schema: {
          type: "struct",
          fields: [{ id: 1, name: "id", required: true, type: "long" }],
        },
      });
    } catch (error) {
      if (error instanceof IcebergRestCatalogError) {
        return { bucketArn, status: error.status, message: error.message };
      }
      throw error;
    }
    throw new Error("S3 Tables unexpectedly accepted the v3 table");
  },

  async pushUnchangedTable(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      // 登録したテーブルだけが push 元のスナップショットに含まれる。
      await store.openTable(config.localTable, { id: "int32", label: "string" });
      const result = await store.push(pushOptions(config));
      return result.remoteSnapshotId.toString();
    } finally {
      await store.close();
    }
  },

  async pushLocalTable(config) {
    const store = await Store.open({ directory: config.directory });
    const pushOnce = () => store.push(pushOptions(config));
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: config.firstId ?? 1, label: "one" });
      await store.commit();
      let firstError: string | undefined;
      let first: StorePushResult;
      try {
        first = await pushOnce();
      } catch (error) {
        if (config.retryFirstPush !== true) {
          throw error;
        }
        firstError = error instanceof Error ? error.message : String(error);
        first = await pushOnce();
      }
      table.append({ id: config.secondId ?? 2, label: "two" });
      await store.commit();
      const second = await pushOnce();
      const third = await pushOnce();
      return {
        first: {
          created: first.created,
          localSnapshotId: first.localSnapshotId.toString(),
          remoteSnapshotId: first.remoteSnapshotId.toString(),
        },
        second: {
          created: second.created,
          localSnapshotId: second.localSnapshotId.toString(),
          remoteSnapshotId: second.remoteSnapshotId.toString(),
        },
        third: {
          created: third.created,
          localSnapshotId: third.localSnapshotId.toString(),
          remoteSnapshotId: third.remoteSnapshotId.toString(),
        },
        tableUuid: second.tableUuid,
        location: second.location,
        ...(firstError === undefined ? {} : { firstError }),
      };
    } finally {
      await store.close();
    }
  },
};

window.remoteAkeTest = api;

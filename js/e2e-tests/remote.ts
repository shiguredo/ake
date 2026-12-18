// oxlint-disable unicorn/no-null -- Iceberg REST の null を扱うため
//
// ブラウザのリモート結合テストで使うテストページ。
//
// 公開 API の Store.push と、S3 クライアント、Iceberg REST Catalog のリクエストを
// ソースから直接読み込んで window.remoteAkeTest として公開する。ブラウザ経路の
// 検証専用の入口である。

import { Store } from "../src/index.ts";
import type { StorePushOptions, StorePushResult } from "../src/index.ts";
import { IcebergRestCatalogClient } from "../src/remote/iceberg_rest_catalog.ts";
import type { TableMetadata, TableRequirement } from "../src/remote/iceberg_rest_types.ts";
import { S3ObjectClient } from "../src/remote/s3.ts";
import { catalogOptions } from "../tests/integration/catalog.ts";
import { createS3TablesBucket } from "../tests/integration/support.ts";
import type { BrowserPushConfig, BrowserS3Config, RemoteAkeTestApi } from "./remote_api.ts";

/** カタログの現在の状態に合わせた更新の前提条件を返す */
function requirementsOf(metadata: TableMetadata): readonly TableRequirement[] {
  return [
    { type: "assert-table-uuid", uuid: metadata.tableUuid },
    { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
    { type: "assert-current-schema-id", currentSchemaId: metadata.currentSchemaId },
    { type: "assert-default-spec-id", defaultSpecId: metadata.defaultSpecId },
  ];
}

/** S3 クライアントと Store.push で同じ接続情報を使う */
function storageOptions(config: BrowserS3Config) {
  const { endpoint, region, accessKeyId, secretAccessKey } = config;
  return { endpoint, region, credentials: { accessKeyId, secretAccessKey } };
}

/** ストアを開き直した後も同じ接続先に push する */
function pushOptions(config: BrowserPushConfig): StorePushOptions {
  return {
    table: config.localTable,
    namespace: config.namespace,
    remoteTable: config.remoteTable,
    ...(config.storePath === undefined ? {} : { storePath: config.storePath }),
    catalog: catalogOptions(config.catalog),
    storage: storageOptions(config.storage),
  };
}

const api: RemoteAkeTestApi = {
  async s3PutAndHead(config, uri, text) {
    const store = new S3ObjectClient(storageOptions(config));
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
    const catalog = await IcebergRestCatalogClient.connect(catalogOptions(config.catalog));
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
    const catalog = await IcebergRestCatalogClient.connect(catalogOptions(config.catalog));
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
    const bucketArn = await createS3TablesBucket(config, config.bucket);
    const catalog = await IcebergRestCatalogClient.connect(
      catalogOptions({
        type: "s3tables",
        uri: config.restUri,
        warehouse: bucketArn,
        region: config.region,
        credentials: { accessKeyId: config.accessKeyId, secretAccessKey: config.secretAccessKey },
      }),
    );
    await catalog.createNamespace(config.namespace, { owner: "ake" });
    await catalog.createTable(config.namespace, {
      name: config.table,
      schema: {
        type: "struct",
        fields: [{ id: 1, name: "id", required: true, type: "long" }],
      },
    });
    const loaded = await catalog.loadTable(config.namespace, config.table);
    return { bucketArn, formatVersion: loaded.metadata.formatVersion };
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

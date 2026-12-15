// oxlint-disable unicorn/no-null -- Iceberg REST の null を扱うため
//
// ブラウザのリモート結合テストで使うテストページ。
//
// S3 クライアントと Iceberg REST Catalog クライアントを、ソースから直接読み込んで
// window.remoteAkeTest として公開する。クライアントはまだ公開 API ではないため、
// ブラウザ経路の検証専用の入口である。

import { bearerAuth } from "../src/remote/auth.ts";
import { IcebergRestCatalogClient } from "../src/remote/iceberg_rest_catalog.ts";
import type { TableMetadata, TableRequirement } from "../src/remote/iceberg_rest_types.ts";
import { S3ObjectClient } from "../src/remote/s3.ts";
import type { RemoteAkeTestApi } from "./remote_api.ts";

/** カタログの現在の状態に合わせた更新の前提条件を返す */
function requirementsOf(metadata: TableMetadata): readonly TableRequirement[] {
  return [
    { type: "assert-table-uuid", uuid: metadata.tableUuid },
    { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
    { type: "assert-current-schema-id", currentSchemaId: metadata.currentSchemaId },
    { type: "assert-default-spec-id", defaultSpecId: metadata.defaultSpecId },
  ];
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
};

window.remoteAkeTest = api;

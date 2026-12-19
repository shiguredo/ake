// oxlint-disable unicorn/no-null -- Iceberg REST の null を扱うため
// oxlint-disable promise/avoid-new -- IndexedDB の要求を待つため
//
// ブラウザのリモート結合テストで使うテストページ。
//
// 公開 API の Store.push と、S3 クライアント、Iceberg REST Catalog のリクエストを
// ソースから直接読み込んで window.remoteAkeTest として公開する。ブラウザ経路の
// 検証専用の入口である。

import { openIcebergStoreInternal } from "../src/iceberg/store.ts";
import { Store } from "../src/index.ts";
import type {
  JsonSchema,
  StorePushOptions,
  StorePushResult,
  StorePushStateOptions,
} from "../src/index.ts";
import { IcebergRestCatalogClient } from "../src/remote/iceberg_rest_catalog.ts";
import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import type { TableMetadata, TableRequirement } from "../src/remote/iceberg_rest_types.ts";
import { S3ObjectClient } from "../src/remote/s3.ts";
import { uuidV7 } from "../src/remote/uuid.ts";
import { catalogOptions } from "../tests/integration/catalog.ts";
import { createS3TablesBucket } from "../tests/integration/support.ts";
import type {
  BrowserPushConfig,
  BrowserPushStepResult,
  BrowserS3Config,
  RemoteAkeTestApi,
} from "./remote_api.ts";

/** JSON テーブルの push で使うスキーマ。型付きの status と VARIANT の payload を持つ */
const JSON_PUSH_SCHEMA = {
  columns: { status: { key: "status", type: "int64?" } },
  payload: "payload",
  shredded: ["status"],
} as const satisfies JsonSchema;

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

/** 状態の初期化では、接続先を識別する値と対象の指定だけを渡す */
function pushStateOptions(config: BrowserPushConfig): StorePushStateOptions {
  return {
    table: config.localTable,
    namespace: config.namespace,
    remoteTable: config.remoteTable,
    ...(config.storePath === undefined ? {} : { storePath: config.storePath }),
    catalog: { uri: config.catalog.uri, warehouse: config.catalog.warehouse },
    storage: { endpoint: config.storage.endpoint, region: config.storage.region },
  };
}

/**
 * 現在の状態キーから、接続先のカタログ URI に末尾スラッシュを付けた旧形式のキーを作る
 *
 * 旧キーの形をテストで作るためだけに使う。キーの形が読めない場合は undefined を返す。
 */
function legacyPushStateKeyOf(key: string): string | undefined {
  const parsed: unknown = JSON.parse(key);
  if (!Array.isArray(parsed)) {
    return undefined;
  }
  const scope: unknown = Reflect.get(parsed, 1);
  if (typeof scope !== "string") {
    return undefined;
  }
  const scopeValue: unknown = JSON.parse(scope);
  if (!Array.isArray(scopeValue)) {
    return undefined;
  }
  const catalogUri: unknown = Reflect.get(scopeValue, 0);
  if (typeof catalogUri !== "string") {
    return undefined;
  }
  const legacyScope: unknown[] = [];
  for (let index = 0; index < scopeValue.length; index += 1) {
    legacyScope.push(Reflect.get(scopeValue, index));
  }
  legacyScope[0] = catalogUri.endsWith("/") ? catalogUri : `${catalogUri}/`;
  return JSON.stringify([
    Reflect.get(parsed, 0),
    JSON.stringify(legacyScope),
    Reflect.get(parsed, 2),
    Reflect.get(parsed, 3),
    Reflect.get(parsed, 4),
  ]);
}

/** 状態の値を、別のキーの id を持つ値に作り替える */
function pushStateValueForLegacyKey(value: unknown, key: string, legacyKey: string): unknown {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`push state is not an object: key=${key}`);
  }
  // states は id を in-line key に持つため、キーを変えた値を作って第 2 引数なしで保存する
  return { ...value, id: legacyKey };
}

/** スナップショット ID を文字列にして Node.js へ返す */
function pushStep(result: StorePushResult): BrowserPushStepResult {
  // 内部状態の files などが結果へ漏れていないことを、すべての push で確かめる。
  const keys = Object.keys(result).toSorted();
  const expected = ["created", "localSnapshotId", "location", "remoteSnapshotId", "tableUuid"];
  if (keys.join(",") !== expected.join(",")) {
    throw new Error(
      `unexpected push result keys: expected=${expected.join(",")}, actual=${keys.join(",")}`,
    );
  }
  return {
    created: result.created,
    localSnapshotId: result.localSnapshotId.toString(),
    remoteSnapshotId: result.remoteSnapshotId.toString(),
  };
}

/** push の返り値と独立に、保存済みのローカルの metadata を読み直す */
function localMetadataOf(store: Store, table: string): Promise<TableMetadata> {
  return store.withSnapshot(({ records }) => {
    const record = records.get(table);
    if (record === undefined) {
      throw new Error(`local catalog record is missing after push: table=${table}`);
    }
    return parseTableMetadataBytes(record.metadataBytes);
  });
}

/** push 後のローカルの metadata と、その現在のスキーマを読み直す */
async function localStateOf(
  store: Store,
  table: string,
): Promise<{
  readonly metadata: TableMetadata;
  readonly current: TableMetadata["schemas"][number];
}> {
  const metadata = await localMetadataOf(store, table);
  const current = metadata.schemas.find((schema) => schema.schemaId === metadata.currentSchemaId);
  if (current === undefined) {
    throw new Error(`local schema is missing after push: schema-id=${metadata.currentSchemaId}`);
  }
  return { metadata, current };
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
      { idempotencyKey: uuidV7() },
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

  async pushRow(config, row) {
    const store = await Store.open({ directory: config.directory });
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append(row);
      await store.commit();
      const pushed = await store.push(pushOptions(config));
      const { currentSnapshotId } = await localMetadataOf(store, config.localTable);
      if (currentSnapshotId === null) {
        throw new Error(`local snapshot is missing after push: table=${config.localTable}`);
      }
      return { ...pushStep(pushed), currentLocalSnapshotId: currentSnapshotId.toString() };
    } finally {
      await store.close();
    }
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

  async initializePushState(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      await store.initializePushState(pushStateOptions(config));
    } finally {
      await store.close();
    }
  },

  async initializePushStateClosed(config) {
    const store = await Store.open({ directory: config.directory });
    await store.close();
    let error = "none";
    try {
      await store.initializePushState(pushStateOptions(config));
    } catch (error_) {
      error = error_ instanceof Error ? error_.message : String(error_);
    }
    return error;
  },

  async initializePushStateInvalid(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      const base = pushStateOptions(config);
      const cases = {
        emptyNamespace: { ...base, namespace: [] },
        mismatchedTable: { ...base, remoteTable: "other" },
        slashStorePath: { ...base, storePath: "///" },
        emptyCatalogUri: { ...base, catalog: { ...base.catalog, uri: "" } },
        emptyStorageEndpoint: { ...base, storage: { ...base.storage, endpoint: "" } },
      };
      const results: Record<string, string> = {};
      for (const [label, options] of Object.entries(cases)) {
        let error = "none";
        try {
          await store.initializePushState(options);
        } catch (error_) {
          error = error_ instanceof Error ? error_.message : String(error_);
        }
        results[label] = error;
      }
      return results;
    } finally {
      await store.close();
    }
  },

  async writeLegacyPushState(config) {
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("ake:remote-push", 1);
      request.addEventListener(
        "success",
        () => {
          resolve(request.result);
        },
        { once: true },
      );
      request.addEventListener(
        "error",
        () => {
          reject(request.error ?? new Error("indexeddb open failed"));
        },
        { once: true },
      );
    });
    try {
      const read = database.transaction("states", "readonly");
      const keys = await new Promise<IDBValidKey[]>((resolve, reject) => {
        const request = read.objectStore("states").getAllKeys();
        request.addEventListener(
          "success",
          () => {
            resolve(request.result);
          },
          { once: true },
        );
        request.addEventListener(
          "error",
          () => {
            reject(request.error ?? new Error("indexeddb read failed"));
          },
          { once: true },
        );
      });
      const prefix = `[${JSON.stringify(config.directory)},`;
      const targets = keys.filter(
        (key): key is string => typeof key === "string" && key.startsWith(prefix),
      );
      if (targets.length === 0) {
        throw new Error(`push state is missing for the directory: directory=${config.directory}`);
      }
      const write = database.transaction("states", "readwrite");
      // 旧形式の状態を模して、読み出しの検証に通らない記録へ置き換える。
      for (const key of targets) {
        write.objectStore("states").put({ id: key, legacy: true });
      }
      await new Promise<void>((resolve, reject) => {
        write.addEventListener(
          "complete",
          () => {
            resolve();
          },
          { once: true },
        );
        write.addEventListener(
          "error",
          () => {
            reject(write.error ?? new Error("indexeddb write failed"));
          },
          { once: true },
        );
        write.addEventListener(
          "abort",
          () => {
            reject(write.error ?? new Error("indexeddb write aborted"));
          },
          { once: true },
        );
      });
    } finally {
      database.close();
    }
  },

  async pushConcurrently(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: 1, label: "one" });
      await store.commit();
      // テーブルと宛先だけでなく、ディレクトリと push 前のローカルの版もそろえる。
      const options = pushOptions(config);
      const [first, second] = await Promise.all([store.push(options), store.push(options)]);
      return [first.remoteSnapshotId.toString(), second.remoteSnapshotId.toString()];
    } finally {
      await store.close();
    }
  },

  async pushLocalTable(config) {
    const store = await Store.open({ directory: config.directory });
    const pushOnce = () => store.push(pushOptions(config));
    try {
      if (config.addLabelColumn === true) {
        // id と合成列にそれぞれ 1 と 2 を割り当てる。後から追加する label の ID は 3 になる。
        await store.openTable(config.localTable, { id: "int32" });
      }
      const table = await store.openTable(
        config.localTable,
        { id: "int32", label: "string" },
        config.addLabelColumn === true ? { defaults: { label: "" } } : {},
      );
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
      // 送信時の変換でローカルの列 ID が変わっていないことを保存済みのスキーマで確かめる。
      const metadata = await localMetadataOf(store, config.localTable);
      const current = metadata.schemas.find(
        (schema) => schema.schemaId === metadata.currentSchemaId,
      );
      if (current === undefined) {
        throw new Error(
          `local schema is missing after push: schema-id=${metadata.currentSchemaId}`,
        );
      }
      return {
        first: pushStep(first),
        second: pushStep(second),
        third: pushStep(third),
        localFieldIds: current.fields.map((field) => field.id),
        tableUuid: second.tableUuid,
        location: second.location,
        ...(firstError === undefined ? {} : { firstError }),
      };
    } finally {
      await store.close();
    }
  },

  async pushPartitionedTable(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      // 時間 transform と文字列の identity transform の複合キーでテーブルを開く。
      const table = await store.openTable(
        config.localTable,
        { id: "int32", label: "string" },
        { partition: [{ transform: "hour" }, { column: "label", transform: "identity" }] },
      );
      // label を変えた 2 行を書き、identity transform の文字列パーティションを 2 つ作る。
      table.append({ id: 1, label: "one" });
      table.append({ id: 2, label: "two" });
      await store.commit();
      const pushed = await store.push(pushOptions(config));
      const { metadata, current } = await localStateOf(store, config.localTable);
      const partitionSpec = metadata.partitionSpecs.find(
        (spec) => spec.specId === metadata.defaultSpecId,
      );
      if (partitionSpec === undefined) {
        throw new Error(
          `local partition spec is missing after push: spec-id=${metadata.defaultSpecId}`,
        );
      }
      return {
        step: pushStep(pushed),
        localFieldIds: current.fields.map((field) => field.id),
        localPartitionSpec: {
          specId: metadata.defaultSpecId,
          fields: partitionSpec.fields.map(({ sourceId, fieldId, name, transform }) => ({
            sourceId,
            fieldId,
            name,
            transform,
          })),
        },
        tableUuid: pushed.tableUuid,
        location: pushed.location,
      };
    } finally {
      await store.close();
    }
  },

  async pushJsonTable(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      // JSON の型付きカラムと VARIANT の payload を持つテーブルを、同じスキーマで 2 回 push する。
      const table = await store.openJsonTable(config.localTable, JSON_PUSH_SCHEMA);
      table.appendJson('{"status":200,"path":"/a"}');
      table.appendJson('{"status":404,"path":"/b"}');
      await store.commit();
      const first = await store.push(pushOptions(config));
      table.appendJson('{"status":500,"path":"/c"}');
      await store.commit();
      const second = await store.push(pushOptions(config));
      const { current } = await localStateOf(store, config.localTable);
      return {
        first: pushStep(first),
        second: pushStep(second),
        localFieldIds: current.fields.map((field) => field.id),
        tableUuid: second.tableUuid,
        location: second.location,
      };
    } finally {
      await store.close();
    }
  },

  async pushAfterRejectedCommit(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: 1, label: "one" });
      await store.commit();
      let firstError: string | undefined;
      try {
        await store.push(pushOptions(config));
      } catch (error) {
        firstError = error instanceof Error ? error.message : String(error);
      }
      if (firstError === undefined) {
        throw new Error(
          "first push must be rejected by the catalog: expected=error response, actual=success",
        );
      }
      // 確定した拒否なら同じキーと本文を再送せず、現在のリモートの状態から作り直す。
      const second = await store.push(pushOptions(config));
      return {
        firstError,
        second: pushStep(second),
        tableUuid: second.tableUuid,
        location: second.location,
      };
    } finally {
      await store.close();
    }
  },

  async pushAfterRejectedIncremental(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: 1, label: "one" });
      await store.commit();
      const first = await store.push(pushOptions(config));
      table.append({ id: 2, label: "two" });
      await store.commit();
      let error: string | undefined;
      try {
        await store.push(pushOptions(config));
      } catch (pushedError) {
        error = pushedError instanceof Error ? pushedError.message : String(pushedError);
      }
      if (error === undefined) {
        throw new Error(
          "incremental push must be rejected by the catalog: expected=error response, actual=success",
        );
      }
      // 確定した拒否なら pending だけを外し、初回の対応表と結果を残して次を送る。
      const second = await store.push(pushOptions(config));
      return {
        first: pushStep(first),
        error,
        second: pushStep(second),
        tableUuid: second.tableUuid,
        location: second.location,
      };
    } finally {
      await store.close();
    }
  },

  async retryIncrementalPush(config) {
    const store = await Store.open({ directory: config.directory });
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: 1, label: "one" });
      await store.commit();
      const first = await store.push(pushOptions(config));
      table.append({ id: 2, label: "two" });
      await store.commit();
      let error: string | undefined;
      try {
        await store.push(pushOptions(config));
      } catch (pushedError) {
        error = pushedError instanceof Error ? pushedError.message : String(pushedError);
      }
      if (error === undefined) {
        throw new Error(
          "incremental push must fail while the response is lost: expected=error, actual=success",
        );
      }
      // pending が残っているため、同じキーと本文で再送する。
      const second = await store.push(pushOptions(config));
      return {
        first: pushStep(first),
        error,
        second: pushStep(second),
        tableUuid: second.tableUuid,
        location: second.location,
      };
    } finally {
      await store.close();
    }
  },

  async pushThenCompact(config) {
    // 2 回の commit が同じ 1 時間のパーティションへ入るよう、起動時の時計を境界にそろえる
    const store = await openIcebergStoreInternal(
      { directory: config.directory },
      { initialWallOffsetMs: -(Date.now() % 3_600_000) },
    );
    try {
      const table = await store.openTable(config.localTable, { id: "int32", label: "string" });
      table.append({ id: 1, label: "one" });
      await store.commit();
      const first = await store.push(pushOptions(config));
      table.append({ id: 2, label: "two" });
      await store.commit();
      await store.compact();
      let error = "none";
      try {
        await store.push(pushOptions(config));
      } catch (pushedError) {
        error = pushedError instanceof Error ? pushedError.message : String(pushedError);
      }
      return {
        first: pushStep(first),
        error,
        tableUuid: first.tableUuid,
        location: first.location,
      };
    } finally {
      await store.close();
    }
  },

  async destroyStore(directory) {
    await Store.destroy(directory);
  },

  async listPushStateKeys(directory) {
    const databases = await indexedDB.databases();
    if (!databases.some((database) => database.name === "ake:remote-push")) {
      return [];
    }
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("ake:remote-push", 1);
      request.addEventListener(
        "success",
        () => {
          resolve(request.result);
        },
        { once: true },
      );
      request.addEventListener(
        "error",
        () => {
          reject(request.error ?? new Error("indexeddb open failed"));
        },
        { once: true },
      );
    });
    try {
      const read = database.transaction("states", "readonly");
      const keys = await new Promise<IDBValidKey[]>((resolve, reject) => {
        const request = read.objectStore("states").getAllKeys();
        request.addEventListener(
          "success",
          () => {
            resolve(request.result);
          },
          { once: true },
        );
        request.addEventListener(
          "error",
          () => {
            reject(request.error ?? new Error("indexeddb read failed"));
          },
          { once: true },
        );
      });
      return keys
        .filter((key): key is string => typeof key === "string")
        .filter((key) => {
          try {
            const parsed: unknown = JSON.parse(key);
            return Array.isArray(parsed) && parsed[0] === directory;
          } catch {
            return false;
          }
        });
    } finally {
      database.close();
    }
  },

  async listAllPushStateKeys() {
    const databases = await indexedDB.databases();
    if (!databases.some((database) => database.name === "ake:remote-push")) {
      return [];
    }
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("ake:remote-push", 1);
      request.addEventListener(
        "success",
        () => {
          resolve(request.result);
        },
        { once: true },
      );
      request.addEventListener(
        "error",
        () => {
          reject(request.error ?? new Error("indexeddb open failed"));
        },
        { once: true },
      );
    });
    try {
      const read = database.transaction("states", "readonly");
      const keys = await new Promise<IDBValidKey[]>((resolve, reject) => {
        const request = read.objectStore("states").getAllKeys();
        request.addEventListener(
          "success",
          () => {
            resolve(request.result);
          },
          { once: true },
        );
        request.addEventListener(
          "error",
          () => {
            reject(request.error ?? new Error("indexeddb read failed"));
          },
          { once: true },
        );
      });
      return keys.filter((key): key is string => typeof key === "string");
    } finally {
      database.close();
    }
  },

  async movePushStateToLegacyKey(config) {
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("ake:remote-push", 1);
      request.addEventListener(
        "success",
        () => {
          resolve(request.result);
        },
        { once: true },
      );
      request.addEventListener(
        "error",
        () => {
          reject(request.error ?? new Error("indexeddb open failed"));
        },
        { once: true },
      );
    });
    try {
      const read = database.transaction("states", "readonly");
      const store = read.objectStore("states");
      const keys = await new Promise<IDBValidKey[]>((resolve, reject) => {
        const request = store.getAllKeys();
        request.addEventListener(
          "success",
          () => {
            resolve(request.result);
          },
          { once: true },
        );
        request.addEventListener(
          "error",
          () => {
            reject(request.error ?? new Error("indexeddb read failed"));
          },
          { once: true },
        );
      });
      const values = await new Promise<unknown[]>((resolve, reject) => {
        const request = store.getAll();
        request.addEventListener(
          "success",
          () => {
            resolve(request.result);
          },
          { once: true },
        );
        request.addEventListener(
          "error",
          () => {
            reject(request.error ?? new Error("indexeddb read failed"));
          },
          { once: true },
        );
      });
      const prefix = `[${JSON.stringify(config.directory)},`;
      const moves: { readonly from: string; readonly to: string; readonly value: unknown }[] = [];
      for (const [index, key] of keys.entries()) {
        if (typeof key === "string" && key.startsWith(prefix)) {
          const legacyKey = legacyPushStateKeyOf(key);
          if (legacyKey !== undefined) {
            moves.push({
              from: key,
              to: legacyKey,
              value: pushStateValueForLegacyKey(values[index], key, legacyKey),
            });
          }
        }
      }
      if (moves.length === 0) {
        throw new Error(`push state is missing for the directory: directory=${config.directory}`);
      }
      const write = database.transaction("states", "readwrite");
      const writeStore = write.objectStore("states");
      for (const move of moves) {
        writeStore.delete(move.from);
        writeStore.put(move.value);
      }
      await new Promise<void>((resolve, reject) => {
        write.addEventListener(
          "complete",
          () => {
            resolve();
          },
          { once: true },
        );
        write.addEventListener(
          "error",
          () => {
            reject(write.error ?? new Error("indexeddb write failed"));
          },
          { once: true },
        );
        write.addEventListener(
          "abort",
          () => {
            reject(write.error ?? new Error("indexeddb write aborted"));
          },
          { once: true },
        );
      });
    } finally {
      database.close();
    }
  },

  async writeInvalidPushState(key) {
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open("ake:remote-push", 1);
      request.addEventListener("upgradeneeded", () => {
        request.result.createObjectStore("states", { keyPath: "id" });
      });
      request.addEventListener(
        "success",
        () => {
          resolve(request.result);
        },
        { once: true },
      );
      request.addEventListener(
        "error",
        () => {
          reject(request.error ?? new Error("indexeddb open failed"));
        },
        { once: true },
      );
    });
    try {
      const write = database.transaction("states", "readwrite");
      // 状態として読めない形の記録を、指定した文字列のキーで保存する。
      write.objectStore("states").put({ id: key, legacy: true });
      await new Promise<void>((resolve, reject) => {
        write.addEventListener(
          "complete",
          () => {
            resolve();
          },
          { once: true },
        );
        write.addEventListener(
          "error",
          () => {
            reject(write.error ?? new Error("indexeddb write failed"));
          },
          { once: true },
        );
      });
    } finally {
      database.close();
    }
  },
};

window.remoteAkeTest = api;

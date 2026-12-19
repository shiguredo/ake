// oxlint-disable unicorn/no-null -- JSON の null を扱うため
//
// Iceberg REST Catalog の型と URL の組み立てを確かめる単体テスト。
//
// 実際のカタログへの HTTP は結合テストで確認する。ここでは、64 bit の値の
// 保持、名前空間と prefix のエンコード、更新と requirement の JSON への変換、
// サーバーのエラー応答の分類を固定する。

import { assert, test } from "vite-plus/test";

import {
  icebergRestCatalogErrorOfResponse,
  icebergRestCatalogBaseUri,
  icebergRestCatalogConfigUrl,
  icebergRestCatalogUrl,
} from "../src/remote/iceberg_rest_catalog.ts";
import {
  createTableRequestToJson,
  parseCatalogConfig,
  parseCommitTableResponse,
  parseLoadTableResult,
  parseTableMetadata,
  IcebergRestProtocolError,
  commitTableRequestToJson,
} from "../src/remote/iceberg_rest_types.ts";
import type { CommitTableRequest } from "../src/remote/iceberg_rest_types.ts";
import { parseJson, stringifyJson } from "../src/remote/json.ts";
import type { JsonObject, JsonValue } from "../src/remote/json.ts";
import { encodeNamespacePath, encodeObjectKey, encodePathSegment } from "../src/remote/uri.ts";

/** JSON の値がオブジェクトかどうか */
function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 読み取った値がオブジェクトであることを確かめて返す */
function objectOf(value: JsonValue | undefined): JsonObject {
  if (!isJsonObject(value)) {
    throw new Error(`JSON オブジェクトが必要です: 実際の型=${typeof value}`);
  }
  return value;
}

/** 読み取った値が配列であることを確かめて返す */
function arrayOf(value: JsonValue | undefined): readonly JsonValue[] {
  if (!isJsonArray(value)) {
    throw new TypeError(`JSON 配列が必要です: 実際の型=${typeof value}`);
  }
  return value;
}

/** JSON の値が配列かどうか */
function isJsonArray(value: JsonValue | undefined): value is readonly JsonValue[] {
  return Array.isArray(value);
}

/** オブジェクトのフィールドを取り出す。存在しなければテストの失敗にする */
function fieldOf(object: JsonObject, name: string): JsonValue {
  const value = object[name];
  if (value === undefined) {
    throw new Error(`必要なフィールドがありません: 名前=${name}`);
  }
  return value;
}

/** 配列の位置にある値を取り出す。存在しなければテストの失敗にする */
function at<Value>(items: readonly Value[], index: number): Value {
  const value = items[index];
  if (value === undefined) {
    throw new Error(`必要な要素がありません: 位置=${index}, 要素数=${items.length}`);
  }
  return value;
}

/** 例外のメッセージを取り出す。例外が出なければテストを失敗させる */
function errorOf(action: () => void): Error {
  try {
    action();
  } catch (error) {
    if (error instanceof Error) {
      return error;
    }
    assert.fail(`Error ではない: actual=${String(error)}`);
  }
  assert.fail("例外が投げられなかった");
}

/** 作成、照合、更新で同じテーブルを指す */
const TABLE_UUID = "01919636-b9de-7751-9349-c44347c7adee";

/** テストで使う metadata。64 bit の値を含む */
const METADATA_TEXT = `{
  "format-version": 3,
  "table-uuid": "${TABLE_UUID}",
  "location": "s3://bucket/tables/events",
  "last-sequence-number": 9007199254740993,
  "next-row-id": 9007199254740995,
  "current-snapshot-id": 9007199254740994,
  "current-schema-id": 1,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {"id": 1, "name": "id", "required": true, "type": "long"},
        {
          "id": 2,
          "name": "payload",
          "required": false,
          "type": "variant",
          "doc": "JSON の値",
          "initial-default": null
        }
      ],
      "identifier-field-ids": [1]
    }
  ],
  "partition-specs": [
    {
      "spec-id": 0,
      "fields": [
        {"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"}
      ]
    }
  ],
  "default-spec-id": 0,
  "properties": {"ake.shredded-columns": "payload"}
}`;

test("64 bit の値を保ったままテーブルの metadata を読む", () => {
  const metadata = parseTableMetadata(parseJson(METADATA_TEXT));
  assert.equal(metadata.formatVersion, 3);
  assert.equal(metadata.tableUuid, TABLE_UUID);
  assert.equal(metadata.location, "s3://bucket/tables/events");
  assert.equal(metadata.lastSequenceNumber, 9_007_199_254_740_993n);
  assert.equal(metadata.nextRowId, 9_007_199_254_740_995n);
  assert.equal(metadata.currentSnapshotId, 9_007_199_254_740_994n);
  assert.equal(metadata.currentSchemaId, 1);
  assert.equal(metadata.defaultSpecId, 0);
  assert.deepEqual(metadata.properties, { "ake.shredded-columns": "payload" });
  const schema = at(metadata.schemas, 0);
  assert.equal(schema.schemaId, 1);
  assert.deepEqual(schema.identifierFieldIds, [1]);
  assert.deepEqual(at(schema.fields, 1), {
    id: 2,
    name: "payload",
    required: false,
    type: "variant",
    doc: "JSON の値",
    initialDefault: null,
  });
  assert.deepEqual(at(metadata.partitionSpecs, 0), {
    specId: 0,
    fields: [{ sourceId: 1, fieldId: 1000, name: "id", transform: "identity" }],
  });
});

test("現在のスナップショットがない -1 を null にする", () => {
  const text = METADATA_TEXT.replace(
    '"current-snapshot-id": 9007199254740994',
    '"current-snapshot-id": -1',
  );
  const metadata = parseTableMetadata(parseJson(text));
  assert.isNull(metadata.currentSnapshotId);
});

test("v3 以外の metadata と不正なテーブル UUID を拒否する", () => {
  const value = objectOf(parseJson(METADATA_TEXT));
  for (const version of [1, 2, 4]) {
    assert.throws(
      () => {
        parseTableMetadata({ ...value, "format-version": version });
      },
      IcebergRestProtocolError,
      `metadata.format-version: expected=3, actual=${version}`,
    );
  }
  assert.throws(
    () => {
      parseTableMetadata({ ...value, "table-uuid": "invalid" });
    },
    IcebergRestProtocolError,
    /metadata.table-uuid: expected=a UUID, actual=invalid string/u,
  );
});

test("負の連番や行 ID と long の上限を超えた値を push に使わない", () => {
  const value = objectOf(parseJson(METADATA_TEXT));
  for (const name of ["last-sequence-number", "next-row-id"]) {
    for (const invalid of [-1n, 9_223_372_036_854_775_808n]) {
      assert.throws(
        () => {
          parseTableMetadata({ ...value, [name]: invalid });
        },
        IcebergRestProtocolError,
        `metadata.${name}: expected=non-negative long, actual=${invalid}`,
      );
    }
  }
  // -1 以外の負数を「親なし」に読み替えると、既存のテーブルへ初送してしまう。
  assert.throws(
    () => {
      parseTableMetadata({ ...value, "current-snapshot-id": -2 });
    },
    IcebergRestProtocolError,
    /metadata.current-snapshot-id/u,
  );
});

test("v3 の必須項目を補完せず、欠けた metadata を拒否する", () => {
  const value = objectOf(parseJson(METADATA_TEXT));
  for (const name of ["location", "last-sequence-number", "next-row-id"]) {
    const incomplete: Record<string, JsonValue> = { ...value };
    delete incomplete[name];
    assert.throws(() => {
      parseTableMetadata(incomplete);
    }, IcebergRestProtocolError);
  }
});

test("カタログの設定とストレージの認証情報を読む", () => {
  const config = parseCatalogConfig(
    parseJson(
      JSON.stringify({
        defaults: { warehouse: "default" },
        overrides: { prefix: "arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fname" },
        endpoints: ["GET /v1/{prefix}/namespaces"],
        "idempotency-key-lifetime": "PT30M",
      }),
    ),
  );
  assert.deepEqual(config.defaults, { warehouse: "default" });
  assert.equal(config.overrides["prefix"], "arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fname");
  assert.deepEqual(config.endpoints, ["GET /v1/{prefix}/namespaces"]);
  assert.equal(config.idempotencyKeyLifetime, "PT30M");

  const result = parseLoadTableResult(
    parseJson(`{
      "metadata-location": "s3://bucket/meta.json",
      "metadata": ${METADATA_TEXT},
      "config": {"client.region": "us-east-1"},
      "storage-credentials": [
        {
          "prefix": "s3://bucket/tables/events",
          "config": {"s3.access-key-id": "key", "s3.secret-access-key": "secret"}
        }
      ]
    }`),
  );
  assert.equal(result.metadataLocation, "s3://bucket/meta.json");
  assert.equal(result.metadata.tableUuid, TABLE_UUID);
  assert.deepEqual(result.config, { "client.region": "us-east-1" });
  assert.equal(result.storageCredentials.length, 1);
  assert.equal(result.storageCredentials[0]?.prefix, "s3://bucket/tables/events");
  assert.equal(result.storageCredentials[0]?.config["s3.access-key-id"], "key");
});

test("設定や認証情報の非文字列値は、値そのものではなく型とパスだけで拒否する", () => {
  const numberValue = 123_456_789;
  const bigintValue = 1_234_567_890_123_456_789n;
  const secretText = "super-secret-token-123456789";
  // 設定の各項目が文字列以外の値を持つ場合に、パスと型だけが診断に出ることを確かめる。
  const catalogCases: readonly {
    readonly input: JsonValue;
    readonly pattern: RegExp;
    readonly forbidden: readonly string[];
  }[] = [
    {
      input: { defaults: { sample: numberValue } },
      pattern: /config\.defaults\.sample: expected=a string, actual=invalid number/u,
      forbidden: ["123456789"],
    },
    {
      input: { defaults: { sample: bigintValue } },
      pattern: /config\.defaults\.sample: expected=a string, actual=invalid bigint/u,
      forbidden: ["1234567890123456789"],
    },
    {
      input: { overrides: { sample: numberValue } },
      pattern: /config\.overrides\.sample: expected=a string, actual=invalid number/u,
      forbidden: ["123456789"],
    },
    {
      input: { overrides: { sample: bigintValue } },
      pattern: /config\.overrides\.sample: expected=a string, actual=invalid bigint/u,
      forbidden: ["1234567890123456789"],
    },
    {
      input: { endpoints: ["GET /v1/namespaces", numberValue] },
      pattern: /config\.endpoints\[1\]: expected=a string, actual=invalid number/u,
      forbidden: ["123456789"],
    },
    {
      input: { "idempotency-key-lifetime": bigintValue },
      pattern: /config\.idempotency-key-lifetime: expected=a string, actual=invalid bigint/u,
      forbidden: ["1234567890123456789"],
    },
    {
      input: { defaults: { sample: { token: secretText } } },
      pattern: /config\.defaults\.sample: expected=a string, actual=object/u,
      forbidden: [secretText],
    },
    {
      input: numberValue,
      pattern: /config: expected=an object, actual=invalid number/u,
      forbidden: ["123456789"],
    },
  ];
  for (const testCase of catalogCases) {
    const error = errorOf(() => {
      parseCatalogConfig(testCase.input);
    });
    assert.instanceOf(error, IcebergRestProtocolError);
    assert.match(error.message, testCase.pattern);
    for (const forbidden of testCase.forbidden) {
      assert.notInclude(error.message, forbidden, "設定の値そのものを例外に含めない");
    }
  }
  // metadata の ID 診断は、従来どおり実際の値を使って原因を特定できるようにする。
  const metadataError = errorOf(() => {
    parseTableMetadata({ ...objectOf(parseJson(METADATA_TEXT)), "format-version": 2 });
  });
  assert.equal(metadataError.message, "metadata.format-version: expected=3, actual=2");

  const loadTableBase = {
    "metadata-location": "s3://bucket/meta.json",
    metadata: parseJson(METADATA_TEXT),
  };
  // テーブル固有の設定とストレージの認証情報も、値の内容は診断に出さない。
  const loadTableCases: readonly {
    readonly input: JsonValue;
    readonly pattern: RegExp;
    readonly forbidden: readonly string[];
  }[] = [
    {
      input: { ...loadTableBase, config: { "client.secret": numberValue } },
      pattern: /loadTable\.config\.client\.secret: expected=a string, actual=invalid number/u,
      forbidden: ["123456789"],
    },
    {
      input: { ...loadTableBase, config: { "client.secret": bigintValue } },
      pattern: /loadTable\.config\.client\.secret: expected=a string, actual=invalid bigint/u,
      forbidden: ["1234567890123456789"],
    },
    {
      input: { ...loadTableBase, config: { "client.region": { token: secretText } } },
      pattern: /loadTable\.config\.client\.region: expected=a string, actual=object/u,
      forbidden: [secretText],
    },
    {
      input: {
        ...loadTableBase,
        "storage-credentials": [{ prefix: numberValue, config: {} }],
      },
      pattern:
        /loadTable\.storage-credentials\[0\]\.prefix: expected=a string, actual=invalid number/u,
      forbidden: ["123456789"],
    },
    {
      input: {
        ...loadTableBase,
        "storage-credentials": [
          { prefix: secretText, config: { "s3.secret-access-key": bigintValue } },
        ],
      },
      pattern:
        /loadTable\.storage-credentials\[0\]\.config\.s3\.secret-access-key: expected=a string, actual=invalid bigint/u,
      forbidden: ["1234567890123456789", secretText],
    },
    {
      input: {
        ...loadTableBase,
        "storage-credentials": [
          { prefix: "s3://bucket", config: { "s3.session-token": { token: secretText } } },
        ],
      },
      pattern:
        /loadTable\.storage-credentials\[0\]\.config\.s3\.session-token: expected=a string, actual=object/u,
      forbidden: [secretText],
    },
    {
      input: { ...loadTableBase, "storage-credentials": { token: secretText } },
      pattern: /loadTable\.storage-credentials: expected=an array, actual=object/u,
      forbidden: [secretText],
    },
    {
      input: { ...loadTableBase, "storage-credentials": [secretText] },
      pattern: /loadTable\.storage-credentials\[0\]: expected=an object, actual=invalid string/u,
      forbidden: [secretText],
    },
    {
      input: numberValue,
      pattern: /loadTable: expected=an object, actual=invalid number/u,
      forbidden: ["123456789"],
    },
  ];
  for (const testCase of loadTableCases) {
    const error = errorOf(() => {
      parseLoadTableResult(testCase.input);
    });
    assert.instanceOf(error, IcebergRestProtocolError);
    assert.match(error.message, testCase.pattern);
    for (const forbidden of testCase.forbidden) {
      assert.notInclude(error.message, forbidden, "認証情報の値そのものを例外に含めない");
    }
  }
});

test("コミットの結果を読む", () => {
  const result = parseCommitTableResponse(
    parseJson(`{
      "metadata-location": "s3://bucket/meta-2.json",
      "metadata": ${METADATA_TEXT}
    }`),
  );
  assert.equal(result.metadataLocation, "s3://bucket/meta-2.json");
  assert.equal(result.metadata.tableUuid, TABLE_UUID);
});

test("v3 以外を指定したテーブル作成要求を送信前に拒否する", () => {
  assert.throws(() => {
    createTableRequestToJson({
      name: "events",
      schema: { type: "struct", fields: [{ id: 1, name: "id", required: true, type: "long" }] },
      properties: { "format-version": "2" },
    });
  }, IcebergRestProtocolError);
});

test("テーブルを作る要求を JSON にする", () => {
  const request = createTableRequestToJson({
    name: "events",
    schema: {
      type: "struct",
      fields: [
        { id: 1, name: "id", required: true, type: "long" },
        { id: 2, name: "payload", required: false, type: "variant" },
      ],
    },
    properties: { owner: "ake" },
  });
  const value = objectOf(parseJson(stringifyJson(request)));
  assert.equal(value["name"], "events");
  // カタログ側の既定値にかかわらず v3 の作成を要求する。
  assert.deepEqual(value["properties"], { owner: "ake", "format-version": "3" });
  const schema = objectOf(fieldOf(value, "schema"));
  assert.isUndefined(schema["schema-id"]);
  assert.isUndefined(value["partition-spec"]);
  assert.isUndefined(value["location"]);
});

test("64 bit の値を含む updateTable の要求を JSON にする", () => {
  const request: CommitTableRequest = {
    requirements: [
      { type: "assert-table-uuid", uuid: TABLE_UUID },
      { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
      { type: "assert-current-schema-id", currentSchemaId: 1 },
      { type: "assert-default-spec-id", defaultSpecId: 0 },
    ],
    updates: [
      {
        action: "add-schema",
        schema: {
          type: "struct",
          fields: [{ id: 1, name: "id", required: true, type: "long" }],
        },
      },
      { action: "set-current-schema", schemaId: -1 },
      { action: "add-spec", spec: { fields: [] } },
      { action: "set-default-spec", specId: -1 },
      {
        action: "add-snapshot",
        snapshot: {
          snapshotId: 9_007_199_254_740_993n,
          sequenceNumber: 9_007_199_254_740_994n,
          timestampMs: 1_700_000_000_000n,
          manifestList: "s3://bucket/manifest-list.avro",
          summary: { operation: "append" },
          firstRowId: 10n,
          addedRows: 2n,
        },
      },
      {
        action: "set-snapshot-ref",
        refName: "main",
        snapshotId: 9_007_199_254_740_993n,
        type: "branch",
      },
      { action: "set-properties", updates: { "ake.push.protocol-version": "1" } },
      { action: "remove-properties", removals: ["ake.old"] },
    ],
  };
  const text = stringifyJson(commitTableRequestToJson(request));
  assert.match(text, /"snapshot-id":9007199254740993/u);
  const value = objectOf(parseJson(text));
  assert.equal(arrayOf(fieldOf(value, "requirements")).length, 4);
  const updates = arrayOf(fieldOf(value, "updates"));
  const snapshotUpdate = objectOf(at(updates, 4));
  const snapshot = objectOf(fieldOf(snapshotUpdate, "snapshot"));
  assert.equal(snapshot["snapshot-id"], 9_007_199_254_740_993n);
  assert.equal(snapshot["first-row-id"], 10n);
  const refUpdate = objectOf(at(updates, 5));
  assert.equal(refUpdate["ref-name"], "main");
  assert.equal(refUpdate["snapshot-id"], 9_007_199_254_740_993n);
});

test("名前空間、table、prefix、warehouse の URL を組み立てる", () => {
  assert.equal(encodePathSegment("a/b!c"), "a%2Fb%21c");
  assert.equal(encodeNamespacePath(["a", "b c"]), "a%1Fb%20c");
  assert.equal(encodeObjectKey("a/b c"), "a/b%20c");
  assert.equal(
    icebergRestCatalogBaseUri("https://catalog.example.com/iceberg/"),
    "https://catalog.example.com/iceberg",
  );
  assert.equal(
    icebergRestCatalogUrl("https://catalog.example.com", "", "namespaces"),
    "https://catalog.example.com/v1/namespaces",
  );
  assert.equal(
    icebergRestCatalogUrl(
      "https://catalog.example.com",
      "arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fname/",
      "namespaces/a%1Fb/tables/events",
    ),
    "https://catalog.example.com/v1/arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fname/namespaces/a%1Fb/tables/events",
  );
  assert.equal(
    icebergRestCatalogConfigUrl(
      "https://catalog.example.com",
      "arn:aws:s3tables:us-east-1:1:bucket/name",
    ),
    "https://catalog.example.com/v1/config?warehouse=arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fname",
  );
  assert.throws(() => {
    icebergRestCatalogBaseUri("ftp://catalog.example.com");
  }, TypeError);
  assert.throws(() => {
    icebergRestCatalogBaseUri("https://catalog.example.com?x=1");
  }, TypeError);
});

test("カタログのエラー応答を状態と種類に分類する", () => {
  const notFound = icebergRestCatalogErrorOfResponse(
    404,
    JSON.stringify({
      error: { message: "table is missing", type: "NoSuchTableException", code: "404" },
    }),
  );
  assert.equal(notFound.kind, "notFound");
  assert.equal(notFound.status, 404);
  assert.equal(notFound.errorType, "NoSuchTableException");
  assert.equal(notFound.errorCode, "404");
  assert.match(notFound.message, /table is missing/u);

  assert.equal(icebergRestCatalogErrorOfResponse(401, "").kind, "unauthorized");
  assert.equal(icebergRestCatalogErrorOfResponse(403, "").kind, "forbidden");
  assert.equal(icebergRestCatalogErrorOfResponse(400, "").kind, "invalid");
  assert.equal(icebergRestCatalogErrorOfResponse(409, "").kind, "conflict");
  assert.equal(icebergRestCatalogErrorOfResponse(503, "").kind, "server");
  assert.equal(icebergRestCatalogErrorOfResponse(418, "not JSON").kind, "unknown");
  assert.equal(icebergRestCatalogErrorOfResponse(500, "not JSON").errorType, undefined);
});

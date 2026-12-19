// 公開される 2 つのビルダーで、暗号化前の値やファイル内の位置を manifest に残さないことを確かめる。
// エンジンが書いた Parquet を暗号化し、確定時と、行数の分からない再起動後の両方で使う。

import { assert, test } from "vite-plus/test";

import { buildIcebergJsonTable, buildIcebergTable } from "../src/api/index.ts";
import { decryptParquet, encryptParquet } from "../src/encryption/parquet.ts";
import type { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import type { CatalogRecord } from "../src/iceberg/catalog.ts";
import {
  buildIcebergFromFields,
  fieldsForJson,
  registerEncryptedSnapshot,
  resolvedSchemaOf,
} from "../src/iceberg/export.ts";
import { jsonColumnsOf } from "../src/json.ts";
import { fieldsOf } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import { at, DIRECTORY, snapshotOf, startTestEngine, TABLE } from "./helpers/iceberg_records.ts";

const SCHEMA = { id: "int32" } as const;
const JSON_TABLE = "logs";
const JSON_SCHEMA = { columns: { id: { key: "id", type: "int64" } }, payload: "payload" } as const;

/** 型付きの列に統計があるスカラーテーブルと JSON テーブルを、同じストアに作る */
function createTables(runner: EngineRunner): void {
  runner.createTable(TABLE, fieldsOf(SCHEMA));
  runner.createJsonTable(
    JSON_TABLE,
    jsonColumnsOf(JSON_SCHEMA),
    JSON_SCHEMA.payload,
    [],
    [{ transform: "hour" }],
  );
}

/** 1 ファイルずつ確定し、書き込み時の行数を持つセグメントを返す */
async function writeTables(storage: MemoryStorage) {
  const runner = await startTestEngine(storage);
  try {
    createTables(runner);
    // ローグループを分け、平文のオフセットを流用すると誤った位置を指すファイルを作る。
    for (const time of [0, 5000]) {
      assert.equal(
        runner.append(TABLE, [{ type: "int32", values: Int32Array.of(time) }], time),
        "ok",
      );
      // カタログから行数を拾う際にテーブルを取り違えると、件数が一致しないようにする。
      const rows = [time, time + 1].map((id) => JSON.stringify({ id }));
      assert.equal(runner.appendJson(JSON_TABLE, rows, time).status, "ok");
      runner.tick(time + 5000);
    }
    await runner.commit();
    return {
      written: runner.segments(),
      scalar: resolvedSchemaOf(fieldsOf(SCHEMA), runner.fieldIdsOf(TABLE)),
      json: resolvedSchemaOf(fieldsForJson(JSON_SCHEMA), runner.fieldIdsOf(JSON_TABLE)),
    };
  } finally {
    await runner.close();
  }
}

/** 暗号化したデータファイルを参照するカタログと、同じファイルを返す 3 通りのスナップショットを作る */
async function encryptedSnapshots() {
  const storage = new MemoryStorage();
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const { written, scalar, json } = await writeTables(storage);
  const plain = await buildIcebergFromFields({
    directory: DIRECTORY,
    table: TABLE,
    ...scalar,
    snapshot: snapshotOf(written, storage),
  });
  // ワーカーと同じく、セグメントのバイト数には暗号化後のファイルサイズを使う。
  const sealed: typeof written = [];
  for (const segment of written) {
    const bytes = await encryptParquet(new Uint8Array(await storage.read(segment.path)), key);
    await storage.write(segment.path, 0, bytes);
    await storage.sync(segment.path);
    sealed.push({ ...segment, bytes: BigInt(bytes.length) });
  }
  const records = new Map<string, CatalogRecord>();
  const snapshot = { ...snapshotOf(sealed, storage), records };
  for (const table of [TABLE, JSON_TABLE]) {
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table,
      ...(table === TABLE ? scalar : json),
      snapshot,
      encryption: key,
    });
    records.set(table, toIcebergCatalogRecord(built));
  }
  registerEncryptedSnapshot(snapshot, false);
  const decrypted: typeof snapshot = {
    ...snapshot,
    getFile: async (segment) => {
      const file = await snapshot.getFile(segment);
      const bytes = await decryptParquet(new Uint8Array(await file.arrayBuffer()), key);
      return new File([bytes], file.name);
    },
  };
  registerEncryptedSnapshot(decrypted, true);
  const restarted = await startTestEngine(storage);
  try {
    createTables(restarted);
    const recovered = { ...snapshotOf(restarted.segments(), storage), records };
    registerEncryptedSnapshot(recovered, false);
    // 公開前のストア内のスナップショットは、公開 API が参照するカタログに結び付けない。
    return {
      snapshot,
      recovered,
      decrypted,
      plain,
      unpublished: snapshotOf(sealed, storage),
      key,
      scalar,
    };
  } finally {
    await restarted.close();
  }
}

test("行数が既知の暗号化ファイルでも、公開前にカラム名と field ID を照合する", async () => {
  const { unpublished, key, scalar } = await encryptedSnapshots();
  const options = {
    directory: DIRECTORY,
    table: TABLE,
    snapshot: unpublished,
    encryption: key,
    ...scalar,
  };
  const field = at(scalar.fields, 0);
  // 別のタブの定義で書いたファイルを、カラムが異なる登録や古い ID で公開してはならない。
  for (const changed of [
    { ...field, name: "other" },
    { ...field, id: 7 },
  ]) {
    const rejection: unknown = await buildIcebergFromFields({
      ...options,
      fields: [changed],
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /parquet field id mismatch: name=id, expected=.+, actual=1/u);
  }
  // 照合のために復号しても、平文の統計や位置は公開しない。
  const built = await buildIcebergFromFields(options);
  const file = at(built.dataFiles, 0);
  assert.equal(file.recordCount, 2n);
  assert.isUndefined(file.statistics);
  assert.deepEqual(file.splitOffsets, []);
});

test("暗号化されたスカラーと JSON のテーブルを、再起動後も統計とオフセットなしで公開できる", async () => {
  const { snapshot, recovered } = await encryptedSnapshots();
  assert.isUndefined(at(recovered.segments, 0).rows);
  for (const source of [snapshot, recovered]) {
    const scalar = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      schema: SCHEMA,
      snapshot: source,
    });
    const json = await buildIcebergJsonTable({
      directory: DIRECTORY,
      table: JSON_TABLE,
      jsonSchema: JSON_SCHEMA,
      snapshot: source,
    });
    for (const [built, count] of [
      [scalar, 2n],
      [json, 4n],
    ] as const) {
      const file = at(built.dataFiles, 0);
      assert.equal(await file.file.slice(0, 4).text(), "PARE");
      assert.equal(file.sizeInBytes, BigInt(file.file.size));
      assert.equal(file.recordCount, count);
      assert.isUndefined(file.statistics);
      assert.deepEqual(file.splitOffsets, []);
    }
  }
});

test("暗号化したファイルには、以前の統計とオフセットも引き継がない", async () => {
  const { snapshot, plain } = await encryptedSnapshots();
  const previous = at(plain.dataFiles, 0);
  const { statistics } = previous;
  assert.isDefined(statistics);
  assert.isNotEmpty(statistics.lowerBounds);
  assert.lengthOf(previous.splitOffsets, 2);
  const built = await buildIcebergTable({
    directory: DIRECTORY,
    table: TABLE,
    schema: SCHEMA,
    // 呼び出し側で対象のセグメントを絞っても、ファイルの暗号化状態は変わらない。
    snapshot: {
      ...snapshot,
      segments: snapshot.segments.filter((segment) => segment.table === TABLE),
    },
    previousFiles: new Map([[previous.relativePath, { ...previous, statistics }]]),
    version: 2,
  });
  const file = at(built.dataFiles, 0);
  assert.isUndefined(file.statistics);
  assert.deepEqual(file.splitOffsets, []);
});

test("明示的に復号したスナップショットからは、どちらのビルダーも生成を拒否する", async () => {
  const { decrypted } = await encryptedSnapshots();
  const file = await decrypted.getFile(at(decrypted.segments, 0));
  assert.equal(await file.slice(0, 4).text(), "PAR1");
  for (const build of [
    () =>
      buildIcebergTable({
        directory: DIRECTORY,
        table: TABLE,
        schema: SCHEMA,
        snapshot: decrypted,
      }),
    () =>
      buildIcebergJsonTable({
        directory: DIRECTORY,
        table: JSON_TABLE,
        jsonSchema: JSON_SCHEMA,
        snapshot: { ...decrypted },
      }),
  ]) {
    const rejection: unknown = await build().catch((error: unknown) => error);
    assert.instanceOf(rejection, TypeError);
    assert.match(rejection.message, /decrypted snapshot/u);
  }
});

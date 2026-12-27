// Wasm で実際に版を作り、manifest と metadata の間で partition field ID を照合する。

// oxlint-disable import/max-dependencies -- 実際のエンジン、Parquet、Iceberg のストアと補助をまたいで、復旧した field ID を検証するため

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { readParquetColumns, readParquetFooter } from "../src/api/parquet.ts";
import type { CatalogRecord } from "../src/iceberg/catalog.ts";
import { encodeIcebergSnapshot, fieldsForJson } from "../src/iceberg/encode.ts";
import type { EncodedIcebergSnapshot, FileForEncoding } from "../src/iceberg/encode.ts";
import { parquetFieldIdsOf, recoveredFieldIdsOf } from "../src/iceberg/store.ts";
import type { JsonColumnDefinition, JsonSchema } from "../src/json.ts";
import { normalizePartition } from "../src/partition.ts";
import {
  fieldsOf,
  PARTITION_COLUMN_NAME,
  registrationFieldsOf,
  resolvedFieldsOf,
} from "../src/schema.ts";
import type { TableFieldIds } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import { initWasm } from "../src/wasm.ts";
import {
  at,
  buildTwoPartitionRecord,
  dataFilesOf,
  DIRECTORY,
  startTestEngine,
  TABLE,
  readMetadata,
  stringRecordOf,
} from "./helpers/iceberg_records.ts";

/** リポジトリでビルドした Wasm を初期化する。 */
async function initialize(): Promise<void> {
  await initWasm(await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url)));
}

/** 空のテーブルでも manifest と metadata は生成される。 */
const EMPTY_SNAPSHOT = {
  directory: DIRECTORY,
  table: TABLE,
  fields: [{ name: "id", type: "int64", nullable: false, id: 1 }],
  partitionColumnId: 2,
  partition: normalizePartition({ transform: "hour" }),
  version: 1,
  operation: "append",
  files: [],
} as const;

/** metadata の最初のスキーマから、フィールド名と型の組を取り出す。 */
function schemaFieldTypesOf(
  snapshot: EncodedIcebergSnapshot,
): readonly (readonly [unknown, unknown])[] {
  const metadata = readMetadata(snapshot.metadataBytes);
  const schemas: unknown = metadata["schemas"];
  assert.ok(Array.isArray(schemas), "schemas は配列である");
  const schema: unknown = at(schemas, 0);
  assert.ok(typeof schema === "object" && schema !== null, "schema はオブジェクトである");
  const fields: unknown = Reflect.get(schema, "fields");
  assert.ok(Array.isArray(fields), "fields は配列である");
  return fields.map((field: unknown): readonly [unknown, unknown] => {
    assert.ok(typeof field === "object" && field !== null, "field はオブジェクトである");
    return [Reflect.get(field, "name") as unknown, Reflect.get(field, "type") as unknown];
  });
}

test("Wasm は metadata のプロパティ名と値の JSON エスケープを二重にしない", async () => {
  await initialize();
  const key = 'key"\\\n';
  const value = JSON.stringify({ path: 'a"b\\c\nd' });
  const snapshot = await encodeIcebergSnapshot({ ...EMPTY_SNAPSHOT, properties: { [key]: value } });
  const properties = stringRecordOf(readMetadata(snapshot.metadataBytes), "properties");
  assert.equal(properties[key], value);
});

test("date と time のフィールドを Iceberg のスキーマに書き出せる", async () => {
  await initialize();
  const snapshot = await encodeIcebergSnapshot({
    ...EMPTY_SNAPSHOT,
    fields: [
      { name: "day", type: "date", nullable: false, id: 1 },
      { name: "clock", type: "time", nullable: true, id: 2 },
    ],
    partitionColumnId: 3,
  });
  const types = schemaFieldTypesOf(snapshot);
  assert.deepEqual(types, [
    ["day", "date"],
    ["clock", "time"],
    ["_ake_partition_start", "timestamptz"],
  ]);
});

/** 新形式の ID だけを取り除けば旧ローカル形式になる。別の ID を渡すと不整合を再現できる。 */
function withManifestFieldIds(text: string, ids?: readonly number[]): string {
  const entries: unknown = JSON.parse(text);
  return JSON.stringify(entries, (key, value: unknown) =>
    key === "partitionFieldIds" ? ids : value,
  );
}

/** 保存した各 manifest 記録から、次の版の作成に使う partition field ID を取り出す。 */
function manifestFieldIds(text: string): readonly unknown[] {
  const entries: unknown = JSON.parse(text);
  assert.ok(Array.isArray(entries));
  return entries.map((entry: unknown): unknown => {
    assert.ok(typeof entry === "object" && entry !== null);
    return Reflect.get(entry, "partitionFieldIds");
  });
}

/** 空のテーブルの出力を、後続の版から参照できる形式にする。 */
function catalogRecord(snapshot: EncodedIcebergSnapshot, version: number): CatalogRecord {
  return {
    table: TABLE,
    version,
    tablePath: snapshot.tablePath,
    metadataPath: snapshot.metadataPath,
    manifestListPath: snapshot.manifestListPath,
    manifestPath: snapshot.manifestPath,
    versionHintPath: snapshot.versionHintPath,
    versionHint: snapshot.versionHint,
    metadataBytes: snapshot.metadataBytes,
    manifestListBytes: snapshot.manifestListBytes,
    manifestBytes: snapshot.manifestBytes,
    manifestsJson: snapshot.manifestEntriesJson,
    dataFiles: [],
  };
}

test("旧採番での列追加を含む履歴を保持したまま追記と新規列の追加ができる", async () => {
  await initialize();
  // 以前の版ではユーザー列の ID は追加順で、合成列の ID は 1000000 に固定していた。
  const table = { ...EMPTY_SNAPSHOT, partitionColumnId: 1_000_000, tableUuid: crypto.randomUUID() };
  const first = catalogRecord(await encodeIcebergSnapshot(table), 1);
  const fields = [
    ...table.fields,
    { name: "kind", type: "string", nullable: true, id: 2 },
  ] as const;
  // 新しい採番規則を適用せず、保存済みの ID を指定して旧形式の 2 版目を作る。
  const previous = catalogRecord(await encodeIcebergSnapshot({ ...table, fields, version: 2 }), 2);
  for (const retained of [[first, previous], [first]]) {
    const options = { ...table, version: 3, fields, previous, retained };
    const appended = await encodeIcebergSnapshot(options);
    assert.equal(readMetadata(appended.metadataBytes)["last-column-id"], 1_000_000);
    // 新規列にだけ親の最大 ID を超える値が必要になる。親が保持対象から外れても同じ。
    const extra = { name: "extra", type: "string", nullable: true, id: 1_000_001 } as const;
    const extended = await encodeIcebergSnapshot({
      ...options,
      operation: "replace",
      fields: [...fields, extra],
    });
    assert.equal(readMetadata(extended.metadataBytes)["last-column-id"], 1_000_001);
    const rejected: unknown = await encodeIcebergSnapshot({
      ...options,
      operation: "replace",
      fields: [...fields, { ...extra, id: 3 }],
    }).catch((error: unknown) => error);
    assert.instanceOf(rejected, Error);
    assert.match(rejected.message, /must exceed the current maximum/u);
  }
});

test("新旧の manifest 記録は以前の partition field ID でだけ再利用できる", async () => {
  await initialize();
  const first = await encodeIcebergSnapshot({ ...EMPTY_SNAPSHOT, partitionFieldIds: [1005] });
  const previous = catalogRecord(first, 1);
  // 旧ローカル形式は manifest ごとの ID を持たない。metadata の spec から復元する。
  const legacy = withManifestFieldIds(first.manifestEntriesJson);
  for (const source of [
    { previous },
    { previous: { ...previous, manifestsJson: legacy } },
    { previousManifests: first.manifestEntriesJson },
  ]) {
    const options = { ...EMPTY_SNAPSHOT, ...source, version: 2 };
    // 省略して 1000 に戻すことも、別の ID を明示することもできない。
    for (const override of [{}, { partitionFieldIds: [1006] }]) {
      const rejected: unknown = await encodeIcebergSnapshot({ ...options, ...override }).catch(
        (error: unknown) => error,
      );
      assert.instanceOf(rejected, Error, "異なる field ID が受理された");
      assert.match(rejected.message, /partition field ids/u);
    }
    const next = await encodeIcebergSnapshot({ ...options, partitionFieldIds: [1005] });
    assert.equal(readMetadata(next.metadataBytes)["last-partition-id"], 1005);
    assert.include(next.manifestPaths, first.manifestPath);
    assert.deepEqual(manifestFieldIds(next.manifestEntriesJson), [[1005], [1005]]);
  }
  // 追記側の指定と一致していても、保存した metadata と違う manifest 記録は信用しない。
  const conflict: unknown = await encodeIcebergSnapshot({
    ...EMPTY_SNAPSHOT,
    version: 2,
    previous: {
      ...previous,
      manifestsJson: withManifestFieldIds(first.manifestEntriesJson, [1006]),
    },
    partitionFieldIds: [1006],
  }).catch((error: unknown) => error);
  assert.instanceOf(conflict, Error);
  assert.match(conflict.message, /partition field ids do not match metadata/u);
});

test("復旧したセグメントの Footer の field ID で拡張スキーマを登録し、古い行を既定値で書き直せる", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const basic = fieldsOf({ id: "int32", label: "string" });
  // 追加するカラムは NULL を許容しない。書き直しでは登録時の既定値で埋まる
  const extended = fieldsOf({ id: "int32", label: "string", note: "string", level: "int64" });
  const first = await startTestEngine(storage);
  try {
    first.createTable(TABLE, basic);
    assert.equal(
      first.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(1) },
          { type: "string", values: ["old"] },
        ],
        0,
      ),
      "ok",
    );
    // 初回の公開より前にスキーマを広げると、開いているセグメントが旧スキーマで確定する
    first.alterTable(TABLE, extended);
  } finally {
    await first.close();
  }
  // 同じストレージで起動し直すと、旧スキーマの未公開セグメントが復旧する
  const second = await startTestEngine(storage);
  try {
    const segments = second.segments().filter((segment) => segment.table === TABLE);
    assert.equal(segments.length, 1);
    const { path } = at(segments, 0);
    const footer = await readParquetFooter(await storage.read(path));
    const written = parquetFieldIdsOf(footer);
    // 基本スキーマは 2 列なので、ユーザーカラムは 1, 2、合成カラムは 3 である
    assert.deepEqual(written, {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
      ],
      partitionColumnId: 3,
    });
    assert.isDefined(written);
    const fieldIds = recoveredFieldIdsOf([written]);
    assert.isDefined(fieldIds);
    // 復旧した ID で拡張スキーマを登録する。追加カラムは合成カラムの ID の次から採番され、
    // 旧セグメントのユーザーカラムと合成カラムの ID は変わらない
    second.createTable(
      TABLE,
      registrationFieldsOf(extended, fieldIds),
      undefined,
      fieldIds.partitionColumnId,
    );
    const registered = second.fieldIdsOf(TABLE);
    assert.deepEqual(registered, {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
        { name: "note", id: 4 },
        { name: "level", id: 5 },
      ],
      partitionColumnId: 3,
    });
    // 旧セグメントを拡張スキーマで書き直すと、追加カラムは既定値で埋まる
    // 初回の公開前のセグメントは行リネージを持たないため、来歴は渡さない
    const lineage = undefined;
    const rewritten = await second.rewriteSegments(
      TABLE,
      [path],
      resolvedFieldsOf(extended, registered),
      { note: "backfilled", level: "7" },
      lineage,
    );
    assert.equal(rewritten.compacted, 1);
    assert.equal(rewritten.replaced, 1);
    assert.isDefined(rewritten.path);
    const output = await storage.read(rewritten.path);
    const outputFooter = await readParquetFooter(output);
    assert.deepEqual(
      outputFooter.columns.map(({ name, fieldId }) => [name, fieldId]),
      [
        ["id", 1],
        ["label", 2],
        ["note", 4],
        ["level", 5],
        ["_ake_partition_start", 3],
      ],
    );
    const columns = await readParquetColumns(output);
    const values = new Map(columns.columns.map((column) => [column.name, column.values]));
    assert.deepEqual(values.get("id"), Int32Array.of(1));
    assert.deepEqual(values.get("label"), ["old"]);
    assert.deepEqual(values.get("note"), ["backfilled"]);
    assert.deepEqual(values.get("level"), BigInt64Array.of(7n));
  } finally {
    await second.close();
  }
});

test("複数の復旧セグメントでは最も長いカラムを持つセグメントの field ID を採用する", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const basic = fieldsOf({ id: "int32", label: "string" });
  const extended = fieldsOf({ id: "int32", label: "string", note: "string", level: "int64" });
  const first = await startTestEngine(storage);
  try {
    first.createTable(TABLE, basic);
    assert.equal(
      first.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(1) },
          { type: "string", values: ["basic"] },
        ],
        0,
      ),
      "ok",
    );
    await first.commit();
    // 2 つ目のセグメントは拡張スキーマで書く。旧スキーマのセグメントは一覧に残る
    first.alterTable(TABLE, extended);
    assert.equal(
      first.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(2) },
          { type: "string", values: ["extended"] },
          { type: "string", values: ["note"] },
          { type: "int64", values: BigInt64Array.of(2n) },
        ],
        0,
      ),
      "ok",
    );
    await first.commit();
  } finally {
    await first.close();
  }
  const second = await startTestEngine(storage);
  try {
    const segments = second.segments().filter((segment) => segment.table === TABLE);
    assert.equal(segments.length, 2);
    const recovered: TableFieldIds[] = [];
    for (const segment of segments) {
      const footer = await readParquetFooter(await storage.read(segment.path));
      const ids = parquetFieldIdsOf(footer);
      assert.isDefined(ids);
      recovered.push(ids);
    }
    // 長いセグメントの列数と ID が採用され、短いセグメントの列はその先頭部分と一致する
    assert.deepEqual(recoveredFieldIdsOf(recovered), {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
        { name: "note", id: 4 },
        { name: "level", id: 5 },
      ],
      partitionColumnId: 3,
    });
  } finally {
    await second.close();
  }
});

test("スカラーテーブルの Footer のカラム定義は fieldsOf の型と NULL の許容に一致する", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const schema = { id: "int32", label: "string?", flag: "boolean" } as const;
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(TABLE, fieldsOf(schema));
    assert.equal(
      runner.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(1) },
          // label は NULL を許容するため、NULL の行を書いても Parquet のカラムは残る
          { type: "string", values: ["unused"], validity: Uint8Array.of(0) },
          { type: "boolean", values: Uint8Array.of(1) },
        ],
        0,
      ),
      "ok",
    );
    await runner.commit();
    const segment = runner.segments().find((candidate) => candidate.table === TABLE);
    assert.isDefined(segment);
    const footer = await readParquetFooter(await storage.read(segment.path));
    // 復旧時の照合と同じく、合成カラムを除いた Footer のカラムが fieldsOf の
    // 名前、型、NULL の許容と一致することを確かめる
    assert.deepEqual(
      footer.columns
        .filter((column) => column.name !== PARTITION_COLUMN_NAME)
        .map(({ name, type, nullable }) => ({ name, type, nullable })),
      fieldsOf(schema).map(({ name, type, nullable }) => ({ name, type, nullable })),
    );
  } finally {
    await runner.close();
  }
});

test("旧採番の合成カラム ID は Footer から読み取って再起動後も引き継ぐ", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const basic = fieldsOf({ id: "int32", label: "string" });
  // 以前の版は合成カラムの ID を 1,000,000 に固定していた
  const legacyPartitionColumnId = 1_000_000;
  const first = await startTestEngine(storage);
  try {
    // 以前の版と同じく、ユーザーカラムは 1 から順に、合成カラムだけを 1,000,000 にする。
    // 合成カラムの ID だけを明示すると、ユーザーカラムはその次から採番されてしまう
    const legacyIds: TableFieldIds = {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
      ],
      partitionColumnId: legacyPartitionColumnId,
    };
    first.createTable(
      TABLE,
      registrationFieldsOf(basic, legacyIds),
      undefined,
      legacyIds.partitionColumnId,
    );
    assert.equal(
      first.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(1) },
          { type: "string", values: ["legacy"] },
        ],
        0,
      ),
      "ok",
    );
    await first.commit();
  } finally {
    await first.close();
  }
  const second = await startTestEngine(storage);
  try {
    const segments = second.segments().filter((segment) => segment.table === TABLE);
    assert.equal(segments.length, 1);
    const footer = await readParquetFooter(await storage.read(at(segments, 0).path));
    const written = parquetFieldIdsOf(footer);
    assert.deepEqual(written, {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
      ],
      partitionColumnId: legacyPartitionColumnId,
    });
    assert.isDefined(written);
    const fieldIds = recoveredFieldIdsOf([written]);
    assert.isDefined(fieldIds);
    // 旧採番の ID のまま登録すると、再起動後も同じ合成カラム ID で書き続けられる
    second.createTable(
      TABLE,
      registrationFieldsOf(basic, fieldIds),
      undefined,
      fieldIds.partitionColumnId,
    );
    assert.deepEqual(second.fieldIdsOf(TABLE), {
      fields: [
        { name: "id", id: 1 },
        { name: "label", id: 2 },
      ],
      partitionColumnId: legacyPartitionColumnId,
    });
  } finally {
    await second.close();
  }
});

test("セグメントの間で合成カラムの ID が違う場合は field ID を復元しない", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const basic = fieldsOf({ id: "int32", label: "string" });
  const runner = await startTestEngine(storage);
  try {
    // 同じスキーマでも、合成カラムの ID が違う 2 つのテーブルを実際に書く
    for (const [table, ids] of [
      [
        "first",
        {
          fields: [
            { name: "id", id: 1 },
            { name: "label", id: 2 },
          ],
          partitionColumnId: 3,
        },
      ],
      [
        "second",
        {
          fields: [
            { name: "id", id: 1 },
            { name: "label", id: 2 },
          ],
          partitionColumnId: 1_000_000,
        },
      ],
    ] as const) {
      runner.createTable(table, registrationFieldsOf(basic, ids), undefined, ids.partitionColumnId);
      assert.equal(
        runner.append(
          table,
          [
            { type: "int32", values: Int32Array.of(1) },
            { type: "string", values: ["row"] },
          ],
          0,
        ),
        "ok",
      );
    }
    await runner.commit();
    const written: TableFieldIds[] = [];
    for (const table of ["first", "second"]) {
      const segment = runner.segments().find((candidate) => candidate.table === table);
      assert.isDefined(segment);
      const footer = await readParquetFooter(await storage.read(segment.path));
      const ids = parquetFieldIdsOf(footer);
      assert.isDefined(ids);
      written.push(ids);
    }
    // 合成カラムの ID が一致しない Footer からは、登録に使う一組を決められない
    assert.isUndefined(recoveredFieldIdsOf(written));
  } finally {
    await runner.close();
  }
});

test("行リネージの予約カラムは Footer の field ID の復元から除外する", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(TABLE, fieldsOf({ id: "int32" }));
    for (const value of [11, 22]) {
      assert.equal(
        runner.append(TABLE, [{ type: "int32", values: Int32Array.of(value) }], 0),
        "ok",
      );
      await runner.commit();
    }
    const inputs = runner.segments().filter((segment) => segment.table === TABLE);
    assert.equal(inputs.length, 2);
    // 行リネージを明示してまとめると、出力に `_row_id` と
    // `_last_updated_sequence_number` が実体カラムとして加わる
    const rewritten = await runner.rewrite(
      [TABLE],
      {
        [at(inputs, 0).path]: ["0", "1"],
        [at(inputs, 1).path]: ["1", "2"],
      },
      2,
    );
    assert.isDefined(rewritten.path);
    const footer = await readParquetFooter(await storage.read(rewritten.path));
    assert.deepEqual(
      footer.columns.map(({ name }) => name),
      ["id", "_ake_partition_start", "_row_id", "_last_updated_sequence_number"],
    );
    // 行リネージの予約カラムはテーブルのスキーマに含まれないため、復元の対象にしない
    assert.deepEqual(parquetFieldIdsOf(footer), {
      fields: [{ name: "id", id: 1 }],
      partitionColumnId: 2,
    });
  } finally {
    await runner.close();
  }
});

test("JSON テーブルの復旧では Footer のカラムの定義を fieldsForJson と照合できる", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const schema = {
    columns: {
      event_time: { key: "time", type: "timestampRfc3339" },
      sampled_at: { key: "ts", type: "timestampUnixMilliseconds?" },
      status: { key: "status", type: "int64?" },
    },
    payload: "payload",
  } as const satisfies JsonSchema;
  const columns: readonly JsonColumnDefinition[] = [
    { name: "event_time", key: "time", type: "timestampRfc3339", nullable: false },
    { name: "sampled_at", key: "ts", type: "timestampUnixMilliseconds", nullable: true },
    { name: "status", key: "status", type: "int64", nullable: true },
  ];
  // 旧版と同じく、型付きカラムと payload を 1 から順に、合成カラムだけ 1,000,000 にする
  const fieldIds: TableFieldIds = {
    fields: [
      { name: "event_time", id: 1 },
      { name: "sampled_at", id: 2 },
      { name: "status", id: 3 },
      { name: "payload", id: 4 },
    ],
    partitionColumnId: 1_000_000,
  };
  const first = await startTestEngine(storage);
  try {
    first.createJsonTable(
      TABLE,
      columns,
      "payload",
      [],
      [{ transform: "hour" }],
      fieldIds.fields.map(({ id }) => id),
      fieldIds.partitionColumnId,
    );
    assert.equal(
      first.appendJson(TABLE, ['{"time":"2026-12-01T00:00:00Z","status":200}'], 0).status,
      "ok",
    );
    await first.commit();
  } finally {
    await first.close();
  }
  const second = await startTestEngine(storage);
  try {
    const segment = second.segments().find((candidate) => candidate.table === TABLE);
    assert.isDefined(segment);
    const footer = await readParquetFooter(await storage.read(segment.path));
    // 復旧時の照合と同じく、合成カラムを除いた Footer のカラムが fieldsForJson の
    // 名前、型、NULL の許容と一致することを確かめる
    assert.deepEqual(
      footer.columns
        .filter((column) => column.name !== PARTITION_COLUMN_NAME)
        .map(({ name, type, nullable }) => ({ name, type, nullable })),
      fieldsForJson(schema).map(({ name, type, nullable }) => ({ name, type, nullable })),
    );
    assert.deepEqual(parquetFieldIdsOf(footer), fieldIds);
  } finally {
    await second.close();
  }
});

test("JSON テーブルの Footer は payload の Shredding のキーと型を返す", async () => {
  await initialize();
  const storage = new MemoryStorage();
  const columns: readonly JsonColumnDefinition[] = [
    { name: "status", key: "status", type: "int64", nullable: true },
  ];
  const engine = await startTestEngine(storage);
  try {
    engine.createJsonTable(
      TABLE,
      columns,
      "payload",
      ["status"],
      [{ transform: "hour" }],
      [1, 2],
      3,
    );
    assert.equal(engine.appendJson(TABLE, ['{"status":200}'], 0).status, "ok");
    await engine.commit();
    const segment = engine.segments().find((candidate) => candidate.table === TABLE);
    assert.isDefined(segment);
    const footer = await readParquetFooter(await storage.read(segment.path));
    const payload = footer.columns.find((column) => column.name === "payload");
    assert.isDefined(payload);
    assert.deepEqual(payload.shredding, [{ name: "status", type: "int64" }]);
    const status = footer.columns.find((column) => column.name === "status");
    assert.isDefined(status);
    assert.isUndefined(status.shredding);
  } finally {
    await engine.close();
  }
});

test("来歴の欠けた古いカタログのファイルは、保守処理で受け入れない", async () => {
  await initialize();
  const record = await buildTwoPartitionRecord();
  const files = dataFilesOf(record);
  const removed = at(files, 0);
  // 古いカタログを模して、データファイルから来歴の項目を消す。来歴が全く無い場合と、
  // 追加時の情報だけがあって先頭の行 ID が無い場合の両方を確かめる
  const stripVariants = [
    (file: (typeof files)[number]) => {
      const {
        firstRowId: _firstRowId,
        addedSnapshotId: _addedSnapshotId,
        dataSequenceNumber: _dataSequenceNumber,
        ...rest
      } = file;
      return rest;
    },
    (file: (typeof files)[number]) => {
      const { firstRowId: _firstRowId, ...rest } = file;
      return rest;
    },
  ];
  for (const strip of stripVariants) {
    const oldFiles = record.dataFiles.map(strip);
    const oldRecord: CatalogRecord = { ...record, dataFiles: oldFiles };
    // 削除するファイルには削除の印を付け、残りのファイルと一緒に保守処理へ渡す
    const deletionFiles: FileForEncoding[] = [];
    for (const file of oldFiles) {
      deletionFiles.push({
        ...file,
        deleted: file.relativePath === removed.relativePath,
      });
    }
    // 先頭の行 ID の無い既存ファイルに新しい行 ID を割り当てると、既存の行の来歴が
    // 変わる。保守処理は、呼び出し側が来歴を渡すまで受け入れない
    const rejected: unknown = await encodeIcebergSnapshot({
      directory: DIRECTORY,
      table: TABLE,
      previous: oldRecord,
      version: oldRecord.version + 1,
      operation: "delete",
      files: deletionFiles,
    }).catch((error: unknown) => error);
    assert.instanceOf(rejected, Error);
    assert.match(rejected.message, /first row id/u);
  }
});

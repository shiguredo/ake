// 実行中の partition spec の変更 (partition evolution) を確かめる。
//
// 実際のエンジンに spec 0 と spec 1 のセグメントを書かせ、保存パス・連番・復旧・Iceberg の
// metadata と manifest を固定する。モックは使わない。DuckDB からの読み取りは E2E で確かめる。

import { assert, test } from "vite-plus/test";

import { buildIcebergTable } from "../src/api/index.ts";
import type { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import type { CatalogRecord } from "../src/iceberg/catalog.ts";
import {
  expectedPartitionSpecs,
  partitionHistoryOfMetadata,
  partitionSpecsOfMetadata,
} from "../src/iceberg/catalog_schema.ts";
import {
  currentPartitionOf,
  normalizePartition,
  normalizePartitionHistory,
} from "../src/partition.ts";
import { fieldsOf } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  DIRECTORY,
  TABLE,
  snapshotWithCatalog,
  startTestEngine,
} from "./helpers/iceberg_records.ts";

/** テストで使うスキーマ */
const SCHEMA = { id: "int32", kind: "string" } as const;
const FIELDS = fieldsOf(SCHEMA);

/** 最初の spec。受け付けた時刻の 1 時間ごとに分ける */
const HOURLY = normalizePartition({ transform: "hour" });

/** 変更後の spec。kind の値で分ける */
const BY_KIND = normalizePartition({ column: "kind", transform: "identity" });

/** 行の値を、テーブルのスキーマに合わせて作る */
function columnsOf(ids: readonly number[], kinds: readonly string[]) {
  return [
    { type: "int32" as const, values: Int32Array.from(ids) },
    { type: "string" as const, values: kinds },
  ];
}

/** spec を変えながらテーブルを書き、エンジンとストレージを返す */
async function writeEvolvedTable(): Promise<{
  readonly runner: EngineRunner;
  readonly storage: MemoryStorage;
  readonly written: ReturnType<EngineRunner["segments"]>;
}> {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(TABLE, FIELDS, HOURLY);
    assert.equal(runner.append(TABLE, columnsOf([1, 2], ["a", "b"]), 0), "ok");
    await runner.commit();
    assert.equal(runner.alterPartition(TABLE, BY_KIND), 1);
    assert.equal(runner.append(TABLE, columnsOf([3, 4], ["a", "c"]), 1000), "ok");
    await runner.commit();
  } catch (error) {
    await runner.close();
    throw error;
  }
  return {
    runner,
    storage,
    written: runner.segments().filter((segment) => segment.table === TABLE),
  };
}

test("spec の変更は旧 spec のセグメントを確定し、新 spec を接頭辞つきのパスへ書く", async () => {
  const { runner, written } = await writeEvolvedTable();
  try {
    // spec 0 の時間 transform のファイルと、spec 1 の identity transform のファイルが
    // 同じ一覧に残る
    assert.deepEqual(
      written
        .map((segment) => [segment.path, segment.partitionSpecId])
        .toSorted((left, right) => String(left).localeCompare(String(right))),
      [
        ["tables/events/p/0/000000.parquet", 0],
        ["tables/events/p/v1_s_YQ/000000.parquet", 1],
        ["tables/events/p/v1_s_Yw/000000.parquet", 1],
      ],
    );
    // パスからも spec ID とキーを復元できる
    const parsed = parseSealedSegmentPath("tables/events/p/v1_s_YQ/000000.parquet");
    assert.equal(parsed?.specId, 1);
    assert.equal(parsed?.partitionStringIdentity, "a");
    // spec 0 のパスは既存の形のままで、spec ID を持たない
    const legacy = parseSealedSegmentPath("tables/events/p/0/000000.parquet");
    assert.equal(legacy?.specId, undefined);
    assert.equal(legacy?.partitionStartMs, 0n);
  } finally {
    await runner.close();
  }
});

test("再起動しても spec の履歴を復元し、spec ID ごとの連番の続きを使う", async () => {
  const { runner, storage, written } = await writeEvolvedTable();
  let record: CatalogRecord;
  try {
    const snapshot = await snapshotWithCatalog(runner, storage, SCHEMA, [HOURLY, BY_KIND]);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: SCHEMA,
      partitions: [HOURLY, BY_KIND],
      defaultSpecId: 1,
    });
    record = toIcebergCatalogRecord(built);
    await snapshot.close();
  } finally {
    await runner.close();
  }

  // metadata.json には spec の履歴と現在の spec ID が残る
  const history = partitionHistoryOfMetadata(record.metadataBytes);
  assert.ok(history !== undefined, "metadata.json から履歴を読めない");
  assert.deepEqual(history.specs, [HOURLY, BY_KIND]);
  assert.equal(history.currentSpecId, 1);
  assert.deepEqual(currentPartitionOf(history), BY_KIND);
  const specs = partitionSpecsOfMetadata(record.metadataBytes);
  assert.ok(specs !== undefined);
  assert.deepEqual(
    specs.map((spec) => spec[0]?.transform),
    ["hour", "identity"],
  );

  // 履歴を渡して起動し直すと、古い spec のセグメントも同じ spec ID で復旧する
  const reopened = await startTestEngine(storage);
  try {
    reopened.createTableWithHistory(TABLE, FIELDS, history.specs, history.currentSpecId);
    assert.deepEqual(
      reopened
        .segments()
        .filter((segment) => segment.table === TABLE)
        .map((segment) => [segment.path, segment.partitionSpecId])
        .toSorted((left, right) => String(left).localeCompare(String(right))),
      written
        .map((segment) => [segment.path, segment.partitionSpecId])
        .toSorted((left, right) => String(left).localeCompare(String(right))),
    );
    // 新 spec の同じパーティションへ追加すると、その spec の連番の続きになる
    assert.equal(reopened.append(TABLE, columnsOf([5], ["a"]), 2000), "ok");
    await reopened.commit();
    const paths = reopened
      .segments()
      .filter((segment) => segment.table === TABLE)
      .map((segment) => segment.path)
      .toSorted();
    assert.deepEqual(paths, [
      "tables/events/p/0/000000.parquet",
      "tables/events/p/v1_s_YQ/000000.parquet",
      "tables/events/p/v1_s_YQ/000001.parquet",
      "tables/events/p/v1_s_Yw/000000.parquet",
    ]);
  } finally {
    await reopened.close();
  }
});

test("spec の履歴ごとに manifest を分け、古い spec の行も公開する", async () => {
  const { runner, storage } = await writeEvolvedTable();
  try {
    const snapshot = await snapshotWithCatalog(runner, storage, SCHEMA, [HOURLY, BY_KIND]);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: SCHEMA,
      partitions: [HOURLY, BY_KIND],
      // defaultSpecId の渡し忘れで履歴末尾の spec 1 が選ばれないことを確かめる。
      defaultSpecId: 0,
    });
    await snapshot.close();
    const record = toIcebergCatalogRecord(built);
    assert.equal(partitionHistoryOfMetadata(record.metadataBytes)?.currentSpecId, 0);
    // 書き出した manifest は spec ごとに 1 つずつであり、manifest list のエントリーにも
    // それぞれの spec ID が載る
    assert.deepEqual(
      built.manifests.map((manifest) => manifest.path.split("-").at(-2)),
      ["m0", "m1"],
    );
    const entries = manifestEntriesOf(record);
    assert.ok(Array.isArray(entries));
    const specIds = entries
      .map((entry) => manifestSpecIdOf(entry))
      .filter((value): value is number => typeof value === "number")
      .toSorted((left, right) => left - right);
    assert.deepEqual(specIds, [0, 1]);
    // 各 manifest の bytes は、パスごとに記録される
    for (const manifest of built.manifests) {
      assert.ok(record.manifestBytesByPath?.[manifest.path] !== undefined);
    }
    // spec 0 に戻しても、spec 1 のソースカラムと partition field ID は変わらない
    const specs = partitionSpecsOfMetadata(record.metadataBytes);
    assert.ok(specs !== undefined);
    assert.deepEqual(
      specs[1],
      expectedPartitionSpecs([HOURLY, BY_KIND], runner.fieldIdsOf(TABLE))[1],
    );
  } finally {
    await runner.close();
  }
});

/** カタログのレコードから、manifest list のエントリーを読む */
function manifestEntriesOf(record: { readonly manifestsJson?: string }): unknown {
  return JSON.parse(record.manifestsJson ?? "[]");
}

/** manifest list のエントリーから partition spec ID を取り出す */
function manifestSpecIdOf(entry: unknown): unknown {
  if (typeof entry !== "object" || entry === null) {
    return undefined;
  }
  return Reflect.get(entry, "partitionSpecId");
}

test("spec の履歴は spec ID の昇順を保ち、現在の spec だけを書き込みに使う", () => {
  const history = normalizePartitionHistory([
    { transform: "hour" },
    { column: "kind", transform: "identity" },
  ]);
  assert.equal(history.currentSpecId, 1);
  assert.deepEqual(currentPartitionOf(history), BY_KIND);
  assert.throws(() => {
    normalizePartitionHistory([]);
  }, /at least one spec/u);
  assert.throws(() => {
    normalizePartitionHistory([{ transform: "hour" }], 1);
  }, /out of range/u);
});

test("公開 builder は同一 spec 内で重複した partition フィールドを拒否する", async () => {
  // 行を書いていない実エンジンのスナップショットを使う。重複の検証はデータファイルを
  // 読む前に、metadata.json を組み立てる段階で行うため、ファイルは 1 つも要らない
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(TABLE, FIELDS, HOURLY);
    const snapshot = await snapshotWithCatalog(runner, storage, SCHEMA, [HOURLY]);
    // 同じソースと transform の組を 2 回書くと、partition field ID と Avro のフィールド名が
    // 重複した仕様違反の metadata になる
    const duplicate = normalizePartition([
      { column: "kind", transform: "identity" },
      { column: "kind", transform: "identity" },
    ]);
    const rejection = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: SCHEMA,
      partitions: [duplicate],
      defaultSpecId: 0,
    }).catch((error: unknown) => error);
    assert.ok(rejection instanceof Error, `例外ではない: ${String(rejection)}`);
    assert.match(rejection.message, /duplicate/u, "重複として拒否されていない");

    // 時間 transform を 2 つ持つ spec は、リテンションの判定単位を決められない
    const twoTimeTransforms = normalizePartition([{ transform: "hour" }, { transform: "day" }]);
    const timeRejection = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: SCHEMA,
      partitions: [twoTimeTransforms],
      defaultSpecId: 0,
    }).catch((error: unknown) => error);
    assert.ok(timeRejection instanceof Error, `例外ではない: ${String(timeRejection)}`);
    assert.match(
      timeRejection.message,
      /at most one time transform/u,
      "時間 transform の数として拒否されていない",
    );
    await snapshot.close();
  } finally {
    await runner.close();
  }
});

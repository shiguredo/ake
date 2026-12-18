// 実行中の partition spec の変更 (partition evolution) を確かめる。
//
// 実際のエンジンに spec 0 と spec 1 のセグメントを書かせ、保存パス・連番・復旧・Iceberg の
// metadata と manifest を固定する。モックは使わない。DuckDB からの読み取りは E2E で確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import {
  expectedPartitionSpecs,
  partitionHistoryOfMetadata,
  partitionSpecsOfMetadata,
} from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, resolvedSchemaOf } from "../src/iceberg/export.ts";
import {
  currentPartitionOf,
  normalizePartition,
  normalizePartitionHistory,
} from "../src/partition.ts";
import type { FieldDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-partition-evolution";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** テストで使うスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "id", type: "int32", nullable: false },
  { name: "kind", type: "string", nullable: false },
];

/** 最初の spec。受け付けた時刻の 1 時間ごとに分ける */
const HOURLY = normalizePartition({ transform: "hour" });

/** 変更後の spec。kind の値で分ける */
const BY_KIND = normalizePartition({ column: "kind", transform: "identity" });

/** エンジンの設定を作る。実時刻の起点は 0 に固定する */
function options(): Parameters<typeof EngineRunner.start>[2] {
  return {
    initialClock: { wallMs: 0, monotonicMs: 0 },
    rowGroupTargetBytes: 256 * 1024,
    rowGroupIntervalMs: 5000,
    segmentMaxBytes: 32 * 1024 * 1024,
    segmentIntervalMs: 300_000,
    maxPendingIoBytes: 16 * 1024 * 1024,
    compactionMinSegments: 0,
    compression: "zstd",
    statistics: true,
  };
}

/** ビルド済みの Wasm を読み込む */
async function loadWasm(): Promise<Uint8Array<ArrayBuffer>> {
  const bytes = await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
  return new Uint8Array(bytes);
}

/** 行の値を、テーブルのスキーマに合わせて作る */
function columnsOf(ids: readonly number[], kinds: readonly string[]) {
  return [
    { type: "int32" as const, values: Int32Array.from(ids) },
    { type: "string" as const, values: kinds },
  ];
}

/** エンジンのセグメントを、ストアの snapshot() が返す形にする */
function snapshotOf(storage: MemoryStorage, written: ReturnType<EngineRunner["segments"]>) {
  const segments = written.map((segment) => {
    const info = {
      id: `${segment.table}/${segment.partitionName}/${segment.sequence}-${segment.lastSequence}`,
      path: segment.path,
      table: segment.table,
      partitionStartMs: segment.partitionStartMs,
      partitionIsTime: segment.partitionIsTime,
      partitionName: segment.partitionName,
      partitionSpecId: segment.partitionSpecId,
      sequence: segment.sequence,
      lastSequence: segment.lastSequence,
      bytes: segment.bytes,
      rows: segment.rows,
    };
    if (segment.partitionStringIdentity !== undefined) {
      Object.assign(info, { partitionStringIdentity: segment.partitionStringIdentity });
    }
    return info;
  });
  const paths = new Map(segments.map((segment, index) => [segment, written[index]?.path ?? ""]));
  return {
    segments,
    getFile: (segment: (typeof segments)[number]) => {
      const path = paths.get(segment);
      const bytes = path === undefined ? undefined : storage.files.get(path);
      if (bytes === undefined) {
        throw new Error(`セグメントのファイルが無い: path=${String(path)}`);
      }
      return Promise.resolve(new File([new Uint8Array(bytes)], path ?? "segment.parquet"));
    },
    close: () => Promise.resolve(),
  };
}

/** spec を変えながらテーブルを書き、エンジンとストレージを返す */
async function writeEvolvedTable(): Promise<{
  readonly runner: EngineRunner;
  readonly storage: MemoryStorage;
  readonly written: ReturnType<EngineRunner["segments"]>;
}> {
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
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
  const snapshot = snapshotOf(storage, written);
  const built = await buildIcebergFromFields({
    directory: DIRECTORY,
    table: TABLE,
    snapshot,
    version: 1,
    ...resolvedSchemaOf(FIELDS, runner.fieldIdsOf(TABLE)),
    partitions: [HOURLY, BY_KIND],
    defaultSpecId: 1,
  });
  const record = toIcebergCatalogRecord(built);
  await runner.close();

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
  const { runner: reopened } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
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
  const { runner, storage, written } = await writeEvolvedTable();
  try {
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: snapshotOf(storage, written),
      version: 1,
      ...resolvedSchemaOf(FIELDS, runner.fieldIdsOf(TABLE)),
      partitions: [HOURLY, BY_KIND],
      defaultSpecId: 1,
    });
    const record = toIcebergCatalogRecord(built);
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
    // 現在の spec の manifest spec は metadata.json の履歴の 2 番目と一致する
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
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createTable(TABLE, FIELDS, HOURLY);
    const snapshot = snapshotOf(storage, runner.segments());
    // 同じソースと transform の組を 2 回書くと、partition field ID と Avro のフィールド名が
    // 重複した仕様違反の metadata になる
    const duplicate = normalizePartition([
      { column: "kind", transform: "identity" },
      { column: "kind", transform: "identity" },
    ]);
    const rejection = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      ...resolvedSchemaOf(FIELDS, runner.fieldIdsOf(TABLE)),
      partitions: [duplicate],
      defaultSpecId: 0,
    }).catch((error: unknown) => error);
    assert.ok(rejection instanceof Error, `例外ではない: ${String(rejection)}`);
    assert.match(rejection.message, /duplicate/u, "重複として拒否されていない");

    // 時間 transform を 2 つ持つ spec は、リテンションの判定単位を決められない
    const twoTimeTransforms = normalizePartition([{ transform: "hour" }, { transform: "day" }]);
    const timeRejection = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      ...resolvedSchemaOf(FIELDS, runner.fieldIdsOf(TABLE)),
      partitions: [twoTimeTransforms],
      defaultSpecId: 0,
    }).catch((error: unknown) => error);
    assert.ok(timeRejection instanceof Error, `例外ではない: ${String(timeRejection)}`);
    assert.match(
      timeRejection.message,
      /at most one time transform/u,
      "時間 transform の数として拒否されていない",
    );
  } finally {
    await runner.close();
  }
});

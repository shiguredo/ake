// identity transform のパーティションを、実際のエンジンが書いた Parquet から確かめる。
//
// モックを使わず、エンジンに Int64 のカラムの値ごとのセグメントを書かせ、そのセグメントから
// Iceberg のメタデータを組み立てる。保存パス、値ごとの連番、partition spec、manifest list の
// 8 バイトの境界、カタログとの照合を固定する。
//
// manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { expectedPartitionSpec, partitionSpecOfMetadata } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, resolvedSchemaOf } from "../src/iceberg/export.ts";
import { normalizePartition, validatePartition } from "../src/partition.ts";
import type { FieldDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-identity";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** テストで使うスキーマ。kind が identity transform のソースである */
const FIELDS: readonly FieldDefinition[] = [
  { name: "kind", type: "int64", nullable: false },
  { name: "value", type: "int64", nullable: false },
];

/** テストで使うパーティションの指定 */
const PARTITION = { column: "kind", transform: "identity" } as const;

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
function columnsOf(kinds: readonly bigint[]) {
  return [
    { type: "int64" as const, values: BigInt64Array.from(kinds) },
    {
      type: "int64" as const,
      values: BigInt64Array.from(kinds, (kind) => kind * 10n),
    },
  ];
}

/** identity transform のテーブルに 1 バッチを書き、セグメントとストレージを返す */
async function writeIdentityTable(kinds: readonly bigint[]): Promise<{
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
    runner.createTable(TABLE, FIELDS, PARTITION);
    assert.equal(runner.append(TABLE, columnsOf(kinds), 0), "ok");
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

/** エンジンのセグメントを、ストアの snapshot() が返す形にする */
function snapshotOf(storage: MemoryStorage, written: ReturnType<EngineRunner["segments"]>) {
  const segments = written.map((segment) => {
    const info = {
      id: `${segment.table}/${segment.partitionIdentity ?? segment.partitionStartMs}/${segment.sequence}-${segment.lastSequence}`,
      path: segment.path,
      table: segment.table,
      partitionStartMs: segment.partitionStartMs,
      partitionIsTime: segment.partitionIsTime,
      partitionName: segment.path.split("/").at(-2) ?? "",
      partitionSpecId: segment.partitionSpecId,
      sequence: segment.sequence,
      lastSequence: segment.lastSequence,
      bytes: segment.bytes,
      rows: segment.rows,
    };
    if (segment.partitionIdentity !== undefined) {
      Object.assign(info, { partitionIdentity: segment.partitionIdentity });
    }
    return info;
  });
  const paths = new Map(segments.map((segment, index) => [segment, written[index]?.path ?? ""]));
  return {
    segments,
    getFile: (segment: (typeof segments)[number]) => {
      const path = paths.get(segment);
      const bytes = path === undefined ? undefined : storage.files.get(path);
      if (path === undefined || bytes === undefined) {
        return Promise.reject(new Error(`セグメントのファイルが無い: id=${segment.id}`));
      }
      return Promise.resolve(new File([new Uint8Array(bytes)], path));
    },
    close: () => Promise.resolve(),
  };
}

test("identity transform は値ごとのパスと連番でセグメントを書き、partition spec を identity にする", async () => {
  const { runner, storage, written } = await writeIdentityTable([2n, -1n, 2n, 5n, -1n]);
  try {
    // 値ごとに別のディレクトリへ書き、連番はパーティションごとに 0 から始まる
    const sealed = written
      .map((segment) => ({
        path: segment.path,
        identity: segment.partitionIdentity,
        sequence: segment.sequence,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      {
        path: "tables/events/p/i64_0000000000000002/000000.parquet",
        identity: 2n,
        sequence: 0n,
      },
      {
        path: "tables/events/p/i64_0000000000000005/000000.parquet",
        identity: 5n,
        sequence: 0n,
      },
      {
        path: "tables/events/p/i64_ffffffffffffffff/000000.parquet",
        identity: -1n,
        sequence: 0n,
      },
    ]);
    for (const segment of written) {
      assert.equal(segment.partitionStartMs, 0);
      assert.isDefined(segment.partitionIdentity);
    }

    const snapshot = snapshotOf(storage, written);
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      ...resolvedSchemaOf(FIELDS, runner.fieldIdsOf(TABLE)),
      partition: PARTITION,
    });
    const record = toIcebergCatalogRecord(built);
    assert.deepEqual(
      record.dataFiles.map((file) => file.relativePath).toSorted(),
      sealed.map((segment) => segment.path).toSorted(),
    );

    // metadata.json の partition spec は、ソースの field ID (kind は先頭なので 1) と identity
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [
      { sourceId: 1, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" },
    ]);
    assert.deepEqual(expectedPartitionSpec(PARTITION, runner.fieldIdsOf(TABLE)), spec);
  } finally {
    await runner.close();
  }
});

test("identity transform の値ごとに、復旧後も連番の続きを使う", async () => {
  const first = await writeIdentityTable([1n, 1n]);
  await first.runner.close();
  const { storage } = first;

  // 同じストレージから起動し直し、同じテーブルを登録して追記する
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createTable(TABLE, FIELDS, PARTITION);
    assert.equal(runner.append(TABLE, columnsOf([1n]), 0), "ok");
    await runner.commit();
    const sealed = runner
      .segments()
      .filter((segment) => segment.table === TABLE)
      .map((segment) => ({ path: segment.path, sequence: segment.sequence }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      { path: "tables/events/p/i64_0000000000000001/000000.parquet", sequence: 0n },
      { path: "tables/events/p/i64_0000000000000001/000001.parquet", sequence: 1n },
    ]);
  } finally {
    await runner.close();
  }
});

test("identity transform のパーティションを、負の値も含めてパスから復元できる", () => {
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/i64_ffffffffffffffff/000000.parquet"), {
    table: "events",
    partitionIdentity: -1n,
  });
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/i64_8000000000000000/000001.parquet"), {
    table: "events",
    partitionIdentity: -9_223_372_036_854_775_808n,
  });
  for (const invalid of [
    // 16 桁でない、大文字、先頭に 0 を付けた時間の開始時刻
    "tables/events/p/i64_0/000000.parquet",
    "tables/events/p/i64_FFFFFFFFFFFFFFFF/000000.parquet",
    "tables/events/p/03600000/000000.parquet",
    "tables/events/p/i64_ffffffffffffffff/000000.parquet.tmp",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(invalid), `不正なパスを受け入れた: ${invalid}`);
  }
});

test("パーティションの指定は、identity のソースを Int64 のカラムに限る", () => {
  assert.deepEqual(normalizePartition(), [{ transform: "hour" }]);
  assert.deepEqual(normalizePartition("day"), [{ transform: "day" }]);
  assert.deepEqual(normalizePartition(PARTITION), [PARTITION]);
  // 時間 transform にカラムは指定できない
  assert.throws(() => {
    validatePartition({ column: "kind", transform: "day" }, FIELDS);
  }, /must not have a source column/u);
  assert.throws(() => {
    validatePartition({ transform: "identity" }, FIELDS);
  }, /requires a source column/u);
  assert.throws(() => {
    validatePartition({ column: "missing", transform: "identity" }, FIELDS);
  }, /unknown partition column/u);
  assert.throws(() => {
    validatePartition({ column: "kind", transform: "identity" }, [
      { name: "kind", type: "int32", nullable: false },
    ]);
  }, /must be int64/u);
  // NULL を許容する Int64 のカラムもソースにできる。NULL の行は NULL パーティションへ入る
  validatePartition({ column: "kind", transform: "identity" }, [
    { name: "kind", type: "int64", nullable: true },
  ]);
  // 正しい指定は受け付ける
  validatePartition(PARTITION, FIELDS);
});

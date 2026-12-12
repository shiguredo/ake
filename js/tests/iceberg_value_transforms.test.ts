// bucket / truncate / void transform のパーティションを、実際のエンジンが書いた Parquet から
// 確かめる。
//
// モックを使わず、エンジンに Int64 のカラムへ transform を適用した結果ごとのセグメントを
// 書かせ、そのセグメントから Iceberg のメタデータを組み立てる。保存パス、transform ごとの
// 連番、partition spec、カタログとの照合を固定する。
//
// manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { expectedPartitionSpec, partitionSpecOfMetadata } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergTable } from "../src/iceberg/export.ts";
import { normalizePartition, partitionFieldName, validatePartition } from "../src/partition.ts";
import type { FieldDefinition, PartitionDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-value-transforms";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** テストで使うスキーマ。kind が値 transform のソースである */
const FIELDS: readonly FieldDefinition[] = [
  { name: "kind", type: "int64", nullable: false },
  { name: "value", type: "int64", nullable: false },
];

/** エンジンの設定を作る。実時刻の起点は 0 に固定する */
function options(): Parameters<typeof EngineRunner.start>[2] {
  return {
    partitionMs: 3_600_000,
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

/**
 * 型では表せない transform の名前を、正規化へ渡して拒否されることを確かめる
 *
 * 名前は文字列として受け取り、`normalizePartition` の実行時の検証だけを対象にする。
 */
function assertUnknownTransformRejected(transform: string): void {
  Reflect.apply(normalizePartition, undefined, [{ column: "kind", transform }]);
}

/** 値 transform のテーブルに 1 バッチを書き、セグメントとストレージを返す */
async function writeValueTable(
  partition: PartitionDefinition,
  kinds: readonly bigint[],
): Promise<{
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
    runner.createTable(TABLE, FIELDS, partition);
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

/** セグメントのパーティションを、識別子に使う名前へ変換する */
function partitionKeyOf(segment: ReturnType<EngineRunner["segments"]>[number]): string {
  if (segment.partitionIdentity !== undefined) {
    return `i64_${segment.partitionIdentity.toString()}`;
  }
  if (segment.partitionBucket !== undefined) {
    return `bucket_${segment.partitionBucket}`;
  }
  if (segment.partitionTruncated !== undefined) {
    const truncated = BigInt.asUintN(64, segment.partitionTruncated).toString(16);
    return `trunc_${truncated.padStart(16, "0")}`;
  }
  if (segment.partitionVoid === true) {
    return "void";
  }
  return String(segment.partitionStartMs);
}

/** エンジンのセグメントを、ストアの snapshot() が返す形にする */
function snapshotOf(storage: MemoryStorage, written: ReturnType<EngineRunner["segments"]>) {
  const segments = written.map((segment) => {
    const partition = partitionKeyOf(segment);
    const info = {
      id: `${segment.table}/${partition}/${segment.sequence}-${segment.lastSequence}`,
      path: segment.path,
      table: segment.table,
      partitionMs: segment.partitionMs,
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
    if (segment.partitionBucket !== undefined) {
      Object.assign(info, { partitionBucket: segment.partitionBucket });
    }
    if (segment.partitionTruncated !== undefined) {
      Object.assign(info, { partitionTruncated: segment.partitionTruncated });
    }
    if (segment.partitionVoid !== undefined) {
      Object.assign(info, { partitionVoid: segment.partitionVoid });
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

test("bucket transform は値ごとのパスでセグメントを書き、partition spec を bucket[N] にする", async () => {
  const partition = { column: "kind", transform: "bucket[16]" } as const;
  const { runner, storage, written } = await writeValueTable(partition, [34n, 0n, 34n, -1n, 100n]);
  try {
    // 34 はハッシュ 2017239379 から bucket 3、0 は 12、-1 は 8、100 は 0 になる
    const sealed = written
      .map((segment) => ({
        path: segment.path,
        bucket: segment.partitionBucket,
        sequence: segment.sequence,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      {
        path: "tables/events/p/bucket_0/000000.parquet",
        bucket: 0,
        sequence: 0n,
      },
      {
        path: "tables/events/p/bucket_12/000000.parquet",
        bucket: 12,
        sequence: 0n,
      },
      {
        path: "tables/events/p/bucket_3/000000.parquet",
        bucket: 3,
        sequence: 0n,
      },
      {
        path: "tables/events/p/bucket_8/000000.parquet",
        bucket: 8,
        sequence: 0n,
      },
    ]);
    for (const segment of written) {
      assert.equal(segment.partitionStartMs, 0);
      assert.isDefined(segment.partitionBucket);
    }

    const snapshot = snapshotOf(storage, written);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: { kind: "int64", value: "int64" },
      partition,
    });
    const record = toIcebergCatalogRecord(built);
    assert.deepEqual(
      record.dataFiles.map((file) => file.relativePath).toSorted(),
      sealed.map((segment) => segment.path).toSorted(),
    );

    // metadata.json の partition spec は、ソースの field ID と bucket[16] になる
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [
      {
        sourceId: 1,
        name: "kind_bucket",
        transform: "bucket[16]",
      },
    ]);
    assert.deepEqual(expectedPartitionSpec(partition, FIELDS), spec);
  } finally {
    await runner.close();
  }
});

test("truncate transform は負の値を切り捨てたパスでセグメントを書き、partition spec を truncate[W] にする", async () => {
  const partition = { column: "kind", transform: "truncate[10]" } as const;
  const { runner, storage, written } = await writeValueTable(partition, [1n, -1n, 10n, -10n, -11n]);
  try {
    const sealed = written
      .map((segment) => ({
        path: segment.path,
        truncated: segment.partitionTruncated,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      {
        path: "tables/events/p/trunc_0000000000000000/000000.parquet",
        truncated: 0n,
      },
      {
        path: "tables/events/p/trunc_000000000000000a/000000.parquet",
        truncated: 10n,
      },
      {
        path: "tables/events/p/trunc_ffffffffffffffec/000000.parquet",
        truncated: -20n,
      },
      {
        path: "tables/events/p/trunc_fffffffffffffff6/000000.parquet",
        truncated: -10n,
      },
    ]);

    const snapshot = snapshotOf(storage, written);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: { kind: "int64", value: "int64" },
      partition,
    });
    const record = toIcebergCatalogRecord(built);
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [
      {
        sourceId: 1,
        name: "kind_trunc",
        transform: "truncate[10]",
      },
    ]);
    assert.deepEqual(expectedPartitionSpec(partition, FIELDS), spec);
  } finally {
    await runner.close();
  }
});

test("void transform はすべての行を 1 つのパーティションへ書き、partition spec を void にする", async () => {
  const partition = { column: "kind", transform: "void" } as const;
  const { runner, storage, written } = await writeValueTable(partition, [-5n, 0n, 7n]);
  try {
    assert.deepEqual(
      written.map((segment) => ({
        path: segment.path,
        void: segment.partitionVoid,
        sequence: segment.sequence,
      })),
      [
        {
          path: "tables/events/p/void/000000.parquet",
          void: true,
          sequence: 0n,
        },
      ],
    );

    const snapshot = snapshotOf(storage, written);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema: { kind: "int64", value: "int64" },
      partition,
    });
    const record = toIcebergCatalogRecord(built);
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [
      {
        sourceId: 1,
        name: "kind_void",
        transform: "void",
      },
    ]);
    assert.deepEqual(expectedPartitionSpec(partition, FIELDS), spec);
  } finally {
    await runner.close();
  }
});

test("値 transform のパーティションを、負の値も含めてパスから復元できる", () => {
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/bucket_3/000000.parquet"), {
    table: "events",
    partitionBucket: 3,
  });
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/bucket_4294967295/000000.parquet"), {
    table: "events",
    partitionBucket: 4_294_967_295,
  });
  assert.deepEqual(
    parseSealedSegmentPath("tables/events/p/trunc_fffffffffffffff6/000000.parquet"),
    { table: "events", partitionTruncated: -10n },
  );
  assert.deepEqual(
    parseSealedSegmentPath("tables/events/p/trunc_8000000000000000/000001.parquet"),
    { table: "events", partitionTruncated: -9_223_372_036_854_775_808n },
  );
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/void/000000.parquet"), {
    table: "events",
    partitionVoid: true,
  });
  for (const invalid of [
    // bucket は先頭に 0 を付けない 10 進数であり、u32 の範囲に収まる
    "tables/events/p/bucket_/000000.parquet",
    "tables/events/p/bucket_00/000000.parquet",
    "tables/events/p/bucket_-1/000000.parquet",
    "tables/events/p/bucket_4294967296/000000.parquet",
    // truncate は 16 桁の小文字 16 進数である
    "tables/events/p/trunc_0/000000.parquet",
    "tables/events/p/trunc_FFFFFFFFFFFFFFFF/000000.parquet",
    // void は完全に一致する場合だけ受け付ける
    "tables/events/p/Void/000000.parquet",
    "tables/events/p/void_/000000.parquet",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(invalid), `不正なパスを受け入れた: ${invalid}`);
  }
});

test("値 transform の指定は、正の整数のパラメータと Int64 のカラムに限る", () => {
  assert.deepEqual(normalizePartition({ column: "kind", transform: "bucket[16]" }), [
    { column: "kind", transform: "bucket[16]" },
  ]);
  assert.deepEqual(normalizePartition({ column: "kind", transform: "truncate[8]" }), [
    { column: "kind", transform: "truncate[8]" },
  ]);
  assert.deepEqual(normalizePartition({ column: "kind", transform: "void" }), [
    { column: "kind", transform: "void" },
  ]);
  assert.equal(partitionFieldName({ column: "kind", transform: "identity" }), "kind");
  assert.equal(partitionFieldName({ column: "kind", transform: "bucket[16]" }), "kind_bucket");
  assert.equal(partitionFieldName({ column: "kind", transform: "truncate[8]" }), "kind_trunc");
  assert.equal(partitionFieldName({ column: "kind", transform: "void" }), "kind_void");

  // パラメータは 1 以上で、先頭に 0 を付けない 10 進数だけを受け付ける
  for (const transform of [
    "bucket[0]",
    "bucket[00]",
    "bucket[016]",
    "bucket[-1]",
    "bucket[1.5]",
    "bucket[4294967296]",
    "truncate[0]",
    "truncate[08]",
    "truncate[2147483648]",
  ]) {
    assert.throws(
      () => {
        assertUnknownTransformRejected(transform);
      },
      /unknown partition transform/u,
      `不正な transform を受け入れた: transform=${transform}`,
    );
  }

  // 値 transform にはソースのカラムが必要であり、Int64 でなければならない。
  // NULL を許容するカラムは受け付ける (NULL の行は NULL パーティションへ送る)
  for (const transform of ["identity", "bucket[16]", "truncate[8]", "void"] as const) {
    assert.throws(
      () => {
        validatePartition({ transform }, FIELDS);
      },
      /requires a source column/u,
      `ソースのカラムが無い指定を受け入れた: transform=${transform}`,
    );
    assert.throws(
      () => {
        validatePartition({ column: "missing", transform }, FIELDS);
      },
      /unknown partition column/u,
      `存在しないカラムを受け入れた: transform=${transform}`,
    );
    assert.throws(
      () => {
        validatePartition({ column: "kind", transform }, [
          { name: "kind", type: "int32", nullable: false },
        ]);
      },
      /must be int64/u,
      `Int64 ではないカラムを受け入れた: transform=${transform}`,
    );
    validatePartition({ column: "kind", transform }, [
      { name: "kind", type: "int64", nullable: true },
    ]);
    validatePartition({ column: "kind", transform }, FIELDS);
  }
});

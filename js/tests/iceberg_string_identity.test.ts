// String の identity transform のパーティションを、実際のエンジンが書いた Parquet から確かめる。
//
// モックを使わず、エンジンに String カラムの値ごとのセグメントを書かせ、そのセグメントから
// Iceberg のメタデータを組み立てる。保存パス、値ごとの連番、復旧、partition spec、
// manifest list の string の境界、カタログとの照合、API の検証を固定する。
//
// manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

// oxlint-disable import/max-dependencies -- 実際のエンジン、Iceberg の組み立て、保存パスの解析をまたいで、string identity の経路を検証するため

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { encodeBase64Url } from "../src/base64url.ts";
import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { expectedPartitionSpec, partitionSpecOfMetadata } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, resolvedSchemaOf } from "../src/iceberg/export.ts";
import { normalizePartition, validatePartition } from "../src/partition.ts";
import type { FieldDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-string-identity";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** テストで使うスキーマ。kind が String の identity transform のソースである */
const FIELDS: readonly FieldDefinition[] = [
  { name: "kind", type: "string", nullable: false },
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
function columnsOf(kinds: readonly string[]) {
  return [
    { type: "string" as const, values: kinds },
    {
      type: "int64" as const,
      values: BigInt64Array.from(kinds, (_kind, index) => BigInt(index) * 10n),
    },
  ];
}

/** String の identity transform のテーブルに 1 バッチを書き、セグメントとストレージを返す */
async function writeStringIdentityTable(kinds: readonly string[]): Promise<{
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
      id: `${segment.table}/${segment.partitionStringIdentity ?? segment.partitionIdentity ?? segment.partitionStartMs}/${segment.sequence}-${segment.lastSequence}`,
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
      if (path === undefined || bytes === undefined) {
        return Promise.reject(new Error(`セグメントのファイルが無い: id=${segment.id}`));
      }
      return Promise.resolve(new File([new Uint8Array(bytes)], path));
    },
    close: () => Promise.resolve(),
  };
}

test("String の identity transform は値ごとのパスと連番でセグメントを書き、partition spec を identity にする", async () => {
  const { runner, storage, written } = await writeStringIdentityTable([
    "abc",
    "",
    "あ",
    "abc",
    "😀",
    "",
  ]);
  try {
    // 値ごとに別のディレクトリへ書き、連番はパーティションごとに 0 から始まる。空文字列は
    // `s_` という名前になり、値そのものはパスに現れない
    const sealed = written
      .map((segment) => ({
        path: segment.path,
        value: segment.partitionStringIdentity,
        sequence: segment.sequence,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      { path: "tables/events/p/s_/000000.parquet", value: "", sequence: 0n },
      { path: "tables/events/p/s_44GC/000000.parquet", value: "あ", sequence: 0n },
      { path: "tables/events/p/s_8J-YgA/000000.parquet", value: "😀", sequence: 0n },
      { path: "tables/events/p/s_YWJj/000000.parquet", value: "abc", sequence: 0n },
    ]);
    for (const segment of written) {
      assert.equal(segment.partitionStartMs, 0);
      assert.isDefined(segment.partitionStringIdentity);
      // Int64 の identity transform の値とは取り違えない
      assert.isUndefined(segment.partitionIdentity);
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

test("Avro の識別子規則を満たさないカラム名でも、partition spec の名前は Avro 安全になる", async () => {
  // 非 ASCII とハイフンを含むカラム名を identity transform のソースにする。partition spec に
  // 書く名前は field ID から作る `_ake_partition_<field-id>` であり、カラム名は使わない
  const fields: readonly FieldDefinition[] = [
    { name: "あ-a", type: "string", nullable: false },
    { name: "value", type: "int64", nullable: false },
  ];
  const partition = { column: "あ-a", transform: "identity" } as const;
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createTable(TABLE, fields, partition);
    assert.equal(runner.append(TABLE, columnsOf(["x"]), 0), "ok");
    await runner.commit();
    const written = runner.segments().filter((segment) => segment.table === TABLE);
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: snapshotOf(storage, written),
      version: 1,
      ...resolvedSchemaOf(fields, runner.fieldIdsOf(TABLE)),
      partition,
    });
    const spec = partitionSpecOfMetadata(toIcebergCatalogRecord(built).metadataBytes);
    assert.deepEqual(spec, [
      { sourceId: 1, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" },
    ]);
    // manifest に書く名前として Avro の識別子規則を満たす
    assert.ok(spec !== undefined, "partition spec を読めない");
    const names = spec.map((field) => field.name);
    for (const name of names) {
      assert.match(name, /^[A-Za-z_][A-Za-z0-9_]*$/u);
    }
  } finally {
    await runner.close();
  }
});

test("String の identity transform の値ごとに、復旧後も連番の続きを使う", async () => {
  const first = await writeStringIdentityTable(["あ", "あ"]);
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
    assert.equal(runner.append(TABLE, columnsOf(["あ"]), 0), "ok");
    await runner.commit();
    const sealed = runner
      .segments()
      .filter((segment) => segment.table === TABLE)
      .map((segment) => ({
        path: segment.path,
        value: segment.partitionStringIdentity,
        sequence: segment.sequence,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(sealed, [
      { path: "tables/events/p/s_44GC/000000.parquet", value: "あ", sequence: 0n },
      { path: "tables/events/p/s_44GC/000001.parquet", value: "あ", sequence: 1n },
    ]);
  } finally {
    await runner.close();
  }
});

test("String の identity transform のパーティションを、空文字列と Unicode も含めてパスから復元できる", () => {
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/s_/000000.parquet"), {
    table: "events",
    partitionStringIdentity: "",
  });
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/s_44GC/000001.parquet"), {
    table: "events",
    partitionStringIdentity: "あ",
  });
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/s_8J-YgA/000000-000002.parquet"), {
    table: "events",
    partitionStringIdentity: "😀",
  });
  for (const invalid of [
    // 標準の base64 の文字
    "tables/events/p/s_ab+c/000000.parquet",
    // パディングは付けない
    "tables/events/p/s_YQ==/000000.parquet",
    // 4 で割って 1 余る長さ
    "tables/events/p/s_A/000000.parquet",
    // UTF-8 として読めないバイト列
    "tables/events/p/s__w/000000.parquet",
    // 書き込み中のセグメントは確定済みではない
    "tables/events/p/s_/000000.parquet.tmp",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(invalid), `不正なパスを受け入れた: ${invalid}`);
  }
});

test("先頭に U+FEFF を持つ string identity のパスから、U+FEFF を保持したまま値を復元できる", () => {
  // U+FEFF は UTF-8 で BOM と同じ EF BB BF のバイト列になるが、string identity の値としては
  // 通常の文字であり、復号で除去してはならない。保存パスは encodeBase64Url で組み立てる。
  for (const value of ["\uFEFF", "a\uFEFF", "\uFEFFabc"]) {
    const path = `tables/events/p/s_${encodeBase64Url(value)}/000000.parquet`;
    assert.deepEqual(parseSealedSegmentPath(path), {
      table: "events",
      partitionStringIdentity: value,
    });
  }
});

test("パーティションの指定は、identity のソースに String も使える", () => {
  assert.deepEqual(normalizePartition(), [{ transform: "hour" }]);
  assert.deepEqual(normalizePartition("day"), [{ transform: "day" }]);
  assert.deepEqual(normalizePartition(PARTITION), [PARTITION]);

  // String の identity transform は受け付ける
  validatePartition(PARTITION, FIELDS);

  // NULL を許容する String のカラムもソースにできる
  validatePartition(PARTITION, [{ name: "kind", type: "string", nullable: true }]);
  // identity transform で扱えない型は受け付けない
  assert.throws(() => {
    validatePartition(PARTITION, [{ name: "kind", type: "binary", nullable: false }]);
  }, /must be int64 or string/u);
  // bucket transform は String のカラムを受け付けない
  assert.throws(() => {
    validatePartition({ column: "kind", transform: "bucket[16]" }, FIELDS);
  }, /must be int64/u);
  // String の identity transform にソースのカラムがなければ受け付けない
  assert.throws(() => {
    validatePartition({ transform: "identity" }, FIELDS);
  }, /requires a source column/u);
});

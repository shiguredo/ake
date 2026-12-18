// 複数フィールドのパーティションを、実際のエンジンが書いた Parquet から確かめる。
//
// モックを使わず、時間 transform と String の identity transform の複合キーで行を書き、
// 保存パス・連番・partition spec・manifest list のフィールドごとの要約・カタログとの照合を
// 固定する。manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import {
  expectedPartitionSpec,
  fieldIdsOfMetadata,
  partitionSpecOfMetadata,
} from "../src/iceberg/catalog_schema.ts";
import { buildIcebergFromFields, resolvedSchemaOf } from "../src/iceberg/export.ts";
import { normalizePartition, validatePartition } from "../src/partition.ts";
import type { FieldDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-composite";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** テストで使うスキーマ。kind が String の identity transform のソースである */
const FIELDS: readonly FieldDefinition[] = [
  { name: "id", type: "int32", nullable: false },
  { name: "kind", type: "string", nullable: false },
];

/** テストで使う、時間 transform と String の identity transform の複合キー */
const PARTITION = [{ transform: "hour" }, { column: "kind", transform: "identity" }] as const;

test("カタログから合成カラムを含めて ID を復元し、不正な ID を新規採番で補わない", () => {
  const user = { name: "kind", id: 42, type: "string", required: true };
  const time = {
    name: "_ake_partition_start",
    id: 512,
    type: "timestamptz",
    required: false,
  };
  const read = (
    fields: readonly unknown[],
    lastColumnId = time.id,
    currentId: number | null = 0,
    formatVersion = 3,
  ) =>
    fieldIdsOfMetadata(
      new TextEncoder().encode(
        JSON.stringify({
          "format-version": formatVersion,
          "current-schema-id": currentId,
          "last-column-id": lastColumnId,
          schemas: [{ "schema-id": 0, type: "struct", fields }],
        }),
      ),
    );
  assert.deepEqual(read([user, time]), {
    fields: [{ name: "kind", id: 42 }],
    partitionColumnId: time.id,
  });
  assert.isUndefined(read([user]));
  assert.isUndefined(read([user, time], time.id, 0, 2));
  // oxlint-disable-next-line unicorn/no-null -- 不正な JSON の null をスキーマ ID 0 と解釈しない
  assert.isUndefined(read([user, time], time.id, null));
  // oxlint-disable-next-line unicorn/no-null -- required に JSON の null が入った場合も拒否する
  assert.isUndefined(read([{ ...user, required: null }, time]));
  assert.isUndefined(read([{ ...user, type: "invalid" }, time]));
  assert.isUndefined(read([user, { ...time, type: "timestamp" }]));
  assert.isUndefined(read([user, { ...time, required: true }]));
  assert.isUndefined(read([time, user]));
  assert.isUndefined(read([user, time], 42));
  assert.isUndefined(read([user, { ...user, id: 7 }, time]));
  for (const id of [0, -1, 1.25, time.id, 2_147_483_448, "42"]) {
    assert.isUndefined(read([{ ...user, id }, time]));
  }
});

/** スキーマの並びと一致しない ID を持つ既存テーブルの登録に使う */
function storedFields(first: number, second: number): readonly FieldDefinition[] {
  return FIELDS.map((field, index) => ({ ...field, id: index === 0 ? first : second }));
}

test("末尾追加で合成カラムの ID を動かさず、既存の最大 ID の次から採番する", async () => {
  const { runner } = await EngineRunner.start(await loadWasm(), new MemoryStorage(), options(), {
    onSegmentFailed: (path) => assert.fail(`セグメントの書き込みに失敗した: ${path}`),
  });
  try {
    // 最大 ID を持つのが合成列の場合と、ユーザー列の場合の両方を検証する。
    runner.createTable("fresh", FIELDS, PARTITION);
    runner.createTable("high_partition", storedFields(1, 2), PARTITION, 512);
    runner.createTable("sparse", storedFields(42, 7), PARTITION, 20);
    for (const [name, first, second, partitionColumnId, next] of [
      ["fresh", 1, 2, 3, 4],
      ["high_partition", 1, 2, 512, 513],
      ["sparse", 42, 7, 20, 43],
    ] as const) {
      runner.alterTable(name, [...FIELDS, { name: "extra", type: "int32", nullable: true }]);
      assert.deepEqual(runner.fieldIdsOf(name), {
        fields: [
          { name: "id", id: first },
          { name: "kind", id: second },
          { name: "extra", id: next },
        ],
        partitionColumnId,
      });
    }
    // 型付きカラムの無い JSON でも payload をスキーマの 1 列として採番する。
    runner.createJsonTable("payload_only", [], "payload", [], [{ transform: "hour" }]);
    assert.deepEqual(runner.fieldIdsOf("payload_only"), {
      fields: [{ name: "payload", id: 1 }],
      partitionColumnId: 2,
    });
    // Wasm の i32 引数や Int32Array に変換すれば有効な ID に丸められる値も拒否する。
    for (const id of [42.5, 2 ** 32 + 42]) {
      assert.throws(() => {
        runner.createTable("bad_partition", FIELDS, PARTITION, id);
      });
      assert.throws(() => {
        runner.createTable("bad_field", [{ name: "i", type: "int32", nullable: false, id }]);
      });
      assert.throws(() => {
        runner.createJsonTable("bad_json", [], "payload", [], [{ transform: "hour" }], [id]);
      });
    }
  } finally {
    await runner.close();
  }
});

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

/** id と kind の並びから、バッチのカラムを作る */
function columnsOf(ids: readonly number[], kinds: readonly string[]) {
  return [
    { type: "int32" as const, values: Int32Array.from(ids) },
    { type: "string" as const, values: kinds },
  ];
}

/** 複合キーで行を書き、書き終えたランナーとストレージを返す */
async function writeCompositeTable(kinds: readonly string[]): Promise<{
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
    const ids = kinds.map((_, index) => index + 1);
    assert.equal(runner.append(TABLE, columnsOf(ids, kinds), 0), "ok");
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

/** manifest list のエントリーの JSON を、配列として読む */
function manifestEntriesOf(manifestJson: string | undefined): readonly unknown[] {
  const parsed: unknown = JSON.parse(manifestJson ?? "[]");
  if (!Array.isArray(parsed)) {
    assert.fail("manifest list のエントリーが配列ではない");
  }
  return parsed;
}

/** 値がオブジェクトであることを確かめて、キーから読める形にする */
function recordOf(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    assert.fail(`${label} がオブジェクトではない`);
  }
  return { ...value };
}

/** manifest list のエントリーから、フィールドごとの要約の配列を読む */
function summariesOf(entry: Record<string, unknown>): readonly unknown[] {
  const summaries: unknown = Reflect.get(entry, "partitionSummaries");
  if (!Array.isArray(summaries)) {
    assert.fail("フィールドごとの要約が配列ではない");
  }
  return summaries;
}

/** エンジンのセグメントを、ストアの snapshot() が返す形にする */
function snapshotOf(storage: MemoryStorage, written: ReturnType<EngineRunner["segments"]>) {
  const segments = written.map((segment) => ({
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
  }));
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

test("複合キーは型付きのコンポーネントを `.` で結合したパスになり、spec は 2 フィールドになる", async () => {
  const { runner, storage, written } = await writeCompositeTable(["a", "b", "a"]);
  try {
    // String の値ごとに別のディレクトリへ書き、時間のコンポーネントには `t` の接頭辞が付く
    assert.deepEqual(
      written.map((segment) => segment.path).toSorted(),
      ["tables/events/p/t0.s_YQ/000000.parquet", "tables/events/p/t0.s_Yg/000000.parquet"],
      "複合キーの保存パスになっていない",
    );
    for (const segment of written) {
      // 時間 transform のコンポーネントを持つため、保持期間の対象になる
      assert.isTrue(segment.partitionIsTime);
      // パーティションのディレクトリ名は、型付きのコンポーネントの結合である
      assert.match(segment.partitionName, /^t[0-9]+\.s_[A-Za-z0-9_-]*$/u);
      assert.equal(segment.partitionStartMs, 0);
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
      written.map((segment) => segment.path).toSorted(),
    );

    // metadata.json の partition spec は、時間 transform と identity transform の 2 フィールド
    // からなり、field ID は 1000 から連番で振られる
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [
      {
        sourceId: FIELDS.length + 1,
        fieldId: 1000,
        name: "_ake_partition_1000",
        transform: "hour",
      },
      { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
    ]);
    assert.deepEqual(expectedPartitionSpec(PARTITION, runner.fieldIdsOf(TABLE)), spec);

    // manifest list のフィールドごとの要約は、フィールドの並び順に 2 つ並ぶ
    const manifestEntries = manifestEntriesOf(record.manifestsJson);
    assert.equal(manifestEntries.length, 1, "manifest list のエントリーの数が違う");
    const summaries = summariesOf(recordOf(manifestEntries[0], "manifest のエントリー"));
    assert.equal(summaries.length, 2, "要約の数がフィールドの数と違う");
    const timeSummary = recordOf(summaries[0], "時間 transform の要約");
    const kindSummary = recordOf(summaries[1], "identity transform の要約");
    assert.equal(Reflect.get(timeSummary, "kind"), "int");
    assert.equal(Reflect.get(timeSummary, "containsNull"), false);
    // 時間 transform の値は、開始時刻を hour にしたものである
    assert.equal(Reflect.get(timeSummary, "minimum"), "0");
    assert.equal(Reflect.get(timeSummary, "maximum"), "0");
    assert.equal(Reflect.get(kindSummary, "kind"), "string");
    assert.equal(Reflect.get(kindSummary, "minimum"), "a");
    assert.equal(Reflect.get(kindSummary, "maximum"), "b");
  } finally {
    await runner.close();
  }
});

test("複合キーのパスは、コンポーネントの数と型を厳密に検証して復元できる", () => {
  // 正しい複合キーのパスは、時間 transform の開始時刻としても値 transform としても
  // 読み取らない。リテンションの判定に使う開始時刻は複合キーには無い
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/t0.s_YWJj/000000.parquet"), {
    table: "events",
  });
  assert.deepEqual(
    parseSealedSegmentPath("tables/events/p/i64_0000000000000001.null/000000-000002.parquet"),
    {
      table: "events",
    },
  );
  for (const invalid of [
    // 複合キーの時間 transform のコンポーネントには、接頭辞が必要である
    "tables/events/p/0.s_YWJj/000000.parquet",
    // 空のコンポーネントを含む名前は受け付けない
    "tables/events/p/t0./000000.parquet",
    "tables/events/p/.t0/000000.parquet",
    "tables/events/p/t0..null/000000.parquet",
    // 単一フィールドの時間 transform に、複合キーの接頭辞は付けない
    "tables/events/p/t0/000000.parquet",
    // 未知のコンポーネントは受け付けない
    "tables/events/p/t0.unknown/000000.parquet",
    // bucket の値は先頭に 0 を付けない
    "tables/events/p/t0.bucket_01/000000.parquet",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(invalid), `不正なパスを受け入れた: ${invalid}`);
  }
});

test("複合キーの指定も、単一の指定と同じように検証する", () => {
  assert.deepEqual(normalizePartition(PARTITION), PARTITION);
  validatePartition(PARTITION, FIELDS);
  // String のカラムは identity transform のソースにできる
  validatePartition([{ transform: "hour" }, { column: "kind", transform: "identity" }], FIELDS);
  // String のカラムは bucket transform のソースにはできない
  assert.throws(() => {
    validatePartition([{ transform: "hour" }, { column: "kind", transform: "bucket[16]" }], FIELDS);
  }, /must be int64/u);
});

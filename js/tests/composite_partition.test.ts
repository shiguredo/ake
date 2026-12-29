// 複数フィールドのパーティションを、実際のエンジンが書いた Parquet から確かめる。
//
// モックを使わず、時間 transform と String の identity transform の複合キーで行を書き、
// 保存パス・連番・partition spec・manifest list のフィールドごとの要約・カタログとの照合を
// 固定する。manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

import { assert, test } from "vite-plus/test";

import type { EngineRunner } from "../src/engine.ts";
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
import { snapshotOf, startTestEngine } from "./helpers/iceberg_records.ts";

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
  const runner = await startTestEngine(new MemoryStorage());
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

test("JSON の field ID の個数は型付きカラムと payload の列数に一致しなければならない", async () => {
  const runner = await startTestEngine(new MemoryStorage());
  const columns = [{ name: "id", key: "id", type: "int64", nullable: false }] as const;
  const partition = [{ transform: "hour" }] as const;
  try {
    // 個々の ID は有効な値にし、Wasm 側で ID の不足と余分な ID の両方を検出させる。
    for (const ids of [[42], [42, 7, 11]]) {
      assert.throws(() => {
        runner.createJsonTable(TABLE, columns, "payload", [], partition, ids, 20);
      }, `json field ids length mismatch: expected=2, actual=${ids.length}`);
    }
    // 正しい数なら同じテーブル名で登録し直せる。合成カラムの ID は配列には含めない。
    runner.createJsonTable(TABLE, columns, "payload", [], partition, [42, 7], 20);
    assert.deepEqual(runner.fieldIdsOf(TABLE), {
      fields: [
        { name: "id", id: 42 },
        { name: "payload", id: 7 },
      ],
      partitionColumnId: 20,
    });
  } finally {
    await runner.close();
  }
});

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
  const runner = await startTestEngine(storage);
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

    const snapshot = snapshotOf(written, storage);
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
  // spec を参照するまで、どのフィールドが取り込み用かは決められない。
  // 単一キーの開始時刻に変換せず、型と順序を保ったまま返す。
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/t0.s_YWJj/000000.parquet"), {
    table: "events",
    components: [{ partitionStartMs: 0n }, { partitionStringIdentity: "abc" }],
  });
  assert.deepEqual(
    parseSealedSegmentPath("tables/events/p/i64_0000000000000001.null/000000-000002.parquet"),
    {
      table: "events",
      components: [{ partitionIdentity: 1n }, { partitionNull: true }],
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
    // 複合キーでも単一キーと同じ値域と、Base64URL の正準な表現だけを受け付ける。
    "tables/events/p/t0.bucket_4294967296/000000.parquet",
    "tables/events/p/t18446744073709551616.null/000000.parquet",
    // パディングを残した非正準な Base64URL は受け付けない
    "tables/events/p/t0.s_A/000000.parquet",
    "tables/events/p/t0.s_QR/000000.parquet",
    // 不正な UTF-8 を含む Base64URL は受け付けない
    "tables/events/p/t0.s__w/000000.parquet",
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

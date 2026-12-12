// 値 transform のソースが NULL の行を、NULL パーティションへ振り分けることを確かめる。
//
// モックを使わず、エンジンに NULL を含むカラムを書かせ、セグメントのパスとエンジンが返す
// パーティションの情報を固定する。保存パス `p/null` の解釈、Iceberg のメタデータの組み立て、
// カタログのレコードとの照合も確かめる。
//
// manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { expectedPartitionSpec, partitionSpecOfMetadata } from "../src/iceberg/catalog_schema.ts";
import { buildIcebergTable } from "../src/iceberg/export.ts";
import type { ColumnData, FieldDefinition, PartitionDefinition, ValueType } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

/** テストで使うストアのディレクトリ名 */
const DIRECTORY = "ake-null-partition";

/** テストで使うテーブルの名前 */
const TABLE = "events";

/** NULL を許容するソースのカラム `kind` と、値を持つ `value` のスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "kind", type: "int64", nullable: true },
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

/** NULL を含む Int64 のカラムを作る。NULL の行の値は 0 として持つ */
function int64Column(kinds: readonly (bigint | undefined)[]): ColumnData {
  const values = BigInt64Array.from(kinds, (kind) => kind ?? 0n);
  const validity = Uint8Array.from(kinds, (kind) => (kind === undefined ? 0 : 1));
  return kinds.some((kind) => kind === undefined)
    ? { type: "int64", values, validity }
    : { type: "int64", values };
}

/** NULL を含む String のカラムを作る。NULL の行の値は空文字列として持つ */
function stringColumn(kinds: readonly (string | undefined)[]): ColumnData {
  const values = kinds.map((kind) => kind ?? "");
  const validity = Uint8Array.from(kinds, (kind) => (kind === undefined ? 0 : 1));
  return kinds.some((kind) => kind === undefined)
    ? { type: "string", values, validity }
    : { type: "string", values };
}

/** 値 transform のテーブルに 1 バッチを書き、セグメントとストレージを返す */
async function writeNullTable(
  fields: readonly FieldDefinition[],
  partition: PartitionDefinition,
  columns: readonly ColumnData[],
): Promise<{
  readonly runner: EngineRunner;
  readonly storage: MemoryStorage;
  readonly written: ReturnType<EngineRunner["segments"]>;
  readonly schema: Readonly<Record<string, ValueType>>;
}> {
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createTable(TABLE, fields, partition);
    assert.equal(runner.append(TABLE, columns, 0), "ok");
    await runner.commit();
  } catch (error) {
    await runner.close();
    throw error;
  }
  const schema: Record<string, ValueType> = {};
  for (const field of fields) {
    schema[field.name] = field.type;
  }
  return {
    runner,
    storage,
    written: runner.segments().filter((segment) => segment.table === TABLE),
    schema,
  };
}

/** セグメントのパーティションを、識別子に使う名前へ変換する */
function partitionKeyOf(segment: ReturnType<EngineRunner["segments"]>[number]): string {
  if (segment.partitionIdentity !== undefined) {
    return `i64_${segment.partitionIdentity.toString()}`;
  }
  if (segment.partitionStringIdentity !== undefined) {
    return segment.path.split("/").at(-2) ?? segment.partitionStringIdentity;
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
  if (segment.partitionNull === true) {
    return "null";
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
    if (segment.partitionStringIdentity !== undefined) {
      Object.assign(info, { partitionStringIdentity: segment.partitionStringIdentity });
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
    if (segment.partitionNull !== undefined) {
      Object.assign(info, { partitionNull: segment.partitionNull });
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

/** 値 transform ごとに、NULL の行だけが `p/null` に入ることを確かめる */
test("値 transform は NULL の行を p/null のパーティションへ書き、ほかの行は transform の結果へ書く", async () => {
  for (const [partition, kind, valuePath] of [
    // 34 の bucket は 3 である
    [{ column: "kind", transform: "bucket[16]" }, 34n, "tables/events/p/bucket_3/000000.parquet"],
    // 20 は幅 10 で切り捨てても 20 のままである
    [
      { column: "kind", transform: "truncate[10]" },
      20n,
      "tables/events/p/trunc_0000000000000014/000000.parquet",
    ],
  ] as const) {
    const { runner, written } = await writeNullTable(FIELDS, partition, [
      int64Column([kind, undefined, kind]),
      { type: "int64", values: BigInt64Array.from([0n, 1n, 2n]) },
    ]);
    try {
      const sealed = written
        .map((segment) => ({ path: segment.path, isNull: segment.partitionNull }))
        .toSorted((left, right) => left.path.localeCompare(right.path));
      assert.deepEqual(
        sealed.map((segment) => segment.path),
        [valuePath, "tables/events/p/null/000000.parquet"].toSorted(),
        `NULL の行のパスが違う: transform=${partition.transform}`,
      );
      // NULL のパーティションだけが partitionNull を持ち、ほかのパーティションは持たない
      const nullSegments = sealed.filter((segment) => segment.isNull === true);
      assert.equal(
        nullSegments.length,
        1,
        `NULL パーティションの数が違う: transform=${partition.transform}`,
      );
      assert.isUndefined(sealed.find((segment) => segment.path !== nullSegments[0]?.path)?.isNull);
    } finally {
      await runner.close();
    }
  }
});

/** String の identity transform でも、NULL の行を `p/null` へ書く */
test("String の identity transform は NULL の行を p/null へ書き、空文字列の行は s_ へ書く", async () => {
  const fields: readonly FieldDefinition[] = [
    { name: "kind", type: "string", nullable: true },
    { name: "value", type: "int64", nullable: false },
  ];
  const { runner, written, storage } = await writeNullTable(
    fields,
    { column: "kind", transform: "identity" },
    [
      stringColumn(["abc", undefined, ""]),
      { type: "int64", values: BigInt64Array.from([0n, 1n, 2n]) },
    ],
  );
  try {
    const sealed = written
      .map((segment) => ({
        path: segment.path,
        string: segment.partitionStringIdentity,
        isNull: segment.partitionNull,
      }))
      .toSorted((left, right) => left.path.localeCompare(right.path));
    assert.deepEqual(
      sealed.map((segment) => segment.path),
      [
        // 空文字列は NULL ではないため、`s_` のパーティションに入る
        "tables/events/p/s_/000000.parquet",
        "tables/events/p/s_YWJj/000000.parquet",
        "tables/events/p/null/000000.parquet",
      ].toSorted(),
    );
    assert.isDefined(sealed.find((segment) => segment.path.includes("/s_/"))?.string);
    assert.equal(
      sealed.filter((segment) => segment.isNull === true).length,
      1,
      "NULL パーティションの数が違う",
    );
    // NULL パーティションのファイルは、パスからも NULL パーティションとして読める
    const nullPath = "tables/events/p/null/000000.parquet";
    assert.deepEqual(parseSealedSegmentPath(nullPath), {
      table: TABLE,
      partitionNull: true,
    });
    assert.isDefined(storage.files.get(nullPath), "NULL パーティションのファイルが無い");
  } finally {
    await runner.close();
  }
});

/** identity transform でも NULL の行を `p/null` へ書き、NULL だけのバッチでもセグメントを作る */
test("identity transform の NULL だけのバッチは、p/null のセグメントを 1 つ作る", async () => {
  const { runner, written } = await writeNullTable(
    FIELDS,
    { column: "kind", transform: "identity" },
    [int64Column([undefined, undefined]), { type: "int64", values: BigInt64Array.from([0n, 1n]) }],
  );
  try {
    assert.deepEqual(
      written.map((segment) => ({
        path: segment.path,
        isNull: segment.partitionNull,
        rows: segment.rows,
      })),
      [
        {
          path: "tables/events/p/null/000000.parquet",
          isNull: true,
          rows: 2n,
        },
      ],
      "NULL だけのバッチで NULL パーティション以外のセグメントができた",
    );
    // NULL パーティションは時間 transform のパーティションではない
    const [segment] = written;
    assert.equal(segment?.partitionStartMs, 0);
    assert.isUndefined(segment?.partitionIdentity);
  } finally {
    await runner.close();
  }
});

/** void transform は NULL の行も含めて、すべての行を `p/void` へ書く */
test("void transform は NULL の行も p/void へ書く", async () => {
  const { runner, written } = await writeNullTable(FIELDS, { column: "kind", transform: "void" }, [
    int64Column([-5n, undefined, 7n]),
    { type: "int64", values: BigInt64Array.from([0n, 1n, 2n]) },
  ]);
  try {
    assert.deepEqual(
      written.map((segment) => ({
        path: segment.path,
        isVoid: segment.partitionVoid,
        isNull: segment.partitionNull,
      })),
      [
        {
          path: "tables/events/p/void/000000.parquet",
          isVoid: true,
          isNull: undefined,
        },
      ],
      "void transform が NULL パーティションを作った",
    );
  } finally {
    await runner.close();
  }
});

/** `p/null` のパスを、NULL パーティションとしてだけ解釈する */
test("p/null のパスだけを NULL パーティションとして解釈する", () => {
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/null/000000.parquet"), {
    table: "events",
    partitionNull: true,
  });
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/null/000000-000002.parquet"), {
    table: "events",
    partitionNull: true,
  });
  for (const invalid of [
    // void transform のパーティションは NULL パーティションではない
    "tables/events/p/Void/000000.parquet",
    "tables/events/p/Null/000000.parquet",
    "tables/events/p/null_/000000.parquet",
    // 書き込み中のセグメントは確定済みではない
    "tables/events/p/null/000000.parquet.tmp",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(invalid), `不正なパスを受け入れた: ${invalid}`);
  }
  // void のパスは void として読む
  assert.deepEqual(parseSealedSegmentPath("tables/events/p/void/000000.parquet"), {
    table: "events",
    partitionVoid: true,
  });
});

/** NULL パーティションを含む Iceberg のメタデータを組み立て、カタログのレコードと照合する */
test("NULL パーティションを含むテーブルのメタデータを組み立て、partition spec を照合できる", async () => {
  const partition = { column: "kind", transform: "identity" } as const;
  const { runner, storage, written, schema } = await writeNullTable(FIELDS, partition, [
    int64Column([1n, undefined, 1n]),
    { type: "int64", values: BigInt64Array.from([0n, 1n, 2n]) },
  ]);
  try {
    const snapshot = snapshotOf(storage, written);
    const built = await buildIcebergTable({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      version: 1,
      schema,
      partition,
    });
    const record = toIcebergCatalogRecord(built);
    assert.deepEqual(
      record.dataFiles.map((file) => file.relativePath).toSorted(),
      [
        "tables/events/p/i64_0000000000000001/000000.parquet",
        "tables/events/p/null/000000.parquet",
      ],
      "NULL パーティションのファイルがカタログのレコードに無い",
    );
    // NULL の行も行数として数える
    assert.equal(
      record.dataFiles.reduce((total, file) => total + BigInt(file.recordCount), 0n),
      3n,
    );
    // partition spec は、ソースのカラムと identity transform になる
    const spec = partitionSpecOfMetadata(record.metadataBytes);
    assert.deepEqual(spec, [{ sourceId: 1, name: "kind", transform: "identity" }]);
    assert.deepEqual(expectedPartitionSpec(partition, FIELDS), spec);
  } finally {
    await runner.close();
  }
});

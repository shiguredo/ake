// エンジン (Wasm) とストレージをつないだ動作を、メモリ上のストレージで確かめる単体テスト。
//
// ここではファイルの配置、起動時の復旧、エラーパス、JSON のテキストの取り込みを確かめる。
// 追加した行がそのまま読み戻せることは engine.prop.ts で、統計情報とブラウザでの動作は
// Playwright の E2E テストで確かめる。

import { readFile } from "node:fs/promises";

import { parquetReadObjects } from "hyparquet";
import { assert, test } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import type { JsonColumnDefinition } from "../src/json.ts";
import type { ColumnData, FieldDefinition, ResolvedFieldDefinition } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import type { EngineOptions } from "../src/wasm.ts";
import { decompressZstd } from "./helpers/zstd.ts";

/** Parquet ファイルの先頭と末尾に置かれる Magic Bytes */
const MAGIC = "PAR1";

/** すべてのデータ型を 1 つずつ持つスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "vad", type: "boolean", nullable: false },
  { name: "sample_rate", type: "int32", nullable: false },
  { name: "sequence", type: "int64", nullable: false },
  { name: "rms", type: "float32", nullable: false },
  { name: "clock_drift", type: "float64", nullable: false },
  { name: "payload", type: "binary", nullable: false },
  { name: "kind", type: "string", nullable: true },
];

/** 上のスキーマに合う 3 行分のデータ */
function columns(): ColumnData[] {
  return [
    { type: "boolean", values: Uint8Array.of(1, 0, 1) },
    { type: "int32", values: Int32Array.of(48_000, 44_100, -1) },
    { type: "int64", values: BigInt64Array.of(1n, 2n, -(2n ** 63n)) },
    { type: "float32", values: Float32Array.of(0.5, Number.NaN, -0) },
    { type: "float64", values: Float64Array.of(1e-6, Number.POSITIVE_INFINITY, 0) },
    { type: "binary", values: [Uint8Array.of(), Uint8Array.of(0, 255), Uint8Array.of(1)] },
    // 2 行目は NULL である。NULL の行の値は保存されない
    { type: "string", values: ["audio", "", "データ"], validity: Uint8Array.of(1, 0, 1) },
  ];
}

/** JSON のテキストから写す、型付きのカラム */
const JSON_COLUMNS: readonly JsonColumnDefinition[] = [
  { name: "event_time", key: "time", type: "timestampRfc3339", nullable: false },
  { name: "sampled_at", key: "ts", type: "timestampUnixMilliseconds", nullable: true },
  { name: "status", key: "status", type: "int64", nullable: true },
];

/**
 * Reader が NULL として返す値
 *
 * Reader (hyparquet) は、NULL の行と Variant の null を、JavaScript の null として返す。
 */
const NULL: unknown = JSON.parse("null");

/** テスト用のエンジンの設定を作る */
function options(partitionStartMs = 0): EngineOptions {
  return {
    // 実時刻の起点を固定し、テストが渡す単調時計は 0 から始める
    initialClock: { wallMs: partitionStartMs, monotonicMs: 0 },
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

/** エンジンを起動する。セグメントの破棄は起きない前提とし、起きたらテストを失敗させる */
async function start(storage: MemoryStorage, partitionStartMs = 0): Promise<EngineRunner> {
  const { runner } = await EngineRunner.start(
    await loadWasm(),
    storage,
    options(partitionStartMs),
    {
      onSegmentFailed: (path) => {
        assert.fail(`セグメントが破棄された: ${path}`);
      },
    },
  );
  return runner;
}

/** バイト列の指定した位置から 4 バイトを ASCII の文字列として読む */
function ascii(bytes: Uint8Array, offset: number): string {
  return new TextDecoder().decode(bytes.subarray(offset, offset + MAGIC.length));
}

test("コミットすると、確定済みの名前を持つ完全な Parquet ファイルだけが残る", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("audio", FIELDS);
  assert.equal(runner.append("audio", columns(), 0), "ok");
  // コミットするまでは、何も書き出されない
  await runner.pump();
  assert.equal(storage.files.size, 0);

  await runner.commit();
  assert.deepEqual([...storage.files.keys()], ["tables/audio/p/0/000000.parquet"]);
  const bytes = storage.files.get("tables/audio/p/0/000000.parquet");
  assert.isDefined(bytes);
  assert.equal(ascii(bytes, 0), MAGIC);
  assert.equal(ascii(bytes, bytes.length - MAGIC.length), MAGIC);

  assert.deepEqual(runner.segments(), [
    {
      path: "tables/audio/p/0/000000.parquet",
      table: "audio",
      partitionStartMs: 0,
      partitionIsTime: true,
      partitionName: "0",
      partitionSpecId: 0,
      sequence: 0n,
      lastSequence: 0n,
      bytes: BigInt(bytes.length),
      rows: 3n,
    },
  ]);
  await runner.close();
});

test("timestamp カラムを書き、Parquet から読み戻せる", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("events", [{ name: "recorded_at", type: "timestamp", nullable: false }]);
  assert.equal(
    runner.append(
      "events",
      [
        {
          type: "timestamp",
          values: BigInt64Array.of(1_700_000_000_123_456n, -1500n),
        },
      ],
      0,
    ),
    "ok",
  );
  await runner.commit();

  const bytes = storage.files.get("tables/events/p/0/000000.parquet");
  assert.isDefined(bytes);
  const rows = await parquetReadObjects({
    file: new Uint8Array(bytes).buffer,
    compressors: { ZSTD: decompressZstd },
  });
  // Reader はマイクロ秒をミリ秒へ切り捨てる。負の値は床方向へ丸まる
  assert.deepEqual(rows, [
    { recorded_at: new Date(1_700_000_000_123), _ake_partition_start: new Date(0) },
    { recorded_at: new Date(-2), _ake_partition_start: new Date(0) },
  ]);
  await runner.close();
});

test("date と time カラムを書き、Parquet から読み戻せる", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("events", [
    { name: "day", type: "date", nullable: false },
    { name: "clock", type: "time", nullable: false },
  ]);
  assert.equal(
    runner.append(
      "events",
      [
        { type: "date", values: Int32Array.of(19_862, -1) },
        { type: "time", values: BigInt64Array.of(45_296_789_123n, 0n) },
      ],
      0,
    ),
    "ok",
  );
  await runner.commit();

  const bytes = storage.files.get("tables/events/p/0/000000.parquet");
  assert.isDefined(bytes);
  const rows = await parquetReadObjects({
    file: new Uint8Array(bytes).buffer,
    compressors: { ZSTD: decompressZstd },
  });
  // Reader は DATE を Date に変換する。TIME は変換せず、マイクロ秒の bigint のまま返す
  assert.deepEqual(rows, [
    {
      day: new Date(19_862 * 86_400_000),
      clock: 45_296_789_123n,
      _ake_partition_start: new Date(0),
    },
    {
      day: new Date(-1 * 86_400_000),
      clock: 0n,
      _ake_partition_start: new Date(0),
    },
  ]);
  await runner.close();
});

test("timestamp カラムを追加する書き直しでは、既定値をマイクロ秒として埋める", async () => {
  const storage = new MemoryStorage();
  const first = await start(storage);
  const id: ResolvedFieldDefinition = { name: "id", type: "int64", nullable: false, id: 1 };
  first.createTable("events", [id]);
  assert.equal(first.append("events", [{ type: "int64", values: BigInt64Array.of(7n) }], 0), "ok");
  await first.commit();
  await first.close();
  const paths = [...storage.files.keys()];

  const recovered = await start(storage);
  recovered.createTable("events", [id]);
  const extended: readonly ResolvedFieldDefinition[] = [
    id,
    { name: "recorded_at", type: "timestamp", nullable: false, id: 3 },
  ];
  // カタログへ公開する前のセグメントなので、行リネージは渡さない
  const lineage = undefined;
  const result = await recovered.rewriteSegments(
    "events",
    paths,
    extended,
    { recorded_at: "1000000" },
    lineage,
  );
  assert.isDefined(result.path);
  const bytes = await storage.read(result.path);
  const rows = await parquetReadObjects({
    file: bytes.buffer,
    compressors: { ZSTD: decompressZstd },
  });
  assert.deepEqual(rows, [
    { id: 7n, recorded_at: new Date(1000), _ake_partition_start: new Date(0) },
  ]);
  await recovered.close();
});

test("date と time カラムを追加する書き直しでは、既定値を日数とマイクロ秒として埋める", async () => {
  const storage = new MemoryStorage();
  const first = await start(storage);
  const id: ResolvedFieldDefinition = { name: "id", type: "int64", nullable: false, id: 1 };
  first.createTable("events", [id]);
  assert.equal(first.append("events", [{ type: "int64", values: BigInt64Array.of(7n) }], 0), "ok");
  await first.commit();
  await first.close();
  const paths = [...storage.files.keys()];

  const recovered = await start(storage);
  recovered.createTable("events", [id]);
  const extended: readonly ResolvedFieldDefinition[] = [
    id,
    { name: "day", type: "date", nullable: false, id: 3 },
    { name: "clock", type: "time", nullable: false, id: 4 },
  ];
  // カタログへ公開する前のセグメントなので、行リネージは渡さない
  const lineage = undefined;
  const result = await recovered.rewriteSegments(
    "events",
    paths,
    extended,
    { day: "19862", clock: "1000000" },
    lineage,
  );
  assert.isDefined(result.path);
  const bytes = await storage.read(result.path);
  const rows = await parquetReadObjects({
    file: bytes.buffer,
    compressors: { ZSTD: decompressZstd },
  });
  assert.deepEqual(rows, [
    {
      id: 7n,
      day: new Date(19_862 * 86_400_000),
      clock: 1_000_000n,
      _ake_partition_start: new Date(0),
    },
  ]);
  await recovered.close();
});

test("単調時計は安全な範囲で進む値だけを受け付ける", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);

  // 非有限の値や安全な整数の範囲を超える値を、時計の進みとして使わない
  assert.throws(() => {
    runner.tick(Number.POSITIVE_INFINITY);
  }, /invalid monotonicMs/u);
  assert.throws(() => {
    runner.tick(Number.NaN);
  }, /invalid monotonicMs/u);
  assert.throws(() => {
    runner.tick(-1);
  }, /invalid monotonicMs/u);
  assert.throws(() => {
    runner.tick(2 ** 53);
  }, /invalid monotonicMs/u);
  // 単調時計は戻せない
  runner.tick(100.9);
  // 同じミリ秒内の値は、小数を切り捨てて扱う
  runner.tick(100.1);
  await runner.pump();
  assert.throws(() => {
    runner.tick(50);
  }, /monotonic time went backwards/u);
  runner.tick(Number.MAX_SAFE_INTEGER);
  await runner.close();
});

test("コミットのたびに連番の異なるセグメントが作られる", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("audio", FIELDS);
  runner.append("audio", columns(), 0);
  await runner.commit();
  runner.append("audio", columns(), 0);
  await runner.commit();
  // 追加がなければ、コミットしてもセグメントは増えない
  await runner.commit();

  assert.deepEqual(
    [...storage.files.keys()],
    ["tables/audio/p/0/000000.parquet", "tables/audio/p/0/000001.parquet"],
  );
  await runner.close();
});

test("起動時に不完全なセグメントを削除し、過去のセグメントを一覧に含める", async () => {
  const storage = new MemoryStorage();
  const first = await start(storage);
  first.createTable("audio", FIELDS);
  first.append("audio", columns(), 0);
  await first.commit();
  await first.close();
  // 異常終了で残った、書き込み途中のセグメントに見立てる
  storage.files.set("tables/audio/p/0/000001.parquet.tmp", Uint8Array.of(1, 2, 3));

  const { runner, deletedIncompleteSegments } = await EngineRunner.start(
    await loadWasm(),
    storage,
    options(),
    {
      onSegmentFailed: (path) => {
        assert.fail(`セグメントが破棄された: ${path}`);
      },
    },
  );
  assert.equal(deletedIncompleteSegments, 1);
  await runner.pump();
  assert.deepEqual([...storage.files.keys()], ["tables/audio/p/0/000000.parquet"]);

  // 過去に書き込まれたセグメントは行数が分からない
  const segments = runner.segments();
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.partitionStartMs, 0);
  assert.isUndefined(segments[0]?.rows);
  await runner.close();
});

test("復旧したセグメントのカラムを改番したり、落としたりする書き直しを拒否する", async () => {
  const storage = new MemoryStorage();
  const first = await start(storage);
  const sequence: ResolvedFieldDefinition = {
    name: "sequence",
    type: "int64",
    nullable: true,
    id: 1,
  };
  const value: ResolvedFieldDefinition = { name: "value", type: "int64", nullable: true, id: 2 };
  first.createTable("events", [sequence, value]);
  first.append(
    "events",
    [
      { type: "int64", values: BigInt64Array.of(1n) },
      { type: "int64", values: BigInt64Array.of(555n) },
    ],
    0,
  );
  await first.commit();
  await first.close();
  const paths = [...storage.files.keys()];
  // カタログへ公開する前のセグメントなので、行リネージは渡さない。
  const lineage = undefined;

  // 登録と書き直しの引数が一致していても、実際の入力の ID と名前を変えてはいけない。
  const swapped = [
    { ...sequence, id: 2 },
    { ...value, id: 1 },
  ];
  const replaced = [sequence, { ...value, name: "extra", id: 3 }];
  for (const [registered, target] of [
    [swapped, swapped],
    [[sequence], replaced],
  ] as const) {
    const recovered = await start(storage);
    recovered.createTable("events", registered);
    recovered.alterTable("events", target);
    assert.match(
      await rejectionMessage(recovered.rewriteSegments("events", paths, target, {}, lineage)),
      /compaction aborted/u,
    );
    assert.deepEqual([...storage.files.keys()], paths);
    await recovered.close();
  }

  // 正しい定義で開き直すと、元の値を保ったまま末尾へ追加できる。
  const recovered = await start(storage);
  recovered.createTable("events", [sequence, value]);
  const extended = [sequence, value, { ...value, name: "extra", id: 4 }];
  const result = await recovered.rewriteSegments("events", paths, extended, {}, lineage);
  assert.isDefined(result.path);
  const bytes = await storage.read(result.path);
  const rows = await parquetReadObjects({
    file: bytes.buffer,
    compressors: { ZSTD: decompressZstd },
  });
  assert.deepEqual(rows, [
    { sequence: 1n, value: 555n, extra: NULL, _ake_partition_start: new Date(0) },
  ]);
  await recovered.close();
});

test("テーブルと来歴を指定した書き直しは、入力をスキップしても失敗として扱う", async () => {
  // 入力ファイルのスキーマが登録済みのスキーマと合わない場合、エンジンは入力を
  // スキップして CompactionFailed を通知する。テーブルと来歴を明示した書き直しでは、
  // スキップされた入力を書き換えずに成功とみなさないよう、失敗として扱う
  const storage = new MemoryStorage();
  const first = await start(storage);
  const fields: readonly ResolvedFieldDefinition[] = [
    { name: "id", type: "int32", nullable: false, id: 1 },
    { name: "value", type: "int64", nullable: false, id: 2 },
  ];
  first.createTable("events", fields);
  for (const value of [10n, 20n]) {
    first.append(
      "events",
      [
        { type: "int32", values: Int32Array.of(1) },
        { type: "int64", values: BigInt64Array.of(value) },
      ],
      0,
    );
    await first.commit();
  }
  await first.close();
  const paths = [...storage.files.keys()].toSorted();
  assert.equal(paths.length, 2);
  const [firstPath, secondPath] = paths;
  assert.isDefined(firstPath);
  assert.isDefined(secondPath);

  // 登録済みのスキーマを、入力ファイルの field ID と合わないものに変えて復旧する
  const recovered = await start(storage);
  const mismatched: readonly ResolvedFieldDefinition[] = [
    { name: "id", type: "int32", nullable: false, id: 1 },
    { name: "value", type: "int64", nullable: false, id: 3 },
  ];
  recovered.createTable("events", mismatched);
  assert.match(
    await rejectionMessage(
      recovered.rewrite(
        ["events"],
        {
          [firstPath]: ["0", "1"],
          [secondPath]: ["1", "2"],
        },
        2,
      ),
    ),
    /compaction aborted/u,
  );
  await recovered.close();
});

test("作っていないテーブルへの追加と、スキーマに合わない追加は例外になる", async () => {
  const runner = await start(new MemoryStorage());
  runner.createTable("audio", FIELDS);
  assert.throws(
    () => {
      runner.append("video", columns(), 0);
    },
    RangeError,
    "unknown table: name=video",
  );
  assert.throws(
    () => {
      runner.append("audio", columns().slice(1), 0);
    },
    Error,
    "column count mismatch: expected=7, actual=6",
  );
  assert.throws(
    () => {
      runner.createTable("audio", FIELDS);
    },
    Error,
    'table already exists: name="audio"',
  );
  await runner.close();
});

test("閉じた後の操作は例外になる", async () => {
  const runner = await start(new MemoryStorage());
  await runner.close();
  assert.throws(
    () => {
      runner.segments();
    },
    Error,
    "store is closed",
  );
});

test("NULL を許容しないカラムに NULL を含む追加と、行数の合わない有効フラグは例外になる", async () => {
  const runner = await start(new MemoryStorage());
  runner.createTable("audio", FIELDS);

  const withNull = columns();
  withNull[2] = {
    type: "int64",
    values: BigInt64Array.of(1n, 2n, 3n),
    validity: Uint8Array.of(1, 0, 1),
  };
  assert.throws(
    () => {
      runner.append("audio", withNull, 0);
    },
    Error,
    "null in a non-nullable column: index=2",
  );

  const shortValidity = columns();
  shortValidity[6] = { type: "string", values: ["a", "b", "c"], validity: Uint8Array.of(1, 0) };
  assert.throws(
    () => {
      runner.append("audio", shortValidity, 0);
    },
    Error,
    "validity length mismatch: expected=3, actual=2",
  );

  // 拒否された追加の後でも、正しい追加は受け付けられる
  assert.equal(runner.append("audio", columns(), 0), "ok");
  await runner.commit();
  assert.deepEqual(runner.segments()[0]?.rows, 3n);
  await runner.close();
});

test("JSON のテキストを行として追加すると、型付きのカラムと VARIANT のカラムに値が入る", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createJsonTable("http_log", JSON_COLUMNS, "payload", [], [{ transform: "hour" }]);
  const result = runner.appendJson(
    "http_log",
    [
      // オフセットつきの時刻は UTC に直る。ミリ秒の小数は、マイクロ秒の桁まで保たれる
      '{"time":"2026-12-01T09:00:00.123+09:00","ts":1796083200123.456,"status":200,"path":"/"}',
      // 行ごとに形が違ってよい。NULL を許容するカラムは、キーがなければ NULL になる
      '{"time":"2026-12-01T00:00:01Z","path":"/データ","big":9007199254740993,"tags":["a",null,true]}',
      // 以下の 3 件は行にできない
      "not json",
      '{"status":500}',
      '{"time":"2026-12-01 00:00:02","status":1}',
      // 行にできないテキストの後のテキストも取り込まれる
      '{"time":"2026-12-01T00:00:03Z","status":null,"nested":{"level":-1}}',
    ],
    0,
  );
  assert.equal(result.status, "ok");
  assert.deepEqual(result.rejected, [
    {
      index: 2,
      reason:
        "invalid json: position=1, message=unexpected char while parsing Null at byte position 1",
    },
    { index: 3, reason: 'json value is missing: column="event_time", key="time"' },
    { index: 4, reason: 'json value is not a valid timestamp: column="event_time", position=8' },
  ]);

  await runner.commit();
  const segments = runner.segments();
  assert.equal(segments.length, 1);
  // 行にできなかったテキストは、行数に含まれない
  assert.equal(segments[0]?.rows, 3n);

  // 独立に実装された Parquet の Reader (hyparquet) で読み戻す
  const bytes = storage.files.get("tables/http_log/p/0/000000.parquet");
  assert.isDefined(bytes);
  const rows: Record<string, unknown>[] = await parquetReadObjects({
    // Reader は ArrayBuffer を受け取るため、ファイルの内容をコピーして渡す
    file: new Uint8Array(bytes).buffer,
    compressors: {
      ZSTD: decompressZstd,
    },
  });
  // Reader は時刻をミリ秒の精度の Date として返すため、ここではミリ秒までを確かめる。
  // マイクロ秒の桁は、ake の Property-Based Testing と E2E テストで確かめている
  assert.deepEqual(rows, [
    {
      event_time: new Date("2026-12-01T00:00:00.123Z"),
      sampled_at: new Date("2026-12-01T00:00:00.123Z"),
      status: 200n,
      _ake_partition_start: new Date(0),
      payload: {
        time: "2026-12-01T09:00:00.123+09:00",
        ts: 1_796_083_200_123.456,
        status: 200,
        path: "/",
      },
    },
    {
      event_time: new Date("2026-12-01T00:00:01.000Z"),
      sampled_at: NULL,
      status: NULL,
      _ake_partition_start: new Date(0),
      payload: {
        time: "2026-12-01T00:00:01Z",
        path: "/データ",
        // 53 bit を超える整数も、丸められずに保存されている
        big: 9_007_199_254_740_993n,
        tags: ["a", NULL, true],
      },
    },
    {
      event_time: new Date("2026-12-01T00:00:03.000Z"),
      sampled_at: NULL,
      status: NULL,
      _ake_partition_start: new Date(0),
      payload: { time: "2026-12-01T00:00:03Z", status: NULL, nested: { level: -1 } },
    },
  ]);
  await runner.close();
});

test("行にできるテキストが 1 件もない追加は、セグメントを作らない", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createJsonTable("http_log", JSON_COLUMNS, "payload", [], [{ transform: "hour" }]);
  const result = runner.appendJson("http_log", ["[]", "{"], 0);
  assert.equal(result.status, "ok");
  assert.deepEqual(
    result.rejected.map((rejected) => rejected.index),
    [0, 1],
  );
  // テキストのない追加も受け付けられる
  assert.deepEqual(runner.appendJson("http_log", [], 0), { status: "ok", rejected: [] });

  await runner.commit();
  assert.equal(storage.files.size, 0);
  assert.deepEqual(runner.segments(), []);
  await runner.close();
});

test("JSON を取り込むテーブルではないテーブルへの JSON の追加は例外になる", async () => {
  const runner = await start(new MemoryStorage());
  runner.createTable("audio", FIELDS);
  runner.createJsonTable("http_log", JSON_COLUMNS, "payload", [], [{ transform: "hour" }]);
  assert.throws(
    () => {
      runner.appendJson("video", ["{}"], 0);
    },
    RangeError,
    "unknown table: name=video",
  );
  assert.throws(
    () => {
      runner.appendJson("audio", ["{}"], 0);
    },
    Error,
    "table does not take json: id=0",
  );
  // カラム名が重複する定義では、テーブルを作れない
  assert.throws(
    () => {
      runner.createJsonTable("broken", JSON_COLUMNS, "status", [], [{ transform: "hour" }]);
    },
    Error,
    'column name is duplicated: name="status"',
  );
  // 作れなかったテーブルの定義は、次に作るテーブルへ持ち越されない
  runner.createJsonTable("payload_only", [], "payload", [], [{ transform: "hour" }]);
  assert.deepEqual(runner.appendJson("payload_only", ["[1]", '"text"'], 0), {
    status: "ok",
    rejected: [],
  });
  await runner.close();
});

/** Promise がリジェクトした理由のメッセージを返す。解決した場合は空文字列を返す */
async function rejectionMessage(promise: Promise<unknown>): Promise<string> {
  try {
    await promise;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
  return "";
}

/** 確定済みのセグメントを Reader で読み、`sequence` のカラムの値の並びにする */
async function readSequences(bytes: Uint8Array): Promise<unknown[]> {
  const rows: Record<string, unknown>[] = await parquetReadObjects({
    // Reader は ArrayBuffer を受け取るため、ファイルの内容をコピーして渡す
    file: new Uint8Array(bytes).buffer,
    compressors: {
      ZSTD: decompressZstd,
    },
  });
  return rows.map((row) => row["sequence"]);
}

test("コンパクションは、隣り合うセグメントを 1 つにまとめ、行をそのまま残す", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("audio", FIELDS);
  for (let count = 0; count < 3; count += 1) {
    assert.equal(runner.append("audio", columns(), 0), "ok");
    await runner.commit();
  }
  assert.equal(storage.files.size, 3);

  assert.deepEqual(await runner.compact(), {
    compacted: 1,
    replaced: 3,
    path: "tables/audio/p/0/000000-000002.parquet",
  });
  // 置き換えた元のセグメントの削除は、完了の後に実行される
  await runner.pump();
  const merged = "tables/audio/p/0/000000-000002.parquet";
  assert.deepEqual([...storage.files.keys()], [merged]);
  const bytes = storage.files.get(merged);
  assert.isDefined(bytes);
  assert.deepEqual(runner.segments(), [
    {
      path: merged,
      table: "audio",
      partitionStartMs: 0,
      partitionIsTime: true,
      partitionName: "0",
      partitionSpecId: 0,
      sequence: 0n,
      lastSequence: 2n,
      bytes: BigInt(bytes.length),
      rows: 9n,
    },
  ]);
  // 行は、元のセグメントの順に、すべて残っている
  const sequences = [1n, 2n, -(2n ** 63n)];
  assert.deepEqual(await readSequences(bytes), [...sequences, ...sequences, ...sequences]);

  // まとめられるセグメントがなければ、何もしない
  assert.deepEqual(await runner.compact(), { compacted: 0, replaced: 0 });
  await runner.close();
});

test("コンパクションの入力が期限切れになっても、残ったパーティションはまとめられる", async () => {
  // テーブルの時間 transform は hour であるため、ウィンドウの幅は 1 時間である
  const hourMs = 3_600_000;
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(
    await loadWasm(),
    storage,
    { ...options(), retention: { maxAgeMs: hourMs } },
    {
      onSegmentFailed: (path) => {
        assert.fail(`セグメントが破棄された: ${path}`);
      },
    },
  );
  runner.createTable("audio", FIELDS);
  for (const nowMs of [0, 0, hourMs, hourMs]) {
    assert.equal(runner.append("audio", columns(), nowMs), "ok");
    await runner.commit();
  }

  // 最初のパーティションをまとめ始め、読み込みの完了を待つ前に時計を進める。
  // 最初のパーティションは期限切れになるが、次のパーティションには保持期間が残っている
  const compacting = runner.compact();
  runner.tick(2 * hourMs);
  assert.deepEqual(await compacting, {
    compacted: 1,
    replaced: 2,
    path: "tables/audio/p/3600000/000000-000001.parquet",
  });
  await runner.pump();
  const kept = "tables/audio/p/3600000/000000-000001.parquet";
  assert.deepEqual(
    runner.segments().map((segment) => segment.path),
    [kept],
  );
  assert.deepEqual([...storage.files.keys()], [kept]);
  await runner.close();
});

test("まとめた後のセグメントは、次に開いたときにも 1 つのセグメントとして見える", async () => {
  const storage = new MemoryStorage();
  const first = await start(storage);
  first.createTable("audio", FIELDS);
  for (let count = 0; count < 2; count += 1) {
    assert.equal(first.append("audio", columns(), 0), "ok");
    await first.commit();
  }
  await first.compact();
  await first.close();

  const second = await start(storage);
  const segments = second.segments();
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.path, "tables/audio/p/0/000000-000001.parquet");
  assert.equal(segments[0]?.sequence, 0n);
  assert.equal(segments[0]?.lastSequence, 1n);
  await second.close();
});

test("元のセグメントを読めないと、コンパクションはリジェクトし、残りのセグメントは変わらない", async () => {
  const storage = new MemoryStorage();
  const runner = await start(storage);
  runner.createTable("audio", FIELDS);
  for (let count = 0; count < 2; count += 1) {
    assert.equal(runner.append("audio", columns(), 0), "ok");
    await runner.commit();
  }
  // 1 つ目のセグメントのファイルを、ストレージから消しておく。読み込みが失敗する
  const kept = "tables/audio/p/0/000001.parquet";
  storage.files.delete("tables/audio/p/0/000000.parquet");
  const before = storage.files.get(kept);

  assert.equal(
    await rejectionMessage(runner.compact()),
    "compaction aborted: the input could not be compacted",
  );
  await runner.pump();
  assert.deepEqual([...storage.files.keys()], [kept]);
  assert.deepEqual(storage.files.get(kept), before);
  assert.equal(runner.segments().length, 2);
  await runner.close();
});

test("設定した数のセグメントがたまると、時刻の通知でコンパクションが始まる", async () => {
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(
    await loadWasm(),
    storage,
    { ...options(), compactionMinSegments: 2 },
    {
      onSegmentFailed: (path) => {
        assert.fail(`セグメントが破棄された: ${path}`);
      },
    },
  );
  runner.createTable("audio", FIELDS);
  for (let count = 0; count < 2; count += 1) {
    assert.equal(runner.append("audio", columns(), 0), "ok");
    await runner.commit();
  }
  assert.equal(storage.files.size, 2);

  runner.tick(1);
  // 進行中のコンパクションの終了を待つ。新しく始めるものはない
  assert.deepEqual(await runner.compact(), {
    compacted: 1,
    replaced: 2,
    path: "tables/audio/p/0/000000-000001.parquet",
  });
  await runner.pump();
  assert.deepEqual([...storage.files.keys()], ["tables/audio/p/0/000000-000001.parquet"]);
  await runner.close();
});

class FailingDeleteStorage extends MemoryStorage {
  failDeletes = true;

  override deleteDirectory(path: string): Promise<void> {
    if (this.failDeletes) {
      return Promise.reject(new Error(`delete failed: ${path}`));
    }
    return super.deleteDirectory(path);
  }
}

test("期限切れデータのドロップに失敗すると通知し、次のティックで再試行する", async () => {
  const storage = new FailingDeleteStorage();
  const failed: string[] = [];
  const dropped: string[] = [];
  const { runner } = await EngineRunner.start(
    await loadWasm(),
    storage,
    { ...options(0), retention: { maxAgeMs: 3_600_000 } },
    {
      onSegmentFailed: (path) => {
        assert.fail(`セグメントが破棄された: ${path}`);
      },
      onPartitionDropFailed: (drop) => {
        failed.push(drop.table);
      },
      onPartitionDropped: (drop) => {
        dropped.push(drop.table);
      },
    },
  );
  runner.createTable("retention", FIELDS);
  assert.equal(runner.append("retention", columns(), 0), "ok");
  await runner.commit();

  // 実時刻を 2 時間進めて、開始時刻 0 のパーティションを期限切れにする
  runner.tick(2 * 3_600_000);
  await runner.pump();
  assert.deepEqual(failed, ["retention"], "ドロップに失敗した通知がない");
  assert.deepEqual(dropped, [], "失敗したドロップが成功として通知されている");

  // 次のティックで再試行する
  storage.failDeletes = false;
  runner.tick(2 * 3_600_000 + 100);
  await runner.pump();
  assert.deepEqual(dropped, ["retention"], "再試行でドロップされていない");
  await runner.close();
});

// Parquet の読み取り API の単体テスト。
//
// エンジンが書いた実際の Parquet ファイルを読み、Footer、列射影、NULL、上限、
// エラーの種類を確かめる。Blob と ArrayBuffer の経路もここで確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import {
  isInvalidParquetError,
  isTooLargeParquetError,
  isUnknownParquetColumnError,
  isUnsupportedParquetColumnError,
  isUnsupportedParquetError,
  numRows,
  readParquetColumns,
  readParquetFooter,
  readParquetVariants,
  timestampToDate,
} from "../src/api/index.ts";
import { decryptParquet, encryptParquet } from "../src/encryption/parquet.ts";
import { EngineRunner } from "../src/engine.ts";
import type { JsonColumnDefinition } from "../src/json.ts";
import type { ColumnData, FieldDefinition } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import { initWasm, wasmParquetFooter } from "../src/wasm.ts";
import type { EngineOptions } from "../src/wasm.ts";

/** 非同期の処理が投げた例外を取り出す */
async function captureRejection(body: () => Promise<unknown>): Promise<unknown> {
  try {
    await body();
    return undefined;
  } catch (error) {
    return error;
  }
}

/** 例外が DOMException であることを確かめて返す */
function asDomException(error: unknown): DOMException {
  if (!(error instanceof DOMException)) {
    throw new TypeError("DOMException を期待した");
  }
  return error;
}

/** 書き込むファイルのスキーマ */
const FIELDS: readonly FieldDefinition[] = [
  { name: "value", type: "int64", nullable: false },
  { name: "label", type: "string", nullable: true },
  { name: "flag", type: "boolean", nullable: false },
  { name: "raw", type: "binary", nullable: false },
  { name: "small", type: "int32", nullable: false },
  { name: "ratio32", type: "float32", nullable: false },
  { name: "ratio64", type: "float64", nullable: false },
];

/** スキーマに合う 3 行分のデータ */
function sampleColumns(): ColumnData[] {
  return [
    { type: "int64", values: BigInt64Array.of(1n, 2n, -(2n ** 63n)) },
    // 2 行目は NULL である。NULL の行の値は保存されない
    { type: "string", values: ["audio", "", "データ"], validity: Uint8Array.of(1, 0, 1) },
    { type: "boolean", values: Uint8Array.of(1, 0, 1) },
    {
      type: "binary",
      values: [Uint8Array.of(), Uint8Array.of(0, 255), Uint8Array.of(1)],
    },
    { type: "int32", values: Int32Array.of(-1, 0, 2_147_483_647) },
    { type: "float32", values: Float32Array.of(0.5, -0, Number.POSITIVE_INFINITY) },
    { type: "float64", values: Float64Array.of(1e-6, Number.NaN, -0) },
  ];
}

/** テスト用のエンジンの設定を作る */
function options(): EngineOptions {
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

/** テストで使う Wasm のインスタンスを準備する */
let wasmInitialization: Promise<void> | undefined;
async function ensureTestWasm(): Promise<void> {
  wasmInitialization ??= (async (): Promise<void> => {
    await initWasm(await loadWasm());
  })();
  await wasmInitialization;
}

/** エンジンで Parquet ファイルを 1 つ書き、そのバイト列を返す */
async function buildFile(groups = 1, batchesPerGroup = 1): Promise<Uint8Array<ArrayBuffer>> {
  const storage = new MemoryStorage();
  const settings = options();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, settings, {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createTable("test", FIELDS);
    // 同じセグメントの中でローグループを分け、辞書を使えるように文字列を繰り返す。
    for (let group = 0; group < groups; group += 1) {
      const time = group * settings.rowGroupIntervalMs;
      for (let batch = 0; batch < batchesPerGroup; batch += 1) {
        assert.equal(runner.append("test", sampleColumns(), time), "ok");
      }
      if (group + 1 < groups) {
        runner.tick(time + settings.rowGroupIntervalMs);
      }
    }
    await runner.commit();
  } finally {
    await runner.close();
  }
  const [path] = storage.files.keys();
  if (path === undefined) {
    assert.fail("Parquet ファイルが書き出されなかった");
  }
  const stored = storage.files.get(path);
  if (stored === undefined) {
    assert.fail(`Parquet ファイルの中身が無い: path=${path}`);
  }
  return new Uint8Array(stored);
}

/** JSON テーブルから、VARIANT と TIMESTAMP を持つファイルを作る */
async function buildJsonFile(): Promise<Uint8Array<ArrayBuffer>> {
  const columns: readonly JsonColumnDefinition[] = [
    { name: "recorded_at", key: "at", type: "timestampRfc3339", nullable: false },
  ];
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
    runner.createJsonTable("events", columns, "payload", [], [{ transform: "hour" }]);
    runner.appendJson("events", ['{"at":"2026-01-02T03:04:05Z","value":1}'], 0);
    await runner.commit();
  } finally {
    await runner.close();
  }
  const [path] = storage.files.keys();
  if (path === undefined) {
    assert.fail("JSON の Parquet ファイルが書き出されなかった");
  }
  const stored = storage.files.get(path);
  if (stored === undefined) {
    assert.fail(`JSON の Parquet ファイルの中身が無い: path=${path}`);
  }
  return new Uint8Array(stored);
}

/** DATE と TIME のカラムを持つ Parquet ファイルを作る */
async function buildDateTimeFile(): Promise<Uint8Array<ArrayBuffer>> {
  const storage = new MemoryStorage();
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  try {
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
  } finally {
    await runner.close();
  }
  const [path] = storage.files.keys();
  if (path === undefined) {
    assert.fail("DATE と TIME の Parquet ファイルが書き出されなかった");
  }
  const stored = storage.files.get(path);
  if (stored === undefined) {
    assert.fail(`DATE と TIME の Parquet ファイルの中身が無い: path=${path}`);
  }
  return new Uint8Array(stored);
}

/**
 * NULL を含む VARIANT のカラムを持つ、テスト用の Parquet ファイルを読む
 *
 * エンジンの JSON テーブルは payload を NULL にできないため、NULL を許容する
 * VARIANT のカラムを ParquetEncoder で書いた固定のファイルを使う。
 */
async function loadVariantFixture(): Promise<Uint8Array<ArrayBuffer>> {
  const bytes = await readFile(new URL("./fixtures/variant_null.parquet", import.meta.url));
  return new Uint8Array(bytes);
}

function generateKey(): Promise<CryptoKey> {
  return crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
}

/** 同じ内容でも毎回違う暗号文になり、復号すると元のファイルに戻る */
test("Parquet のページ、辞書、統計、VARIANT を含む Footer を暗号化できる", async () => {
  const key = await generateKey();
  const multiple = await buildFile(3, 32);
  const footer = await readParquetFooter(multiple);
  assert.equal(footer.rowGroupOffsets.length, 3);
  // 復号で先頭から書き戻しても、後続の辞書やページを壊さないことを確かめる。
  const file = new File([await encryptParquet(multiple, key)], "multiple.parquet");
  assert.deepEqual(await decryptParquet(file, key), multiple);
  // 15 個以上では、Thrift のリストの長さが型と別のバイトに書かれる。
  for (const plain of [await buildFile(), multiple, await buildFile(15), await buildJsonFile()]) {
    const encrypted = await encryptParquet(plain, key);
    assert.equal(new TextDecoder().decode(encrypted.subarray(0, 4)), "PARE");
    assert.equal(new TextDecoder().decode(encrypted.subarray(-4)), "PARE");
    assert.notDeepEqual(encrypted, await encryptParquet(plain, key));
    assert.deepEqual(await decryptParquet(encrypted, key), plain);
  }
});

/** Footer だけでなく各ページも認証する。鍵なしの平文に差し替えられても読まない */
test("誤鍵、平文、切り詰め、ページと Footer の改変を拒否する", async () => {
  const key = await generateKey();
  const other = await generateKey();
  const plain = await buildFile();
  const file = await encryptParquet(plain, key);
  assert.isDefined(await captureRejection(() => decryptParquet(file, other)));
  const firstBody = 8 + new DataView(file.buffer).getUint32(4, true);
  const corrupt = [plain, file.subarray(1), file.subarray(0, -1)];
  for (const position of [4, 8, firstBody + 4, file.length - 9, file.length - 8]) {
    const bytes = file.slice();
    bytes[position] = new DataView(bytes.buffer).getUint8(position) ^ 1;
    corrupt.push(bytes);
  }
  for (const bytes of corrupt) {
    assert.isDefined(await captureRejection(() => decryptParquet(bytes, key)));
  }
});

/** 非同期の処理が、期待した種類の Parquet のエラーになることを確かめる */
async function expectParquetError(
  action: () => Promise<unknown>,
  predicate: (error: unknown) => boolean,
): Promise<boolean> {
  try {
    await action();
    return false;
  } catch (error) {
    return predicate(error);
  }
}

/** 行グループの開始オフセットの先頭を返す。無ければテストを失敗させる */
function firstOffsetOf(offsets: readonly number[]): number {
  const [first] = offsets;
  if (first === undefined) {
    assert.fail("行グループの開始オフセットが無い");
  }
  return first;
}

/** Footer だけを読むと、行数とカラムの定義が返る */
test("Footer から行数とカラムの定義を読める", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const footer = await readParquetFooter(file);
  assert.equal(footer.numRows, 3);
  assert.equal(footer.numRowGroups, 1);
  assert.deepEqual(footer.rowGroupRows, [3]);
  assert.equal(footer.rowGroupOffsets.length, 1);
  assert.isAbove(firstOffsetOf(footer.rowGroupOffsets), 3);
  assert.isAbove(footer.footerBytes, 0);
  assert.deepEqual(
    footer.columns.map((column) => [column.name, column.type, column.nullable]),
    [
      ["value", "int64", false],
      ["label", "string", true],
      ["flag", "boolean", false],
      ["raw", "binary", false],
      ["small", "int32", false],
      ["ratio32", "float32", false],
      ["ratio64", "float64", false],
      // エンジンが書くパーティションのカラムは、ユーザーのカラムの後ろに入る
      ["_ake_partition_start", "timestamp", true],
    ],
  );
  assert.equal(await numRows(file), 3);

  // Blob と ArrayBuffer も受け付ける
  const blobFooter = await readParquetFooter(new Blob([file]));
  assert.equal(blobFooter.numRows, 3);
  const arrayBuffer = new Uint8Array(file).buffer;
  const arrayBufferFooter = await readParquetFooter(arrayBuffer);
  assert.equal(arrayBufferFooter.numRows, 3);
});

/** 指定したカラムだけが、要求した順に返る */
test("指定したカラムだけを射影して読める", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const result = await readParquetColumns(file, {
    columns: ["label", "value", "flag", "raw"],
  });
  assert.equal(result.numRows, 3);
  assert.isFalse(result.truncated);
  assert.deepEqual(
    result.columns.map((column) => [column.name, column.type]),
    [
      ["label", "string"],
      ["value", "int64"],
      ["flag", "boolean"],
      ["raw", "binary"],
    ],
  );
  const [label, value, flag, raw] = result.columns;
  assert.isDefined(label);
  assert.isDefined(value);
  assert.isDefined(flag);
  assert.isDefined(raw);
  assert.deepEqual(label.values, ["audio", "", "データ"]);
  assert.deepEqual(label.validity, Uint8Array.of(1, 0, 1));
  assert.deepEqual(value.values, BigInt64Array.of(1n, 2n, -(2n ** 63n)));
  assert.deepEqual(flag.values, Uint8Array.of(1, 0, 1));
  assert.deepEqual(raw.values, [Uint8Array.of(), Uint8Array.of(0, 255), Uint8Array.of(1)]);
});

/** 数値の型ごとの値が、対応する TypedArray で返る */
test("数値型の列を読める", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const result = await readParquetColumns(file, {
    columns: ["small", "ratio32", "ratio64"],
  });
  const [small, ratio32, ratio64] = result.columns;
  assert.isDefined(small);
  assert.isDefined(ratio32);
  assert.isDefined(ratio64);
  assert.deepEqual(small.values, Int32Array.of(-1, 0, 2_147_483_647));
  assert.deepEqual(ratio32.values, Float32Array.of(0.5, -0, Number.POSITIVE_INFINITY));
  assert.deepEqual(ratio64.values, Float64Array.of(1e-6, Number.NaN, -0));
});

/** DATE と TIME の列が、対応する型と型付き配列で返る */
test("DATE と TIME の列を読める", async () => {
  await ensureTestWasm();
  const file = await buildDateTimeFile();
  const footer = await readParquetFooter(file);
  assert.deepEqual(
    footer.columns.map((column) => [column.name, column.type]),
    [
      ["day", "date"],
      ["clock", "time"],
      ["_ake_partition_start", "timestamp"],
    ],
  );

  const result = await readParquetColumns(file, { columns: ["day", "clock"] });
  const [day, clock] = result.columns;
  assert.isDefined(day);
  assert.isDefined(clock);
  assert.equal(day.type, "date");
  assert.equal(clock.type, "time");
  assert.deepEqual(day.values, Int32Array.of(19_862, -1));
  assert.deepEqual(clock.values, BigInt64Array.of(45_296_789_123n, 0n));
});

/** 列を 1 つも指定しない場合も、行グループの境界で打ち切る */
test("列を指定しない場合も行数の境界が揃う", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const result = await readParquetColumns(file, { columns: [], maxRows: 2 });
  assert.equal(result.numRows, 0);
  assert.isTrue(result.truncated);
  assert.deepEqual(result.columns, []);
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { columns: [], maxBytes: 1 }),
      isTooLargeParquetError,
    ),
  );
});

/** Blob と ArrayBuffer からも、列を読める */
test("Blob と ArrayBuffer から列を読める", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const blobResult = await readParquetColumns(new Blob([file]), { columns: ["value"] });
  assert.equal(blobResult.columns[0]?.type, "int64");
  assert.deepEqual(blobResult.columns[0]?.values, BigInt64Array.of(1n, 2n, -(2n ** 63n)));

  const buffer = file.buffer.slice(file.byteOffset, file.byteOffset + file.byteLength);
  const bufferResult = await readParquetColumns(buffer, { columns: ["value"] });
  assert.equal(bufferResult.columns[0]?.type, "int64");
  assert.deepEqual(bufferResult.columns[0]?.values, BigInt64Array.of(1n, 2n, -(2n ** 63n)));
});

/** columns を省略すると、読める列をすべて読む */
test("columns を省略すると全カラムを読む", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const result = await readParquetColumns(file);
  // ユーザーのカラムに、パーティションのカラムを加えた数になる
  assert.equal(result.columns.length, FIELDS.length + 1);
});

/** signal が中断済みなら、読み取りを開始しない */
test("中断済みの signal では読み取らない", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const error = asDomException(
    await captureRejection(() => readParquetColumns(file, { signal: AbortSignal.abort() })),
  );
  assert.equal(error.name, "AbortError");
});

/** 行数の上限は、行グループの境界で打ち切る */
test("行数の上限で打ち切られる", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  // 1 つの行グループが 3 行なので、2 行の上限では 1 行も読まない
  const result = await readParquetColumns(file, { columns: ["value"], maxRows: 2 });
  assert.equal(result.numRows, 0);
  assert.isTrue(result.truncated);
});

/** 存在しないカラムは、判別可能なエラーになる */
test("存在しないカラムは拒否される", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { columns: ["missing"] }),
      isUnknownParquetColumnError,
    ),
  );
});

/** ページの展開後のサイズが上限を超える場合は拒否される */
test("ページの上限を超えると拒否される", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { columns: ["value"], maxPageBytes: 1 }),
      isTooLargeParquetError,
    ),
  );
});

/** 壊れたファイルは InvalidParquetError になる */
test("壊れたファイルは拒否される", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  const broken = new Uint8Array(file);
  broken[0] = 0;
  assert.isTrue(await expectParquetError(() => readParquetFooter(broken), isInvalidParquetError));
});

/** 読み取りの上限を超えた場合は TooLarge になる */
test("読み取りの上限を超えると拒否される", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  assert.isTrue(
    await expectParquetError(
      () => readParquetFooter(file, { maxFooterBytes: 1 }),
      isTooLargeParquetError,
    ),
  );
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { maxBytes: 1 }),
      isTooLargeParquetError,
    ),
  );
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { columns: ["value"], maxDecodedBytes: 1 }),
      isTooLargeParquetError,
    ),
  );
});

/** wasm32 でも 4 GiB を超えるファイル長を u64 として扱える */
test("4 GiB を超えるファイル長でも Footer の解析に進む", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  // 実ファイルの前に 4 GiB の余白があるものとして、Footer だけを解析する
  const json = wasmParquetFooter(file, 2n ** 32n + BigInt(file.length), 16 * 1024 * 1024);
  assert.include(json, '"numRows":"3"');
});

/** VARIANT は Footer には現れるが、列としては読めない */
test("VARIANT のカラムは明示しない限り読まない", async () => {
  await ensureTestWasm();
  const file = await buildJsonFile();
  const footer = await readParquetFooter(file);
  assert.deepEqual(
    footer.columns.map((column) => [column.name, column.type]),
    [
      ["recorded_at", "timestamp"],
      ["payload", "variant"],
      ["_ake_partition_start", "timestamp"],
    ],
  );

  // 読むカラムを明示すれば、TIMESTAMP は読める
  const result = await readParquetColumns(file, { columns: ["recorded_at"] });
  const [recordedAt] = result.columns;
  assert.isDefined(recordedAt);
  const expectedMicros = BigInt(Date.parse("2026-01-02T03:04:05Z")) * 1000n;
  assert.deepEqual(recordedAt.values, BigInt64Array.of(expectedMicros));
  assert.equal(timestampToDate(expectedMicros).toISOString(), "2026-01-02T03:04:05.000Z");
  assert.equal(timestampToDate(-1n).getTime(), -1);
  assert.equal(timestampToDate(-1500n).getTime(), -2);

  // すべてのカラムを読む場合は、VARIANT を読めないことを明示的に知らせる
  assert.isTrue(
    await expectParquetError(() => readParquetColumns(file), isUnsupportedParquetColumnError),
  );
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(file, { columns: ["payload"] }),
      isUnsupportedParquetColumnError,
    ),
  );
});

/** VARIANT の SQL の NULL と JSON の null を区別できる */
test("VARIANT の NULL と JSON の null を区別できる", async () => {
  await ensureTestWasm();
  const file = await loadVariantFixture();
  const footer = await readParquetFooter(file);
  assert.deepEqual(
    footer.columns.map((column) => [column.name, column.type, column.nullable]),
    [["payload", "variant", true]],
  );
  const result = await readParquetVariants(file, { columns: ["payload"] });
  assert.equal(result.numRows, 3);
  assert.isFalse(result.truncated);
  const [column] = result.columns;
  assert.isDefined(column);
  assert.equal(column.name, "payload");
  assert.equal(column.type, "variant");
  // 行 0 は SQL の NULL、行 1 は JSON の null、行 2 はオブジェクトである。
  // values だけでは行 0 と行 1 はどちらも "null" になるため、validity で区別する
  assert.deepEqual(column.values, ["null", "null", '{"a":1}']);
  assert.deepEqual(column.validity, Uint8Array.of(0, 1, 1));
});

/** 未対応の形式は UnsupportedParquetError として判別できる */
test("未対応の形式は判別できる", async () => {
  await ensureTestWasm();
  const file = await buildFile();
  // 最初のページの種類を DATA_PAGE_V2 (3) に変える。Footer はそのままなので、
  // Footer の読み取りは成功し、列の読み取りだけが未対応として失敗する
  const bytes = new Uint8Array(file);
  bytes[5] = 0x06;
  assert.isTrue(
    await expectParquetError(
      () => readParquetColumns(bytes, { columns: ["value"] }),
      isUnsupportedParquetError,
    ),
  );
});

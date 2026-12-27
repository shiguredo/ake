// 読み取りのフィルタと、統計によるプルーニングを確かめる。

import { assert, test } from "vite-plus/test";

import type { ManifestColumnStatistics } from "../src/iceberg/catalog.ts";
import {
  mayMatchStatistics,
  matchesFilter,
  normalizeFilter,
  validateFilter,
} from "../src/iceberg/filter.ts";

// value は 1 列目だが、ID 1 は別の列に使われている。列の位置で統計を引いてはならない。
const FIELDS = [
  { name: "value", type: "int32", nullable: false, id: 42 },
  { name: "label", type: "string", nullable: false, id: 1 },
  { name: "ratio", type: "float32", nullable: false, id: 43 },
  { name: "count", type: "int64", nullable: false, id: 44 },
] as const;

/** INT32 をリトルエンディアンのバイト列にする */
function int32Bytes(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, value, true);
  return bytes;
}

/** INT64 をリトルエンディアンのバイト列にする */
function int64Bytes(value: bigint): Uint8Array {
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigInt64(0, value, true);
  return bytes;
}

/** 下限と上限を持つ統計を作る */
function statisticsOf(
  lower: number,
  upper: number,
  nullCount = 0n,
  valueCount = 4n,
): ManifestColumnStatistics {
  return {
    columnSizes: new Map(),
    valueCounts: new Map([[42, valueCount]]),
    nullValueCounts: new Map([[42, nullCount]]),
    lowerBounds: new Map([[42, int32Bytes(lower)]]),
    upperBounds: new Map([[42, int32Bytes(upper)]]),
  };
}

/** 文字列カラム (label, field ID 1) の下限と上限を持つ統計を作る */
function stringStatisticsOf(lower: string, upper: string): ManifestColumnStatistics {
  const encoder = new TextEncoder();
  return {
    columnSizes: new Map(),
    valueCounts: new Map([[1, 4n]]),
    nullValueCounts: new Map([[1, 0n]]),
    lowerBounds: new Map([[1, encoder.encode(lower)]]),
    upperBounds: new Map([[1, encoder.encode(upper)]]),
  };
}

/** FLOAT32 をリトルエンディアンのバイト列にする */
function float32Bytes(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setFloat32(0, value, true);
  return bytes;
}

/** float32 カラム (ratio, field ID 43) の下限と上限を持つ統計を作る */
function float32StatisticsOf(lower: number, upper: number): ManifestColumnStatistics {
  return {
    columnSizes: new Map(),
    valueCounts: new Map([[43, 4n]]),
    nullValueCounts: new Map([[43, 0n]]),
    lowerBounds: new Map([[43, float32Bytes(lower)]]),
    upperBounds: new Map([[43, float32Bytes(upper)]]),
  };
}

test("行のフィルタは比較と論理演算を評価する", () => {
  const row = { value: 15, label: "x" };
  assert.equal(matchesFilter(row, { column: "value", op: "eq", value: 15 }), true);
  assert.equal(matchesFilter(row, { column: "value", op: "gt", value: 15 }), false);
  assert.equal(
    matchesFilter(row, {
      and: [
        { column: "value", op: "gte", value: 10 },
        { column: "label", op: "notNull" },
      ],
    }),
    true,
  );
  assert.equal(
    matchesFilter(row, {
      or: [
        { column: "value", op: "lt", value: 0 },
        { column: "value", op: "gt", value: 10 },
      ],
    }),
    true,
  );
  assert.equal(matchesFilter(row, { not: { column: "value", op: "lt", value: 10 } }), true);
  // NULL は比較に一致しない
  assert.equal(matchesFilter({ value: undefined }, { column: "value", op: "eq", value: 1 }), false);
  assert.equal(matchesFilter({ value: undefined }, { column: "value", op: "isNull" }), true);
});

test("NULL との比較と not は三値論理で評価する", () => {
  // NULL の行では、比較が真でも偽でもなく不明 (NULL) になる。
  // NOT は不明を反転しないため、否定した比較にも一致しない
  const row = { value: undefined, label: "x" };
  assert.equal(matchesFilter(row, { column: "value", op: "eq", value: 1 }), false);
  assert.equal(matchesFilter(row, { not: { column: "value", op: "eq", value: 1 } }), false);
  assert.equal(matchesFilter(row, { not: { column: "value", op: "lt", value: 1 } }), false);
  // IS NULL と IS NOT NULL は NULL でも真偽が決まる
  assert.equal(matchesFilter(row, { column: "value", op: "isNull" }), true);
  assert.equal(matchesFilter(row, { column: "value", op: "notNull" }), false);
  assert.equal(matchesFilter(row, { not: { column: "value", op: "isNull" } }), false);
  assert.equal(matchesFilter(row, { not: { column: "value", op: "notNull" } }), true);
  // AND は false があれば false、NULL と true の組は NULL になる
  assert.equal(
    matchesFilter(row, {
      and: [
        { column: "value", op: "eq", value: 1 },
        { column: "label", op: "notNull" },
      ],
    }),
    false,
  );
  assert.equal(
    matchesFilter(row, {
      and: [
        { column: "value", op: "isNull" },
        { column: "label", op: "eq", value: "x" },
      ],
    }),
    true,
  );
  // OR は true があれば true、NULL と false の組は NULL になる
  assert.equal(
    matchesFilter(row, {
      or: [
        { column: "value", op: "eq", value: 1 },
        { column: "label", op: "eq", value: "y" },
      ],
    }),
    false,
  );
  assert.equal(
    matchesFilter(row, {
      or: [
        { column: "value", op: "isNull" },
        { column: "label", op: "eq", value: "y" },
      ],
    }),
    true,
  );
  // 否定した OR も、NULL を含むと一致しない
  assert.equal(
    matchesFilter(row, {
      not: {
        or: [
          { column: "value", op: "eq", value: 1 },
          { column: "label", op: "eq", value: "y" },
        ],
      },
    }),
    false,
  );
});

test("文字列は UTF-16 のコード単位ではなく Unicode コードポイント順で比べる", () => {
  // U+E000 は BMP、U+10000 は BMP 外である。UTF-16 のコード単位では U+10000 の
  // 高位サロゲート (0xD800) が U+E000 より小さいため順序が逆になるが、
  // コードポイント順では U+E000 < U+10000 である
  const bmp = "\uE000";
  const supplementary = "\u{10000}";
  assert.equal(
    matchesFilter({ label: supplementary }, { column: "label", op: "gt", value: bmp }),
    true,
  );
  assert.equal(
    matchesFilter({ label: supplementary }, { column: "label", op: "lt", value: bmp }),
    false,
  );
  assert.equal(
    matchesFilter({ label: bmp }, { column: "label", op: "lt", value: supplementary }),
    true,
  );
  assert.equal(
    matchesFilter({ label: bmp }, { column: "label", op: "gt", value: supplementary }),
    false,
  );
  assert.equal(
    matchesFilter({ label: supplementary }, { column: "label", op: "eq", value: supplementary }),
    true,
  );

  // 統計の下限と上限もコードポイント順で比べる。U+E001 は U+E000 と U+10000 の間にある
  const statistics = stringStatisticsOf(bmp, supplementary);
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "\uE001" }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "\u{10001}" }),
    false,
  );
});

test("NaN の比較は Iceberg の規則に従う", () => {
  // NaN どうしは等しく、大小比較は偽になる
  const nanRow = { ratio: Number.NaN };
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "eq", value: Number.NaN }), true);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "lte", value: Number.NaN }), true);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "gte", value: Number.NaN }), true);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "lt", value: Number.NaN }), false);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "gt", value: Number.NaN }), false);
  // NaN と数値は等しくなく、大小比較は偽になる
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "eq", value: 1 }), false);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "lt", value: 1 }), false);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "lte", value: 1 }), false);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "gt", value: 1 }), false);
  assert.equal(matchesFilter(nanRow, { column: "ratio", op: "gte", value: 1 }), false);
  assert.equal(
    matchesFilter({ ratio: 1 }, { column: "ratio", op: "eq", value: Number.NaN }),
    false,
  );
  // NaN は NULL ではないため、比較が偽になった否定は真になる
  assert.equal(matchesFilter(nanRow, { not: { column: "ratio", op: "lt", value: 1 } }), true);

  // NaN は統計の下限と上限に含まれないため、NaN のフィルタ値から一致の有無を判断しない
  const statistics = float32StatisticsOf(0, 1);
  // eq は NaN の行があれば一致するが、NaN の行の有無は統計から分からない
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "ratio", op: "eq", value: Number.NaN }),
    true,
  );
  // lt と gt は NaN と数値の比較が常に偽になるため、一致する行はない
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "ratio", op: "lt", value: Number.NaN }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "ratio", op: "gt", value: Number.NaN }),
    false,
  );
  // 壊れた統計で下限と上限が NaN でも、一致しないと決めつけない
  const brokenStatistics = float32StatisticsOf(Number.NaN, Number.NaN);
  assert.equal(
    mayMatchStatistics(brokenStatistics, FIELDS, { column: "ratio", op: "lt", value: 5 }),
    true,
  );
});

test("int32・int64 と float32 のフィルタの値を型に合わせて扱う", () => {
  // int32 は 32 bit 符号付き整数だけを受け付ける
  validateFilter(FIELDS, { column: "value", op: "eq", value: -2_147_483_648 });
  validateFilter(FIELDS, { column: "value", op: "eq", value: 2_147_483_647 });
  for (const value of [-2_147_483_649, 2_147_483_648, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => {
      validateFilter(FIELDS, { column: "value", op: "eq", value });
    }, RangeError);
  }
  // 境界値も比較できる
  assert.equal(
    matchesFilter({ value: 2_147_483_647 }, { column: "value", op: "eq", value: 2_147_483_647 }),
    true,
  );
  assert.equal(
    matchesFilter({ value: -2_147_483_648 }, { column: "value", op: "lt", value: -2_147_483_647 }),
    true,
  );
  // int64 は 64 bit 符号付き整数の範囲だけを受け付ける
  validateFilter(FIELDS, { column: "count", op: "eq", value: -(2n ** 63n) });
  validateFilter(FIELDS, { column: "count", op: "eq", value: 2n ** 63n - 1n });
  for (const value of [-(2n ** 63n) - 1n, 2n ** 63n]) {
    assert.throws(() => {
      validateFilter(FIELDS, { column: "count", op: "eq", value });
    }, RangeError);
  }

  // float32 のカラムの値は 32 bit に丸められている。フィルタの値も同じように丸める
  const rounded = Math.fround(0.1);
  assert.notEqual(rounded, 0.1);
  const filter = { column: "ratio", op: "eq", value: 0.1 } as const;
  validateFilter(FIELDS, filter);
  // 丸めないフィルタの値は、32 bit に丸められたカラムの値と等しくならない
  assert.equal(matchesFilter({ ratio: rounded }, filter), false);
  // 正規化すると、32 bit に丸められたカラムの値と等しくなる
  assert.equal(matchesFilter({ ratio: rounded }, normalizeFilter(FIELDS, filter)), true);
  // 統計の判定でも、フィルタの値を 32 bit に丸めてから比べる。
  // 丸めないと、下限と上限が 0.1 の float32 値であるファイルを刈ってしまう
  const statistics = float32StatisticsOf(0.1, 0.1);
  assert.equal(mayMatchStatistics(statistics, FIELDS, filter), true);
});

test("timestamp のフィルタはマイクロ秒の bigint で扱う", () => {
  // SQL では UTC の instant として扱う timestamp も、フィルタでは int64 と同じく
  // 64 bit 符号付き整数のマイクロ秒として比べる
  const fields = [{ name: "recorded_at", type: "timestamp", nullable: false, id: 50 }] as const;
  validateFilter(fields, { column: "recorded_at", op: "eq", value: 1n });
  assert.throws(() => {
    validateFilter(fields, { column: "recorded_at", op: "eq", value: 1 });
  }, RangeError);
  // 統計の境界も 8 バイトのリトルエンディアンで読み、範囲外の値を刈る
  const statistics: ManifestColumnStatistics = {
    columnSizes: new Map(),
    valueCounts: new Map([[50, 2n]]),
    nullValueCounts: new Map([[50, 0n]]),
    lowerBounds: new Map([[50, int64Bytes(1000n)]]),
    upperBounds: new Map([[50, int64Bytes(2000n)]]),
  };
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "recorded_at", op: "eq", value: 1500n }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "recorded_at", op: "gt", value: 2000n }),
    false,
  );
});

test("date は日数の number、time はマイクロ秒の bigint でフィルタと統計を扱う", () => {
  const fields = [
    { name: "day", type: "date", nullable: false, id: 60 },
    { name: "clock", type: "time", nullable: false, id: 61 },
  ] as const;
  validateFilter(fields, { column: "day", op: "eq", value: 19_862 });
  assert.throws(() => {
    validateFilter(fields, { column: "day", op: "eq", value: 1.5 });
  }, RangeError);
  validateFilter(fields, { column: "clock", op: "eq", value: 1n });
  assert.throws(() => {
    validateFilter(fields, { column: "clock", op: "eq", value: 1 });
  }, RangeError);

  // 統計の境界も、date は 4 バイト、time は 8 バイトのリトルエンディアンで読む
  const statistics: ManifestColumnStatistics = {
    columnSizes: new Map(),
    valueCounts: new Map([
      [60, 2n],
      [61, 2n],
    ]),
    nullValueCounts: new Map([
      [60, 0n],
      [61, 0n],
    ]),
    lowerBounds: new Map([
      [60, int32Bytes(0)],
      [61, int64Bytes(0n)],
    ]),
    upperBounds: new Map([
      [60, int32Bytes(1000)],
      [61, int64Bytes(1000n)],
    ]),
  };
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "day", op: "eq", value: 500 }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "day", op: "gt", value: 1000 }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "clock", op: "eq", value: 500n }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, fields, { column: "clock", op: "gt", value: 1000n }),
    false,
  );
});

test("統計から一致しないと分かるファイルは読まない", () => {
  const statistics = statisticsOf(10, 20);
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "value", op: "eq", value: 15 }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "value", op: "eq", value: 30 }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "value", op: "lt", value: 10 }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "value", op: "gt", value: 20 }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "value", op: "gte", value: 20 }),
    true,
  );
});

test("文字列の統計の下限と上限が先頭に U+FEFF を含んでも、一致する値を刈らない", () => {
  // U+FEFF は UTF-8 で EF BB BF の 3 バイトになる。統計の境界を読むときに先頭の
  // U+FEFF を除去してしまうと、下限と上限が実際の値より小さくなり、範囲内にある
  // フィルタの値を範囲外と誤判定して、一致するファイルを読まなくなる。
  const statistics = stringStatisticsOf("\uFEFFa", "\uFEFFz");
  // 下限と上限の間にある値は、ファイルに一致する行がある可能性があるため読む
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "\uFEFFm" }),
    true,
  );
  // 下限と上限に一致する値も読む
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "\uFEFFa" }),
    true,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "\uFEFFz" }),
    true,
  );
  // 範囲外の値は刈る
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "a" }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, { column: "label", op: "eq", value: "z" }),
    false,
  );
});

test("論理演算と NULL の統計を扱う", () => {
  const statistics = statisticsOf(10, 20, 0n, 4n);
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, {
      and: [
        { column: "value", op: "gt", value: 20 },
        { column: "value", op: "lt", value: 10 },
      ],
    }),
    false,
  );
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, {
      or: [
        { column: "value", op: "gt", value: 20 },
        { column: "value", op: "lt", value: 10 },
      ],
    }),
    false,
  );
  // 否定は判断できないため、常に読む
  assert.equal(
    mayMatchStatistics(statistics, FIELDS, {
      not: { column: "value", op: "gt", value: 20 },
    }),
    true,
  );
  assert.equal(mayMatchStatistics(statistics, FIELDS, { column: "value", op: "isNull" }), false);
  assert.equal(mayMatchStatistics(statistics, FIELDS, { column: "value", op: "notNull" }), true);
  // すべて NULL のファイルは、NULL でない値を持たない
  assert.equal(
    mayMatchStatistics(statisticsOf(0, 0, 4n, 4n), FIELDS, {
      column: "value",
      op: "notNull",
    }),
    false,
  );
  // 統計がない場合は読む
  assert.equal(
    mayMatchStatistics(undefined, FIELDS, { column: "value", op: "eq", value: 1 }),
    true,
  );
});

test("不正なフィルタは読み取りの前に拒否する", () => {
  // 統計がないファイルでも、存在しないカラムは拒否する
  assert.throws(() => {
    validateFilter(FIELDS, { column: "missing", op: "eq", value: 1 });
  }, RangeError);
  // カラムの型と違う値も拒否する
  assert.throws(() => {
    validateFilter(FIELDS, { column: "value", op: "eq", value: "x" });
  }, RangeError);
  // and の後段にある不正も、ファイルを刈る前に拒否する
  assert.throws(() => {
    validateFilter(FIELDS, {
      and: [
        { column: "value", op: "eq", value: 1 },
        { column: "missing", op: "eq", value: 1 },
      ],
    });
  }, RangeError);
});

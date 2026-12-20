// 読み取りのフィルタと、統計によるプルーニングを確かめる。

import { assert, test } from "vite-plus/test";

import type { ManifestColumnStatistics } from "../src/iceberg/catalog.ts";
import { mayMatchStatistics, matchesFilter, validateFilter } from "../src/iceberg/filter.ts";

// value は 1 列目だが、ID 1 は別の列に使われている。列の位置で統計を引いてはならない。
const FIELDS = [
  { name: "value", type: "int32", nullable: false, id: 42 },
  { name: "label", type: "string", nullable: false, id: 1 },
] as const;

/** INT32 をリトルエンディアンのバイト列にする */
function int32Bytes(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, value, true);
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

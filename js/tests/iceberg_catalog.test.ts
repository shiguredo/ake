// カタログに保存する統計情報の変換を確かめる単体テスト。
//
// IndexedDB には bigint をそのまま保存できないため、数値は文字列、バイト列は 16 進数に
// して保存する。変換して戻したときに、manifest に書く形へ戻ることを確かめる。

import { assert, test } from "vite-plus/test";

import {
  expiredBeforeFirstPublicationTablesOf,
  fromCatalogStatistics,
  retiredCapacityWindowsOf,
  storedPartitionHistoryOf,
  toCatalogStatistics,
  unverifiedPartitionTablesOf,
  withVersionHint,
} from "../src/iceberg/catalog.ts";
import type { CatalogRecord } from "../src/iceberg/catalog.ts";

test("統計情報を保存する形に変換して戻せる", () => {
  const statistics = {
    columnSizes: new Map([
      [1, 10n],
      [2, 20n],
    ]),
    valueCounts: new Map([[1, 3n]]),
    nullValueCounts: new Map([[2, 1n]]),
    lowerBounds: new Map([[1, Uint8Array.of(0, 255)]]),
    upperBounds: new Map([[2, Uint8Array.of(16, 1)]]),
  };

  // IndexedDB に保存できるよう、数値は文字列、バイト列は 16 進数になる
  const stored = toCatalogStatistics(statistics);
  assert.deepEqual(stored, {
    columnSizes: { "1": "10", "2": "20" },
    valueCounts: { "1": "3" },
    nullValueCounts: { "2": "1" },
    lowerBounds: { "1": "00ff" },
    upperBounds: { "2": "1001" },
  });

  // 戻したときは、field ID をキーにした map とバイト列になる
  const restored = fromCatalogStatistics(stored);
  assert.deepEqual(
    [...restored.columnSizes],
    [
      [1, 10n],
      [2, 20n],
    ],
  );
  assert.deepEqual([...restored.valueCounts], [[1, 3n]]);
  assert.deepEqual([...restored.nullValueCounts], [[2, 1n]]);
  assert.deepEqual([...restored.lowerBounds], [[1, Uint8Array.of(0, 255)]]);
  assert.deepEqual([...restored.upperBounds], [[2, Uint8Array.of(16, 1)]]);
});

test("統計情報が空でも、空の map に戻せる", () => {
  // 古い記録や、値のないファイルでは、保存する統計情報がない
  const restored = fromCatalogStatistics({});
  assert.equal(restored.columnSizes.size, 0);
  assert.equal(restored.valueCounts.size, 0);
  assert.equal(restored.nullValueCounts.size, 0);
  assert.equal(restored.lowerBounds.size, 0);
  assert.equal(restored.upperBounds.size, 0);
});

test("version-hint を持たない古いレコードは、version から hint を補う", () => {
  // hint を記録に持たせる前のレコードを再現する
  // eslint-disable-next-line typescript/no-unsafe-type-assertion -- 古い記録の形を再現するため
  const old = {
    table: "events",
    version: 3,
    tablePath: "opfs://ake/tables/events",
  } as unknown as CatalogRecord;
  const restored = withVersionHint(old);
  assert.equal(restored.versionHintPath, "opfs://ake/tables/events/metadata/version-hint.text");
  assert.equal(restored.versionHint, "3");
});

test("version-hint を持つレコードは、そのまま返す", () => {
  // eslint-disable-next-line typescript/no-unsafe-type-assertion -- 検証に必要な項目だけを持つ記録を渡すため
  const record = {
    table: "events",
    version: 3,
    tablePath: "opfs://ake/tables/events",
    versionHintPath: "opfs://ake/tables/events/metadata/version-hint.text",
    versionHint: "3",
  } as unknown as CatalogRecord;
  assert.equal(withVersionHint(record), record);
});

test("容量で落としたウィンドウの保存値を検証する", () => {
  const missing: unknown = undefined;
  assert.deepEqual(retiredCapacityWindowsOf(missing), []);
  assert.deepEqual(retiredCapacityWindowsOf([{ table: "events", specId: 0, startMs: 1 }]), [
    { table: "events", specId: 0, startMs: 1 },
  ]);
  // 配列でない値は拒否する
  assert.throws(() => {
    retiredCapacityWindowsOf({});
  }, /expected an array/u);
  // 要素がオブジェクトでない値は拒否する
  for (const entry of [undefined, [], "events"]) {
    assert.throws(() => {
      retiredCapacityWindowsOf([entry]);
    }, /expected an object/u);
  }
  // table が文字列でない場合は拒否する
  assert.throws(() => {
    retiredCapacityWindowsOf([{ table: 1, specId: 0, startMs: 0 }]);
  }, /field=table/u);
  // specId が非負の安全な整数でない場合は拒否する
  for (const specId of ["0", -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => {
      retiredCapacityWindowsOf([{ table: "events", specId, startMs: 0 }]);
    }, /field=specId/u);
  }
  // startMs が非負の安全な整数でない場合は拒否する
  for (const startMs of ["0", -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => {
      retiredCapacityWindowsOf([{ table: "events", specId: 0, startMs }]);
    }, /field=startMs/u);
  }
});

test("初回の公開前に保存した spec の履歴を検証して戻す", () => {
  const history = {
    specs: [
      [{ transform: "hour" }],
      [{ transform: "day" }, { column: "region", transform: "identity" }],
    ],
    currentSpecId: 1,
  } as const;
  assert.deepEqual(storedPartitionHistoryOf(history), history);
  // 履歴が空、現在の spec ID が範囲外、未知の transform は復元しない。
  for (const invalid of [
    undefined,
    {},
    { specs: [], currentSpecId: 0 },
    { specs: [[{ transform: "hour" }]], currentSpecId: 1 },
    { specs: [[{ transform: "unknown" }]], currentSpecId: 0 },
    { specs: [[{ transform: "hour", column: 1 }]], currentSpecId: 0 },
  ]) {
    assert.isUndefined(storedPartitionHistoryOf(invalid));
  }
});

test("自動回収から除外したテーブル名を検証して戻す", () => {
  const missing: unknown = undefined;
  assert.deepEqual(unverifiedPartitionTablesOf(missing), []);
  assert.deepEqual(unverifiedPartitionTablesOf(["events"]), ["events"]);
  for (const invalid of [["events", ""], [1], "events", {}]) {
    assert.throws(() => {
      unverifiedPartitionTablesOf(invalid);
    }, /unverified partition histories/u);
  }
});

test("初回公開前に期限切れで除いたテーブル名を検証して戻す", () => {
  const missing: unknown = undefined;
  assert.deepEqual(expiredBeforeFirstPublicationTablesOf(missing), []);
  assert.deepEqual(expiredBeforeFirstPublicationTablesOf(["events"]), ["events"]);
  for (const invalid of [["events", ""], [1], "events", {}]) {
    assert.throws(() => {
      expiredBeforeFirstPublicationTablesOf(invalid);
    }, /expired before first publication/u);
  }
});

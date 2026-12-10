// ake が書いた Parquet から Iceberg のメタデータを組み立て、IndexedDB に置いた
// メタデータと OPFS の File を DuckDB-Wasm の仮想ファイルシステムへ登録して読む。
//
// 実験の範囲は Chromium だけである。Firefox と WebKit の OPFS と File の
// スナップショット性は別途確かめる。

import assert from "node:assert/strict";

import { test } from "./fixtures.ts";
import type { ScenarioResult } from "./iceberg-main.ts";

// 実験は Chromium でだけ確認する。Firefox と WebKit は未検証である
test.skip(({ browserName }) => browserName !== "chromium", "Chromium 以外は未検証");

/** シナリオの結果から、指定した名前のものを取り出す */
function scenarioOf(results: readonly ScenarioResult[], name: string): ScenarioResult {
  const result = results.find((candidate) => candidate.name === name);
  if (result === undefined) {
    assert.fail(`シナリオが見つからない: name=${name}`);
  }
  return result;
}

/** シナリオが成功したことを確かめる */
function assertSucceeded(result: ScenarioResult): void {
  assert.equal(
    result.ok,
    true,
    `シナリオが失敗した: name=${result.name}, error=${result.error ?? ""}`,
  );
}

test("Iceberg の仮想 FS 読み取りを一通り検証する", async ({ page }) => {
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const results = await page.evaluate(() => window.icebergExperiment.runAll());
  const basic = scenarioOf(results, "basic");
  assertSucceeded(basic);
  assert.equal(basic.details["count"], 3);
  assert.equal(basic.details["total"], 8);
  assert.equal(basic.details["dataFiles"], 1);
  assert.equal(basic.details["metadataMatches"], true);
  assert.equal(basic.details["manifestMatches"], true);

  const segments = scenarioOf(results, "multi_segment");
  assertSucceeded(segments);
  assert.equal(segments.details["count"], 6);
  assert.equal(segments.details["ids"], 6);
  assert.equal(segments.details["total"], 28);
  assert.equal(segments.details["dataFiles"], 2);

  const types = scenarioOf(results, "all_types");
  assertSucceeded(types);
  assert.equal(types.details["count"], 2);
  assert.equal(types.details["nonNull"], 1);
  assert.equal(types.details["trueCount"], 1);
  assert.equal(types.details["i32Sum"], "1");
  assert.equal(types.details["i64Sum"], "9007199254740991");
  assert.equal(types.details["f32Sum"], 1);
  assert.equal(types.details["f64Sum"], 6.75);
  assert.equal(types.details["dataBytes"], "5");
  assert.equal(types.details["textLength"], "2");

  const tables = scenarioOf(results, "multi_table");
  assertSucceeded(tables);
  assert.equal(tables.details["eventsCount"], 3);
  assert.equal(tables.details["eventsTotal"], 8);
  assert.equal(tables.details["metricsTotal"], "30");

  const empty = scenarioOf(results, "empty_table");
  assertSucceeded(empty);
  assert.equal(empty.details["count"], 0);
  assert.equal(empty.details["dataFiles"], 0);

  const withoutLease = scenarioOf(results, "compaction_without_lease");
  assertSucceeded(withoutLease);
  assert.equal(withoutLease.details["beforeSegments"], 2);
  assert.equal(withoutLease.details["afterSegments"], 1);
  assert.equal(withoutLease.details["beforeCount"], 6);
  // リースなしで削除すると、登録済みの File は読めなくなる
  assert.equal(withoutLease.details["v1Invalidated"], true);
  assert.match(String(withoutLease.details["v1Error"]), /NotFoundError/u);
  assert.equal(withoutLease.details["v2Count"], 6);
  assert.equal(withoutLease.details["v2Total"], 28);
  assert.equal(withoutLease.details["v2DataFiles"], 1);

  const withLease = scenarioOf(results, "compaction_with_lease");
  assertSucceeded(withLease);
  // 共有ロックを保持している間は、排他ロックを取るコンパクションが待つ
  assert.equal(withLease.details["blockedWhileLeased"], true);
  assert.equal(withLease.details["leasedCount"], 6);
  assert.equal(withLease.details["leasedTotal"], 28);
  assert.equal(withLease.details["compactedAfterRelease"], true);
  assert.equal(withLease.details["afterSegments"], 1);
  assert.equal(withLease.details["v2Count"], 6);
  assert.equal(withLease.details["v2Total"], 28);
  // IndexedDB には v1 と v2 の両方が残る
  assert.equal(withLease.details["v1InCatalog"], true);
  assert.ok(Number(withLease.details["v1CatalogBytes"]) > 0);
  assert.equal(withLease.details["v2Version"], 2);

  const withoutLeaseHistory = scenarioOf(results, "compaction_without_lease");
  assert.equal(withoutLeaseHistory.details["v1InCatalog"], true);
  assert.equal(withoutLeaseHistory.details["v2Version"], 2);

  const gc = scenarioOf(results, "crash_and_gc");
  assertSucceeded(gc);
  // OPFS には 2 セグメントあり、カタログが公開しているのは 1 つだけである
  assert.equal(gc.details["segmentsBeforeGc"], 2);
  assert.equal(gc.details["catalogDataFiles"], 1);
  assert.equal(gc.details["deletedOrphans"], 1);
  assert.equal(gc.details["segmentsAfterGc"], 1);
  assert.equal(gc.details["count"], 3);
  assert.equal(gc.details["total"], 8);

  const precedence = scenarioOf(results, "virtual_fs_precedence");
  assertSucceeded(precedence);
  // 実 OPFS の 3 行ではなく、仮想 FS に登録した 2 行が読まれる
  assert.equal(precedence.details["virtualFsWins"], true);
  assert.equal(precedence.details["count"], 2);

  const large = scenarioOf(results, "large_events");
  assertSucceeded(large);
  assert.equal(large.details["rows"], 1_000_000);
  assert.equal(large.details["icebergCount"], 1_000_000);
  assert.equal(large.details["parquetCount"], 1_000_000);
  assert.equal(large.details["icebergTotal"], 499_500_000);
  assert.equal(large.details["parquetTotal"], 499_500_000);
  assert.equal(large.details["dataFiles"], large.details["segments"]);
  assert.equal(typeof large.details["ingestMs"], "number");
  assert.equal(typeof large.details["registerMs"], "number");

  const format = scenarioOf(results, "format_gaps");
  assertSucceeded(format);
  assert.equal(format.details["partitionFields"], 0);
  assert.equal(format.details["hasNameMapping"], true);
  assert.match(String(format.details["variantError"]), /unsupported column type/u);
});

test("2 つのタブから同じ Iceberg テーブルを読める", async ({ page }) => {
  const directory = `iceberg-shared-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");

    await page.evaluate((name) => window.icebergExperiment.openShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendShared();
    });
    await page.evaluate(() => window.icebergExperiment.commitShared());
    const published = await page.evaluate(() => window.icebergExperiment.publishShared());
    const first = await page.evaluate(() => window.icebergExperiment.queryShared());

    await second.evaluate((name) => window.icebergExperiment.openShared(name), directory);
    const secondResult = await second.evaluate(() => window.icebergExperiment.queryShared());

    assert.equal(published["dataFiles"], 1);
    assert.equal(first["count"], 3);
    assert.equal(first["total"], 8);
    assert.equal(secondResult["count"], 3);
    assert.equal(secondResult["total"], 8);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeShared()).catch(() => {});
    await second.close();
  }
});

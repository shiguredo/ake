// 配布物 (dist) を相手に、公開 API だけで保存と読み取りができることを確かめる。
//
// 低レベル Store、エンジン、OPFS、カタログの直接操作は公開していない。ここでは
// IcebergStore と読み取り専用の Parquet API だけを使う。

import assert from "node:assert/strict";

import type { Page } from "@playwright/test";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** テストページを開き、公開される関数が使えるようになるまで待つ */
async function openPage(page: Page): Promise<void> {
  await page.goto("/public.html");
  await page.waitForFunction(() => "publicAkeTest" in window);
}

test("公開 API で行を保存し、Iceberg と Parquet として読み取れる", async ({ page }) => {
  const directory = storeDirectory("public-api");
  await openPage(page);

  await page.evaluate((options) => window.publicAkeTest.openStore(options), {
    directory,
    partitionMs: 500,
  });
  await page.evaluate(() => window.publicAkeTest.appendRows(0, 3));
  await page.evaluate(() => window.publicAkeTest.commit());

  // 公開されているセグメントは、Iceberg のカタログが参照しているものだけである
  const segments = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(segments.length, 1);
  const [segment] = segments;
  assert.ok(segment !== undefined, "セグメントが無い");
  assert.equal(segment.rows, "3");
  assert.match(
    segment.path,
    /^tables\/samples\/partition_ms=500\/partition_start_ms=\d+\/000000\.parquet$/u,
  );

  // 現在の版は Iceberg v3 で、1 つのデータファイルを参照している
  const metadata = await page.evaluate(() => window.publicAkeTest.metadata());
  assert.equal(metadata.version, 1);
  assert.equal(metadata.formatVersion, 3);
  assert.equal(metadata.dataFiles, 1);

  // 確定済みの Parquet は、公開 API の読み取り専用 API でも読める
  const footer = await page.evaluate(() => window.publicAkeTest.footer());
  assert.equal(footer.numRows, 3);
  assert.equal(footer.columns, 9);

  // 開き直しても、公開されている行は残る
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((options) => window.publicAkeTest.openStore(options), {
    directory,
    partitionMs: 500,
  });
  const reopened = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(reopened.length, 1);
  assert.equal(reopened[0]?.rows, "3");
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((name) => window.publicAkeTest.destroy(name), directory);
});

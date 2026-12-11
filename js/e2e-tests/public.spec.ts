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
    partitionMs: 60_000,
  });
  await page.evaluate(() => window.publicAkeTest.appendRows(0, 1));
  await page.evaluate(() => window.publicAkeTest.commit());
  await page.evaluate(() => window.publicAkeTest.appendRows(1, 2));
  await page.evaluate(() => window.publicAkeTest.commit());

  // 公開されているセグメントは、Iceberg のカタログが参照しているものだけである
  const segments = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(segments.length, 2);
  const [first, second] = segments;
  assert.ok(first !== undefined, "1 つ目のセグメントが無い");
  assert.ok(second !== undefined, "2 つ目のセグメントが無い");
  assert.equal(Number(first.rows) + Number(second.rows), 3);
  assert.match(first.path, /\/0000\d{2}(?:-0000\d{2})?\.parquet$/u);
  assert.match(second.path, /\/0000\d{2}(?:-0000\d{2})?\.parquet$/u);

  // withIcebergSnapshot はコールバックの後にスナップショットを閉じる
  assert.equal(await page.evaluate(() => window.publicAkeTest.scopedSegmentCount()), 2);

  // 現在の版は Iceberg v3 で、2 つのデータファイルを参照している
  const metadata = await page.evaluate(() => window.publicAkeTest.metadata());
  assert.equal(metadata.formatVersion, 3);
  assert.equal(metadata.dataFiles, 2);
  // 保持している版と、版ごとの行数
  const versions = await page.evaluate(() => window.publicAkeTest.versions());
  assert.deepEqual(versions, [1, 2]);
  assert.equal(await page.evaluate(() => window.publicAkeTest.rowsAtVersion(1)), 1);
  assert.equal(await page.evaluate(() => window.publicAkeTest.rowsAtVersion(2)), 3);
  // 2 つのセグメントをまとめ、カタログを新しい版へ切り替える
  const compacted = await page.evaluate(() => window.publicAkeTest.compact());
  assert.equal(compacted.compacted, 1);
  assert.equal(compacted.replaced, 2);
  const compactedMetadata = await page.evaluate(() => window.publicAkeTest.metadata());
  assert.equal(compactedMetadata.version, 3);
  assert.equal(compactedMetadata.dataFiles, 1);

  // 確定済みの Parquet は、公開 API の読み取り専用 API でも読める
  const footer = await page.evaluate(() => window.publicAkeTest.footer());
  assert.equal(footer.numRows, 3);
  // ユーザーのカラム、パーティションのカラム、行リネージの 2 カラム
  assert.equal(footer.columns, 11);

  // 開き直しても、公開されている行は残る
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((options) => window.publicAkeTest.openStore(options), {
    directory,
    partitionMs: 60_000,
  });
  const reopened = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(reopened.length, 1, JSON.stringify(reopened));
  // エンジンの復旧直後は SegmentInfo.rows が未確定のため、Parquet の Footer で行数を確かめる
  const reopenedFooter = await page.evaluate(() => window.publicAkeTest.footer());
  assert.equal(reopenedFooter.numRows, 3);
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((name) => window.publicAkeTest.destroy(name), directory);
});

test("公開 API で削除した行を読み取りから除外する", async ({ page }) => {
  const directory = storeDirectory("public-delete");
  await openPage(page);

  await page.evaluate((options) => window.publicAkeTest.openStore(options), {
    directory,
    partitionMs: 60_000,
  });
  await page.evaluate(() => window.publicAkeTest.appendRows(1, 5));
  await page.evaluate(() => window.publicAkeTest.commit());

  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 2, 3, 4, 5]);
  assert.equal(await page.evaluate(() => window.publicAkeTest.deleteRows([2, 4])), 2);
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 3, 5]);

  // 開き直しても、カタログの削除ベクターが読み取りに適用される
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((options) => window.publicAkeTest.openStore(options), {
    directory,
    partitionMs: 60_000,
  });
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 3, 5]);
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((name) => window.publicAkeTest.destroy(name), directory);
});

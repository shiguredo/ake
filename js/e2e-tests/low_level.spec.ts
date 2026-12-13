// 低レベル API でパーティション、コンパクション、期限切れドロップを制御する。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** 条件が満たされるのを待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 15_000;

/** 条件を確かめ直す間隔 (ミリ秒) */
const WAIT_INTERVAL_MS = 100;

/** テストページを開き、公開される関数が使えるようになるまで待つ */
async function openPage(page: Page): Promise<void> {
  await page.goto("/index.html");
  await page.waitForFunction(() => "akeTest" in window);
}

/** 条件を満たす値が得られるまで待つ */
async function waitUntil<Value>(
  description: string,
  read: () => Promise<Value>,
  isReady: (value: Value) => boolean,
): Promise<Value> {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  for (;;) {
    const value = await read();
    if (isReady(value)) {
      return value;
    }
    if (Date.now() >= deadline) {
      assert.fail(`${description}を待ったが、時間内に満たされなかった: ${JSON.stringify(value)}`);
    }
    await sleep(WAIT_INTERVAL_MS);
  }
}

test("低レベル API でパス、コンパクション、期限切れドロップを制御できる", async ({ page }) => {
  const directory = storeDirectory("low-level");
  await openPage(page);
  // テーブルの時間 transform は hour であるため、保持期間も 1 時間にする
  const hourMs = 3_600_000;
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    initialClock: { wallMs: 0, monotonicMs: 0 },
    retention: { maxAgeMs: hourMs },
  });

  await page.evaluate(() => window.akeTest.appendLowLevelRows(2));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  const first = await page.evaluate(() => window.akeTest.snapshotLowLevel());
  assert.equal(first.length, 1);
  assert.equal(first[0]?.path, "tables/low/p/0/000000.parquet");
  assert.equal(first[0]?.partitionStartMs, "0");
  assert.equal(first[0]?.rows, "2");

  await page.evaluate(() => window.akeTest.appendLowLevelRows(2));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  const beforeCompaction = await page.evaluate(() => window.akeTest.snapshotLowLevel());
  assert.equal(beforeCompaction.length, 2);
  assert.deepEqual(await page.evaluate(() => window.akeTest.compactLowLevel()), {
    compacted: 1,
    replaced: 2,
  });
  const merged = await page.evaluate(() => window.akeTest.snapshotLowLevel());
  assert.equal(merged.length, 1);
  assert.equal(merged[0]?.path, "tables/low/p/0/000000-000001.parquet");
  assert.equal(merged[0]?.rows, "4");

  const initialPath = merged[0]?.path ?? "";
  await page.evaluate((ms) => window.akeTest.tickLowLevel(ms), 2 * hourMs);
  const result = await waitUntil(
    "低レベル API の期限切れドロップ",
    async () => {
      const drops = await page.evaluate(() => window.akeTest.dropsLowLevel());
      const files = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
      return { drops, files };
    },
    ({ drops, files }) => drops.length > 0 && !files.some((file) => file.path === initialPath),
  );
  assert.ok(
    result.drops.some((drop) => drop.table === "low" && drop.partitionStartMs === "0"),
    `低レベル API のドロップ通知がない: ${JSON.stringify(result.drops)}`,
  );

  await page.evaluate(() => window.akeTest.closeLowLevel());
});

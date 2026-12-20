// 低レベル API でパーティション、コンパクション、期限切れドロップを制御する。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import type { PartitionDefinition } from "../src/partition.ts";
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

test("共有しているエンジンに別の partition spec の履歴で登録しようとすると拒否する", async ({
  page,
}) => {
  // 現在の spec が同じでも、履歴が違う登録は古いデータの spec ID を説明できない。
  // ワーカーは履歴全体を照合し、拒否した後にエンジンの履歴を巻き戻さない
  const directory = storeDirectory("worker-history");
  const history = [
    [{ transform: "hour" }],
    [{ transform: "day" }],
  ] as const satisfies readonly (readonly PartitionDefinition[])[];
  const shorterHistory = [
    [{ transform: "day" }],
  ] as const satisfies readonly (readonly PartitionDefinition[])[];
  await openPage(page);
  const second = await page.context().newPage();
  try {
    await openPage(second);
    await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
    await second.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
    // 1 つ目のタブが [hour, day] の履歴で登録する
    const first = await page.evaluate(
      ({ partitions, defaultSpecId }) =>
        window.akeTest.registerHistoryTable(partitions, defaultSpecId, false),
      { partitions: history, defaultSpecId: 1 },
    );
    assert.equal(first, "", "1 つ目のタブが履歴付きでテーブルを登録できない");
    // 現在の spec (day) は同じでも、履歴が短い登録は拒否する
    const mismatch = await second.evaluate(
      ({ partitions, defaultSpecId }) =>
        window.akeTest.registerHistoryTable(partitions, defaultSpecId, false),
      { partitions: shorterHistory, defaultSpecId: 0 },
    );
    assert.equal(
      mismatch,
      "StorePartitionSpecMismatchError",
      `現在の spec が同じでも履歴が違う登録を拒否していない: ${mismatch}`,
    );
    // スキーマを広げる登録でも、履歴が違えばエンジンを変更せずに拒否する
    const extendedMismatch = await second.evaluate(
      ({ partitions, defaultSpecId }) =>
        window.akeTest.registerHistoryTable(partitions, defaultSpecId, true),
      { partitions: shorterHistory, defaultSpecId: 0 },
    );
    assert.equal(
      extendedMismatch,
      "StorePartitionSpecMismatchError",
      `履歴が違うスキーマ拡張の登録を拒否していない: ${extendedMismatch}`,
    );
    // 拒否の後も、正しい履歴とスキーマ拡張の登録ができる。拒否した登録で履歴が
    // 巻き戻っていれば、正しい履歴の登録が失敗する
    const correct = await second.evaluate(
      ({ partitions, defaultSpecId }) =>
        window.akeTest.registerHistoryTable(partitions, defaultSpecId, true),
      { partitions: history, defaultSpecId: 1 },
    );
    assert.equal(correct, "", "拒否の後に正しい履歴で登録できない");
  } finally {
    await second.evaluate(() => window.akeTest.closeStore()).catch(() => {});
    await page.evaluate(() => window.akeTest.closeStore()).catch(() => {});
    await second.close();
  }
});

test("別のタブから同時に書き換えを依頼しても、それぞれのテーブルの結果を受け取る", async ({
  page,
}) => {
  // ワーカーが書き換えの依頼を直列化しないと、後から来た依頼が進行中の書き換えの
  // 結果を自分の結果として受け取り、依頼したテーブルを書き換えていないのに成功と
  // みなしてしまう
  const directory = storeDirectory("worker-rewrite");
  await openPage(page);
  const second = await page.context().newPage();
  try {
    await openPage(second);
    await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
    // 2 つのテーブルに、同じパーティションのセグメントを 4 つずつ作る
    for (const table of ["table_a", "table_b"]) {
      for (let index = 0; index < 4; index += 1) {
        await page.evaluate(
          ({ name, start }) => window.akeTest.appendSampleRows(name, start, 1, false),
          { name: table, start: index },
        );
        await page.evaluate(() => window.akeTest.commit());
      }
    }
    await second.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
    // 別のタブから、別のテーブルを同時に書き換える
    const [resultA, resultB] = await Promise.all([
      page.evaluate(() => window.akeTest.rewriteStoreTables(["table_a"])),
      second.evaluate(() => window.akeTest.rewriteStoreTables(["table_b"])),
    ]);
    assert.equal(resultA.compacted, 1, "table_a の書き換えが行われていない");
    assert.equal(resultB.compacted, 1, "table_b の書き換えが行われていない");
    assert.ok(
      resultA.path?.startsWith("tables/table_a/") === true,
      `table_a の書き換え結果が別のテーブルを指している: ${String(resultA.path)}`,
    );
    assert.ok(
      resultB.path?.startsWith("tables/table_b/") === true,
      `table_b の書き換え結果が別のテーブルを指している: ${String(resultB.path)}`,
    );
  } finally {
    await second.evaluate(() => window.akeTest.closeStore()).catch(() => {});
    await page.evaluate(() => window.akeTest.closeStore()).catch(() => {});
    await second.close();
  }
});

test("ワーカーが失敗したとき、開いているスナップショットの読み取りリースを解放する", async ({
  page,
}) => {
  // ワーカーとの接続が切れると、タブは保持していたスナップショットの一覧を解放できない。
  // 読み取りリースを残すと、別のタブのコンパクションと削除がページを閉じるまで待ち続ける
  const directory = storeDirectory("worker-terminate");
  await openPage(page);
  try {
    await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
    await page.evaluate(() => window.akeTest.appendSampleRows("lease_table", 0, 1, false));
    await page.evaluate(() => window.akeTest.commit());
    // スナップショットを開いたままにし、読み取りリースが共有ロックを保持していることを確かめる
    assert.equal(await page.evaluate(() => window.akeTest.holdSnapshot()), 1);
    assert.equal(
      await page.evaluate((name) => window.akeTest.snapshotLockAvailable(name), directory),
      false,
      "スナップショットの読み取りリースが共有ロックを保持していない",
    );
    // テスト専用の入口で、ワーカーとの接続が失われたときの後始末を走らせる
    await page.evaluate(() => {
      window.akeTest.terminateStore();
    });
    const available = await waitUntil(
      "スナップショットの読み取りリースの解放",
      () => page.evaluate((name) => window.akeTest.snapshotLockAvailable(name), directory),
      (value) => value,
    );
    assert.equal(available, true, "ワーカーの失敗後も読み取りリースが残っている");
  } finally {
    await page.evaluate(() => window.akeTest.closeStore()).catch(() => {});
  }
});

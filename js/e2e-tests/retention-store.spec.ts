// 実エンジンのリテンションを、Store の公開 API から検証する。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import type { QueryRow } from "./api.ts";
import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** 保持期間 (ミリ秒) */
const MAX_AGE_MS = 500;

/** 条件が満たされるのを待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 15_000;

/** 条件が満たされたかを確かめ直す間隔 (ミリ秒) */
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

test("Store のリテンションで期限切れデータがドロップされる", async ({ page }) => {
  const directory = storeDirectory("store-retention");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: MAX_AGE_MS },
  });
  await page.evaluate((table) => {
    window.akeTest.appendSampleRows(table, 0, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1, "確定済みのセグメントが 1 つではない");
  const initialFiles = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
  const initialPath = initialFiles.find((file) => file.path.endsWith(".parquet"))?.path ?? "";
  assert.match(
    initialPath,
    /^tables\/samples\/partition_ms=500\/partition_start_ms=\d+\/000000\.parquet$/u,
    `Hive 形式のパスではない: path=${initialPath}`,
  );

  const result = await waitUntil(
    "期限切れパーティションの削除",
    async () => {
      const removals = await page.evaluate(() => window.akeTest.retentionDrops());
      const files = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
      return { removals, files };
    },
    ({ removals, files }) =>
      removals.length > 0 && !files.some((file) => file.path === initialPath),
  );
  assert.ok(
    result.removals.some((removed) => removed.table === "samples" && removed.segments === 1),
    `期限切れパーティションの通知がない: ${JSON.stringify(result.removals)}`,
  );

  // droppedBeforeMs は、ドロップしたパーティションの終了時刻である
  const removed = result.removals.find((candidate) => candidate.table === "samples");
  const partitionStartMs = Number(
    /partition_start_ms=(?<start>\d+)\//u.exec(initialPath)?.groups?.["start"],
  );
  assert.equal(
    removed?.droppedBeforeMs,
    partitionStartMs + 500,
    "droppedBeforeMs がパーティションの終了時刻と違う",
  );

  await page.evaluate(() => window.akeTest.closeStore());
});

test("起動時にドロップ待ちの期限切れデータの概要を返す", async ({ page }) => {
  const directory = storeDirectory("store-retention-startup");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: MAX_AGE_MS },
    tickIntervalMs: 60_000,
  });
  await page.evaluate(() => {
    window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate(() => window.akeTest.closeStore());

  // 保持期間を十分に過ぎるまで待ってから開き直す
  await sleep(MAX_AGE_MS * 3);

  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: MAX_AGE_MS },
  });
  const drops = await page.evaluate(() => window.akeTest.startupDrops());
  assert.equal(drops.partitions, 1, "起動時にドロップ待ちのパーティション数が違う");
  assert.equal(drops.segments, 1, "起動時にドロップ待ちのセグメント数が違う");
  assert.ok(BigInt(drops.bytes) > 0n, "起動時にドロップ待ちのバイト数が 0 である");
  await page.evaluate(() => window.akeTest.closeStore());
});

test("保持期間が短すぎる設定ではストアを開けない", async ({ page }) => {
  await openPage(page);
  const directory = storeDirectory("store-retention-invalid");
  await assert.rejects(
    page.evaluate((options) => window.akeTest.openStore(options), {
      directory,
      retention: { maxAgeMs: 100 },
    }),
    /invalid retention maxAgeMs/u,
  );
});

test("実エンジンが書いた Hive パーティションを DuckDB-Wasm で読める", async ({ page }) => {
  const directory = storeDirectory("store-retention-duckdb");
  const partitionMs = 500;
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    // このテストでは期限切れを起こさず、Hive 形式の読み取りだけを確かめる
    retention: { maxAgeMs: 86_400_000 },
    // 2 つのパーティションにまたがるデータを作るため、ティックの間隔を短くする
    tickIntervalMs: 100,
  });
  await page.evaluate((table) => {
    window.akeTest.appendSampleRows(table, 0, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  // パーティションの境界をまたいでから、2 つ目のパーティションへ追加する
  await sleep(700);
  await page.evaluate((table) => {
    window.akeTest.appendSampleRows(table, 10, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  const sql = `SELECT CAST(partition_ms AS BIGINT) AS partition_ms,
                      CAST(partition_start_ms AS BIGINT) AS partition_start_ms,
                      count(*) AS rows
               FROM t
               GROUP BY 1, 2
               ORDER BY 2`;
  const query = (glob: boolean): Promise<readonly QueryRow[]> =>
    page.evaluate((options) => window.akeTest.queryHive(options), {
      directory,
      table: "samples",
      sql,
      glob,
    });

  // ファイルの一覧を渡す場合と、glob を渡す場合の両方で、パーティションの値が読める
  for (const glob of [false, true]) {
    const rows = await query(glob);
    const label = `glob=${String(glob)}`;
    assert.ok(rows.length >= 2, `パーティションごとの行がない: ${label}`);
    let total = 0;
    const starts: number[] = [];
    for (const row of rows) {
      assert.equal(Number(row["partition_ms"]), partitionMs, `partition_ms が違う: ${label}`);
      const start = Number(row["partition_start_ms"]);
      assert.equal(
        start % partitionMs,
        0,
        `partition_start_ms が整列していない: ${label}, value=${String(start)}`,
      );
      starts.push(start);
      total += Number(row["rows"]);
    }
    assert.equal(total, 20, `行数が違う: ${label}`);
    assert.equal(
      new Set(starts).size,
      starts.length,
      `パーティションの開始時刻が重複している: ${label}`,
    );
  }

  // 高レベル API が返す開始時刻が、DuckDB が読んだ値と一致する
  const readRows = await query(false);
  const readStarts = readRows.map((row) => Number(row["partition_start_ms"]));
  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.deepEqual(
    segments
      .map((segment) => Number(segment.partitionStartMs))
      .toSorted((left, right) => left - right),
    readStarts,
    "高レベル API のパーティション開始時刻が DuckDB の値と違う",
  );

  await page.evaluate(() => window.akeTest.closeStore());
});

test("リテンションの maxAge は開き直すたびに変えられる", async ({ page }) => {
  const directory = storeDirectory("store-retention-max-age");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: 1000 },
  });
  await page.evaluate(() => window.akeTest.closeStore());
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: 2000 },
  });
  await page.evaluate(() => window.akeTest.closeStore());
});

test("複数タブで共有しているストアでもリテンションのドロップが通知される", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("store-retention-multi-tab");
  const second = await context.newPage();
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: MAX_AGE_MS },
  });
  await page.evaluate(() => {
    window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  // 2 つ目のタブを先に接続しないと、ドロップの通知を取り逃す
  await openPage(second);
  await second.evaluate(
    (name) => window.akeTest.openStore({ directory: name, partitionMs: 500 }),
    directory,
  );
  await page.evaluate(() => window.akeTest.commit());

  const removals = await waitUntil(
    "2 つのタブでの期限切れドロップ",
    async () => {
      const [first, other] = await Promise.all([
        page.evaluate(() => window.akeTest.retentionDrops()),
        second.evaluate(() => window.akeTest.retentionDrops()),
      ]);
      return { first, other };
    },
    ({ first, other }) => first.length > 0 && other.length > 0,
  );
  assert.ok(removals.first.some((removed) => removed.table === "samples"));
  assert.ok(removals.other.some((removed) => removed.table === "samples"));
  await second.evaluate(() => window.akeTest.closeStore());
  await page.evaluate(() => window.akeTest.closeStore());
});

test("9 テーブルが期限切れになっても、8 個ずつドロップが進む", async ({ page }) => {
  const directory = storeDirectory("store-retention-scale");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: MAX_AGE_MS },
  });
  await page.evaluate(() => {
    for (let index = 0; index < 9; index += 1) {
      window.akeTest.appendSampleRows(`samples_${index}`, 0, 1, false);
    }
  });
  await page.evaluate(() => window.akeTest.commit());
  const removals = await waitUntil(
    "9 テーブルの期限切れドロップ",
    () => page.evaluate(() => window.akeTest.retentionDrops()),
    (drops) => drops.length >= 9,
  );
  assert.equal(removals.length, 9, "ドロップの通知数がテーブル数と一致しない");
  await page.evaluate(() => window.akeTest.closeStore());
});
test("テーブルごとのリテンションがストア全体の設定より短い場合は優先される", async ({ page }) => {
  const directory = storeDirectory("store-retention-table");
  await openPage(page);
  // ストア全体の保持期間は指定せず、パーティション幅だけをテスト用に短くする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    partitionMs: 500,
  });
  await page.evaluate(() => {
    window.akeTest.appendSampleRowsWithRetention("short", 0, 1, false, 500);
    window.akeTest.appendSampleRowsWithRetention("long", 0, 1, false, 3_600_000);
  });
  await page.evaluate(() => window.akeTest.commit());
  const drops = await waitUntil(
    "テーブルごとの期限切れドロップ",
    () => page.evaluate(() => window.akeTest.retentionDrops()),
    (removals) => removals.some((removed) => removed.table === "short"),
  );
  assert.ok(
    drops.every((removed) => removed.table === "short"),
    "長い保持期間のテーブルがドロップされた",
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("同じ名前のテーブルに違うリテンションを指定すると拒否される", async ({ page }) => {
  const directory = storeDirectory("store-retention-conflict");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  const error = await page.evaluate(() => {
    window.akeTest.appendSampleRowsWithRetention("t", 0, 1, false, 3_600_000);
    let result: string | undefined;
    try {
      window.akeTest.appendSampleRowsWithRetention("t", 0, 1, false, 7_200_000);
    } catch (error_) {
      result = error_ instanceof Error ? error_.message : String(error_);
    }
    return result;
  });
  assert.ok(
    error !== undefined && error.includes("table retention conflicts"),
    `違うリテンションが拒否されていない: ${String(error)}`,
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブの table() も、エンジンの実効値を上限に検証される", async ({ page, context }) => {
  const directory = storeDirectory("store-retention-tabs");
  await openPage(page);
  // 1 つ目のタブが保持期間 500 ms でエンジンを起動する
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: 500 },
  });
  // 2 つ目のタブはリテンションを省略する。エンジンの実効値は 500 ms のままである
  const second = await context.newPage();
  await openPage(second);
  // partitionMs はエンジンの起動時に決まり、タブ間で一致していなければならない
  await second.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    partitionMs: 500,
  });
  const error = await second.evaluate(() => {
    let result: string | undefined;
    try {
      window.akeTest.appendSampleRowsWithRetention("long", 0, 1, false, 3_600_000);
    } catch (error_) {
      result = error_ instanceof Error ? error_.message : String(error_);
    }
    return result;
  });
  assert.ok(
    error !== undefined && error.includes("store retention 500"),
    `2 つ目のタブの上限検証が効いていない: ${String(error)}`,
  );
  await second.evaluate(() => window.akeTest.closeStore());
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブで同じテーブルを違うリテンションで作ると、以後の行は捨てられ、正しい定義で作り直せる", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("store-retention-conflict");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate(() => {
    window.akeTest.appendSampleRowsWithRetention("t", 0, 1, true, 3_600_000);
  });
  await page.evaluate(() => window.akeTest.commit());

  const second = await context.newPage();
  await openPage(second);
  await second.evaluate((options) => window.akeTest.openStore(options), { directory });
  // 同じスキーマでリテンションだけ違うため、2 つ目のタブの作成は失敗する
  await second.evaluate(() => {
    window.akeTest.appendSampleRowsWithRetention("t", 0, 1, true, 7_200_000);
  });
  // 作成に失敗した後も、appendBatch の行は既存テーブルへ保存されない
  const dropped = await waitUntil(
    "作成失敗後の appendBatch が捨てられること",
    () => second.evaluate(() => window.akeTest.droppedRows()),
    (rows) => rows > 0,
  );
  assert.ok(dropped > 0);
  const errors = await waitUntil(
    "作成の失敗が onTableError で通知されること",
    () => second.evaluate(() => window.akeTest.tableErrors()),
    (list) => list.some((failed) => failed.name === "t"),
  );
  assert.ok(errors.length > 0);
  // 正しい定義で作り直すと、行を追加できる
  await second.evaluate(() => {
    window.akeTest.appendSampleRowsWithRetention("t", 0, 1, true, 3_600_000);
  });
  await second.evaluate(() => window.akeTest.commit());
  const segments = await second.evaluate(() => window.akeTest.snapshot());
  assert.ok(segments.length > 0, "正しい定義で作り直して行を保存できていない");
  await second.evaluate(() => window.akeTest.closeStore());
  await page.evaluate(() => window.akeTest.closeStore());
});
test("低レベル API の時計注入だけでリテンションを確認できる", async ({ page }) => {
  const directory = storeDirectory("store-retention-clock");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    partitionMs: 1000,
    initialWallMs: 0,
    retentionMaxAgeMs: 1000,
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  // 実時間を待たず、時計を 2000 ms まで進めるだけでドロップされる
  await page.evaluate(() => window.akeTest.tickLowLevel(2000, 2000));
  const drops = await page.evaluate(() => window.akeTest.dropsLowLevel());
  assert.ok(
    drops.some((dropped) => dropped.table === "low"),
    "低レベル API でドロップされていない",
  );
  await page.evaluate(() => window.akeTest.closeLowLevel());
});
test("低レベル API のドロップに失敗すると通知され、次のティックで再試行される", async ({
  page,
}) => {
  const directory = storeDirectory("store-retention-failure");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    partitionMs: 1000,
    initialWallMs: 0,
    retentionMaxAgeMs: 1000,
    failDeleteDirectory: true,
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  await page.evaluate(() => window.akeTest.tickLowLevel(2000, 2000));
  const failures = await page.evaluate(() => window.akeTest.failuresLowLevel());
  assert.ok(
    failures.some((failed) => failed.table === "low"),
    "ドロップに失敗したことが通知されていない",
  );
  // 失敗を止めてもう一度ティックすると、再試行で成功する
  await page.evaluate(() => {
    window.akeTest.setLowLevelFailDeleteDirectory(false);
  });
  await page.evaluate(() => window.akeTest.tickLowLevel(3000, 3000));
  const drops = await page.evaluate(() => window.akeTest.dropsLowLevel());
  assert.ok(
    drops.some((dropped) => dropped.table === "low"),
    "再試行でドロップされていない",
  );
  await page.evaluate(() => window.akeTest.closeLowLevel());
});
test("低レベル API の同期失敗はセグメントの失敗として通知される", async ({ page }) => {
  const directory = storeDirectory("store-sync-failure");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    partitionMs: 1000,
    initialWallMs: 0,
    retentionMaxAgeMs: 1000,
    failSync: true,
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(async () => {
    try {
      await window.akeTest.commitLowLevel();
    } catch {
      // セグメントの失敗はコミットの失敗として返る
    }
  });
  const failures = await page.evaluate(() => window.akeTest.segmentFailuresLowLevel());
  const [failure] = failures;
  assert.ok(failure !== undefined, "セグメントの失敗が通知されていない");
  assert.ok(failure.path.endsWith(".tmp"), "失敗したパスが .tmp ではない");
  await page.evaluate(() => window.akeTest.closeLowLevel());
});

test("低レベル API の名前変更失敗はセグメントの失敗として通知される", async ({ page }) => {
  const directory = storeDirectory("store-rename-failure");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    partitionMs: 1000,
    initialWallMs: 0,
    retentionMaxAgeMs: 1000,
    failRename: true,
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(async () => {
    try {
      await window.akeTest.commitLowLevel();
    } catch {
      // セグメントの失敗はコミットの失敗として返る
    }
  });
  const failures = await page.evaluate(() => window.akeTest.segmentFailuresLowLevel());
  const [failure] = failures;
  assert.ok(failure !== undefined, "セグメントの失敗が通知されていない");
  assert.ok(failure.path.endsWith(".tmp"), "失敗したパスが .tmp ではない");
  await page.evaluate(() => window.akeTest.closeLowLevel());
});

test("JSON テーブルにもテーブルごとのリテンションを指定できる", async ({ page }) => {
  const directory = storeDirectory("store-retention-json");
  await openPage(page);
  // ストア全体のリテンションは指定せず、テーブルごとの設定だけでドロップする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    partitionMs: 500,
  });
  await page.evaluate(() => {
    window.akeTest.appendJsonTextsWithRetention(
      "events",
      ['{"time":"2026-12-05T00:00:00Z","message":"hello"}'],
      500,
    );
  });
  await page.evaluate(() => window.akeTest.commit());
  const drops = await waitUntil(
    "JSON テーブルの期限切れドロップ",
    () => page.evaluate(() => window.akeTest.retentionDrops()),
    (removals) => removals.some((removed) => removed.table === "events"),
  );
  assert.ok(
    drops.some((removed) => removed.table === "events"),
    `JSON テーブルがドロップされていない: ${JSON.stringify(drops)}`,
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブが違うストアのリテンションを明示すると拒否される", async ({ page, context }) => {
  const directory = storeDirectory("store-ret-tab-conflict");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: 500 },
  });
  const second = await context.newPage();
  await openPage(second);
  const error = await second.evaluate(
    async (options) => {
      try {
        await window.akeTest.openStore(options);
        return "";
      } catch (error_) {
        return error_ instanceof Error ? error_.message : String(error_);
      }
    },
    {
      directory,
      retention: { maxAgeMs: 1000 },
      partitionMs: 500,
    },
  );
  assert.ok(
    error !== "" && error.includes("store retention differs"),
    `違うストアのリテンションが拒否されていない: ${error}`,
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

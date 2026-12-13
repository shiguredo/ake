// 実エンジンのリテンションを、Store の公開 API から検証する。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import type { QueryRow } from "./api.ts";
import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** テーブルの時間 transform (hour) のウィンドウの幅 (ミリ秒) */
const HOUR_MS = 3_600_000;

/** 保持期間 (ミリ秒)。テーブルの時間単位と同じ値にする */
const MAX_AGE_MS = HOUR_MS;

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

/** テストページでストアを開くときの設定を組み立てる */
interface StoreOptionsArguments {
  readonly directory: string;
  readonly retention?:
    | false
    | { maxAgeMs?: number; tableMaxAgeMs?: Readonly<Record<string, number>> };
  readonly tickIntervalMs?: number;
  /** 起動した実時刻をずらすミリ秒。過去に書いたデータを作るためにだけ使う */
  readonly initialWallOffsetMs?: number;
}

/**
 * テストページの openStore に渡す設定を作る
 *
 * パーティションの幅はテーブルの partition spec の時間 transform から決まるため、
 * ここでは指定しない。
 */
function storeOptions(options: StoreOptionsArguments): StoreOptionsArguments {
  return options;
}

test("Store のリテンションで期限切れデータがドロップされる", async ({ page }) => {
  const directory = storeDirectory("store-retention");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: MAX_AGE_MS } }),
  });
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1, "確定済みのセグメントが 1 つではない");
  const initialFiles = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
  const initialPath = initialFiles.find((file) => file.path.endsWith(".parquet"))?.path ?? "";
  assert.match(
    initialPath,
    /^tables\/samples\/p\/\d+\/000000\.parquet$/u,
    `新しい形式のパスではない: path=${initialPath}`,
  );

  // 実時間を待たず、テスト用の時計を 2 時間進めて期限切れにする
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), 2 * HOUR_MS);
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
  const partitionStartMs = Number(/\/p\/(?<start>\d+)\//u.exec(initialPath)?.groups?.["start"]);
  assert.equal(
    removed?.droppedBeforeMs,
    partitionStartMs + HOUR_MS,
    "droppedBeforeMs がパーティションの終了時刻と違う",
  );

  await page.evaluate(() => window.akeTest.closeStore());
});

test("起動時は期限切れに見えるデータを候補として返し、実際の age が過ぎるまでドロップしない", async ({
  page,
}) => {
  const directory = storeDirectory("store-retention-startup");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({
      directory,
      retention: false as const,
      // 起動した実時刻を 3 時間ずらし、期限切れのパーティションを作る
      initialWallOffsetMs: -3 * HOUR_MS,
      // 起動中にドロップが始まらないよう、ティックの間隔を長くする
      tickIntervalMs: 60_000,
    }),
  });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate(() => window.akeTest.closeStore());

  // 保持期間を有効にして開き直す。過去に書いたデータは期限切れに見えるが、起動した
  // ばかりで実際の経過時間が足りないため、まだ残っている
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({
      directory,
      retention: { maxAgeMs: MAX_AGE_MS },
      tickIntervalMs: 60_000,
    }),
  });
  // 期限切れに見えるパーティションの概要は、テーブルの spec が分かってから数える。
  // 行を追加せずにテーブルだけを登録する
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 0, false);
  });
  const candidates = await page.evaluate(() => window.akeTest.startupExpiryCandidates());
  assert.equal(candidates.partitions, 1, "起動時の期限切れ候補のパーティション数が違う");
  assert.equal(candidates.segments, 1, "起動時の期限切れ候補のセグメント数が違う");
  assert.ok(BigInt(candidates.bytes) > 0n, "起動時の期限切れ候補のバイト数が 0 である");
  // 起動直後にはドロップしていない
  assert.deepEqual(await page.evaluate(() => window.akeTest.retentionDrops()), []);
  await page.evaluate(() => window.akeTest.closeStore());

  // 起動後に実際の age ぶんの単調時計が進むと、候補はドロップされる。ドロップには
  // テーブルの spec が要るため、行を追加せずにテーブルを登録しておく
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: MAX_AGE_MS } }),
  });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 0, false);
  });
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), MAX_AGE_MS);
  const drops = await waitUntil(
    "起動後の猶予が過ぎたことによる期限切れドロップ",
    () => page.evaluate(() => window.akeTest.retentionDrops()),
    (removals) => removals.some((removed) => removed.table === "samples"),
  );
  assert.ok(drops.length > 0);
  await page.evaluate(() => window.akeTest.closeStore());
});

test("保持期間がテーブルの時間単位より短い場合は、テーブルの登録で拒否される", async ({ page }) => {
  await openPage(page);
  const directory = storeDirectory("store-retention-invalid");
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs: 100 },
  });
  // ストアの起動だけでは時間単位が分からないため、テーブルの登録で拒否する
  await assert.rejects(
    page.evaluate(async () => {
      await window.akeTest.appendSampleRows("samples", 0, 1, false);
    }),
    /partition unit/u,
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("実エンジンが書いたパーティションを DuckDB-Wasm で読める", async ({ page }) => {
  const directory = storeDirectory("store-retention-duckdb");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({
      directory,
      // このテストでは期限切れを起こさず、DuckDB での読み取りだけを確かめる
      retention: { maxAgeMs: 86_400_000 },
      // 2 つのパーティションにまたがるデータを作るため、ティックの間隔を短くする
      tickIntervalMs: 100,
    }),
  });
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  // パーティションの境界をまたいでから、2 つ目のパーティションへ追加する
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), HOUR_MS);
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 10, 10, false);
  }, "samples");
  await page.evaluate(() => window.akeTest.commit());

  // ストアを閉じてから DuckDB で読む。ストアのワーカーと DuckDB のワーカーが
  // 同時に OPFS を触らないようにする
  const segments = await page.evaluate(() => window.akeTest.snapshot());
  await page.evaluate(() => window.akeTest.closeStore());

  // パスは不透明な保存形式であるため、DuckDB は Parquet のカラムからパーティションを読む
  const sql = `SELECT epoch_ms(_ake_partition_start) AS partition_start_ms,
                      count(*) AS rows
               FROM t
               GROUP BY 1
               ORDER BY 1`;
  const query = (glob: boolean): Promise<readonly QueryRow[]> =>
    page.evaluate((options) => window.akeTest.queryParquetFiles(options), {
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
      const start = Number(row["partition_start_ms"]);
      assert.equal(
        start % HOUR_MS,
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
  assert.deepEqual(
    segments
      .map((segment) => Number(segment.partitionStartMs))
      .toSorted((left, right) => left - right),
    readStarts,
    "高レベル API のパーティション開始時刻が DuckDB の値と違う",
  );
});

test("リテンションの maxAge は開き直すたびに変えられる", async ({ page }) => {
  const directory = storeDirectory("store-retention-max-age");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: HOUR_MS } }),
  });
  assert.equal(await page.evaluate(() => window.akeTest.retentionMaxAgeMs()), HOUR_MS);
  await page.evaluate(() => window.akeTest.closeStore());
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: 2 * HOUR_MS } }),
  });
  assert.equal(await page.evaluate(() => window.akeTest.retentionMaxAgeMs()), 2 * HOUR_MS);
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
    ...storeOptions({ directory, retention: { maxAgeMs: MAX_AGE_MS } }),
  });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  // 2 つ目のタブを先に接続しないと、ドロップの通知を取り逃す
  await openPage(second);
  await second.evaluate(
    (options) => window.akeTest.openStore(options),
    storeOptions({ directory }),
  );
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), 2 * HOUR_MS);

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

test("9 テーブルが期限切れになっても、すべてドロップされる", async ({ page }) => {
  const directory = storeDirectory("store-retention-scale");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    // 1 ティックで処理できる数より多くても、ティックを短くして余裕を持たせる
    ...storeOptions({ directory, retention: { maxAgeMs: MAX_AGE_MS }, tickIntervalMs: 100 }),
  });
  await page.evaluate(async () => {
    for (let index = 0; index < 9; index += 1) {
      await window.akeTest.appendSampleRows(`samples_${index}`, 0, 1, false);
    }
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), 2 * HOUR_MS);
  const removals = await waitUntil(
    "9 テーブルの期限切れドロップ",
    () => page.evaluate(() => window.akeTest.retentionDrops()),
    (drops) => drops.length >= 9,
  );
  assert.equal(removals.length, 9, "ドロップの通知数がテーブル数と一致しない");
  await page.evaluate(() => window.akeTest.closeStore());
});

test("ストア全体の設定が無い場合、テーブルごとの設定だけでドロップされる", async ({ page }) => {
  const directory = storeDirectory("store-retention-table");
  await openPage(page);
  // ストア全体の保持期間は指定せず、テーブルごとの設定だけでドロップする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({
      directory,
      retention: { tableMaxAgeMs: { short: HOUR_MS } },
    }),
  });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("short", 0, 1, false);
    await window.akeTest.appendSampleRows("long", 0, 1, false);
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), 2 * HOUR_MS);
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

test("テーブルと JSON テーブルの種別が違う定義は、その場で拒否される", async ({ page }) => {
  const directory = storeDirectory("store-retention-conflict");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate(async () => {
    await window.akeTest.appendJsonTexts("events", ['{"time":"2026-12-05T00:00:00Z"}']);
  });
  const error = await page.evaluate(async () => {
    try {
      await window.akeTest.appendSampleRows("events", 0, 1, false);
      return "";
    } catch (error_) {
      return error_ instanceof Error ? error_.message : String(error_);
    }
  });
  assert.ok(
    error.includes("table is already open with a different definition") &&
      error.includes("name=events"),
    `種別の不一致がその場で拒否されていない: ${error}`,
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブが違うストアのリテンションを明示すると拒否される", async ({ page, context }) => {
  const directory = storeDirectory("store-ret-tab-conflict");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: HOUR_MS } }),
  });
  const second = await context.newPage();
  await openPage(second);
  const error = await second.evaluate(
    (options) => window.akeTest.openStoreError(options),
    storeOptions({ directory, retention: { maxAgeMs: 2 * HOUR_MS } }),
  );
  assert.ok(
    error.startsWith("StoreRetentionConflictError|true|"),
    `リテンションの競合が StoreRetentionConflictError になっていない: ${error}`,
  );
  assert.ok(
    error.includes("store retention differs"),
    `違うストアのリテンションが拒否されていない: ${error}`,
  );
  // 1 つ目のタブは、起動したときの実効値を保っている
  assert.equal(await page.evaluate(() => window.akeTest.retentionMaxAgeMs()), HOUR_MS);
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブが違うローテーションの間隔を明示すると拒否される", async ({ page, context }) => {
  const directory = storeDirectory("ret-width");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    ...storeOptions({ directory, retention: { maxAgeMs: MAX_AGE_MS } }),
  });
  const second = await context.newPage();
  await openPage(second);
  const error = await second.evaluate((options) => window.akeTest.openStoreError(options), {
    directory,
    segmentIntervalMs: 60_000,
  });
  assert.ok(
    error.includes("different options") && error.includes("segmentIntervalMs"),
    `ローテーションの間隔の不一致が拒否されていない: ${error}`,
  );
  // 1 つ目のタブは、起動したときの設定を保っている
  assert.equal(await page.evaluate(() => window.akeTest.retentionMaxAgeMs()), MAX_AGE_MS);
  await page.evaluate(() => window.akeTest.closeStore());
});

test("2 つ目のタブがリテンションを明示的に無効にすると拒否され、省略すると引き継ぐ", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("store-ret-tab-disable");
  const maxAgeMs = 7_200_000;
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    retention: { maxAgeMs },
  });
  const second = await context.newPage();
  await openPage(second);
  // false は「明示的に無効」である。起動中のエンジンは有効なので、黙って引き継がずに拒否する
  const error = await second.evaluate((options) => window.akeTest.openStoreError(options), {
    directory,
    retention: false as const,
  });
  assert.ok(
    error.startsWith("StoreRetentionConflictError|true|"),
    `明示的な無効がリテンションの競合として扱われていない: ${error}`,
  );
  assert.ok(
    error !== "" && error.includes("store retention"),
    `明示的な無効が黙って引き継がれている: ${error}`,
  );
  // 省略した場合は、起動済みのエンジンの値を引き継いで開ける
  await second.evaluate((options) => window.akeTest.openStore(options), { directory });
  // 引き継いだ実効値が、起動済みのエンジンの値と一致する
  assert.equal(await second.evaluate(() => window.akeTest.retentionMaxAgeMs()), maxAgeMs);
  await second.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 1, false);
  });
  await second.evaluate(() => window.akeTest.commit());
  const segments = await second.evaluate(() => window.akeTest.snapshot());
  assert.ok(segments.length > 0, "引き継いだストアで行を保存できていない");
  await second.evaluate(() => window.akeTest.closeStore());
  await page.evaluate(() => window.akeTest.closeStore());
});

test("低レベル API の時計注入だけでリテンションを確認できる", async ({ page }) => {
  const directory = storeDirectory("store-retention-clock");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openLowLevel(options), {
    directory,
    initialClock: { wallMs: 0, monotonicMs: 0 },
    retention: { maxAgeMs: HOUR_MS },
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  // 実時間を待たず、時計を 2 時間まで進めるだけでドロップされる
  await page.evaluate((ms) => window.akeTest.tickLowLevel(ms), 2 * HOUR_MS);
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
    initialClock: { wallMs: 0, monotonicMs: 0 },
    retention: { maxAgeMs: HOUR_MS },
    failDeleteDirectory: true,
  });
  await page.evaluate(() => window.akeTest.appendLowLevelRows(1));
  await page.evaluate(() => window.akeTest.commitLowLevel());
  await page.evaluate((ms) => window.akeTest.tickLowLevel(ms), 2 * HOUR_MS);
  const failures = await page.evaluate(() => window.akeTest.failuresLowLevel());
  assert.ok(
    failures.some((failed) => failed.table === "low"),
    "ドロップに失敗したことが通知されていない",
  );
  // 失敗を止めてもう一度ティックすると、再試行で成功する
  await page.evaluate(() => {
    window.akeTest.setLowLevelFailDeleteDirectory(false);
  });
  await page.evaluate((ms) => window.akeTest.tickLowLevel(ms), 2 * HOUR_MS + 100);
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
    initialClock: { wallMs: 0, monotonicMs: 0 },
    retention: { maxAgeMs: HOUR_MS },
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
    initialClock: { wallMs: 0, monotonicMs: 0 },
    retention: { maxAgeMs: HOUR_MS },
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
    ...storeOptions({
      directory,
      retention: { tableMaxAgeMs: { events: HOUR_MS } },
    }),
  });
  await page.evaluate(async () => {
    await window.akeTest.appendJsonTexts("events", [
      '{"time":"2026-12-05T00:00:00Z","message":"hello"}',
    ]);
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate((ms) => window.akeTest.advanceClock(ms), 2 * HOUR_MS);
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

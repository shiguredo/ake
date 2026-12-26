// SQL の性能を計測する。
//
// データセットの作成は計測に含めず、Store.query() の実行時間と、結果の行数、
// JS ヒープの使用量を記録する。SQL の Wasm はクエリごとに専用の Worker で
// 読み込まれるため、実行時間には Worker と Wasm の起動も含まれる。

import { expect, test } from "@playwright/test";

import type { SqlBenchResult } from "./sql_api.ts";

/** 計測の設定 */
const OPTIONS = {
  eventsRows: 100_000,
  labelsRows: 20_000,
  eventsPerCommit: 10_000,
  labelsPerCommit: 5000,
  warmup: 1,
  iterations: 5,
} as const;

// SQL のベンチマークではカメラとマイクを使わないため、GC を呼べるようにだけする
test.use({
  launchOptions: {
    args: ["--js-flags=--expose-gc", "--enable-precise-memory-info"],
  },
});

test("SQL の射影、JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数を計測する", async ({ page }) => {
  await page.goto("/sql.html");
  await page.waitForFunction(() => "sqlBench" in window);
  const result: SqlBenchResult = await page.evaluate(
    (options) => window.sqlBench.run(options),
    OPTIONS,
  );
  console.log(`SQL_BENCH_RESULT ${JSON.stringify(result)}`);
  expect(result.eventsDataFiles).toBeGreaterThan(1);
  expect(result.labelsDataFiles).toBeGreaterThan(1);
  expect(result.queries.length).toBeGreaterThan(0);
  for (const query of result.queries) {
    expect(query.rowCount).toBeGreaterThan(0);
  }
});

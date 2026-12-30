// Ake の Store.query() と DuckDB-Wasm に同じ SQL を実行し、結果が一致することを確かめる。

import assert from "node:assert/strict";

import type { Page } from "@playwright/test";

import { test } from "./fixtures.ts";
import type { SqlScenarioResult } from "./sql_main.ts";

/** SQL のシナリオを実行する */
async function runSqlScenarios(page: Page): Promise<readonly SqlScenarioResult[]> {
  test.setTimeout(180_000);

  page.on("console", (message) => {
    // eslint-disable-next-line no-console
    console.log(`ブラウザ: ${message.text()}`);
  });
  await page.goto("/sql.html");
  await page.waitForFunction(() => typeof window.sqlExperiment === "object");
  return page.evaluate(() => window.sqlExperiment.runAll());
}

test("Store.query() の結果が DuckDB-Wasm と一致する", async ({ page }) => {
  const results = await runSqlScenarios(page);
  const basic = results.find((result) => result.name === "basic");
  assert.ok(basic !== undefined, "basic のシナリオがある");
  assert.equal(basic.ok, true, `basic のシナリオが失敗した: error=${basic.error ?? ""}`);
  assert.equal(basic.details["compared"], 126, "比較したクエリの数");
  assert.ok(basic.details["deleteFiles"] !== 0, "削除ベクターがある");
  assert.ok(
    typeof basic.details["limitError"] === "string" &&
      basic.details["limitError"].includes("row limit"),
    `行数の上限を超えたエラーになる: error=${String(basic.details["limitError"])}`,
  );
  assert.ok(typeof basic.details["abortError"] === "string", "中止したクエリは失敗する");
  assert.ok(typeof basic.details["unsupportedError"] === "string", "未対応の SQL は失敗する");

  const timestamp = results.find((result) => result.name === "timestamp");
  assert.ok(timestamp !== undefined, "timestamp のシナリオがある");
  assert.equal(
    timestamp.ok,
    true,
    `timestamp のシナリオが失敗した: error=${timestamp.error ?? ""}`,
  );
  assert.equal(timestamp.details["type"], "timestamptz", "SQL の結果型は timestamptz である");
  assert.deepEqual(
    timestamp.details["values"],
    ["-1500", "1700000000123456"],
    "マイクロ秒の値を返す",
  );

  const currentTime = results.find((result) => result.name === "currentTime");
  assert.ok(currentTime !== undefined, "currentTime のシナリオがある");
  assert.equal(
    currentTime.ok,
    true,
    `currentTime のシナリオが失敗した: error=${currentTime.error ?? ""}`,
  );

  const fromless = results.find((result) => result.name === "fromless");
  assert.ok(fromless !== undefined, "fromless のシナリオがある");
  assert.equal(fromless.ok, true, `fromless のシナリオが失敗した: error=${fromless.error ?? ""}`);
  assert.equal(fromless.details["compared"], 10, "比較したクエリの数");
});

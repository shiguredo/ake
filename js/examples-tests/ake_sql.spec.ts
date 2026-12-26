// Ake SQL のサンプルで、WebRTC の統計情報を型付きのテーブルへ保存し、Ake SQL で集計する。

import assert from "node:assert/strict";

import type { Locator, Page } from "@playwright/test";

import { test } from "../e2e-tests/fixtures.ts";
import {
  READY,
  collectAndCommit,
  isSettled,
  listStoreFiles,
  loopbackAvailable,
  readTab,
  waitUntil,
} from "./sample_helpers.ts";

/**
 * テスト全体の時間の上限 (ミリ秒)
 *
 * 収集とコミット、Ake SQL の実行を順に待つ。WebRTC の接続と Ake SQL の Wasm の読み込みにも
 * 時間がかかるため、playwright.config.ts の既定値より長く取る。
 */
const TEST_TIMEOUT_MS = 120_000;

/** Ake SQL のサンプルのストアのディレクトリ。サンプルの DIRECTORY と同じ値を使う */
const STORE_DIRECTORY = "ake-example-sql";

/** Ake SQL の集計の区画を返す */
function querySectionOf(page: Page): Locator {
  return page.locator("section", {
    has: page.getByRole("heading", { name: "4. Ake SQL で集計する" }),
  });
}

/** 結果の表の列名を返す */
function headersOf(section: Locator): Promise<string[]> {
  return section.locator("thead th").allTextContents();
}

/** 結果の表の行を、セルの文字列の並びとして返す */
function rowsOf(section: Locator): Promise<string[][]> {
  return section
    .locator("tbody tr")
    .evaluateAll((rows) =>
      rows.map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent ?? "")),
    );
}

test("Ake SQL のサンプルで統計情報を保存し、集計する", async ({ page }) => {
  test.setTimeout(TEST_TIMEOUT_MS);

  await page.goto("/");
  await page.getByText(READY, { exact: true }).waitFor();

  // メインのページは Browser Data Lake Ake のサンプルであり、別ページへのリンクを持つ
  await page.getByRole("heading", { name: "Browser Data Lake Ake のサンプル" }).waitFor();
  await page
    .getByText("WebRTC の統計情報を Browser Data Lake Ake で保存し、集計します。", { exact: false })
    .waitFor();
  assert.equal(
    await page.getByRole("link", { name: "DuckDB-Wasm で集計するサンプル" }).getAttribute("href"),
    "./duckdb-wasm/",
    "DuckDB-Wasm のサンプルへのリンクが違う",
  );
  assert.equal(
    await page.getByRole("link", { name: "Ake で暗号化のサンプル" }).getAttribute("href"),
    "./encryption/",
    "暗号化のサンプルへのリンクが違う",
  );

  // 初期表示の SQL は Ake SQL のテーブルを参照する
  const initialSql = await page.locator("textarea").inputValue();
  assert.ok(initialSql.includes("FROM rtc_stats"), "初期表示の SQL に FROM rtc_stats がない");
  assert.ok(!initialSql.includes("iceberg_scan"), "初期表示の SQL に iceberg_scan がある");

  // 以前の実行で残ったデータがあると、最初の集計結果が空であることを前提にできない。
  // ページの削除操作で空にしてから始める。Ake SQL モードの削除もここで確かめる
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await page.getByRole("button", { name: "すべて削除する" }).click();
  await waitUntil(
    "空のストアを開き直すこと",
    () => readTab(page),
    (state) => isSettled(state) && state.segmentPaths.length === 0,
  );
  const remaining = await listStoreFiles(page, STORE_DIRECTORY);
  assert.deepEqual(
    remaining,
    ["iceberg-catalog"],
    "削除後に Ake SQL のストアにデータファイルが残っている",
  );

  // データがない間は、集計結果の場所に案内を出す
  await page
    .getByText("データを保存すると、ここに集計結果が表示されます。", { exact: true })
    .waitFor();

  test.skip(!(await loopbackAvailable(page)), "ICE の候補を収集できない環境がある");

  const paths = await collectAndCommit(page);
  assert.ok(paths.length > 0, "確定済みのセグメントが表示されていない");
  await page.getByRole("button", { name: "収集を止める" }).click();

  const section = querySectionOf(page);

  // コミットの後に、初期の SQL が自動で実行される
  const initial = await waitUntil(
    "Ake SQL の集計結果が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) => value.rows.length > 0 || value.state.errors.length > 0,
  );
  assert.deepEqual(initial.state.errors, [], "Ake SQL の集計で失敗している");
  assert.deepEqual(
    initial.headers,
    ["type", "rows", "first_time", "last_time"],
    "初期の SQL の結果の列が違う",
  );
  assert.ok(initial.rows.length > 0, "種類ごとの行数の結果が空である");
  for (const row of initial.rows) {
    assert.ok(Number(row.at(1)) > 0, `種類ごとの行数が正の数でない: ${JSON.stringify(row)}`);
  }

  // プリセットを選ぶと、確定済みのセグメントに対して SQL を実行する
  await section.getByRole("button", { name: "種類と接続ごとの行数" }).click();
  const byConnection = await waitUntil(
    "種類と接続ごとの行数が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) =>
      (value.headers.join(",") === "type,connection,rows" && value.rows.length > 0) ||
      value.state.errors.length > 0,
  );
  assert.deepEqual(byConnection.state.errors, [], "プリセットの実行で失敗している");
  assert.deepEqual(byConnection.headers, ["type", "connection", "rows"]);
  assert.ok(byConnection.rows.length > 0, "種類と接続ごとの行数の結果が空である");
  for (const row of byConnection.rows) {
    assert.ok(Number(row.at(-1)) > 0, `種類と接続ごとの行数が正の数でない: ${JSON.stringify(row)}`);
  }

  // 型付きのカラムを使うプリセットも実行できる
  for (const [label, expectedHeaders] of [
    ["Data Channel の送信量", ["stats_time", "bytes_sent", "messages_sent"]],
    ["送信した映像", ["stats_time", "frames_encoded", "bytes_sent", "frames_per_second"]],
  ] as const) {
    await section.getByRole("button", { name: label }).click();
    const result = await waitUntil(
      `${label}の結果が表示されること`,
      async () => ({
        state: await readTab(page),
        headers: await headersOf(section),
        rows: await rowsOf(section),
      }),
      (value) =>
        (value.headers.join(",") === expectedHeaders.join(",") && value.rows.length > 0) ||
        value.state.errors.length > 0,
    );
    assert.deepEqual(result.state.errors, [], `${label}の実行で失敗している`);
    assert.deepEqual(result.headers, [...expectedHeaders]);
    assert.ok(result.rows.length > 0, `${label}の結果が空である`);
  }

  // 入力した SQL を「今すぐ実行する」で実行できる
  await page.locator("textarea").fill("SELECT count(*) AS rows FROM rtc_stats");
  await page.getByRole("button", { name: "今すぐ実行する" }).click();
  const counted = await waitUntil(
    "入力した SQL の集計結果が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) =>
      (value.headers.join(",") === "rows" && value.rows.length > 0) ||
      value.state.errors.length > 0,
  );
  assert.deepEqual(counted.state.errors, [], "入力した SQL の実行で失敗している");
  assert.deepEqual(counted.headers, ["rows"]);
  assert.ok(Number(counted.rows[0]?.[0]) > 0, "行数の集計結果が正の数でない");
});

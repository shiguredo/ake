// サンプルの NULL を含む値 transform のデモを検証する。
//
// デモは本体のストアとは別の、保持期間を設定しないストアを使う。NULL の行だけの
// パーティションが `p/null` のデータファイルになり、transform の結果の行はそちらへ
// 混ざらないことを、画面に表示された結果から確かめる。

import assert from "node:assert/strict";

import { test } from "../e2e-tests/fixtures.ts";

/** ストアを開き終えたときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const READY = "ストアを開きました";

/** デモの結果を待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 30_000;

/** 結果の表の 1 行 */
interface DemoRow {
  /** テーブルの名前 (transform の種類を表す) */
  readonly table: string;
  /** transform の名前 */
  readonly transform: string;
  /** データファイルのパス */
  readonly path: string;
  /** 行数の表示 */
  readonly rows: string;
  /** NULL の行だけのパーティションかどうかの表示 */
  readonly nullPartition: string;
}

test("NULL を含む値 transform のデモが、p/null のパスと行数を表示する", async ({ page }) => {
  test.setTimeout(WAIT_TIMEOUT_MS * 2);

  await page.goto("/index.html");
  // 本体のストアを開き終えるまで、デモのボタンは押せない
  await page
    .getByText(READY, { exact: true })
    .waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });

  const section = page.locator("section", {
    has: page.getByRole("heading", { name: "6. NULL を含む値 transform" }),
  });
  await section.getByRole("button", { name: "デモを実行する" }).click();

  // 結果の表の行が表示されるまで待つ
  const rows = section.locator("tbody tr");
  await rows.first().waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });
  const demoRows: DemoRow[] = await rows.evaluateAll((elements) =>
    elements.map((element) => {
      const cells = [...element.querySelectorAll("td")];
      return {
        table: cells[0]?.textContent ?? "",
        transform: cells[1]?.textContent ?? "",
        path: cells[2]?.textContent ?? "",
        rows: cells[3]?.textContent ?? "",
        nullPartition: cells[4]?.textContent ?? "",
      };
    }),
  );

  // transform ごとに、transform の結果のパーティションと NULL パーティションが 1 つずつでき、
  // どちらも NULL でない行と NULL の行の 2 行ずつを持つ
  assert.deepEqual(
    demoRows.map((row) => [row.table, row.transform, row.path, row.rows, row.nullPartition]),
    [
      ["bucket", "bucket[4]", "tables/bucket/p/bucket_3/000000.parquet", "2", "いいえ"],
      ["bucket", "bucket[4]", "tables/bucket/p/null/000000.parquet", "2", "はい"],
      [
        "identity",
        "identity",
        "tables/identity/p/i64_0000000000000007/000000.parquet",
        "2",
        "いいえ",
      ],
      ["identity", "identity", "tables/identity/p/null/000000.parquet", "2", "はい"],
      ["truncate", "truncate[10]", "tables/truncate/p/null/000000.parquet", "2", "はい"],
      [
        "truncate",
        "truncate[10]",
        "tables/truncate/p/trunc_fffffffffffffff6/000000.parquet",
        "2",
        "いいえ",
      ],
    ],
  );
});

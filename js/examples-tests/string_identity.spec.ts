// サンプルの String の identity transform のデモを検証する。
//
// デモは本体のストアとは別の、保持期間を設定しないストアを使う。文字列の値ごとにデータ
// ファイルが分かれ、保存パスが `p/s_<URL-safe base64>/` になることを、画面に表示された
// 結果から確かめる。

import assert from "node:assert/strict";

import { test } from "../e2e-tests/fixtures.ts";

/** ストアを開き終えたときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const READY = "ストアを開きました";

/** デモの結果を待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 30_000;

/** 結果の表の 1 行 */
interface DemoRow {
  /** 値の表示 (JSON の文字列) */
  readonly value: string;
  /** 行数の表示 */
  readonly rows: string;
  /** データファイルのパス */
  readonly path: string;
}

test("String の identity transform のデモが、値ごとの保存パスと行数を表示する", async ({
  page,
}) => {
  test.setTimeout(WAIT_TIMEOUT_MS * 2);

  await page.goto("/index.html");
  // 本体のストアを開き終えるまで、デモのボタンは押せない
  await page
    .getByText(READY, { exact: true })
    .waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });

  const section = page.locator("section", {
    has: page.getByRole("heading", { name: "5. String の identity transform" }),
  });
  await section.getByRole("button", { name: "デモを実行する" }).click();

  // 結果の表の行が表示されるまで待つ
  const rows = section.locator("tbody tr");
  await rows.first().waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });
  const demoRows: DemoRow[] = await rows.evaluateAll((elements) =>
    elements.map((element) => {
      const cells = [...element.querySelectorAll("td")];
      return {
        value: cells[0]?.textContent ?? "",
        rows: cells[1]?.textContent ?? "",
        path: cells[2]?.textContent ?? "",
      };
    }),
  );

  // 空文字列、ASCII、Unicode の値ごとに 1 行になり、行数も値ごとに数える
  assert.deepEqual(
    demoRows.map((row) => [row.value, row.rows]),
    [
      ['""', "2"],
      ['"video"', "2"],
      ['"音声"', "1"],
      ['"😀"', "1"],
    ],
  );
  // 保存パスは値ごとの URL-safe base64 であり、空文字列は `s_` になる
  assert.deepEqual(
    demoRows.map((row) => row.path),
    [
      "tables/events/p/s_/000000.parquet",
      "tables/events/p/s_dmlkZW8/000000.parquet",
      "tables/events/p/s_6Z-z5aOw/000000.parquet",
      "tables/events/p/s_8J-YgA/000000.parquet",
    ],
  );
});

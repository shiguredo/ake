// サンプルの partition spec の変更のデモを検証する。
//
// デモは本体のストアとは別の、保持期間を設定しないストアを使う。最初の時間 transform の
// データファイルは spec 0 のまま残り、spec を変えた後のデータファイルは `p/v1_...` の
// パスになることを、画面に表示された結果から確かめる。

import assert from "node:assert/strict";

import { test } from "../e2e-tests/fixtures.ts";

/** ストアを開き終えたときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const READY = "ストアを開きました";

/** デモの結果を待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 30_000;

/** 結果の表の 1 行 */
interface DemoRow {
  /** パーティションのディレクトリ名 */
  readonly partition: string;
  /** spec ID の表示 */
  readonly specId: string;
  /** 行数の表示 */
  readonly rows: string;
  /** データファイルのパス */
  readonly path: string;
}

test("partition spec の変更のデモが、古い spec と新しい spec のファイルを表示する", async ({
  page,
}) => {
  test.setTimeout(WAIT_TIMEOUT_MS * 2);

  await page.goto("/index.html");
  // 本体のストアを開き終えるまで、デモのボタンは押せない
  await page
    .getByText(READY, { exact: true })
    .waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });

  const section = page.locator("section", {
    has: page.getByRole("heading", { name: "8. パーティションの変更" }),
  });
  await section.getByRole("button", { name: "デモを実行する" }).click();

  // 結果の表の行が表示されるまで待つ
  const rows = section.locator("tbody tr");
  await rows.first().waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });
  const demoRows: DemoRow[] = await rows.evaluateAll((elements) =>
    elements.map((element) => {
      const cells = [...element.querySelectorAll("td")];
      return {
        partition: cells[0]?.textContent ?? "",
        specId: cells[1]?.textContent ?? "",
        rows: cells[2]?.textContent ?? "",
        path: cells[3]?.textContent ?? "",
      };
    }),
  );

  // spec 0 の時間 transform のファイルと、spec 1 の identity transform のファイルが、
  // 同じテーブルのスナップショットに残る
  assert.deepEqual(
    demoRows.map((row) => [row.specId, row.rows]),
    [
      ["0", "2"],
      ["1", "1"],
      ["1", "1"],
    ],
  );
  // 古い spec のファイルは接頭辞なし、新しい spec のファイルは `v1_` 付きである
  const oldRows = demoRows.filter((row) => row.specId === "0");
  const newRows = demoRows.filter((row) => row.specId === "1");
  assert.equal(oldRows.length, 1, "旧 spec のパーティションが 1 つではない");
  assert.equal(newRows.length, 2, "新 spec のパーティションが 2 つではない");
  for (const row of oldRows) {
    assert.match(
      row.path,
      /^tables\/evolved_events\/p\/[0-9]+\/[0-9]{6}\.parquet$/u,
      `旧 spec のパスが接頭辞なしではない: path=${row.path}`,
    );
  }
  for (const row of newRows) {
    assert.match(
      row.path,
      /^tables\/evolved_events\/p\/v1_s_[A-Za-z0-9_-]*\/[0-9]{6}\.parquet$/u,
      `新 spec のパスが v1_ 付きではない: path=${row.path}`,
    );
    assert.equal(
      row.partition.startsWith("v1_"),
      true,
      `新 spec のパーティション名が違う: ${row.partition}`,
    );
  }
});

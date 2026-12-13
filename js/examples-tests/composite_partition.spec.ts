// サンプルの複数フィールドのパーティションのデモを検証する。
//
// デモは本体のストアとは別の、保持期間を設定しないストアを使う。時間 transform と
// String の identity transform の複合キーごとにデータファイルが分かれ、保存パスが型付きの
// コンポーネントを `.` で結合した名前になることを、画面に表示された結果から確かめる。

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
  /** 行数の表示 */
  readonly rows: string;
  /** データファイルのパス */
  readonly path: string;
}

test("複数フィールドのパーティションのデモが、複合キーごとの保存パスと行数を表示する", async ({
  page,
}) => {
  test.setTimeout(WAIT_TIMEOUT_MS * 2);

  await page.goto("/index.html");
  // 本体のストアを開き終えるまで、デモのボタンは押せない
  await page
    .getByText(READY, { exact: true })
    .waitFor({ state: "visible", timeout: WAIT_TIMEOUT_MS });

  const section = page.locator("section", {
    has: page.getByRole("heading", { name: "7. 複数フィールドのパーティション" }),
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
        rows: cells[1]?.textContent ?? "",
        path: cells[2]?.textContent ?? "",
      };
    }),
  );

  // 複合キーごとに 1 行になり、行数も複合キーごとに数える。空文字列と Unicode の値も含む。
  // 時間 transform のコンポーネントは受け付けた時刻から決まるため、値は実行のたびに変わる
  assert.deepEqual(
    demoRows.map((row) => [row.partition.split(".").slice(1).join("."), row.rows]),
    [
      ["s_", "2"],
      ["s_6Z-z5aOw", "1"],
      ["s_8J-YgA", "1"],
      ["s_dmlkZW8", "2"],
    ],
  );
  // 時間 transform のコンポーネントは、すべての行で同じである
  const timeComponents = new Set(demoRows.map((row) => row.partition.split(".")[0]));
  assert.equal(timeComponents.size, 1, "時間 transform のコンポーネントが行ごとに違う");
  for (const row of demoRows) {
    // 保存パスは、型付きのコンポーネントを `.` で結合したディレクトリの下になる
    assert.match(
      row.partition,
      /^t[0-9]+\.s_[A-Za-z0-9_-]*$/u,
      `複合キーのディレクトリ名ではない: partition=${row.partition}`,
    );
    assert.match(
      row.path,
      /^tables\/events\/p\/t[0-9]+\.s_[A-Za-z0-9_-]*\/[0-9]{6}(?:-[0-9]{6})?\.parquet$/u,
      `複合キーのデータファイルのパスではない: path=${row.path}`,
    );
    assert.ok(row.path.includes(`/p/${row.partition}/`), "パスとパーティションが一致しない");
  }
});

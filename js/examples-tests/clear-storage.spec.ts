// サンプルを 2 つのタブで開き、片方から保存したファイルを削除したときに、
// もう片方のタブも削除に追従して開き直すことを検証する。
//
// 削除は、サンプルが OPFS のストアのディレクトリをまるごと消す操作である。
// Web Locks と BroadcastChannel で、ほかのタブのストアを閉じさせてから削除する。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import { test } from "../e2e-tests/fixtures.ts";

/** ストアを開いたときに表示される文言 */
const READY = "ストアを開きました";

/** ストアを開けなかったときに表示される文言 */
const FAILED = "ストアを開けませんでした";

/** 削除の完了を待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 20_000;

/** 条件を確かめ直す間隔 (ミリ秒) */
const WAIT_INTERVAL_MS = 100;

/** 削除されたことを確かめるために、ストアのディレクトリに置くディレクトリの名前 */
const PROBE = "probe";

/** ストアのディレクトリの名前。サンプルの state.ts と同じ値を使う */
const STORE_DIRECTORY = "ake-example";

/**
 * 条件を満たす値が得られるまで、一定の間隔で読み直して待つ
 *
 * Playwright の待機は非同期の関数の結果を待てないため、テストの側で読み直す。
 */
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

/** ストアのディレクトリに、削除の対象を確かめるためのディレクトリがあるかどうか */
function hasProbe(page: Page): Promise<boolean> {
  return page.evaluate(
    async ({ directoryName, probeName }) => {
      const root = await navigator.storage.getDirectory();
      try {
        const directory = await root.getDirectoryHandle(directoryName);
        try {
          await directory.getDirectoryHandle(probeName);
          return true;
        } catch {
          // 削除された後は、目印のディレクトリがない
          return false;
        }
      } catch {
        // ストアのディレクトリごと削除された後は、目印もない
        return false;
      }
    },
    { directoryName: STORE_DIRECTORY, probeName: PROBE },
  );
}

/** 画面の状態を読む */
async function pageState(
  page: Page,
): Promise<{ readonly ready: boolean; readonly failed: boolean; readonly errorBanners: number }> {
  const body = (await page.locator("body").textContent()) ?? "";
  return {
    ready: body.includes(READY),
    failed: body.includes(FAILED),
    errorBanners: await page.locator("p.fixed").count(),
  };
}

test("2 つのタブでストアを開き、片方から削除すると両方が開き直す", async ({ page, context }) => {
  // 同じコンテキストの 2 つのタブは、OPFS と Web Locks を共有する。
  // WebKit では fixtures.ts が OPFS を使える永続コンテキストを起動する
  const other = await context.newPage();
  try {
    await page.goto("/");
    await other.goto("/");
    await page.getByText(READY, { exact: true }).waitFor();
    await other.getByText(READY, { exact: true }).waitFor();

    // 削除されたことを確かめるために、ストアのディレクトリに目印を置く。
    // 実際のストアのファイルと同じディレクトリに置くため、削除の対象になる
    await page.evaluate(
      async ({ directoryName, probeName }) => {
        const root = await navigator.storage.getDirectory();
        const directory = await root.getDirectoryHandle(directoryName, { create: true });
        await directory.getDirectoryHandle(probeName, { create: true });
      },
      { directoryName: STORE_DIRECTORY, probeName: PROBE },
    );
    assert.ok(await hasProbe(page), "削除の対象として置いた probe ディレクトリが見つからない");

    // 取り消せない操作のため、確認のダイアログが表示される。これを許可する
    page.on("dialog", (dialog) => {
      void dialog.accept();
    });
    await page.getByRole("button", { name: "すべて削除する" }).click();

    // 削除が終わると、ほかのタブも削除の完了を待ってから開き直す。
    // 目印が消えたことと、両方のタブがエラーなく開き直したことを確かめる
    await waitUntil(
      "ストアのディレクトリから probe が消える",
      () => hasProbe(page),
      (has) => !has,
    );
    for (const target of [page, other]) {
      await waitUntil(
        "両方のタブがストアを開き直す",
        () => pageState(target),
        (state) => state.ready && !state.failed && state.errorBanners === 0,
      );
    }
  } finally {
    await other.close();
  }
});

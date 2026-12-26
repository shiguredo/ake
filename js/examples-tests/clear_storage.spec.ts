// DuckDB-Wasm のサンプルを 2 つのタブで開き、片方のタブで統計情報を溜めている間に、
// もう片方のタブから保存したファイルを削除したときの振る舞いを検証する。
//
// 削除は、サンプルが OPFS のストアのディレクトリをまるごと消す操作である。ストアを開いて
// いるタブが残ったまま消すと、ワーカーの中のエンジンが止まらず、削除されたディレクトリを
// 使い続けて行を失う。サンプルは、Web Locks と BroadcastChannel で、ほかのタブにもストアを
// 閉じさせてから削除する。
//
// 行を書き込むには、サンプルの「収集を始める」(同じページの中の WebRTC の接続) を使う。

import assert from "node:assert/strict";

import { test } from "../e2e-tests/fixtures.ts";
import {
  READY,
  WAIT_TIMEOUT_MS,
  collectAndCommit,
  isSettled,
  listStoreFiles,
  loopbackAvailable,
  readTab,
  waitUntil,
} from "./sample_helpers.ts";

/** ストアのディレクトリの名前。DuckDB-Wasm のサンプルの DIRECTORY と同じ値を使う */
const STORE_DIRECTORY = "ake-example";

/**
 * テスト全体の時間の上限 (ミリ秒)
 *
 * 収集とコミット、削除、収集とコミットを順に待つ。DuckDB-Wasm の初期化と WebRTC の接続にも
 * 時間がかかるため、playwright.config.ts の既定値より長く取る。
 */
const TEST_TIMEOUT_MS = 120_000;

// Firefox は、ループバックの WebRTC 接続を確立できない環境があるため、playwright.config.ts に
// サンプルの Firefox のプロジェクトを置いていない
test("収集中のタブがあるときに別のタブから削除すると、両方のタブが空のストアを開き直す", async ({
  page,
  context,
}) => {
  test.setTimeout(TEST_TIMEOUT_MS);

  // 同じコンテキストの 2 つのタブは、OPFS、Web Locks、BroadcastChannel、SharedWorker を共有する。
  // page は削除するタブ、collector は収集するタブである。
  // WebKit は、ユーザーデータディレクトリを分けても OPFS を共有し、ストアのディレクトリは
  // 固定の名前であるため、前の実行のファイルが残っていることがある。残っていても、最初の
  // 削除で消えるため、検証には影響しない
  const collector = await context.newPage();
  try {
    await page.goto("/duckdb-wasm/");
    await collector.goto("/duckdb-wasm/");
    await page.getByText(READY, { exact: true }).waitFor();
    await collector.getByText(READY, { exact: true }).waitFor();
    // DuckDB-Wasm のページは、メインと暗号化のページへのリンクを持つ
    await page.getByRole("heading", { name: "DuckDB-Wasm で集計するサンプル" }).waitFor();
    assert.equal(
      await page
        .getByRole("link", { name: "Browser Data Lake Ake のサンプル" })
        .getAttribute("href"),
      "../",
      "メインのサンプルへのリンクが違う",
    );
    assert.equal(
      await page.getByRole("link", { name: "Ake で暗号化のサンプル" }).getAttribute("href"),
      "../encryption/",
      "暗号化のサンプルへのリンクが違う",
    );
    // データがない間も、画面には iceberg_scan の呼び出しを出す
    const initialSql = await page.locator("textarea").inputValue();
    assert.ok(initialSql.includes("iceberg_scan("), "初期表示の SQL に iceberg_scan がない");

    // まとめる対象がないときは、何もしないことを知らせる
    await page.getByRole("button", { name: "今すぐまとめる" }).click();
    const emptyCompact = await waitUntil(
      "まとめる対象がないことの知らせが表示されること",
      () => readTab(page),
      (state) => state.notice.includes("まとめる対象がありません") || state.errors.length > 0,
    );
    assert.deepEqual(emptyCompact.errors, [], "対象がないときのまとめる操作で失敗している");

    test.skip(!(await loopbackAvailable(collector)), "ICE の候補を収集できない環境がある");

    // 確定済みのセグメントと、確定していない行の両方がある状態で削除する
    await collectAndCommit(collector);
    // 画面の SQL は版を指定しない。hint を登録しているため、commit の後も最新を読む
    const shownAfterCommit = await collector.locator("textarea").inputValue();
    assert.ok(!shownAfterCommit.includes("version = "), "画面の SQL に版が入っている");

    // 確定済みのセグメントが複数あれば、今すぐまとめられる
    await waitUntil(
      "セグメントが 2 つ以上になること",
      () => readTab(collector),
      (state) => state.segmentPaths.length >= 2,
    );
    const compactTarget = await readTab(collector);
    const beforeCompact = compactTarget.segmentPaths.length;
    await collector.getByRole("button", { name: "今すぐまとめる" }).click();
    // パーティションが分かれていると、まとめる対象がないこともある
    const compacted = await waitUntil(
      "まとめた結果が表示されること",
      () => readTab(collector),
      (state) => state.notice !== "" || state.errors.length > 0,
    );
    assert.deepEqual(compacted.errors, [], "まとめた後に失敗が表示されている");
    if (compacted.notice.includes("ファイルをまとめました")) {
      await waitUntil(
        "まとめた後にファイルが減ること",
        () => readTab(collector),
        (state) => state.segmentPaths.length < beforeCompact,
      );
    }
    const afterCompact = await readTab(collector);
    assert.deepEqual(afterCompact.errors, [], "まとめた後に失敗が表示されている");
    // 画面に出す SQL は、目印ではなく実際の iceberg_scan の呼び出しになっている
    const shownSql = await waitUntil(
      "集計の SQL に iceberg_scan が出ること",
      () => collector.locator("textarea").inputValue(),
      (text) => text.includes("iceberg_scan("),
    );
    assert.ok(!shownSql.includes("{{iceberg_scan}}"), "SQL の目印が展開されていない");

    // 取り消せない操作のため、確認のダイアログが表示される。これを許可する
    page.once("dialog", (dialog) => {
      void dialog.accept();
    });
    await page.getByRole("button", { name: "すべて削除する" }).click();

    // 両方のタブが、失敗せずに空のストアを開き直す。収集していたタブは、収集を止める。
    // ストアを開いたままのタブが残ると、そのタブのエンジンが削除前のセグメントを
    // 覚えたままになり、一覧が空にならない
    await waitUntil(
      "削除したタブが空のストアを開き直すこと",
      () => readTab(page),
      (state) => isSettled(state) && state.segmentPaths.length === 0,
    );
    await waitUntil(
      "収集していたタブが収集を止めて空のストアを開き直すこと",
      () => readTab(collector),
      (state) => isSettled(state) && !state.collecting && state.segmentPaths.length === 0,
    );
    const remaining = await listStoreFiles(page, STORE_DIRECTORY);
    // 空のストアを開き直すので、カタログとディレクトリの対応を記録するファイルだけは作り直す。
    assert.deepEqual(remaining, ["iceberg-catalog"], "削除後にデータファイルが残っている");

    // 開き直したストアに、もう一度溜められる。新しいセグメントは OPFS に実在する。
    // ID は partition と連番から作るため、ストアを作り直すと削除前と同じ値になり得る。
    // そのため、ID ではなく、表示中のセグメント数と OPFS のファイル数の一致で確かめる
    const pathsAfterClear = await collectAndCommit(collector);
    assert.ok(pathsAfterClear.length > 0, "新しいセグメントが表示されていない");
    const stored = await listStoreFiles(collector, STORE_DIRECTORY);
    assert.equal(
      stored.filter((path) => path.endsWith(".parquet")).length,
      pathsAfterClear.length,
      "表示中のセグメント数と OPFS のファイル数が一致しない",
    );

    // 削除したタブも同じストアを開いており、新しいセグメントを表示する。
    // どちらのタブでも、行を捨てず、失敗も表示していない
    await waitUntil(
      "削除したタブが新しいセグメントを表示すること",
      () => readTab(page),
      (state) => pathsAfterClear.every((path) => state.segmentPaths.includes(path)),
    );
    for (const [name, tab] of [
      ["削除したタブ", page],
      ["収集していたタブ", collector],
    ] as const) {
      const state = await readTab(tab);
      const failure = state.failed ? await tab.locator("p.fixed").first().textContent() : undefined;
      assert.ok(state.noDroppedRows, `${name}で行が捨てられている`);
      assert.ok(!state.failed, `${name}で失敗が表示されている: ${failure ?? ""}`);
    }

    // 開き直したストアの集計でも、パーティションの開始時刻が OPFS のパスと一致する。
    // ファイル一覧は集計の完了前に表示されるため、処理が終わってから集計例を選ぶ。
    await waitUntil("コミット後の集計が終わること", () => readTab(collector), isSettled);
    const path = stored.find((file) => file.endsWith(".parquet"));
    const partitionStart = /\/p\/(?<start>\d+)\//u.exec(path ?? "")?.groups?.["start"];
    assert.ok(
      partitionStart !== undefined,
      `パーティションの開始時刻を含むパスが見つからない: ${path}`,
    );

    await collector.getByRole("button", { name: "パーティションごとの行数" }).click();
    const partitionRow = collector
      .getByRole("row")
      .filter({ has: collector.getByRole("cell", { name: partitionStart, exact: true }) });
    await partitionRow.waitFor({ timeout: WAIT_TIMEOUT_MS });
    assert.ok(
      Number(await partitionRow.getByRole("cell").last().textContent()) > 0,
      "パーティションの集計結果が空である",
    );
  } finally {
    // フィクスチャがコンテキストを片付ける前に閉じ、ストアを開いているタブを残さない
    await collector.close();
  }
});

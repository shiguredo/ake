// サンプルを 2 つのタブで開き、片方のタブで統計情報を溜めている間に、もう片方のタブから
// 保存したファイルを削除したときの振る舞いを検証する。
//
// 削除は、サンプルが OPFS のストアのディレクトリをまるごと消す操作である。ストアを開いて
// いるタブが残ったまま消すと、ワーカーの中のエンジンが止まらず、削除されたディレクトリを
// 使い続けて行を失う。サンプルは、Web Locks と BroadcastChannel で、ほかのタブにもストアを
// 閉じさせてから削除する。
//
// 行を書き込むには、サンプルの「収集を始める」(同じページの中の WebRTC の接続) を使う。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import { test } from "../e2e-tests/fixtures.ts";

/** ストアのディレクトリの名前。サンプルの state.ts の DIRECTORY と同じ値を使う */
const STORE_DIRECTORY = "ake-example";

/** サンプルのパーティションの幅 (ミリ秒)。state.ts の PARTITION_MS と同じ値を使う */
const PARTITION_MS = 60_000;

/** ストアを開いたときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const READY = "ストアを開きました";

/** 捨てた行がないときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const NO_DROPPED_ROWS = "捨てた行はありません。";

/**
 * 画面の状態が変わるのを待つ時間の上限 (ミリ秒)
 *
 * 削除は、ほかのタブがストアを閉じるのを最大 10 秒待つ。それより長く取る。
 */
const WAIT_TIMEOUT_MS = 20_000;

/**
 * テスト全体の時間の上限 (ミリ秒)
 *
 * 収集とコミット、削除、収集とコミットを順に待つ。DuckDB-Wasm の初期化と WebRTC の接続にも
 * 時間がかかるため、playwright.config.ts の既定値より長く取る。
 */
const TEST_TIMEOUT_MS = 120_000;

/** 画面の状態を確かめ直す間隔 (ミリ秒) */
const WAIT_INTERVAL_MS = 100;

/** ICE の候補が集まるのを待つ時間の上限 (ミリ秒)。e2e-tests の main.ts と同じ値を使う */
const ICE_GATHERING_TIMEOUT_MS = 10_000;

/** タブの画面から読み取った状態 */
interface TabState {
  /** ストアを開き終えているかどうか */
  readonly ready: boolean;
  /** 「すべて削除する」を押せるかどうか。操作の途中は押せない */
  readonly idle: boolean;
  /** 失敗の内容を表示しているかどうか */
  readonly failed: boolean;
  /** 収集しているかどうか */
  readonly collecting: boolean;
  /** 画面に表示している、確定済みのセグメントのパス */
  readonly segmentPaths: readonly string[];
  /** 「追加した行」の値 */
  readonly appendedRows: number;
  /** 捨てた行がないかどうか */
  readonly noDroppedRows: boolean;
  /** 画面に表示されている失敗の内容 */
  readonly errors: readonly string[];
}

/** 画面に表示している SQL から、iceberg_scan に渡している版を取り出す */
function versionOf(sql: string): string | undefined {
  return /version = '(?<version>\d+)'/u.exec(sql)?.groups?.["version"];
}

/** タブの画面から状態を読み取る */
async function readTab(tab: Page): Promise<TabState> {
  const appendedText = await tab
    .getByText("追加した行", { exact: true })
    .locator("xpath=following-sibling::div[1]")
    .textContent();
  return {
    ready: await tab.getByText(READY, { exact: true }).isVisible(),
    idle: await tab.getByRole("button", { name: "すべて削除する" }).isEnabled(),
    // 失敗の内容は、画面の下に重ねる p 要素に表示される (app.tsx の Status)
    failed: (await tab.locator("p.fixed").count()) > 0,
    collecting: await tab.getByRole("button", { name: "収集を止める" }).isVisible(),
    segmentPaths: await tab
      .locator("tr[data-files]")
      .evaluateAll((rows) =>
        rows.flatMap((row) => (row.dataset["files"] ?? "").split("\n").filter(Boolean)),
      ),
    // 3 桁ごとの区切りを取り除いて数にする
    appendedRows: Number((appendedText ?? "").replaceAll(/\D/gu, "")),
    noDroppedRows: await tab.getByText(NO_DROPPED_ROWS, { exact: true }).isVisible(),
    errors: await tab.locator("p.fixed").allTextContents(),
  };
}

/**
 * 条件を満たす値が得られるまで、一定の間隔で読み直して待つ
 *
 * 画面の状態は、ページの中の非同期の処理が終わるたびに変わる。スペックの側で読み直す。
 * `description` は、待っている条件を「〜こと」の形で書く。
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

/** 操作を受け付けられる状態で、失敗の表示もないかどうか */
function isSettled(state: TabState): boolean {
  return state.ready && state.idle && !state.failed;
}

/** OPFS にある、ストアのディレクトリの下のファイルのパスを列挙する */
function listStoreFiles(tab: Page): Promise<string[]> {
  return tab.evaluate(async (directoryName) => {
    const origin = await navigator.storage.getDirectory();
    let root: FileSystemDirectoryHandle;
    try {
      root = await origin.getDirectoryHandle(directoryName);
    } catch (error) {
      // ディレクトリごと削除された後は、ファイルがない
      if (error instanceof DOMException && error.name === "NotFoundError") {
        return [];
      }
      throw error;
    }
    const paths: string[] = [];
    const walk = async (directory: FileSystemDirectoryHandle, prefix: string): Promise<void> => {
      for await (const [name, handle] of directory.entries()) {
        const path = `${prefix}${name}`;
        if (handle.kind === "directory") {
          await walk(handle, `${path}/`);
        } else {
          paths.push(path);
        }
      }
    };
    await walk(root, "");
    return paths;
  }, STORE_DIRECTORY);
}

/**
 * ICE の候補を集められるかどうか
 *
 * ローカルネットワークへのアクセスが許可されていない環境では、ICE の候補の収集が完了せず、
 * ループバックの接続を張れない。CI の macOS のランナーがこれに当たる。
 */
function loopbackAvailable(tab: Page): Promise<boolean> {
  return tab.evaluate(async (timeoutMs) => {
    const peer = new RTCPeerConnection();
    try {
      const { promise: gathered, resolve: resolveGathered } = Promise.withResolvers<boolean>();
      const timer = setTimeout(() => {
        resolveGathered(false);
      }, timeoutMs);
      peer.addEventListener("icecandidate", (event) => {
        // 候補が 1 つでも集まれば、ループバックの接続を張れる見込みがある
        clearTimeout(timer);
        resolveGathered(event.candidate !== null);
      });
      peer.createDataChannel("probe");
      await peer.setLocalDescription(await peer.createOffer());
      return await gathered;
    } finally {
      peer.close();
    }
  }, ICE_GATHERING_TIMEOUT_MS);
}

/**
 * 収集を始め、行が追加されたらコミットし、確定済みのセグメントのパスを返す
 *
 * 収集はそのまま続けるため、コミットの後に追加した行は、確定していないまま残る。
 */
async function collectAndCommit(tab: Page): Promise<readonly string[]> {
  await tab.getByRole("button", { name: "収集を始める" }).click();
  await waitUntil(
    "収集した行が追加されること",
    () => readTab(tab),
    (state) => state.appendedRows > 0,
  );
  await tab.getByRole("button", { name: "今すぐコミットする" }).click();
  const committed = await waitUntil(
    "コミットした行が確定済みのセグメントとして表示されること",
    () => readTab(tab),
    (state) => state.segmentPaths.length > 0,
  );
  // コミットの後にも行が追加され、確定していないセグメントがある状態にする
  await waitUntil(
    "コミットの後にも行が追加されること",
    () => readTab(tab),
    (state) => state.appendedRows > committed.appendedRows,
  );
  return committed.segmentPaths;
}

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
    await page.goto("/");
    await collector.goto("/");
    await page.getByText(READY, { exact: true }).waitFor();
    await collector.getByText(READY, { exact: true }).waitFor();
    // データがない間も、画面には iceberg_scan の呼び出しを出す
    const initialSql = await page.locator("textarea").inputValue();
    assert.ok(initialSql.includes("iceberg_scan("), "初期表示の SQL に iceberg_scan がない");

    // まとめる対象がないときは、何もしないことを知らせる
    await page.getByRole("button", { name: "今すぐまとめる" }).click();
    await page.getByText("まとめる対象がありません", { exact: true }).waitFor();

    test.skip(!(await loopbackAvailable(collector)), "ICE の候補を収集できない環境がある");

    // 確定済みのセグメントと、確定していない行の両方がある状態で削除する
    const versionBeforeCommit = versionOf(await collector.locator("textarea").inputValue());
    await collectAndCommit(collector);
    // 版が進んでも、画面の SQL は現在のスナップショットに結び直される
    await waitUntil(
      "表示中の SQL の版が進むこと",
      () => collector.locator("textarea").inputValue(),
      (sql) => {
        const version = versionOf(sql);
        return version !== undefined && version !== versionBeforeCommit;
      },
    );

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
    const compactNotice = await collector
      .getByText(/ファイルをまとめました|まとめる対象がありません/u)
      .first()
      .textContent();
    if (compactNotice?.includes("ファイルをまとめました") === true) {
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
    const remaining = await listStoreFiles(page);
    // 空のストアを開き直すので、カタログとディレクトリの対応を記録するファイルだけは作り直す。
    assert.deepEqual(remaining, ["iceberg-catalog"], "削除後にデータファイルが残っている");

    // 開き直したストアに、もう一度溜められる。新しいセグメントは OPFS に実在する。
    // ID は partition と連番から作るため、ストアを作り直すと削除前と同じ値になり得る。
    // そのため、ID ではなく、表示中のセグメント数と OPFS のファイル数の一致で確かめる
    const pathsAfterClear = await collectAndCommit(collector);
    assert.ok(pathsAfterClear.length > 0, "新しいセグメントが表示されていない");
    const stored = await listStoreFiles(collector);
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

    // 開き直したストアの集計でも、Hive のパーティション列が OPFS のディレクトリ名と一致する。
    // ファイル一覧は集計の完了前に表示されるため、処理が終わってから集計例を選ぶ。
    await waitUntil("コミット後の集計が終わること", () => readTab(collector), isSettled);
    const path = stored.find((file) => file.endsWith(".parquet"));
    const partition = /\/partition_ms=(?<width>\d+)\/partition_start_ms=(?<start>\d+)\//u.exec(
      path ?? "",
    )?.groups;
    const partitionWidth = partition?.["width"];
    const partitionStart = partition?.["start"];
    assert.ok(
      partitionWidth !== undefined && partitionStart !== undefined,
      `Hive のパスが見つからない: ${path}`,
    );
    assert.equal(
      partitionWidth,
      String(PARTITION_MS),
      `サンプルのパーティション幅が 1 分ではない: path=${path}`,
    );

    await collector.getByRole("button", { name: "パーティションごとの行数" }).click();
    const partitionRow = collector
      .getByRole("row")
      .filter({ has: collector.getByRole("cell", { name: partitionStart, exact: true }) })
      .filter({ has: collector.getByRole("cell", { name: partitionWidth, exact: true }) });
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

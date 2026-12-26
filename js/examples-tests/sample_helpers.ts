// サンプルのテストで共有する、画面の状態の読み取りと操作。
//
// `.spec.ts` から `.spec.ts` を import すると、テストが二重に登録される。共有する処理は
// このファイルへ置く。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

/** ストアを開いたときに表示される文言。サンプルの app.tsx と同じ文言を使う */
export const READY = "ストアを開きました";

/** 捨てた行がないときに表示される文言。サンプルの app.tsx と同じ文言を使う */
const NO_DROPPED_ROWS = "捨てた行はありません。";

/**
 * 画面の状態が変わるのを待つ時間の上限 (ミリ秒)
 *
 * 削除は、ほかのタブがストアを閉じるのを最大 10 秒待つ。それより長く取る。
 */
export const WAIT_TIMEOUT_MS = 20_000;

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
  /** 最後の操作の結果として表示されている知らせ。表示していなければ空文字列 */
  readonly notice: string;
}

/** タブの画面から状態を読み取る */
export async function readTab(tab: Page): Promise<TabState> {
  const appendedText = await tab
    .getByText("追加した行", { exact: true })
    .locator("xpath=following-sibling::div[1]")
    .textContent();
  // まとめる操作の結果は、対象がない場合も含めて画面の下に表示される
  const notice = tab.getByText(/ファイルをまとめました|まとめる対象がありません/u);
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
    notice: (await notice.count()) > 0 ? ((await notice.first().textContent()) ?? "") : "",
  };
}

/**
 * 条件を満たす値が得られるまで、一定の間隔で読み直して待つ
 *
 * 画面の状態は、ページの中の非同期の処理が終わるたびに変わる。スペックの側で読み直す。
 * `description` は、待っている条件を「〜こと」の形で書く。
 */
export async function waitUntil<Value>(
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
export function isSettled(state: TabState): boolean {
  return state.ready && state.idle && !state.failed;
}

/** OPFS にある、指定したストアのディレクトリの下のファイルのパスを列挙する */
export function listStoreFiles(tab: Page, directoryName: string): Promise<string[]> {
  return tab.evaluate(async (directory) => {
    const origin = await navigator.storage.getDirectory();
    let root: FileSystemDirectoryHandle;
    try {
      root = await origin.getDirectoryHandle(directory);
    } catch (error) {
      // ディレクトリごと削除された後は、ファイルがない
      if (error instanceof DOMException && error.name === "NotFoundError") {
        return [];
      }
      throw error;
    }
    const paths: string[] = [];
    const walk = async (target: FileSystemDirectoryHandle, prefix: string): Promise<void> => {
      for await (const [name, handle] of target.entries()) {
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
  }, directoryName);
}

/**
 * ICE の候補を集められるかどうか
 *
 * ローカルネットワークへのアクセスが許可されていない環境では、ICE の候補の収集が完了せず、
 * ループバックの接続を張れない。CI の macOS のランナーがこれに当たる。
 */
export function loopbackAvailable(tab: Page): Promise<boolean> {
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
export async function collectAndCommit(tab: Page): Promise<readonly string[]> {
  await tab.getByRole("button", { name: "収集を始める" }).click();
  await waitUntil(
    "収集した行が追加されること",
    () => readTab(tab),
    (state) => state.appendedRows > 0,
  );
  await tab.getByRole("button", { name: "今すぐ保存する" }).click();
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

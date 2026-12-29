// Chromium の CTAP2 認証器で WebAuthn の登録と本人確認を行う。
// PRF の結果や暗号鍵はテスト側に取り出さず、再読み込み後も同じデータを読めることで確認する。

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

import type { CDPSession, Page } from "@playwright/test";

import { test } from "../e2e-tests/fixtures.ts";

/** テストごとに、ページのコンソールと例外の記録を集める */
const recordsByPage = new WeakMap<Page, string[]>();

test.beforeEach(({ page }) => {
  const records: string[] = [];
  page.on("console", (message) => {
    records.push(`console.${message.type()}: ${message.text()}`);
  });
  page.on("pageerror", (error) => {
    records.push(`pageerror: ${error.message}`);
  });
  recordsByPage.set(page, records);
});

/**
 * 失敗したときに、画面の状態とコンソールの記録を CI のログへ残す。
 * ブラウザだけで起きる問題は、この記録がないと原因を特定できない。
 */
test.afterEach(async ({ page }, testInfo) => {
  if (testInfo.status === testInfo.expectedStatus) {
    return;
  }
  const status = await page
    .getByRole("status")
    .textContent()
    .catch(() => "(取得できません)");
  process.stdout.write(
    `--- 画面の状態\n${status}\n--- 記録\n${(recordsByPage.get(page) ?? []).join("\n")}\n`,
  );
});

async function installAuthenticator(page: Page, hasPrf: boolean) {
  const session = await page.context().newCDPSession(page);
  await session.send("WebAuthn.enable");
  const { authenticatorId } = await session.send("WebAuthn.addVirtualAuthenticator", {
    options: {
      protocol: "ctap2",
      ctap2Version: "ctap2_1",
      transport: "internal",
      hasResidentKey: true,
      hasUserVerification: true,
      isUserVerified: true,
      hasPrf,
    },
  });
  return { session, authenticatorId };
}

/** 画面からは確認できない認証器側の削除を、秘密鍵を取得せずに検証する。 */
function waitForDeletion(session: CDPSession): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  session.once("WebAuthn.credentialDeleted", () => {
    resolve();
  });
  return promise;
}

/** 表示だけでなく、保存先にある Parquet ファイルの先頭を直接確認する。 */
function storedHeaders(page: Page): Promise<string[]> {
  return page.evaluate(async () => {
    const found: string[] = [];
    async function collect(directory: FileSystemDirectoryHandle): Promise<void> {
      for await (const [name, handle] of directory.entries()) {
        if (handle.kind === "directory") {
          await collect(handle);
        } else if (name.endsWith(".parquet")) {
          // 保存先は受付時刻だけで分ける。void では保持期限が効かず、値で分けると処理時間が漏れる。
          if (!/^\d+$/u.test(directory.name) || Number(directory.name) % 3_600_000 !== 0) {
            throw new Error("受付時刻のパーティションではありません");
          }
          const file = await handle.getFile();
          found.push(await file.slice(0, 4).text());
        }
      }
    }
    const origin = await navigator.storage.getDirectory();
    for await (const [name, handle] of origin.entries()) {
      if (name === "ake-example-encryption" && handle.kind === "directory") {
        await collect(handle);
      }
    }
    return found;
  });
}

/** 3 通りの集計が一致することを確かめ、合計の行数を返す */
async function checkTotals(page: Page): Promise<number> {
  const status = page.getByRole("status");
  await status.filter({ hasText: /集計が完了|失敗/u }).waitFor();
  assert.match((await status.textContent()) ?? "", /集計が完了/u);
  // Iceberg 経由の読み取りでも、ファイルを復号するための鍵名を指定している。
  const sql = (await page.locator("pre code").first().textContent()) ?? "";
  assert.match(sql, /iceberg_scan\(/u);
  assert.match(sql, /encryption_config = \{footer_key: 'demo'\}/u);
  // 実行した SQL は Shiki でハイライトされている
  assert.ok(
    (await page.locator("pre.shiki code span[style]").count()) > 0,
    "Iceberg 拡張で実行した SQL がハイライトされていない",
  );
  const results = page.getByRole("table", { name: "統計情報の集計" });
  const cells = await results.getByRole("cell").allTextContents();
  assert.ok(cells.length >= 3, "種類ごとの結果がない");
  assert.equal(cells.length % 3, 0, "3 通りの列がない");
  let total = 0;
  for (let index = 0; index < cells.length; index += 3) {
    const [iceberg, parquet, ake] = cells.slice(index, index + 3);
    // 3 通りの行数が種類ごとに一致する
    assert.equal(iceberg, parquet);
    assert.equal(iceberg, ake);
    assert.match(ake ?? "", /^[1-9][0-9]*$/u);
    total += Number(ake);
  }
  assert.ok(total > 0, "統計情報の行がない");
  // 鍵を登録しない場合の集計は失敗する
  await page.getByRole("heading", { name: "鍵を登録しない場合" }).waitFor();
  const withoutKey = (await page.locator("pre code").nth(1).textContent()) ?? "";
  assert.notEqual(withoutKey, "失敗しませんでした", "鍵を登録しない集計が失敗していない");
  return total;
}

/** 一覧の n 番目のファイルのボタンを押し、ダウンロードしたファイルの先頭 4 バイトを返す */
async function downloadFile(page: Page, rowIndex: number, buttonName: string): Promise<string> {
  const table = page.getByRole("table", { name: "保存済みの Parquet ファイル" });
  const row = table.getByRole("row").nth(rowIndex);
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    row.getByRole("button", { name: buttonName }).click(),
  ]);
  await page.getByRole("status").filter({ hasText: "ダウンロードしました" }).waitFor();
  const path = await download.path();
  if (path === null) {
    throw new Error("ダウンロードしたファイルのパスがありません");
  }
  const bytes = await readFile(path);
  return bytes.subarray(0, 4).toString("latin1");
}

/** 収集を始め、行が追加されてから止める */
async function collectStats(page: Page): Promise<void> {
  await page.getByRole("button", { name: "収集を始める" }).click();
  await page.getByRole("status").filter({ hasText: "WebRTC の統計情報を収集しています" }).waitFor();
  await page.getByText(/追加した行: [1-9][0-9]*/u).waitFor();
  // 収集を止める前から、自動で確定されたファイルと行数が一覧に反映される
  await page.getByText(/行数 [1-9][0-9,]* 行/u).waitFor();
  await page
    .getByRole("table", { name: "保存済みの Parquet ファイル" })
    .getByRole("row")
    .nth(1)
    .waitFor();
  await page.getByRole("button", { name: "収集を止める" }).click();
  await page.getByRole("status").filter({ hasText: "収集を止めました" }).waitFor();
}

test("パスキーで暗号化したストアに WebRTC の統計情報を収集し、再読み込み後も集計できる", async ({
  page,
}) => {
  const { session } = await installAuthenticator(page, true);
  await page.goto("/index.html");
  await page.getByRole("link", { name: "Ake で暗号化のサンプル" }).click();
  await page.waitForURL("**/encryption/");
  const collect = page.getByRole("button", { name: "収集を始める" });
  const read = page.getByRole("button", { name: "保存済みのデータを集計" });
  const getKey = page.getByRole("button", { name: "鍵を取得する" });
  assert.ok(await collect.isDisabled());
  assert.ok(await getKey.isDisabled());
  await page.getByRole("button", { name: "パスキーを登録" }).click();
  // 登録が終わるまで、ほかの操作は受け付けない。完了の表示を待ってから次へ進む
  await page.getByRole("status").filter({ hasText: "パスキーを登録しました" }).waitFor();
  // 鍵を取得するまで、収集はできない
  assert.ok(await collect.isDisabled());
  // 鍵を取得する前に集計を押すと、保存済みのデータが無いため失敗する
  await read.click();
  await page.getByRole("status").filter({ hasText: "保存済みのデータはありません" }).waitFor();
  assert.deepEqual(await storedHeaders(page), []);
  await getKey.click();
  await page.getByRole("status").filter({ hasText: "鍵を取得しました" }).waitFor();
  await page.getByText("鍵を取得済み").waitFor();
  assert.ok(await collect.isEnabled());
  // 収集する前の集計では、空のファイルを作らない。
  await read.click();
  await page.getByRole("status").filter({ hasText: "保存済みのデータはありません" }).waitFor();
  assert.deepEqual(await storedHeaders(page), []);

  await collectStats(page);
  // 保存済みのデータの節に、いまのファイルの一覧と行数が表示される
  const filesTable = page.getByRole("table", { name: "保存済みの Parquet ファイル" });
  const listedFiles = (await filesTable.getByRole("row").count()) - 1;
  const stored = await storedHeaders(page);
  assert.ok(stored.length > 0);
  assert.equal(listedFiles, stored.length, "一覧のファイル数が保存先と一致しない");
  await page.getByText(/行数 [1-9][0-9,]* 行/u).waitFor();
  await read.click();
  const before = await checkTotals(page);
  // 1 ファイルずつ、復号した Parquet をダウンロードできる (PAR1 で始まる)
  assert.equal(await downloadFile(page, 1, "復号した"), "PAR1");
  // 鍵を破棄すると、収集はできなくなり、復号した Parquet もダウンロードできない
  await page.getByRole("button", { name: "鍵を破棄する" }).click();
  await page.getByRole("status").filter({ hasText: "鍵を破棄しました" }).waitFor();
  assert.ok(await collect.isDisabled());
  // 鍵を破棄すると、一覧のファイルは残ったまま行数だけ分からなくなる
  await page.getByText("行数は鍵を取得すると表示されます").waitFor();
  assert.ok(await page.getByRole("button", { name: "復号した" }).first().isDisabled());
  // 暗号化された Parquet は鍵が無くても 1 ファイルずつダウンロードでき、PARE で始まる
  assert.equal(await downloadFile(page, 1, "暗号化したまま"), "PARE");
  // 鍵が無い状態で集計を押すと、赤で失敗の内容が出る
  await read.click();
  const lockedError = page.getByRole("status").filter({ hasText: "鍵がないため集計できません" });
  await lockedError.waitFor();
  assert.match((await lockedError.textContent()) ?? "", /store encryption key is required/u);
  assert.match((await lockedError.getAttribute("class")) ?? "", /bg-red-50/u);
  // 暗号化された Parquet だけが保存されている
  const headers = await storedHeaders(page);
  assert.ok(headers.length > 0 && headers.every((header) => header === "PARE"));

  // ページを読み込み直すと鍵は消えるので、もう一度鍵を取得して同じストアを開く。
  await page.reload();
  assert.ok(await collect.isDisabled());
  await getKey.click();
  await page.getByRole("status").filter({ hasText: "鍵を取得しました" }).waitFor();
  await read.click();
  assert.equal(await checkTotals(page), before);

  // もう一度収集して、行が増えることを確かめる
  await collectStats(page);
  await read.click();
  const after = await checkTotals(page);
  assert.ok(after > before, "収集の後で行が増えていない");

  // 誤って押しても、確認を取り消せば登録と保存データは残る。
  const remove = page.getByRole("button", { name: "パスキーとデータを削除" });
  page.once("dialog", (dialog) => {
    void dialog.dismiss();
  });
  await remove.click();
  assert.ok(await read.isEnabled());
  const kept = await storedHeaders(page);
  assert.ok(kept.length > 0);

  // 保存したデータだけを削除できる。パスキーの登録情報は残る
  const clear = page.getByRole("button", { name: "すべて削除する" });
  page.once("dialog", (dialog) => {
    void dialog.dismiss();
  });
  await clear.click();
  const keptAfterCancel = await storedHeaders(page);
  assert.ok(keptAfterCancel.length > 0);
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await clear.click();
  await page
    .getByRole("status")
    .filter({ hasText: "保存したデータをすべて削除しました" })
    .waitFor();
  assert.deepEqual(await storedHeaders(page), []);
  // 登録情報と鍵は残っているので、鍵を取得し直さずに収集をやり直せる
  assert.ok(await collect.isEnabled());

  // 削除通知は端末での処理を保証しない。ここでは通知に従う Chromium の認証器を使う。
  const deleted = waitForDeletion(session);
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await remove.click();
  await page.getByRole("status").filter({ hasText: "パスキーの削除を依頼しました" }).waitFor();
  await deleted;
  assert.deepEqual(await storedHeaders(page), []);
  await page.reload();
  // 登録情報が消えたので、鍵を取得することも収集することもできない
  assert.ok(await page.getByRole("button", { name: "鍵を取得する" }).isDisabled());
  assert.ok(await collect.isDisabled());
  // 登録情報がなくなった後も、管理画面で探すホスト名と登録名を確認できる。
  const help = page.locator("details");
  await help.locator("summary").click();
  const { hostname } = new URL(page.url());
  const guidance = help.getByText("Ake Parquet").filter({ hasText: hostname });
  assert.ok(await guidance.isVisible());
  await page.getByRole("button", { name: "パスキーを登録" }).click();
  await remove.waitFor();
  await page.getByRole("status").filter({ hasText: "パスキーを登録しました" }).waitFor();
  // 登録し直した後も、鍵を取得するまでは収集できない
  assert.ok(await collect.isDisabled());
  await page.getByRole("button", { name: "鍵を取得する" }).click();
  await page.getByRole("status").filter({ hasText: "鍵を取得しました" }).waitFor();
  assert.ok(await collect.isEnabled());
});

test("事前に予備を登録すると、元のパスキーを失っても同じストアを集計して追記できる", async ({
  page,
}) => {
  const { session, authenticatorId } = await installAuthenticator(page, true);
  await page.goto("/encryption/");
  await page.getByRole("button", { name: "パスキーを登録" }).click();
  const collect = page.getByRole("button", { name: "収集を始める" });
  // 登録が終わるまで、ほかの操作は受け付けない。完了の表示を待ってから次へ進む
  await page.getByRole("status").filter({ hasText: "パスキーを登録しました" }).waitFor();
  await page.getByRole("button", { name: "鍵を取得する" }).click();
  await page.getByRole("status").filter({ hasText: "鍵を取得しました" }).waitFor();
  await collectStats(page);
  await page.getByRole("button", { name: "保存済みのデータを集計" }).click();
  await checkTotals(page);
  await page.getByRole("button", { name: "予備を登録" }).click();
  const useBackup = page.getByRole("checkbox", { name: "予備のパスキーを使う" });
  await useBackup.waitFor();
  assert.ok(!(await useBackup.isChecked()));

  // 秘密鍵を含む資格情報の一覧は取得せず、登録時の公開 ID だけで元のパスキーを削除する。
  const credentialId = await page.evaluate(() => {
    const saved: unknown = JSON.parse(
      localStorage.getItem("ake-example-encryption:passkey") ?? "null",
    );
    if (
      typeof saved !== "object" ||
      saved === null ||
      !("id" in saved) ||
      typeof saved.id !== "string"
    ) {
      throw new Error("元のパスキーの登録情報がありません");
    }
    return Uint8Array.fromBase64(saved.id, { alphabet: "base64url" }).toBase64();
  });
  await session.send("WebAuthn.removeCredential", { authenticatorId, credentialId });
  await page.reload();
  await useBackup.check();
  // 予備のパスキーで鍵を取得してから集計する
  await page.getByRole("button", { name: "鍵を取得する" }).click();
  await page.getByRole("status").filter({ hasText: "鍵を取得しました" }).waitFor();
  await page.getByRole("button", { name: "保存済みのデータを集計" }).click();
  await checkTotals(page);
  await collectStats(page);
  await page.getByRole("button", { name: "保存済みのデータを集計" }).click();
  await checkTotals(page);

  // 初期化で予備の登録情報も消し、認証器にも登録解除を通知する。
  const deleted = waitForDeletion(session);
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await page.getByRole("button", { name: "パスキーとデータを削除" }).click();
  await deleted;
  await page.reload();
  assert.ok(await useBackup.isHidden());
  assert.ok(await collect.isDisabled());
  assert.deepEqual(await storedHeaders(page), []);
});

test("登録情報が壊れていても初期化でき、手動での削除手順が表示される", async ({ page }) => {
  await page.goto("/encryption/");
  // 資格情報 ID を読めない場合に、削除を依頼したと誤って表示しない。
  await page.evaluate(() => {
    localStorage.setItem("ake-example-encryption:passkey", "{");
  });
  await page.reload();
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await page.getByRole("button", { name: "パスキーとデータを削除" }).click();
  const status = page.getByRole("status").filter({ hasText: "削除は依頼できませんでした" });
  await status.waitFor();
  assert.match((await status.textContent()) ?? "", /パスキーの管理画面/u);
  await page.reload();
  assert.ok(await page.getByRole("button", { name: "パスキーを登録" }).isEnabled());
});

test("PRF 非対応の場合は作成直後のパスキーを削除し、保存を有効にしない", async ({ page }) => {
  const { session } = await installAuthenticator(page, false);
  await page.goto("/encryption/");
  const deleted = waitForDeletion(session);
  await page.getByRole("button", { name: "パスキーを登録" }).click();
  await page.getByRole("status").filter({ hasText: "PRF に対応していません" }).waitFor();
  await deleted;
  assert.ok(await page.getByRole("button", { name: "収集を始める" }).isDisabled());
  assert.deepEqual(await storedHeaders(page), []);
});

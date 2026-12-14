// 配布物 (dist) を相手に、公開 API だけで保存と読み取りができることを確かめる。
//
// 低レベル Store、エンジン、OPFS、カタログの直接操作は公開していない。ここでは
// Store と読み取り専用の Parquet API だけを使う。

import assert from "node:assert/strict";

import type { Page } from "@playwright/test";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** テストページを開き、公開される関数が使えるようになるまで待つ */
async function openPage(page: Page): Promise<void> {
  await page.goto("/public.html");
  await page.waitForFunction(() => "publicAkeTest" in window);
}

test("公開 API で行を保存し、Iceberg と Parquet として読み取れる", async ({ page }) => {
  const directory = storeDirectory("public-api");
  await openPage(page);

  await page.evaluate((options) => window.publicAkeTest.openStore(options), { directory });
  await page.evaluate(() => window.publicAkeTest.appendRows(0, 1));
  await page.evaluate(() => window.publicAkeTest.commit());
  await page.evaluate(() => window.publicAkeTest.appendRows(1, 2));
  await page.evaluate(() => window.publicAkeTest.commit());

  // 公開されているセグメントは、Iceberg のカタログが参照しているものだけである
  const segments = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(segments.length, 2);
  const [first, second] = segments;
  assert.ok(first !== undefined, "1 つ目のセグメントが無い");
  assert.ok(second !== undefined, "2 つ目のセグメントが無い");
  assert.equal(Number(first.rows) + Number(second.rows), 3);
  assert.match(first.path, /\/0000\d{2}(?:-0000\d{2})?\.parquet$/u);
  assert.match(second.path, /\/0000\d{2}(?:-0000\d{2})?\.parquet$/u);

  // withSnapshot はコールバックの後にスナップショットを閉じる
  assert.equal(await page.evaluate(() => window.publicAkeTest.scopedSegmentCount()), 2);

  // 現在の版は Iceberg v3 で、2 つのデータファイルを参照している
  const metadata = await page.evaluate(() => window.publicAkeTest.metadata());
  assert.equal(metadata.version, 2);
  assert.equal(metadata.formatVersion, 3);
  assert.equal(metadata.dataFiles, 2);
  // 1 回目のコミットで保存した行も、最新版から読める
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [0, 1, 2]);
  // 2 つのセグメントをまとめ、カタログを新しい版へ切り替える
  const compacted = await page.evaluate(() => window.publicAkeTest.compact());
  assert.equal(compacted.compacted, 1);
  assert.equal(compacted.replaced, 2);
  const compactedMetadata = await page.evaluate(() => window.publicAkeTest.metadata());
  assert.equal(compactedMetadata.version, 3);
  assert.equal(compactedMetadata.dataFiles, 1);

  // 確定済みの Parquet は、公開 API の読み取り専用 API でも読める
  const footer = await page.evaluate(() => window.publicAkeTest.footer());
  assert.equal(footer.numRows, 3);
  // ユーザーのカラム、パーティションのカラム、行リネージの 2 カラム
  assert.equal(footer.columns, 11);

  // 開き直しても、公開されている行は残る
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((options) => window.publicAkeTest.openStore(options), { directory });
  const reopened = await page.evaluate(() => window.publicAkeTest.segments());
  assert.equal(reopened.length, 1, JSON.stringify(reopened));
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.metadata()), compactedMetadata);
  // エンジンの復旧直後は SegmentInfo.rows が未確定のため、Parquet の Footer で行数を確かめる
  const reopenedFooter = await page.evaluate(() => window.publicAkeTest.footer());
  assert.equal(reopenedFooter.numRows, 3);
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((name) => window.publicAkeTest.destroy(name), directory);
});

test("暗号化したストアを開き直して追記しても既存の暗号文は変わらない", async ({ page }) => {
  const directory = storeDirectory("public-encryption");
  page.on("console", (message) => {
    process.stdout.write(`console: ${message.text()}\n`);
  });
  await openPage(page);

  // 鍵はブラウザ内にだけ置く。ファイルの統合と通常の追記を区別するため、自動統合を止める。
  const result = await page.evaluate(async (name) => {
    const api = window.publicAkeTest;
    const encryption = crypto.getRandomValues(new Uint8Array(32));
    const options = { directory: name, encryption, compaction: { automatic: false } };
    async function appendOne(id: number) {
      // ハングしたときに、どの操作で止まったかを CI のログで分かるようにする
      // eslint-disable-next-line no-console
      console.log(`step: openStore ${id}`);
      await api.openStore(options);
      try {
        // eslint-disable-next-line no-console
        console.log(`step: appendRows ${id}`);
        await api.appendRows(id, 1);
        // eslint-disable-next-line no-console
        console.log(`step: commit ${id}`);
        await api.commit();
        // eslint-disable-next-line no-console
        console.log(`step: storedFiles ${id}`);
        return { files: await api.storedFiles(), ids: await api.readIds() };
      } finally {
        // eslint-disable-next-line no-console
        console.log(`step: close ${id}`);
        await api.close();
      }
    }
    try {
      const before = await appendOne(1);
      const after = await appendOne(2);
      // 再暗号化すると IV が変わる。復号結果だけでなく同じパスの全バイトを比較する。
      const unchanged = [...before.files].every(([path, bytes]) => {
        const stored = after.files.get(path);
        return (
          stored?.length === bytes.length && bytes.every((byte, index) => byte === stored[index])
        );
      });
      const decoder = new TextDecoder();
      const headers = [...after.files.values()].map((bytes) =>
        decoder.decode(bytes.subarray(0, 4)),
      );
      return { previous: before.files.size, unchanged, headers, ids: [before.ids, after.ids] };
    } finally {
      encryption.fill(0);
      await api.destroy(name);
    }
  }, directory);
  assert.equal(result.previous, 1);
  assert.ok(result.unchanged, "追記前のファイルが消失したか、暗号文が変更された");
  assert.deepEqual(result.headers, ["PARE", "PARE"]);
  assert.deepEqual(result.ids, [[1], [1, 2]]);
});

test("平文からの移行と鍵更新は元のストアを変更せず、削除位置も引き継ぐ", async ({ page }) => {
  await openPage(page);
  const result = await page.evaluate(
    async ([plain, encrypted, rotated]) => {
      const api = window.publicAkeTest;
      const first = {
        directory: encrypted,
        encryption: crypto.getRandomValues(new Uint8Array(32)),
      };
      const next = { directory: rotated, encryption: crypto.getRandomValues(new Uint8Array(32)) };
      const source = { directory: plain };
      // page.evaluate の外の関数はブラウザ内から呼べない。
      const mismatch = /key mismatch/u;
      const keyMismatch = async (operation: Promise<unknown>) => {
        try {
          await operation;
          return false;
        } catch (error) {
          return error instanceof Error && mismatch.test(error.message);
        }
      };
      const read = async (options: Parameters<typeof api.openStore>[0]) => {
        await api.openStore(options);
        try {
          return await api.readIds();
        } finally {
          await api.close();
        }
      };
      try {
        await api.openStore(source);
        try {
          await api.appendRows(1, 4);
          await api.commit();
          await api.deleteRows([2, 4]);
        } finally {
          await api.close();
        }
        await api.copyEncrypted(source, first);
        // 移行元の鍵の照合が終わるまで、移行先を作らない。同じ移行先で再試行できる。
        const wrongSource = await keyMismatch(
          api.copyEncrypted({ ...first, encryption: next.encryption }, next),
        );
        await api.copyEncrypted(first, next);
        const wrongKey = await keyMismatch(read({ ...next, encryption: first.encryption }));
        await api.openStore({ ...next, compaction: { automatic: false } });
        let copied;
        try {
          const exported = await api.checkEncryptedExport(rotated);
          await api.appendRows(5, 1);
          await api.commit();
          const files = await api.storedFiles();
          const headers = [...files.values()].map((bytes) =>
            new TextDecoder().decode(bytes.subarray(0, 4)),
          );
          copied = { exported, headers, ids: await api.readIds() };
        } finally {
          await api.close();
        }
        // 移行先の追記は、どちらの移行元にも影響しない。
        return {
          ...copied,
          wrongSource,
          wrongKey,
          plainIds: await read(source),
          firstIds: await read(first),
        };
      } finally {
        first.encryption.fill(0);
        next.encryption.fill(0);
        for (const directory of [plain, encrypted, rotated]) {
          await api.destroy(directory);
        }
      }
    },
    [storeDirectory("plain"), storeDirectory("encrypted"), storeDirectory("rotated")] as const,
  );
  assert.deepEqual(result, {
    wrongSource: true,
    wrongKey: true,
    exported: true,
    headers: ["PARE", "PARE"],
    ids: [1, 3, 5],
    plainIds: [1, 3],
    firstIds: [1, 3],
  });
});

test("公開 API で削除した行を読み取りから除外する", async ({ page }) => {
  const directory = storeDirectory("public-delete");
  await openPage(page);

  await page.evaluate((options) => window.publicAkeTest.openStore(options), { directory });
  await page.evaluate(() => window.publicAkeTest.appendRows(1, 5));
  await page.evaluate(() => window.publicAkeTest.commit());

  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 2, 3, 4, 5]);
  assert.equal(await page.evaluate(() => window.publicAkeTest.deleteRows([2, 4])), 2);
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 3, 5]);

  // 開き直しても、カタログの削除ベクターが読み取りに適用される
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((options) => window.publicAkeTest.openStore(options), { directory });
  assert.deepEqual(await page.evaluate(() => window.publicAkeTest.readIds()), [1, 3, 5]);
  await page.evaluate(() => window.publicAkeTest.close());
  await page.evaluate((name) => window.publicAkeTest.destroy(name), directory);
});

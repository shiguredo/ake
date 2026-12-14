// 一時的な調査用。WebKit で暗号化したストアを開くときに、どこで止まるかを切り分ける。
// 原因を特定したら削除する。

import { test } from "./fixtures.ts";

test("暗号化したストアを開く手順を 1 つずつ確かめる", async ({ page }) => {
  page.on("console", (message) => {
    process.stdout.write(`console: ${message.text()}\n`);
  });
  await page.goto("/public.html");
  await page.evaluate(async () => {
    /** どこまで進んだかを CI のログに残す */
    const prefix = "probe";
    const log = (step: string): void => {
      // eslint-disable-next-line no-console
      console.log(`${prefix}: ${step}`);
    };
    log("importKey");
    const key = await crypto.subtle.importKey("raw", new Uint8Array(32), "AES-GCM", false, [
      "encrypt",
      "decrypt",
    ]);
    log("encrypt");
    await crypto.subtle.encrypt(
      { name: "AES-GCM", iv: crypto.getRandomValues(new Uint8Array(12)) },
      key,
      new Uint8Array(1),
    );
    log("opfs");
    const root = await navigator.storage.getDirectory();
    const directory = await root.getDirectoryHandle("probe", { create: true });
    log("walk");
    for await (const [name] of directory.entries()) {
      log(`entry ${name}`);
    }
    log("fileHandle");
    const handle = await directory.getFileHandle("binding.tmp", { create: true });
    log("createWritable");
    const stream = await handle.createWritable();
    log("writeBlob");
    await stream.write(new Blob([new Uint8Array(17)]));
    log("close");
    await stream.close();
    log("done");
    const api = window.publicAkeTest;
    log("plainOpen");
    await api.openStore({ directory: "probe-plain" });
    log("plainClose");
    await api.close();
    log("encryptedOpen");
    await api.openStore({ directory: "probe-encrypted", encryption: new Uint8Array(32) });
    log("encryptedClose");
    await api.close();
    log("end");
  });
});

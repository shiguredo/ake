// 一時的な調査用。WebKit で暗号化したストアを開くときに、どこで止まるかを切り分ける。
// 原因を特定したら削除する。

import { test } from "./fixtures.ts";

test("暗号化したストアを開く手順を 1 つずつ確かめる", async ({ page }) => {
  page.on("console", (message) => {
    process.stdout.write(`console: ${message.text()}\n`);
  });
  await page.goto("/tmp_probe.html");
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
    log("directOpen");
    const storage = await window.probeStorage.open("probe-direct");
    log("directBind");
    await storage.bindIcebergCatalog("probe-catalog", key);
    log("directClose");
    await storage.close();
    log("directOpenAgain");
    const again = await window.probeStorage.open("probe-direct");
    log("directVerify");
    await again.bindIcebergCatalog("probe-catalog", key);
    log("directCloseAgain");
    await again.close();
    log("end");
  });
});

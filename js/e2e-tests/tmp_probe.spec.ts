// 一時的な調査用。WebKit で暗号化したストアを開くときに、どこで止まるかを切り分ける。
// 原因を特定したら削除する。

import { test } from "./fixtures.ts";

test("暗号化したストアを開く手順を 1 つずつ確かめる", async ({ page }) => {
  page.on("console", (message) => {
    process.stdout.write(`console: ${message.text()}\n`);
  });
  await page.goto("/tmp_probe.html");
  const result = await page.evaluate(async () => {
    /** どこまで進んだかと、結果を CI のログに残す */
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
    const report: Record<string, unknown> = {};
    try {
      const cloned = structuredClone(key);
      report["clone"] = {
        isKey: cloned instanceof CryptoKey,
        extractable: cloned.extractable,
        usages: [...cloned.usages],
      };
    } catch (error) {
      report["clone"] = error instanceof Error ? error.message : String(error);
    }
    log(`structuredClone: ${JSON.stringify(report["clone"])}`);
    report["worker"] = await window
      .probeClone(key)
      .catch((error: unknown) => (error instanceof Error ? error.message : String(error)));
    log(`worker: ${JSON.stringify(report["worker"])}`);
    log("directOpen");
    const storage = await window.probeStorage.open("probe-direct");
    log("directBind");
    await storage.bindIcebergCatalog("probe-catalog", key);
    log("directClose");
    await storage.close();
    log("end");
    return report;
  });
  process.stdout.write(`result: ${JSON.stringify(result)}\n`);
});

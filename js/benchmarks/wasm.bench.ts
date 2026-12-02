// AkeEngine を直接使う wasm 単体の計測。worker と OPFS は含まない。
import { expect, test } from "@playwright/test";

test("wasm の append と flush を計測する", async ({ page }) => {
  await page.goto("/wasm.html");
  const result = await page.evaluate(() => {
    const run = window.runWasmProfile;
    if (run === undefined) {
      throw new Error("runWasmProfile is not defined");
    }
    return run();
  });
  console.log(JSON.stringify(result));
  expect(result.rows).toBe(1024);
  expect(result.cases).toHaveLength(4);
});

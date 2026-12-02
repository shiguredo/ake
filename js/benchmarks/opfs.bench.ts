// OPFS の書き込みバッチ化で、ストリームへの write が何回になるかを測る。
import { expect, test } from "@playwright/test";

test("連続した OPFS の write をまとめる", async ({ page }) => {
  await page.goto("/opfs.html");
  const result = await page.evaluate(() => {
    const run = window.runOpfsProfile;
    if (run === undefined) {
      throw new Error("runOpfsProfile is not defined");
    }
    return run();
  });
  console.log(JSON.stringify(result));
  const small = result.cases.find((opfsCase) => opfsCase.name === "small");
  const large = result.cases.find((opfsCase) => opfsCase.name === "large");
  expect(small?.writes).toBe(100);
  expect(small?.streamWrites).toBe(1);
  expect(small?.bytes).toBe(800);
  expect(large?.writes).toBe(512);
  expect(large?.streamWrites).toBeGreaterThan(1);
  expect(large?.streamWrites).toBeLessThan(512);
  expect(large?.bytes).toBe(512 * 6 * 1024);
});

// kikyo-local を相手にするブラウザの結合テストの設定。
//
// 通常の Playwright テストは e2e ジョブで実行する。この設定は、kikyo-local を
// 起動した remote-integration ジョブからだけ使う。

import { defineConfig, devices } from "@playwright/test";

/** テストページを配信する開発サーバーのポートの既定値 */
const DEFAULT_PORT = 5179;

const port = Number(process.env["AKE_REMOTE_E2E_PORT"] ?? DEFAULT_PORT);
const baseURL = `http://localhost:${port}`;

export default defineConfig({
  testDir: "e2e-tests",
  testMatch: /remote\.spec\.ts$/u,
  fullyParallel: true,
  forbidOnly: true,
  retries: 0,
  reporter: "list",
  timeout: 60_000,
  globalSetup: "./e2e-tests/remote_global_setup.ts",
  use: {
    baseURL,
  },
  projects: [
    {
      name: "chromium",
      use: {
        ...devices["Desktop Chrome"],
      },
    },
    {
      name: "webkit",
      use: {
        ...devices["Desktop Safari"],
      },
    },
  ],
  webServer: {
    command: `vp dev e2e-tests --port ${port} --strictPort`,
    url: `${baseURL}/remote.html`,
    reuseExistingServer: false,
    timeout: 60_000,
  },
});

import { defineConfig, devices } from "@playwright/test";

/** ベンチマークのページを配信する開発サーバーのポートの既定値 */
const DEFAULT_PORT = 5189;

// 既定のポートが使われている環境では、環境変数で別のポートを指定する
const port = Number(process.env["AKE_BENCH_PORT"] ?? DEFAULT_PORT);
const baseURL = `http://localhost:${port}`;

/** 計測に使うブラウザの起動オプション */
const launchArguments = [
  // カメラとマイクの代わりに、ブラウザが生成する映像と音声を使う。
  // getUserMedia() の許可を求めるダイアログも出さない
  "--use-fake-device-for-media-stream",
  "--use-fake-ui-for-media-stream",
  // ループバックの WebRTC 接続で、mDNS によるローカルアドレスの隠蔽に依存しないようにする
  "--disable-features=WebRtcHideLocalIpsWithMdns",
];

export default defineConfig({
  testDir: "benchmarks",
  testMatch: /.*\.bench\.ts$/u,
  // 計測どうしが CPU を取り合わないよう、1 つずつ順に実行する
  fullyParallel: false,
  workers: 1,
  forbidOnly: true,
  retries: 0,
  reporter: "list",
  // 1 秒に 1 回の投入を実時間で繰り返すため、1 件の計測に数分かかる
  timeout: 10 * 60_000,
  use: {
    baseURL,
  },
  projects: [
    {
      // Playwright に同梱の Chromium を、ウィンドウを表示せずに起動して計測する
      name: "chromium",
      use: {
        ...devices["Desktop Chrome"],
        launchOptions: { args: launchArguments },
      },
    },
    {
      // この環境にインストールされている Google Chrome を、ウィンドウを表示して起動して計測する。
      // 利用者が実際に使うブラウザでの値を得るためのものである
      name: "chrome",
      use: {
        ...devices["Desktop Chrome"],
        channel: "chrome",
        headless: false,
        launchOptions: { args: launchArguments },
      },
    },
  ],
  webServer: {
    command: `vp dev benchmarks --port ${port} --strictPort`,
    url: `${baseURL}/index.html`,
    reuseExistingServer: false,
    timeout: 60_000,
  },
});

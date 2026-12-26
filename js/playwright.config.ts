import { defineConfig, devices } from "@playwright/test";

/** テストページを配信する開発サーバーのポートの既定値 */
const DEFAULT_PORT = 5179;

// 既定のポートが使われている環境では、環境変数で別のポートを指定する。
// 開発サーバーは strictPort で起動するため、使われているポートを指定した場合は
// 別のアプリを相手にテストすることなく起動に失敗する。
const port = Number(process.env["AKE_E2E_PORT"] ?? DEFAULT_PORT);
const baseURL = `http://localhost:${port}`;

/** サンプルのテストページを配信する開発サーバーのポートの既定値 */
const EXAMPLES_PORT = 5190;

// サンプルのテストでも、既定のポートが使われている環境では別のポートを指定できる
const examplesPort = Number(process.env["AKE_EXAMPLES_E2E_PORT"] ?? EXAMPLES_PORT);
const examplesBaseURL = `http://localhost:${examplesPort}`;

// 配布用のビルド (dist) を使ってビルドしたテストページは、次のポートで配信する
const productionPort = port + 1;
const productionBaseURL = `http://localhost:${productionPort}`;

export default defineConfig({
  testDir: "e2e-tests",
  testMatch: /.*\.spec\.ts$/u,
  // kikyo-local を相手にするブラウザの結合テストは、remote-integration ジョブで
  // playwright.remote.config.ts を使って実行する
  testIgnore: /remote\.spec\.ts$/u,
  // OPFS と Web Locks はブラウザのコンテキストごとに独立しているため、並列に実行できる
  fullyParallel: true,
  forbidOnly: true,
  retries: 0,
  reporter: "list",
  // DuckDB-Wasm の初期化と WebRTC の接続に時間がかかる
  timeout: 60_000,
  use: {
    baseURL,
  },
  projects: [
    {
      name: "chromium",
      use: {
        ...devices["Desktop Chrome"],
        launchOptions: {
          // ループバックの WebRTC 接続で、mDNS によるローカルアドレスの隠蔽に依存しないようにする
          args: ["--disable-features=WebRtcHideLocalIpsWithMdns"],
        },
      },
    },
    {
      // モバイル Safari に近い WebKit。WebKit の既定のコンテキストは OPFS を使えないため、
      // e2e-tests/fixtures.ts が、テストごとに永続コンテキストを起動する
      name: "webkit",
      use: {
        ...devices["iPhone 17"],
        // macOS の WebKit でページがクラッシュしたときの調査用に、失敗したテストの trace を
        // 残す。trace のスクリーンショットは macOS の WebKit で IOSurface を保持して
        // WindowServer を不安定にする報告があるため、スクリーンショットは無効にする。
        trace: {
          mode: "retain-on-failure",
          screenshots: false,
          snapshots: true,
          sources: true,
        },
      },
    },
    {
      // 配布用のビルド (dist) を取り込んで本番用にビルドしたテストページを相手にする。
      // 利用側のバンドラーが、配布物のワーカーと .wasm を扱えることを確かめる
      name: "chromium-production",
      // 低レベル API は公開していないため、公開 API (IcebergStore と Parquet の読み取り)
      // だけで動くテストを選ぶ
      testMatch: ["public.spec.ts", "sql.spec.ts"],
      use: {
        ...devices["Desktop Chrome"],
        baseURL: productionBaseURL,
        launchOptions: {
          args: ["--disable-features=WebRtcHideLocalIpsWithMdns"],
        },
      },
    },
    {
      // サンプルを 2 つのタブで操作する。ほかのプロジェクトとはテストのディレクトリが違う
      name: "examples-chromium",
      testDir: "examples-tests",
      use: {
        ...devices["Desktop Chrome"],
        baseURL: examplesBaseURL,
        launchOptions: {
          args: ["--disable-features=WebRtcHideLocalIpsWithMdns"],
        },
      },
    },
    {
      // サンプルを WebKit (Safari のエンジン) で操作する。
      // WebKit の既定のコンテキストは OPFS を使えないため、fixtures.ts が
      // テストごとに永続コンテキストを起動する
      name: "examples-webkit",
      testDir: "examples-tests",
      // WebAuthn の CTAP2 認証器を操作する CDP は Chromium 専用である
      testIgnore: "**/encryption.spec.ts",
      use: {
        ...devices["Desktop Safari"],
        baseURL: examplesBaseURL,
      },
    },
  ],
  webServer: [
    {
      command: `vp dev e2e-tests --port ${port} --strictPort`,
      url: `${baseURL}/index.html`,
      // 起動済みのサーバーが別のアプリだった場合に、それを相手にテストしてしまわないようにする
      reuseExistingServer: false,
      timeout: 60_000,
    },
    {
      // 配布用のビルド (dist) をパッケージとして取り込み、テストページを本番用にビルドして
      // 配信する。先に vp run build で dist を作っておく必要がある
      command: `vp build e2e-tests && vp preview e2e-tests --port ${productionPort} --strictPort`,
      env: { AKE_E2E_DIST: "1" },
      // 配布物向けのビルドは、公開 API だけを使う public.html だけを出力する
      url: `${productionBaseURL}/public.html`,
      reuseExistingServer: false,
      timeout: 120_000,
    },
    {
      // サンプルのテストページを配信する。サンプルはソースと src/wasm を直接参照する
      command: `vp dev examples --port ${examplesPort} --strictPort`,
      url: `${examplesBaseURL}/index.html`,
      reuseExistingServer: false,
      timeout: 60_000,
    },
  ],
});

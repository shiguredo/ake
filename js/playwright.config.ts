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
      name: "firefox",
      use: {
        ...devices["Desktop Firefox"],
        launchOptions: {
          firefoxUserPrefs: {
            // 同じページの中で 2 つの接続をつなぐ (ループバック) ため、ループバックアドレスの
            // ICE 候補を許可し、ローカルアドレスの mDNS による隠蔽を無効にする
            "media.peerconnection.ice.loopback": true,
            "media.peerconnection.ice.obfuscate_host_addresses": false,
          },
        },
      },
    },
    {
      // モバイル Safari に近い WebKit。WebKit の既定のコンテキストは OPFS を使えないため、
      // e2e-tests/fixtures.ts が、テストごとに永続コンテキストを起動する
      name: "webkit",
      use: {
        ...devices["iPhone 17"],
      },
    },
    {
      // 配布用のビルド (dist) を取り込んで本番用にビルドしたテストページを相手にする。
      // 利用側のバンドラーが、配布物のワーカーと .wasm を扱えることを確かめる
      name: "chromium-production",
      // ストアの寿命、複数タブ、リテンションの設定は公開 API だけで確かめるテストを選ぶ
      testMatch: [
        "json.spec.ts",
        "low-level.spec.ts",
        "storage.spec.ts",
        "retention-store.spec.ts",
      ],
      grep: /JSON のテキストを行として保存し|低レベル API で Hive パス|再読み込みしてもデータが残り|2 つのタブから同じストアを開くと|Store のリテンションで期限切れデータがドロップされる|2 つ目のタブが違うパーティション幅|2 つ目のタブがリテンションを明示的に無効に/u,
      use: {
        ...devices["Desktop Chrome"],
        baseURL: productionBaseURL,
        launchOptions: {
          args: ["--disable-features=WebRtcHideLocalIpsWithMdns"],
        },
      },
    },
    {
      // サンプルを 2 つのタブで操作する。ほかのプロジェクトとはテストのディレクトリが違う。
      // Firefox は、サンプルの行の追加に使うループバックの WebRTC 接続を確立できない環境が
      // ある (e2e-tests/webrtc-stats.spec.ts と同じ) ため、サンプルのプロジェクトを持たない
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
      url: `${productionBaseURL}/index.html`,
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

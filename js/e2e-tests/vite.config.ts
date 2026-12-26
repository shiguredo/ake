import { resolve } from "node:path";

import { defineConfig } from "vite-plus";

/**
 * 配布用のビルド (dist) を相手にテストするかどうか
 *
 * 環境変数 AKE_E2E_DIST が "1" の場合は、`@shiguredo/ake` をパッケージとして解決する。
 * 利用側のバンドラーが、配布物のワーカーと .wasm を扱えることを確かめるためである。
 */
const useDist = process.env["AKE_E2E_DIST"] === "1";

// Playwright の E2E テストで使うテストページを配信する最小の Vite アプリ。
// playwright.config.ts の webServer から起動される。
export default defineConfig({
  // DuckDB-Wasm の配布物のソースマップが、パッケージの外のファイルを指しているという警告が
  // 大量に出て、テストの出力が埋もれる。テストページの配信に支障はないためエラーだけを出す
  logLevel: "error",
  server: {
    // 既に使われているポートへ黙って切り替わらないようにする
    strictPort: true,
  },
  // 配布物を相手にする場合は、公開 API だけで動くページだけをビルドする。
  // 低レベル API を使うテストページは、ソースを相手にするときだけ配信する
  ...(useDist
    ? {
        build: {
          rolldownOptions: {
            input: [
              resolve(import.meta.dirname, "public.html"),
              resolve(import.meta.dirname, "sql.html"),
            ],
          },
        },
      }
    : {}),
  resolve: {
    // 通常は、ビルド成果物ではなく src を直接参照する
    alias: useDist
      ? {
          // ワークツリーの dist を明示する。node_modules 経由で別の dist を拾わないようにする
          "@shiguredo/ake/api": resolve(import.meta.dirname, "../dist/api/index.js"),
          "@shiguredo/ake": resolve(import.meta.dirname, "../dist/index.js"),
        }
      : {
          // ソースを相手にする場合は、内部設定を渡せる入口を使う
          "@ake/open_store": resolve(import.meta.dirname, "open_store.ts"),
          "@shiguredo/ake/api": resolve(import.meta.dirname, "../src/api/index.ts"),
          "@shiguredo/ake": resolve(import.meta.dirname, "../src/index.ts"),
        },
  },
});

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
  resolve: {
    // 通常は、ビルド成果物ではなく src を直接参照する
    alias: useDist
      ? {}
      : {
          "@shiguredo/ake/api": resolve(import.meta.dirname, "../src/api/index.ts"),
          "@shiguredo/ake": resolve(import.meta.dirname, "../src/index.ts"),
        },
  },
});

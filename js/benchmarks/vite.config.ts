import { resolve } from "node:path";

import { defineConfig } from "vite-plus";

// ベンチマークで使うページを配信する最小の Vite アプリ。
// playwright.bench.config.ts の webServer から起動される。
export default defineConfig({
  server: {
    // 既に使われているポートへ黙って切り替わらないようにする
    strictPort: true,
  },
  resolve: {
    alias: {
      // 計測対象はソースそのものなので、ビルド成果物ではなく src を直接参照する
      "@shiguredo/ake": resolve(import.meta.dirname, "../src/index.ts"),
      "@shiguredo/ake/api": resolve(import.meta.dirname, "../src/api/index.ts"),
    },
  },
});

import { resolve } from "node:path";

import tailwindcss from "@tailwindcss/vite";
import { defineConfig } from "vite-plus";

// Ake のサンプルを配信する Vite アプリ。
//
// 依存ライブラリの用途:
// - preact / @preact/signals: 画面の描画と状態の管理
// - tailwindcss / @tailwindcss/vite: スタイル
// - @duckdb/duckdb-wasm: DuckDB-Wasm のサンプルと暗号化のサンプルで、保存した Parquet ファイルの集計
// - shiki: サンプルの SQL を構文ハイライトする
export default defineConfig({
  // JSX は、tsconfig.json の jsx と jsxImportSource の指定に従って Preact 向けに変換される
  plugins: [tailwindcss()],
  build: {
    // DuckDB-Wasm と暗号化のページは、Ake SQL のサンプルとは別のエントリーポイントを使う
    rolldownOptions: {
      input: {
        index: resolve(import.meta.dirname, "index.html"),
        "duckdb-wasm": resolve(import.meta.dirname, "duckdb-wasm/index.html"),
        encryption: resolve(import.meta.dirname, "encryption/index.html"),
      },
    },
  },
  server: {
    // 既に使われているポートへ黙って切り替わらないようにする
    strictPort: true,
  },
  resolve: {
    alias: {
      // サンプルは、配布用のビルドではなく、ソースを直接参照する
      "@shiguredo/ake": resolve(import.meta.dirname, "../src/index.ts"),
      "@shiguredo/ake/api": resolve(import.meta.dirname, "../src/api/index.ts"),
    },
  },
});

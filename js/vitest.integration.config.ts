// 実サービスを使う結合テストの設定。
//
// 通常の vp test run は vite.config.ts の単体テストだけを実行する。この設定は
// GitHub Actions の結合テスト用のジョブから --config で指定する。

import { defineConfig } from "vite-plus";

export default defineConfig({
  test: {
    include: ["tests/integration/*.test.ts"],
    testTimeout: 30_000,
  },
});

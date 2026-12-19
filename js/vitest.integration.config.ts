// 実サービスを使う結合テストの設定。
//
// 通常の vp test run は vite.config.ts の単体テストだけを実行する。この設定は
// GitHub Actions の結合テスト用のジョブから --config で指定する。

import { defineConfig } from "vite-plus";

export default defineConfig({
  test: {
    // S3 と S3 Tables 固有のテストは S3 Tables のジョブでだけ収集する。
    include:
      process.env["AKE_REMOTE_CATALOG"] === "polaris"
        ? ["tests/integration/iceberg_rest_catalog.test.ts"]
        : ["tests/integration/*.test.ts"],
    testTimeout: 30_000,
  },
});

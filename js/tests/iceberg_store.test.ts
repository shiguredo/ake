// Iceberg のストアを開くときの設定を検証する。

import { assert, test } from "vite-plus/test";

import { Store } from "../src/index.ts";

test("パーティション幅より短い保持期間では Iceberg のストアを開けない", async () => {
  // 不正な値は、ブラウザのカタログやストレージに触れる前に拒否する。
  const options = { directory: "ake", partitionMs: 1000, retention: { maxAgeMs: 999 } };
  const rejection = await Store.open(options).catch((error: unknown) => error);
  assert.ok(rejection instanceof RangeError, `RangeError ではない: ${String(rejection)}`);
  assert.match(rejection.message, /maxAgeMs/u, "不正な設定名が示されていない");
});

// Iceberg のストアを開くときの設定を検証する。

import { assert, test } from "vite-plus/test";

import { Store } from "../src/index.ts";

test("保持期間が正の安全な整数でなければ Iceberg のストアを開けない", async () => {
  // 不正な値は、ブラウザのカタログやストレージに触れる前に拒否する。保持期間がテーブルの
  // 時間 transform の幅以上であることは、テーブルを登録するときに公開 API が検証する
  const options = { directory: "ake", retention: { maxAgeMs: 0 } };
  const rejection = await Store.open(options).catch((error: unknown) => error);
  assert.ok(rejection instanceof RangeError, `RangeError ではない: ${String(rejection)}`);
  assert.match(rejection.message, /maxAgeMs/u, "不正な設定名が示されていない");
});

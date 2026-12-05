// ストアのオプション検証を確かめる単体テスト。
//
// SharedWorker を起動しないよう、検証で拒否される入力だけを扱う。

import { assert, test } from "vite-plus/test";

import { Store } from "../src/store.ts";

test("保持期間がパーティション幅未満ならストアを開けない", async () => {
  try {
    await Store.open({ directory: "ake", retention: { maxAgeMs: 100 } });
    assert.fail("保持期間が短すぎるのにストアを開けた");
  } catch (error) {
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("invalid retention maxAgeMs"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

test("保持期間が安全な整数でなければストアを開けない", async () => {
  // NaN / Infinity / 2^53 / 小数は、どれもストアを開く前に拒否する
  for (const maxAgeMs of [Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53, 1.5]) {
    try {
      await Store.open({ directory: "ake", retention: { maxAgeMs } });
      assert.fail(`保持期間が ${maxAgeMs} なのにストアを開けた`);
    } catch (error) {
      assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
      assert.ok(
        error.message.includes("invalid retention maxAgeMs"),
        `エラーメッセージが違う: ${error.message}`,
      );
    }
  }
});

test("旧版の設定は、黙って無視せずに拒否する", async () => {
  const options = { directory: "ake", ...({ persist: false } as const) };
  try {
    await Store.open(options);
    assert.fail("旧版の persist が無視された");
  } catch (error) {
    assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("unknown store option: name=persist"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

// ストアのオプション検証を確かめる単体テスト。
//
// SharedWorker を起動しないよう、検証で拒否される入力だけを扱う。パーティションの幅も
// 公開 API から指定できるため、既定値と明示値を両方検証する。

import { assert, test } from "vite-plus/test";

import { Store } from "../src/store.ts";

/** 検証で拒否された理由を取り出す */
async function openFailure(options: Parameters<typeof Store.open>[0]): Promise<Error> {
  try {
    await Store.open(options);
  } catch (error) {
    assert.ok(error instanceof Error, `Error ではない: ${String(error)}`);
    return error;
  }
  assert.fail("拒否されるはずの設定でストアを開けた");
}

test("パーティション幅が正の安全な整数でなければストアを開けない", async () => {
  // 0 / 負数 / NaN / 2^53 / 小数は、どれもストアを開く前に拒否する
  for (const partitionMs of [0, -1, Number.NaN, 2 ** 53, 1.5]) {
    const error = await openFailure({ directory: "ake", partitionMs });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("invalid partitionMs"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

test("保持期間がパーティション幅未満ならストアを開けない", async () => {
  const error = await openFailure({ directory: "ake", retention: { maxAgeMs: 100 } });
  assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("invalid retention maxAgeMs"),
    `エラーメッセージが違う: ${error.message}`,
  );
});

test("保持期間が指定したパーティション幅未満ならストアを開けない", async () => {
  const error = await openFailure({
    directory: "ake",
    partitionMs: 60_000,
    retention: { maxAgeMs: 30_000 },
  });
  assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("invalid retention maxAgeMs"),
    `エラーメッセージが違う: ${error.message}`,
  );
});

test("保持期間が安全な整数でなければストアを開けない", async () => {
  // NaN / Infinity / 2^53 / 小数は、どれもストアを開く前に拒否する
  for (const maxAgeMs of [Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53, 1.5]) {
    const error = await openFailure({ directory: "ake", retention: { maxAgeMs } });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("invalid retention maxAgeMs"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

test("テーブルごとの保持期間は、パーティション幅以上でなければストアを開けない", async () => {
  const error = await openFailure({
    directory: "ake",
    // ストア全体には上限を置かず、テーブルごとの設定だけで検証させる
    retention: { tableMaxAgeMs: { audio: 100 } },
  });
  assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("invalid table retention"),
    `エラーメッセージが違う: ${error.message}`,
  );
});

test("テーブルごとの保持期間がストア全体より長ければストアを開けない", async () => {
  const error = await openFailure({
    directory: "ake",
    retention: { maxAgeMs: 3_600_000, tableMaxAgeMs: { audio: 7_200_000 } },
  });
  assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("invalid table retention"),
    `エラーメッセージが違う: ${error.message}`,
  );
});

test("テーブルごとの保持期間が安全な整数でなければストアを開けない", async () => {
  for (const maxAgeMs of [Number.NaN, Number.NEGATIVE_INFINITY, 2 ** 53, 1.5]) {
    const error = await openFailure({
      directory: "ake",
      retention: { tableMaxAgeMs: { audio: maxAgeMs } },
    });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("invalid table retention"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

test("旧版の設定は、黙って無視せずに拒否する", async () => {
  const options = { directory: "ake", ...({ persist: false } as const) };
  const error = await openFailure(options);
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("unknown store option: name=persist"),
    `エラーメッセージが違う: ${error.message}`,
  );
});

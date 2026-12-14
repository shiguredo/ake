// ストアのオプション検証を確かめる単体テスト。
//
// SharedWorker を起動しないよう、検証で拒否される入力だけを扱う。保持期間がテーブルの
// 時間 transform の幅以上であることは、テーブルの時間単位が分かる登録のときに検証する。
// エンジンへリテンションを渡す低レベルではエンジンが、リテンションを無効にして起動する
// 高レベルの Iceberg のストアでは公開 API が検証する。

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

test("保持期間が正の安全な整数でなければストアを開けない", async () => {
  // 0 / 負数 / NaN / Infinity / 2^53 / 小数は、どれもストアを開く前に拒否する
  for (const maxAgeMs of [0, -1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53, 1.5]) {
    const error = await openFailure({ directory: "ake", retention: { maxAgeMs } });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.ok(
      error.message.includes("invalid retention.maxAgeMs"),
      `エラーメッセージが違う: ${error.message}`,
    );
  }
});

test("テーブルごとの保持期間がストア全体より長ければストアを開けない", async () => {
  const error = await openFailure({
    directory: "ake",
    retention: { maxAgeMs: 3_600_000, tableMaxAgeMs: { audio: 7_200_000 } },
  });
  assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("invalid retention.tableMaxAgeMs.audio"),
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
      error.message.includes("invalid retention.tableMaxAgeMs.audio"),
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

test("削除した partitionMs は、テーブルごとの partition を案内して拒否する", async () => {
  // partitionMs はパーティションの幅として使われていたが、今はテーブルの partition spec で
  // 指定する。黙って無視すると、指定したつもりの幅が効かないまま書き込みが続く
  const options = { directory: "ake", ...({ partitionMs: 60_000 } as const) };
  const error = await openFailure(options);
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.ok(
    error.message.includes("unknown store option: name=partitionMs"),
    `エラーメッセージが違う: ${error.message}`,
  );
  assert.ok(error.message.includes("partition"), `移行先が案内されていない: ${error.message}`);
});

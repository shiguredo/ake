// Iceberg のストアを開くときの設定を検証する。

import { assert, test } from "vite-plus/test";

import { normalizeUnsupportedOptions } from "../src/iceberg/store.ts";
import { Store } from "../src/index.ts";

/** 設定の検証で拒否されたエラーを取り出す */
async function rejectionOf(options: Parameters<typeof Store.open>[0]): Promise<unknown> {
  try {
    await Store.open(options);
  } catch (error) {
    return error;
  }
  return undefined;
}

test("データの有効期限が正の安全な整数でなければ Iceberg のストアを開けない", async () => {
  // 不正な値は、ブラウザのカタログやストレージに触れる前に拒否する。有効期限がテーブルの
  // 時間 transform の幅以上であることは、テーブルを登録するときに公開 API が検証する
  const rejection = await rejectionOf({ directory: "ake", retention: { maxAgeMs: 0 } });
  assert.ok(rejection instanceof RangeError, `RangeError ではない: ${String(rejection)}`);
  assert.match(rejection.message, /retention\.maxAgeMs/u, "不正な設定名が示されていない");

  // テーブルごとの値も同じく検証する。オブジェクトの継承プロパティは設定として扱わない
  const tableRejection = await rejectionOf({
    directory: "ake",
    retention: { tableMaxAgeMs: { events: -1 } },
  });
  assert.ok(tableRejection instanceof RangeError, `RangeError ではない: ${String(tableRejection)}`);
  assert.match(tableRejection.message, /retention\.tableMaxAgeMs\.events/u);
});

test("スナップショットの保持設定が範囲外なら Iceberg のストアを開けない", async () => {
  // 保持数は現在の版を含むため 1 以上、保持期間は 1 時間以上に限る
  const countRejection = await rejectionOf({
    directory: "ake",
    unsupportedOptions: { snapshotRetention: { minCount: 0 } },
  });
  assert.ok(countRejection instanceof RangeError, `RangeError ではない: ${String(countRejection)}`);
  assert.match(countRejection.message, /unsupportedOptions\.snapshotRetention\.minCount/u);

  const ageRejection = await rejectionOf({
    directory: "ake",
    unsupportedOptions: { snapshotRetention: { maxAgeMs: 3_600_000 - 1 } },
  });
  assert.ok(ageRejection instanceof RangeError, `RangeError ではない: ${String(ageRejection)}`);
  assert.match(ageRejection.message, /unsupportedOptions\.snapshotRetention\.maxAgeMs/u);
});

test("サポート対象外のオプションは個別に既定値を上書きできる", () => {
  // 1 つの設定だけを変えても、ほかの既定値と有効範囲は変わらない
  const snapshotRetention = { minCount: 2, maxAgeMs: 5 * 86_400_000 };
  assert.deepEqual(normalizeUnsupportedOptions({ backgroundTaskIntervalMs: 2_147_483_647 }), {
    snapshotRetention,
    backgroundTaskIntervalMs: 2_147_483_647,
    autoCompactionMinFileCount: 12,
  });
  assert.deepEqual(normalizeUnsupportedOptions({ autoCompactionMinFileCount: 4_294_967_295 }), {
    snapshotRetention,
    backgroundTaskIntervalMs: 5000,
    autoCompactionMinFileCount: 4_294_967_295,
  });
  assert.deepEqual(normalizeUnsupportedOptions({ snapshotRetention: false }), {
    snapshotRetention: false,
    backgroundTaskIntervalMs: 5000,
    autoCompactionMinFileCount: 12,
  });
  assert.deepEqual(
    normalizeUnsupportedOptions({ snapshotRetention: { minCount: 3 } }).snapshotRetention,
    {
      minCount: 3,
      maxAgeMs: snapshotRetention.maxAgeMs,
    },
  );
});

test("ブラウザのタイマーで表せないバックグラウンド処理の周期を拒否する", async () => {
  // setInterval が符号付き 32 bit に変換すると、長い周期が短い周期に化ける
  for (const backgroundTaskIntervalMs of [0, 1.5, 2 ** 31]) {
    const error = await rejectionOf({
      directory: "ake",
      unsupportedOptions: { backgroundTaskIntervalMs },
    });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /unsupportedOptions\.backgroundTaskIntervalMs/u);
  }
});

test("サポート対象外のオプションを含め、設定名の間違いを見逃さない", async () => {
  // 設定名が誤っているとき、黙って既定の周期や保持期間を使わない
  const options = [
    { unsupportedOptions: { backgroundTaskInterval: 60, autoCompactionMinFileCount: 10 } },
    { compaction: { automatic: true, autoCompactionMinFileCount: 10 } },
    { unsupportedOptions: { snapshotRetention: { minCount: 1, maxAge: 3_600_000 } } },
    { retention: { maxAgeMs: 86_400_000, tableMaxAge: { events: 3_600_000 } } },
    { snapshotRetention: { minCount: 1 } },
    { dataExpiration: { maxAgeMs: 86_400_000 } },
  ];
  for (const option of options) {
    const error = await rejectionOf({ directory: "ake", ...option });
    assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
    assert.match(error.message, /unknown option/u);
  }
});

test("自動コンパクションの下限は 2 以上で、Wasm の u32 で表せる整数に限る", async () => {
  // 0 は無効化を意味しない。1 ファイルだけを書き直すこともない
  for (const autoCompactionMinFileCount of [0, 1, 2.5, 2 ** 32]) {
    const error = await rejectionOf({
      directory: "ake",
      unsupportedOptions: { autoCompactionMinFileCount },
    });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /unsupportedOptions\.autoCompactionMinFileCount/u);
  }
});

test("コンパクションの目標サイズは 1 MiB 以上 128 MiB 以下の整数に限る", async () => {
  const mib = 1024 * 1024;
  for (const targetFileSizeBytes of [mib - 1, mib + 0.5, 128 * mib + 1]) {
    const error = await rejectionOf({ directory: "ake", compaction: { targetFileSizeBytes } });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /compaction\.targetFileSizeBytes/u);
  }
});

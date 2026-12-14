// ブラウザと同じ Web Crypto API を使い、予備に保存する暗号文と復号した鍵の寿命を調べる。
//
// 対象はサンプルの実装だが、鍵をいつ消すかはブラウザの E2E では確かめられないため、
// サンプルと同じディレクトリではなく、ほかの単体テストと同じ場所に置いている。

import { assert, test } from "vite-plus/test";

import { withRecoveredKey, wrapDataKey } from "../examples/encryption/recovery.ts";

function randomKey(): Uint8Array<ArrayBuffer> {
  return crypto.getRandomValues(new Uint8Array(32));
}

test("予備から復号した鍵は処理の間だけ使え、処理が失敗しても消去する", async () => {
  const backup = randomKey();
  const data = randomKey();
  const sealed = await wrapDataKey(backup, data);
  // 同じ鍵を包み直しても IV が再利用されない。
  const another = await wrapDataKey(backup, data);
  assert.notDeepEqual(sealed.subarray(0, 12), another.subarray(0, 12));

  // 鍵をアサーションの出力に含めず、コールバックで受け取ったビューが消去されることを確かめる。
  const used = await withRecoveredKey(backup, sealed, (key) => {
    assert.strictEqual(key.length, data.length);
    assert.isTrue(key.every((byte, index) => byte === data[index]));
    return Promise.resolve(key);
  });
  assert.isTrue(used.every((byte) => byte === 0));
  let failed: Uint8Array | undefined;
  const failure = new Error("集計の失敗");
  try {
    await withRecoveredKey(backup, sealed, (key) => {
      failed = key;
      return Promise.reject(failure);
    });
    assert.fail("処理の失敗が伝わりませんでした");
  } catch (error) {
    assert.strictEqual(error, failure);
  }
  assert.isTrue(failed?.every((byte) => byte === 0));
});

test("予備の鍵の取り違えや保存した暗号文の破損ではストアを開く処理に進まない", async () => {
  const backup = randomKey();
  const sealed = await wrapDataKey(backup, randomKey());
  const damaged = new Uint8Array(sealed);
  // 認証タグの末尾を 1 ビットだけ変える。長さだけで正しい登録情報とはみなせない。
  const view = new DataView(damaged.buffer);
  view.setUint8(damaged.length - 1, view.getUint8(damaged.length - 1) ^ 1);
  for (const [key, bytes, expected] of [
    [randomKey(), sealed, "OperationError"],
    [backup, damaged, "OperationError"],
    [backup, sealed.slice(1), "RangeError"],
  ] as const) {
    try {
      await withRecoveredKey(key, bytes, () => assert.fail("認証前の鍵が渡されました"));
      assert.fail("誤った登録情報で復号できました");
    } catch (error) {
      assert.ok(error instanceof Error);
      assert.strictEqual(error.name, expected);
    }
  }
});

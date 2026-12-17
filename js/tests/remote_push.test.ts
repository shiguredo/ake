import { assert, test } from "vite-plus/test";

import { normalizePushStorePath } from "../src/remote/push.ts";

test("push の保存先は省略時だけカタログに任せ、空の指定は拒否する", () => {
  assert.isUndefined(normalizePushStorePath());
  // 末尾のスラッシュを除くと空になる指定も、省略扱いにしない
  for (const storePath of ["", "/", "///"]) {
    assert.throws(() => {
      normalizePushStorePath(storePath);
    }, TypeError);
  }
  // 型検査を通さない呼び出しで、不正な型を省略扱いにしない
  assert.throws(() => {
    // @ts-expect-error 保存先には文字列だけを指定できる
    normalizePushStorePath(false);
  }, TypeError);
});

test("push の保存先は末尾のスラッシュの有無で変わらない", () => {
  // テーブル作成と増分送信の状態管理で同じルートを使う
  const storePath = "s3://warehouse/sales";
  assert.equal(normalizePushStorePath(`${storePath}///`), storePath);
  assert.equal(normalizePushStorePath(storePath), storePath);
});

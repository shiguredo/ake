// OPFS へ保存する検証値と、別タブから届く鍵の照合を Web Crypto API で確かめる。

import { assert, test } from "vite-plus/test";

import { StoreEncryptionError } from "../src/encryption/errors.ts";
import { createEncryptionBinding, verifyEncryptionBinding } from "../src/storage/encryption.ts";

/** テストごとに、外へ取り出せない鍵を新しく作る */
function generateKey(): Promise<CryptoKey> {
  return crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
}

/**
 * 鍵の照合を拒否した理由を返す。
 *
 * 呼び出し側は `StoreEncryptionError` で判別するため、型も一緒に確かめる。
 */
function errorMessageOf(operation: Promise<unknown>): Promise<string> {
  return rejectionMessageOf(operation, StoreEncryptionError);
}

/** 拒否した理由を返し、例外の型も確かめる。引数の型の誤りは TypeError になる */
async function rejectionMessageOf(
  operation: Promise<unknown>,
  expected: new (message: string) => Error,
): Promise<string> {
  try {
    await operation;
  } catch (error) {
    assert.instanceOf(error, expected);
    return error.message;
  }
  assert.fail("鍵の設定が拒否されなかった");
}

test("別タブから鍵を省略したり別の鍵を渡したりしても元の鍵で照合できる", async () => {
  const key = await generateKey();
  const binding = await createEncryptionBinding("store", key);
  const other = await generateKey();
  assert.include(
    await errorMessageOf(verifyEncryptionBinding("store", undefined, binding)),
    "store encryption key is required",
  );
  assert.include(
    await errorMessageOf(verifyEncryptionBinding("store", other, binding)),
    "store encryption key mismatch",
  );
  // postMessage で受け取った鍵は、最初のタブが渡した CryptoKey と同じオブジェクトではない。
  // 参照の一致ではなく、保存してあった検証値を復号できることで判定する。
  const saved = new File([binding], "encryption");
  await verifyEncryptionBinding("store", structuredClone(key), saved);
});

test("平文で開いている間は、セグメントがまだなくても別タブから暗号化を有効にできない", async () => {
  // 空のディレクトリでも、先に接続したタブが平文のデータをメモリに持っている可能性がある。
  await verifyEncryptionBinding("store");
  const key = await generateKey();
  assert.include(
    await errorMessageOf(verifyEncryptionBinding("store", key)),
    "store is already open without encryption",
  );
});

test("検証値の取り違えや破損は、鍵が正しくても拒否する", async () => {
  const key = await generateKey();
  const binding = await createEncryptionBinding("store", key);
  // 同じ鍵を別のストアで使っていても、検証値を移して使うことはできない。
  assert.include(
    await errorMessageOf(verifyEncryptionBinding("other", key, binding)),
    "store encryption key mismatch",
  );
  // 空ファイル、末尾の欠落、余分なデータをいずれも無効とする。
  for (const damaged of [new Blob(), binding.slice(0, -1), new Blob([binding, "x"])]) {
    assert.include(
      await errorMessageOf(verifyEncryptionBinding("store", key, damaged)),
      "corrupted binding",
    );
  }
  // 長さが正しい場合にも、初期化ベクトル、暗号文、認証タグをそれぞれ検証する。
  for (const offset of [0, 12, binding.size - 1]) {
    const bytes = new DataView(await binding.arrayBuffer());
    bytes.setUint8(offset, bytes.getUint8(offset) ^ 1);
    const damaged = new Blob([bytes]);
    assert.include(
      await errorMessageOf(verifyEncryptionBinding("store", key, damaged)),
      "corrupted binding",
    );
  }
});

test("初回の暗号化にも別タブの照合にも、非抽出かつ暗号化と復号ができる AES-GCM 256 の鍵を要求する", async () => {
  const binding = await createEncryptionBinding("store", await generateKey());
  // 暗号化しかできない鍵を初回に受理すると、保存したデータを読み戻せなくなる。
  const algorithm = { name: "AES-GCM", length: 256 };
  for (const key of [
    await crypto.subtle.generateKey(algorithm, true, ["encrypt", "decrypt"]),
    await crypto.subtle.generateKey(algorithm, false, ["encrypt"]),
    await crypto.subtle.generateKey(algorithm, false, ["decrypt"]),
    await crypto.subtle.generateKey({ name: "AES-GCM", length: 128 }, false, [
      "encrypt",
      "decrypt",
    ]),
    await crypto.subtle.generateKey({ name: "AES-CBC", length: 256 }, false, [
      "encrypt",
      "decrypt",
    ]),
  ]) {
    // 鍵の形の誤りは、呼び出し側の引数の誤りであるため TypeError になる
    assert.include(
      await rejectionMessageOf(createEncryptionBinding("store", key), TypeError),
      "invalid store encryption key",
    );
    assert.include(
      await rejectionMessageOf(verifyEncryptionBinding("store", key, binding), TypeError),
      "invalid store encryption key",
    );
  }
});

// 予備のパスキーの PRF 出力は、元のデータ鍵を包むためだけに使う。
// Web Cryptography API (2017 年勧告) §14.3.1、§14.3.2、§14.3.9、§27 に基づく。
// 仕様の改訂により将来変更される可能性がある。

const KEY_BYTES = 32;
const IV_BYTES = 12;
const TAG_BYTES = 16;
const additionalData = new TextEncoder().encode("Ake Parquet backup v1");

/** 予備の鍵は取り出せず、今回の操作だけに使えるようにする。 */
function importBackupKey(bytes: Uint8Array<ArrayBuffer>, usage: "encrypt" | "decrypt") {
  if (bytes.length !== KEY_BYTES) {
    throw new RangeError("expected a 32-byte backup key");
  }
  return crypto.subtle.importKey("raw", bytes, "AES-GCM", false, [usage]);
}

/** 新しい IV と暗号文、認証タグをひとまとめにして保存する。 */
export async function wrapDataKey(
  backup: Uint8Array<ArrayBuffer>,
  data: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> {
  if (data.length !== KEY_BYTES) {
    throw new RangeError("expected a 32-byte data key");
  }
  const key = await importBackupKey(backup, "encrypt");
  const iv = crypto.getRandomValues(new Uint8Array(IV_BYTES));
  const encrypted = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv, additionalData, tagLength: TAG_BYTES * 8 },
    key,
    data,
  );
  const sealed = new Uint8Array(IV_BYTES + encrypted.byteLength);
  sealed.set(iv);
  sealed.set(new Uint8Array(encrypted), IV_BYTES);
  return sealed;
}

/** 予備のパスキーで包まれたデータ鍵を復号して返す。使い終わったら呼び出し側で消す。 */
export async function recoverDataKey(
  backup: Uint8Array<ArrayBuffer>,
  sealed: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> {
  if (sealed.length !== IV_BYTES + KEY_BYTES + TAG_BYTES) {
    throw new RangeError("invalid wrapped data key length");
  }
  const key = await importBackupKey(backup, "decrypt");
  const iv = sealed.subarray(0, IV_BYTES);
  const decrypted = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv, additionalData, tagLength: TAG_BYTES * 8 },
    key,
    sealed.subarray(IV_BYTES),
  );
  return new Uint8Array(decrypted);
}

/** 認証に成功した場合だけ元の鍵を渡し、追記や集計の成否にかかわらず消去する。 */
export async function withRecoveredKey<Result>(
  backup: Uint8Array<ArrayBuffer>,
  sealed: Uint8Array<ArrayBuffer>,
  operation: (key: Uint8Array<ArrayBuffer>) => Promise<Result>,
): Promise<Result> {
  const data = await recoverDataKey(backup, sealed);
  try {
    return await operation(data);
  } finally {
    data.fill(0);
  }
}

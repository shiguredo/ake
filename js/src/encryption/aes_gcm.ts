// 鍵の取り込みと認証付き暗号はすべて Web Crypto で行う。
// Parquet や保存先には依存せず、暗号文は IV、暗号化した本体、認証タグの順に並べる。
// 根拠: Web Cryptography API (2017 年勧告) の 14.3.1 節、14.3.2 節、14.3.9 節、27 節。
// 仕様の改訂により将来変更される可能性がある。

const IV_BYTES = 12;
const TAG_BYTES = 16;
export const AES_GCM_OVERHEAD = IV_BYTES + TAG_BYTES;

/** 呼び出し側が保持する生の鍵を、取り出せない鍵に変換する。入力のビューは保持しない */
export function importEncryptionKey(bytes: Uint8Array): Promise<CryptoKey> {
  if (!(bytes instanceof Uint8Array)) {
    throw new TypeError(`encryption must be a Uint8Array: actual=${typeof bytes}`);
  }
  if (bytes.byteLength !== 32) {
    throw new RangeError(`encryption must be a 32-byte key: actual=${bytes.byteLength}`);
  }
  const copy = new Uint8Array(bytes);
  try {
    return crypto.subtle.importKey("raw", copy, "AES-GCM", false, ["encrypt", "decrypt"]);
  } finally {
    // importKey は呼び出し時に入力をコピーするため、解決を待たずに消せる。
    copy.fill(0);
  }
}

/** 直接ワーカーへメッセージを送った場合も、保存後に復号できない鍵を受け付けない */
export function validateEncryptionKey(key: unknown): asserts key is CryptoKey {
  if (
    !(key instanceof CryptoKey) ||
    key.type !== "secret" ||
    key.extractable ||
    key.algorithm.name !== "AES-GCM" ||
    !("length" in key.algorithm) ||
    key.algorithm.length !== 256 ||
    !key.usages.includes("encrypt") ||
    !key.usages.includes("decrypt")
  ) {
    throw new TypeError(
      "invalid store encryption key: expected a non-extractable AES-GCM 256-bit key for encrypt and decrypt",
    );
  }
}

/** 暗号化のたびに新しい IV を作る。呼び出し側で長さなどを付けてから一度に結合する */
export async function encrypt(
  key: CryptoKey,
  additionalData: Uint8Array<ArrayBuffer>,
  plain: Uint8Array<ArrayBuffer>,
): Promise<[Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>]> {
  const iv = crypto.getRandomValues(new Uint8Array(IV_BYTES));
  const encrypted = await crypto.subtle.encrypt(
    { name: "AES-GCM", iv, additionalData, tagLength: TAG_BYTES * 8 },
    key,
    plain,
  );
  return [iv, new Uint8Array(encrypted)];
}

/** 追加認証データを含めた認証に成功したときだけ平文を返す */
export async function decrypt(
  key: CryptoKey,
  additionalData: Uint8Array<ArrayBuffer>,
  sealed: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> {
  const iv = sealed.subarray(0, IV_BYTES);
  const plain = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv, additionalData, tagLength: TAG_BYTES * 8 },
    key,
    sealed.subarray(IV_BYTES),
  );
  return new Uint8Array(plain);
}

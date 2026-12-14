// ストアを開くたびに、保存した検証値を復号して鍵を照合する。鍵そのものは保存しない。

import {
  AES_GCM_OVERHEAD,
  decrypt,
  encrypt,
  validateEncryptionKey,
} from "../encryption/aes_gcm.ts";
import { StoreEncryptionError } from "../encryption/errors.ts";

/** 検証値の平文は 1 バイトの版番号 */
const VERSION = 1;

/** 認証に失敗したときは、鍵の不一致とファイルの破損を区別できない */
const BINDING_ERROR = "store encryption key mismatch or corrupted binding";

/** ストリームへ書き込む前の write */
export interface PendingWrite {
  readonly offset: number;
  readonly bytes: Uint8Array<ArrayBuffer>;
}

/** 検証値が別の用途の暗号文や、同じ鍵を使う別のストアの検証値と入れ替わるのを防ぐ */
function bindingAad(directory: string): Uint8Array<ArrayBuffer> {
  return new TextEncoder().encode(`ake:store-encryption:${directory}`);
}

/** 暗号化を有効にする初回だけ、ストアに保存する検証値を作る */
export async function createEncryptionBinding(directory: string, key: CryptoKey): Promise<Blob> {
  validateEncryptionKey(key);
  return new Blob(await encrypt(key, bindingAad(directory), Uint8Array.of(VERSION)));
}

/** 再起動時や別タブの接続時に、鍵の有無と、渡された鍵で検証値を復号できることを確かめる */
export async function verifyEncryptionBinding(
  directory: string,
  key?: CryptoKey,
  binding?: Blob,
): Promise<void> {
  if (binding === undefined) {
    if (key !== undefined) {
      throw new StoreEncryptionError(
        `store is already open without encryption: directory=${directory}`,
      );
    }
    return;
  }
  if (key === undefined) {
    throw new StoreEncryptionError(`store encryption key is required: directory=${directory}`);
  }
  validateEncryptionKey(key);
  if (binding.size !== AES_GCM_OVERHEAD + 1) {
    throw new StoreEncryptionError(`${BINDING_ERROR}: directory=${directory}`);
  }
  const bytes = new Uint8Array(await binding.arrayBuffer());
  let decrypted: Uint8Array;
  try {
    decrypted = await decrypt(key, bindingAad(directory), bytes);
  } catch (error) {
    throw new StoreEncryptionError(`${BINDING_ERROR}: directory=${directory}`, { cause: error });
  }
  if (decrypted[0] !== VERSION) {
    throw new StoreEncryptionError(`${BINDING_ERROR}: directory=${directory}`);
  }
}

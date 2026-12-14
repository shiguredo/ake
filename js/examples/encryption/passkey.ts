// サーバーでログインを検証する例ではない。WebAuthn の PRF をローカルの鍵の取得に使う。
// 登録用の情報と PRF の出力は区別し、後者は平文では保存しない。

import { recoverDataKey, wrapDataKey } from "./recovery.ts";

/**
 * WebAuthn Level 3 §10 の prf 拡張 (#prf-extension) の出力は 32 バイト。AES-256 の鍵に使う。
 * 拡張の仕様は将来変更される可能性がある。
 */
const KEY_BYTES = 32;

/** 手動で削除するときにも、認証器に渡したユーザー名を案内する。 */
export const PASSKEY_NAME = "Ake Parquet";
export const BACKUP_NAME = "Ake Parquet Backup";

/** ブラウザと認証器の組み合わせによっては、パスキーを作成できても PRF は使えない */
export class PrfUnavailableError extends Error {
  constructor() {
    super("WebAuthn PRF is unavailable");
    this.name = "PrfUnavailableError";
  }
}

/** チャレンジは操作のたびに変える。鍵を再取得するために固定するのは PRF の入力だけである。 */
function randomBytes(): Uint8Array<ArrayBuffer> {
  return crypto.getRandomValues(new Uint8Array(32));
}

/** 予備は別のユーザー ID とソルトで作り、元のパスキーを上書きしない。 */
export async function registerPasskey(primaryId?: string): Promise<string> {
  const name = primaryId === undefined ? PASSKEY_NAME : BACKUP_NAME;
  const credential = await navigator.credentials.create({
    publicKey: {
      challenge: randomBytes(),
      rp: { name: "Ake" },
      user: {
        id: randomBytes(),
        name,
        displayName: `${name} 暗号化サンプル`,
      },
      // COSE の ES256 と RS256 を受け付ける (WebAuthn Level 3 §5.4)。
      pubKeyCredParams: [
        { type: "public-key", alg: -7 },
        { type: "public-key", alg: -257 },
      ],
      authenticatorSelection: { residentKey: "required", userVerification: "required" },
      // 登録時には PRF を評価できない認証器もある。ここでは対応の有無だけを調べる。
      extensions: { prf: {} },
    },
  });
  if (!(credential instanceof PublicKeyCredential)) {
    throw new TypeError("expected a public key credential");
  }
  if (credential.id === primaryId) {
    throw new Error("expected a separate backup credential");
  }
  const registration = JSON.stringify({ id: credential.id, salt: randomBytes().toBase64() });
  if (credential.getClientExtensionResults().prf?.enabled !== true) {
    // PRF 非対応でも作成自体は成功する。使えないパスキーを残さないようにする。
    await requestPasskeyDeletion(registration);
    throw new PrfUnavailableError();
  }
  return registration;
}

/** 本人確認と削除通知に同じ登録情報を使う。予備だけが暗号化したデータ鍵を持つ。 */
function parseRegistration(registration: string) {
  const saved: unknown = JSON.parse(registration);
  if (
    typeof saved !== "object" ||
    saved === null ||
    !("id" in saved) ||
    typeof saved.id !== "string" ||
    saved.id.length === 0 ||
    !("salt" in saved) ||
    typeof saved.salt !== "string"
  ) {
    throw new Error("invalid passkey registration");
  }
  const wrappedKey =
    "wrappedKey" in saved && typeof saved.wrappedKey === "string" ? saved.wrappedKey : undefined;
  return { id: saved.id, salt: saved.salt, wrappedKey };
}

/**
 * WebAuthn Level 3 §5.1.10、§5.1.10.2 の signalUnknownCredential で登録解除を通知する。
 * 成功は通知の受理だけを表す。削除、非表示、何もしないかは認証器に委ねられる。
 * 仕様は将来変更される可能性がある。
 */
export async function requestPasskeyDeletion(registration: string): Promise<boolean> {
  if (typeof PublicKeyCredential.signalUnknownCredential !== "function") {
    return false;
  }
  try {
    // 登録時の既定の RP ID と、登録を解除した 1 件の資格情報 ID だけを指定する。
    const { id } = parseRegistration(registration);
    await PublicKeyCredential.signalUnknownCredential({
      rpId: location.hostname,
      credentialId: id,
    });
    return true;
  } catch {
    // 登録情報が壊れていた場合も、ローカルでの初期化は妨げない。
    return false;
  }
}

/** 登録したパスキーで本人確認を行い、PRF の結果を 32 バイトの鍵として返す */
async function deriveWithPasskey(registration: string): Promise<Uint8Array<ArrayBuffer>> {
  const saved = parseRegistration(registration);
  const id = Uint8Array.fromBase64(saved.id, { alphabet: "base64url" });
  const first = Uint8Array.fromBase64(saved.salt);
  if (id.length === 0 || first.length !== 32) {
    throw new Error("invalid credential ID or PRF input");
  }
  const credential = await navigator.credentials.get({
    publicKey: {
      challenge: randomBytes(),
      allowCredentials: [{ type: "public-key", id }],
      userVerification: "required",
      extensions: { prf: { eval: { first } } },
    },
  });
  if (!(credential instanceof PublicKeyCredential) || credential.id !== saved.id) {
    throw new Error("unexpected credential");
  }
  const output = credential.getClientExtensionResults().prf?.results?.first;
  if (output === undefined) {
    throw new PrfUnavailableError();
  }
  // 出力を複製せず、元のバッファに対するビューを作る。
  const key = ArrayBuffer.isView(output)
    ? new Uint8Array(output.buffer, output.byteOffset, output.byteLength)
    : new Uint8Array(output);
  if (key.length !== KEY_BYTES) {
    key.fill(0);
    throw new PrfUnavailableError();
  }
  return key;
}

/** 登録したパスキーで本人確認を行い、処理の間だけ PRF の結果を使えるようにする。 */
export async function withPasskey<Result>(
  registration: string,
  operation: (key: Uint8Array<ArrayBuffer>) => Promise<Result>,
): Promise<Result> {
  const key = await deriveWithPasskey(registration);
  try {
    return await operation(key);
  } finally {
    key.fill(0);
  }
}

/**
 * 本人確認を済ませたデータ鍵。ページを読み込み直すか、ロックするまでこの画面の中だけで使う。
 * 保存先には書かず、ロックするときに 0 で埋める。
 */
let unlocked: Uint8Array<ArrayBuffer> | undefined;

/** 本人確認を済ませたデータ鍵を破棄する */
export function lockPasskey(): void {
  unlocked?.fill(0);
  unlocked = undefined;
}

/**
 * データ鍵で処理する。まだ本人確認をしていなければパスキーで本人確認し、得た鍵は
 * ページを読み込み直すか、ロックするまでメモリに残す。2 回目以降は本人確認を省く。
 */
export async function withUnlockedKey<Result>(
  kind: "passkey" | "backup",
  registration: string,
  operation: (key: Uint8Array<ArrayBuffer>) => Promise<Result>,
): Promise<Result> {
  if (unlocked === undefined) {
    const derived = await deriveWithPasskey(registration);
    let dataKey: Uint8Array<ArrayBuffer>;
    if (kind === "passkey") {
      dataKey = derived;
    } else {
      const { wrappedKey } = parseRegistration(registration);
      if (wrappedKey === undefined) {
        derived.fill(0);
        throw new Error("missing wrapped data key");
      }
      try {
        dataKey = await recoverDataKey(derived, Uint8Array.fromBase64(wrappedKey));
      } finally {
        derived.fill(0);
      }
    }
    unlocked = dataKey;
  }
  return operation(unlocked);
}

/** 元のパスキーで本人確認した後に、予備のパスキーでも本人確認してデータ鍵を包む。 */
export async function registerBackup(
  primary: string,
  dataKey: Uint8Array<ArrayBuffer>,
): Promise<string> {
  const created = await registerPasskey(parseRegistration(primary).id);
  try {
    const wrappedKey = await withPasskey(created, (backup) => wrapDataKey(backup, dataKey));
    const { id, salt } = parseRegistration(created);
    return JSON.stringify({ id, salt, wrappedKey: wrappedKey.toBase64() });
  } catch (error) {
    // 本人確認を取り消した場合も、復号に使えない予備だけを削除する。
    await requestPasskeyDeletion(created);
    throw error;
  }
}

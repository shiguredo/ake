// ブラウザのストレージの永続化と、容量の見積もりを扱う。
//
// 根拠: Storage Standard (WHATWG)。Living Standard であり、将来変更される可能性がある。
// - 4.5 節 "Storage buckets": バケットのモードは "best-effort" か "persistent" で、
//   最初は "best-effort" である
// - 7.1 節 "Storage pressure": 容量が足りなくなったとき、ブラウザは "best-effort" の
//   バケットを消してよい。OPFS のファイルも、このバケットに入っている
// - 8 節 "API": persist() はウィンドウでだけ使える。persisted() と estimate() は
//   ワーカーでも使える

/** ストレージの状態 */
export interface StorageStatus {
  /**
   * ストレージが永続化されているかどうか
   *
   * false の場合、容量が足りなくなったときに、ブラウザの判断で、保存したファイルが
   * オリジンのほかのデータごと消されることがある。
   */
  readonly persisted: boolean;
  /** オリジンが使っているバイト数の見積もり。ブラウザが返さない場合は undefined */
  readonly usageBytes: number | undefined;
  /** オリジンが使えるバイト数の見積もり。ブラウザが返さない場合は undefined */
  readonly quotaBytes: number | undefined;
}

/** 永続化を要求できる StorageManager */
interface PersistableStorageManager extends StorageManager {
  readonly persist: () => Promise<boolean>;
}

/** 永続化を要求できるかどうかを判定する。ワーカーの中では要求できない */
function canPersist(storage: StorageManager): storage is PersistableStorageManager {
  return "persist" in storage && typeof storage.persist === "function";
}

/**
 * ブラウザにストレージの永続化を要求する
 *
 * 認めるかどうかはブラウザが決める。許可のダイアログを表示するブラウザでは、利用者が
 * 答えるまで結果が決まらないため、結果を待たずに戻る。結果は readStorageStatus() で
 * 確かめられる。すでに永続化されている場合は、要求しない。
 */
export async function requestPersistence(): Promise<void> {
  const { storage } = navigator;
  if ((await storage.persisted()) || !canPersist(storage)) {
    return;
  }
  const request = async (): Promise<void> => {
    try {
      await storage.persist();
    } catch {
      // 要求できなかった場合は、永続化されないまま続ける。状態は persisted() で分かる
    }
  };
  // 利用者が答えるまで完了しないことがあるため、完了は待たない。失敗は request の中で処理している
  void request();
}

/** ストレージが永続化されているかどうかと、容量の見積もりを取得する */
export async function readStorageStatus(): Promise<StorageStatus> {
  const { storage } = navigator;
  const [persisted, estimate] = await Promise.all([storage.persisted(), storage.estimate()]);
  return { persisted, usageBytes: estimate.usage, quotaBytes: estimate.quota };
}

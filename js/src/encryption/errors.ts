// 暗号化したストアの鍵に関するエラー。呼び出し側が instanceof で判別できるよう、公開する。
//
// ストレージの層が投げるため、Iceberg の層のエラー (iceberg/errors.ts) とは分けている。
// ワーカー越しに投げる場合も、メッセージから作り直すのではなく、応答のコードから
// 同じクラスを作り直す (store.ts)。

/**
 * 鍵が合わない、鍵が無い、検証値が壊れている、または暗号化を後付けしようとした
 *
 * 認証付き暗号では、鍵の不一致と暗号文の破損を区別できない。どちらもこのエラーになる。
 */
export class StoreEncryptionError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "StoreEncryptionError";
  }
}

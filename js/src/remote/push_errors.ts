// 保存済みの push 状態から続けられないことを表すエラー型。

/**
 * 保存済みの push 状態がそのままでは使えず、宛先の初期化が必要であることを表す
 *
 * 保存形式の移行は行わない。利用者が store.initializePushState(options) を呼んで状態を消し、
 * 初回の push としてやり直す。
 */
export class PushStateInitializationRequiredError extends Error {
  override name = "PushStateInitializationRequiredError";

  constructor(message: string, options?: ErrorOptions) {
    super(
      `${message}; initialize the push state with store.initializePushState(options) before pushing`,
      options,
    );
  }
}

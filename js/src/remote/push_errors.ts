// 保存済みの送信状態から続けられないことを表すエラー型。

/**
 * 保存済みの送信状態がそのままでは使えず、宛先の状態のリセットが必要であることを表す
 *
 * 保存形式の移行は行わない。利用者が store.resetPushState(options) を呼んで状態を消し、
 * 初回の送信としてやり直す。
 */
export class PushStateResetRequiredError extends Error {
  override name = "PushStateResetRequiredError";

  constructor(message: string, options?: ErrorOptions) {
    super(
      `${message}; reset the push state with store.resetPushState(options) before pushing`,
      options,
    );
  }
}

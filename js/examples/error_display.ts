// 画面に出す失敗と、その発生源を管理する。
//
// サンプルは、利用者の操作の失敗、自動で実行し直すクエリの失敗、統計情報の収集の失敗を、
// 同じ 1 か所に表示する。文言の一致で発生源を判定すると、たまたま同じ文言の失敗を、
// 別の発生源の成功が消してしまう。表示した失敗がどの発生源のものかを記録し、その発生源が
// 回復したときだけ消す。

/** 失敗の発生源 */
export type ErrorSource = "operation" | "autoQuery" | "collect";

/** 画面に出している失敗と、その発生源 */
export interface ShownError {
  /** 失敗の発生源。失敗を表示していない間は undefined */
  readonly source: ErrorSource | undefined;
  /** 画面に出すメッセージ。失敗を表示していない間は空文字列 */
  readonly message: string;
}

/** 失敗を表示していない状態 */
export const NO_SHOWN_ERROR: ShownError = Object.freeze({
  source: undefined,
  message: "",
});

/** 指定した発生源の失敗を表示する状態にする */
export function shownErrorOf(source: ErrorSource, message: string): ShownError {
  return { source, message };
}

/**
 * 指定した発生源の失敗を表示していれば、失敗を表示していない状態にする
 *
 * 文言ではなく発生源で判定するため、別の発生源が同じ文言の失敗を表示していても消さない。
 * 利用者の操作の失敗を、自動のクエリの成功で消さないために、この判定を使う。
 */
export function clearedShownErrorOf(shown: ShownError, source: ErrorSource): ShownError {
  return shown.source === source ? NO_SHOWN_ERROR : shown;
}

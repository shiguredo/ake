// 非同期の操作を依頼順に 1 つずつ実行する待ち行列。

/**
 * 非同期の操作を依頼順に 1 つずつ実行する待ち行列
 *
 * 操作が終わるまで次の操作を始めない。操作が失敗しても、後続の操作は実行する。
 */
export class SerialQueue {
  /** 最後に登録した操作の完了を待つ Promise */
  #tail: Promise<void> = Promise.resolve();

  /** 前の操作が終わってから、渡された操作を実行する */
  async run<Result>(operation: () => Promise<Result>): Promise<Result> {
    const previous = this.#tail;
    const { promise: release, resolve } = Promise.withResolvers<void>();
    this.#tail = (async () => {
      await previous;
      await release;
    })();
    await previous;
    try {
      return await operation();
    } finally {
      resolve();
    }
  }
}

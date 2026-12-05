// 同じストアを複数のワーカーやエンジンから同時に開かないための排他ロック。

/** ロックの名前の接頭辞 */
const LOCK_PREFIX = "ake:";

/** ロックを取得できなかったことを表す値 */
export const UNAVAILABLE = "unavailable";

/** ストアのディレクトリに対応するロックの名前 */
export function storeLockName(directory: string): string {
  return `${LOCK_PREFIX}${directory}`;
}

/**
 * ストアのディレクトリに対する排他ロックを取得する
 *
 * 取得できた場合はロックを解放する関数を返す。他のワーカーやエンジンが保持している場合は
 * "unavailable" を返す。
 *
 * 同じストアを開くタブは同じワーカーにつながるが、スクリプトの URL が異なると別のワーカーに
 * なる。ページを更新している途中で、古いスクリプトのタブと新しいスクリプトのタブが
 * 混ざった場合などである。そのときに 2 つのエンジンが同じストアへ書き込まないようにする。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 3.2.1 節 "The request() method"。
 * `ifAvailable` を指定すると、取得できない場合に待たずに null でコールバックが呼ばれる。
 * Working Draft であり、将来変更される可能性がある。
 */
export function acquireLock(directory: string): Promise<(() => void) | typeof UNAVAILABLE> {
  const { promise: acquired, resolve: resolveAcquired } = Promise.withResolvers<
    (() => void) | typeof UNAVAILABLE
  >();
  // コールバックが返した Promise が解決するまで、ロックは保持され続ける
  const hold = async (lock: Lock | null): Promise<void> => {
    if (lock === null) {
      resolveAcquired(UNAVAILABLE);
      return;
    }
    const { promise: released, resolve: release } = Promise.withResolvers<void>();
    resolveAcquired(release);
    await released;
  };
  const request = async (): Promise<void> => {
    try {
      await navigator.locks.request(storeLockName(directory), { ifAvailable: true }, hold);
    } catch {
      // ロックの取得自体に失敗した場合も、取得できなかったものとして扱う
      resolveAcquired(UNAVAILABLE);
    }
  };
  // ロックを解放するまで完了しないため、完了は待たない。失敗は request の中で処理している
  void request();
  return acquired;
}

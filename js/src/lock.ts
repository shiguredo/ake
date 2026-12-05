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
 * "unavailable" を返す。解放する関数は、Web Locks がロックを実際に解放するまで解決しない
 * Promise を返す。解放を待ってから、次に同じストアを開く処理へ進むために使う。ロックの
 * 要求そのものに失敗した場合は、取得できなかったことを表す "unavailable" ではなく、
 * その原因の例外でリジェクトする。
 *
 * 同じストアを開くタブは同じワーカーにつながるが、スクリプトの URL が異なると別のワーカーに
 * なる。ページを更新している途中で、古いスクリプトのタブと新しいスクリプトのタブが
 * 混ざった場合などである。そのときに 2 つのエンジンが同じストアへ書き込まないようにする。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 2.4 節 "Locks" と 3.2 節 "LockManager class"。
 * ロックは、コールバックが返した Promise (waiting promise) が解決すると解放される。
 * request() が返した Promise (released promise) が解決するのは、ロックが解放された後で
 * ある。`ifAvailable` を指定すると、取得できない場合に待たずに null でコールバックが
 * 呼ばれる。Working Draft であり、将来変更される可能性がある。
 */
export function acquireLock(
  directory: string,
): Promise<(() => Promise<void>) | typeof UNAVAILABLE> {
  const {
    promise: acquired,
    resolve: resolveAcquired,
    reject: rejectAcquired,
  } = Promise.withResolvers<(() => Promise<void>) | typeof UNAVAILABLE>();
  // Web Locks がロックを解放したことの通知。request() の Promise が解決した時点で解決する
  const { promise: settled, resolve: resolveSettled } = Promise.withResolvers<void>();
  // コールバックが返した Promise が解決するまで、ロックは保持され続ける
  const hold = async (lock: Lock | null): Promise<void> => {
    if (lock === null) {
      resolveAcquired(UNAVAILABLE);
      return;
    }
    // 解放を要求されたときに、コールバックが返した Promise を解決する
    const { promise: requested, resolve: release } = Promise.withResolvers<void>();
    resolveAcquired(async () => {
      release();
      // request() が返した Promise (released promise) は、ロックが解放された後に解決する。
      // コールバックを抜けただけでは解放が完了したとは限らないため、解決まで待つ
      await settled;
    });
    await requested;
  };
  const request = async (): Promise<void> => {
    try {
      await navigator.locks.request(storeLockName(directory), { ifAvailable: true }, hold);
    } catch (error) {
      // ifAvailable で取得できなかった場合 (コールバックが null で呼ばれる) とは異なり、
      // ロックの要求そのものが失敗している。競合と区別できるよう、原因のままリジェクトする
      rejectAcquired(error instanceof Error ? error : new Error(String(error)));
    } finally {
      // ロックを取得しなかった場合も、request() の Promise は解決する
      resolveSettled();
    }
  };
  // ロックを解放するまで完了しないため、完了は待たない。失敗は request の中で処理している
  void request();
  return acquired;
}

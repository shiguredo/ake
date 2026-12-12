// 高レベルのストアと、それを所有する共有ワーカーをつなぐ。

import { WORKER_PROTOCOL_VERSION } from "./messages.ts";
import workerUrl from "./worker.ts?worker&url";

export { default as wasmUrl } from "./wasm/ake_wasm_bg.wasm?url";
export { acquireReadLock, snapshotLockName } from "./lock.ts";

/** 同じストアを開くタブは、同じワーカーと接続する */
export function connectStoreWorker(directory: string): SharedWorker {
  // メッセージ形式が異なる実行中のワーカーには接続しない。ストレージの排他ロック名は変えない
  return new SharedWorker(workerUrl, {
    type: "module",
    name: `ake:${WORKER_PROTOCOL_VERSION}:${directory}`,
  });
}

/**
 * このタブだけが知っている名前のロックを取得し、解放する関数を返す
 *
 * タブが閉じるとブラウザがロックを解放する。ワーカーはこのロックを要求して、取得できた
 * ときにタブがいなくなったことを知る。根拠は Web Locks API §2.4 と §3.2。
 * Working Draft であり、将来変更される可能性がある。
 */
export function holdClientLock(name: string): Promise<() => void> {
  const {
    promise: held,
    resolve: resolveHeld,
    reject: rejectHeld,
  } = Promise.withResolvers<() => void>();
  const request = async (): Promise<void> => {
    try {
      await navigator.locks.request(name, async () => {
        const { promise: released, resolve: release } = Promise.withResolvers<void>();
        resolveHeld(release);
        await released;
      });
    } catch (error) {
      rejectHeld(error);
    }
  };
  void request();
  return held;
}

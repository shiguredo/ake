// 一時的な調査用。ストレージ層をページから直接動かし、ワーカーが鍵を受け取れるかを確かめる。
// 原因を特定したら削除する。

import { OpfsStorage } from "../src/storage/opfs.ts";
import probeWorkerUrl from "./tmp_probe_worker.ts?worker&url";

declare global {
  interface Window {
    probeStorage: typeof OpfsStorage;
    probeClone: (key: unknown) => Promise<unknown>;
  }
}

window.probeStorage = OpfsStorage;

const worker = new SharedWorker(probeWorkerUrl, { type: "module", name: "ake-probe" });

/** 共有ワーカーへ鍵を送り、受け取った内容をそのまま返す */
window.probeClone = (key: unknown) => {
  const { promise, resolve, reject } = Promise.withResolvers<unknown>();
  const timeout = setTimeout(() => {
    reject(new Error("probe worker did not answer"));
  }, 5000);
  worker.port.addEventListener(
    "message",
    (event) => {
      clearTimeout(timeout);
      resolve(event.data);
    },
    { once: true },
  );
  worker.port.postMessage({ encryption: key });
  worker.port.start();
  return promise;
};

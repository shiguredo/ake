// 一時的な調査用。ストレージ層をページから直接動かし、ワーカー固有かどうかを切り分ける。
// 原因を特定したら削除する。

import { OpfsStorage } from "../src/storage/opfs.ts";

declare global {
  interface Window {
    probeStorage: typeof OpfsStorage;
  }
}

window.probeStorage = OpfsStorage;

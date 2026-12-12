// ソースの E2E テストでだけ使う、内部 API の入口。
//
// 低レベル Store、エンジン、OPFS はパッケージの公開面には出していない。ソースを相手に
// する E2E では、Iceberg の可視性を確かめるためにこれらを直接使う。配布物を相手に
// する E2E は、このモジュールを読み込まない。

import wasmUrl from "../src/wasm/ake_wasm_bg.wasm?url";

export { EngineRunner } from "../src/engine.ts";
export { OpfsStorage } from "../src/storage/opfs.ts";
export { Store, isStoreRetentionConflictError } from "../src/store.ts";
export type { EngineOptions } from "../src/wasm.ts";
export type { StorageBackend } from "../src/storage/backend.ts";

/** 配布物の Wasm を読み込む。低レベル API の検証でだけ使う。 */
export async function loadWasm(): Promise<Uint8Array<ArrayBuffer>> {
  const response = await fetch(wasmUrl);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${wasmUrl}, status=${response.status}`);
  }
  return new Uint8Array(await response.arrayBuffer());
}

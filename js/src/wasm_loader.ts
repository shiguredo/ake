// メインスレッドで使う配布用の Wasm を、Parquet と Iceberg で共通に準備する。

import { initWasm, waitForWasm, wasmReady } from "./wasm.ts";
import wasmUrl from "./wasm/ake_wasm_bg.wasm?url";

let loading: Promise<void> | undefined;

/** まだ準備を始めていなければ、配布用の Wasm を取得して初期化する */
export async function ensurePackagedWasm(): Promise<void> {
  if (wasmReady()) {
    await waitForWasm();
    return;
  }
  loading ??= fetchAndInitialize();
  try {
    await loading;
  } finally {
    // 取得や初期化に失敗した場合は、次の呼び出しで再試行する。
    loading = undefined;
  }
}

async function fetchAndInitialize(): Promise<void> {
  const response = await fetch(wasmUrl);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${wasmUrl}, status=${response.status}`);
  }
  await initWasm(await response.arrayBuffer());
}

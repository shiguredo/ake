// サンプルの SQL の実行方法。ページのエントリーポイントが起動時に一度だけ設定する。

/** サンプルの SQL の実行方法 */
export type SampleMode = "ake" | "duckdb-wasm";

/** このページのモード。起動するまでは undefined */
let mode: SampleMode | undefined;

/** このページのモードを設定する */
export function setSampleMode(value: SampleMode): void {
  mode = value;
}

/** このページのモードを返す。設定されていなければ例外を投げる */
export function sampleMode(): SampleMode {
  if (mode === undefined) {
    throw new Error("sample mode is not set");
  }
  return mode;
}

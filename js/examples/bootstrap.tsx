// サンプルの共通の起動処理。モードを設定し、画面を描画してストアを開く。

import { render } from "preact";

import { setSampleMode } from "./mode.ts";
import type { SampleMode } from "./mode.ts";

/**
 * サンプルを起動する
 *
 * モードを設定してから画面と状態を読み込む。状態のモジュールは読み込み時に
 * モードごとのテーブル定義と SQL を選ぶ。
 */
export async function start(mode: SampleMode): Promise<void> {
  setSampleMode(mode);
  const [{ App }, { openStore }] = await Promise.all([import("./app.tsx"), import("./state.ts")]);
  const root = document.querySelector("#app");
  if (root === null) {
    throw new Error("root element is missing: selector=#app");
  }
  render(<App />, root);
  // 失敗は openStore の中で画面の状態へ反映するため、完了は待たない
  void openStore();
}

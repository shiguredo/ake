// サンプルのエントリ。画面を描画し、ストアを開く。

import { render } from "preact";

import { App } from "./app.tsx";
import { openStore } from "./state.ts";

const root = document.querySelector("#app");
if (root === null) {
  throw new Error("root element is missing: selector=#app");
}
render(<App />, root);

// 失敗は openStore の中で画面の状態へ反映するため、完了は待たない
void openStore();

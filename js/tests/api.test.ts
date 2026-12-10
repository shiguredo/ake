// 低レベル API の initWasm のテスト。
//
// Wasm のインスタンスは JavaScript の実行環境ごとに 1 つだけなので、初期化に失敗しても
// 次の呼び出しでやり直せることと、準備済みなら呼び直しても失敗しないことを確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { initWasm } from "../src/api/index.ts";

// このファイルは Vitest のファイル単位のモジュール隔離を前提にする。他のテストファイルが
// 先に Wasm を初期化していると、最初の失敗を検証できない。

/** テストで使う、ビルド済みの Wasm のパス */
const WASM_PATH = new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url);

test("Wasm の初期化は失敗後にやり直せて、準備済みなら呼び直しても失敗しない", async () => {
  // 不正なバイト列では WebAssembly.instantiate が CompileError で失敗する
  let compileError: unknown;
  try {
    await initWasm(new Uint8Array([0, 1, 2, 3]));
  } catch (error) {
    compileError = error;
  }
  assert.isTrue(compileError instanceof WebAssembly.CompileError);

  // 失敗した準備を捨てているため、正しいバイト列ではやり直せる。
  // readFile が返す Buffer を、そのまま initWasm に渡している。
  await initWasm(await readFile(WASM_PATH));

  // 準備済みの場合は初期化をやり直さないため、不正なバイト列を渡しても失敗しない
  await initWasm(new Uint8Array([0, 1, 2, 3]));
});

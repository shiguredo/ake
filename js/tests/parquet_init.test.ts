// Wasm の初回初期化を確かめるため、初期化済みの Parquet テストとはファイルを分ける。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import {
  initWasm,
  numRows,
  readParquetColumns,
  readParquetFooter,
  readParquetVariants,
} from "../src/api/index.ts";
import { readParquetTail } from "../src/api/parquet.ts";

/** 共有の Wasm 初期化を待つ読み取りだけを中断し、元の中断理由を受け取る */
async function assertAbortedReads(file: Uint8Array): Promise<void> {
  const controller = new AbortController();
  const options = { signal: controller.signal };
  const reads = Promise.allSettled([
    readParquetFooter(file, options),
    numRows(file, options),
    readParquetColumns(file, options),
    // id が VARIANT ではないというエラーより、先に発生した中断が優先される。
    readParquetVariants(file, { ...options, columns: ["id"] }),
  ]);

  // メモリ上の同じ入力を後から読み、先に始めた各 API が最後の範囲読み取りを終えるまで待つ。
  await readParquetTail(file);
  const reason = new Error("読み取りを中断");
  controller.abort(reason);
  for (const result of await reads) {
    assert.ok(result.status === "rejected", "中断後に読み取りが成功した");
    assert.strictEqual(result.reason, reason, "中断理由が読み取りエラーに置き換わった");
  }
}

test("末尾の読み取りが失敗しても、進行中の Wasm 初期化の失敗を未処理にしない", async () => {
  // 初期化の開始後に、Parquet として短すぎる入力を読む。末尾の読み取りは初期化を
  // 待たずに終わるが、初期化の失敗が未処理の Promise 拒否として残らないことを確かめる。
  const failed = initWasm(new Uint8Array([0, 1, 2, 3]));
  let readError: unknown;
  try {
    await readParquetFooter(new Uint8Array([0, 1, 2, 3]));
  } catch (error) {
    readError = error;
  }
  assert.ok(readError instanceof Error, "短いファイルで読み取りが失敗しなかった");
  assert.match(readError.message, /file is too short/u);
  let initializationError: unknown;
  try {
    await failed;
  } catch (error) {
    initializationError = error;
  }
  assert.instanceOf(initializationError, WebAssembly.CompileError);
});

test("Wasm の初期化の成否にかかわらず、待機中に中断した読み取りは中断理由を返す", async () => {
  // エンジンで生成すると先に Wasm が初期化されるため、必須の INT32 列 id だけを持ち、
  // 行グループのない Parquet ファイルを使う。中断しなければ行数は 0 と読める。
  const file = Buffer.from("UEFSMRUCGSxIBnNjaGVtYRUCABUCJQAYAmlkABYAGQwAHQAAAFBBUjE=", "base64");

  // 不正な Wasm で初期化する。中断しなかった読み取りには初期化のエラーがそのまま届く。
  const failed = Promise.allSettled([initWasm(new Uint8Array([0, 1, 2, 3])), numRows(file)]);
  await assertAbortedReads(file);
  const [initialization, read] = await failed;
  assert.ok(initialization.status === "rejected", "不正な Wasm で初期化に成功した");
  assert.instanceOf(initialization.reason, WebAssembly.CompileError);
  assert.ok(read.status === "rejected", "初期化に失敗したのに読み取りが成功した");
  assert.strictEqual(read.reason, initialization.reason, "初期化のエラーが置き換わった");

  // 初期化は成功するとやり直さないため、成功する場合を後で確かめる。
  const initializing = initWasm(
    await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url)),
  );
  await assertAbortedReads(file);
  // 共有の Wasm 初期化は中断しない。
  await initializing;
  assert.equal(await numRows(file), 0);
});

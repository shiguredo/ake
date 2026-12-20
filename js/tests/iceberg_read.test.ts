// JSON テーブルの payload に SQL の NULL がある場合の読み取りを確かめる。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import type { IcebergCatalogDataFile } from "../src/iceberg/catalog.ts";
import { readJsonTableRows } from "../src/iceberg/read.ts";
import type { SegmentInfo } from "../src/store.ts";
import { initWasm } from "../src/wasm.ts";

/** テストで使う Wasm のインスタンスを準備する */
let wasmInitialization: Promise<void> | undefined;
async function ensureTestWasm(): Promise<void> {
  wasmInitialization ??= (async (): Promise<void> => {
    const bytes = await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
    await initWasm(new Uint8Array(bytes));
  })();
  await wasmInitialization;
}

/** 非同期の処理が投げた例外を取り出す */
async function captureRejection(body: () => Promise<unknown>): Promise<unknown> {
  try {
    await body();
    return undefined;
  } catch (error) {
    return error;
  }
}

/** 例外が Error であることを確かめて返す */
function asError(error: unknown): Error {
  if (!(error instanceof Error)) {
    throw new TypeError(`Error を期待した: actual=${String(error)}`);
  }
  return error;
}

test("payload が NULL の行は JSON の null と区別してエラーにする", async () => {
  await ensureTestWasm();
  // このファイルは NULL を許容する VARIANT のカラム "payload" を持ち、
  // 行 0 が SQL の NULL、行 1 が JSON の null、行 2 がオブジェクトである
  const bytes = new Uint8Array(
    await readFile(new URL("./fixtures/variant_null.parquet", import.meta.url)),
  );
  const segment: SegmentInfo = {
    id: "segment-0",
    path: "data.parquet",
    table: "events",
    partitionStartMs: 0,
    partitionIsTime: false,
    partitionName: "default",
    partitionSpecId: 0,
    sequence: 0n,
    lastSequence: 0n,
    bytes: BigInt(bytes.length),
    rows: 3n,
  };
  const dataFile: IcebergCatalogDataFile = {
    path: "opfs://test/events/data.parquet",
    relativePath: "data.parquet",
    sizeInBytes: String(bytes.length),
    recordCount: "3",
  };
  const error = asError(
    await captureRejection(() =>
      readJsonTableRows({
        directory: "test",
        table: "events",
        segments: [segment],
        getFile: (): Promise<File> => Promise.resolve(new File([bytes], "data.parquet")),
        dataFiles: [dataFile],
        deleteFiles: [],
        payload: "payload",
      }),
    ),
  );
  // JSON の null なら "json payload is not an object" になる。NULL は JSON の値では
  // ないため、別のエラーとして知らせる
  assert.equal(error.message, "json payload is NULL: table=events, path=data.parquet, position=0");
});

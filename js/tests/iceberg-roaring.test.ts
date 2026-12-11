// 削除ベクター (Puffin の deletion-vector-v1) を読み戻す処理の単体テスト。
//
// Rust の Wasm が書いた Blob を、JavaScript のデコーダーで読み直す。書き出しと読み取りで
// 位置が一致することを、配列コンテナ・ビットセットコンテナ・複数のコンテナで確かめる。
//
// 根拠: Apache Iceberg Puffin Spec の "Deletion Vector V1" と、Roaring bitmap の
// portable format。仕様はバージョン付きだが、将来変更される可能性はある。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { buildPuffinDeletionVectors } from "../src/iceberg/puffin.ts";
import { decodeDeletionVector } from "../src/iceberg/roaring.ts";
import { initWasm } from "../src/wasm.ts";

/** 削除ベクターの組み立てに使う Wasm の準備。最初の 1 回だけ読み込む */
let wasmReady: Promise<void> | undefined;

/** 配布物の Wasm を読み込む */
async function ensureTestWasm(): Promise<void> {
  wasmReady ??= (async (): Promise<void> => {
    const wasm = await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
    await initWasm(new Uint8Array(wasm));
  })();
  await wasmReady;
}

/** bigint を昇順に比べる */
function compareBigInt(left: bigint, right: bigint): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

/** 指定した位置の削除ベクターを作り、読み戻した位置を返す */
async function roundTrip(positions: readonly bigint[]): Promise<bigint[]> {
  await ensureTestWasm();
  const puffin = await buildPuffinDeletionVectors([
    {
      referencedDataFile:
        "opfs://ake/tables/events/partition_ms=1/partition_start_ms=0/000000.parquet",
      positions,
    },
  ]);
  const [blob] = puffin.blobs;
  assert.ok(blob !== undefined, "削除ベクターの Blob がない");
  const bytes = puffin.bytes.subarray(blob.offset, blob.offset + blob.length);
  return decodeDeletionVector(bytes).toSorted(compareBigInt);
}

test("配列コンテナの削除位置を読み戻せる", async () => {
  const positions = [0n, 5n, 10n, 1000n];
  const decoded = await roundTrip(positions);
  assert.deepEqual(decoded, positions);
});

test("4096 個を超える削除位置はビットセットコンテナで読み戻せる", async () => {
  const count = 5000;
  const positions = Array.from({ length: count }, (_, index) => BigInt(index));
  const decoded = await roundTrip(positions);
  assert.equal(decoded.length, count);
  assert.equal(decoded[0], 0n);
  assert.equal(decoded.at(-1), BigInt(count - 1));
});

test("複数の 16 bit コンテナにまたがる削除位置を読み戻せる", async () => {
  const positions = [0n, 65_535n, 65_536n, 131_071n];
  const decoded = await roundTrip(positions);
  assert.deepEqual(decoded, positions);
});

test("壊れた削除ベクターは拒否する", async () => {
  const puffin = await buildPuffinDeletionVectors([
    {
      referencedDataFile:
        "opfs://ake/tables/events/partition_ms=1/partition_start_ms=0/000000.parquet",
      positions: [1n, 2n],
    },
  ]);
  const [blob] = puffin.blobs;
  assert.ok(blob !== undefined, "削除ベクターの Blob がない");
  const bytes = puffin.bytes.subarray(blob.offset, blob.offset + blob.length);
  bytes[4] = 0;
  assert.throws(() => {
    decodeDeletionVector(bytes);
  }, /magic/u);
});

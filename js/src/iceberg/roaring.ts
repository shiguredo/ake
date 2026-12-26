// Iceberg v3 の削除ベクター (deletion-vector-v1) を読み、削除する行の位置を返す。
//
// 長さ、Magic、CRC-32 の検証と Roaring bitmap のデコードは Rust の Wasm で行う。
// このファイルは、生成された Wasm の関数を呼ぶだけの薄いラッパーである。

import { callInitializedWasm } from "../wasm.ts";
import { decodeDeletionVector as wasmDecodeDeletionVector } from "../wasm/ake_wasm.js";
import { ensurePackagedWasm } from "../wasm_loader.ts";

/**
 * 削除ベクターの Blob から、削除する行の位置を読む
 *
 * 位置は、データファイルの先頭を 0 とした行番号である。64 bit の値として昇順で返す。
 * 長さ、Magic、CRC-32 を検証し、壊れている Blob は例外にする。
 */
export async function decodeDeletionVector(blob: Uint8Array): Promise<bigint[]> {
  await ensurePackagedWasm();
  // Wasm は 64 bit の位置を BigUint64Array で返すため、bigint の配列に変換する
  const positions = callInitializedWasm(() => wasmDecodeDeletionVector(blob));
  return [...positions];
}

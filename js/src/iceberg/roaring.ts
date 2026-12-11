// Iceberg v3 の削除ベクター (deletion-vector-v1) を読み、削除する行の位置を返す。
//
// Blob の形式は Puffin の仕様で決まっている。
//
//   1. ベクターの長さ (Magic を含む、4 バイトのビッグエンディアン)
//   2. Magic (D1 D3 39 64)
//   3. 64 bit の Roaring bitmap (portable format)
//   4. Magic と Roaring bitmap の CRC-32 (4 バイトのビッグエンディアン)
//
// 64 bit の Roaring bitmap は、上位 32 bit のキーごとに 32 bit の Roaring bitmap を持つ。
// 32 bit の Roaring bitmap は、配列・ビットセット・run のコンテナを持つ。
//
// CRC-32 の検証は Rust の Wasm に任せる。削除位置の唯一の保存先が Puffin になったため、
// 壊れたビットマップを受け入れると、削除していない行を読み取りから除外してしまう。

import { ensurePackagedWasm } from "../wasm-loader.ts";
import { callInitializedWasm } from "../wasm.ts";
import { verifyDeletionVector } from "../wasm/ake_wasm.js";

/** Blob の Magic (D1 D3 39 64) */
const DELETION_VECTOR_MAGIC = [209, 211, 57, 100] as const;

/** run container を使わない形式の cookie */
const SERIAL_COOKIE_NO_RUNCONTAINER = 12_346;

/** run container を使う形式の cookie。下位 16 bit だけを使う */
const SERIAL_COOKIE = 12_347;

/** run container を使う形式で、オフセットを省略できるコンテナ数の上限 */
const NO_OFFSET_THRESHOLD = 4;

/** 1 つの 32 bit コンテナに含められる値の数 */
const CONTAINER_SIZE = 65_536;

/** 読み取りの残りが足りることを確かめる */
function require(position: number, length: number, end: number): void {
  if (position + length > end) {
    throw new Error("deletion vector bitmap is truncated");
  }
}

/** cookie とコンテナの数を読む */
function readCookie(
  view: DataView,
  start: number,
  end: number,
): {
  readonly containerCount: number;
  readonly hasRuns: boolean;
  readonly position: number;
} {
  require(start, 4, end);
  const cookie = view.getUint32(start, true);
  const position = start + 4;
  if (cookie === SERIAL_COOKIE_NO_RUNCONTAINER) {
    require(position, 4, end);
    const containerCount = view.getUint32(position, true);
    return { containerCount, hasRuns: false, position: position + 4 };
  }
  if (cookie % CONTAINER_SIZE === SERIAL_COOKIE) {
    return { containerCount: Math.floor(cookie / CONTAINER_SIZE) + 1, hasRuns: true, position };
  }
  throw new Error("deletion vector bitmap has an unknown cookie");
}

/** run container のビットセットを読む */
function readRunBitmap(
  view: DataView,
  position: number,
  containerCount: number,
  end: number,
): { readonly runBitmap: Uint8Array<ArrayBuffer>; readonly position: number } {
  const length = Math.ceil(containerCount / 8);
  require(position, length, end);
  const runBitmap = new Uint8Array(length);
  for (let index = 0; index < length; index += 1) {
    runBitmap[index] = view.getUint8(position + index);
  }
  return { runBitmap, position: position + length };
}

/** コンテナのキーと cardinality を読む */
function readHeaders(
  view: DataView,
  position: number,
  containerCount: number,
  end: number,
): { readonly keys: number[]; readonly cardinalities: number[]; readonly position: number } {
  require(position, containerCount * 4, end);
  const keys: number[] = [];
  const cardinalities: number[] = [];
  for (let index = 0; index < containerCount; index += 1) {
    keys.push(view.getUint16(position, true));
    cardinalities.push(view.getUint16(position + 2, true) + 1);
    position += 4;
  }
  return { keys, cardinalities, position };
}

/** コンテナ本体のオフセットを読む */
function readOffsets(
  view: DataView,
  position: number,
  containerCount: number,
  end: number,
): { readonly offsets: number[]; readonly position: number } {
  require(position, containerCount * 4, end);
  const offsets: number[] = [];
  for (let index = 0; index < containerCount; index += 1) {
    offsets.push(view.getUint32(position, true));
    position += 4;
  }
  return { offsets, position };
}

/** 配列コンテナを読み、次のコンテナの位置を返す */
function readArrayContainer(
  view: DataView,
  start: number,
  end: number,
  cardinality: number,
  emit: (low: number) => void,
): number {
  require(start, cardinality * 2, end);
  for (let item = 0; item < cardinality; item += 1) {
    emit(view.getUint16(start + item * 2, true));
  }
  return start + cardinality * 2;
}

/** ビットセットコンテナを読み、次のコンテナの位置を返す */
function readBitsetContainer(
  view: DataView,
  start: number,
  end: number,
  cardinality: number,
  emit: (low: number) => void,
): number {
  require(start, 8192, end);
  let seen = 0;
  for (let word = 0; word < 1024; word += 1) {
    const value = view.getBigUint64(start + word * 8, true);
    if (value !== 0n) {
      for (let bit = 0n; bit < 64n; bit += 1n) {
        if ((value & (1n << bit)) !== 0n) {
          emit(word * 64 + Number(bit));
          seen += 1;
        }
      }
    }
  }
  if (seen !== cardinality) {
    throw new Error("deletion vector bitset container has a wrong cardinality");
  }
  return start + 8192;
}

/** run コンテナを読み、次のコンテナの位置を返す */
function readRunContainer(
  view: DataView,
  start: number,
  end: number,
  cardinality: number,
  emit: (low: number) => void,
): number {
  require(start, 2, end);
  const runCount = view.getUint16(start, true);
  const runsEnd = start + 2 + runCount * 4;
  require(start, 2 + runCount * 4, end);
  let values = 0;
  for (let run = 0; run < runCount; run += 1) {
    const first = view.getUint16(start + 2 + run * 4, true);
    const length = view.getUint16(start + 2 + run * 4 + 2, true);
    for (let step = 0; step <= length; step += 1) {
      emit(first + step);
      values += 1;
    }
  }
  if (values !== cardinality) {
    throw new Error("deletion vector run container has a wrong cardinality");
  }
  return runsEnd;
}

/** 32 bit の Roaring bitmap を読み、コンテナごとの値を返す */
function readRoaringContainers(
  view: DataView,
  start: number,
  end: number,
  emit: (low: number) => void,
): void {
  const { containerCount, hasRuns, position: headerPosition } = readCookie(view, start, end);
  if (containerCount > CONTAINER_SIZE) {
    throw new Error("deletion vector bitmap has too many containers");
  }
  let position = headerPosition;
  let runBitmap: Uint8Array<ArrayBuffer> = new Uint8Array(0);
  if (hasRuns) {
    const { runBitmap: runs, position: runsPosition } = readRunBitmap(
      view,
      position,
      containerCount,
      end,
    );
    runBitmap = runs;
    position = runsPosition;
  }
  const {
    keys,
    cardinalities,
    position: headersPosition,
  } = readHeaders(view, position, containerCount, end);
  position = headersPosition;
  let offsets: readonly number[] = [];
  const hasOffsets = !hasRuns || containerCount >= NO_OFFSET_THRESHOLD;
  if (hasOffsets) {
    const { offsets: read, position: offsetsPosition } = readOffsets(
      view,
      position,
      containerCount,
      end,
    );
    offsets = read;
    position = offsetsPosition;
  }
  // オフセットは、Roaring bitmap の先頭 (cookie) からの位置である
  const dataStart = start;
  for (let index = 0; index < containerCount; index += 1) {
    const cardinality = cardinalities[index];
    if (cardinality === undefined) {
      throw new Error("deletion vector bitmap container is missing");
    }
    const isRun = hasRuns && ((runBitmap[index >>> 3] ?? 0) & (1 << (index & 7))) !== 0;
    const containerStart = hasOffsets ? dataStart + (offsets[index] ?? 0) : position;
    // 32 bit の Roaring bitmap は、上位 16 bit のキーごとにコンテナを持つ
    const high = (keys[index] ?? 0) * CONTAINER_SIZE;
    const emitLow = (low: number): void => {
      emit(high + low);
    };
    if (isRun) {
      position = readRunContainer(view, containerStart, end, cardinality, emitLow);
    } else if (cardinality > 4096) {
      position = readBitsetContainer(view, containerStart, end, cardinality, emitLow);
    } else {
      position = readArrayContainer(view, containerStart, end, cardinality, emitLow);
    }
  }
}

/**
 * 削除ベクターの Blob から、削除する行の位置を読む
 *
 * 位置は、データファイルの先頭を 0 とした行番号である。64 bit の値として返す。
 * 長さ、Magic、CRC-32 を検証し、壊れている Blob は例外にする。
 */
export async function decodeDeletionVector(blob: Uint8Array): Promise<bigint[]> {
  await ensurePackagedWasm();
  // CRC-32 の検証は Rust の Wasm で行う。壊れていればここで例外になる
  callInitializedWasm(() => {
    verifyDeletionVector(blob);
  });
  if (blob.byteLength < 12) {
    throw new Error("deletion vector is too short");
  }
  const view = new DataView(blob.buffer, blob.byteOffset, blob.byteLength);
  const length = view.getUint32(0, false);
  if (4 + length + 4 !== blob.byteLength) {
    throw new Error("deletion vector length does not match the blob");
  }
  for (let index = 0; index < DELETION_VECTOR_MAGIC.length; index += 1) {
    if (blob[4 + index] !== DELETION_VECTOR_MAGIC[index]) {
      throw new Error("deletion vector magic does not match");
    }
  }
  const bitmapStart = 8;
  const bitmapEnd = 4 + length;
  if (bitmapEnd - bitmapStart < 8) {
    throw new Error("deletion vector bitmap is truncated");
  }
  const count = view.getBigUint64(bitmapStart, true);
  if (count !== 1n) {
    // Ake は 1 つのデータファイルに 1 つの bitmap しか書かない
    throw new Error("deletion vector has an unsupported bitmap count");
  }
  const key = BigInt(view.getUint32(bitmapStart + 8, true));
  const positions: bigint[] = [];
  readRoaringContainers(view, bitmapStart + 12, bitmapEnd, (low) => {
    positions.push((key << 32n) | BigInt(low));
  });
  return positions;
}

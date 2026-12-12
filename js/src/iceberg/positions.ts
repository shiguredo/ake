// 削除ベクターの位置を、Puffin から読む。
//
// 位置はカタログに持たず、Puffin の Blob から読む。カタログに持つと、Puffin と
// IndexedDB に同じ情報を二重に保存することになり、削除する行が多いほど無駄が増える。

import type { CatalogDeleteFile } from "./catalog.ts";
import { readIcebergFile } from "./export.ts";
import { decodeDeletionVector } from "./roaring.ts";

/** 数値の文字列を、負でない安全な整数として読む */
function longOf(text: string, name: string): number {
  const value = Number(text);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`deletion vector ${name} is not a non-negative safe integer`);
  }
  return value;
}

/**
 * 削除ファイルの一覧から、データファイルごとの削除位置を読む
 *
 * 同じ Puffin を参照する削除ファイルは、1 回だけ読む。位置は 10 進の文字列にする。
 * `cache` を渡すと、呼び出しをまたいで読み込んだ Puffin を再利用する。
 */
export async function readDeletionPositions(
  storeDirectory: string,
  deleteFiles: readonly CatalogDeleteFile[],
  cache: Map<string, Uint8Array> = new Map<string, Uint8Array>(),
): Promise<Map<string, Set<string>>> {
  const positions = new Map<string, Set<string>>();
  if (deleteFiles.length === 0) {
    return positions;
  }
  for (const file of deleteFiles) {
    let loaded = cache.get(file.puffinRelativePath);
    if (loaded === undefined) {
      loaded = await readIcebergFile(storeDirectory, file.puffinRelativePath);
      cache.set(file.puffinRelativePath, loaded);
    }
    const offset = longOf(file.contentOffset, "content offset");
    const length = longOf(file.contentSizeInBytes, "content size");
    if (offset + length > loaded.byteLength) {
      throw new Error(`deletion vector is out of range: path=${file.puffinRelativePath}`);
    }
    const decoded = await decodeDeletionVector(loaded.subarray(offset, offset + length));
    let target = positions.get(file.referencedDataFile);
    if (target === undefined) {
      target = new Set<string>();
      positions.set(file.referencedDataFile, target);
    }
    for (const position of decoded) {
      target.add(position.toString());
    }
  }
  return positions;
}

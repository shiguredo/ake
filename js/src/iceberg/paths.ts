// ストアが管理するファイルのパスを扱う。
//
// OPFS 上のパスは、テーブルのデータファイルと、削除ベクターの Puffin に分かれる。
// 生成する側と判定する側で同じ規則を使うため、ここにまとめる。

/** 削除ベクターの Puffin の、拡張子を含む接尾辞 */
const PUFFIN_SUFFIX = ".puffin";

/** ストアが管理するファイルの、先頭のディレクトリ */
const TABLE_PREFIX = "tables/";

/** 削除ベクターの Puffin を、ストアのルートからの相対パスで作る */
export function deletionVectorPathOf(table: string, version: number): string {
  return `${TABLE_PREFIX}${table}/metadata/dv-${version}-${crypto.randomUUID()}${PUFFIN_SUFFIX}`;
}

/** 削除ベクターの Puffin の相対パスかを返す */
export function isDeletionVectorPath(path: string): boolean {
  return path.startsWith(TABLE_PREFIX) && path.endsWith(PUFFIN_SUFFIX);
}

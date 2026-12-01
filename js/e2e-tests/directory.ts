// テストごとに独立したストアのディレクトリの名前を作る。
//
// Playwright の WebKit は、ユーザーデータディレクトリを分けても OPFS を共有する。
// テストが同じディレクトリを使うと、並列に実行したときや、同じ環境で繰り返し実行した
// ときに、テストのデータが混ざる。テストごとに違う名前を使い、OPFS を共有していても
// テストが互いに干渉しないようにする。

import { randomUUID } from "node:crypto";

/** このワーカーが作った、まだ OPFS から削除していないストアのディレクトリの名前 */
const created = new Set<string>();

/** テストだけが使う、ストアのディレクトリの名前を作る */
export function storeDirectory(prefix: string): string {
  const name = `${prefix}-${randomUUID()}`;
  created.add(name);
  return name;
}

/**
 * 作ったストアのディレクトリの名前をすべて取り出す
 *
 * 取り出した名前は、次にこの関数を呼び出すまでに作られたものとは区別される。
 * WebKit は OPFS をユーザーデータディレクトリの外に残すため、テストが終わった後に
 * 削除するために使う。
 */
export function takeStoreDirectories(): string[] {
  const names = [...created];
  created.clear();
  return names;
}

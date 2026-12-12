// String の identity transform を確かめるデモ。
//
// 保持期間を設定したストアでは値 transform のテーブルを作れないため、本体のストアとは別の、
// 保持期間を設定しないストアを使う。値ごとに分かれたデータファイルのパスと行数を返し、
// 終わったらデモ用のディレクトリを削除する。
//
// パーティションのパスは `p/s_<URL-safe base64>/` になり、Unicode と空文字列も一意に
// 表現できる。パスには値そのものが現れない。

import { Store } from "@shiguredo/ake";

/** デモ用のストアのディレクトリの名前 */
const DEMO_DIRECTORY = "ake-example-string-identity";

/** デモ用のテーブルの名前 */
const DEMO_TABLE = "events";

/** デモ用のパーティションの幅 (ミリ秒)。値 transform では幅を使わない */
const DEMO_PARTITION_MS = 60_000;

/**
 * デモで追加する値
 *
 * 空文字列、ASCII、Unicode の値を含める。同じ値を離して並べ、値ごとに 1 つのファイルへ
 * まとまることを見せる。
 */
const DEMO_VALUES = ["video", "", "音声", "video", "😀", ""];

/** デモの結果の 1 行 */
export interface StringIdentityRow {
  /** パーティションの値 (データファイルに入っている行の値) */
  readonly value: string;
  /** その値の行数 */
  readonly rows: number;
  /** その値のデータファイルのパス */
  readonly path: string;
}

/** デモ用のストアを、開いていれば削除する */
async function removeDemoDirectory(): Promise<void> {
  try {
    await Store.destroy(DEMO_DIRECTORY);
  } catch {
    // 開いているストアが残っている場合は削除できない。次のデモで開き直す
  }
}

/**
 * String の identity transform のデモを実行する
 *
 * 値ごとにデータファイルが分かれることと、その保存パスを返す。デモ用のストアは終わったら
 * 削除する。
 */
export async function runStringIdentityDemo(): Promise<readonly StringIdentityRow[]> {
  // 前回のデモが残したディレクトリがあれば、開き直す前に削除する
  await removeDemoDirectory();
  const store = await Store.open({
    directory: DEMO_DIRECTORY,
    partitionMs: DEMO_PARTITION_MS,
    autoCommitIntervalMs: 0,
    autoCompactMinSegments: 0,
  });
  try {
    const table = await store.table(
      DEMO_TABLE,
      { id: "int32", kind: "string" },
      { partition: { column: "kind", transform: "identity" } },
    );
    DEMO_VALUES.forEach((kind, index) => {
      table.append({ id: index + 1, kind });
    });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      // 値ごとにデータファイルが 1 つできている。行数はセグメントの情報から数える
      const rows = new Map<string, StringIdentityRow>();
      for (const segment of snapshot.segments) {
        const value = segment.partitionStringIdentity;
        if (value !== undefined) {
          const current = rows.get(value);
          rows.set(value, {
            value,
            rows: (current?.rows ?? 0) + Number(segment.rows ?? 0n),
            path: segment.path,
          });
        }
      }
      return [...rows.values()].toSorted((left, right) => (left.value < right.value ? -1 : 1));
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await removeDemoDirectory();
  }
}

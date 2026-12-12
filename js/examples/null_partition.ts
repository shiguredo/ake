// 値 transform のソースに NULL を含むデモ。
//
// 保持期間を設定したストアでは値 transform のテーブルを作れないため、本体のストアとは別の、
// 保持期間を設定しないストアを使う。NULL の行は transform を適用せず、`p/null` の 1 つの
// パーティションへまとめる。transform の結果ごとのパーティションと、NULL のパーティションの
// パスと行数を返し、終わったらデモ用のディレクトリを削除する。

import { Store } from "@shiguredo/ake";
import type { PartitionDefinition } from "@shiguredo/ake";

/** デモ用のストアのディレクトリの名前 */
const DEMO_DIRECTORY = "ake-example-null-partition";

/** デモ用のパーティションの幅 (ミリ秒)。値 transform では幅を使わない */
const DEMO_PARTITION_MS = 60_000;

/**
 * デモで作るテーブル
 *
 * ソースの `kind` は NULL を許容する。同じ値を離して並べ、NULL の行と transform の結果の
 * 行が、それぞれ 1 つのデータファイルへまとまることを見せる。
 */
const DEMO_TABLES: readonly {
  readonly table: string;
  readonly partition: PartitionDefinition;
  readonly kinds: readonly (bigint | undefined)[];
}[] = [
  {
    table: "identity",
    partition: { column: "kind", transform: "identity" },
    kinds: [7n, undefined, 7n, undefined],
  },
  {
    table: "bucket",
    partition: { column: "kind", transform: "bucket[4]" },
    // 34 の bucket は 4 つのうちの 3 である
    kinds: [34n, undefined, 34n, undefined],
  },
  {
    table: "truncate",
    partition: { column: "kind", transform: "truncate[10]" },
    // -1 は幅 10 で小さい側へ切り捨てられて -10 になる
    kinds: [-1n, undefined, -1n, undefined],
  },
];

/** デモの結果の 1 行 */
export interface NullPartitionRow {
  /** テーブルの名前 (transform の種類を表す) */
  readonly table: string;
  /** パーティションの transform の名前 */
  readonly transform: string;
  /** データファイルのパス */
  readonly path: string;
  /** そのデータファイルの行数 */
  readonly rows: number;
  /** NULL の行だけのパーティションかどうか */
  readonly nullPartition: boolean;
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
 * NULL を含む値 transform のデモを実行する
 *
 * transform ごとにデータファイルが分かれ、NULL の行だけが `p/null` のパーティションへ入る
 * ことを、保存パスと行数で返す。デモ用のストアは終わったら削除する。
 */
export async function runNullPartitionDemo(): Promise<readonly NullPartitionRow[]> {
  // 前回のデモが残したディレクトリがあれば、開き直す前に削除する
  await removeDemoDirectory();
  const store = await Store.open({
    directory: DEMO_DIRECTORY,
    partitionMs: DEMO_PARTITION_MS,
    autoCommitIntervalMs: 0,
    autoCompactMinSegments: 0,
  });
  try {
    for (const definition of DEMO_TABLES) {
      const table = await store.table(
        definition.table,
        // `?` を付けたカラムは NULL を許容する
        { id: "int32", kind: "int64?" },
        { partition: definition.partition },
      );
      definition.kinds.forEach((kind, index) => {
        // NULL の行はカラムの値を省略する
        table.append(kind === undefined ? { id: index + 1 } : { id: index + 1, kind });
      });
    }
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const rows: NullPartitionRow[] = [];
      for (const definition of DEMO_TABLES) {
        const segments = snapshot.segments.filter((segment) => segment.table === definition.table);
        rows.push(
          ...segments.map((segment) => ({
            table: definition.table,
            transform: definition.partition.transform,
            path: segment.path,
            rows: Number(segment.rows ?? 0n),
            nullPartition: segment.partitionNull === true,
          })),
        );
      }
      return rows.toSorted(
        (left, right) =>
          left.table.localeCompare(right.table) || left.path.localeCompare(right.path),
      );
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await removeDemoDirectory();
  }
}

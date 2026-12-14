// 時間と文字列の値で分けるデモ。1 時間ごとの区間と文字列の組み合わせで保存先が決まる。

import { Store } from "@shiguredo/ake";

/** デモ用のストアのディレクトリの名前 */
const DEMO_DIRECTORY = "ake-example-composite-partition";

/** デモ用のテーブルの名前 */
const DEMO_TABLE = "events";

/**
 * デモで追加する値
 *
 * 空文字列、ASCII、Unicode の値を含める。同じ値を離して並べ、複合キーごとに 1 つの
 * ファイルへまとまることを見せる。
 */
const DEMO_KINDS = ["video", "", "音声", "video", "😀", ""];

/** デモの結果の 1 行 */
export interface CompositePartitionRow {
  /** パーティションのディレクトリ名 (型付きのコンポーネントを `.` で結合した名前) */
  readonly partition: string;
  /** そのパーティションの行数 */
  readonly rows: number;
  /** そのパーティションのデータファイルのパス */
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
 * 複数フィールドのパーティションのデモを実行する
 *
 * 時間 transform と String の identity transform の複合キーごとにデータファイルが
 * 分かれることと、その保存パスを返す。デモ用のストアは終わったら削除する。
 */
export async function runCompositePartitionDemo(): Promise<readonly CompositePartitionRow[]> {
  // 前回のデモが残したディレクトリがあれば、開き直す前に削除する
  await removeDemoDirectory();
  const store = await Store.open({ directory: DEMO_DIRECTORY, compaction: { automatic: false } });
  try {
    const table = await store.openTable(
      DEMO_TABLE,
      { id: "int32", kind: "string" },
      {
        partition: [{ transform: "hour" }, { column: "kind", transform: "identity" }],
      },
    );
    DEMO_KINDS.forEach((kind, index) => {
      table.append({ id: index + 1, kind });
    });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      // 複合キーごとにデータファイルが 1 つできている。行数はセグメントの情報から数える
      const rows = new Map<string, CompositePartitionRow>();
      for (const segment of snapshot.segments) {
        const current = rows.get(segment.partitionName);
        rows.set(segment.partitionName, {
          partition: segment.partitionName,
          rows: (current?.rows ?? 0) + Number(segment.rows ?? 0n),
          path: segment.path,
        });
      }
      return [...rows.values()].toSorted((left, right) =>
        left.partition < right.partition ? -1 : 1,
      );
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await removeDemoDirectory();
  }
}

// 複数フィールドのパーティションを確かめるデモ。
//
// 受け付けた時刻の時間 transform と、文字列のカラムの identity transform を組み合わせた
// 複合キーで行を分ける。保持期間を設定したストアでは複数フィールドのパーティションを
// 使えないため、本体のストアとは別の、保持期間を設定しないストアを使う。複合キーごとに
// 分かれたデータファイルのパスと行数を返し、終わったらデモ用のディレクトリを削除する。
//
// 保存パスは型付きのコンポーネントを `.` で結合した名前になる。時間 transform の
// コンポーネントには `t` の接頭辞が付き、String の identity transform のコンポーネントは
// `s_<URL-safe base64>` になる。

import { Store } from "@shiguredo/ake";

/** デモ用のストアのディレクトリの名前 */
const DEMO_DIRECTORY = "ake-example-composite-partition";

/** デモ用のテーブルの名前 */
const DEMO_TABLE = "events";

/** デモ用のパーティションの幅 (ミリ秒) */
const DEMO_PARTITION_MS = 60_000;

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

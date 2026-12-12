// 実行中の partition spec の変更を確かめるデモ。
//
// 最初は受け付けた時刻の 1 時間ごとの spec で行を書き、そのあと spec を `kind` の
// identity transform に変えて、続きの行を書く。古いデータファイルは spec 0 のまま残り、
// 新しいデータファイルは `p/v1_...` のパスに書かれる。両方をスナップショットから読み、
// パーティションと spec ID を表示する。
//
// 保持期間を設定したストアでは値 transform の spec を使えないため、このデモは本体とは
// 別の、保持期間を設定しないストアを使う。

import { Store } from "@shiguredo/ake";

/** デモ用のストアのディレクトリの名前 */
const DEMO_DIRECTORY = "ake-example-partition-evolution";

/** デモ用のテーブルの名前 */
const DEMO_TABLE = "evolved_events";

/** デモ用のパーティションの幅 (ミリ秒) */
const DEMO_PARTITION_MS = 60_000;

/** デモの結果の 1 行 */
export interface PartitionEvolutionRow {
  /** パーティションのディレクトリ名 */
  readonly partition: string;
  /** パーティションが使った partition spec の ID */
  readonly specId: number;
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
 * partition spec の変更のデモを実行する
 *
 * spec 0 の時間 transform の行と、spec 1 の identity transform の行の両方が、1 つの
 * テーブルのスナップショットに残ることを見せる。デモ用のストアは終わったら削除する。
 */
export async function runPartitionEvolutionDemo(): Promise<readonly PartitionEvolutionRow[]> {
  // 前回のデモが残したディレクトリがあれば、開き直す前に削除する
  await removeDemoDirectory();
  const store = await Store.open({
    directory: DEMO_DIRECTORY,
    partitionMs: DEMO_PARTITION_MS,
    autoCommitIntervalMs: 0,
    autoCompactMinSegments: 0,
  });
  try {
    const table = await store.table(DEMO_TABLE, { id: "int32", kind: "string" });
    // 最初は spec 0 (受け付けた時刻の 1 時間ごと) で書く
    table.append({ id: 1, kind: "video" });
    table.append({ id: 2, kind: "audio" });
    await store.commit();

    // spec を kind の identity transform に変える。開いていたセグメントは確定し、以降の
    // 行は新しい spec で書かれる
    await store.alterPartition(DEMO_TABLE, { column: "kind", transform: "identity" });
    table.append({ id: 3, kind: "video" });
    table.append({ id: 4, kind: "text" });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      // パーティションごとにデータファイルが 1 つできる。spec ID はセグメントの情報から読む
      const rows = new Map<string, PartitionEvolutionRow>();
      for (const segment of snapshot.segments) {
        if (segment.table === DEMO_TABLE) {
          const current = rows.get(segment.partitionName);
          rows.set(segment.partitionName, {
            partition: segment.partitionName,
            specId: segment.partitionSpecId,
            rows: (current?.rows ?? 0) + Number(segment.rows ?? 0n),
            path: segment.path,
          });
        }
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

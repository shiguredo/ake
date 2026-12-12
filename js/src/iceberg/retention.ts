// Iceberg のカタログに対するリテンションの判定。

import type { MaintenanceClock } from "../messages.ts";
import { DEFAULT_PARTITION_MS, normalizeRetention } from "../retention.ts";
import type { RetentionOptions } from "../retention.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";

export type { RetentionOptions } from "../retention.ts";

/** カタログやストレージを開く前にオプションを検証する */
export function normalizeIcebergRetention(
  retention: RetentionOptions | false | undefined,
  partitionMs: number | undefined,
): RetentionOptions | undefined {
  return normalizeRetention(retention, partitionMs ?? DEFAULT_PARTITION_MS);
}

/** 対象テーブルの保持期間を返す。オブジェクトの継承プロパティは設定として扱わない */
export function retentionAgeOf(retention: RetentionOptions, table: string): number | undefined {
  const perTable = retention.tableMaxAgeMs;
  return perTable !== undefined && Object.hasOwn(perTable, table)
    ? perTable[table]
    : retention.maxAgeMs;
}

/** 保持期間の猶予が過ぎたテーブルについて、期限切れとなるパーティションの終了時刻の上限を返す */
export function expiryCutoffOf(
  retention: RetentionOptions,
  table: string,
  clock: MaintenanceClock,
): bigint | undefined {
  const age = retentionAgeOf(retention, table);
  // 実時刻が進んだ状態で再起動してもすぐにデータを失わないよう、テーブルごとに猶予を置く。
  return age === undefined || clock.elapsedMs < age
    ? undefined
    : BigInt(clock.wallMs) + BigInt(clock.elapsedMs) - BigInt(age);
}

/**
 * Ake の相対パスから、受け付け時刻で区切ったパーティションの終了時刻を得る
 *
 * パスにはパーティションの幅が入っていないため、ストアの設定の幅を使う。
 */
export function partitionEndOf(path: string, partitionMs: number): bigint | undefined {
  const partition = parseSealedSegmentPath(path);
  // 期限の判定に使えないパスは、対象外にする。カタログの壊れた 1 件で保守を止めない
  // identity transform のパーティションは受け付けた時刻を持たないため、期限切れにしない
  return partition?.partitionStartMs === undefined
    ? undefined
    : partition.partitionStartMs + BigInt(partitionMs);
}

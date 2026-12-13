// Iceberg のカタログに対するリテンションの判定。
//
// パーティションの幅は、テーブルの partition spec の時間 transform から決まる。時間 transform
// のパーティションの終了時刻は「次のウィンドウの開始時刻」であり、パーティションはこの終了
// 時刻から保持期間以上が過ぎたときに丸ごと落とす。値 transform だけのパーティションは受け付けた
// 時刻を持たないため、時間では期限切れにしない。

import type { MaintenanceClock } from "../messages.ts";
import { isTimeTransformName } from "../partition.ts";
import { normalizeRetention } from "../retention.ts";
import type { RetentionOptions } from "../retention.ts";
import type { PartitionDefinition } from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";

export type { RetentionOptions } from "../retention.ts";

/** 1 時間のミリ秒。hour transform のウィンドウの幅である */
const HOUR_MS = 3_600_000;

/** 1 日のミリ秒。day transform のウィンドウの幅である */
const DAY_MS = 86_400_000;

/** 月 transform の最小のウィンドウの幅。2 月の 28 日である */
const MINIMUM_MONTH_MS = 28 * DAY_MS;

/** カタログやストレージを開く前にオプションを検証する */
export function normalizeIcebergRetention(
  retention: RetentionOptions | false | undefined,
): RetentionOptions | undefined {
  return normalizeRetention(retention);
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
 * partition spec に時間 transform のフィールドが 1 つだけある場合に、その transform を返す
 *
 * 値 transform だけの spec と、時間 transform のフィールドを持たない spec では undefined を
 * 返す。複数フィールドの spec でも、時間 transform のフィールドが 1 つだけあれば返す。
 */
export function timeTransformOf(spec: readonly PartitionDefinition[]): string | undefined {
  const timeFields = spec.filter((field) => isTimeTransformName(field.transform));
  return timeFields.length === 1 ? timeFields[0]?.transform : undefined;
}

/**
 * 時間 transform のウィンドウの最小の幅 (ミリ秒) を返す
 *
 * 保持期間はこの幅以上でなければならない。月の長さは 28 日から 31 日まで変わるため、最小の
 * 28 日を単位として扱う。時間 transform でない場合と、変換が分からない場合は undefined を
 * 返す。Rust 側の `PartitionTransform::minimum_window_ms` と同じ値である。
 */
export function minimumWindowMsOf(transform: string | undefined): number | undefined {
  if (transform === "hour") {
    return HOUR_MS;
  }
  if (transform === "day") {
    return DAY_MS;
  }
  if (transform === "month") {
    return MINIMUM_MONTH_MS;
  }
  return undefined;
}

/**
 * 時間 transform のウィンドウの終了時刻 (次のウィンドウの開始時刻) を返す
 *
 * 月の長さは 28 日から 31 日まで変わるため、ウィンドウの幅を足すのではなく、UTC の暦から
 * 翌月の 1 日を求める。
 */
export function timeWindowEndOf(transform: string, startMs: bigint): bigint | undefined {
  switch (transform) {
    case "hour": {
      return startMs + BigInt(HOUR_MS);
    }
    case "day": {
      return startMs + BigInt(DAY_MS);
    }
    case "month": {
      const start = new Date(Number(startMs));
      if (Number.isNaN(start.getTime())) {
        return undefined;
      }
      return BigInt(Date.UTC(start.getUTCFullYear(), start.getUTCMonth() + 1, 1));
    }
    default: {
      return undefined;
    }
  }
}

/** partition spec とウィンドウの開始時刻から、時間 transform のウィンドウの終了時刻を返す */
export function specPartitionEndOf(
  spec: readonly PartitionDefinition[],
  startMs: bigint,
): bigint | undefined {
  const transform = timeTransformOf(spec);
  return transform === undefined ? undefined : timeWindowEndOf(transform, startMs);
}

/**
 * カタログのデータファイルの、時間 transform のパーティションの終了時刻を返す
 *
 * パスから spec ID を復元し、spec の時間 transform から終了時刻を決める。パーティションの
 * 開始時刻は、カタログに記録した値を使う。記録がない古いデータファイルは、パスの名前から
 * 復元する。値 transform だけの spec と、パーティションの開始時刻を復元できないファイルでは
 * undefined を返す。
 */
export function partitionEndOf(
  file: { readonly relativePath: string; readonly partitionStartMs?: number },
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
): bigint | undefined {
  // 期限の判定に使えないパスは、対象外にする。カタログの壊れた 1 件で保守を止めない
  const partition = parseSealedSegmentPath(file.relativePath);
  const spec = specOf(partition?.specId ?? 0);
  if (spec === undefined) {
    return;
  }
  const startMs =
    file.partitionStartMs === undefined
      ? partition?.partitionStartMs
      : BigInt(file.partitionStartMs);
  return startMs === undefined ? undefined : specPartitionEndOf(spec, startMs);
}

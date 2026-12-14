// Iceberg のカタログに対するリテンションの判定。
//
// パーティションの幅は、テーブルの partition spec の時間 transform から決まる。時間 transform
// のパーティションの終了時刻は「次のウィンドウの開始時刻」であり、パーティションはこの終了
// 時刻から保持期間以上が過ぎたときに丸ごと落とす。値 transform だけのパーティションは受け付けた
// 時刻を持たないため、時間では期限切れにしない。

import type { MaintenanceClock } from "../messages.ts";
import { isTimeTransformName } from "../partition.ts";
import type { PartitionDefinition } from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import { RetentionShorterThanPartitionUnitError } from "./errors.ts";

/** 新しい版のメタデータとカタログの更新に使う、同じ時点の保持判定 */
export interface SnapshotHistory<Version> {
  readonly retained: readonly Version[];
  readonly expired: readonly Version[];
}

/** コンパクションで別のパスになった入力も含め、各版が参照するデータの期限を調べる */
export function partitionSnapshotsByData<
  File,
  Version extends { readonly dataFiles: readonly File[] },
>(versions: readonly Version[], expiredFile: (file: File) => boolean): SnapshotHistory<Version> {
  const retained: Version[] = [];
  const expired: Version[] = [];
  for (const version of versions) {
    if (version.dataFiles.some(expiredFile)) {
      expired.push(version);
    } else {
      retained.push(version);
    }
  }
  return { retained, expired };
}

/** 版番号は公開ごとに 1 ずつ増える。欠番より前の版は Iceberg の snapshot-log からも外れる */
export function snapshotAtTime<Version extends { readonly version: number }>(
  versions: readonly Version[],
  lastUpdatedMsOf: (version: Version) => number,
  timestampMs: number,
): Version | undefined {
  let expected = versions.at(-1)?.version;
  for (let index = versions.length - 1; index >= 0; index--) {
    const version = versions[index];
    if (version === undefined || version.version !== expected) {
      break;
    }
    if (lastUpdatedMsOf(version) <= timestampMs) {
      return version;
    }
    expected = version.version - 1;
  }
  return undefined;
}

/**
 * 次のスナップショットを公開するときに、過去版を保持する版と外す版に分ける
 *
 * 最新の `minCount - 1` 版は、公開からの経過時間にかかわらず残す。
 * `maxAgeMs` 以内の版も残す。最大期間に 0 以下を指定した場合は、期間による保持を
 * 行わず、件数だけで決める。
 */
export function partitionPreviousSnapshots<Version>(
  versions: readonly Version[],
  lastUpdatedMsOf: (version: Version) => number,
  minCount: number,
  maxAgeMs: number,
  nowMs: number,
): SnapshotHistory<Version> {
  // 新しい版を公開するため、保持数のうち 1 つを新しい版に使う
  const keepCount = Math.max(0, minCount - 1);
  const countStart = Math.max(0, versions.length - keepCount);
  const cutoff = nowMs - maxAgeMs;
  const retained: Version[] = [];
  const expired: Version[] = [];
  for (const [index, version] of versions.entries()) {
    if (index >= countStart || (maxAgeMs > 0 && lastUpdatedMsOf(version) >= cutoff)) {
      retained.push(version);
    } else {
      expired.push(version);
    }
  }
  return { retained, expired };
}

/** 1 時間のミリ秒。hour transform のウィンドウの幅である */
const HOUR_MS = 3_600_000;

/** 1 日のミリ秒。day transform のウィンドウの幅である */
const DAY_MS = 86_400_000;

/** 月 transform の最小のウィンドウの幅。2 月の 28 日である */
const MINIMUM_MONTH_MS = 28 * DAY_MS;

/** データの保持期間の既定値 (30 日) */
const DEFAULT_DATA_MAX_AGE_MS = 30 * DAY_MS;

/** ストア全体またはテーブルごとのデータの保持期間 */
export interface RetentionOptions {
  /** パーティションの終了時刻からデータを残す期間 (ミリ秒) */
  readonly maxAgeMs?: number;
}

/** ストア全体の保持期間。明示した場合だけテーブルごとの上限になる */
export interface NormalizedRetentionOptions {
  readonly maxAgeMs: number;
  readonly explicit: boolean;
}

/** 設定名の間違いを、既定値の指定やテーブルの設定の解除とみなさない */
function maxAgeMsOf(retention: RetentionOptions): number | undefined {
  if (typeof retention !== "object" || retention === null || Array.isArray(retention)) {
    throw new TypeError("invalid retention: expected an object");
  }
  for (const key of Object.keys(retention)) {
    if (key !== "maxAgeMs") {
      throw new TypeError(`unknown option: retention.${key}`);
    }
  }
  const { maxAgeMs } = retention;
  if (maxAgeMs !== undefined && (!Number.isSafeInteger(maxAgeMs) || maxAgeMs < 1)) {
    throw new RangeError(
      `invalid retention.maxAgeMs: expected a positive safe integer, actual=${maxAgeMs}`,
    );
  }
  return maxAgeMs;
}

/** ストア全体の保持期間を省略した場合は 30 日にする */
export function normalizeIcebergRetention(
  retention: RetentionOptions = {},
): NormalizedRetentionOptions {
  const maxAgeMs = maxAgeMsOf(retention);
  return { maxAgeMs: maxAgeMs ?? DEFAULT_DATA_MAX_AGE_MS, explicit: maxAgeMs !== undefined };
}

/** 省略時は保存済みの期間を維持する。空の設定なら個別指定を解除する */
export function tableMaxAgeMsOf(
  store: NormalizedRetentionOptions,
  table: string,
  saved: number | undefined,
  retention?: RetentionOptions,
): number | undefined {
  const age = retention === undefined ? saved : maxAgeMsOf(retention);
  if (store.explicit && age !== undefined && age > store.maxAgeMs) {
    throw new RangeError(
      `invalid table retention: expected at most retention.maxAgeMs (${store.maxAgeMs}), table=${table}, actual=${age}`,
    );
  }
  return age;
}

/** 過去の spec も含め、保持期間が時間 transform のウィンドウの幅以上であることを確かめる */
export function ensureRetentionCovers(
  table: string,
  specs: readonly (readonly PartitionDefinition[])[],
  age: number,
): void {
  for (const spec of specs) {
    const unitMs = minimumWindowMsOf(timeTransformOf(spec));
    if (unitMs !== undefined && age < unitMs) {
      throw new RetentionShorterThanPartitionUnitError(table, age, unitMs);
    }
  }
}

/** 保持期間の猶予が過ぎたテーブルについて、期限切れとなるパーティションの終了時刻の上限を返す */
export function expiryCutoffOf(age: number, clock: MaintenanceClock): bigint | undefined {
  // 実時刻が進んだ状態で再起動してもすぐにデータを失わないよう、テーブルごとに猶予を置く。
  return clock.elapsedMs < age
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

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

/** ストア全体のデータの保持設定 */
export interface RetentionOptions {
  /** パーティションの終了時刻からデータを残す期間 (ミリ秒) */
  readonly maxAgeMs?: number;
  /** 保持するデータの合計サイズの上限 (バイト)。省略した場合は容量による削除をしない */
  readonly maxBytes?: number;
}

/** テーブルごとのデータの保持設定。容量の上限はストア全体だけで指定する */
export interface TableRetentionOptions {
  /** パーティションの終了時刻からデータを残す期間 (ミリ秒) */
  readonly maxAgeMs?: number;
}

/** ストア全体の保持設定。明示した場合だけテーブルごとの期間の上限になる */
export interface NormalizedRetentionOptions {
  readonly maxAgeMs: number;
  readonly explicit: boolean;
  /** 保持するデータの合計サイズの上限 (バイト)。未指定なら容量による削除をしない */
  readonly maxBytes?: number;
}

/** 保持設定のオブジェクトかどうかを返す */
function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** エラーメッセージに載せる、不正な値の説明を返す */
function invalidValueText(value: unknown): string {
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") {
    return String(value);
  }
  if (value === null || value === undefined) {
    return String(value);
  }
  if (typeof value === "string" || typeof value === "object") {
    try {
      const text = JSON.stringify(value);
      return text ?? typeof value;
    } catch {
      return typeof value;
    }
  }
  return typeof value;
}

/**
 * 保持設定のオブジェクトを検証し、許可されたキーだけを持つことを確かめる
 *
 * 設定名の間違いを、既定値の指定やテーブルの設定の解除とみなさない。
 */
function retentionFieldsOf(
  retention: unknown,
  allowed: readonly string[],
): Readonly<Record<string, unknown>> {
  if (!isRecord(retention)) {
    throw new TypeError("invalid retention: expected an object");
  }
  for (const key of Object.keys(retention)) {
    if (!allowed.includes(key)) {
      throw new TypeError(`unknown option: retention.${key}`);
    }
  }
  return retention;
}

/** 正の安全な整数だけを受け付け、省略は undefined のままにする */
function positiveSafeIntegerOf(value: unknown, location: string): number | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(
      `invalid ${location}: expected a positive safe integer, actual=${invalidValueText(value)}`,
    );
  }
  return value;
}

/** ストア全体の保持設定を検証する。容量の上限はここだけで受け付ける */
function storeRetentionFieldsOf(retention: unknown): {
  readonly maxAgeMs?: number;
  readonly maxBytes?: number;
} {
  const fields = retentionFieldsOf(retention, ["maxAgeMs", "maxBytes"]);
  const maxAgeMs = positiveSafeIntegerOf(fields["maxAgeMs"], "retention.maxAgeMs");
  const maxBytes = positiveSafeIntegerOf(fields["maxBytes"], "retention.maxBytes");
  return {
    ...(maxAgeMs === undefined ? {} : { maxAgeMs }),
    ...(maxBytes === undefined ? {} : { maxBytes }),
  };
}

/**
 * テーブルごとの保持設定を検証する
 *
 * 容量の上限はストア全体だけで指定する。テーブルごとの設定に `maxBytes` を渡された場合は、
 * 黙って無視せずに拒否する。
 */
function tableRetentionFieldsOf(retention: unknown, table: string): { readonly maxAgeMs?: number } {
  if (isRecord(retention) && "maxBytes" in retention) {
    throw new TypeError(`retention.maxBytes is only supported for the store: table=${table}`);
  }
  const fields = retentionFieldsOf(retention, ["maxAgeMs"]);
  const maxAgeMs = positiveSafeIntegerOf(fields["maxAgeMs"], "retention.maxAgeMs");
  return maxAgeMs === undefined ? {} : { maxAgeMs };
}

/** ストア全体の保持期間を省略した場合は 30 日にする。容量の上限は省略時は無制限である */
export function normalizeIcebergRetention(
  retention: RetentionOptions = {},
): NormalizedRetentionOptions {
  const { maxAgeMs, maxBytes } = storeRetentionFieldsOf(retention);
  return {
    maxAgeMs: maxAgeMs ?? DEFAULT_DATA_MAX_AGE_MS,
    explicit: maxAgeMs !== undefined,
    ...(maxBytes === undefined ? {} : { maxBytes }),
  };
}

/** 省略時は保存済みの期間を維持する。空の設定なら個別指定を解除する */
export function tableMaxAgeMsOf(
  store: NormalizedRetentionOptions,
  table: string,
  saved: number | undefined,
  retention?: TableRetentionOptions,
): number | undefined {
  const age = retention === undefined ? saved : tableRetentionFieldsOf(retention, table).maxAgeMs;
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

/** パーティションの時間ウィンドウ。spec ID と開始時刻で識別する */
interface PartitionWindow {
  /** パーティションが使う partition spec の ID */
  readonly specId: number;
  /** 時間 transform のウィンドウの開始時刻 */
  readonly startMs: bigint;
  /** 時間 transform のウィンドウの終了時刻 */
  readonly endMs: bigint;
}

/**
 * カタログのデータファイルから、時間 transform のウィンドウを求める
 *
 * パスから spec ID を復元し、spec の時間 transform から終了時刻を決める。パーティションの
 * 開始時刻は、カタログに記録した値を使う。記録がない古いデータファイルは、パスの名前から
 * 復元する。値 transform だけの spec と、パーティションの開始時刻を復元できないファイルでは
 * undefined を返す。
 */
function partitionWindowOf(
  file: { readonly relativePath: string; readonly partitionStartMs?: number },
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
): PartitionWindow | undefined {
  // 期限の判定に使えないパスは、対象外にする。カタログの壊れた 1 件で保守を止めない
  const partition = parseSealedSegmentPath(file.relativePath);
  const specId = partition?.specId ?? 0;
  const spec = specOf(specId);
  if (spec === undefined) {
    return;
  }
  const startMs =
    file.partitionStartMs === undefined
      ? partition?.partitionStartMs
      : BigInt(file.partitionStartMs);
  if (startMs === undefined) {
    return;
  }
  const endMs = specPartitionEndOf(spec, startMs);
  return endMs === undefined ? undefined : { specId, startMs, endMs };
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
  return partitionWindowOf(file, specOf)?.endMs;
}

/** 容量による削除の候補にする、1 つの時間ウィンドウ */
export interface CapacityWindow<File> {
  /** ウィンドウが属するテーブル */
  readonly table: string;
  /** パーティションが使う partition spec の ID */
  readonly specId: number;
  /** 時間 transform のウィンドウの開始時刻 */
  readonly startMs: bigint;
  /** 時間 transform のウィンドウの終了時刻 */
  readonly endMs: bigint;
  /** ウィンドウに属するデータファイル */
  readonly files: readonly File[];
}

/** 容量のウィンドウを識別するキーを返す */
export function capacityWindowKeyOf(window: {
  readonly table: string;
  readonly specId: number;
  readonly startMs: bigint | number;
}): string {
  return `${window.table}\u0000${window.specId}\u0000${window.startMs}`;
}

/** 容量の削除で比べる順序。終了時刻、テーブル名、spec ID、開始時刻の昇順 */
function compareCapacityWindows(
  left: {
    readonly table: string;
    readonly specId: number;
    readonly startMs: bigint;
    readonly endMs: bigint;
  },
  right: {
    readonly table: string;
    readonly specId: number;
    readonly startMs: bigint;
    readonly endMs: bigint;
  },
): number {
  if (left.endMs !== right.endMs) {
    return left.endMs < right.endMs ? -1 : 1;
  }
  if (left.table !== right.table) {
    return left.table < right.table ? -1 : 1;
  }
  if (left.specId !== right.specId) {
    return left.specId - right.specId;
  }
  if (left.startMs !== right.startMs) {
    return left.startMs < right.startMs ? -1 : 1;
  }
  return 0;
}

/** 容量の削除の候補として集めた、1 つの時間ウィンドウ */
interface CapacityWindowGroup<File> {
  readonly table: string;
  readonly specId: number;
  readonly startMs: bigint;
  readonly endMs: bigint;
  readonly files: File[];
}

/** 容量の候補にデータファイルを 1 件加える。対象外のファイルは加えない */
function addCapacityWindowFile<
  File extends {
    readonly relativePath: string;
    readonly partitionStartMs?: number;
  },
>(
  groups: Map<string, CapacityWindowGroup<File>>,
  table: string,
  file: File,
  specOf: (table: string, specId: number) => readonly PartitionDefinition[] | undefined,
  logicalWallMs: bigint,
  excludedPaths: ReadonlySet<string>,
): void {
  // 時間による期限切れで落とすファイルは、容量の候補にしない
  if (excludedPaths.has(file.relativePath)) {
    return;
  }
  const window = partitionWindowOf(file, (specId) => specOf(table, specId));
  // 現在のウィンドウと未来のウィンドウは、書き込み先や読み取りの対象になり得るため残す
  if (window === undefined || window.endMs > logicalWallMs) {
    return;
  }
  const key = capacityWindowKeyOf({ table, specId: window.specId, startMs: window.startMs });
  const group = groups.get(key);
  if (group === undefined) {
    groups.set(key, {
      table,
      specId: window.specId,
      startMs: window.startMs,
      endMs: window.endMs,
      files: [file],
    });
  } else {
    group.files.push(file);
  }
}

/**
 * 容量による削除で落とす、最も古い完了済みの時間ウィンドウを返す
 *
 * 削除の単位は、テーブル、spec ID、ウィンドウ開始時刻が同じデータファイルの組である。
 * 1 つの時間フィールドの spec では 1 パーティションに対応し、複合 spec では同じ時間
 * ウィンドウに属する値パーティションをまとめて落とす。現在のウィンドウと未来のウィンドウは
 * 書き込み先や読み取りの対象になり得るため残す。値 transform だけの spec と、開始時刻を
 * 復元できないファイルも対象外にする。
 *
 * 呼び出し側は、時間による期限切れで既に落とすファイルを `excludedPaths` に渡す。
 * 1 回の保守で落とすウィンドウを 1 つに絞ることで、削除するファイルと書き換えるメタデータの
 * 量を抑える。上限に達するまで複数回の保守が必要になることがある。
 */
export function oldestCapacityWindowOf<
  File extends {
    readonly relativePath: string;
    readonly partitionStartMs?: number;
  },
>(
  tables: readonly { readonly table: string; readonly files: readonly File[] }[],
  specOf: (table: string, specId: number) => readonly PartitionDefinition[] | undefined,
  logicalWallMs: bigint,
  excludedPaths: ReadonlySet<string>,
): CapacityWindow<File> | undefined {
  const groups = new Map<string, CapacityWindowGroup<File>>();
  for (const { table, files } of tables) {
    for (const file of files) {
      addCapacityWindowFile(groups, table, file, specOf, logicalWallMs, excludedPaths);
    }
  }
  let oldest: CapacityWindowGroup<File> | undefined;
  for (const group of groups.values()) {
    if (oldest === undefined || compareCapacityWindows(group, oldest) < 0) {
      oldest = group;
    }
  }
  return oldest;
}

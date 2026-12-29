// Iceberg のカタログに対するリテンションの判定と、確定済みセグメントの扱い。
//
// 書き込み時の partition spec で取り込みウィンドウを決める。次のウィンドウの開始時刻から
// 保持期間以上が過ぎたら、同じ取り込みウィンドウの全パーティションをまとめて落とす。
// 取り込みウィンドウがない spec は、時間と容量のどちらでも削除しない。
// 容量で落としたウィンドウと、確定済みセグメントの一覧から外す対象もここで判定する。

import type { MaintenanceClock } from "../messages.ts";
import { bucketCountOf, isTimeTransformName } from "../partition.ts";
import type { PartitionHistory } from "../partition.ts";
import type { PartitionDefinition } from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import type { PartitionComponent } from "../segment_path.ts";
import type { SegmentInfo } from "../store.ts";
import type { RetiredCapacityWindow } from "./catalog.ts";
import { PartitionSpecMismatchError, RetentionShorterThanPartitionUnitError } from "./errors.ts";
import { isTimePartitionSegment, rangesOverlap } from "./segments.ts";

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

/** テーブルごとのデータの保持設定。容量の上限はストア全体だけで指定する */
export interface TableRetentionOptions {
  /** パーティションの終了時刻からデータを残す期間 (ミリ秒) */
  readonly maxAgeMs?: number;
}

/** ストア全体のデータの保持設定 */
export interface RetentionOptions extends TableRetentionOptions {
  /** 保持するデータの合計サイズの上限 (バイト)。省略した場合は容量による削除をしない */
  readonly maxBytes?: number;
}

/** ストア全体の保持設定。明示した場合だけテーブルごとの期間の上限になる */
export interface NormalizedRetentionOptions extends RetentionOptions {
  readonly maxAgeMs: number;
  readonly explicit: boolean;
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

/** ストア全体の保持期間を省略した場合は 30 日にする。容量の上限は省略時は容量による削除をしない */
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

/** 過去の spec も含め、保持期間が取り込みウィンドウの最小幅以上であることを確かめる */
export function ensureRetentionCovers(
  table: string,
  specs: readonly (readonly PartitionDefinition[])[],
  age: number,
): void {
  for (const spec of specs) {
    const unitMs = minimumWindowMsOf(ingestionTimeFieldOf(spec)?.transform);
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
 * 取り込み用の時間 transform が 1 つだけある場合に、そのフィールドを返す
 *
 * 内部の spec では合成カラムを変換元とするときに column を省略する。アプリケーションが
 * 定義したカラムの値は、時間 transform であっても配置にだけ使い、削除の基準にはしない。
 */
function ingestionTimeFieldOf(
  spec: readonly PartitionDefinition[],
): PartitionDefinition | undefined {
  let ingestion: PartitionDefinition | undefined;
  for (const field of spec) {
    if (field.column === undefined && isTimeTransformName(field.transform)) {
      if (ingestion !== undefined) {
        return;
      }
      ingestion = field;
    }
  }
  return ingestion;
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
function timeWindowEndOf(transform: string, startMs: bigint): bigint | undefined {
  // パスの時刻も、カタログやエンジンとの間で正確に往復できる範囲に限る。
  if (startMs < 0n || startMs > BigInt(Number.MAX_SAFE_INTEGER)) {
    return;
  }
  switch (transform) {
    case "hour": {
      // ミリ秒が安全な整数でも、エポックからの時間数は Iceberg の int を超え得る。
      // 根拠: Apache Iceberg Table Spec の "Partition Transforms" 節。hour の結果は
      // 符号付き 32 bit の int であり、上限は 2,147,483,647 である。仕様はバージョン付きで
      // 将来変更される可能性がある。
      const hour = BigInt(HOUR_MS);
      return startMs % hour === 0n && startMs / hour <= 2_147_483_647n ? startMs + hour : undefined;
    }
    case "day": {
      return startMs % BigInt(DAY_MS) === 0n ? startMs + BigInt(DAY_MS) : undefined;
    }
    case "month": {
      const start = new Date(Number(startMs));
      if (startMs % BigInt(DAY_MS) !== 0n || start.getUTCDate() !== 1) {
        return undefined;
      }
      // 月初を表せても、翌月の 1 日が Date の範囲を超えることがある。
      const end = Date.UTC(start.getUTCFullYear(), start.getUTCMonth() + 1, 1);
      return Number.isSafeInteger(end) ? BigInt(end) : undefined;
    }
    default: {
      return undefined;
    }
  }
}

/** partition spec と取り込みウィンドウの開始時刻から、終了時刻を返す */
export function specPartitionEndOf(
  spec: readonly PartitionDefinition[],
  startMs: bigint,
): bigint | undefined {
  const ingestion = ingestionTimeFieldOf(spec);
  return ingestion === undefined ? undefined : timeWindowEndOf(ingestion.transform, startMs);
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

/** カタログのデータファイルまたはエンジンの確定済みセグメント */
export interface PartitionFile {
  readonly relativePath: string;
  readonly partitionStartMs?: number;
  /** エンジンではパスとは別に spec ID も取得できる */
  readonly partitionSpecId?: number;
}

/** 複合キーの各値が書き込み時の transform に対応し、取り込み開始が記録と一致するかを調べる */
function matchesComponent(
  field: PartitionDefinition,
  component: PartitionComponent | undefined,
  startMs: number,
): boolean {
  if (component === undefined) {
    return false;
  }
  if (field.column === undefined) {
    return isTimeTransformName(field.transform) && component.partitionStartMs === BigInt(startMs);
  }
  // void は入力が NULL でも必ず void のパーティションに入る。
  if (field.transform === "void") {
    return component.partitionVoid === true;
  }
  // 列由来の時刻は配置にだけ使う。取り込みの開始時刻とは比較しない。
  if (isTimeTransformName(field.transform)) {
    return (
      component.partitionNull === true ||
      (component.partitionStartMs !== undefined &&
        timeWindowEndOf(field.transform, component.partitionStartMs) !== undefined)
    );
  }
  if (field.transform === "identity") {
    return (
      component.partitionNull === true ||
      component.partitionIdentity !== undefined ||
      component.partitionStringIdentity !== undefined
    );
  }
  const count = bucketCountOf(field.transform);
  return (
    count !== undefined &&
    (component.partitionNull === true ||
      (component.partitionBucket !== undefined && component.partitionBucket < count))
  );
}

/**
 * データファイルから、取り込みウィンドウを求める
 *
 * パスから spec ID を復元し、書き込み時の spec の取り込み単位で終了時刻を決める。
 * 記録とパスが食い違う場合は削除しない。記録がない場合は単一の時間キーだけを使える。
 */
export function partitionWindowOf(
  file: PartitionFile,
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
  table?: string,
): PartitionWindow | undefined {
  // 解析できないパスと、接頭辞を省略した spec 0 を区別する。
  const partition = parseSealedSegmentPath(file.relativePath);
  if (partition === undefined || (table !== undefined && partition.table !== table)) {
    return;
  }
  const specId = partition.specId ?? 0;
  if (file.partitionSpecId !== undefined && file.partitionSpecId !== specId) {
    return;
  }
  const spec = specOf(specId);
  const { components } = partition;
  if (spec === undefined || spec.length !== (components?.length ?? 1)) {
    return;
  }
  const recorded = file.partitionStartMs;
  if (recorded !== undefined && !Number.isSafeInteger(recorded)) {
    return;
  }
  let startMs = partition.partitionStartMs;
  if (components !== undefined) {
    if (
      recorded === undefined ||
      !spec.every((field, index) => matchesComponent(field, components[index], recorded))
    ) {
      return;
    }
    startMs = BigInt(recorded);
  } else if (startMs === undefined || (recorded !== undefined && startMs !== BigInt(recorded))) {
    return;
  }
  const endMs = specPartitionEndOf(spec, startMs);
  return endMs === undefined ? undefined : { specId, startMs, endMs };
}

/** 取り込みウィンドウの終了時刻が判定の上限以下なら期限切れとする */
export function isWindowExpired(
  window: PartitionWindow | undefined,
  cutoff: bigint | undefined,
): boolean {
  return window !== undefined && cutoff !== undefined && window.endMs <= cutoff;
}

/** カタログのデータファイルが属する取り込みウィンドウの終了時刻を返す */
export function partitionEndOf(
  file: PartitionFile,
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
  table?: string,
): bigint | undefined {
  return partitionWindowOf(file, specOf, table)?.endMs;
}

/** 取り込みウィンドウの終了時刻が判定の上限以下なら期限切れとする。上限がないときは対象外にする */
export function isTimeExpired(
  file: PartitionFile,
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
  cutoff: bigint | undefined,
  table?: string,
  windowOf: PartitionWindowResolver = partitionWindowOf,
): boolean {
  return isWindowExpired(windowOf(file, specOf, table), cutoff);
}

/** ファイルと spec の履歴から取り込みウィンドウを求める関数 */
export type PartitionWindowResolver = (
  file: PartitionFile,
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
  table?: string,
) => PartitionWindow | undefined;

/** 容量の削除の候補にする時間ウィンドウの識別情報 */
interface CapacityWindowIdentity {
  /** ウィンドウが属するテーブル */
  readonly table: string;
  /** パーティションが使う partition spec の ID */
  readonly specId: number;
  /** 時間 transform のウィンドウの開始時刻 */
  readonly startMs: bigint;
  /** 時間 transform のウィンドウの終了時刻 */
  readonly endMs: bigint;
}

/** 容量による削除の候補にする、1 つの時間ウィンドウ */
export interface CapacityWindow<File> extends CapacityWindowIdentity {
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
  left: CapacityWindowIdentity,
  right: CapacityWindowIdentity,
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
interface CapacityWindowGroup<File> extends CapacityWindowIdentity {
  readonly files: File[];
}

/** 容量の候補にデータファイルを 1 件加える。対象外のファイルは加えない */
function addCapacityWindowFile<File extends PartitionFile>(
  groups: Map<string, CapacityWindowGroup<File>>,
  table: string,
  file: File,
  specOf: (table: string, specId: number) => readonly PartitionDefinition[] | undefined,
  logicalWallMs: bigint,
  excludedPaths: ReadonlySet<string>,
  windowOf: PartitionWindowResolver,
): void {
  // 時間による期限切れで落とすファイルは、容量の候補にしない
  if (excludedPaths.has(file.relativePath)) {
    return;
  }
  const window = windowOf(file, (specId) => specOf(table, specId), table);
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
 * 複合 spec では同じ取り込みウィンドウに属するパーティションをまとめて落とす。
 * 現在と未来のウィンドウは書き込み先や読み取りの対象になり得るため残す。
 * 取り込みウィンドウのない spec と、開始時刻を復元できないファイルも対象外にする。
 *
 * 呼び出し側は、時間による期限切れで既に落とすファイルを `excludedPaths` に渡す。
 * 1 回の保守で落とすウィンドウを 1 つに絞ることで、削除するファイルと書き換えるメタデータの
 * 量を抑える。上限に達するまで複数回の保守が必要になることがある。
 */
export function oldestCapacityWindowOf<File extends PartitionFile>(
  tables: readonly { readonly table: string; readonly files: readonly File[] }[],
  specOf: (table: string, specId: number) => readonly PartitionDefinition[] | undefined,
  logicalWallMs: bigint,
  excludedPaths: ReadonlySet<string>,
  windowOf: PartitionWindowResolver = partitionWindowOf,
): CapacityWindow<File> | undefined {
  const groups = new Map<string, CapacityWindowGroup<File>>();
  for (const { table, files } of tables) {
    for (const file of files) {
      addCapacityWindowFile(groups, table, file, specOf, logicalWallMs, excludedPaths, windowOf);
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

/** 容量で落としたウィンドウを判定する集合または対応表 */
export type RetiredCapacityWindowLookup =
  | ReadonlySet<string>
  | ReadonlyMap<string, RetiredCapacityWindow>;

/**
 * 容量で落としたウィンドウを、完了済みのものと、時計が戻って再び追記できるものに分ける
 *
 * 起動済みのワーカーに別のタブが合流する場合、起動時刻ではなく経過時間を加えた時計で
 * 判定する。同じワーカーの時計は戻らないため、未確定のセグメントに必要な記録は残る。
 */
export function partitionRetiredCapacityWindows(
  windows: readonly RetiredCapacityWindow[],
  histories: ReadonlyMap<string, PartitionHistory>,
  clock: MaintenanceClock,
): { readonly completed: RetiredCapacityWindow[]; readonly reopened: Set<string> } {
  const now = BigInt(clock.wallMs) + BigInt(clock.elapsedMs);
  const completed: RetiredCapacityWindow[] = [];
  const reopened = new Set<string>();
  for (const window of windows) {
    const spec = histories.get(window.table)?.specs[window.specId];
    const end = spec === undefined ? undefined : specPartitionEndOf(spec, BigInt(window.startMs));
    // 記録を残せば新しい行を消し、解除すれば古い行を再公開するおそれがある。
    if (end === undefined) {
      throw new PartitionSpecMismatchError(window.table);
    }
    if (end <= now) {
      completed.push(window);
    } else {
      reopened.add(capacityWindowKeyOf(window));
    }
  }
  return { completed, reopened };
}

/** 容量で落としたウィンドウに属するエンジンのセグメントかを返す */
export function isRetiredCapacitySegment(
  segment: SegmentInfo,
  retiredCapacityWindows: RetiredCapacityWindowLookup,
): boolean {
  if (!isTimePartitionSegment(segment)) {
    return false;
  }
  return retiredCapacityWindows.has(
    capacityWindowKeyOf({
      table: segment.table,
      specId: segment.partitionSpecId,
      startMs: segment.partitionStartMs,
    }),
  );
}

/** 通常の保守と再起動時の復旧で、確定済みの一覧から外すセグメントを選ぶ */
export function expiredSegmentPathsOf(
  segments: readonly SegmentInfo[],
  histories: ReadonlyMap<string, PartitionHistory | undefined>,
  deadlines: ReadonlyMap<string, bigint>,
  capacityWindows: RetiredCapacityWindowLookup,
  windowOf: PartitionWindowResolver = partitionWindowOf,
): Set<string> {
  const paths = new Set<string>();
  for (const segment of segments) {
    const deadline = isTimePartitionSegment(segment) ? deadlines.get(segment.table) : undefined;
    const retired = capacityWindows.size > 0 && isRetiredCapacitySegment(segment, capacityWindows);
    if (deadline !== undefined || retired) {
      // 公開済みのファイルと同じ規則で、書き込み時の spec とパスの各フィールドを照合する。
      const window = windowOf(
        {
          relativePath: segment.path,
          partitionSpecId: segment.partitionSpecId,
          partitionStartMs: segment.partitionStartMs,
        },
        (specId) => histories.get(segment.table)?.specs[specId],
        segment.table,
      );
      // 対象のパスを確定できないまま容量削除の記録だけを解除すると、次の commit で
      // 古い行を再公開しかねない。削除待ちへの登録と記録の解除をどちらも中止する。
      if (retired && window === undefined) {
        throw new PartitionSpecMismatchError(segment.table);
      }
      if (retired || isWindowExpired(window, deadline)) {
        paths.add(segment.path);
      }
    }
  }
  return paths;
}

/**
 * 未公開のセグメントとして扱うかを返す
 *
 * カタログのどの版も参照せず、容量で落としたウィンドウと削除待ちのファイルに含まれず、
 * 現在の版のファイルと範囲が重ならないセグメントだけを対象にする。
 */
export function isUnpublishedSegment(
  segment: SegmentInfo,
  options: {
    readonly tables: ReadonlySet<string>;
    readonly retainedPaths: ReadonlySet<string>;
    readonly supersededPaths: ReadonlySet<string>;
    readonly retiredCapacityWindows: RetiredCapacityWindowLookup;
    readonly retiredFiles: ReadonlySet<string>;
    readonly currentSegments?: readonly SegmentInfo[];
  },
): boolean {
  return (
    options.tables.has(segment.table) &&
    !options.retainedPaths.has(segment.path) &&
    !options.supersededPaths.has(segment.path) &&
    !isRetiredCapacitySegment(segment, options.retiredCapacityWindows) &&
    !options.retiredFiles.has(segment.path) &&
    !(options.currentSegments ?? []).some((current) => rangesOverlap(current, segment))
  );
}

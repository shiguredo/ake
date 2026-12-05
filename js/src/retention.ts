// 高レベルと低レベルで共通のリテンション設定を検証する。

import { validateName } from "./schema.ts";

/** パーティション幅の既定値。単位はミリ秒 */
export const DEFAULT_PARTITION_MS = 3_600_000;

/** ストアを起動する時点で指定する保持期間 */
export interface RetentionOptions {
  /** テーブルごとの指定がない場合の保持期間。単位はミリ秒 */
  readonly maxAgeMs?: number;
  /** テーブル名ごとの保持期間。単位はミリ秒。既定の保持期間がある場合はその値以下 */
  readonly tableMaxAgeMs?: Readonly<Record<string, number>>;
}

/** 保持期間を検証し、指定順序に依存しない設定を返す */
export function normalizeRetention(
  retention: RetentionOptions | false | undefined,
  partitionMs: number,
): RetentionOptions | undefined {
  if (!Number.isSafeInteger(partitionMs) || partitionMs <= 0) {
    throw new RangeError(
      `invalid partitionMs: expected a positive safe integer, actual=${partitionMs}`,
    );
  }
  if (retention === undefined || retention === false) {
    return;
  }
  if (retention === null || typeof retention !== "object" || Array.isArray(retention)) {
    throw new TypeError("invalid retention: expected an object with maxAgeMs or tableMaxAgeMs");
  }
  for (const key of Object.keys(retention)) {
    if (key !== "maxAgeMs" && key !== "tableMaxAgeMs") {
      throw new TypeError(`unknown retention option: name=${key}`);
    }
  }
  function validateAge(age: number, location: string): void {
    if (!Number.isSafeInteger(age) || age < partitionMs) {
      throw new RangeError(
        `invalid ${location}: expected a safe integer of at least ${partitionMs}, actual=${age}`,
      );
    }
  }
  const { maxAgeMs, tableMaxAgeMs } = retention;
  if (maxAgeMs !== undefined) {
    validateAge(maxAgeMs, "retention maxAgeMs");
  }
  if (
    tableMaxAgeMs !== undefined &&
    (tableMaxAgeMs === null || typeof tableMaxAgeMs !== "object" || Array.isArray(tableMaxAgeMs))
  ) {
    throw new TypeError("invalid tableMaxAgeMs: expected a record of table names and ages");
  }
  const entries = Object.entries(tableMaxAgeMs ?? {});
  for (const [name, age] of entries) {
    validateName("table", name);
    validateAge(age, `table retention maxAgeMs for ${name}`);
    if (maxAgeMs !== undefined && age > maxAgeMs) {
      throw new RangeError(
        `invalid table retention maxAgeMs: table=${name}, expected at most ${maxAgeMs}, actual=${age}`,
      );
    }
  }
  if (entries.length === 0) {
    return maxAgeMs === undefined ? undefined : { maxAgeMs };
  }
  const tables = Object.fromEntries(entries.toSorted(([left], [right]) => (left < right ? -1 : 1)));
  return maxAgeMs === undefined ? { tableMaxAgeMs: tables } : { maxAgeMs, tableMaxAgeMs: tables };
}

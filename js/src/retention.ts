// 高レベルと低レベルで共通のリテンション設定を検証する。

import { validateName } from "./schema.ts";

/** 保持期間として正しい、正の安全な整数かどうかを確かめる */
function validateAge(age: number, location: string): void {
  if (!Number.isSafeInteger(age) || age < 1) {
    throw new RangeError(`invalid ${location}: expected a positive safe integer, actual=${age}`);
  }
}

/** ストアを起動する時点で指定する保持期間 */
export interface RetentionOptions {
  /** テーブルごとの指定がない場合に、パーティションの終了時刻からデータを残す期間 (ミリ秒) */
  readonly maxAgeMs?: number;
  /** テーブル名ごとの保持期間 (ミリ秒)。`maxAgeMs` を指定した場合はその値以下 */
  readonly tableMaxAgeMs?: Readonly<Record<string, number>>;
}

/**
 * 保持期間を検証し、指定順序に依存しない設定を返す
 *
 * ここでは値の範囲と、テーブルごとの値がストア全体の値以下であることだけを検証する。
 * 保持期間がテーブルの時間 transform のウィンドウの幅以上であることは、テーブルの時間単位が
 * 分かるテーブルの登録と復旧のときに検証する。ストア全体の設定だけでは、時間の単位を
 * 決められないためである。低レベルの `Store` は、リテンションを渡してエンジンを起動する
 * ときにエンジンが検証する。高レベルの Iceberg のストアは、エンジンのリテンションを無効に
 * して起動するため、`openTable()`、`openJsonTable()`、`alterPartition()` の登録前と変更前に
 * 自分で検証する。
 */
export function normalizeRetention(
  retention: RetentionOptions | false | undefined,
): RetentionOptions | undefined {
  if (retention === undefined || retention === false) {
    return;
  }
  if (retention === null || typeof retention !== "object" || Array.isArray(retention)) {
    throw new TypeError("invalid retention: expected an object with maxAgeMs or tableMaxAgeMs");
  }
  for (const key of Object.keys(retention)) {
    if (key !== "maxAgeMs" && key !== "tableMaxAgeMs") {
      throw new TypeError(`unknown option: retention.${key}`);
    }
  }
  const { maxAgeMs, tableMaxAgeMs } = retention;
  if (maxAgeMs !== undefined) {
    validateAge(maxAgeMs, "retention.maxAgeMs");
  }
  if (
    tableMaxAgeMs !== undefined &&
    (tableMaxAgeMs === null || typeof tableMaxAgeMs !== "object" || Array.isArray(tableMaxAgeMs))
  ) {
    throw new TypeError(
      "invalid retention.tableMaxAgeMs: expected a record of table names and ages",
    );
  }
  const entries = Object.entries(tableMaxAgeMs ?? {});
  for (const [name, age] of entries) {
    validateName("table", name);
    const location = `retention.tableMaxAgeMs.${name}`;
    validateAge(age, location);
    if (maxAgeMs !== undefined && age > maxAgeMs) {
      throw new RangeError(
        `invalid ${location}: expected at most retention.maxAgeMs (${maxAgeMs}), actual=${age}`,
      );
    }
  }
  if (entries.length === 0) {
    return maxAgeMs === undefined ? undefined : { maxAgeMs };
  }
  const tables = Object.fromEntries(entries.toSorted(([left], [right]) => (left < right ? -1 : 1)));
  return maxAgeMs === undefined ? { tableMaxAgeMs: tables } : { maxAgeMs, tableMaxAgeMs: tables };
}

// 容量で落とす最も古い時間ウィンドウの選択を、任意のファイル集合で確かめる。
//
// 候補の順序、テーブルとウィンドウのグループ化、時間で落とすファイルの除外、
// 現在と未来のウィンドウを残すことを検証する。

import { fc, test } from "@fast-check/vitest";
import { assert } from "vite-plus/test";

import { oldestCapacityWindowOf } from "../src/iceberg/retention.ts";

const HOUR_MS = 3_600_000;
const HOUR_SPEC = [{ transform: "hour" } as const];

const entryArbitrary = fc.record({
  table: fc.constantFrom("a", "b"),
  start: fc.integer({ min: 0, max: 5 }),
  excluded: fc.boolean(),
});

test.prop([fc.array(entryArbitrary, { maxLength: 12 }), fc.integer({ min: 0, max: 7 * HOUR_MS })])(
  "容量で落とす最も古い完了済みの時間ウィンドウを選ぶ",
  (entries, logicalWallMs) => {
    const filesOf = new Map<string, { relativePath: string; partitionStartMs: number }[]>();
    const pathsByKey = new Map<string, string[]>();
    const excludedPaths = new Set<string>();
    for (const [index, entry] of entries.entries()) {
      const path = `tables/${entry.table}/p/${entry.start * HOUR_MS}/${String(index).padStart(6, "0")}.parquet`;
      const file = { relativePath: path, partitionStartMs: entry.start * HOUR_MS };
      const files = filesOf.get(entry.table) ?? [];
      files.push(file);
      filesOf.set(entry.table, files);
      const key = `${entry.table}\u0000${entry.start}`;
      const paths = pathsByKey.get(key) ?? [];
      paths.push(path);
      pathsByKey.set(key, paths);
      if (entry.excluded) {
        excludedPaths.add(path);
      }
    }
    // 期待するウィンドウを独立に求める。終了時刻、テーブル名、spec ID、開始時刻の順で選ぶ
    let expected: { table: string; start: number } | undefined;
    for (const entry of entries) {
      if (!entry.excluded) {
        const endMs = (entry.start + 1) * HOUR_MS;
        if (
          endMs <= logicalWallMs &&
          (expected === undefined ||
            entry.start < expected.start ||
            (entry.start === expected.start && entry.table < expected.table))
        ) {
          expected = { table: entry.table, start: entry.start };
        }
      }
    }
    const tables = [...filesOf].map(([table, files]) => ({ table, files }));
    const result = oldestCapacityWindowOf(
      tables,
      () => HOUR_SPEC,
      BigInt(logicalWallMs),
      excludedPaths,
    );
    if (expected === undefined) {
      assert.isUndefined(result);
      return;
    }
    assert.isDefined(result);
    assert.equal(result.table, expected.table);
    assert.equal(result.specId, 0);
    assert.equal(result.startMs, BigInt(expected.start * HOUR_MS));
    assert.equal(result.endMs, BigInt((expected.start + 1) * HOUR_MS));
    const expectedPaths = new Set(pathsByKey.get(`${expected.table}\u0000${expected.start}`));
    for (const path of excludedPaths) {
      expectedPaths.delete(path);
    }
    assert.deepEqual(
      result.files.map((file) => file.relativePath).toSorted(),
      [...expectedPaths].toSorted(),
    );
    assert.isTrue(result.files.every((file) => !excludedPaths.has(file.relativePath)));
    assert.isTrue(result.endMs <= BigInt(logicalWallMs));
  },
);

// 書き込み時の spec による保持期間の判定と、容量で落とす時間ウィンドウの選択を確かめる。

import { fc, test } from "@fast-check/vitest";
import { assert } from "vite-plus/test";

import { RetentionShorterThanPartitionUnitError } from "../src/iceberg/errors.ts";
import {
  ensureRetentionCovers,
  isTimeExpired,
  oldestCapacityWindowOf,
  partitionEndOf,
} from "../src/iceberg/retention.ts";
import type { PartitionDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const HOUR_SPEC = [{ transform: "hour" } as const];

// 公開 API ではまだ指定できない列由来の時間 transform も、内部の spec として生成する。
// 取り込み用の個数と単位をシャッフル前に確定し、判定の期待値をフィールド順に依存させない。
const timeTransform = fc.constantFrom<"hour" | "day" | "month">("hour", "day", "month");
const specArbitrary = fc
  .record({
    ingestion: fc.array(timeTransform, { maxLength: 2 }),
    columns: fc.array(timeTransform, { maxLength: 2 }),
    region: fc.boolean(),
  })
  .chain(({ ingestion, columns, region }) => {
    const fields: PartitionDefinition[] = [
      ...ingestion.map((transform) => ({ transform })),
      ...columns.map((transform, index) => ({ column: `event_at_${index}`, transform })),
    ];
    if (region || fields.length === 0) {
      fields.push({ column: "region", transform: "identity" });
    }
    return fc.shuffledSubarray(fields, { minLength: fields.length }).map((spec) => ({
      spec,
      ingestion,
    }));
  });

// 翌月の算出は実装に頼らず、平年・うるう年の 2 月と、30 日・31 日の月を使う。
const monthArbitrary = fc.constantFrom(
  { startMs: Date.UTC(2023, 1, 1), days: 28 },
  { startMs: Date.UTC(2024, 1, 1), days: 29 },
  { startMs: Date.UTC(2024, 3, 1), days: 30 },
  { startMs: Date.UTC(2024, 11, 1), days: 31 },
);

/** 下限ちょうどは受け入れ、下限のある spec では 1 ミリ秒短い設定を拒否する */
function checkMinimumAge(specs: readonly (readonly PartitionDefinition[])[], minimumMs: number) {
  ensureRetentionCovers("a", specs, Math.max(1, minimumMs));
  if (minimumMs > 0) {
    assert.throws(() => {
      ensureRetentionCovers("a", specs, minimumMs - 1);
    }, RetentionShorterThanPartitionUnitError);
  }
}

test.prop([fc.array(specArbitrary, { minLength: 2, maxLength: 5 }), monthArbitrary])(
  "書き込み時の spec に取り込み用の時間変換が 1 つだけある場合に限り、保持と削除の単位にする",
  (history, month) => {
    const specs = history.map(({ spec }) => spec);
    const lookup = (id: number) => specs[id];
    const minimum = { hour: HOUR_MS, day: DAY_MS, month: 28 * DAY_MS };
    const width = { ...minimum, month: month.days * DAY_MS };
    let historyMinimumMs = 0;
    // 履歴の長さに応じて、接頭辞のない spec 0 と v1_ 以降の spec ID を試す。
    for (const [specId, { spec, ingestion }] of history.entries()) {
      const unit = ingestion.length === 1 ? ingestion[0] : undefined;
      const minimumMs = unit === undefined ? 0 : minimum[unit];
      checkMinimumAge([spec], minimumMs);
      historyMinimumMs = Math.max(historyMinimumMs, minimumMs);

      // 発生時刻と取り込み時刻を別の月初にし、どの単位でも両方が正しい境界になるようにする。
      // 取り込み用がない場合でも、発生時刻を記録したファイルを削除してはならない。
      const eventMs = Date.UTC(2020, 0, 1);
      const startMs = ingestion.length === 0 ? eventMs : month.startMs;
      const prefix = specId === 0 ? "" : `v${specId}_`;
      const key = spec
        .map((field) => {
          if (field.transform === "identity") {
            return "s_QQ";
          }
          const time = field.column === undefined ? startMs : eventMs;
          return spec.length === 1 ? String(time) : `t${time}`;
        })
        .join(".");
      const file = {
        relativePath: `tables/a/p/${prefix}${key}/000000.parquet`,
        partitionStartMs: startMs,
      };
      // 候補を作らない場合も、パスの構文エラーで試験が通っていないことを確認する。
      assert.isDefined(parseSealedSegmentPath(file.relativePath));
      const endMs = unit === undefined ? undefined : BigInt(startMs + width[unit]);
      const deadline = endMs ?? BigInt(startMs + 31 * DAY_MS);
      assert.equal(partitionEndOf(file, lookup), endMs);
      assert.isFalse(isTimeExpired(file, lookup, deadline - 1n));
      assert.equal(isTimeExpired(file, lookup, deadline), endMs !== undefined);
      const oldest = oldestCapacityWindowOf(
        [{ table: "a", files: [file] }],
        (_table, id) => lookup(id),
        deadline,
        new Set(),
      );
      assert.deepEqual(
        oldest,
        endMs === undefined
          ? undefined
          : { table: "a", specId, startMs: BigInt(startMs), endMs, files: [file] },
      );
      // 発生日だけに記録が一致し、取り込み日の記録と食い違う場合は、どちらの候補にもしない。
      if (
        unit !== undefined &&
        spec.some(
          (field) =>
            field.column !== undefined &&
            (field.transform === "hour" ||
              field.transform === "day" ||
              field.transform === "month"),
        )
      ) {
        const mismatched = { ...file, partitionStartMs: eventMs };
        assert.isDefined(parseSealedSegmentPath(mismatched.relativePath));
        assert.isUndefined(partitionEndOf(mismatched, lookup));
        assert.isFalse(isTimeExpired(mismatched, lookup, deadline));
        assert.isUndefined(
          oldestCapacityWindowOf(
            [{ table: "a", files: [mismatched] }],
            (_table, id) => lookup(id),
            deadline,
            new Set(),
          ),
        );
      }
    }
    // 保持期間の下限だけは、最新の spec に限らず履歴全体を満たす必要がある。
    checkMinimumAge(specs, historyMinimumMs);
  },
);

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

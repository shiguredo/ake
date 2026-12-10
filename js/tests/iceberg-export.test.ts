// セグメントの OPFS 上のパスを組み立てる規則を確かめる単体テスト。
//
// パスの規則は Rust の src/partition_path.rs と二重に管理している。Rust 側の単体テスト
// (segment_path_round_trip) と同じ文字列を固定し、Iceberg のカタログに書くパスと、
// エンジンが実際に書くファイルのパスが一致することを保つ。両者の一致は、E2E で
// DuckDB がカタログのパスのファイルを読めることでも確かめている。

import { assert, test } from "vite-plus/test";

import { allocateRowIds, dataFileStateOf, segmentRelativePathOf } from "../src/iceberg/export.ts";
import type { SegmentInfo } from "../src/store.ts";

/** テストで使うセグメントを作る。連番以外は同じ値にする */
function segmentInfo(sequence: bigint, lastSequence: bigint): SegmentInfo {
  return {
    id: `events/${sequence}-${lastSequence}`,
    table: "events",
    partitionMs: 3_600_000,
    partitionStartMs: 0,
    sequence,
    lastSequence,
    bytes: 1024n,
    rows: 1n,
  };
}

test("1 つのセグメントのパスは、連番を 6 桁で埋めたファイル名になる", () => {
  assert.equal(
    segmentRelativePathOf(segmentInfo(3n, 3n)),
    "tables/events/partition_ms=3600000/partition_start_ms=0/000003.parquet",
  );
});

test("まとめたセグメントのパスは、連番の範囲をファイル名に持つ", () => {
  assert.equal(
    segmentRelativePathOf(segmentInfo(0n, 2n)),
    "tables/events/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet",
  );
});

test("6 桁を超える連番は、桁を増やしてそのまま書く", () => {
  assert.equal(
    segmentRelativePathOf(segmentInfo(1_234_567n, 1_234_567n)),
    "tables/events/partition_ms=3600000/partition_start_ms=0/1234567.parquet",
  );
});

test("前のスナップショットにないファイルは、このスナップショットで追加されたものになる", () => {
  const state = dataFileStateOf(undefined, "tables/events/x.parquet", 5, 99);
  assert.deepEqual(state, { status: "added", addedSnapshotId: 99, dataSequenceNumber: 5 });
});

test("前のスナップショットにあるファイルは、追加時の情報を引き継ぐ", () => {
  const previous = new Map([
    ["tables/events/x.parquet", { addedSnapshotId: 7, dataSequenceNumber: 2 }],
  ]);
  const state = dataFileStateOf(previous, "tables/events/x.parquet", 5, 99);
  assert.deepEqual(state, {
    status: "existing",
    addedSnapshotId: 7,
    dataSequenceNumber: 2,
  });
});

test("追加されたファイルには、next-row-id から続く範囲を割り当てる", () => {
  const allocation = allocateRowIds(
    [
      { status: "added", recordCount: 2n },
      { status: "added", recordCount: 3n },
    ],
    10n,
  );
  assert.deepEqual(allocation.firstRowIds, [10n, 12n]);
  assert.equal(allocation.firstRowId, 10n);
  assert.equal(allocation.addedRows, 5n);
  assert.equal(allocation.nextRowId, 15n);
});

test("以前からあるファイルは割り当て済みの row ID を使い、ない場合だけ後ろに割り当てる", () => {
  const allocation = allocateRowIds(
    [
      { status: "existing", recordCount: 2n, firstRowId: 3n },
      { status: "added", recordCount: 1n },
      { status: "existing", recordCount: 4n },
    ],
    10n,
  );
  assert.deepEqual(allocation.firstRowIds, [3n, 10n, 11n]);
  assert.equal(allocation.addedRows, 5n);
  assert.equal(allocation.nextRowId, 15n);
});

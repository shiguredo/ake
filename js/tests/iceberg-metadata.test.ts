// Iceberg の metadata.json の組み立てと、スナップショット履歴の切り詰めを確かめる単体テスト。
//
// 履歴の切り詰めは、保持するスナップショット数の上限を守るために必要である。以前は
// 保持しているすべての metadata から履歴を集めていたため、同じ snapshot-id が版ごとに
// 複製され、件数が指数的に増えていた。ここでは、その再発を防ぐ性質を固定する。

import { assert, test } from "vite-plus/test";

import {
  UnsupportedIcebergFormatError,
  assertIcebergFormatVersion,
  buildTableMetadata,
  trimSnapshotHistory,
} from "../src/iceberg/metadata.ts";
import type {
  MetadataLogEntry,
  SnapshotHistoryEntry,
  TableMetadataInput,
} from "../src/iceberg/metadata.ts";

/** 履歴 1 件分を作る */
function snapshotEntry(snapshotId: number): SnapshotHistoryEntry {
  return {
    snapshotId,
    sequenceNumber: snapshotId,
    timestampMs: 1_700_000_000_000 + snapshotId,
    manifestListPath: `opfs://ake/tables/events/metadata/snap-${snapshotId}.avro`,
    firstRowId: snapshotId * 10,
    addedRows: 1,
    summary: { operation: "append" },
  };
}

/** テストで使う、最小限の metadata.json の入力を作る */
function metadataInput(history: readonly SnapshotHistoryEntry[]): TableMetadataInput {
  const metadataLog: MetadataLogEntry[] = [
    {
      timestampMs: 1_700_000_000_000,
      metadataPath: "opfs://ake/tables/events/metadata/v1.metadata.json",
    },
  ];
  return {
    tableUuid: "00000000-0000-4000-8000-000000000000",
    location: "opfs://ake/tables/events",
    schema: {
      type: "struct",
      "schema-id": 0,
      fields: [{ id: 1, name: "id", required: true, type: "long" }],
    },
    nameMapping: "[]",
    snapshotId: 99,
    sequenceNumber: 99,
    timestampMs: 1_700_000_000_099,
    manifestListPath: "opfs://ake/tables/events/metadata/snap-99.avro",
    files: [],
    rowCount: 0n,
    firstRowId: 5n,
    addedRows: 2n,
    nextRowId: 7n,
    operation: "append",
    addedFileCount: 0,
    addedRowCount: 0n,
    addedFileSize: 0n,
    partitionField: { sourceId: 1, fieldId: 1000, name: "_ake_partition_start_ms" },
    history,
    metadataLog,
  };
}

/** 値がオブジェクトかどうかを判定する */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** スナップショットの summary を、文字列の対応表として取り出す */
function summaryOf(snapshot: Record<string, unknown>): Record<string, string> {
  const { summary } = snapshot;
  if (!isRecord(summary)) {
    assert.fail("summary is not an object");
  }
  const result: Record<string, string> = {};
  for (const [key, value] of Object.entries(summary)) {
    if (typeof value === "string") {
      result[key] = value;
    }
  }
  return result;
}

/** snapshots の配列から、指定した位置のスナップショットを取り出す */
function snapshotAt(value: unknown, index: number): Record<string, unknown> {
  if (!Array.isArray(value)) {
    assert.fail("snapshots is not an array");
  }
  const snapshot: unknown = value.at(index);
  if (!isRecord(snapshot)) {
    assert.fail(`snapshot is not an object: index=${index}`);
  }
  return snapshot;
}

/**
 * metadata.json の配列から、各要素の snapshot-id の並びを取り出す
 *
 * `snapshots` と `snapshot-log` は、どちらも snapshot-id を持つオブジェクトの配列である。
 */
function snapshotIdsOf(metadata: Record<string, unknown>, key: "snapshots" | "snapshot-log") {
  const value = metadata[key];
  if (!Array.isArray(value)) {
    throw new TypeError(`metadata.${key} is not an array`);
  }
  return value.map((entry) => (isRecord(entry) ? entry["snapshot-id"] : undefined));
}

test("履歴は重複を除いて古い順のまま残り、末尾から指定した件数だけ切り詰められる", () => {
  // 同じ snapshot-id が複数回現れても、最初に現れたものだけを残す
  assert.deepEqual(
    trimSnapshotHistory([snapshotEntry(1), snapshotEntry(1), snapshotEntry(2)], 10).map(
      (entry) => entry.snapshotId,
    ),
    [1, 2],
  );
  // 末尾の 2 件だけを残す
  assert.deepEqual(
    trimSnapshotHistory(
      [snapshotEntry(1), snapshotEntry(2), snapshotEntry(3), snapshotEntry(4)],
      2,
    ).map((entry) => entry.snapshotId),
    [3, 4],
  );
  // 0 件以下を指定した場合は、履歴を残さない
  assert.deepEqual(trimSnapshotHistory([snapshotEntry(1), snapshotEntry(2)], 0), []);
});

test("metadata.json のスナップショットは、履歴のあとに現在のスナップショットを加えたものになる", () => {
  const history = trimSnapshotHistory(
    [snapshotEntry(1), snapshotEntry(1), snapshotEntry(2), snapshotEntry(3)],
    2,
  );
  const metadata = buildTableMetadata(metadataInput(history));

  // 現在のスナップショットは履歴の最後に 1 件だけ加わる
  assert.deepEqual(snapshotIdsOf(metadata, "snapshots"), [2, 3, 99]);

  // snapshot-log も同じ並びで、数が一致する
  assert.deepEqual(snapshotIdsOf(metadata, "snapshot-log"), [2, 3, 99]);

  // 現在のスナップショットを指す refs と、v3 の format-version を持つ
  assert.equal(metadata["format-version"], 3);
  assert.deepEqual(metadata["refs"], { main: { "snapshot-id": 99, type: "branch" } });

  // v3 の行リネージのフィールドを持つ
  assert.equal(metadata["next-row-id"], 7);
  const current = snapshotAt(metadata["snapshots"], -1);
  assert.equal(current["first-row-id"], 5);
  assert.equal(current["added-rows"], 2);
  // 履歴のスナップショットにも row ID の情報がある
  const oldest = snapshotAt(metadata["snapshots"], 0);
  assert.equal(oldest["first-row-id"], 20);
  assert.equal(oldest["added-rows"], 1);
});

test("metadata.json の format version は 3 だけを受け付ける", () => {
  // v3 はそのまま受け付ける
  assert.doesNotThrow(() => {
    assertIcebergFormatVersion({ "format-version": 3 });
  });
  // v2 以前は、v3 として解釈せずに拒否する
  assert.throws(
    () => {
      assertIcebergFormatVersion({ "format-version": 2 });
    },
    UnsupportedIcebergFormatError,
    "unsupported iceberg format version: expected=3, actual=2",
  );
  assert.throws(() => {
    assertIcebergFormatVersion({});
  }, UnsupportedIcebergFormatError);
});

test("置き換えのスナップショットは、replace と削除した数を持つ", () => {
  const metadata = buildTableMetadata({
    ...metadataInput([]),
    operation: "replace",
    deletedFileCount: 3,
    deletedRowCount: 6n,
    deletedFileSize: 120n,
  });
  const current = snapshotAt(metadata["snapshots"], -1);
  const summary = summaryOf(current);
  assert.equal(summary["operation"], "replace");
  assert.equal(summary["deleted-data-files"], "3");
  assert.equal(summary["deleted-records"], "6");
  assert.equal(summary["removed-files-size"], "120");
});

// Iceberg の削除スナップショット (operation=delete) の組み立てを確かめる単体テスト。
//
// モックを使わず、エンジンに 2 つのパーティションへ書き込ませ、そのセグメントから実際の
// カタログレコードを組み立てる。そのレコードと消すファイルの集合だけを渡して、Iceberg v3 の
// delete スナップショットが組み上がることを固定する。
//
// 根拠: Apache Iceberg Table Spec の "Snapshots" 節、"Manifests" 節、"Manifest Lists" 節。
// delete はデータを論理的に削除した操作であり、DELETED エントリーは削除を記録するだけで
// スキャンの対象にはならない。仕様はバージョン付きだが、将来変更される可能性はある。
//
// manifest と manifest list の Avro の読み戻しは Rust の単体テストで、DuckDB からの
// 読み取りは E2E で確かめる。ここでは、公開するカタログのレコードと metadata.json を固定する。

import { assert, test } from "vite-plus/test";

import { buildDeleteSnapshot, buildHistorySnapshot } from "../src/iceberg/export.ts";
import {
  at,
  buildTwoPartitionRecord,
  currentSnapshotOf,
  currentSummaryOf,
  dataFilesOf,
  errorMessageOf,
  numberOf,
  readMetadata,
  snapshotAt,
  snapshotIdsOf,
} from "./helpers/iceberg_records.ts";

test("Iceberg のメタデータにリモートのストアの場所を書ける", async () => {
  // ローカルのファイルを読んで組み立てても、メタデータと manifest のパスは
  // 指定したリモートのストアの場所の下になる
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/prefix");
  const metadata = readMetadata(record.metadataBytes);
  assert.equal(metadata["location"], "s3://warehouse/prefix/tables/events");
  assert.equal(record.tablePath, "s3://warehouse/prefix/tables/events");
  assert.equal(
    record.metadataPath,
    "s3://warehouse/prefix/tables/events/metadata/v1.metadata.json",
  );
  assert.equal(currentSnapshotOf(metadata)["manifest-list"], record.manifestListPath);
  assert.match(record.manifestListPath, /^s3:\/\/warehouse\/prefix\/tables\/events\/metadata\//u);
  assert.ok(record.manifestBytesByPath !== undefined);
  for (const path of Object.keys(record.manifestBytesByPath)) {
    assert.match(path, /^s3:\/\/warehouse\/prefix\/tables\/events\/metadata\//u);
  }
  for (const file of record.dataFiles) {
    assert.equal(file.path, `s3://warehouse/prefix/${file.relativePath}`);
  }
});

test("安全な整数の範囲を超える row ID を JSON で丸めずに引き継ぐ", async () => {
  // 読み戻しに Number を使うと、この値と次の値を区別できない。
  const startingRowId = 9_007_199_254_740_993n;
  const record = await buildTwoPartitionRecord(startingRowId);
  const first = at(dataFilesOf(record), 0);
  const second = at(dataFilesOf(record), 1);
  const nextRowId = startingRowId + BigInt(first.recordCount) + BigInt(second.recordCount);
  const originalJson = new TextDecoder().decode(record.metadataBytes);
  assert.match(originalJson, new RegExp(`"next-row-id":\\s*${nextRowId}\\b`, "u"));

  const result = await buildDeleteSnapshot(record, new Set([first.relativePath]));
  const updatedJson = new TextDecoder().decode(result.metadataBytes);
  assert.match(updatedJson, new RegExp(`"next-row-id":\\s*${nextRowId}\\b`, "u"));
  // 残るファイルは、元の行 ID をそのまま持つ
  assert.equal(
    at(result.dataFiles, 0).firstRowId,
    (startingRowId + BigInt(first.recordCount)).toString(),
  );
});

test("1 つのパーティションを消すと、残るファイルの来歴と row ID を維持した delete スナップショットになる", async () => {
  const record = await buildTwoPartitionRecord();
  const original = readMetadata(record.metadataBytes);
  const files = dataFilesOf(record);
  const removedFile = at(files, 0);
  const remainingFile = at(files, 1);

  const result = await buildDeleteSnapshot(record, new Set([removedFile.relativePath]));

  // バージョンは記録から 1 進み、テーブルの識別子と置き場所は変わらない
  assert.equal(result.version, record.version + 1);
  assert.equal(result.table, record.table);
  assert.equal(result.tablePath, record.tablePath);

  // 残るファイルだけが、元の row ID、sequence、統計を保ったまま残る
  assert.equal(result.dataFiles.length, 1);
  const live = at(result.dataFiles, 0);
  assert.equal(live.relativePath, remainingFile.relativePath);
  assert.equal(live.firstRowId, remainingFile.firstRowId);
  assert.equal(live.addedSnapshotId, remainingFile.addedSnapshotId);
  assert.equal(live.dataSequenceNumber, remainingFile.dataSequenceNumber);
  assert.equal(live.recordCount, remainingFile.recordCount);
  assert.deepEqual(live.statistics, remainingFile.statistics);

  const metadata = readMetadata(result.metadataBytes);
  // v3 のテーブルとして、uuid、スキーマ、next-row-id を引き継ぐ
  assert.equal(metadata["table-uuid"], original["table-uuid"]);
  assert.equal(metadata["location"], original["location"]);
  assert.equal(metadata["next-row-id"], original["next-row-id"]);
  assert.equal(metadata["current-schema-id"], original["current-schema-id"]);
  assert.deepEqual(metadata["schemas"], original["schemas"]);
  assert.deepEqual(metadata["partition-specs"], original["partition-specs"]);

  // 現在のスナップショットは新しい delete であり、snapshots と snapshot-log に 1 件ずつ入る
  const currentSnapshotId = numberOf(metadata, "current-snapshot-id");
  assert.notEqual(currentSnapshotId, original["current-snapshot-id"]);
  assert.deepEqual(snapshotIdsOf(metadata, "snapshots"), [currentSnapshotId]);
  assert.deepEqual(snapshotIdsOf(metadata, "snapshot-log"), [currentSnapshotId]);

  const summary = currentSummaryOf(metadata);
  assert.equal(summary["operation"], "delete");
  assert.equal(summary["deleted-data-files"], "1");
  assert.equal(summary["deleted-records"], removedFile.recordCount);
  assert.equal(summary["removed-files-size"], removedFile.sizeInBytes);
  // 削除だけであり、追加は 0 である
  assert.equal(summary["added-data-files"], "0");
  assert.equal(summary["added-records"], "0");
  // 残るファイルだけが live として数えられる
  assert.equal(summary["total-data-files"], "1");
  assert.equal(summary["total-records"], remainingFile.recordCount);
});

test("すべてのファイルを消すと、行が 0 の queryable な版になる", async () => {
  const record = await buildTwoPartitionRecord();
  const original = readMetadata(record.metadataBytes);
  const files = dataFilesOf(record);
  assert.equal(files.length, 2, "2 つのファイルを消す");

  const result = await buildDeleteSnapshot(record, new Set(files.map((file) => file.relativePath)));

  // カタログのレコードは、データファイルを参照しない
  assert.equal(result.dataFiles.length, 0);
  assert.equal(result.version, record.version + 1);

  const metadata = readMetadata(result.metadataBytes);
  // テーブルの識別子、スキーマ、next-row-id はそのまま残る
  assert.equal(metadata["table-uuid"], original["table-uuid"]);
  assert.equal(metadata["next-row-id"], original["next-row-id"]);
  assert.deepEqual(metadata["schemas"], original["schemas"]);
  // 行が 0 の版として、現在のスナップショットと refs を持つ
  assert.deepEqual(metadata["refs"], {
    main: { "snapshot-id": numberOf(metadata, "current-snapshot-id"), type: "branch" },
  });

  const summary = currentSummaryOf(metadata);
  assert.equal(summary["operation"], "delete");
  assert.equal(summary["deleted-data-files"], "2");
  assert.equal(summary["added-data-files"], "0");
  assert.equal(summary["added-records"], "0");
  assert.equal(summary["total-data-files"], "0");
  assert.equal(summary["total-records"], "0");
  assert.equal(summary["total-files-size"], "0");

  // 削除したファイルの行数とバイト数の合計を、summary に書く
  const deletedRows = files.reduce((total, file) => total + BigInt(file.recordCount), 0n);
  assert.equal(summary["deleted-records"], deletedRows.toString());
});

test("保持する版の履歴と metadata-log は、カタログの記録から新しい版に書き写される", async () => {
  const record = await buildTwoPartitionRecord();
  const original = readMetadata(record.metadataBytes);
  const previousSnapshotId = numberOf(original, "current-snapshot-id");

  const result = await buildDeleteSnapshot(
    record,
    new Set(dataFilesOf(record).map((file) => file.relativePath)),
    [record],
  );
  const metadata = readMetadata(result.metadataBytes);
  const currentSnapshotId = numberOf(metadata, "current-snapshot-id");

  // 保持した版のスナップショットが、現在のスナップショットの前に残る
  assert.deepEqual(snapshotIdsOf(metadata, "snapshots"), [previousSnapshotId, currentSnapshotId]);
  assert.deepEqual(snapshotIdsOf(metadata, "snapshot-log"), [
    previousSnapshotId,
    currentSnapshotId,
  ]);
  // metadata-log は、保持した版の metadata.json を指す
  assert.deepEqual(metadata["metadata-log"], [
    {
      "timestamp-ms": original["last-updated-ms"],
      "metadata-file": record.metadataPath,
    },
  ]);
  // 履歴のスナップショットも、元の manifest list を指したまま残る
  assert.equal(snapshotAt(metadata, 0)["manifest-list"], record.manifestListPath);
});

test("過去版だけを失効させても、現行版のファイルと 64 bit の行 ID を変えない", async () => {
  const startingRowId = 9_007_199_254_740_993n;
  const record = await buildTwoPartitionRecord(startingRowId);
  const first = at(dataFilesOf(record), 0);
  // 古いデータを現行版からだけ除いた、以前のリテンション処理の結果を作る。
  const deleted = await buildDeleteSnapshot(record, new Set([first.relativePath]), [record]);
  const updated = await buildHistorySnapshot(deleted, [deleted]);
  const previous = readMetadata(deleted.metadataBytes);
  const metadata = readMetadata(updated.metadataBytes);
  const ids = [
    numberOf(previous, "current-snapshot-id"),
    numberOf(metadata, "current-snapshot-id"),
  ];
  assert.equal(updated.version, deleted.version + 1);
  assert.deepEqual(updated.dataFiles, deleted.dataFiles);
  assert.deepEqual(metadata["schemas"], previous["schemas"]);
  assert.equal(currentSummaryOf(metadata)["operation"], "replace");
  assert.deepEqual(snapshotIdsOf(metadata, "snapshots"), ids);
  assert.deepEqual(snapshotIdsOf(metadata, "snapshot-log"), ids);
  assert.deepEqual(metadata["metadata-log"], [
    { "timestamp-ms": previous["last-updated-ms"], "metadata-file": deleted.metadataPath },
  ]);
  // JSON.parse は安全な整数を超えた値を丸めるため、元の行数から求めた値を文字列で比べる。
  const nextRowId = dataFilesOf(record).reduce(
    (id, file) => id + BigInt(file.recordCount),
    startingRowId,
  );
  const updatedJson = new TextDecoder().decode(updated.metadataBytes);
  assert.match(updatedJson, new RegExp(`"next-row-id":\\s*${nextRowId}\\b`, "u"));
});

test("途中の版が失効したとき、古い版を snapshots に残しても snapshot-log は途切れた後から始める", async () => {
  const first = await buildTwoPartitionRecord();
  const second = await buildHistorySnapshot(first, [first]);
  const third = await buildHistorySnapshot(second, [first, second]);
  const fourth = await buildHistorySnapshot(third, [first, third]);
  const metadata = readMetadata(fourth.metadataBytes);
  const ids = [first, third, fourth].map((record) =>
    numberOf(readMetadata(record.metadataBytes), "current-snapshot-id"),
  );
  assert.deepEqual(snapshotIdsOf(metadata, "snapshots"), ids);
  assert.deepEqual(snapshotIdsOf(metadata, "snapshot-log"), ids.slice(1));
});

test("消すファイルが記録に無い場合は、取り違えを隠さずにエラーにする", async () => {
  const record = await buildTwoPartitionRecord();
  // 現在のレコードが参照していないパスを渡す
  const unknownPath = "tables/events/p/0/000099.parquet";
  const unknownFailure = await buildDeleteSnapshot(record, new Set([unknownPath])).catch(
    (error: unknown) => error,
  );
  assert.match(errorMessageOf(unknownFailure), /must remove files from the current table/u);
  // 消すファイルが無い場合も、空の削除スナップショットは作らない
  const emptyFailure = await buildDeleteSnapshot(record, new Set()).catch(
    (error: unknown) => error,
  );
  assert.match(errorMessageOf(emptyFailure), /must remove files from the current table/u);
});

test("delete の版は、metadata と manifest と manifest list のパスをテーブルの下に作る", async () => {
  const record = await buildTwoPartitionRecord();
  const result = await buildDeleteSnapshot(
    record,
    new Set(dataFilesOf(record).map((file) => file.relativePath)),
  );

  // metadata.json は JSON として読み直せて、v3 の検証も通る
  assert.equal(readMetadata(result.metadataBytes)["format-version"], 3);
  // パスは、返したレコードのバージョンに揃える
  assert.equal(
    result.metadataPath,
    `${record.tablePath}/metadata/v${result.version}.metadata.json`,
  );
  assert.equal(
    result.metadataPath,
    `${record.tablePath}/metadata/v${record.version + 1}.metadata.json`,
  );
  // 現在のスナップショットは、返した manifest list を指す
  assert.equal(
    currentSnapshotOf(readMetadata(result.metadataBytes))["manifest-list"],
    result.manifestListPath,
  );
  assert.equal(currentSummaryOf(readMetadata(result.metadataBytes))["operation"], "delete");
});

test("カタログレコードは、版を指定せずに読むための version-hint を持つ", async () => {
  const record = await buildTwoPartitionRecord();
  // hint は、指す先の metadata と同じテーブルの下にあり、内容は版番号だけである
  assert.equal(record.versionHintPath, `${record.tablePath}/metadata/version-hint.text`);
  assert.equal(record.versionHint, String(record.version));

  // delete スナップショットでも、新しい版を指す hint を引き継ぐ
  const removed = at(dataFilesOf(record), 0);
  const result = await buildDeleteSnapshot(record, new Set([removed.relativePath]));
  assert.equal(result.versionHintPath, `${result.tablePath}/metadata/version-hint.text`);
  assert.equal(result.versionHint, String(result.version));
});

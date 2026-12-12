// ake が書いた Parquet から Iceberg のメタデータを組み立て、IndexedDB に置いた
// メタデータと OPFS の File を DuckDB-Wasm の仮想ファイルシステムへ登録して読む。
//
// Chromium だけでなく、Firefox と WebKit の CI でも実行する。

import assert from "node:assert/strict";

import { test } from "./fixtures.ts";
import type { ScenarioResult } from "./iceberg_main.ts";

/** 値が数値の配列なら、数値だけを取り出す */
function numbersOf(value: unknown): number[] {
  return Array.isArray(value)
    ? value.filter((entry): entry is number => typeof entry === "number")
    : [];
}

/** 値がオブジェクトの配列なら、オブジェクトだけを取り出す */
function recordsOf(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value)
    ? value.filter(
        (entry): entry is Record<string, unknown> =>
          typeof entry === "object" && entry !== null && !Array.isArray(entry),
      )
    : [];
}

/** 値がオブジェクトなら、キーで引ける対応表として扱う */
function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 値が文字列の配列なら、その配列として扱う */
function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every((entry): entry is string => typeof entry === "string");
}

/** シナリオの結果から、指定した名前のものを取り出す */
function scenarioOf(results: readonly ScenarioResult[], name: string): ScenarioResult {
  const result = results.find((candidate) => candidate.name === name);
  if (result === undefined) {
    assert.fail(`シナリオが見つからない: name=${name}`);
  }
  return result;
}

/** シナリオが成功したことを確かめる */
function assertSucceeded(result: ScenarioResult): void {
  assert.equal(
    result.ok,
    true,
    `シナリオが失敗した: name=${result.name}, error=${result.error ?? ""}`,
  );
}

test("Iceberg の仮想 FS 読み取りを一通り検証する", async ({ page, browserName }) => {
  // 性能シナリオは Chromium でだけ実行する。ほかのブラウザは互換性のシナリオだけを実行する
  const includePerformance = browserName === "chromium";

  test.setTimeout(includePerformance ? 240_000 : 300_000);

  page.on("console", (message) => {
    // eslint-disable-next-line no-console
    console.log(`ブラウザ: ${message.text()}`);
  });
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const results = await page.evaluate(
    (include) => window.icebergExperiment.runAll({ includePerformance: include }),
    includePerformance,
  );
  const basic = scenarioOf(results, "basic");
  assertSucceeded(basic);
  assert.equal(basic.details["count"], 3);
  assert.equal(basic.details["total"], 8);
  assert.equal(basic.details["dataFiles"], 1);
  assert.equal(basic.details["metadataMatches"], true);
  assert.equal(basic.details["manifestMatches"], true);

  const versionHint = scenarioOf(results, "version_hint");
  assertSucceeded(versionHint);
  // hint を登録すれば版を指定せずに最新版が読める。commit の後は同じ接続で新しい版が読める
  assert.equal(versionHint.details["firstCount"], 2);
  assert.equal(versionHint.details["secondCount"], 3);
  assert.equal(versionHint.details["firstVersion"], 1);
  assert.equal(versionHint.details["secondVersion"], 2);
  assert.equal(versionHint.details["hint"], "2");
  assert.match(String(versionHint.details["firstHintPath"]), /\/metadata\/version-hint\.text$/u);

  const segments = scenarioOf(results, "multi_segment");
  assertSucceeded(segments);
  assert.equal(segments.details["count"], 6);
  assert.equal(segments.details["ids"], 6);
  assert.equal(segments.details["total"], 28);
  assert.equal(segments.details["dataFiles"], 2);

  const types = scenarioOf(results, "all_types");
  assertSucceeded(types);
  assert.equal(types.details["count"], 2);
  assert.equal(types.details["nonNull"], 1);
  assert.equal(types.details["trueCount"], 1);
  assert.equal(types.details["i32Sum"], "1");
  assert.equal(types.details["i64Sum"], "9007199254740991");
  assert.equal(types.details["f32Sum"], 1);
  assert.equal(types.details["f64Sum"], 6.75);
  assert.equal(types.details["dataBytes"], "5");
  assert.equal(types.details["textLength"], "2");

  const tables = scenarioOf(results, "multi_table");
  assertSucceeded(tables);
  assert.equal(tables.details["eventsCount"], 3);
  assert.equal(tables.details["eventsTotal"], 8);
  assert.equal(tables.details["metricsTotal"], "30");

  const empty = scenarioOf(results, "empty_table");
  assertSucceeded(empty);
  assert.equal(empty.details["count"], 0);
  assert.equal(empty.details["dataFiles"], 0);

  const withoutLease = scenarioOf(results, "compaction_without_lease");
  assertSucceeded(withoutLease);
  assert.equal(withoutLease.details["beforeSegments"], 2);
  assert.equal(withoutLease.details["afterSegments"], 1);
  assert.equal(withoutLease.details["beforeCount"], 6);
  // 一覧を閉じたので、コンパクションが入力ファイルを削除できる
  assert.equal(withoutLease.details["inputsDeleted"], true);
  // リースなしで削除すると、登録済みの File は読めなくなる
  assert.equal(withoutLease.details["v1Invalidated"], true);
  assert.match(String(withoutLease.details["v1Error"]), /NotFoundError|NS_ERROR_FILE_NOT_FOUND/u);
  assert.equal(withoutLease.details["v2Count"], 6);
  assert.equal(withoutLease.details["v2Total"], 28);
  assert.equal(withoutLease.details["v2DataFiles"], 1);

  const withLease = scenarioOf(results, "compaction_with_lease");
  assertSucceeded(withLease);
  // 読み取り中は、コンパクションの入力ファイル削除が待たされる
  assert.equal(withLease.details["inputsSurvivedWhileLeased"], true);
  assert.equal(withLease.details["resolvedWhileLeased"], true);
  // 削除が読み取りのリースを待っている間も、追記とコミットは進む
  assert.equal(withLease.details["commitResolvedWhileLeased"], true);
  assert.equal(withLease.details["inputsDeletedAfterRelease"], true);
  assert.equal(withLease.details["leasedCount"], 6);
  assert.equal(withLease.details["leasedTotal"], 28);
  assert.equal(withLease.details["compactedAfterRelease"], true);
  // コンパクションの出力と、リース中に追加したセグメントが残る
  assert.equal(withLease.details["afterSegments"], 2);
  assert.equal(withLease.details["v2Count"], 7);
  assert.equal(withLease.details["v2Total"], 37.5);
  // IndexedDB には v1 と v2 の両方が残る
  assert.equal(withLease.details["v1InCatalog"], true);
  assert.ok(Number(withLease.details["v1CatalogBytes"]) > 0);
  assert.equal(withLease.details["v2Version"], 2);

  const withoutLeaseHistory = scenarioOf(results, "compaction_without_lease");
  assert.equal(withoutLeaseHistory.details["v1InCatalog"], true);
  assert.equal(withoutLeaseHistory.details["v2Version"], 2);

  const gc = scenarioOf(results, "crash_and_gc");
  assertSucceeded(gc);
  // OPFS には 2 セグメントあり、カタログが公開しているのは 1 つだけである
  assert.equal(gc.details["segmentsBeforeGc"], 2);
  assert.equal(gc.details["catalogDataFiles"], 1);
  assert.equal(gc.details["deletedOrphans"], 1);
  assert.equal(gc.details["segmentsAfterGc"], 1);
  assert.equal(gc.details["count"], 3);
  assert.equal(gc.details["total"], 8);

  const catalogCompaction = scenarioOf(results, "catalog_compaction");
  assertSucceeded(catalogCompaction);
  assert.equal(catalogCompaction.details["beforeSegments"], 3);
  assert.equal(catalogCompaction.details["afterSegments"], 1);
  assert.equal(catalogCompaction.details["compacted"], 1);
  assert.equal(catalogCompaction.details["replaced"], 3);
  // 同じ入力を 2 回書き直さない
  assert.equal(catalogCompaction.details["repeatedCompacted"], 0);
  assert.equal(catalogCompaction.details["repeatedReplaced"], 0);
  // 行リネージ: コンパクションは行を移動するだけで、新しい行 ID を増やさない
  assert.equal(catalogCompaction.details["nextRowId"], 3);
  assert.equal(catalogCompaction.details["firstRowId"], 3);
  assert.equal(catalogCompaction.details["addedRows"], 0);
  // コンパクションは replace として記録する
  assert.equal(catalogCompaction.details["summaryOperation"], "replace");
  assert.equal(catalogCompaction.details["deletedDataFiles"], "3");
  assert.equal(catalogCompaction.details["deletedRecords"], "3");
  assert.equal(catalogCompaction.details["count"], 3);
  assert.equal(catalogCompaction.details["total"], 6);
  assert.equal(catalogCompaction.details["dataFiles"], 1);
  assert.equal(catalogCompaction.details["catalogVersion"], 4);
  assert.equal(catalogCompaction.details["oldCatalogVersion"], 3);
  assert.equal(catalogCompaction.details["oldDataFiles"], 3);
  assert.equal(catalogCompaction.details["oldCount"], 3);
  assert.equal(catalogCompaction.details["oldTotal"], 6);
  assert.equal(catalogCompaction.details["afterFiles"], 4);
  assert.match(String(catalogCompaction.details["hiddenCompactionError"]), /unpublished segments/u);

  const maintenance = scenarioOf(results, "maintenance_without_auto_commit");
  assertSucceeded(maintenance);
  assert.equal(maintenance.details["dataFiles"], 1);
  assert.deepEqual(maintenance.details["errors"], []);
  assert.deepEqual(maintenance.details["ids"], [1, 2, 3]);

  const oldLineage = scenarioOf(results, "old_lineage_compaction");
  assertSucceeded(oldLineage);
  assert.deepEqual(oldLineage.details["compacted"], { compacted: 0, replaced: 0 });
  assert.deepEqual(oldLineage.details["ids"], [1, 2]);

  const timeTravel = scenarioOf(results, "snapshot_time_travel");
  assertSucceeded(timeTravel);
  // 現在のスナップショットは 3 つのデータファイルを参照し、過去のバージョンは 1 つだけを参照する
  assert.equal(timeTravel.details["currentCount"], 3);
  assert.equal(timeTravel.details["olderCount"], 1);
  // 保持するスナップショット数は 3 であり、現在のものも含めて 3 件になる
  assert.equal(timeTravel.details["historyLength"], 3);
  assert.equal(timeTravel.details["metadataLogLength"], 2);
  // カタログの一覧を取得でき、保持していない版はエラーで分かる
  assert.deepEqual(timeTravel.details["tables"], ["events"]);
  assert.deepEqual(timeTravel.details["versions"], [1, 2, 3]);
  assert.equal(timeTravel.details["missingVersionError"], "SnapshotVersionNotFoundError");

  const snapshotAt = scenarioOf(results, "snapshot_at");
  assertSucceeded(snapshotAt);
  // 1 回目のコミットの後の時刻では 1 つ、2 回目のコミットの後では 2 つのデータファイルを参照する
  assert.equal(snapshotAt.details["firstCount"], 1);
  assert.equal(snapshotAt.details["secondCount"], 2);
  // 保持しているどのスナップショットよりも前の時刻は、エラーで分かる
  assert.equal(snapshotAt.details["missingTimeError"], "SnapshotAtNotFoundError");
  // 不正な時刻は、同期の throw ではなく Promise の reject になる
  assert.deepEqual(snapshotAt.details["invalidTimeErrors"], [
    "RangeError",
    "RangeError",
    "RangeError",
    "RangeError",
  ]);
  // 指定した時刻より後に作ったテーブルは、その時刻のスナップショットに含まれない
  assert.deepEqual(snapshotAt.details["partialTables"], ["events"]);

  const restartTimeTravel = scenarioOf(results, "restart_time_travel");
  assertSucceeded(restartTimeTravel);
  // コンパクションで 1 つになった現在のスナップショットを、開き直しても読める
  assert.equal(restartTimeTravel.details["currentCount"], 1);
  assert.equal(restartTimeTravel.details["currentRows"], 3);
  // コンパクションの前の版は 2 つのファイルを参照しており、開き直しても読める
  assert.equal(restartTimeTravel.details["olderCount"], 2);
  assert.equal(restartTimeTravel.details["olderRows"], 2);

  const snapshotCommitConflict = scenarioOf(results, "snapshot_commit_conflict");
  assertSucceeded(snapshotCommitConflict);
  // snapshot を開いたままの commit は、待たずにエラーになる
  assert.equal(snapshotCommitConflict.details["rejected"], true);
  assert.equal(snapshotCommitConflict.details["error"], "SnapshotOpenError");
  // snapshot を閉じた後の commit は成功し、2 回目の追記まで公開される
  assert.equal(snapshotCommitConflict.details["dataFiles"], 2);

  const schemaMismatch = scenarioOf(results, "schema_mismatch");
  assertSucceeded(schemaMismatch);
  // 同じスキーマは開けて、違うスキーマは SchemaMismatchError になる
  assert.equal(schemaMismatch.details["mismatchError"], "SchemaMismatchError");

  const crossPartition = scenarioOf(results, "cross_partition");
  assertSucceeded(crossPartition);
  // パーティションをまたいだ追記も、前のパーティションのデータを失わない
  assert.equal(crossPartition.details["dataFiles"], 2);
  assert.equal(crossPartition.details["partitions"], 2);
  assert.equal(crossPartition.details["count"], 2);
  assert.equal(crossPartition.details["total"], 3);

  const schemaEvolution = scenarioOf(results, "schema_evolution");
  assertSucceeded(schemaEvolution);
  // カラム追加の前の行は NULL、後の行は値を持つ
  assert.equal(schemaEvolution.details["count"], 6);
  assert.equal(schemaEvolution.details["regions"], 3);
  assert.equal(schemaEvolution.details["levels"], 6);
  assert.equal(schemaEvolution.details["levelSum"], 44);
  assert.equal(schemaEvolution.details["oldRegion"], undefined);
  assert.equal(schemaEvolution.details["newRegion"], "tyo");
  // 既定値つきで追加したカラムは、既存の行にも埋まる
  assert.equal(schemaEvolution.details["oldLevel"], 7);
  assert.equal(schemaEvolution.details["newLevel"], 9);
  // フィルタ付きの読み取りは、一致する行だけを返す
  assert.equal(schemaEvolution.details["filteredCount"], 5);
  assert.deepEqual(schemaEvolution.details["streamedIds"], [5]);
  // スキーマの書き換えと追記は、1 回のコミットで 1 つの版になる
  assert.deepEqual(schemaEvolution.details["versions"], [1, 2, 3]);
  // ファイルを置き換えるコミットは manifest を書き直す
  assert.equal(schemaEvolution.details["manifestCount"], 1);
  // カラム追加で schema ID が変わり、保持するスナップショットのスキーマも metadata に残る
  const {
    schemaIds: schemaIdsValue,
    historySchemaIds: historySchemaIdsValue,
    currentSchemaId,
  } = schemaEvolution.details;
  const schemaIds = numbersOf(schemaIdsValue);
  const historySchemaIds = numbersOf(historySchemaIdsValue);
  assert.equal(typeof currentSchemaId, "number");
  assert.ok(schemaIds.length >= 2, "前の版のスキーマが残っていない");
  assert.ok(historySchemaIds.length > 0);
  for (const id of historySchemaIds) {
    assert.ok(schemaIds.includes(id), `スナップショットの schema ID が schemas にない: id=${id}`);
  }
  assert.ok(schemaIds.includes(Number(currentSchemaId)), "現在のスキーマが schemas にない");

  const deletionVector = scenarioOf(results, "deletion_vector");
  assertSucceeded(deletionVector);
  assert.deepEqual(deletionVector.details["readBeforeDelete"], [1, 2, 3, 4, 5]);
  assert.equal(deletionVector.details["deleted"], 2);
  assert.equal(deletionVector.details["repeated"], 0);
  assert.deepEqual(deletionVector.details["afterDelete"], {
    count: 3,
    total: 9,
    deleteFiles: 2,
  });
  assert.deepEqual(deletionVector.details["readAfterDelete"], [1, 3, 5]);
  // 追記後も削除ベクターが引き継がれ、削除済みの行は戻らない
  assert.deepEqual(deletionVector.details["afterAppend"], {
    count: 4,
    total: 15,
    deleteFiles: 2,
  });
  assert.deepEqual(deletionVector.details["readAfterAppend"], [1, 3, 5, 6]);
  // ストリーミングでも、削除ベクターを適用した同じ行が返る
  assert.deepEqual(deletionVector.details["streamedIds"], [1, 3, 5, 6]);
  assert.deepEqual(deletionVector.details["readAfterReopen"], [1, 3, 5, 6]);
  // 削除の後の時刻を指定すると、その時点の削除ベクター付きの版を DuckDB で読める
  assert.equal(deletionVector.details["oldSnapshotCount"], 3);
  assert.equal(deletionVector.details["oldSnapshotDeleteFiles"], 2);
  // コンパクション後も削除ベクターが出力へ引き継がれる
  assert.deepEqual(deletionVector.details["compacted"], { compacted: 1, replaced: 6 });
  assert.deepEqual(deletionVector.details["afterCompact"], {
    count: 4,
    total: 15,
    deleteFiles: 1,
  });
  assert.deepEqual(deletionVector.details["readAfterCompact"], [1, 3, 5, 6]);

  const deletionRestart = scenarioOf(results, "deletion_restart_compaction");
  assertSucceeded(deletionRestart);
  // 再起動の復旧で行数を持たないセグメントでも、Footer から行数を読んでコンパクションできる
  assert.equal(deletionRestart.details["deleted"], 2);
  assert.deepEqual(deletionRestart.details["compacted"], { compacted: 1, replaced: 5 });
  assert.deepEqual(deletionRestart.details["ids"], [1, 3, 5]);
  assert.deepEqual(deletionRestart.details["streamedIds"], [1, 3, 5]);
  // 削除ベクターも出力へ引き継がれ、DuckDB でも削除済みの行は見えない
  assert.equal(deletionRestart.details["deleteFiles"], 1);
  assert.equal(deletionRestart.details["duckCount"], 3);

  const pendingSchema = scenarioOf(results, "pending_schema_read");
  assertSucceeded(pendingSchema);
  // カラム追加のコミット前でも、カタログのスキーマで読み取りと削除ができる
  assert.equal(pendingSchema.details["beforeCount"], 2);
  assert.deepEqual(pendingSchema.details["beforeIds"], [1, 2]);
  assert.equal(pendingSchema.details["beforeLabel"], undefined);
  assert.deepEqual(pendingSchema.details["streamedIds"], [1, 2]);
  assert.equal(pendingSchema.details["deleted"], 1);
  // コミット後は、追加したカラムを持つ行だけが残る
  assert.deepEqual(pendingSchema.details["afterIds"], [2]);

  const autoCompaction = scenarioOf(results, "catalog_auto_compaction");
  assertSucceeded(autoCompaction);
  // 自動コンパクションが失敗していない
  assert.deepEqual(autoCompaction.details["commitErrors"], []);
  assert.equal(autoCompaction.details["count"], 13);
  assert.equal(autoCompaction.details["total"], 91);
  // 13 個のセグメントが自動でまとまる
  assert.ok(Number(autoCompaction.details["dataFilesAfterAuto"]) < 13);
  const dataFilesAfterCompaction = Number(autoCompaction.details["dataFilesAfterCompaction"]);
  assert.ok(dataFilesAfterCompaction >= 1 && dataFilesAfterCompaction < 13);
  // アイドル状態で周期が回っても、版もファイル数も増えない
  assert.equal(
    autoCompaction.details["versionAfterIdle"],
    autoCompaction.details["versionAfterCompaction"],
  );
  assert.equal(autoCompaction.details["dataFilesAfterIdle"], dataFilesAfterCompaction);
  // 明示的な呼び出しは何もしない
  assert.equal(autoCompaction.details["compacted"], 0);
  assert.equal(autoCompaction.details["replaced"], 0);

  const autoCommit = scenarioOf(results, "auto_commit");
  assertSucceeded(autoCommit);
  assert.equal(autoCommit.details["visibleSegments"], 1);
  assert.equal(autoCommit.details["count"], 2);
  assert.equal(autoCommit.details["total"], 4);
  assert.equal(autoCommit.details["catalogVersion"], 1);

  const rewritten = scenarioOf(results, "rewrite");
  assertSucceeded(rewritten);
  assert.equal(rewritten.details["beforeSegments"], 3);
  assert.equal(rewritten.details["afterSegments"], 4);
  assert.equal(rewritten.details["filesBefore"], 3);
  assert.equal(rewritten.details["filesAfter"], 4);
  assert.equal(rewritten.details["compacted"], 1);
  assert.equal(rewritten.details["replaced"], 3);
  assert.equal(rewritten.details["oldFileReadable"], true);

  const crashedRewrite = scenarioOf(results, "crash_rewrite");
  assertSucceeded(crashedRewrite);
  assert.equal(crashedRewrite.details["beforeSegments"], 3);
  assert.equal(crashedRewrite.details["beforeVersion"], 3);
  assert.equal(crashedRewrite.details["afterSegments"], 3);
  assert.equal(crashedRewrite.details["filesAfterReopen"], 3);
  assert.equal(crashedRewrite.details["count"], 3);
  assert.equal(crashedRewrite.details["total"], 6);
  assert.equal(crashedRewrite.details["catalogVersion"], 3);

  const snapshotExpiry = scenarioOf(results, "snapshot_expiry");
  assertSucceeded(snapshotExpiry);
  assert.equal(snapshotExpiry.details["currentVersion"], 6);
  assert.equal(snapshotExpiry.details["expired3"], true);
  assert.equal(snapshotExpiry.details["expired4"], true);
  assert.equal(snapshotExpiry.details["retained5"], 5);
  assert.equal(snapshotExpiry.details["parquetFiles"], 3);
  assert.equal(snapshotExpiry.details["filesWhileOpen"], 3);
  assert.equal(snapshotExpiry.details["currentCount"], 4);
  assert.equal(snapshotExpiry.details["currentTotal"], 10);
  assert.equal(snapshotExpiry.details["oldCount"], 4);
  assert.equal(snapshotExpiry.details["oldTotal"], 10);

  const retention = scenarioOf(results, "data_retention");
  assertSucceeded(retention);
  assert.equal(retention.details["expiryCandidates"], 1);
  assert.equal(retention.details["readableWhileHeld"], true);
  assert.equal(retention.details["keptByFileLease"], true);
  assert.equal(retention.details["removedWhileOpen"], true);
  assert.ok(Number(retention.details["bytesFreed"]) > 0, "OPFS のファイル容量が減っていない");
  assert.equal(retention.details["retainedFileExists"], true);
  assert.equal(retention.details["emptyCount"], 0);
  assert.deepEqual(retention.details["versions"], [retention.details["currentVersion"]]);
  assert.equal(retention.details["countAfterRestart"], 1);
  assert.equal(retention.details["totalAfterRestart"], 42);

  const restartReclaim = scenarioOf(results, "restart_pending_reclaim");
  assertSucceeded(restartReclaim);
  assert.equal(restartReclaim.details["wrongCatalogRejected"], true);
  assert.equal(restartReclaim.details["filesBeforeReopen"], 4);
  const { expectedPaths, reopenedPaths, remainingPaths } = restartReclaim.details;
  assert.ok(Array.isArray(expectedPaths) && expectedPaths.length === 1);
  assert.deepEqual(reopenedPaths, expectedPaths);
  assert.deepEqual(remainingPaths, expectedPaths);

  const autoMaintenance = scenarioOf(results, "auto_maintenance");
  assertSucceeded(autoMaintenance);
  assert.equal(autoMaintenance.details["segments"], 1);
  assert.equal(autoMaintenance.details["count"], 13);
  assert.equal(autoMaintenance.details["total"], 91);

  const crashGc = scenarioOf(results, "crash_gc_open");
  assertSucceeded(crashGc);
  // 起動前の GC で未公開ファイルが消え、公開済みのデータだけが復旧する
  assert.equal(crashGc.details["filesBeforeOpen"], 2);
  assert.equal(crashGc.details["filesAfterOpen"], 1);
  assert.equal(crashGc.details["segments"], 1);
  assert.equal(crashGc.details["count"], 3);
  assert.equal(crashGc.details["total"], 8);

  const jsonVariant = scenarioOf(results, "json_variant");
  assertSucceeded(jsonVariant);
  assert.equal(jsonVariant.details["segments"], 1);
  assert.equal(jsonVariant.details["deleted"], 1);
  assert.equal(jsonVariant.details["repeated"], 0);
  assert.equal(jsonVariant.details["count"], 1);
  assert.equal(jsonVariant.details["statusCount"], 0);
  assert.equal(jsonVariant.details["path"], undefined);
  assert.match(String(jsonVariant.details["firstTime"]), /^2026-12-01/u);

  const jsonShredded = scenarioOf(results, "json_shredded");
  assertSucceeded(jsonShredded);
  // コンパクションは、Shredding したファイルを読み、同じ定義で書き直す
  assert.equal(jsonShredded.details["segments"], 2);
  assert.equal(jsonShredded.details["compacted"], 1);
  // DuckDB も、Shredding した VARIANT を元の値として読める
  assert.equal(jsonShredded.details["count"], 3);
  assert.equal(jsonShredded.details["statusCount"], 1);
  assert.equal(jsonShredded.details["path"], "/a");
  assert.equal(jsonShredded.details["ok"], true);
  assert.equal(jsonShredded.details["total"], 1.5);
  // Shredding しなかったフィールドは、`value` に残っていても読める
  assert.equal(jsonShredded.details["extra"], "kept");
  // read() も、Shredding したフィールドと `value` に残したフィールドを合わせて返す
  assert.equal(jsonShredded.details["readCount"], 3);
  assert.deepEqual(
    jsonShredded.details["first"],
    JSON.parse(
      '{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a","ok":true,"value":1.5,"items":[1,"x",null],"nested":{"ok":false,"n":2}}',
    ),
  );
  assert.deepEqual(
    jsonShredded.details["second"],
    JSON.parse('{"time":"2026-12-01T00:00:01Z","status":5,"extra":"kept"}'),
  );
  assert.deepEqual(
    jsonShredded.details["third"],
    JSON.parse('{"time":"2026-12-01T00:00:02Z","status":null}'),
  );

  const jsonRead = scenarioOf(results, "json_read");
  assertSucceeded(jsonRead);
  assert.equal(jsonRead.details["count"], 3);
  // payload の JSON をそのまま読み戻せる
  assert.deepEqual(
    jsonRead.details["first"],
    JSON.parse(
      '{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a","ok":true,"value":1.5,"items":[1,"x",null],"nested":{"ok":false,"n":2}}',
    ),
  );
  assert.deepEqual(
    jsonRead.details["second"],
    JSON.parse('{"time":"2026-12-01T00:00:01Z","ts":1796083201000,"status":null}'),
  );
  // 2^53 を超える整数は倍精度に丸まる。この制限は docs/API.md に書く
  assert.equal(jsonRead.details["big"], 9_007_199_254_740_992);
  // readStream も read と同じ行を返す
  assert.equal(jsonRead.details["streamCount"], 3);
  assert.deepEqual(jsonRead.details["streamFirst"], jsonRead.details["first"]);
  // where は JSON テーブルでは受け付けず、read も readStream も拒否する
  assert.equal(jsonRead.details["readWhereErrorName"], "RangeError");
  assert.equal(jsonRead.details["streamWhereErrorName"], "RangeError");
  // 削除ベクターを適用した readStream は、削除した行を返さない
  assert.equal(jsonRead.details["deleted"], 1);
  assert.equal(jsonRead.details["streamCountAfterDelete"], 2);

  const jsonShreddedRestart = scenarioOf(results, "json_shredded_restart");
  assertSucceeded(jsonShreddedRestart);
  // Shredding の構成を変えて開き直すと拒否し、同じ構成なら開ける
  assert.equal(jsonShreddedRestart.details["mismatch"], "SchemaMismatchError");

  const manifestAppend = scenarioOf(results, "manifest_append");
  assertSucceeded(manifestAppend);
  // 追記だけのコミットは manifest を追加し、前の版の manifest を引き継ぐ
  assert.equal(manifestAppend.details["manifestCount"], 3);
  assert.equal(manifestAppend.details["count"], 3);
  assert.equal(manifestAppend.details["readCount"], 3);

  const deletionGc = scenarioOf(results, "deletion_gc");
  assertSucceeded(deletionGc);
  assert.deepEqual(deletionGc.details["ids"], [1, 3]);
  assert.equal(deletionGc.details["catalogDeleteFiles"], 1);
  assert.equal(deletionGc.details["puffinFileCount"], 1);
  assert.equal(deletionGc.details["orphanRemoved"], true);

  const precedence = scenarioOf(results, "virtual_fs_precedence");
  assertSucceeded(precedence);
  // 実 OPFS の 3 行ではなく、仮想 FS に登録した 2 行が読まれる
  assert.equal(precedence.details["virtualFsWins"], true);
  assert.equal(precedence.details["count"], 2);

  if (includePerformance) {
    const large = scenarioOf(results, "large_events");
    assertSucceeded(large);
    assert.equal(large.details["rows"], 1_000_000);
    assert.equal(large.details["icebergCount"], 1_000_000);
    assert.equal(large.details["parquetCount"], 1_000_000);
    assert.equal(large.details["icebergTotal"], 499_500_000);
    assert.equal(large.details["parquetTotal"], 499_500_000);
    assert.equal(large.details["dataFiles"], large.details["segments"]);
    assert.equal(typeof large.details["ingestMs"], "number");
    assert.equal(typeof large.details["registerMs"], "number");

    const random = scenarioOf(results, "large_random");
    assertSucceeded(random);
    assert.equal(random.details["rows"], 100_000);
    assert.equal(random.details["icebergCount"], 100_000);
    assert.equal(random.details["parquetCount"], 100_000);
    assert.equal(random.details["dataFiles"], random.details["segments"]);
    assert.ok(Number(random.details["parquetBytes"]) > 1_000_000);
    assert.ok(
      Math.abs(Number(random.details["icebergTotal"]) - Number(random.details["parquetTotal"])) <
        1e-6,
    );
  }

  const format = scenarioOf(results, "format_gaps");
  assertSucceeded(format);
  assert.equal(format.details["partitionFields"], 1);
  assert.equal(format.details["partitionFieldName"], "_ake_partition_start");
  assert.equal(format.details["partitionTransform"], "hour");
  assert.equal(format.details["partitionSourceId"], 1_000_000);
  assert.equal(format.details["partitionFieldId"], 1000);
  // manifest の partition 値が列として読める
  assert.equal(format.details["partitionQueryError"], "");
  assert.equal(format.details["partitionCount"], 2);
  assert.match(String(format.details["partitionValue"]), /^\d+$/u);
  assert.equal(format.details["hasNameMapping"], true);
  // version-hint.text は改行を含めない。DuckDB は中身をトリムせずに使う
  assert.equal(format.details["versionHint"], "1");
  assert.match(String(format.details["variantError"]), /invalid column type/u);
  // Parquet のスキーマ要素にも Iceberg と同じ field ID が書かれている。
  // パーティション用のカラムの field ID は、カラムの追加で変わらないよう固定である
  assert.deepEqual(format.details["fieldIds"], [1, 2, 3, 1_000_000]);
  assert.deepEqual(format.details["fieldNames"], ["id", "value", "name", "_ake_partition_start"]);

  const identity = scenarioOf(results, "identity_partition");
  assertSucceeded(identity);
  // Int64 の値ごとにデータファイルを作り、負の値も two's complement のパスになる
  assert.equal(identity.details["dataFiles"], 3);
  const identityPaths = identity.details["paths"];
  assert.ok(Array.isArray(identityPaths));
  for (const path of identityPaths) {
    assert.match(
      String(path),
      /^tables\/identity_events\/p\/i64_[0-9a-f]{16}\/000000\.parquet$/u,
      `identity transform のパスではない: path=${String(path)}`,
    );
  }
  // metadata.json の partition spec は、ソースのカラムと identity transform になる
  assert.deepEqual(identity.details["spec"], {
    fields: 1,
    name: "kind",
    transform: "identity",
    sourceId: 2,
    fieldId: 1000,
    names: ["kind"],
    transforms: ["identity"],
    fieldIds: [1000],
  });
  // DuckDB が kind ごとに正しい行数を返す
  assert.deepEqual(identity.details["duckKinds"], [
    ["-1", 1],
    ["1", 2],
    ["2", 1],
  ]);
  assert.equal(identity.details["duckCount"], 4);
  // iceberg_partition_stats() も identity transform として読める
  assert.equal(identity.details["partitionStatsError"], "");
  const partitionStats = recordsOf(identity.details["partitionStats"]);
  assert.equal(partitionStats.length, 1);
  const [stat] = partitionStats;
  assert.equal(stat?.["transform"], "identity");
  assert.equal(stat?.["name"], "kind");
  // ソースのカラムも identity transform の元になった kind になる
  assert.match(String(stat?.["source"]), /kind/u);
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(identity.details["reopenedCount"], 4);
  assert.equal(identity.details["mismatchError"], "PartitionSpecMismatchError");
  // identity transform と保持期間は併用できず、開くときもテーブルを作るときも拒否する
  assert.match(String(identity.details["retentionOpenError"]), /identity/u);
  assert.match(String(identity.details["retentionTableError"]), /identity/u);

  const stringIdentity = scenarioOf(results, "string_identity_partition");
  assertSucceeded(stringIdentity);
  // String の値ごとにデータファイルを作り、空文字列と Unicode も一意なパスになる
  assert.equal(stringIdentity.details["dataFiles"], 3);
  const stringIdentityPaths = stringIdentity.details["paths"];
  assert.ok(Array.isArray(stringIdentityPaths));
  for (const path of stringIdentityPaths) {
    assert.match(
      String(path),
      /^tables\/string_identity_events\/p\/s_[A-Za-z0-9_-]*\/000000\.parquet$/u,
      `String の identity transform のパスではない: path=${String(path)}`,
    );
  }
  assert.ok(
    stringIdentityPaths.includes("tables/string_identity_events/p/s_/000000.parquet"),
    "空文字列のパーティションのパスがない",
  );
  // metadata.json の partition spec は、ソースのカラムと identity transform になる
  assert.deepEqual(stringIdentity.details["spec"], {
    fields: 1,
    name: "kind",
    transform: "identity",
    sourceId: 2,
    fieldId: 1000,
    names: ["kind"],
    transforms: ["identity"],
    fieldIds: [1000],
  });
  // DuckDB が string の kind ごとに正しい行数を返す
  assert.deepEqual(stringIdentity.details["duckKinds"], [
    ["", 1],
    ["abc", 2],
    ["あ", 1],
  ]);
  assert.equal(stringIdentity.details["duckCount"], 4);
  // iceberg_partition_stats() も string の identity transform として読める
  assert.equal(stringIdentity.details["partitionStatsError"], "");
  const stringPartitionStats = recordsOf(stringIdentity.details["partitionStats"]);
  assert.equal(stringPartitionStats.length, 1);
  const [stringStat] = stringPartitionStats;
  assert.equal(stringStat?.["transform"], "identity");
  assert.equal(stringStat?.["name"], "kind");
  assert.match(String(stringStat?.["source"]), /kind/u);
  // 境界は UTF-8 のバイト列であり、空文字列から あ までを覆う
  assert.equal(String(stringStat?.["lower"]), "");
  assert.equal(String(stringStat?.["upper"]), "あ");
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(stringIdentity.details["reopenedCount"], 4);
  assert.equal(stringIdentity.details["mismatchError"], "PartitionSpecMismatchError");
  // String の identity transform と保持期間も併用できない
  assert.match(String(stringIdentity.details["retentionOpenError"]), /identity/u);

  const valueTransforms = scenarioOf(results, "value_transforms");
  assertSucceeded(valueTransforms);
  const valueFileCounts = valueTransforms.details["dataFiles"];
  assert.deepEqual(valueFileCounts, {
    bucket_events: 4,
    truncate_events: 4,
    void_events: 1,
  });

  const valuePaths = valueTransforms.details["paths"];
  if (!isRecord(valuePaths)) {
    assert.fail("value_transforms の paths が対応表ではない");
  }
  const bucketPaths = valuePaths["bucket_events"];
  if (!isStringArray(bucketPaths)) {
    assert.fail("bucket_events の paths が文字列の配列ではない");
  }
  for (const path of bucketPaths) {
    assert.match(
      path,
      /^tables\/bucket_events\/p\/bucket_[0-9]+\/000000\.parquet$/u,
      `bucket transform のパスではない: path=${path}`,
    );
  }
  const truncatePaths = valuePaths["truncate_events"];
  if (!isStringArray(truncatePaths)) {
    assert.fail("truncate_events の paths が文字列の配列ではない");
  }
  for (const path of truncatePaths) {
    assert.match(
      path,
      /^tables\/truncate_events\/p\/trunc_[0-9a-f]{16}\/000000\.parquet$/u,
      `truncate transform のパスではない: path=${path}`,
    );
  }
  assert.deepEqual(valuePaths["void_events"], ["tables/void_events/p/void/000000.parquet"]);

  // metadata.json の partition spec は、ソースのカラムと transform の名前になる
  const valueSpecs = valueTransforms.details["specs"];
  if (!isRecord(valueSpecs)) {
    assert.fail("value_transforms の specs が対応表ではない");
  }
  assert.deepEqual(valueSpecs["bucket_events"], {
    fields: 1,
    name: "kind_bucket",
    transform: "bucket[16]",
    sourceId: 2,
    fieldId: 1000,
    names: ["kind_bucket"],
    transforms: ["bucket[16]"],
    fieldIds: [1000],
  });
  assert.deepEqual(valueSpecs["truncate_events"], {
    fields: 1,
    name: "kind_trunc",
    transform: "truncate[10]",
    sourceId: 2,
    fieldId: 1000,
    names: ["kind_trunc"],
    transforms: ["truncate[10]"],
    fieldIds: [1000],
  });
  assert.deepEqual(valueSpecs["void_events"], {
    fields: 1,
    name: "kind_void",
    transform: "void",
    sourceId: 2,
    fieldId: 1000,
    names: ["kind_void"],
    transforms: ["void"],
    fieldIds: [1000],
  });

  // DuckDB が transform ごとに正しい行数を返す
  const valueKinds = valueTransforms.details["duckKinds"];
  if (!isRecord(valueKinds)) {
    assert.fail("value_transforms の duckKinds が対応表ではない");
  }
  assert.deepEqual(valueKinds["bucket_events"], [
    ["-1", 1],
    ["0", 1],
    ["34", 2],
    ["100", 1],
  ]);
  assert.deepEqual(valueKinds["truncate_events"], [
    ["-11", 1],
    ["-10", 1],
    ["-1", 1],
    ["1", 1],
    ["10", 1],
  ]);
  assert.deepEqual(valueKinds["void_events"], [
    ["-5", 1],
    ["0", 1],
    ["7", 1],
  ]);
  assert.deepEqual(valueTransforms.details["duckCounts"], {
    bucket_events: 5,
    truncate_events: 5,
    void_events: 3,
  });

  // iceberg_partition_stats() も transform とソースのカラムを返す
  const valueStatsErrors = valueTransforms.details["partitionStatsErrors"];
  if (!isRecord(valueStatsErrors)) {
    assert.fail("value_transforms の partitionStatsErrors が対応表ではない");
  }
  for (const table of ["bucket_events", "truncate_events", "void_events"]) {
    assert.equal(valueStatsErrors[table], "", `統計の取得に失敗した: table=${table}`);
  }
  const valueStats = valueTransforms.details["partitionStats"];
  if (!isRecord(valueStats)) {
    assert.fail("value_transforms の partitionStats が対応表ではない");
  }
  for (const [table, name, transform] of [
    ["bucket_events", "kind_bucket", "bucket[16]"],
    ["truncate_events", "kind_trunc", "truncate[10]"],
    ["void_events", "kind_void", "void"],
  ] as const) {
    const stats = recordsOf(valueStats[table]);
    assert.equal(stats.length, 1, `統計の行数が違う: table=${table}`);
    const [valueStat] = stats;
    assert.equal(valueStat?.["transform"], transform);
    assert.equal(valueStat?.["name"], name);
    assert.match(String(valueStat?.["source"]), /kind/u);
  }

  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(valueTransforms.details["reopenedCount"], 13);
  assert.equal(valueTransforms.details["mismatchError"], "PartitionSpecMismatchError");
  // 値 transform と保持期間は併用できず、開くときもテーブルを作るときも拒否する
  assert.match(String(valueTransforms.details["retentionOpenError"]), /value partition/u);
  const { retentionErrors } = valueTransforms.details;
  assert.ok(Array.isArray(retentionErrors));
  assert.equal(retentionErrors.length, 3);
  for (const message of retentionErrors) {
    assert.match(String(message), /value partition/u);
  }

  const composite = scenarioOf(results, "composite_partition");
  assertSucceeded(composite);
  // 時間 transform と String の identity transform の複合キーで、値ごとにファイルを作る
  assert.equal(composite.details["dataFiles"], 2);
  const compositePaths = composite.details["paths"];
  assert.ok(Array.isArray(compositePaths));
  for (const path of compositePaths) {
    assert.match(
      String(path),
      /^tables\/composite_events\/p\/t[0-9]+\.s_[A-Za-z0-9_-]*\/000000\.parquet$/u,
      `複数フィールドのパーティションのパスではない: path=${String(path)}`,
    );
  }
  // metadata.json の partition spec は、時間 transform と identity transform の 2 フィールドに
  // なり、field ID は 1000 から連番で振られる
  const compositeSpec = composite.details["spec"];
  if (!isRecord(compositeSpec)) {
    assert.fail("composite_partition の spec が対応表ではない");
  }
  assert.equal(compositeSpec["fields"], 2);
  assert.deepEqual(compositeSpec["names"], ["_ake_partition_start", "kind"]);
  assert.deepEqual(compositeSpec["transforms"], ["hour", "identity"]);
  assert.deepEqual(compositeSpec["fieldIds"], [1000, 1001]);
  // DuckDB が複数フィールドのテーブルを読み、kind ごとの行数を返す
  assert.deepEqual(composite.details["duckKinds"], [
    ["a", 2],
    ["b", 1],
  ]);
  assert.equal(composite.details["duckCount"], 3);
  // iceberg_partition_stats() が、フィールドごとの transform を返す
  assert.equal(composite.details["partitionStatsError"], "");
  const compositeStats = recordsOf(composite.details["partitionStats"]);
  assert.equal(compositeStats.length, 2);
  assert.equal(compositeStats[0]?.["transform"], "hour");
  assert.equal(compositeStats[1]?.["transform"], "identity");
  assert.equal(compositeStats[1]?.["name"], "kind");
  assert.match(String(compositeStats[1]?.["source"]), /kind/u);
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(composite.details["reopenedCount"], 3);
  assert.equal(composite.details["mismatchError"], "PartitionSpecMismatchError");

  const evolution = scenarioOf(results, "partition_evolution");
  assertSucceeded(evolution);
  // spec の履歴が 2 つあり、現在の spec は identity である
  assert.equal(evolution.details["specCount"], 2);
  assert.equal(evolution.details["defaultSpecId"], 1);
  assert.deepEqual(evolution.details["specTransforms"], ["hour", "identity"]);
  // manifest は spec ごとに分かれ、manifest list にも spec ID が載る。行を追加しない
  // コミットで作った新 spec の空の manifest も、次のコミットへ引き継がれる
  assert.deepEqual(evolution.details["manifestSpecIds"], [0, 1, 1]);
  // 古い spec の行と新しい spec の行を、DuckDB が同じテーブルとして読める
  assert.equal(evolution.details["duckCount"], 4);
  assert.equal(evolution.details["duckIds"], 4);
  assert.equal(evolution.details["duckTotal"], 10);
  assert.equal(evolution.details["reopenedCount"], 4);
  assert.equal(evolution.details["mismatchError"], "PartitionSpecMismatchError");
  // 行を追加しないコミットでも metadata.json の spec 履歴が更新され、古い spec の行は読める
  assert.equal(evolution.details["metadataOnlyDefaultSpecId"], 1);
  assert.equal(evolution.details["metadataOnlyDataFiles"], 1);
  assert.equal(evolution.details["metadataOnlyDuckCount"], 2);
  // 古い spec のデータファイルは接頭辞なし、新しい spec は `v1_` 付きである
  const evolutionPaths = evolution.details["paths"];
  assert.ok(Array.isArray(evolutionPaths));
  const pathTexts = evolutionPaths.filter((path): path is string => typeof path === "string");
  assert.ok(
    pathTexts.some((path) => path.includes("/p/v1_")),
    "新しい spec のデータファイルがない",
  );
  assert.ok(
    pathTexts.some((path) => !path.includes("/p/v1_")),
    "古い spec のデータファイルがない",
  );

  const nullPartition = scenarioOf(results, "null_partition");
  assertSucceeded(nullPartition);
  // transform の結果のパーティションごとと、NULL パーティションにデータファイルができる
  assert.deepEqual(nullPartition.details["dataFiles"], {
    null_identity_events: 3,
    null_bucket_events: 2,
    null_truncate_events: 2,
    null_string_events: 3,
  });

  const nullPaths = nullPartition.details["paths"];
  if (!isRecord(nullPaths)) {
    assert.fail("null_partition の paths が対応表ではない");
  }
  // NULL の行だけのデータファイルは、`p/null` のパスになる
  for (const [table, pattern, fileCount] of [
    [
      "null_identity_events",
      /^tables\/null_identity_events\/p\/(?<partition>i64_[0-9a-f]{16}|null)\/000000\.parquet$/u,
      3,
    ],
    [
      "null_bucket_events",
      /^tables\/null_bucket_events\/p\/(?<partition>bucket_[0-9]+|null)\/000000\.parquet$/u,
      2,
    ],
    [
      "null_truncate_events",
      /^tables\/null_truncate_events\/p\/(?<partition>trunc_[0-9a-f]{16}|null)\/000000\.parquet$/u,
      2,
    ],
    [
      "null_string_events",
      /^tables\/null_string_events\/p\/(?<partition>s_[A-Za-z0-9_-]*|null)\/000000\.parquet$/u,
      3,
    ],
  ] as const) {
    const tablePaths: unknown = nullPaths[table];
    if (!isStringArray(tablePaths)) {
      assert.fail(`${table} の paths が文字列の配列ではない`);
    }
    assert.equal(tablePaths.length, fileCount, `データファイルの数が違う: table=${table}`);
    for (const tablePath of tablePaths) {
      assert.match(tablePath, pattern, `NULL を含む値 transform のパスではない: path=${tablePath}`);
    }
    assert.ok(
      tablePaths.some((tablePath) => tablePath.includes("/p/null/")),
      `NULL パーティションのデータファイルが無い: table=${table}`,
    );
  }

  // DuckDB は、NULL の行を kind が NULL のまとまりとして数える
  const nullKinds = nullPartition.details["duckKinds"];
  if (!isRecord(nullKinds)) {
    assert.fail("null_partition の duckKinds が対応表ではない");
  }
  assert.deepEqual(nullKinds["null_identity_events"], [
    ["-2", 1],
    ["1", 2],
    ["null", 2],
  ]);
  assert.deepEqual(nullKinds["null_bucket_events"], [
    ["34", 2],
    ["null", 2],
  ]);
  assert.deepEqual(nullKinds["null_truncate_events"], [
    ["-1", 2],
    ["null", 2],
  ]);
  assert.deepEqual(nullKinds["null_string_events"], [
    ["", 1],
    ["a", 1],
    ["null", 2],
  ]);
  assert.deepEqual(nullPartition.details["duckCounts"], {
    null_identity_events: 5,
    null_bucket_events: 4,
    null_truncate_events: 4,
    null_string_events: 4,
  });

  // NULL を含む manifest でも、partition spec の統計を読める
  const nullStatsErrors = nullPartition.details["partitionStatsErrors"];
  if (!isRecord(nullStatsErrors)) {
    assert.fail("null_partition の partitionStatsErrors が対応表ではない");
  }
  const nullStats = nullPartition.details["partitionStats"];
  if (!isRecord(nullStats)) {
    assert.fail("null_partition の partitionStats が対応表ではない");
  }
  for (const [table, name, transform] of [
    ["null_identity_events", "kind", "identity"],
    ["null_bucket_events", "kind_bucket", "bucket[16]"],
    ["null_truncate_events", "kind_trunc", "truncate[10]"],
    ["null_string_events", "kind", "identity"],
  ] as const) {
    assert.equal(nullStatsErrors[table], "", `統計の取得に失敗した: table=${table}`);
    const stats = recordsOf(nullStats[table]);
    assert.equal(stats.length, 1, `統計の行数が違う: table=${table}`);
    const [valueStat] = stats;
    assert.equal(valueStat?.["transform"], transform);
    assert.equal(valueStat?.["name"], name);
    assert.match(String(valueStat?.["source"]), /kind/u);
  }

  // 開き直しても、NULL の行も含めてすべての行を読める
  assert.equal(nullPartition.details["reopenedCount"], 17);
});

test("2 つのタブから同じ Iceberg テーブルを読める", async ({ page }) => {
  const directory = `iceberg-shared-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");

    await page.evaluate((name) => window.icebergExperiment.openShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendShared();
    });
    await page.evaluate(() => window.icebergExperiment.commitShared());
    const published = await page.evaluate(() => window.icebergExperiment.publishShared());
    const first = await page.evaluate(() => window.icebergExperiment.queryShared());

    await second.evaluate((name) => window.icebergExperiment.openShared(name), directory);
    const secondResult = await second.evaluate(() => window.icebergExperiment.queryShared());

    assert.equal(published["dataFiles"], 1);
    assert.equal(first["count"], 3);
    assert.equal(first["total"], 8);
    assert.equal(secondResult["count"], 3);
    assert.equal(secondResult["total"], 8);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeShared()).catch(() => {});
    await second.close();
  }
});

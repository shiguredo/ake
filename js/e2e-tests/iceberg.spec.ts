// ake が書いた Parquet から Iceberg のメタデータを組み立て、IndexedDB に置いた
// メタデータと OPFS の File を DuckDB-Wasm の仮想ファイルシステムへ登録して読む。
//
// Chromium だけでなく、Firefox と WebKit の CI でも実行する。

import assert from "node:assert/strict";

import type { Page } from "@playwright/test";

import { CAPACITY_BOUNDARY_MARGIN_MS } from "./capacity.ts";
import { test } from "./fixtures.ts";
import type { ScenarioResult } from "./iceberg_main.ts";

// 合成カラムは初回の登録で ID 4 を使用済みのため、追加したカラムの ID は 5 になる。
const EXTENDED_FIELD_IDS = {
  fields: [
    { name: "id", id: 1 },
    { name: "value", id: 2 },
    { name: "name", id: 3 },
    { name: "note", id: 5 },
  ],
  partitionColumnId: 4,
};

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

/**
 * 指定したシナリオを 1 つのページで実行し、結果を返す
 *
 * シナリオのグループごとにテストを分け、新しいページで実行する。1 つのページで
 * すべてのシナリオを実行すると、WebKit がページごとクラッシュしたときに原因の
 * 切り分けが難しくなるためである。
 */
async function runScenarios(
  page: Page,
  names: readonly string[],
  includePerformance: boolean,
): Promise<readonly ScenarioResult[]> {
  // 性能シナリオを含むグループは、1 つのテストが長くなるため長めに取る
  test.setTimeout(includePerformance ? 240_000 : 180_000);

  page.on("console", (message) => {
    // eslint-disable-next-line no-console
    console.log(`ブラウザ: ${message.text()}`);
  });
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  return page.evaluate(
    ({ include, names: scenarioNames }) =>
      window.icebergExperiment.runAll({ includePerformance: include, names: scenarioNames }),
    { include: includePerformance, names },
  );
}

test("Iceberg の基本とコンパクションを検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "basic",
      "version_hint",
      "multi_segment",
      "all_types",
      "multi_table",
      "empty_table",
      "compaction_without_lease",
      "compaction_with_lease",
      "crash_and_gc",
      "catalog_compaction",
      "maintenance_without_auto_commit",
      "old_lineage_compaction",
    ],
    false,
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
  // 3 ファイルあるテーブルだけが自動で統合され、2 ファイルのテーブルは手動で統合できる
  assert.equal(maintenance.details["belowThreshold"], 2);
  assert.deepEqual(maintenance.details["manual"], { compacted: 1, replaced: 2 });
  assert.deepEqual(maintenance.details["errors"], []);
  assert.deepEqual(maintenance.details["ids"], [1, 2, 3]);

  const oldLineage = scenarioOf(results, "old_lineage_compaction");
  assertSucceeded(oldLineage);
  assert.deepEqual(oldLineage.details["compacted"], { compacted: 0, replaced: 0 });
  assert.deepEqual(oldLineage.details["ids"], [1, 2]);
});

test("Iceberg のスナップショットとスキーマを検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "snapshot_time_travel",
      "snapshot_at",
      "restart_time_travel",
      "snapshot_commit_conflict",
      "schema_mismatch",
      "cross_partition",
      "schema_evolution",
      "deletion_vector",
      "deletion_restart_compaction",
      "unsupported_format",
      "pending_schema_read",
      "pending_schema_expiry",
    ],
    false,
  );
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
  // 合成カラムはスキーマの末尾に残り、後から追加した列より小さい ID を保持する。
  assert.deepEqual(schemaEvolution.details["fieldIds"], {
    fields: [
      { name: "id", id: 1 },
      { name: "value", id: 2 },
      { name: "name", id: 3 },
      { name: "region", id: 5 },
      { name: "level", id: 6 },
    ],
    partitionColumnId: 4,
  });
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

  const unsupportedFormat = scenarioOf(results, "unsupported_format");
  assertSucceeded(unsupportedFormat);
  assert.equal(unsupportedFormat.details["scalar"], "UnsupportedFormatError");
  assert.equal(unsupportedFormat.details["json"], "UnsupportedFormatError");

  const pendingSchema = scenarioOf(results, "pending_schema_read");
  assertSucceeded(pendingSchema);
  // カラム追加のコミット前でも、カタログのスキーマで読み取りと削除ができる
  assert.equal(pendingSchema.details["beforeCount"], 2);
  assert.deepEqual(pendingSchema.details["beforeIds"], [1, 2]);
  assert.equal(pendingSchema.details["beforeLabel"], undefined);
  assert.deepEqual(pendingSchema.details["streamedIds"], [1, 2]);
  assert.equal(pendingSchema.details["deleted"], 1);
  assert.deepEqual(pendingSchema.details["deletionSpec"], { defaultSpecId: 0, specCount: 1 });
  assert.deepEqual(pendingSchema.details["committedSpec"], { defaultSpecId: 1, specCount: 2 });
  // コミット後は、追加したカラムを持つ行だけが残る
  assert.deepEqual(pendingSchema.details["afterIds"], [2]);

  const pendingExpiry = scenarioOf(results, "pending_schema_expiry");
  assertSucceeded(pendingExpiry);
  assert.deepEqual(pendingExpiry.details["notes"], ["retained"]);
  assert.deepEqual(pendingExpiry.details["spec"], { defaultSpecId: 1, specCount: 2 });
});

test("Iceberg の自動処理と保持を検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "catalog_auto_compaction",
      "auto_commit",
      "rewrite",
      "crash_rewrite",
      "snapshot_expiry",
      "data_retention",
      "capacity_retention",
      "retention_history",
      "retention_history_only",
      "config_defaults",
      "restart_pending_reclaim",
      "manual_compaction",
      "crash_gc_open",
    ],
    false,
  );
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

  const capacity = scenarioOf(results, "capacity_retention");
  assertSucceeded(capacity);
  const capacitySecond = capacity.details["second"];
  const capacityThird = capacity.details["third"];
  const capacityFuture = capacity.details["future"];
  assert.ok(Number(capacity.details["maxBytes"]) > 0, "容量の上限が正の値になっていない");
  // 1 回の commit で落とすのは 1 ウィンドウだけである
  assert.deepEqual(capacity.details["afterFirst"], [capacitySecond, capacityThird, capacityFuture]);
  assert.deepEqual(capacity.details["afterSecond"], [capacityThird, capacityFuture]);
  // 上限に達した後と、未来のウィンドウは落とさない
  assert.deepEqual(capacity.details["afterThird"], [capacityThird, capacityFuture]);
  assert.deepEqual(capacity.details["afterFourth"], [capacityThird, capacityFuture]);
  // 上限を指定せずに開き直しても、残っているウィンドウは落とさない
  assert.deepEqual(capacity.details["afterReopen"], [capacityThird, capacityFuture]);
  // 残したウィンドウの削除ベクターが共有する Puffin は、古いウィンドウを落としても残る
  assert.equal(capacity.details["puffinAfterSecond"], true);
  // 古い 2 ウィンドウの 50 行を落とし、残したウィンドウの 1 行を削除した結果である
  assert.equal(capacity.details["remainingRows"], 40);

  for (const name of ["retention_history", "retention_history_only"]) {
    const history = scenarioOf(results, name);
    assertSucceeded(history);
    const { details } = history;
    assert.equal(details["compacted"], 1);
    // 統合前の 2 ファイルと統合後の 1 ファイル、それぞれの削除ベクターを回収する。
    assert.equal(details["oldData"], 3);
    assert.equal(details["oldDeletes"], 2);
    assert.deepEqual(details["beforeExpiry"], [2, 4]);
    assert.equal(details["deleted"], true);
    const first = Number(details["lastExpired"]) + 1;
    // 履歴だけを更新する場合、最初の空の版 (v2) と、更新前後の 2 版が残る。
    const expected = name === "retention_history_only" ? [2, first, first + 1] : [first];
    assert.deepEqual(details["versions"], expected);
    assert.deepEqual(details["repeated"], expected);
    assert.equal(details["count"], 1);
    assert.equal(details["total"], 4);
    assert.deepEqual(details["afterRestart"], [...expected, Number(expected.at(-1)) + 1]);
    assert.deepEqual(details["ids"], [4, 5]);
  }

  const configDefaults = scenarioOf(results, "config_defaults");
  assertSucceeded(configDefaults);
  // 既定ではデータを 30 日保持する
  assert.deepEqual(configDefaults.details["defaultExpiration"], { maxAgeMs: 30 * 24 * 3_600_000 });
  assert.deepEqual(configDefaults.details["customExpiration"], { maxAgeMs: 86_400_000 });
  assert.deepEqual(configDefaults.details["defaultCompaction"], {
    automatic: true,
    minFileCount: 12,
    targetFileSizeBytes: 64 * 1024 * 1024,
  });
  assert.deepEqual(configDefaults.details["customCompaction"], {
    automatic: true,
    minFileCount: 4_294_967_295,
    targetFileSizeBytes: 64 * 1024 * 1024,
  });

  const restartReclaim = scenarioOf(results, "restart_pending_reclaim");
  assertSucceeded(restartReclaim);
  assert.equal(restartReclaim.details["wrongCatalogRejected"], true);
  assert.equal(restartReclaim.details["filesBeforeReopen"], 4);
  const { expectedPaths, reopenedPaths, remainingPaths } = restartReclaim.details;
  assert.ok(Array.isArray(expectedPaths) && expectedPaths.length === 1);
  assert.deepEqual(reopenedPaths, expectedPaths);
  assert.deepEqual(remainingPaths, expectedPaths);

  const manualCompaction = scenarioOf(results, "manual_compaction");
  assertSucceeded(manualCompaction);
  assert.equal(manualCompaction.details["segments"], 1);
  assert.equal(manualCompaction.details["count"], 14);
  assert.equal(manualCompaction.details["total"], 105);

  const crashGc = scenarioOf(results, "crash_gc_open");
  assertSucceeded(crashGc);
  // 起動前の GC で未公開ファイルが消え、公開済みのデータだけが復旧する
  assert.equal(crashGc.details["filesBeforeOpen"], 2);
  assert.equal(crashGc.details["filesAfterOpen"], 1);
  assert.equal(crashGc.details["segments"], 1);
  assert.equal(crashGc.details["count"], 3);
  assert.equal(crashGc.details["total"], 8);
});

test("容量の上限の境界と嫌がらせ試験を検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "capacity_retention_active",
      "capacity_retention_tables",
      "capacity_retention_value",
      "capacity_retention_composite",
      "capacity_retention_time",
      "capacity_retention_puffin",
      "capacity_retention_puffin_capacity",
      "capacity_retention_puffin_shared",
      "capacity_retention_history",
      "capacity_retention_legacy",
      "capacity_retention_json",
      "capacity_retention_spec_evolution",
      "capacity_retention_open_segment",
      "capacity_retention_compact",
      "capacity_retention_schema_compact",
      "capacity_retention_schema_retired",
      "capacity_retention_schema_rewrite",
      "capacity_retention_config",
    ],
    false,
  );

  // アクティブなウィンドウと未来のウィンドウは、上限を 1 バイトにしても残る
  const active = scenarioOf(results, "capacity_retention_active");
  assertSucceeded(active);
  assert.deepEqual(active.details["afterFirst"], [
    active.details["active"],
    active.details["future"],
  ]);
  assert.deepEqual(active.details["afterSecond"], [
    active.details["active"],
    active.details["future"],
  ]);
  assert.deepEqual(active.details["afterAppend"], [
    active.details["active"],
    active.details["future"],
  ]);
  assert.equal(active.details["rowCount"], 21);

  // まだ開いていないテーブルも含めて全テーブルをまたいで古い順に落とし、テーブルごとの保持期間は
  // 容量の順序に使わない
  const tables = scenarioOf(results, "capacity_retention_tables");
  assertSucceeded(tables);
  assert.ok(Number(tables.details["oldestMetrics"]) < Number(tables.details["oldestEvents"]));
  assert.deepEqual(tables.details["afterFirstEvents"], [
    tables.details["oldestEvents"],
    tables.details["newestEvents"],
  ]);
  assert.deepEqual(tables.details["afterFirstMetrics"], [tables.details["newestMetrics"]]);
  assert.deepEqual(tables.details["afterSecondEvents"], [tables.details["newestEvents"]]);
  assert.deepEqual(tables.details["afterSecondMetrics"], [tables.details["newestMetrics"]]);
  assert.equal(tables.details["remainingRows"], 45);

  // 値 transform だけのパーティションは落とさず、上限を超えたまま書き込みを受け付ける
  const value = scenarioOf(results, "capacity_retention_value");
  assertSucceeded(value);
  assert.ok(Number(value.details["initialFiles"]) >= 2);
  assert.equal(value.details["afterCommitFiles"], value.details["initialFiles"]);
  assert.equal(value.details["overLimit"], true);
  assert.equal(value.details["afterAppendFiles"], Number(value.details["initialFiles"]) + 1);
  assert.equal(value.details["rowCount"], 6);

  // 複合パーティションは、同じ時間ウィンドウの値パーティションをまとめて落とす
  const composite = scenarioOf(results, "capacity_retention_composite");
  assertSucceeded(composite);
  assert.equal(composite.details["initialFiles"], 4);
  assert.deepEqual(composite.details["afterWindows"], [composite.details["newest"]]);
  assert.equal(composite.details["afterFiles"], 2);
  assert.equal(composite.details["rowCount"], 10);

  // 時間で 2 つ、容量で 1 つのウィンドウが同じ commit で落ちる
  const time = scenarioOf(results, "capacity_retention_time");
  assertSucceeded(time);
  assert.deepEqual(time.details["afterCommit"], [time.details["active"]]);
  assert.deepEqual(time.details["afterSecondCommit"], [time.details["active"]]);
  assert.equal(time.details["rowCount"], 10);

  // 時間で落とすウィンドウだけを参照する Puffin は、容量の合計から差し引く
  const puffin = scenarioOf(results, "capacity_retention_puffin");
  assertSucceeded(puffin);
  assert.deepEqual(puffin.details["afterWindows"], [
    puffin.details["third"],
    puffin.details["active"],
  ]);
  assert.deepEqual(puffin.details["afterPuffinPaths"], []);
  assert.equal(puffin.details["rowCount"], 20);

  // 容量で落とすウィンドウだけを参照する Puffin は、容量の判定で解放する
  const puffinCapacity = scenarioOf(results, "capacity_retention_puffin_capacity");
  assertSucceeded(puffinCapacity);
  assert.deepEqual(puffinCapacity.details["afterFirst"], [
    puffinCapacity.details["second"],
    puffinCapacity.details["active"],
  ]);
  assert.deepEqual(puffinCapacity.details["afterSecond"], [
    puffinCapacity.details["second"],
    puffinCapacity.details["active"],
  ]);
  assert.deepEqual(puffinCapacity.details["afterPuffinPaths"], []);
  assert.equal(puffinCapacity.details["rowCount"], 20);

  // 共有する Puffin を 1 回だけ数えると上限以下なので、どのウィンドウも落とさない
  const puffinShared = scenarioOf(results, "capacity_retention_puffin_shared");
  assertSucceeded(puffinShared);
  assert.deepEqual(puffinShared.details["afterWindows"], puffinShared.details["initialWindows"]);
  assert.equal(puffinShared.details["rowCount"], 8);

  // 容量で落としたウィンドウを参照する過去版も失効し、古いファイルが回収される
  const history = scenarioOf(results, "capacity_retention_history");
  assertSucceeded(history);
  assert.ok(Number(history.details["compacted"]) > 0, "コンパクションが実行されていない");
  assert.equal(history.details["retainedDataFiles"], 0);
  assert.equal(history.details["parquetFiles"], 0);

  // 行リネージを持たないテーブルは容量の候補から外し、通常のテーブルだけを落とす
  const legacy = scenarioOf(results, "capacity_retention_legacy");
  assertSucceeded(legacy);
  assert.equal(legacy.details["commitError"], "");
  assert.equal(legacy.details["legacyRowCount"], 10);
  assert.equal(legacy.details["normalRowCount"], 5);
  const { legacyWindows } = legacy.details;
  assert.ok(Array.isArray(legacyWindows), "legacyWindows が配列でない");
  assert.equal(legacyWindows.length, 2);
  assert.deepEqual(legacy.details["normalWindows"], [legacy.details["secondWindow"]]);

  // JSON テーブルも容量削除の対象になる
  const json = scenarioOf(results, "capacity_retention_json");
  assertSucceeded(json);
  const { initialWindows } = json.details;
  assert.ok(Array.isArray(initialWindows), "initialWindows が配列でない");
  assert.equal(initialWindows.length, 2);
  assert.deepEqual(json.details["afterWindows"], [json.details["newest"]]);
  assert.deepEqual(json.details["statuses"], [2, 2]);

  // spec をまたいでも、終了時刻がより早い古いウィンドウから落とす
  const specEvolution = scenarioOf(results, "capacity_retention_spec_evolution");
  assertSucceeded(specEvolution);
  assert.equal(specEvolution.details["specId"], 1);
  assert.deepEqual(specEvolution.details["afterWindows"], [
    specEvolution.details["dayWindowStart"],
  ]);
  assert.deepEqual(specEvolution.details["rowIds"], [100, 101, 102, 103, 104]);

  // 未確定のセグメントが残るウィンドウを容量で落としても、次の commit で再公開しない
  const openSegment = scenarioOf(results, "capacity_retention_open_segment");
  assertSucceeded(openSegment);
  assert.equal(openSegment.details["beforeBoundaryFiles"], 1);
  assert.equal(openSegment.details["afterCommitFiles"], 0);
  assert.equal(openSegment.details["remainingRows"], 0);

  // compact() の後に commit しても、落としたウィンドウの未確定セグメントを再公開しない
  const compact = scenarioOf(results, "capacity_retention_compact");
  assertSucceeded(compact);
  assert.equal(compact.details["beforeBoundaryFiles"], 1);
  assert.equal(compact.details["afterCompactFiles"], 0);
  assert.equal(compact.details["afterCommitFiles"], 0);
  assert.equal(compact.details["remainingRows"], 0);

  // 容量で落としたウィンドウ W のデータを、未来のウィンドウ X の未確定セグメントの
  // スキーマ書き換えと compact で再公開しない
  const schemaCompact = scenarioOf(results, "capacity_retention_schema_compact");
  assertSucceeded(schemaCompact);
  assert.equal(schemaCompact.details["afterCompactFiles"], 1);
  assert.equal(schemaCompact.details["afterCommitFiles"], 1);
  assert.deepEqual(schemaCompact.details["rowIds"], [200, 201, 202, 203, 204]);

  // スキーマ変更で確定した容量で落とすウィンドウのセグメントを、compact と commit で公開しない
  const schemaRetired = scenarioOf(results, "capacity_retention_schema_retired");
  assertSucceeded(schemaRetired);
  assert.equal(schemaRetired.details["afterCompactFiles"], 1);
  assert.equal(schemaRetired.details["afterCommitFiles"], 1);
  assert.deepEqual(schemaRetired.details["rowIds"], [200, 201, 202, 203, 204]);

  // 容量で落としたウィンドウの開いているセグメントをスキーマ書き換えで公開しない
  const schemaRewrite = scenarioOf(results, "capacity_retention_schema_rewrite");
  assertSucceeded(schemaRewrite);
  assert.equal(schemaRewrite.details["afterCompactFiles"], 0);
  assert.equal(schemaRewrite.details["remainingRows"], 0);

  // 不正な値はストアを開く前に拒否する
  const config = scenarioOf(results, "capacity_retention_config");
  assertSucceeded(config);
  const { invalid } = config.details;
  assert.ok(Array.isArray(invalid), "invalid が配列でない");
  assert.equal(invalid.length, 6);
  for (const message of invalid) {
    assert.match(String(message), /invalid retention\.maxBytes/u);
    assert.match(String(message), /expected a positive safe integer/u);
  }
  assert.match(String(config.details["stringError"]), /invalid retention\.maxBytes/u);
  assert.match(String(config.details["unknownError"]), /unknown option: retention\.maxAge/u);
  const { valid } = config.details;
  if (!isRecord(valid)) {
    assert.fail("valid が対応表でない");
  }
  assert.equal(valid["maxBytes"], 1024);
  assert.equal(valid["maxAgeMs"], 30 * 24 * 3_600_000);
  assert.equal(config.details["defaultHasMaxBytes"], false);
});

test("Iceberg の JSON と削除ベクターを検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "json_variant",
      "json_shredded",
      "json_read",
      "json_shredded_restart",
      "manifest_append",
      "deletion_gc",
      "virtual_fs_precedence",
    ],
    false,
  );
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
  assert.equal(jsonShreddedRestart.details["deleted"], 1);
  // Shredding の構成を変えて開き直すと拒否し、同じ構成なら開ける
  assert.equal(jsonShreddedRestart.details["mismatch"], "SchemaMismatchError");
  assert.equal(jsonShreddedRestart.details["orderedDeleted"], 1);
  assert.equal(jsonShreddedRestart.details["orderMismatch"], "SchemaMismatchError");
  assert.equal(jsonShreddedRestart.details["boundaryMismatch"], "SchemaMismatchError");
  assert.equal(jsonShreddedRestart.details["typeMismatch"], "SchemaMismatchError");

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
});

test("初回の commit までに保持期限を過ぎた取り込みウィンドウは公開しない", async ({ page }) => {
  const results = await runScenarios(page, ["expiry_before_first_commit"], false);
  const result = scenarioOf(results, "expiry_before_first_commit");
  assertSucceeded(result);
  // 10 時台の行はすでに期限切れであり、最初の公開版から 12 時台の行だけが見える。
  assert.deepEqual(result.details, {
    rows: [{ id: 2 }],
    fileCount: 1,
    windows: [12 * 3_600_000],
    version: 1,
    droppedRows: 0,
  });
});

test("初回の公開時に全件が期限切れでも、空のテーブルを公開する", async ({ page }) => {
  const results = await runScenarios(page, ["expiry_before_first_commit_all"], false);
  const result = scenarioOf(results, "expiry_before_first_commit_all");
  assertSucceeded(result);
  assert.deepEqual(result.details, {
    tables: ["events"],
    rows: [],
    fileCount: 0,
    version: 1,
    droppedRows: 0,
  });
});

test("配置履歴を証明できないテーブルは、確認するまで自動回収しない", async ({ page }) => {
  const results = await runScenarios(page, ["unverified_partition_history"], false);
  const result = scenarioOf(results, "unverified_partition_history");
  assertSucceeded(result);
  const ten = 10 * 3_600_000;
  assert.deepEqual(result.details, {
    before: { rows: [{ id: 1 }], fileCount: 1, windows: [ten] },
    whileUnverified: { rows: [{ id: 1 }], fileCount: 1, windows: [ten] },
    afterConfirm: { rows: [], fileCount: 0, windows: [] },
    startupSegments: 0,
  });
});

test("初回の公開前でも、保存した spec 履歴と異なる再登録を拒否する", async ({ page }) => {
  const results = await runScenarios(page, ["partition_history_mismatch"], false);
  const result = scenarioOf(results, "partition_history_mismatch");
  assertSucceeded(result);
  assert.deepEqual(result.details, { errorName: "PartitionSpecMismatchError" });
});

test("暗号化コピーでも、未検証の配置履歴の記録を引き継ぐ", async ({ page }) => {
  const results = await runScenarios(page, ["copy_unverified_history"], false);
  const result = scenarioOf(results, "copy_unverified_history");
  assertSucceeded(result);
  assert.deepEqual(result.details, { unverified: ["events"] });
});

test("容量削除後に時計が戻って再起動しても、同じ時間帯の別の地域への追記を公開できる", async ({
  page,
}) => {
  const names = ["capacity_restart_clock_rollback", "capacity_restart_clock_rollback_delayed"];
  const results = await runScenarios(page, names, false);
  const ten = 10 * 3_600_000;
  for (const name of names) {
    const result = scenarioOf(results, name);
    assertSucceeded(result);
    // 再起動後の初回 commit が 10:30 でも 11:30 でも、新しい行の取り込みは 10 時台である。
    // 11 時台のエンジンを使い続けて別の時間帯に書き込むと、退役記録との衝突を検証できない。
    assert.deepEqual(
      result.details,
      {
        beforeCompact: { rows: [{ id: 1, region: "east" }], fileCount: 1, windows: [ten] },
        afterCompact: { rows: [], fileCount: 0, windows: [] },
        retiredAfterCompact: [{ table: "events", specId: 0, startMs: ten }],
        retiredAfterReopen: [],
        afterRestart: { rows: [{ id: 2, region: "west" }], fileCount: 1, windows: [ten] },
        afterRestartCompact:
          name === "capacity_restart_clock_rollback"
            ? { rows: [{ id: 2, region: "west" }], fileCount: 1, windows: [ten] }
            : { rows: [], fileCount: 0, windows: [] },
        droppedRows: 0,
      },
      name,
    );
  }
});

test("発生日や地域が異なる行も、削除とコンパクションの後は取り込んだ時間帯ごとに期限切れになる", async ({
  page,
}) => {
  const results = await runScenarios(page, ["late_event_retention"], false);
  const result = scenarioOf(results, "late_event_retention");
  assertSucceeded(result);
  const { details } = result;
  assert.equal(details["deleted"], 1);
  assert.deepEqual(details["compacted"], { compacted: 1, replaced: 2 });

  // 発生時刻 (マイクロ秒) と UTC の発生日 (エポック日数) を bigint のまま比較する。
  // read() は NULL でもキーを持ち、その値は undefined になる。
  const rows = [
    { id: 1, event_at: 1n, event_day: 0n, region: "east" },
    { id: 2, event_at: 2n, event_day: 0n, region: "east" },
    { id: 3, event_at: 1n, event_day: 0n, region: "west" },
    { id: 4, event_at: 86_400_000_000n, event_day: 1n, region: "east" },
    { id: 5, event_at: 172_800_000_000n, event_day: 2n, region: "east" },
    { id: 6, event_at: undefined, event_day: undefined, region: "east" },
    { id: 7, event_at: 3n, event_day: 0n, region: "east" },
    { id: 8, event_at: 1n, event_day: 0n, region: "east" },
  ];
  const retained = rows.filter(({ id }) => id !== 2);
  for (const [name, fileCount, expected] of [
    ["beforeDelete", 7, rows],
    ["afterDelete", 7, retained],
    ["afterCompact", 6, retained],
    ["beforeExpiry", 6, retained],
    ["firstExpired", 1, rows.slice(-1)],
    ["allExpired", 0, []],
  ] as const) {
    const stage = details[name];
    assert.ok(isRecord(stage), name);
    assert.equal(stage["fileCount"], fileCount, name);
    // 削除、統合、期限切れでは新しい行 ID を消費せず、空になっても next-row-id は 8 のまま。
    assert.equal(stage["nextRowId"], 8, name);
    assert.deepEqual(stage["read"], expected, `${name}: 読み取り`);
    // 0 行になっても SQL が返すカラム名、順序、型は変わらない。
    assert.deepEqual(
      stage["sqlColumns"],
      [
        ["id", "int32"],
        ["event_at", "timestamptz"],
        ["event_day", "int64"],
        ["region", "string"],
      ],
      `${name}: SQL のカラム`,
    );
    // SQL の有効フラグが 0 の値と、DuckDB が返す null を照合する。
    // oxlint-disable-next-line unicorn/no-null -- NULL が undefined でなく null であることを確かめる
    const sqlNull = null;
    const sqlRows = [];
    const duckRows = [];
    for (const row of expected) {
      const sqlRow = {
        ...row,
        event_at: row.event_at ?? sqlNull,
        event_day: row.event_day ?? sqlNull,
      };
      sqlRows.push(sqlRow);
      duckRows.push({ ...sqlRow, event_type: "TIMESTAMP WITH TIME ZONE" });
    }
    assert.deepEqual(stage["sql"], sqlRows, `${name}: SQL`);
    assert.deepEqual(stage["duck"], duckRows, `${name}: DuckDB`);
  }
  // 取り込みウィンドウ、発生日、地域が一致した 2 ファイルだけがまとまる。
  // 削除した id 2 の物理位置は 0 から 1 に変わるが、上の読み取りではどちらも現れない。
  const { beforeDelete, afterDelete, afterCompact } = details;
  assert.ok(isRecord(beforeDelete));
  assert.ok(isRecord(afterDelete));
  assert.ok(isRecord(afterCompact));
  const hourMs = 3_600_000;
  const ten = (24 + 10) * hourMs;
  const otherFiles = [
    { start: ten, dataSequenceNumber: 1, ids: [3] },
    { start: ten, dataSequenceNumber: 1, ids: [4] },
    { start: ten, dataSequenceNumber: 1, ids: [5] },
    { start: ten, dataSequenceNumber: 1, ids: [6] },
    { start: ten + hourMs, dataSequenceNumber: 3, ids: [8] },
  ];
  assert.deepEqual(afterDelete["files"], [
    { start: ten, dataSequenceNumber: 1, ids: [1] },
    { start: ten, dataSequenceNumber: 2, ids: [2, 7] },
    ...otherFiles,
  ]);
  assert.deepEqual(afterCompact["files"], [
    { start: ten, dataSequenceNumber: 5, ids: [1, 2, 7] },
    ...otherFiles,
  ]);
  // 統合でファイルの連番は変わるが、削除された行も含めて各行の ID と最終更新連番は変わらない。
  const lineage = recordsOf(afterDelete["lineage"]);
  assert.deepEqual(
    lineage.map((row) => row["id"]),
    [1, 2, 3, 4, 5, 6, 7, 8],
  );
  assert.deepEqual(
    lineage.map((row) => row["sequence"]),
    [1n, 2n, 1n, 1n, 1n, 1n, 2n, 3n],
  );
  assert.deepEqual(
    new Set(lineage.map((row) => row["rowId"])),
    new Set([0n, 1n, 2n, 3n, 4n, 5n, 6n, 7n]),
  );
  // 削除そのものが、残る行の行 ID と最終更新連番を変えていないことを確認する。
  assert.deepEqual(recordsOf(beforeDelete["lineage"]), lineage);
  assert.deepEqual(afterCompact["lineage"], lineage);
});

test("Iceberg のパーティションと変換を検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "format_gaps",
      "identity_partition",
      "string_identity_partition",
      "value_transforms",
      "composite_partition",
    ],
    false,
  );
  const format = scenarioOf(results, "format_gaps");
  assertSucceeded(format);
  assert.equal(format.details["partitionFields"], 1);
  assert.equal(format.details["partitionFieldName"], "_ake_partition_1000");
  assert.equal(format.details["partitionTransform"], "hour");
  assert.equal(format.details["partitionSourceId"], 4);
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
  // 作成時にユーザーカラムの次の ID をパーティション用のカラムに割り当てる
  assert.deepEqual(format.details["fieldIds"], [1, 2, 3, 4]);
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
    name: "_ake_partition_1000",
    transform: "identity",
    sourceId: 2,
    fieldId: 1000,
    names: ["_ake_partition_1000"],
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
  assert.equal(stat?.["name"], "_ake_partition_1000");
  // ソースのカラムも identity transform の元になった kind になる
  assert.match(String(stat?.["source"]), /kind/u);
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(identity.details["reopenedCount"], 4);
  assert.equal(identity.details["mismatchError"], "PartitionSpecMismatchError");
  // 値だけで分けたパーティションは期限切れにならないため、保持期間を短くしても開き直しや作成ができる
  assert.equal(identity.details["retentionOpenError"], "none");
  assert.equal(identity.details["retentionTableError"], "none");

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
    name: "_ake_partition_1000",
    transform: "identity",
    sourceId: 2,
    fieldId: 1000,
    names: ["_ake_partition_1000"],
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
  assert.equal(stringStat?.["name"], "_ake_partition_1000");
  assert.match(String(stringStat?.["source"]), /kind/u);
  // 境界は UTF-8 のバイト列であり、空文字列から あ までを覆う
  assert.equal(String(stringStat?.["lower"]), "");
  assert.equal(String(stringStat?.["upper"]), "あ");
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(stringIdentity.details["reopenedCount"], 4);
  assert.equal(stringIdentity.details["mismatchError"], "PartitionSpecMismatchError");
  // String の identity transform のパーティションも、時間では期限切れにならない
  assert.equal(stringIdentity.details["retentionOpenError"], "none");

  const valueTransforms = scenarioOf(results, "value_transforms");
  assertSucceeded(valueTransforms);
  const valueFileCounts = valueTransforms.details["dataFiles"];
  assert.deepEqual(valueFileCounts, {
    bucket_events: 4,
    identity_events: 2,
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
  const int64IdentityPaths = valuePaths["identity_events"];
  if (!isStringArray(int64IdentityPaths)) {
    assert.fail("identity_events の paths が文字列の配列ではない");
  }
  for (const path of int64IdentityPaths) {
    assert.match(
      path,
      /^tables\/identity_events\/p\/i64_[0-9a-f]{16}\/000000\.parquet$/u,
      `Int64 の identity transform のパスではない: path=${path}`,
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
    name: "_ake_partition_1000",
    transform: "bucket[16]",
    sourceId: 2,
    fieldId: 1000,
    names: ["_ake_partition_1000"],
    transforms: ["bucket[16]"],
    fieldIds: [1000],
  });
  assert.deepEqual(valueSpecs["identity_events"], {
    fields: 1,
    name: "_ake_partition_1000",
    transform: "identity",
    sourceId: 2,
    fieldId: 1000,
    names: ["_ake_partition_1000"],
    transforms: ["identity"],
    fieldIds: [1000],
  });
  assert.deepEqual(valueSpecs["void_events"], {
    fields: 1,
    name: "_ake_partition_1000",
    transform: "void",
    sourceId: 2,
    fieldId: 1000,
    names: ["_ake_partition_1000"],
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
  assert.deepEqual(valueKinds["identity_events"], [
    ["-1", 1],
    ["1", 2],
  ]);
  assert.deepEqual(valueKinds["void_events"], [
    ["-5", 1],
    ["0", 1],
    ["7", 1],
  ]);
  assert.deepEqual(valueTransforms.details["duckCounts"], {
    bucket_events: 5,
    identity_events: 3,
    void_events: 3,
  });

  // iceberg_partition_stats() も transform とソースのカラムを返す
  const valueStatsErrors = valueTransforms.details["partitionStatsErrors"];
  if (!isRecord(valueStatsErrors)) {
    assert.fail("value_transforms の partitionStatsErrors が対応表ではない");
  }
  for (const table of ["bucket_events", "identity_events", "void_events"]) {
    assert.equal(valueStatsErrors[table], "", `統計の取得に失敗した: table=${table}`);
  }
  const valueStats = valueTransforms.details["partitionStats"];
  if (!isRecord(valueStats)) {
    assert.fail("value_transforms の partitionStats が対応表ではない");
  }
  for (const [table, name, transform] of [
    ["bucket_events", "_ake_partition_1000", "bucket[16]"],
    ["identity_events", "_ake_partition_1000", "identity"],
    ["void_events", "_ake_partition_1000", "void"],
  ] as const) {
    const stats = recordsOf(valueStats[table]);
    assert.equal(stats.length, 1, `統計の行数が違う: table=${table}`);
    const [valueStat] = stats;
    assert.equal(valueStat?.["transform"], transform);
    assert.equal(valueStat?.["name"], name);
    assert.match(String(valueStat?.["source"]), /kind/u);
  }

  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(valueTransforms.details["reopenedCount"], 11);
  assert.equal(valueTransforms.details["mismatchError"], "PartitionSpecMismatchError");
  // 値だけで分けたパーティションは期限切れにならないため、保持期間を短くしても開き直しや作成ができる
  assert.equal(valueTransforms.details["retentionOpenError"], "none");
  const { retentionErrors } = valueTransforms.details;
  assert.ok(Array.isArray(retentionErrors));
  assert.equal(retentionErrors.length, 3);
  for (const message of retentionErrors) {
    assert.equal(String(message), "none");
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
  assert.deepEqual(compositeSpec["names"], ["_ake_partition_1000", "_ake_partition_1001"]);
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
  assert.equal(compositeStats[1]?.["name"], "_ake_partition_1001");
  assert.match(String(compositeStats[1]?.["source"]), /kind/u);
  // 開き直しても同じ指定なら使え、変えた指定は拒否する
  assert.equal(composite.details["reopenedCount"], 3);
  assert.equal(composite.details["mismatchError"], "PartitionSpecMismatchError");
});

test("Iceberg のパーティション進化と JSON パーティションを検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "partition_evolution",
      "empty_schema_evolution",
      "unpublished_schema_evolution",
      "json_partition",
      "json_registration_mismatch",
    ],
    false,
  );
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

  // データファイルが 0 件のままスキーマを広げても、commit できる
  const emptySchema = scenarioOf(results, "empty_schema_evolution");
  assertSucceeded(emptySchema);
  assert.equal(emptySchema.details["commitError"], "");
  // 保持期間でデータを外した版は、データファイルが 0 件である
  assert.equal(emptySchema.details["beforeRows"], 0);
  // 履歴の自動削除が無効でも、期限切れの行を含む直前の版は開けない
  assert.equal(emptySchema.details["previousExpired"], true);
  assert.equal(emptySchema.details["extendedAfterInitial"], 1);
  assert.equal(emptySchema.details["count"], 2);
  assert.deepEqual(emptySchema.details["regions"], ["osa", "tyo"]);
  assert.equal(emptySchema.details["finalAfterExtended"], 1);
  // 2 行は同じ時間パーティションに入るため、データファイルは 1 つになる
  assert.equal(emptySchema.details["dataFiles"], 1);
  assert.ok(Number(emptySchema.details["schemaCount"]) >= 2, "スキーマの履歴が増えていない");

  // データファイルが 0 件の版に、commit せずに追記してからスキーマを広げても、旧スキーマの
  // ファイルを新しいスキーマの metadata.json に載せない
  const unpublishedSchema = scenarioOf(results, "unpublished_schema_evolution");
  assertSucceeded(unpublishedSchema);
  assert.equal(unpublishedSchema.details["commitError"], "");
  assert.equal(unpublishedSchema.details["emptyRows"], 0);
  // スキーマの変更と追記は、1 つの版にまとまる
  assert.equal(unpublishedSchema.details["extendedAfterEmpty"], 1);
  assert.equal(unpublishedSchema.details["count"], 2);
  assert.deepEqual(unpublishedSchema.details["ids"], [2, 3]);
  assert.equal(unpublishedSchema.details["dataFiles"], 1);
  // 新しく追加したカラムは、書き直した行では NULL になる
  assert.deepEqual(unpublishedSchema.details["notes"], [undefined, undefined]);
  assert.equal(unpublishedSchema.details["duckCount"], 2);
  assert.ok(Number(unpublishedSchema.details["schemaCount"]) >= 2, "スキーマの履歴が増えていない");

  // JSON テーブルのパーティションも、エンジンと metadata の両方へ day で渡る
  const jsonPartition = scenarioOf(results, "json_partition");
  assertSucceeded(jsonPartition);
  assert.equal(jsonPartition.details["transform"], "day");
  assert.equal(jsonPartition.details["dayAligned"], true);
  assert.match(
    String(jsonPartition.details["valuePartitionError"]),
    /json tables|value partition/u,
  );
  assert.equal(jsonPartition.details["reopenedCount"], 2);
  assert.equal(jsonPartition.details["mismatchError"], "PartitionSpecMismatchError");

  // commit 前の JSON テーブルのスキーマ変更も、partition spec の不一致より先に
  // スキーマの不一致として返す
  const jsonRegistrationMismatch = scenarioOf(results, "json_registration_mismatch");
  assertSucceeded(jsonRegistrationMismatch);
  assert.equal(
    jsonRegistrationMismatch.details["schemaMismatch"],
    "SchemaMismatchError",
    `commit 前の JSON スキーマの変更が SchemaMismatchError になっていない: ${JSON.stringify(jsonRegistrationMismatch.details)}`,
  );
  assert.equal(
    jsonRegistrationMismatch.details["schemaAndPartitionMismatch"],
    "SchemaMismatchError",
    `スキーマと partition spec を同時に変えたときに、スキーマの不一致が優先されていない: ${JSON.stringify(jsonRegistrationMismatch.details)}`,
  );
  assert.equal(
    jsonRegistrationMismatch.details["payloadMismatch"],
    "SchemaMismatchError",
    `commit 前の JSON テーブルの payload の変更が SchemaMismatchError になっていない: ${JSON.stringify(jsonRegistrationMismatch.details)}`,
  );
  assert.equal(
    jsonRegistrationMismatch.details["shreddedMismatch"],
    "SchemaMismatchError",
    `commit 前の JSON テーブルの Shredding の変更が SchemaMismatchError になっていない: ${JSON.stringify(jsonRegistrationMismatch.details)}`,
  );
  assert.equal(
    jsonRegistrationMismatch.details["count"],
    2,
    `拒否の後に正しい登録で commit と read ができていない: ${JSON.stringify(jsonRegistrationMismatch.details)}`,
  );
});

test("Iceberg の登録と保持の境界を検証する", async ({ page }) => {
  const results = await runScenarios(
    page,
    [
      "prototype_column",
      "table_kind_mismatch",
      "committed_table_kind_mismatch",
      "store_table_kind_mismatch",
      "retention_partition_unit",
      "table_retention",
      "null_partition",
    ],
    false,
  );
  // __proto__ と同名のカラムも、行の組み立てで自身のプロパティになる
  const prototypeColumn = scenarioOf(results, "prototype_column");
  assertSucceeded(prototypeColumn);
  assert.equal(prototypeColumn.details["count"], 2);
  assert.equal(
    prototypeColumn.details["normalPrototype"],
    true,
    `行のプロトタイプが差し替えられている: ${JSON.stringify(prototypeColumn.details)}`,
  );
  assert.deepEqual(
    prototypeColumn.details["ownProtos"],
    [true, true],
    `__proto__ が自身のプロパティになっていない: ${JSON.stringify(prototypeColumn.details)}`,
  );
  assert.deepEqual(
    prototypeColumn.details["protoValues"],
    ["first", "second"],
    `__proto__ の値が読めていない: ${JSON.stringify(prototypeColumn.details)}`,
  );
  // スプレッド、Object.keys、JSON 化でも、__proto__ のカラムは失われない
  assert.deepEqual(
    prototypeColumn.details["keys"],
    [
      ["id", "__proto__", "toString", "constructor"],
      ["id", "__proto__", "toString", "constructor"],
    ],
    `Object.keys に __proto__ が出ていない: ${JSON.stringify(prototypeColumn.details)}`,
  );
  assert.deepEqual(
    prototypeColumn.details["spreadProtos"],
    ["first", "second"],
    `スプレッドで __proto__ が失われている: ${JSON.stringify(prototypeColumn.details)}`,
  );
  assert.deepEqual(
    prototypeColumn.details["jsonProtos"],
    ["first", "second"],
    `JSON 化で __proto__ が失われている: ${JSON.stringify(prototypeColumn.details)}`,
  );
  // Object.prototype のメソッドと同名のカラムも、自身のプロパティとして値を読める
  assert.deepEqual(
    prototypeColumn.details["stringValues"],
    ["t1", "t2"],
    `toString の値が読めていない: ${JSON.stringify(prototypeColumn.details)}`,
  );
  assert.deepEqual(
    prototypeColumn.details["constructorValues"],
    ["c1", "c2"],
    `constructor の値が読めていない: ${JSON.stringify(prototypeColumn.details)}`,
  );

  // 同じ名前を別の種別で登録しようとすると、型付きのエラーになり、エンジンは変わらない
  const tableKind = scenarioOf(results, "table_kind_mismatch");
  assertSucceeded(tableKind);
  assert.equal(
    tableKind.details["scalarThenJson"],
    "TableKindMismatchError",
    `スカラーから JSON への登録が TableKindMismatchError になっていない: ${JSON.stringify(tableKind.details)}`,
  );
  assert.equal(
    tableKind.details["jsonThenScalar"],
    "TableKindMismatchError",
    `JSON からスカラーへの登録が TableKindMismatchError になっていない: ${JSON.stringify(tableKind.details)}`,
  );
  assert.equal(
    tableKind.details["scalarCount"],
    1,
    `種別の衝突を拒否した後に、スカラーカラムのテーブルを読めない: ${JSON.stringify(tableKind.details)}`,
  );
  assert.equal(
    tableKind.details["jsonCount"],
    1,
    `種別の衝突を拒否した後に、JSON テーブルを読めない: ${JSON.stringify(tableKind.details)}`,
  );

  // commit 済みのテーブルを、エンジンに登録の無いタブから別の種別で登録しようとしても、
  // カタログの metadata.json から判定した種別の不一致として拒否する
  const committedTableKind = scenarioOf(results, "committed_table_kind_mismatch");
  assertSucceeded(committedTableKind);
  assert.equal(
    committedTableKind.details["scalarThenJson"],
    "TableKindMismatchError",
    `commit 済みのスカラーカラムのテーブルを JSON テーブルとして登録できてしまう: ${JSON.stringify(committedTableKind.details)}`,
  );
  assert.equal(
    committedTableKind.details["jsonThenScalar"],
    "TableKindMismatchError",
    `commit 済みの JSON テーブルをスカラーカラムのテーブルとして登録できてしまう: ${JSON.stringify(committedTableKind.details)}`,
  );
  assert.equal(
    committedTableKind.details["scalarCount"],
    1,
    `拒否の後に、元の種別で登録してスカラーカラムのテーブルを読めない: ${JSON.stringify(committedTableKind.details)}`,
  );
  assert.equal(
    committedTableKind.details["jsonCount"],
    1,
    `拒否の後に、元の種別で登録して JSON テーブルを読めない: ${JSON.stringify(committedTableKind.details)}`,
  );
  // 拒否と登録し直しの間で、カタログの版が増えていない
  assert.equal(
    committedTableKind.details["scalarVersionsAfter"],
    committedTableKind.details["scalarVersionsBefore"],
    `種別の衝突を拒否したときに、スカラーカラムのテーブルのカタログが変更されている: ${JSON.stringify(committedTableKind.details)}`,
  );
  assert.equal(
    committedTableKind.details["jsonVersionsAfter"],
    committedTableKind.details["jsonVersionsBefore"],
    `種別の衝突を拒否したときに、JSON テーブルのカタログが変更されている: ${JSON.stringify(committedTableKind.details)}`,
  );

  // 低レベル Store でも、同じタブの種別の衝突は型付きのエラーになる
  const storeTableKind = scenarioOf(results, "store_table_kind_mismatch");
  assertSucceeded(storeTableKind);
  assert.equal(
    storeTableKind.details["errorName"],
    "StoreTableKindMismatchError",
    `低レベル Store の種別の衝突が StoreTableKindMismatchError になっていない: ${JSON.stringify(storeTableKind.details)}`,
  );
  assert.equal(
    storeTableKind.details["typed"],
    true,
    `低レベル Store の種別の衝突を判別できない: ${JSON.stringify(storeTableKind.details)}`,
  );
  assert.equal(
    storeTableKind.details["committed"],
    true,
    `種別の衝突を拒否した後に、同じ種別で commit できていない: ${JSON.stringify(storeTableKind.details)}`,
  );

  // 保持期間が時間 transform の幅より短いテーブルは、公開 API が拒否する
  const retentionUnit = scenarioOf(results, "retention_partition_unit");
  assertSucceeded(retentionUnit);
  const unitErrors = retentionUnit.details["errors"];
  if (!isRecord(unitErrors)) {
    assert.fail("retention_partition_unit の errors が対応表ではない");
  }
  for (const key of ["default", "hour", "day", "json", "jsonTable"]) {
    assert.match(
      String(unitErrors[key]),
      /retention is shorter than the partition unit/u,
      `保持期間の検証が効いていない: key=${key}, error=${String(unitErrors[key])}`,
    );
  }
  assert.match(String(unitErrors["limit"]), /at most retention\.maxAgeMs/u);
  assert.match(String(unitErrors["snapshot"]), /snapshot of this store is open/u);
  assert.equal(retentionUnit.details["boundaryError"], "");
  assert.match(
    String(retentionUnit.details["alterError"]),
    /retention is shorter than the partition unit/u,
  );

  // 解除したテーブルのデータは残り、期間を短くした JSON テーブルだけが期限切れになる
  const tableRetention = scenarioOf(results, "table_retention");
  assertSucceeded(tableRetention);
  assert.match(String(tableRetention.details["schemaError"]), /schema does not match/u);
  assert.match(String(tableRetention.details["tableMaxBytesError"]), /retention\.maxBytes/u);
  assert.match(String(tableRetention.details["limitError"]), /at most retention\.maxAgeMs/u);
  assert.equal(tableRetention.details["candidates"], 1);
  assert.equal(tableRetention.details["events"], 1);
  assert.equal(tableRetention.details["logs"], 0);

  const nullPartition = scenarioOf(results, "null_partition");
  assertSucceeded(nullPartition);
  // transform の結果のパーティションごとと、NULL パーティションにデータファイルができる
  assert.deepEqual(nullPartition.details["dataFiles"], {
    null_identity_events: 3,
    null_bucket_events: 2,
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
  assert.deepEqual(nullKinds["null_string_events"], [
    ["", 1],
    ["a", 1],
    ["null", 2],
  ]);
  assert.deepEqual(nullPartition.details["duckCounts"], {
    null_identity_events: 5,
    null_bucket_events: 4,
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
    ["null_identity_events", "_ake_partition_1000", "identity"],
    ["null_bucket_events", "_ake_partition_1000", "bucket[16]"],
    ["null_string_events", "_ake_partition_1000", "identity"],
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
  assert.equal(nullPartition.details["reopenedCount"], 13);
});

test("Iceberg の性能シナリオを検証する", async ({ page, browserName }) => {
  test.skip(browserName !== "chromium", "性能シナリオは Chromium でだけ実行する");

  const results = await runScenarios(page, ["large_events", "large_random"], true);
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

test("2 つ目のタブが違う容量の上限を明示すると拒否される", async ({ page }) => {
  const directory = `iceberg-capacity-tabs-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    assert.equal(
      await page.evaluate(
        (name) => window.icebergExperiment.openIcebergWithRetention(name, 1024),
        directory,
      ),
      "none",
    );
    // 異なる値と省略は、どちらも別の設定として拒否する
    const different = await second.evaluate(
      (name) => window.icebergExperiment.openIcebergWithRetention(name, 2048),
      directory,
    );
    assert.match(different, /store is already open with different iceberg settings/u);
    const omitted = await second.evaluate(
      (name) => window.icebergExperiment.openIcebergWithRetention(name),
      directory,
    );
    assert.match(omitted, /store is already open with different iceberg settings/u);
    // 同じ値なら、2 つ目のタブからも開ける
    assert.equal(
      await second.evaluate(
        (name) => window.icebergExperiment.openIcebergWithRetention(name, 1024),
        directory,
      ),
      "none",
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergWithRetention())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergWithRetention()).catch(() => {});
    await second
      .evaluate((name) => window.icebergExperiment.destroyIcebergWithRetention(name), directory)
      .catch(() => {});
    await second.close();
  }
});

test("別のタブが容量で落としたウィンドウを、このタブの commit が再公開しない", async ({ page }) => {
  const directory = `iceberg-capacity-cross-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  let second: Page | undefined;
  try {
    await page.evaluate((name) => window.icebergExperiment.openCapacityShared(name), directory);
    await page.evaluate(() => window.icebergExperiment.appendCapacitySharedCommitted());
    await page.evaluate(() => {
      window.icebergExperiment.appendCapacitySharedOpen();
    });
    // 保守用の時計だけを境界の先へ進め、1 つ目のタブが compact() でウィンドウを落とす
    await page.evaluate(
      (ms) => window.icebergExperiment.advanceCapacitySharedClock(ms),
      CAPACITY_BOUNDARY_MARGIN_MS + 500,
    );
    await page.evaluate(() => window.icebergExperiment.compactCapacityShared());
    // 1 つ目のタブの compact() が実際にウィンドウを落としたことを確かめる
    assert.equal(
      await page.evaluate((name) => window.icebergExperiment.capacityFilesShared(name), directory),
      0,
    );
    second = await page.context().newPage();
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // 2 つ目のタブは、1 つ目のタブが落としたウィンドウを記憶していない。
    // commit() が未確定のセグメントを確定させても、再公開してはならない
    await second.evaluate((name) => window.icebergExperiment.openCapacityShared(name), directory);
    await second.evaluate(() => window.icebergExperiment.commitCapacityShared());
    assert.equal(await second.evaluate(() => window.icebergExperiment.readCapacityShared()), 0);
    assert.equal(
      await second.evaluate(
        (name) => window.icebergExperiment.capacityFilesShared(name),
        directory,
      ),
      0,
    );
  } finally {
    if (second !== undefined) {
      await second.evaluate(() => window.icebergExperiment.closeCapacityShared()).catch(() => {});
      await second.close();
    }
    await page.evaluate(() => window.icebergExperiment.closeCapacityShared()).catch(() => {});
    await page
      .evaluate((name) => window.icebergExperiment.destroyCapacityShared(name), directory)
      .catch(() => {});
  }
});

test("別のタブが partition spec を変えても、こちらの commit は失敗しない", async ({ page }) => {
  // 同じディレクトリを 2 つのタブで開く。エンジンは共有されるが、登録している spec の履歴は
  // タブごとにメモリへ持つため、commit の前にカタログから読み直さないと、古い履歴のまま
  // 新しい spec のパスを説明できず、commit が永久に失敗する
  const directory = `iceberg-shared-partition-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // 1 つ目のタブが先にテーブルを作り、公開する
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    // 2 つ目のタブは、公開済みのテーブルを hour の spec として登録する
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが spec を identity へ変えて公開する
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブは、古い spec の履歴しか持っていないが、カタログから読み直して commit できる
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    const secondVersion = await second.evaluate(() =>
      window.icebergExperiment.commitIcebergShared(),
    );
    assert.equal(secondVersion, 3);
    // 古い spec と新しい spec の行が、どちらのタブからも読める
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);

    // 1 つ目のタブも、さらに追加して公開できる
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 4);
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 4);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("spec を A→B→A と戻した commit が現在の spec を公開し、開き直しても一致する", async ({
  page,
}) => {
  // 履歴の長さが同じまま現在の spec だけが戻る場合、カタログの現在の spec を優先すると、
  // メモリ上の現在の spec が commit で公開されず、metadata.json の default-spec-id と、
  // エンジンが新しい行に使う spec が食い違う
  const directory = `iceberg-switch-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.partitionSwitchRoundTrip(name),
    directory,
  );
  // B から A へ戻した現在の spec (0) が、commit で公開される
  assert.equal(result["returnedSpecId"], 0);
  assert.equal(result["defaultSpecId"], 0);
  assert.equal(result["specCount"], 2);
  // 開き直しても default-spec-id は A のままで、すべての行を読める
  const { reopened } = result;
  if (!isRecord(reopened)) {
    assert.fail("開き直したカタログの状態が対応表ではない");
  }
  assert.equal(reopened["defaultSpecId"], 0);
  assert.equal(reopened["specCount"], 2);
  assert.equal(result["count"], 3);
});

test("2 つのタブが spec を変えても、公開しない孤立した spec を残さない", async ({ page }) => {
  const directory = `iceberg-orphan-spec-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // 両方のタブが、同じ履歴 (hour) でテーブルを登録する
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブがデータを公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);

    // 1 つ目のタブが spec を変えるが、まだ公開しない
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );

    // 2 つ目のタブは古い履歴しか持たない。ここでエンジンを変更すると、このタブが公開しない
    // spec がエンジンに残り、以後のどのタブの commit も失敗する
    const rejection = await second.evaluate(async () => {
      try {
        await window.icebergExperiment.alterIcebergShared({ transform: "day" });
        return "none";
      } catch (error) {
        return error instanceof Error ? error.name : String(error);
      }
    });
    assert.equal(rejection, "PartitionSpecMismatchError");

    // 1 つ目のタブは、失敗した要求の影響を受けずに公開できる
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブも、公開された履歴を取り込めば、もう一度 spec を変えられる
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ transform: "day" }),
      ),
      2,
    );
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);

    // 古い spec と新しい spec の行が、どちらのタブからも読める
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);
    const state = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(state["defaultSpecId"], 2);
    assert.equal(state["specCount"], 3);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("別のタブが spec を公開した後も、deleteWhere と compact が古い履歴で失敗しない", async ({
  page,
}) => {
  const directory = `iceberg-shared-refresh-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが、同じ時間パーティションに 2 つのセグメントを公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 1 つ目のタブが spec を identity へ変え、1 つのセグメントを公開する
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);

    // 2 つ目のタブは古い履歴しか持たないが、deleteWhere は公開の前に履歴を読み直す
    assert.equal(await second.evaluate(() => window.icebergExperiment.deleteIcebergShared(1)), 1);
    const afterDelete = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(afterDelete["defaultSpecId"], 1);
    assert.equal(afterDelete["specCount"], 2);

    // 1 つ目のタブが、さらに別の spec を公開する
    assert.equal(
      await page.evaluate(() => window.icebergExperiment.alterIcebergShared({ transform: "day" })),
      2,
    );
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 5);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 6);

    // 2 つ目のタブは、古い履歴のままだと新しい spec のファイルを説明できない。公開の前に
    // 履歴を読み直すため、コンパクションは成功する
    const compacted = await second.evaluate(() => window.icebergExperiment.compactIcebergShared());
    assert.ok(
      compacted.compacted >= 1,
      `コンパクションが行われていない: ${JSON.stringify(compacted)}`,
    );
    const state = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(state["defaultSpecId"], 2);
    assert.equal(state["specCount"], 3);
    // 削除した 1 行を除いて、すべての行をどちらのタブからも読める
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 4);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 4);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("別のタブがカラム追加後にそのカラムで spec を公開しても、こちらの commit は失敗しない", async ({
  page,
}) => {
  const directory = `iceberg-schema-evolve-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが最初の版を公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);

    // 1 つ目のタブが末尾へカラムを追加し、そのカラムで spec を公開する
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "note", transform: "identity" }),
      ),
      1,
    );
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブは古いスキーマのままである。commit の前にカタログの現在のスキーマを
    // 取り込まないと、追加したカラムで作られた spec を恒久的に拒否してしまう
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 1);

    // 2 つ目のタブも、取り込んだスキーマのまま spec を戻して公開できる
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ transform: "hour" }),
      ),
      0,
    );
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);
    const state = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(state["defaultSpecId"], 0);
    assert.equal(state["specCount"], 2);
    assert.deepEqual(state["fieldIds"], EXTENDED_FIELD_IDS);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 1);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("別のタブがスキーマを広げた未公開の状態では、このタブは旧スキーマで取得し直せない", async ({
  page,
}) => {
  const directory = `shared-unpublished-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    // 別のタブが共有エンジンのスキーマだけを広げ、まだ公開していない
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    // このタブのローカル定義は旧スキーマのままだが、共有エンジンの登録と合わないため
    // 旧スキーマで取得し直すと拒否される
    assert.equal(
      await page.evaluate(() => window.icebergExperiment.reopenIcebergSharedBasic()),
      "SchemaMismatchError",
    );
    // 同じタブが拡張後のスキーマを指定すれば、共有エンジンの登録と一致するため
    // 取得し直せる
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    await page.evaluate(() => {
      window.icebergExperiment.appendExtendedIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("別のタブのスキーマ取り込み後にさらに広げられると、旧スキーマで取得し直せない", async ({
  page,
}) => {
  const directory = `iceberg-shared-stale-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 2 つ目のタブは v2 を取り込み、このタブの登録は stale になる
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // その後に 1 つ目のタブが共有エンジンのスキーマだけを v3 へ広げる
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchemaFurther());
    // 2 つ目のタブは stale のまま v2 で取得し直そうとしても、共有エンジンの v3 と
    // 食い違うため拒否される
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.reopenIcebergSharedExtended()),
      "SchemaMismatchError",
    );
    // partition spec の不一致も同時にあるが、共有エンジンのスキーマ不一致を先に返す
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.reopenIcebergSharedExtendedWithPartition(),
      ),
      "SchemaMismatchError",
    );
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("stale のまま共有エンジンの partition spec だけが変わると、旧い spec で取得し直せない", async ({
  page,
}) => {
  const directory = `shared-stale-partition-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 2 つ目のタブは v2 を取り込むが、schema は一致したまま stale になる
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 1 つ目のタブが共有エンジンの partition spec だけを変える
    await page.evaluate(() => window.icebergExperiment.alterIcebergShared({ transform: "day" }));
    // 2 つ目のタブは stale のまま旧い hour の spec で取得し直そうとしても拒否される
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.reopenIcebergSharedExtended()),
      "PartitionSpecMismatchError",
    );
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("別のタブがスキーマを広げて公開しても、こちらの未公開セグメントを旧スキーマで公開しない", async ({
  page,
}) => {
  // 2 つ目のタブが旧スキーマで書いたセグメントは、まだカタログへ公開されていない。
  // 1 つ目のタブがスキーマを広げて公開するとき、そのセグメントも新しいスキーマで
  // 書き直さないと、旧スキーマの Parquet が新しいスキーマの metadata.json に載り、
  // Ake の read() がカラムを見つけられずに失敗する
  const directory = `iceberg-unpublished-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // 1 つ目のタブが最初の版を公開する
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);

    // 2 つ目のタブは旧スキーマのまま、commit せずに追記する。追記はすぐにワーカーへ送る
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    // カタログの行数はまだ 1 行である。追記した行は公開されていない
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 1);

    // 1 つ目のタブがカラムを追加して公開する。2 つ目のタブの未公開セグメントも、
    // この commit で新しいスキーマに書き直して公開する
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブは、取り込んだスキーマで新しい版を作らずに commit できる
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 追加したカラムを含めて、どちらのタブからもすべての行を読める
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
    const state = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    const { dataPaths } = state;
    assert.ok(Array.isArray(dataPaths), "dataPaths が配列ではない");
    // 書き直したファイルと、カラム追加で書き直したファイルの 2 つになる
    assert.equal(dataPaths.length, 2);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

for (const encrypted of [false, true]) {
  test(`${encrypted ? "暗号化" : "平文"} の未公開ファイルに別のタブで追加したカラムがあるときは、古い定義で公開しない`, async ({
    page,
  }) => {
    const directory = `iceberg-unpublished-field-${crypto.randomUUID()}`;
    const encryption = encrypted ? [...crypto.getRandomValues(new Uint8Array(32))] : undefined;
    const second = await page.context().newPage();
    try {
      for (const tab of [page, second]) {
        await tab.goto("/iceberg.html");
        await tab.waitForFunction(() => typeof window.icebergExperiment === "object");
        await tab.evaluate(
          (options) =>
            window.icebergExperiment.openIcebergShared(options.directory, options.encryption),
          { directory, encryption },
        );
      }
      await page.evaluate(() => {
        window.icebergExperiment.appendIcebergShared();
      });
      assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);

      // 新カラムの行は送信済みだが、スキーマを追加したタブはまだ commit していない。
      await second.evaluate(() => window.icebergExperiment.registerExtendedIcebergShared());
      await second.evaluate(() => {
        window.icebergExperiment.appendExtendedIcebergShared();
      });
      assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 1);
      await assert.rejects(
        page.evaluate(() => window.icebergExperiment.commitIcebergShared()),
        /parquet field id mismatch: name=note/u,
      );
      assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 1);

      // 正しい定義で再試行でき、旧タブでの失敗を挟んでも追加した値が失われない。
      assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
      assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
      assert.deepEqual(
        await page.evaluate(() => window.icebergExperiment.readIcebergSharedNotes()),
        ["", "adopted"],
      );
    } finally {
      await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
      await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
      await second.close();
    }
  });
}

test("別のタブの spec の履歴を取り込んでも、未送信の行を失わない", async ({ page }) => {
  // 低レベル Store の登録を履歴に合わせ直すとき、Table を作り直すとメインスレッドに
  // 溜まっていた未送信の行が送信対象から外れて黙って失われる。spec の履歴だけが伸びた
  // 場合は Table を作り直さず、スキーマが広がった場合は作り直す前に flush する
  const directory = `iceberg-registration-sync-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.registrationSync(name),
    directory,
  );
  // 現在の spec が変わらない履歴の取り込みでは、Table をそのまま使い続ける
  assert.equal(result["reusedTable"], true, "spec の履歴だけの取り込みで Table を作り直している");
  // 未送信だった行も、公開した行と合わせて 2 行になる
  assert.equal(result["publishedRows"], 2, "未送信の行が失われている");
  // スキーマの取り込みでは Table を作り直す
  assert.equal(result["replacedTable"], true, "スキーマの取り込みで Table を作り直していない");
  // 登録側の ID と同じ参照を比較せず、同期直後と再登録後のそれぞれを検証する。
  assert.deepEqual(result["synchronizedIds"], EXTENDED_FIELD_IDS);
  assert.deepEqual(result["reregisteredIds"], EXTENDED_FIELD_IDS);
  // 旧スキーマの行は、置き換える前の flush で捨てられたことを通知する
  assert.equal(result["droppedRows"], 1, "旧スキーマの行を捨てたことを通知していない");
});

test("別のタブのスキーマを取り込んだ commit の後に、登録し直した Table へ追記できる", async ({
  page,
}) => {
  // カタログのスキーマを取り込んだだけの commit は、新しい版を作らずに成功しなければ
  // ならない。その後に openTable() で登録し直し、返された Table を使えば、追加したカラムを
  // 含む行を追記して公開できる
  const directory = `iceberg-schema-adoption-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが最初の版を公開し、その後にカラムを追加して公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    await page.evaluate(() => window.icebergExperiment.extendIcebergSharedSchema());
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブは、カタログのスキーマを取り込むだけで新しい版を作らない
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 取り込んだスキーマで登録し直し、返された Table へ追記して公開する
    await second.evaluate(() => window.icebergExperiment.registerExtendedIcebergShared());
    await second.evaluate(() => {
      window.icebergExperiment.appendExtendedIcebergShared();
    });
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
    // 先に公開した行には追加したカラムの値がなく、後から追記した行にだけ値がある
    assert.deepEqual(
      await second.evaluate(() => window.icebergExperiment.readIcebergSharedNotes()),
      ["", "adopted"],
    );
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("未送信の行を残したままスキーマを広げても、既定値で埋めて行を失わない", async ({ page }) => {
  // openTable() は末尾へのカラム追加のために、ワーカーのエンジンのスキーマを先に広げる。
  // その後に旧スキーマの未送信の行を送ると、カラム数が合わずに onDropped で捨てられる。
  // docs/API.md のとおり、カラム追加前の行は既定値で埋めて保持しなければならない
  const directory = `iceberg-schema-flush-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionBeforeFlush(name),
    directory,
  );
  // 未送信の行は捨てられていない
  assert.equal(result["bufferedDropped"], 0, `未送信の行を捨てている: ${JSON.stringify(result)}`);
  // 追加前の行は、追加したカラムの既定値で埋まっている。追加後の行は明示した値になる
  assert.deepEqual(
    result["bufferedRows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "backfilled", level: 42 },
      { id: 3, note: "explicit", level: 7 },
    ],
    `カラム追加前の行が既定値で埋まっていない: ${JSON.stringify(result)}`,
  );
  // 明示的に flush してからスキーマを広げる経路も、同じ結果になる
  assert.equal(
    result["flushedDropped"],
    0,
    `flush 済みの行を捨てている: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["flushedRows"],
    [
      { id: 10, note: "backfilled", level: 42 },
      { id: 11, note: "backfilled", level: 42 },
      { id: 12, note: "explicit", level: 7 },
    ],
    `flush してから拡張した行が既定値で埋まっていない: ${JSON.stringify(result)}`,
  );
});

test("初回 commit の前にスキーマを広げても、拡張前の行を既定値で埋めて保持する", async ({
  page,
}) => {
  // カタログにレコードが無い (一度も commit していない) テーブルでも、openTable() は
  // スキーマを広げる前に旧スキーマのセグメントを確定させる。commit 時にそのセグメントを
  // 書き直さないと、旧スキーマの Parquet が新しい metadata.json に載り、read() が
  // 追加したカラムを見つけられずに unknownColumn で失敗する
  const directory = `iceberg-schema-first-commit-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionBeforeFirstCommit(name),
    directory,
  );
  // スキーマを広げる前の行も、広げた後の行も捨てられていない
  assert.equal(result["droppedRows"], 0, `行を捨てている: ${JSON.stringify(result)}`);
  // 拡張前の行は、追加したカラムの既定値で埋まっている。拡張後の行は明示した値になる
  assert.deepEqual(
    result["rows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "explicit", level: 7 },
    ],
    `拡張前の行が既定値で埋まっていない: ${JSON.stringify(result)}`,
  );
  // 公開した metadata.json のスキーマも、追加したカラムまで含んでいる
  assert.deepEqual(
    result["userFields"],
    ["id", "value", "name", "note", "level"],
    `公開したスキーマが拡張されていない: ${JSON.stringify(result)}`,
  );
});

test("タブをまたいだ初回登録でスキーマを広げても、別のタブの未公開の行を既定値で埋めて保持する", async ({
  page,
}) => {
  // タブ A が旧スキーマで行を追加して flush だけし、commit しない間、タブ B が登録なしで
  // 拡張スキーマの openTable() を初めて呼んで commit する。タブ B の低レベル Store の登録も
  // カタログのレコードも無いため、スキーマの比較だけでは自分がエンジンのスキーマを広げたと
  // 分からない。ワーカーの応答で検出し、未公開セグメントを新しいスキーマで書き直さないと、
  // 旧スキーマの Parquet が新しい metadata.json に載り、read() が unknownColumn で失敗する
  const directory = `iceberg-multitab-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // タブ A は旧スキーマでテーブルを登録し、行を追加して flush する。commit はしない
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    // タブ B はテーブルを登録せずにストアを開き、拡張スキーマで openTable() を初めて呼ぶ
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    await second.evaluate(() => window.icebergExperiment.registerExtendedIcebergUnregistered());
    await second.evaluate(() => {
      window.icebergExperiment.appendExtendedIcebergUnregistered();
    });
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
    );
    const secondRead = await second.evaluate(() =>
      window.icebergExperiment.readIcebergUnregistered(),
    );
    // タブ A の旧スキーマの行も、追加したカラムの既定値で埋まっている
    assert.deepEqual(
      secondRead.rows,
      [
        { id: 1, note: "backfilled", level: 42 },
        { id: 2, note: "explicit", level: 7 },
      ],
      `公開した版の行が既定値で埋まっていない: ${JSON.stringify(secondRead)}`,
    );
    assert.equal(
      secondRead.droppedRows,
      0,
      `初回登録したタブが行を捨てている: ${JSON.stringify(secondRead)}`,
    );
    // 旧スキーマのままのタブ A からも、公開した版のすべての行を読める
    const firstRead = await page.evaluate(() =>
      window.icebergExperiment.readIcebergSharedSummary(),
    );
    assert.deepEqual(
      firstRead.rows,
      [
        { id: 1, note: "backfilled", level: 42 },
        { id: 2, note: "explicit", level: 7 },
      ],
      `先に登録したタブから公開した行を読めない: ${JSON.stringify(firstRead)}`,
    );
    assert.equal(
      firstRead.droppedRows,
      0,
      `先に登録したタブが行を捨てている: ${JSON.stringify(firstRead)}`,
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

for (const required of [false, true]) {
  test(`別のタブが ${required ? "必須" : "NULL 可"} カラムを追加した定義を初めて登録し、そのタブより先に公開できる`, async ({
    page,
  }) => {
    const directory = `iceberg-extend-${crypto.randomUUID()}`;
    const second = await page.context().newPage();
    try {
      for (const tab of [page, second]) {
        await tab.goto("/iceberg.html");
        await tab.waitForFunction(() => typeof window.icebergExperiment === "object");
      }
      // タブ A だけで拡張まで済ませ、旧スキーマのセグメントを未公開のまま確定させる。
      await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
      await page.evaluate((mandatory) => {
        window.icebergExperiment.appendIcebergShared();
        return window.icebergExperiment.extendIcebergSharedSchema(mandatory);
      }, required);

      // タブ B は既定値を指定せず、行も追加しない。拡張したのはタブ A なので、ワーカーの
      // 登録が一致するだけでは、書き直しが必要なことも追加したカラムの既定値も分からない。
      const publish = () =>
        second.evaluate(
          async (options) => {
            const experiment = window.icebergExperiment;
            await experiment.openIcebergUnregistered(options.directory);
            try {
              return await experiment.publishExistingIcebergExtension(options.required);
            } finally {
              await experiment.closeIcebergUnregistered();
            }
          },
          { directory, required },
        );
      const result = await publish();
      assert.equal(result.version, 1);
      assert.deepEqual(result.rows, [
        {
          id: 1,
          value: 1,
          name: "shared",
          ...(required ? { note: "backfilled", level: 42 } : { note: undefined }),
        },
      ]);
      const state = await page.evaluate(() => window.icebergExperiment.icebergSpecState());
      assert.deepEqual(
        state["fieldIds"],
        required
          ? {
              ...EXTENDED_FIELD_IDS,
              fields: [...EXTENDED_FIELD_IDS.fields, { name: "level", id: 6 }],
            }
          : EXTENDED_FIELD_IDS,
      );

      // タブ A に残った変更の処理でも、公開後に同じ定義で開き直した場合も版を進めない。
      assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
      assert.deepEqual(await publish(), result);
    } finally {
      await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
      await second.close();
    }
  });
}

test("タブをまたいだ初回登録で既定値のない必須カラムを追加すると、エンジンを変更せずに SchemaMismatchError になる", async ({
  page,
}) => {
  // タブ A が旧スキーマで行を追加して flush だけし、commit しない間、タブ B が登録なしで
  // 拡張スキーマの openTable() を既定値なしで初めて呼ぶ。タブ B の低レベル Store の登録も
  // カタログのレコードも無いため、スキーマの比較だけでは共有しているエンジンの既存の登録を
  // 広げると分からない。ワーカーが alterTable の前に既定値の不足を見つけないと、エンジンの
  // スキーマだけが広がり、旧スキーマの未公開セグメントを新しいスキーマで埋められなくなる
  const directory = `iceberg-multitab-defaults-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // タブ A は旧スキーマでテーブルを登録し、行を追加して flush する。commit はしない
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    // タブ B はテーブルを登録せずにストアを開き、既定値なしの拡張スキーマで openTable() を
    // 初めて呼ぶ。NULL を許容しない追加カラムの既定値が無いため、登録は拒否される
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerExtendedIcebergUnregisteredWithoutDefaults(),
      ),
      "SchemaMismatchError",
      "既定値のない初回の拡張登録が SchemaMismatchError になっていない",
    );
    // partition spec も同時に違う場合も、既定値の不足を partition spec の不一致より先に
    // 返す。partition spec を先に比べると、スキーマを変更していないかのように見え、
    // SchemaMismatchError ではなく PartitionSpecMismatchError になってしまう
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerExtendedDayPartitionIcebergUnregisteredWithoutDefaults(),
      ),
      "SchemaMismatchError",
      "既定値のない初回の拡張登録で、partition spec の不一致がスキーマの不一致より先に返っている",
    );
    // 共有しているエンジンのスキーマが旧スキーマのままであることを、旧スキーマの登録が
    // 成功することで確かめる。エンジンのスキーマが広がっていれば定義の衝突で失敗する
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerBasicIcebergUnregistered()),
      "registered",
      "既定値のない登録を拒否した後に、共有しているエンジンのスキーマが変わっている",
    );
    // 旧スキーマの登録を経たタブから、既定値付きで拡張スキーマを登録し直す。初回の登録を
    // 拒否した後も、既定値があれば共有しているエンジンのスキーマを広げられることを確かめる
    await second.evaluate(() => window.icebergExperiment.registerExtendedIcebergUnregistered());
    await second.evaluate(() => {
      window.icebergExperiment.appendExtendedIcebergUnregistered();
    });
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
      "既定値付きの拡張登録を commit できていない",
    );
    const secondRead = await second.evaluate(() =>
      window.icebergExperiment.readIcebergUnregistered(),
    );
    // タブ A の旧スキーマの行も、追加したカラムの既定値で埋まっている
    assert.deepEqual(
      secondRead.rows,
      [
        { id: 1, note: "backfilled", level: 42 },
        { id: 2, note: "explicit", level: 7 },
      ],
      `公開した版の行が既定値で埋まっていない: ${JSON.stringify(secondRead)}`,
    );
    assert.equal(
      secondRead.droppedRows,
      0,
      `初回登録したタブが行を捨てている: ${JSON.stringify(secondRead)}`,
    );
    // 旧スキーマのままのタブ A からも、公開した版のすべての行を読める
    const firstRead = await page.evaluate(() =>
      window.icebergExperiment.readIcebergSharedSummary(),
    );
    assert.deepEqual(
      firstRead.rows,
      [
        { id: 1, note: "backfilled", level: 42 },
        { id: 2, note: "explicit", level: 7 },
      ],
      `先に登録したタブから公開した行を読めない: ${JSON.stringify(firstRead)}`,
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいだ初回登録で Object.prototype と同名の必須カラムを追加すると、既定値が無ければ SchemaMismatchError になる", async ({
  page,
}) => {
  // タブ A が旧スキーマで行を追加して flush だけし、commit しない間、タブ B が登録なしで
  // toString を追加したスキーマの openTable() を既定値なしで初めて呼ぶ。既定値の有無を
  // 継承したプロパティで判定すると、Object.prototype.toString が既定値として見えてしまい、
  // 既定値が無いのにワーカーが alterTable してしまう。自身のプロパティだけを見て、
  // エンジンを変更せずに拒否することを確かめる
  const directory = `iceberg-multitab-prototype-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // タブ A は旧スキーマでテーブルを登録し、行を追加して flush する。commit はしない
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    // タブ B はテーブルを登録せずにストアを開き、toString を追加したスキーマで openTable() を
    // 既定値なしで初めて呼ぶ。既定値が無いため、登録は拒否される
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerPrototypeExtendedIcebergUnregisteredWithoutDefaults(),
      ),
      "SchemaMismatchError",
      "prototype と同名の既定値のない初回の拡張登録が SchemaMismatchError になっていない",
    );
    // 共有しているエンジンのスキーマが旧スキーマのままであることを、旧スキーマの登録が
    // 成功することで確かめる。エンジンのスキーマが広がっていれば定義の衝突で失敗する
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerBasicIcebergUnregistered()),
      "registered",
      "既定値のない登録を拒否した後に、共有しているエンジンのスキーマが変わっている",
    );
    // 既定値を明示すれば登録でき、旧スキーマの行はその値で埋まる
    await second.evaluate(() =>
      window.icebergExperiment.registerPrototypeExtendedIcebergUnregistered(),
    );
    await second.evaluate(() => {
      window.icebergExperiment.appendPrototypeExtendedIcebergUnregistered();
    });
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
      "既定値付きの拡張登録を commit できていない",
    );
    const secondRead = await second.evaluate(() =>
      window.icebergExperiment.readPrototypeIcebergUnregistered(),
    );
    // タブ A の旧スキーマの行も、toString の既定値で埋まっている
    assert.deepEqual(
      secondRead.rows,
      [
        { id: 1, toString: "backfilled" },
        { id: 2, toString: "explicit" },
      ],
      `prototype と同名のカラムが正しい値で読めない: ${JSON.stringify(secondRead)}`,
    );
    assert.equal(
      secondRead.droppedRows,
      0,
      `初回登録したタブが行を捨てている: ${JSON.stringify(secondRead)}`,
    );
    // 旧スキーマのままのタブ A からも、公開した版のすべての行を読める
    const firstRead = await page.evaluate(() =>
      window.icebergExperiment.readIcebergSharedPrototype(),
    );
    assert.deepEqual(
      firstRead.rows,
      [
        { id: 1, toString: "backfilled" },
        { id: 2, toString: "explicit" },
      ],
      `先に登録したタブから公開した行を読めない: ${JSON.stringify(firstRead)}`,
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいだ初回登録で Object.prototype と同名の NULL を許容するカラムを追加しても、既定値を継承したプロパティと取り違えない", async ({
  page,
}) => {
  // タブ A が旧スキーマで行を追加して flush だけし、commit しない間、タブ B が登録なしで
  // toString と __proto__ を NULL を許容するカラムとして追加したスキーマの openTable() を初めて呼ぶ。
  // 既定値は要らないが、commit 時の書き直しで wasm へ既定値を渡す経路が継承した
  // Object.prototype.toString を既定値と取り違えると、旧スキーマの行が関数の文字列表現で
  // 埋まってしまう。NULL のまま書き直せることを確かめる
  const directory = `iceberg-multitab-proto-null-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    // NULL を許容するカラムは既定値が要らないため、初回の拡張登録は成功する
    await second.evaluate(() =>
      window.icebergExperiment.registerPrototypeNullableIcebergUnregistered(),
    );
    await second.evaluate(() => {
      window.icebergExperiment.appendPrototypeNullableIcebergUnregistered();
    });
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
      "NULL を許容するカラムを追加した登録を commit できていない",
    );
    const secondRead = await second.evaluate(() =>
      window.icebergExperiment.readPrototypeIcebergUnregistered(),
    );
    // 旧スキーマの行の toString と __proto__ はどちらも NULL のままであり、継承した
    // プロパティを文字列にして埋めていない。新しい行は明示した値を持つ。
    assert.deepEqual(
      secondRead.rows,
      [
        { id: 1, toString: "<null>", prototype: "<null>" },
        { id: 2, toString: "explicit", prototype: "own" },
      ],
      `継承したプロパティを既定値として書き込んでいる: ${JSON.stringify(secondRead)}`,
    );
    assert.equal(
      secondRead.droppedRows,
      0,
      `初回登録したタブが行を捨てている: ${JSON.stringify(secondRead)}`,
    );
    // 通常のオブジェクトへの代入でスキーマを復元すると __proto__ が失われ、タブ A の
    // 低レベル Store がカラム数と ID 数の違いで登録を拒否する。取り込みだけなら版は増えない。
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    const firstRead = await page.evaluate(() =>
      window.icebergExperiment.readIcebergSharedPrototype(),
    );
    assert.deepEqual(
      firstRead.rows,
      [
        { id: 1, toString: "<null>", prototype: "<null>" },
        { id: 2, toString: "explicit", prototype: "own" },
      ],
      `先に登録したタブから公開した行を読めない: ${JSON.stringify(firstRead)}`,
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいだ初回登録で互換でないスキーマや partition を渡すと、エンジンを変更せずに拒否する", async ({
  page,
}) => {
  // タブ A が旧スキーマで行を追加して flush だけし、commit しない間、タブ B が登録なしで
  // 末尾への追加になっていないスキーマや、違う partition spec の openTable() を初めて呼ぶ。
  // どちらも共有しているエンジンの登録と合わないが、スキーマの不一致と partition spec の
  // 不一致は、呼び出し側が判別できるよう別のエラーにする
  const directory = `iceberg-multitab-incompat-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    // 型を変えたスキーマは、末尾へのカラム追加ではないため SchemaMismatchError になる
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerIncompatibleIcebergUnregistered(),
      ),
      "SchemaMismatchError",
      "互換でない初回の登録が SchemaMismatchError になっていない",
    );
    // partition spec だけが違う場合は、スキーマの不一致とは区別する
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerDayPartitionIcebergUnregistered(),
      ),
      "PartitionSpecMismatchError",
      "初回の登録の partition spec の不一致が PartitionSpecMismatchError になっていない",
    );
    // スキーマと partition spec が同時に違う場合は、スキーマの不一致を先に返す
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerIncompatibleDayPartitionIcebergUnregistered(),
      ),
      "SchemaMismatchError",
      "スキーマと partition spec が同時に違う場合に、スキーマの不一致が優先されていない",
    );
    // どの拒否でもエンジンを変更していないことを、旧スキーマの登録が成功することで
    // 確かめる。エンジンのスキーマか spec が変わっていれば、定義の衝突で失敗する
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerBasicIcebergUnregistered()),
      "registered",
      "拒否した後に、共有しているエンジンの登録が変わっている",
    );
    // 旧スキーマの登録から commit でき、タブ A の旧スキーマの行も読める
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
      "拒否の後に旧スキーマの登録を commit できていない",
    );
    assert.equal(
      await page.evaluate(() => window.icebergExperiment.readIcebergShared()),
      1,
      "拒否の後に、先に登録したタブから行を読めない",
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいだ初回登録で JSON テーブルのスキーマが違うと、エンジンを変更せずに SchemaMismatchError になる", async ({
  page,
}) => {
  // タブ A が JSON テーブルを登録し、commit しない間、タブ B が同じ名前の JSON テーブルを
  // 違うスキーマで登録しようとする。タブ B の低レベル Store の登録もカタログのレコードも
  // 無いため、違いは共有しているエンジンの登録との比較でだけ分かる。partition spec は
  // 同じ hour であり、不一致の原因はスキーマだけである。エンジンを変更せずに
  // SchemaMismatchError になり、同じスキーマなら登録できることを確かめる
  const directory = `iceberg-multitab-json-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergJsonShared(name), directory);
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerJsonMismatchIcebergUnregistered(),
      ),
      "SchemaMismatchError",
      "JSON テーブルのエンジン登録の不一致が SchemaMismatchError になっていない",
    );
    // 拒否の後もエンジンの登録が同じスキーマのままであることを、同じスキーマの登録が
    // 成功することで確かめる
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerJsonIcebergUnregistered()),
      "registered",
      "拒否の後に、共有しているエンジンの JSON テーブルの登録が変わっている",
    );
    // 登録した JSON テーブルへ行を追加して公開し、両方のタブから読めることを確かめる
    await second.evaluate(() =>
      window.icebergExperiment.appendJsonIcebergUnregistered(
        '{"time":"2026-12-01T00:00:00Z","ts":1796083200000,"status":200}',
      ),
    );
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitJsonIcebergUnregistered()),
      1,
      "JSON テーブルの登録を commit できていない",
    );
    const expected = { time: "2026-12-01T00:00:00Z", ts: 1_796_083_200_000, status: 200 };
    assert.deepEqual(
      await second.evaluate(() => window.icebergExperiment.readJsonIcebergUnregistered()),
      [expected],
      "初回登録したタブから、公開した JSON の行を読めない",
    );
    // 先に登録したタブからも、公開した版の行を読める
    assert.deepEqual(
      await page.evaluate(() => window.icebergExperiment.readJsonIcebergShared()),
      [expected],
      "先に登録したタブから、公開した JSON の行を読めない",
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergJsonShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいで同じ名前を JSON とスカラーで登録すると、エンジンを変更せずに TableKindMismatchError になる", async ({
  page,
}) => {
  // タブ A が JSON テーブルを登録し、commit しない間、タブ B が同じ名前をスカラーカラムの
  // テーブルとして登録しようとする。タブ B の低レベル Store の登録もカタログのレコードも
  // 無いため、種別の違いは共有しているエンジンの登録との比較でだけ分かる。ワーカーが種別の
  // 衝突を返し、高レベル API が TableKindMismatchError にすることを確かめる
  const directory = `iceberg-kind-json-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergJsonShared(name), directory);
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerScalarJsonTableIcebergUnregistered(),
      ),
      "TableKindMismatchError",
      "エンジンに JSON テーブルとして登録されている名前のスカラー登録が TableKindMismatchError になっていない",
    );
    // 拒否の後もエンジンの登録が JSON テーブルのままであることを、同じスキーマの登録が
    // 成功することで確かめる
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerJsonIcebergUnregistered()),
      "registered",
      "種別の衝突を拒否した後に、共有しているエンジンの JSON テーブルの登録が変わっている",
    );
    // 登録し直した JSON テーブルへ行を追加して公開し、読めることを確かめる
    await second.evaluate(() =>
      window.icebergExperiment.appendJsonIcebergUnregistered(
        '{"time":"2026-12-01T00:00:00Z","ts":1796083200000,"status":200}',
      ),
    );
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitJsonIcebergUnregistered()),
      1,
      "種別の衝突を拒否した後に、JSON テーブルを commit できていない",
    );
    assert.deepEqual(
      await second.evaluate(() => window.icebergExperiment.readJsonIcebergUnregistered()),
      [{ time: "2026-12-01T00:00:00Z", ts: 1_796_083_200_000, status: 200 }],
      "種別の衝突を拒否した後に、公開した JSON の行を読めない",
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergJsonShared()).catch(() => {});
    await second.close();
  }
});

test("タブをまたいで同じ名前をスカラーと JSON で登録すると、エンジンを変更せずに TableKindMismatchError になる", async ({
  page,
}) => {
  // タブ A がスカラーカラムのテーブルを登録し、commit しない間、タブ B が同じ名前を
  // JSON テーブルとして登録しようとする。逆向きの登録でも、種別の衝突を同じ型付きの
  // エラーとして伝え、エンジンの登録を変更しないことを確かめる
  const directory = `iceberg-kind-scalar-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    await second.evaluate(
      (name) => window.icebergExperiment.openIcebergUnregistered(name),
      directory,
    );
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.registerJsonBasicTableIcebergUnregistered(),
      ),
      "TableKindMismatchError",
      "エンジンにスカラーカラムのテーブルとして登録されている名前の JSON 登録が TableKindMismatchError になっていない",
    );
    // 拒否の後もエンジンの登録がスカラーカラムのテーブルのままであることを、同じスキーマの
    // 登録が成功し、タブ A が追加した行を commit して読めることで確かめる
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.registerBasicIcebergUnregistered()),
      "registered",
      "種別の衝突を拒否した後に、共有しているエンジンのスカラーカラムの登録が変わっている",
    );
    assert.equal(
      await second.evaluate(() => window.icebergExperiment.commitIcebergUnregistered()),
      1,
      "種別の衝突を拒否した後に、スカラーカラムのテーブルを commit できていない",
    );
    assert.equal(
      await page.evaluate(() => window.icebergExperiment.readIcebergShared()),
      1,
      "種別の衝突を拒否した後に、先に登録したタブから行を読めない",
    );
  } finally {
    await second
      .evaluate(() => window.icebergExperiment.closeIcebergUnregistered())
      .catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("初回 commit の前に 2 回スキーマを広げ、既定値を省略して再登録しても保持する", async ({
  page,
}) => {
  // 未公開のスキーマ変更がある間に同じテーブルを登録し直すと、登録の既定値が空になる。
  // そのまま commit すると、未公開セグメントの書き直しで NULL を許容しない追加カラムを
  // 埋められず、UnexpectedNull で失敗し続ける。2 回目の登録に含まれない既定値も
  // 保持し、commit と read が成功しなければならない
  const directory = `iceberg-repeat-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionRepeatedBeforeFirstCommit(name),
    directory,
  );
  // スキーマを広げる前の行も、1 回目と 2 回目の拡張で追加したカラムの既定値で埋まっている
  assert.equal(result["droppedRows"], 0, `行を捨てている: ${JSON.stringify(result)}`);
  assert.deepEqual(
    result["rows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "first", level: 42 },
      { id: 3, note: "explicit", level: 7 },
    ],
    `拡張前の行が既定値で埋まっていない: ${JSON.stringify(result)}`,
  );
  // 初回の公開前でも、登録のたびに合成カラムを振り直してはならない。
  assert.deepEqual(result["fieldIds"], {
    fields: [
      { name: "id", id: 1 },
      { name: "value", id: 2 },
      { name: "name", id: 3 },
      { name: "note", id: 5 },
      { name: "level", id: 6 },
    ],
    partitionColumnId: 4,
  });
});

test("初回 commit の前にスキーマを広げた後に再起動しても、field ID を保って公開できる", async ({
  page,
}) => {
  // 初回の公開より前にスキーマを広げると、旧スキーマの未公開セグメントが残る。再起動すると
  // エンジンの登録が消え、カタログにもレコードが無いため、Footer に書かれた field ID を
  // 読み取らないとエンジンが列の順番で ID を振り直し、commit が恒久的に失敗する
  const directory = `iceberg-schema-restart-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionRestartBeforeFirstCommit(name),
    directory,
  );
  assert.equal(
    result["hadCatalogRecord"],
    false,
    `カタログにレコードがある状態で再起動を確かめている: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["narrowError"],
    "SchemaMismatchError",
    `復旧セグメントより狭いスキーマでの再登録が拒否されていない: ${JSON.stringify(result)}`,
  );
  assert.equal(result["droppedRows"], 0, `行を捨てている: ${JSON.stringify(result)}`);
  // 旧スキーマの行は追加カラムの既定値で埋まり、再起動後に追加した行も読める
  assert.deepEqual(
    result["rows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "explicit", level: 7 },
      { id: 3, note: "reopened", level: 8 },
    ],
    `旧スキーマの行が既定値で埋まっていない: ${JSON.stringify(result)}`,
  );
  // 拡張スキーマのフィールド ID は、初回の公開より前に広げたときの採番のままである
  assert.deepEqual(
    result["fieldIds"],
    {
      fields: [
        { name: "id", id: 1 },
        { name: "value", id: 2 },
        { name: "name", id: 3 },
        { name: "note", id: 5 },
        { name: "level", id: 6 },
      ],
      partitionColumnId: 4,
    },
    `再起動でフィールド ID が変わっている: ${JSON.stringify(result)}`,
  );
});

test("暗号化ストアでも初回公開前の再起動で field ID と Shredding を保って公開できる", async ({
  page,
}) => {
  const directory = `iceberg-encrypted-restart-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.encryptedRestartBeforeFirstCommit(name),
    directory,
  );
  assert.equal(
    result["hadCatalogRecord"],
    false,
    `カタログにレコードがある状態で再起動を確かめている: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["scalarRows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "explicit", level: 7 },
      { id: 3, note: "reopened", level: 8 },
    ],
    `暗号化ストアの復旧でスキーマ拡張の行が読めない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonStatuses"],
    [200, 201],
    `暗号化ストアの復旧で Shredding した JSON の行が読めない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["scalarFieldIds"],
    {
      fields: [
        { name: "id", id: 1 },
        { name: "value", id: 2 },
        { name: "name", id: 3 },
        { name: "note", id: 5 },
        { name: "level", id: 6 },
      ],
      partitionColumnId: 4,
    },
    `暗号化ストアの復旧で field ID が変わっている: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonFieldIds"],
    {
      fields: [
        { name: "event_time", id: 1 },
        { name: "sampled_at", id: 2 },
        { name: "status", id: 3 },
        { name: "payload", id: 4 },
      ],
      partitionColumnId: 5,
    },
    `暗号化ストアの復旧で JSON テーブルの field ID が変わっている: ${JSON.stringify(result)}`,
  );
});

test("初回の commit 前に partition spec を変更できない", async ({ page }) => {
  const directory = `iceberg-partition-first-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.partitionEvolutionBeforeFirstCommit(name),
    directory,
  );
  assert.match(
    String(result["beforeError"]),
    /partition evolution requires a published table/u,
    `初回公開前の partition 変更が拒否されていない: ${JSON.stringify(result)}`,
  );
  assert.equal(result["rows"], 1, `拒否後に commit できていない: ${JSON.stringify(result)}`);
  assert.equal(
    result["afterError"],
    "none",
    `初回公開後の partition 変更が拒否された: ${JSON.stringify(result)}`,
  );
  assert.equal(result["specId"], 1, `新しい spec の ID が違う: ${JSON.stringify(result)}`);
});

test("未公開セグメントの Footer が読めないとき、位置採番で登録せずに失敗する", async ({ page }) => {
  const directory = `iceberg-recovery-corrupt-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.corruptUnpublishedSegment(name),
    directory,
  );
  assert.equal(result["truncated"], true, `Parquet を切り詰めていない: ${JSON.stringify(result)}`);
  assert.notEqual(
    result["error"],
    "none",
    `壊れた Footer から位置採番で登録された: ${JSON.stringify(result)}`,
  );
});

test("旧採番の合成カラム ID を持つ未公開セグメントを、再起動後も同じ ID で公開できる", async ({
  page,
}) => {
  // 旧版は合成カラムの ID を 1,000,000 に固定していた。カタログにレコードが無い状態で
  // 再起動すると、新しい既定の採番とは一致しないため、Footer から読み取った ID を
  // 登録へ渡さないと commit が恒久的に失敗する
  const directory = `iceberg-legacy-partition-id-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.legacyPartitionColumnIdRestart(name),
    directory,
  );
  assert.equal(
    result["hadCatalogRecord"],
    false,
    `カタログにレコードがある状態で再起動を確かめている: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["scalarRows"],
    [
      { id: 1, name: "legacy" },
      { id: 2, name: "new" },
    ],
    `旧採番のテーブルの行を読めない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["scalarFieldIds"],
    {
      fields: [
        { name: "id", id: 1 },
        { name: "value", id: 2 },
        { name: "name", id: 3 },
      ],
      partitionColumnId: 1_000_000,
    },
    `旧採番の合成カラム ID が引き継がれていない: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["jsonCount"],
    2,
    `旧採番の JSON テーブルの行を読めない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonStatuses"],
    [200, 201],
    `旧採番の JSON テーブルの内容が読めない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonFieldIds"],
    {
      fields: [
        { name: "event_time", id: 1 },
        { name: "sampled_at", id: 2 },
        { name: "status", id: 3 },
        { name: "payload", id: 4 },
      ],
      partitionColumnId: 1_000_000,
    },
    `旧採番の JSON テーブルの field ID が引き継がれていない: ${JSON.stringify(result)}`,
  );
});

test("初回公開前の再起動では Shredding の不一致と必須カラムの既定値不足を登録時に拒否する", async ({
  page,
}) => {
  const directory = `iceberg-restart-mismatch-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.restartBeforeFirstCommitRejectsMismatch(name),
    directory,
  );
  assert.equal(
    result["shreddedError"],
    "SchemaMismatchError",
    `Shredding の不一致が登録時に拒否されていない: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["defaultsError"],
    "SchemaMismatchError",
    `必須カラムの既定値不足が登録時に拒否されていない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["scalarRows"],
    [
      { id: 1, note: "backfilled", level: 42 },
      { id: 2, note: "explicit", level: 7 },
    ],
    `既定値で埋めた行を公開できていない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonStatuses"],
    [200, 201],
    `Shredding した JSON テーブルの行を公開できていない: ${JSON.stringify(result)}`,
  );
  assert.deepEqual(
    result["jsonFieldIds"],
    {
      fields: [
        { name: "event_time", id: 1 },
        { name: "sampled_at", id: 2 },
        { name: "status", id: 3 },
        { name: "payload", id: 4 },
      ],
      partitionColumnId: 5,
    },
    `復旧した JSON テーブルの field ID が引き継がれていない: ${JSON.stringify(result)}`,
  );
});

test("スキーマの書き換えに失敗しても、書き換え中に別のタブが確定させたセグメントを失わない", async ({
  page,
  browserName,
}) => {
  // 書き換えの進み具合に合わせて別のタブを操作する、実時間に依存した重いシナリオで
  // ある。書き込みの速さが実行環境で変わるため、確認済みの Chromium だけで実行する。
  // 対象の処理はブラウザに依存しない JavaScript であり、WebKit の確認はほかの
  // シナリオが担う
  test.skip(browserName !== "chromium", "実時間に依存する重いシナリオは Chromium だけで実行する");

  // 行数とパーティション数を抑えても、書き換えの途中で別のタブが確定できるだけの
  // 時間が要る。既定の 60 秒では足りない環境があるため、タイムアウトを明示する
  test.setTimeout(180_000);

  // 書き換えの catch が before の後に現れたセグメントをすべて退役させると、書き換えの
  // 最中に別のタブが確定させたセグメントまで一覧から外れ、公開待ちの行が失われる
  const directory = `iceberg-rewrite-failure-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaRewriteFailure(name),
    directory,
  );
  assert.ok(
    String(result["commitError"]).length > 0,
    `書き換えが失敗していない: シナリオの前提が崩れている: ${JSON.stringify(result)}`,
  );
  // ファイルを消す前に、別のタブの行が確定して一覧に入っている
  assert.equal(
    result["sealedSegments"],
    1,
    `書き換えの前に行を確定できていない: ${JSON.stringify(result)}`,
  );
  // 確定、ファイルの削除、書き換えの失敗の順に起きている
  assert.ok(
    Number(result["sealedAtMs"]) < Number(result["deletedAtMs"]),
    `確定より前にファイルを消している: ${JSON.stringify(result)}`,
  );
  assert.ok(
    Number(result["deletedAtMs"]) < Number(result["commitMs"]),
    `ファイルを消す前に書き換えが終わっている: ${JSON.stringify(result)}`,
  );
  // 書き換えの間に確定させたセグメントが、失敗した後も一覧に残っている
  assert.equal(
    result["otherSegments"],
    1,
    "書き換えの失敗で、別のタブが確定させたセグメントまで退役させている",
  );
  // セグメントのファイルも OPFS に残っている
  assert.equal(result["otherFilesExist"], true, "確定させたセグメントのファイルが削除されている");
  // そのセグメントを、別のストアから公開して読める
  assert.equal(result["publishError"], "", "確定させたセグメントを公開できない");
  assert.equal(result["otherRows"], 1, "確定させたセグメントの行が失われている");
  // 失敗した書き換えが失敗までに作った出力は、確定済みの一覧から外して削除待ちに載せる
  assert.ok(
    Number(result["rewriteOutputs"]) > 0,
    `書き換えが出力を作る前に失敗している: ${JSON.stringify(result)}`,
  );
  assert.equal(
    Number(result["retiredOutputs"]),
    Number(result["rewriteOutputs"]),
    `失敗した書き換えの出力を退役させていない: ${JSON.stringify(result)}`,
  );
  assert.equal(
    Number(result["sealedOutputs"]),
    0,
    `失敗した書き換えの出力が確定済みの一覧に残っている: ${JSON.stringify(result)}`,
  );
  // 削除待ちに載った出力は、次にストアを開いたときの保守で OPFS から消える
  assert.equal(
    Number(result["remainingOutputs"]),
    0,
    `失敗した書き換えの出力が OPFS に残っている: ${JSON.stringify(result)}`,
  );
});

test("別のタブが spec を変えて公開した後も、同じタブでテーブルを登録し直せる", async ({ page }) => {
  // 履歴を取り込んでも低レベル Store のテーブル登録が古いままだと、同じ定義で openTable() を
  // 呼び直したときに tableDefinitionConflict か PartitionSpecMismatchError になる
  const directory = `iceberg-spec-reregister-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが最初の版を公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    // 1 つ目のタブが spec を identity へ変えて公開する
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブは、commit でカタログの履歴を取り込む
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    // 取り込んだ履歴の現在の spec で、同じタブのテーブルを登録し直せる
    const registrationError = await second.evaluate(async () => {
      try {
        await window.icebergExperiment.registerIcebergShared({
          column: "name",
          transform: "identity",
        });
        return "";
      } catch (error) {
        return error instanceof Error ? error.name : String(error);
      }
    });
    assert.equal(registrationError, "");
    // 登録し直した後も追記して公開でき、両方のタブから読める
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 3);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("複数パーティションのコンパクションが、書き換えていないファイルも公開できる", async ({
  page,
}) => {
  const directory = `iceberg-compact-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.multiPartitionCompact(name),
    directory,
  );
  // 3 つのセグメントを 2 つのパーティションに置き、片方の 2 つだけを書き換える
  assert.equal(result["beforeSegments"], 3);
  assert.equal(result["beforePartitions"], 2);
  assert.equal(result["compacted"], 1);
  assert.equal(result["replaced"], 2);
  assert.equal(result["count"], 3);
  assert.equal(result["dataFiles"], 2);
});

test("暗号化したテーブルの統合後も削除位置を保ち、期限切れのファイルだけを回収する", async ({
  page,
}) => {
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(() => window.icebergExperiment.encryptedMaintenance());
  // スキーマを広げたときの書き換えと、コンパクションのどちらも平文を保存しない。
  assert.deepEqual(result.headers, [["PARE", "PARE"], ["PARE"]]);
  assert.ok(result.sizesMatch, "暗号文のサイズがカタログと一致しない");
  assert.equal(result.deleted, 2);
  assert.equal(result.compacted, 1);
  assert.equal(result.replaced, 2);
  assert.deepEqual(result.vectorCounts, [2, 1]);
  assert.deepEqual(result.recovered, [
    { id: 1, note: "backfilled", level: 42 },
    { id: 4, note: "kept", level: 4 },
  ]);
  assert.ok(result.inputsRemoved, "統合前の Parquet または Puffin が残っている");
  assert.equal(result.expiryCandidates, 1);
  assert.ok(result.expiredRemoved, "期限切れの Parquet または Puffin が残っている");
  assert.deepEqual(result.remaining, [5]);
});

test("鍵の移行は使用中の移行元と既存の移行先を拒否し、中断した移行先は破棄して再利用できる", async ({
  page,
}) => {
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(() => window.icebergExperiment.encryptedCopyFailure());
  assert.match(result.inUseError, /already open|in use/u);
  assert.notEqual(result.overwriteError, "", "既存の移行先への書き込みを拒否していない");
  assert.deepEqual(result.preserved, [99]);
  // 破損したファイルだけを読み飛ばした不完全なストアを公開してはならない。
  assert.ok(result.rejected, "破損したファイルを含む移行が成功した");
  assert.match(result.incompleteError, /incomplete encrypted copy/u);
  // 移行元には、実際に複数のローグループを含むファイルがある
  assert.ok(result.rowGroups >= 2, "移行元のファイルが 1 つのローグループしか持たない");
  assert.deepEqual(result.retried, [1, 2, 3, 4]);
});

test("別のカタログ名を指定した破棄は、カタログを作らず記録も書かずデータも消さない", async ({
  page,
}) => {
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(() => window.icebergExperiment.destroyWithUnknownCatalog());
  // 取り違えた名前のカタログを作らない
  assert.match(result.missingError, /store belongs to a different iceberg catalog/u);
  assert.equal(result.created, undefined);
  // 自分のデータは残り、開き直して読める
  assert.deepEqual(result.ids, [1]);
  // 別名のカタログが既にある場合も、記録を書かない
  assert.match(result.existingError, /store belongs to a different iceberg catalog/u);
  assert.equal(result.bound, false);
});

test("移行元のカタログが無い場合と古い版の場合は、理由の分かるエラーで止まる", async ({ page }) => {
  await page.goto("/iceberg.html");
  const result = await page.evaluate(() => window.icebergExperiment.encryptedCopyCatalogErrors());
  assert.match(result.missingError, /iceberg catalog is missing/u);
  // 移行先には、ディレクトリもカタログも作られない
  assert.equal(result.destinationCreated, false);
  assert.equal(result.destinationCatalog, undefined);
  assert.match(result.olderError, /created by an older Ake version: .*actual=\d+/u);
  assert.match(result.newerError, /created by a newer Ake version/u);
  // 中断した更新で移行元の版は上がらない
  assert.equal(result.olderVersion, 3);
});

test("0 ファイルのテーブルのスキーマ拡張は、コンパクションの後も commit できる", async ({
  page,
}) => {
  const directory = `iceberg-schema-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionAfterCompact(name),
    directory,
  );
  // リテンションでデータファイルが 0 になったテーブルのスキーマを広げる
  assert.equal(result["filesAfterExpiry"], 0);
  assert.equal(result["compacted"], 0);
  // コンパクションが公開する版を作らなかったため、スキーマの変更は次の commit で公開する
  assert.equal(result["commitError"], "none");
  assert.equal(result["count"], 1);
  assert.deepEqual(result["userFields"], ["id", "value", "name", "note"]);
  assert.equal(result["specCount"], 1);
});

test("スキーマ拡張の commit 直後のコンパクションが、置き換え済みの入力で中断しない", async ({
  page,
}) => {
  // スキーマを広げるための書き換えは、過去の版が参照するファイルを読めるように、元の
  // セグメントをエンジンの確定済みの一覧に残す。その入力をコンパクションの候補に残すと、
  // 行リネージを持たない入力を書き直そうとして、コンパクションが中断する
  const directory = `iceberg-schema-compact-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionThenCompaction(name),
    directory,
  );
  assert.equal(result["commitError"], "none", "スキーマの拡張を公開できていない");
  // 置き換え済みの入力を候補から外し、書き換えの出力と追記したセグメントをまとめられる
  assert.equal(result["compactError"], "none", "コンパクションが中断した");
  assert.equal(result["compacted"], 1);
  assert.equal(result["replaced"], 2);
  assert.equal(result["readError"], "none", "コンパクション後の行を読めない");
  assert.equal(result["count"], 2);
  assert.equal(result["dataFiles"], 1);
});

test("コンパクションの公開に失敗しても、公開済みのスキーマの書き換えの出力を削除しない", async ({
  page,
}) => {
  // コンパクションの前に公開したスキーマの書き換えの出力まで退役させると、現行の
  // metadata.json が参照する Parquet が確定済みの一覧から外れ、行が読めなくなる
  const directory = `iceberg-publish-failure-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.compactionPublishFailure(name),
    directory,
  );
  assert.notEqual(result["compactError"], "none", "コンパクションの公開が失敗していない");
  assert.equal(result["readError"], "none", "公開済みの書き換えの出力が読めなくなっている");
  assert.equal(result["count"], 1);
  // 現行の metadata.json が参照する Parquet を、削除待ちに載せていない
  assert.deepEqual(result["retiredCurrentFiles"], [], "公開済みの出力を退役させている");
  // 壊した記録を戻した後も、どちらのテーブルの行も読める
  assert.equal(result["afterRestoreCount"], 1);
  assert.equal(result["afterRestoreOtherCount"], 2);
});

test("コンパクションの公開に失敗しても、その間に別のタブが確定させたセグメントを失わない", async ({
  page,
  browserName,
}) => {
  // 書き換えの進み具合に合わせて別のタブを操作する、実時間に依存した重いシナリオで
  // ある。書き込みの速さが実行環境で変わるため、確認済みの Chromium だけで実行する。
  // 対象の処理はブラウザに依存しない JavaScript であり、WebKit の確認はほかの
  // シナリオが担う
  test.skip(browserName !== "chromium", "実時間に依存する重いシナリオは Chromium だけで実行する");

  // 書き換えの途中で別のタブが確定できるだけの時間が要る。既定の 60 秒では足りない
  // 環境があるため、タイムアウトを明示する
  test.setTimeout(180_000);

  // コンパクションの出力を before と after の差分で求めると、書き換えの最中に別の
  // タブが追記して確定させたセグメントも出力に含まれる。公開に失敗したときの退役が
  // そのセグメントまで一覧から外すと、その行が公開できなくなる
  const directory = `iceberg-compaction-race-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.compactionConcurrentAppendFailure(name),
    directory,
  );
  // コンパクションの公開が失敗している
  assert.notEqual(
    result["compactError"],
    "none",
    `コンパクションの公開が失敗していない: ${JSON.stringify(result)}`,
  );
  // 書き換えの出力は見つかったうえで公開に失敗している。出力が見つからない
  // エラーで止まると、公開の失敗を確かめたことにならない
  assert.ok(
    !String(result["compactError"]).includes("compaction output is missing"),
    `書き換えの出力を特定できずにコンパクションが中断している: ${JSON.stringify(result)}`,
  );
  // 書き換えが始まってから別のタブの追記が確定し、その追記が書き換えの完了より前に
  // 終わっている。この順序でなければ、確定したセグメントは after の一覧に入らない
  assert.ok(
    Number(result["rewriteStartedAtMs"]) >= 0,
    `書き換えの開始を確認できていない: ${JSON.stringify(result)}`,
  );
  assert.ok(
    Number(result["rewriteStartedAtMs"]) < Number(result["appendedAtMs"]),
    `書き換えの開始前に追記を確定している: ${JSON.stringify(result)}`,
  );
  assert.ok(
    Number(result["appendedAtMs"]) < Number(result["compactFinishedAtMs"]),
    `コンパクションの完了後に追記を確定している: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["rewriteInProgressAfterAppend"],
    true,
    `追記の確定時点で書き換えが終わっている: ${JSON.stringify(result)}`,
  );
  // 書き換えの間に別のタブが確定させたセグメントが、失敗後も一覧に残っている
  assert.equal(
    result["otherSegments"],
    1,
    `公開の失敗で、別のタブが確定させたセグメントまで退役させている: ${JSON.stringify(result)}`,
  );
  // セグメントのファイルも OPFS に残っている
  assert.equal(result["otherFilesExist"], true, "確定させたセグメントのファイルが削除されている");
  // 残ったセグメントを次のコミットで公開でき、その行を読める
  assert.equal(
    result["publishError"],
    "none",
    `確定させたセグメントを公開できない: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["readError"],
    "none",
    `確定させたセグメントの行を読めない: ${JSON.stringify(result)}`,
  );
  assert.equal(
    result["otherRows"],
    1,
    `確定させたセグメントの行が失われている: ${JSON.stringify(result)}`,
  );
});

test("別のタブが公開しないまま spec を A→B→A と戻したら、こちらの変更を拒否する", async ({
  page,
}) => {
  // 履歴の長さと定義が同じでも、エンジンの現在の spec だけが変わっている場合がある。
  // それを見落とすと、このタブが公開する default-spec-id と、エンジンが新しい行に使う
  // spec が食い違う
  const directory = `iceberg-switch-conflict-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    // 両方のタブが、同じ履歴 (hour) でテーブルを登録する
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが spec A (hour) で公開し、次に B (identity) へ変えて公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);

    // 2 つ目のタブが、公開された履歴を取り込んでから、まだ公開しないまま A へ戻す。
    // 履歴の長さは 2 のままで、エンジンが新しい行に使う spec だけが A になる
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ transform: "hour" }),
      ),
      0,
    );

    // 1 つ目のタブの現在の spec は B だが、エンジンの現在の spec は A になっている
    const rejection = await page.evaluate(async () => {
      try {
        await window.icebergExperiment.alterIcebergShared({
          column: "name",
          transform: "identity",
        });
        return "none";
      } catch (error) {
        return error instanceof Error ? error.name : String(error);
      }
    });
    assert.equal(rejection, "PartitionSpecMismatchError", "未公開の spec の切り替えを上書きした");

    // 2 つ目のタブが A を公開すると、どちらのタブも新しい現在の spec に揃う
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);
    const secondState = await second.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(secondState["defaultSpecId"], 0);
    // 1 つ目のタブも、公開された現在の spec を取り込んでから commit できる
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 4);
    const state = await page.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(state["defaultSpecId"], 0);
    assert.equal(state["specCount"], 2);
    // どちらのタブからも、すべての行を読める
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 4);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 4);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("deleteWhere の公開で spec の変更を完了し、別のタブの default-spec-id を巻き戻さない", async ({
  page,
}) => {
  // spec の変更は commit だけでなく、deleteWhere の公開でも完了する。変更を残したままに
  // すると、以後の読み直しでこのタブの古い現在の spec を優先し、別のタブが公開した
  // 新しい spec を巻き戻す
  const directory = `iceberg-delete-spec-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");

  const second = await page.context().newPage();
  try {
    await second.goto("/iceberg.html");
    await second.waitForFunction(() => typeof window.icebergExperiment === "object");
    await page.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);
    await second.evaluate((name) => window.icebergExperiment.openIcebergShared(name), directory);

    // 1 つ目のタブが、spec A (hour) で行を公開する
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 1);
    // spec を B (identity) へ変え、commit せずに deleteWhere で公開する
    assert.equal(
      await page.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ column: "name", transform: "identity" }),
      ),
      1,
    );
    assert.equal(await page.evaluate(() => window.icebergExperiment.deleteIcebergShared(1)), 1);
    const afterDelete = await page.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(afterDelete["defaultSpecId"], 1, "deleteWhere が spec の変更を公開していない");

    // 2 つ目のタブが履歴を取り込み、さらに別の spec C (day) を公開する
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 2);
    assert.equal(
      await second.evaluate(() =>
        window.icebergExperiment.alterIcebergShared({ transform: "day" }),
      ),
      2,
    );
    await second.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await second.evaluate(() => window.icebergExperiment.commitIcebergShared()), 3);

    // 1 つ目のタブは、deleteWhere で完了した spec の変更を残していないため、公開された
    // 新しい現在の spec を取り込んで commit する。追記は、別のタブの commit をまたいで
    // 未 flush のまま残らないよう、この commit の直前に置く。250 ms の自動 flush が
    // 別のタブの commit の前に届くと、このタブの追記がその版で公開され、版番号がずれる
    await page.evaluate(() => {
      window.icebergExperiment.appendIcebergShared();
    });
    assert.equal(await page.evaluate(() => window.icebergExperiment.commitIcebergShared()), 4);
    const state = await page.evaluate(() => window.icebergExperiment.icebergSpecState());
    assert.equal(state["defaultSpecId"], 2, "default-spec-id が古い spec に巻き戻っている");
    assert.equal(state["specCount"], 3);
    // 削除した 1 行を除いて、どちらのタブからもすべての行を読める
    assert.equal(await page.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
    assert.equal(await second.evaluate(() => window.icebergExperiment.readIcebergShared()), 2);
  } finally {
    await second.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await page.evaluate(() => window.icebergExperiment.closeIcebergShared()).catch(() => {});
    await second.close();
  }
});

test("スキーマ拡張の後に開き直したストアでも、コンパクションが中断しない", async ({ page }) => {
  // 開き直すと、エンジンは書き換えの入力と出力の両方を一覧へ戻す。カタログの現在の版が
  // 持つ来歴だけで書き直すと、来歴の無い入力を候補にしてしまい、コンパクションが中断する
  const directory = `iceberg-schema-reopen-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.schemaExtensionReopenCompaction(name),
    directory,
  );
  assert.equal(result["firstError"], "none", "開き直した後のコンパクションが中断した");
  assert.equal(result["first"], 1);
  assert.equal(result["secondError"], "none");
  assert.equal(result["count"], 2);
});

test("Iceberg ストアを二重に閉じても後処理が重複せず、閉じた後に開き直せる", async ({ page }) => {
  // 1 回目の close の完了を待たずに 2 回目を呼ぶ。2 回目が 1 回目の完了を待たずに
  // 解決すると、カタログの排他や開いているカタログが残り、同じタブで開き直せない
  const directory = `iceberg-close-twice-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.closeTwice(name),
    directory,
  );
  assert.equal(result["firstError"], "none", "1 回目の close が失敗している");
  assert.equal(result["secondError"], "none", "2 回目の close が失敗している");
  assert.equal(result["reopenError"], "none", "2 回目の close が 1 回目の完了を待っていない");
  assert.equal(result["rows"], 1, "閉じた後に開き直して行を読めない");
});

test("行リネージを持たない古いカタログのテーブルは期限切れにせず、ほかのテーブルの期限切れは続ける", async ({
  page,
}) => {
  // 古いカタログの記録では、データファイルに先頭の行 ID が無い。保守用のスナップショットを
  // 組み立てられないため、そのテーブルだけ期限切れの対象から外し、commit 全体を失敗させない
  const directory = `iceberg-old-lineage-expiry-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.oldLineageExpiry(name),
    directory,
  );
  assert.equal(result["commitError"], "none", "古いカタログのテーブルのせいで commit が失敗した");
  assert.equal(result["legacyCount"], 1, "行リネージの無いテーブルのデータが消えている");
  assert.equal(result["normalCount"], 0, "行リネージのあるテーブルが期限切れになっていない");
  assert.equal(
    result["oldDeleteCount"],
    1,
    "削除ベクターの来歴が無いテーブルが期限切れになっている",
  );
});

test("送信状態のデータベースを開けなかった後、同じインスタンスで開き直せる", async ({ page }) => {
  // 拒否された Promise をキャッシュすると、障害が解消した後も同じ失敗を返し続ける
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(() => window.icebergExperiment.pushStateRetry());
  assert.match(String(result["firstError"]), /version/u, "最初の失敗を確かめていない");
  assert.equal(result["retryError"], "", "失敗した Promise を残して再試行できなくなっている");
  assert.deepEqual(result["keys"], [], "開き直したデータベースの状態が違う");
});

test("ワーカーとの接続が失われたとき、開いているスナップショットの読み取りロックを解放する", async ({
  page,
}) => {
  // スナップショットを開いたままワーカーが止まると、カタログの読み取りロックを解放する
  // 手段がなくなり、同じタブでも別のタブでもストアを開き直せなくなる
  const directory = `iceberg-terminate-${crypto.randomUUID()}`;
  await page.goto("/iceberg.html");
  await page.waitForFunction(() => typeof window.icebergExperiment === "object");
  const result = await page.evaluate(
    (name) => window.icebergExperiment.icebergTerminate(name),
    directory,
  );
  assert.equal(result["reopenError"], "none", "ワーカー終了後にストアを開き直せない");
  assert.equal(result["rows"], 1, "開き直したストアから行を読めない");
});

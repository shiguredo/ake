import { assert, test } from "vite-plus/test";

import { pushTargetOf } from "../src/iceberg/store.ts";
import { icebergRestCatalogErrorOfResponse } from "../src/remote/iceberg_rest_catalog.ts";
import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import { readManifestList } from "../src/remote/manifest_list.ts";
import {
  appendSnapshot,
  assertCommitResponse,
  isDefinitiveCommitRejection,
  normalizePushStorePath,
  replacedFilePathsOf,
  pushStateKeyMatches,
} from "../src/remote/push.ts";
import { at, buildTwoPartitionRecord } from "./helpers/iceberg_records.ts";

test("push の保存先は省略時だけカタログに任せ、空の指定は拒否する", () => {
  assert.isUndefined(normalizePushStorePath());
  // 末尾のスラッシュを除くと空になる指定も、省略扱いにしない
  for (const storePath of ["", "/", "///"]) {
    assert.throws(() => {
      normalizePushStorePath(storePath);
    }, TypeError);
  }
  // 型検査を通さない呼び出しで、不正な型を省略扱いにしない
  assert.throws(() => {
    // @ts-expect-error 保存先には文字列だけを指定できる
    normalizePushStorePath(false);
  }, TypeError);
});

test("push の保存先は末尾のスラッシュの有無で変わらない", () => {
  // テーブル作成と増分送信の状態管理で同じルートを使う
  const storePath = "s3://warehouse/sales";
  assert.equal(normalizePushStorePath(`${storePath}///`), storePath);
  assert.equal(normalizePushStorePath(storePath), storePath);
});

test("送信状態のスコープは接続先の URL 表記を正規化する", () => {
  const options = {
    table: "events",
    namespace: ["webfeed"],
    remoteTable: "events",
    catalog: { uri: "https://CATALOG.EXAMPLE.COM:443/" },
    storage: { endpoint: "https://S3.EXAMPLE.COM:443/", region: "ap-northeast-1" },
  };
  const target = pushTargetOf("test", options);
  assert.equal(
    target.stateScope,
    JSON.stringify(["https://catalog.example.com", "", "https://s3.example.com", "ap-northeast-1"]),
  );
});

test("送信状態のキーは接続先の URL 表記を正規化して照合する", () => {
  const directory = "events";
  const target = { table: "events", namespace: ["webfeed"] };
  const stateScope = JSON.stringify([
    "https://catalog.example.com",
    "",
    "https://s3.example.com",
    "ap-northeast-1",
  ]);
  const keyOf = (catalog: string, storage: string): string =>
    JSON.stringify([
      directory,
      JSON.stringify([catalog, "", storage, "ap-northeast-1"]),
      undefined,
      ["webfeed"],
      "events",
    ]);
  const variants: readonly (readonly [string, string])[] = [
    ["https://catalog.example.com", "https://s3.example.com"],
    ["https://catalog.example.com/", "https://s3.example.com/"],
    ["https://CATALOG.EXAMPLE.COM:443", "https://S3.EXAMPLE.COM:443/"],
    ["https://catalog.example.com:443/path/..", "https://s3.example.com/./"],
  ];
  for (const [catalog, storage] of variants) {
    assert.isTrue(
      pushStateKeyMatches(keyOf(catalog, storage), directory, target, stateScope),
      `旧い表記のキーを検出する: catalog=${catalog}, storage=${storage}`,
    );
  }
  assert.isFalse(
    pushStateKeyMatches(
      keyOf("https://other.example.com", "https://s3.example.com"),
      directory,
      target,
      stateScope,
    ),
  );
  assert.isFalse(
    pushStateKeyMatches(
      JSON.stringify([directory, stateScope, "other-store", ["webfeed"], "events"]),
      directory,
      target,
      stateScope,
    ),
  );
});

test("前回送信時と同じパスでも、追加時の情報が変わったファイルを置き換えとして検出する", () => {
  const files = ["tables/events/p/0/000000.parquet", "tables/events/p/0/000001.parquet"];
  const previous = ["snapshot-1:row-0", "snapshot-1:row-10"];
  // 同じパスのまま追加時の snapshot や行 ID が変わったファイルだけを返す。
  assert.deepEqual(
    replacedFilePathsOf(files, previous, files, ["snapshot-2:row-20", "snapshot-1:row-10"]),
    files.slice(0, 1),
  );
  // パスも同一性も同じなら、置き換えではない。
  assert.deepEqual(replacedFilePathsOf(files, previous, files, previous), []);
  // 新しいパスは追加として扱い、置き換えには含めない。
  assert.deepEqual(
    replacedFilePathsOf(
      files,
      previous,
      [...files, "tables/events/p/0/000002.parquet"],
      [...previous, "snapshot-2:row-30"],
    ),
    [],
  );
});

test("要求そのものが拒否されたと確定できる 4xx だけ pending を外す", () => {
  // カタログが要求を拒否した場合、同じ要求を再送し続けても成功しない。
  for (const status of [400, 401, 403, 404, 405, 410, 413, 415, 422, 451]) {
    assert.isTrue(
      isDefinitiveCommitRejection(icebergRestCatalogErrorOfResponse(status, "")),
      `確定した拒否として扱う: status=${status}`,
    );
  }
  // 競合や一時的な失敗では、送信の成否が確定していないため pending を残す。
  for (const status of [408, 409, 425, 429, 500, 502, 503]) {
    assert.isFalse(
      isDefinitiveCommitRejection(icebergRestCatalogErrorOfResponse(status, "")),
      `pending を残す: status=${status}`,
    );
  }
  // ネットワークの失敗など、カタログのエラーではないものも pending を残す。
  for (const error of [new Error("network failed"), new TypeError("fetch failed")]) {
    assert.isFalse(isDefinitiveCommitRejection(error));
  }
});

test("commit 応答の現在の ID だけでなく、履歴に記録された追記を照合する", async () => {
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/test");
  const metadata = parseTableMetadataBytes(record.metadataBytes);
  const snapshot = at(metadata.snapshots, 0);
  assertCommitResponse(metadata, snapshot);
  // 応答の ID だけが一致しても、送った manifest と行 ID の範囲が確認できなければ保留する。
  for (const snapshots of [
    [],
    [snapshot, snapshot],
    [{ ...snapshot, manifestList: `${snapshot.manifestList}.other` }],
    [{ ...snapshot, parentSnapshotId: 42n }],
    [{ ...snapshot, sequenceNumber: 2n }],
    [{ ...snapshot, firstRowId: 1n }],
    [{ ...snapshot, addedRows: 0n }],
  ]) {
    assert.throws(() => {
      assertCommitResponse({ ...metadata, snapshots }, snapshot);
    }, /pending snapshot/u);
  }
  assert.throws(() => {
    assertCommitResponse({ ...metadata, currentSnapshotId: snapshot.snapshotId + 1n }, snapshot);
  }, /different snapshot/u);
});

test("差分の summary は、追加した分と、引き継いだ manifest を含む総計を分ける", async () => {
  const first = await buildTwoPartitionRecord(0n, "s3://warehouse/first");
  const second = await buildTwoPartitionRecord(5n, "s3://warehouse/second");
  const parent = at(parseTableMetadataBytes(first.metadataBytes).snapshots, 0);
  const added = at(parseTableMetadataBytes(second.metadataBytes).snapshots, 0);
  const manifests = await readManifestList(first.manifestListBytes);
  const snapshot = appendSnapshot(added, parent, manifests);
  assert.equal(snapshot.parentSnapshotId, parent.snapshotId);
  assert.equal(snapshot.firstRowId, 5n);
  assert.equal(snapshot.addedRows, 5n);
  assert.equal(snapshot.summary["added-records"], "5");
  assert.equal(snapshot.summary["added-data-files"], "2");
  assert.equal(snapshot.summary["total-records"], "10");
  assert.equal(snapshot.summary["total-data-files"], "4");
  const bytes = [...first.dataFiles, ...second.dataFiles].reduce(
    (sum, file) => sum + BigInt(file.sizeInBytes),
    0n,
  );
  assert.equal(snapshot.summary["total-files-size"], bytes.toString());

  // 他の書き手が親の集計を省略していても、行数とファイル数は manifest から分かる。
  // サイズだけはデータファイルの合計を復元できないので、誤った総計を載せない。
  const withoutTotals = appendSnapshot(
    added,
    { ...parent, summary: { operation: "append" } },
    manifests,
  );
  assert.equal(withoutTotals.summary["total-records"], "10");
  assert.equal(withoutTotals.summary["total-data-files"], "4");
  assert.notProperty(withoutTotals.summary, "total-files-size");

  // 他の書き手が manifest をまとめた際の existing は含め、deleted は含めない。
  // long の集計では、Number で正確に表現できる範囲を越えても端数を落とさない。
  const large = "9007199254740993";
  const merged = appendSnapshot(added, { ...parent, summary: { "total-files-size": large } }, [
    {
      ...at(manifests, 0),
      addedRows: "2",
      addedDataFiles: 1,
      existingRows: large,
      existingDataFiles: 2,
      deletedRows: "4",
      deletedDataFiles: 1,
    },
  ]);
  assert.equal(merged.summary["total-records"], "9007199254741000");
  assert.equal(merged.summary["total-data-files"], "5");
  const addedBytes = second.dataFiles.reduce((sum, file) => sum + BigInt(file.sizeInBytes), 0n);
  assert.equal(merged.summary["total-files-size"], (BigInt(large) + addedBytes).toString());
});

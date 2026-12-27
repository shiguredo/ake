// 確定済みセグメントのパスを解釈する。

import { assert, test } from "vite-plus/test";

import { parseSealedSegmentPath } from "../src/segment_path.ts";

test("書き直したセグメントの置き換え元の範囲を記録したパスも解釈する", () => {
  for (const path of [
    // 単一の入力を書き直した出力
    "tables/events/p/0/000003-r0-0.parquet",
    // 書き直した出力をさらにまとめた出力
    "tables/events/p/0/000001-000003-r0-0.parquet",
    // 複数の置き換え元を記録した出力
    "tables/events/p/0/000001-000003-r0-0-r5-7.parquet",
    "tables/events/p/0/000007-r18446744073709551615-18446744073709551615.parquet",
  ]) {
    const partition = parseSealedSegmentPath(path);
    assert.isDefined(partition, `確定済みセグメントとして解釈できない: path=${path}`);
    assert.equal(partition?.table, "events");
  }
});

test("書き直し元の連番や時間キーをエンジンが復元できないパスは回収対象にしない", () => {
  for (const path of [
    "tables/events/p/0/000007-r5-3.parquet",
    "tables/events/p/0/000007-r03-5.parquet",
    "tables/events/p/0/000007-r3-5-8.parquet",
    "tables/events/p/0/000007-r3-5-r8-6.parquet",
    "tables/events/p/0/000007-r3-18446744073709551616.parquet",
    "tables/events/p/18446744073709551616/000007.parquet",
  ]) {
    assert.isUndefined(parseSealedSegmentPath(path), `不正なパスを受け入れた: ${path}`);
  }
});

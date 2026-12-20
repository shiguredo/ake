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
  ]) {
    const partition = parseSealedSegmentPath(path);
    assert.isDefined(partition, `確定済みセグメントとして解釈できない: path=${path}`);
    assert.equal(partition?.table, "events");
  }
});

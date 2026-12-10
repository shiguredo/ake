// リテンションの境界と、物理削除の対象になるパスを検証する。

import { assert, test } from "vite-plus/test";

import { expiryCutoffOf, partitionEndOf } from "../src/iceberg/retention.ts";
import { parseSealedSegmentPath } from "../src/segment-path.ts";

test("パーティションの終了時刻と起動後の猶予の両方で期限を判定する", () => {
  const retention = { maxAgeMs: 2000, tableMaxAgeMs: { debug: 1000 } };
  const wallMs = 10_000;
  // このパーティションは起動時の実時計では期限切れに見えるが、猶予の間は外さない。
  assert.isUndefined(expiryCutoffOf(retention, "debug", { wallMs, elapsedMs: 999 }));
  assert.equal(expiryCutoffOf(retention, "debug", { wallMs, elapsedMs: 1000 }), 10_000n);
  assert.isUndefined(expiryCutoffOf(retention, "events", { wallMs, elapsedMs: 1999 }));
  assert.isUndefined(
    expiryCutoffOf({ tableMaxAgeMs: { debug: 1000 } }, "events", { wallMs, elapsedMs: 2000 }),
  );

  // 稼働中に書いた行の期限は、パーティションの終了時刻から保持期間だけ経過した時点である。
  const boundary = partitionEndOf(
    "tables/debug/partition_ms=500/partition_start_ms=10000/000000.parquet",
  );
  assert.equal(boundary, 10_500n);
  assert.equal(expiryCutoffOf(retention, "debug", { wallMs, elapsedMs: 1499 }), boundary - 1n);
  assert.equal(expiryCutoffOf(retention, "debug", { wallMs, elapsedMs: 1500 }), boundary);
});

test("物理削除は有効な確定済みセグメントのパスに限定する", () => {
  const partition = "tables/debug/partition_ms=500/partition_start_ms=10000";
  const parsed = parseSealedSegmentPath(`${partition}/000000-000002.parquet`);
  assert.deepEqual(parsed, { table: "debug", partitionMs: 500n, partitionStartMs: 10_000n });
  for (const invalid of [
    `${partition}/000000.parquet.tmp`,
    `${partition}/000002-000000.parquet`,
    `${partition}/18446744073709551616.parquet`,
    `${partition}/000000.parquet\n`,
    `${partition}/../000000.parquet`,
    "tables/debug/metadata/v1.metadata.json",
  ]) {
    assert.isUndefined(
      parseSealedSegmentPath(invalid),
      `不正なパスを受け入れた: ${JSON.stringify(invalid)}`,
    );
  }
});

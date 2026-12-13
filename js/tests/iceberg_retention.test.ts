// リテンションの境界と、物理削除の対象になるパスを検証する。

import { assert, test } from "vite-plus/test";

import { expiryCutoffOf, minimumWindowMsOf, partitionEndOf } from "../src/iceberg/retention.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";

/** テストで使うテーブルの partition spec (受け付けた時刻の 1 時間ごと) */
const HOUR_SPEC = [{ transform: "hour" } as const];

/** spec ID から spec を引く。spec 0 だけを持つテーブルである */
function specOf(specId: number): readonly { readonly transform: "hour" }[] | undefined {
  return specId === 0 ? HOUR_SPEC : undefined;
}

/** パーティションの終了時刻を取得し、取得できなければテストを失敗させる */
function requiredPartitionEnd(path: string): bigint {
  const end = partitionEndOf({ relativePath: path }, specOf);
  if (end === undefined) {
    assert.fail(`パーティションの終了時刻を取得できない: path=${path}`);
  }
  return end;
}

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
  // パスには幅が入っていないため、幅はテーブルの partition spec の時間 transform から取る
  const boundary = requiredPartitionEnd("tables/debug/p/10000/000000.parquet");
  assert.equal(boundary, 3_610_000n);
  assert.equal(
    expiryCutoffOf(retention, "debug", { wallMs: Number(boundary) - 1, elapsedMs: 1000 }),
    boundary - 1n,
  );
  assert.equal(
    expiryCutoffOf(retention, "debug", { wallMs: Number(boundary), elapsedMs: 1000 }),
    boundary,
  );
  // 期限の判定に使えないパスは例外にせず、対象外にする
  assert.isUndefined(
    partitionEndOf({ relativePath: "tables/debug/not-a-segment.parquet" }, specOf),
  );
  // 時間 transform のフィールドを持たない spec では、終了時刻を決めない
  assert.isUndefined(
    partitionEndOf({ relativePath: "tables/debug/p/10000/000000.parquet" }, () => [
      { column: "label", transform: "identity" },
    ]),
  );
});

test("物理削除は有効な確定済みセグメントのパスに限定する", () => {
  const partition = "tables/debug/p/10000";
  const parsed = parseSealedSegmentPath(`${partition}/000000-000002.parquet`);
  assert.deepEqual(parsed, { table: "debug", partitionStartMs: 10_000n });
  for (const invalid of [
    `${partition}/000000.parquet.tmp`,
    `${partition}/000002-000000.parquet`,
    `${partition}/18446744073709551616.parquet`,
    `${partition}/000000.parquet\n`,
    `${partition}/../000000.parquet`,
    "tables/debug/metadata/v1.metadata.json",
    // Hive 形式の旧パスは、パーティションのディレクトリが `p` ではないため受け付けない
    "tables/debug/partition_ms=500/partition_start_ms=10000/000000.parquet",
  ]) {
    assert.isUndefined(
      parseSealedSegmentPath(invalid),
      `不正なパスを受け入れた: ${JSON.stringify(invalid)}`,
    );
  }
});

test("時間 transform のウィンドウの最小幅は、保持期間の検証に使う単位になる", () => {
  // hour は 1 時間、day は 1 日、month は最小の 28 日である。Rust 側の
  // `PartitionTransform::minimum_window_ms` と同じ値を使う
  assert.equal(minimumWindowMsOf("hour"), 3_600_000);
  assert.equal(minimumWindowMsOf("day"), 86_400_000);
  assert.equal(minimumWindowMsOf("month"), 28 * 86_400_000);
  // 時間 transform でない場合と、分からない変換は単位を持たない
  assert.isUndefined(minimumWindowMsOf("identity"));
  assert.isUndefined(minimumWindowMsOf("bucket[16]"));
  // 時間 transform のフィールドが無い spec も単位を持たない
  const noTimeTransform: string | undefined = undefined;
  assert.isUndefined(minimumWindowMsOf(noTimeTransform));
});

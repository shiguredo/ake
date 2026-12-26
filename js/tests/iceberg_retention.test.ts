// リテンションの境界と、物理削除の対象になるパスを検証する。

import { assert, test } from "vite-plus/test";

import { encodeBase64Url } from "../src/base64url.ts";
import {
  expiryCutoffOf,
  minimumWindowMsOf,
  oldestCapacityWindowOf,
  partitionEndOf,
  partitionPreviousSnapshots,
  partitionSnapshotsByData,
  snapshotAtTime,
} from "../src/iceberg/retention.ts";
import type { PartitionDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";

/** テストで使うテーブルの partition spec (受け付けた時刻の 1 時間ごと) */
const HOUR_SPEC = [{ transform: "hour" } as const];

/** String の identity transform だけを持つ partition spec */
const STRING_IDENTITY_SPEC = [{ column: "kind", transform: "identity" } as const];

/** テスト用のデータファイル。指定した開始時刻の hour パーティションに置く */
function dataFile(
  startMs: number,
  name: string,
): { relativePath: string; partitionStartMs: number } {
  return { relativePath: `tables/a/p/${startMs}/${name}.parquet`, partitionStartMs: startMs };
}

/** spec ID から spec を引く。spec 0 だけを持つテーブルである */
function specOf(specId: number): readonly { readonly transform: "hour" }[] | undefined {
  return specId === 0 ? HOUR_SPEC : undefined;
}

/** 全テーブルが hour の spec 0 だけを持つ場合の、テーブル付きの spec 取得 */
function hourSpecOfTable(_table: string, specId: number) {
  return specOf(specId);
}

/** spec 0 と spec 1 のどちらも hour を持つテーブルの、テーブル付きの spec 取得 */
function evolvedHourSpecOfTable(_table: string, specId: number) {
  return specId === 0 || specId === 1 ? HOUR_SPEC : undefined;
}

/** テーブル a は hour、テーブル b は day の spec 0 を持つ場合の spec 取得 */
function hourOrDaySpecOfTable(table: string, specId: number) {
  if (specId !== 0) {
    return;
  }
  return table === "a" ? HOUR_SPEC : [{ transform: "day" } as const];
}

/** spec 0 を hour、spec 1 を string identity とするテーブルの spec。spec を変更したテーブルを表す */
const EVOLVED_SPECS: ReadonlyMap<number, readonly PartitionDefinition[]> = new Map<
  number,
  readonly PartitionDefinition[]
>([
  [0, HOUR_SPEC],
  [1, STRING_IDENTITY_SPEC],
]);

/** spec ID から spec を引く。spec 0 は hour、spec 1 は string identity である */
function evolvedSpecOf(specId: number) {
  return EVOLVED_SPECS.get(specId);
}

/** パーティションの終了時刻を取得し、取得できなければテストを失敗させる */
function requiredPartitionEnd(path: string): bigint {
  const end = partitionEndOf({ relativePath: path }, specOf);
  if (end === undefined) {
    assert.fail(`パーティションの終了時刻を取得できない: path=${path}`);
  }
  return end;
}

/** スナップショットの公開時刻を取り出す */
function updatedAt(version: { readonly lastUpdatedMs: number }): number {
  return version.lastUpdatedMs;
}

test("パーティションの終了時刻と起動後の猶予の両方で期限を判定する", () => {
  const wallMs = 10_000;
  // このパーティションは起動時の実時計では期限切れに見えるが、猶予の間は外さない。
  assert.isUndefined(expiryCutoffOf(1000, { wallMs, elapsedMs: 999 }));
  assert.equal(expiryCutoffOf(1000, { wallMs, elapsedMs: 1000 }), 10_000n);
  assert.isUndefined(expiryCutoffOf(2000, { wallMs, elapsedMs: 1999 }));

  // 稼働中に書いた行の期限は、パーティションの終了時刻から保持期間だけ経過した時点である。
  // パスには幅が入っていないため、幅はテーブルの partition spec の時間 transform から取る
  const boundary = requiredPartitionEnd("tables/debug/p/10000/000000.parquet");
  assert.equal(boundary, 3_610_000n);
  assert.equal(
    expiryCutoffOf(1000, { wallMs: Number(boundary) - 1, elapsedMs: 1000 }),
    boundary - 1n,
  );
  assert.equal(expiryCutoffOf(1000, { wallMs: Number(boundary), elapsedMs: 1000 }), boundary);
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

test("U+FEFF で始まる string identity のパスを、spec 0 にフォールバックせずに扱う", () => {
  // spec 0 は hour、spec 1 は string identity のテーブルである。U+FEFF で始まる値の
  // 保存パスは、先頭の U+FEFF を復号で除去すると base64url として一致しなくなり、
  // パスの解析に失敗する。その場合 spec 0 にフォールバックし、値 transform の
  // パーティションを時間パーティションとして扱ってしまう。
  const path = `tables/events/p/v1_s_${encodeBase64Url("\uFEFF")}/000000.parquet`;
  // 値 transform のパーティションは時間を持たないため、終了時刻は決まらない
  assert.isUndefined(partitionEndOf({ relativePath: path, partitionStartMs: 0 }, evolvedSpecOf));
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

test("スナップショットは件数と最大期間の両方で保持する", () => {
  // 公開から 0、1000、2000、3000 ミリ秒の版がある。新しい版を公開する直前を考える
  const versions = [0, 1000, 2000, 3000].map((lastUpdatedMs) => ({ lastUpdatedMs }));

  // 最新 2 版を残す設定では、直前の 1 版は件数で残る。最大期間 2500 ミリ秒では、
  // 2000 と 3000 の版も期間内なので残る
  assert.deepEqual(partitionPreviousSnapshots(versions, updatedAt, 2, 2500, 4000), {
    retained: versions.slice(2),
    expired: versions.slice(0, 2),
  });

  // 最大期間に 0 を指定した場合は、期間で残さず、件数だけで決める
  assert.deepEqual(partitionPreviousSnapshots(versions, updatedAt, 2, 0, 4000), {
    retained: versions.slice(3),
    expired: versions.slice(0, 3),
  });

  // 件数の下限が 1 でも、期間を指定すれば期間内の過去版が残る
  assert.deepEqual(partitionPreviousSnapshots(versions, updatedAt, 1, 2500, 4000), {
    retained: versions.slice(2),
    expired: versions.slice(0, 2),
  });

  // 最新版だけを残す場合は、時計が戻って過去版の公開時刻が現在以降になっても残さない
  assert.deepEqual(partitionPreviousSnapshots(versions, updatedAt, 1, 0, 2000), {
    retained: [],
    expired: versions,
  });
});

test("保持期間の境界にある版はメタデータに残し、同じ公開では回収対象にしない", () => {
  // 実時計の調整で公開時刻が前後しても、途中の版だけを外し、直前の 1 版は件数で残す
  const versions = [2000, 1999, 1000].map((lastUpdatedMs) => ({ lastUpdatedMs }));
  const { retained, expired } = partitionPreviousSnapshots(versions, updatedAt, 2, 2000, 4000);
  assert.deepEqual(retained, [{ lastUpdatedMs: 2000 }, { lastUpdatedMs: 1000 }]);
  assert.deepEqual(expired, [{ lastUpdatedMs: 1999 }]);
});

test("コンパクションの前後でパスが変わっても、期限切れのデータを含む版だけを外す", () => {
  // 現行版にないファイルも、各版が参照するパーティションで判定する。
  const fresh = { path: "fresh", end: 2 };
  const empty = { dataFiles: [] };
  const before = { dataFiles: [fresh, { path: "input", end: 1 }] };
  const after = { dataFiles: [{ path: "output", end: 1 }] };
  const current = { dataFiles: [fresh] };
  assert.deepEqual(
    partitionSnapshotsByData(
      [empty, before, after, current],
      (file: typeof fresh) => file.end <= 1,
    ),
    { retained: [empty, current], expired: [before, after] },
  );
});

test("時刻指定は snapshot-log と同じく、最後の欠番より前の版へ遡らない", () => {
  // v1 は版指定では読めるが、v2 が失効した後は v1 を v2 の代わりに返してはならない。
  const versions = [
    { version: 1, time: 1 },
    { version: 3, time: 3 },
    { version: 4, time: 4 },
  ];
  const at = (time: number) => snapshotAtTime(versions, (record) => record.time, time);
  assert.equal(at(1), undefined);
  assert.equal(at(2), undefined);
  assert.equal(at(3), versions[1]);
  assert.equal(at(4), versions[2]);
});

test("容量の候補は完了済みの時間ウィンドウを古い順に選び、現在と未来は残す", () => {
  const hour = 3_600_000;
  const logicalWallMs = BigInt(2 * hour);
  const a0 = dataFile(0, "000000");
  const a1 = dataFile(hour, "000000");
  const a2 = dataFile(2 * hour, "000000");
  const a3 = dataFile(3 * hour, "000000");
  const b0 = { relativePath: "tables/b/p/0/000000.parquet", partitionStartMs: 0 };
  const tables = [
    { table: "a", files: [a0, a1, a2, a3] },
    { table: "b", files: [b0] },
  ];

  // 終了時刻が同じウィンドウは、テーブル名の昇順で先に選ぶ
  const oldest = oldestCapacityWindowOf(tables, hourSpecOfTable, logicalWallMs, new Set());
  assert.equal(oldest?.table, "a");
  assert.equal(oldest?.startMs, 0n);
  assert.deepEqual(oldest?.files, [a0]);

  // 時間で落とすファイルを除くと、次に古いウィンドウを選ぶ
  const next = oldestCapacityWindowOf(
    tables,
    hourSpecOfTable,
    logicalWallMs,
    new Set([a0.relativePath]),
  );
  assert.equal(next?.table, "b");
  assert.equal(next?.startMs, 0n);

  // 現在と未来のウィンドウは、終了時刻がロジカルウォールより後なので候補にしない
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: [a2, a3] }],
      hourSpecOfTable,
      logicalWallMs,
      new Set(),
    ),
  );

  // 終了時刻がロジカルウォールと同じウィンドウは、完了済みとして候補にする
  const boundary = oldestCapacityWindowOf(
    [{ table: "a", files: [a1] }],
    hourSpecOfTable,
    logicalWallMs,
    new Set(),
  );
  assert.deepEqual(boundary?.files, [a1]);
});

test("複合パーティションは同じ時間ウィンドウの値パーティションをまとめて候補にする", () => {
  const hour = 3_600_000;
  const composite = [{ transform: "hour" }, { column: "kind", transform: "identity" }] as const;
  const files = [
    { relativePath: "tables/a/p/t0.s_QQ/000000.parquet", partitionStartMs: 0 },
    { relativePath: "tables/a/p/t0.s_Qg/000000.parquet", partitionStartMs: 0 },
    { relativePath: "tables/a/p/t3600000.s_QQ/000000.parquet", partitionStartMs: hour },
  ];
  const oldest = oldestCapacityWindowOf(
    [{ table: "a", files }],
    () => composite,
    BigInt(2 * hour),
    new Set(),
  );
  assert.equal(oldest?.startMs, 0n);
  assert.deepEqual(oldest?.files, files.slice(0, 2));
});

test("値 transform だけの spec と開始時刻のないファイルは容量の候補にしない", () => {
  const valueOnly = [{ relativePath: "tables/a/p/s_QQ/000000.parquet", partitionStartMs: 0 }];
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: valueOnly }],
      () => STRING_IDENTITY_SPEC,
      10_000n,
      new Set(),
    ),
  );
  const missingStart = [{ relativePath: "tables/a/p/t0.s_QQ/000000.parquet" }];
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: missingStart }],
      () => [{ transform: "hour" }, { column: "kind", transform: "identity" }],
      10_000n,
      new Set(),
    ),
  );
});

test("partition evolution の spec をまたいで時間ウィンドウを分けて選ぶ", () => {
  const spec0 = { relativePath: "tables/a/p/0/000000.parquet", partitionStartMs: 0 };
  const spec1 = { relativePath: "tables/a/p/v1_0/000000.parquet", partitionStartMs: 0 };
  const tables = [{ table: "a", files: [spec0, spec1] }];

  // 同じ開始時刻と終了時刻でも、spec が違えば別のウィンドウとして扱う
  const oldest = oldestCapacityWindowOf(tables, evolvedHourSpecOfTable, 3_600_000n, new Set());
  assert.equal(oldest?.specId, 0);
  assert.deepEqual(oldest?.files, [spec0]);

  // spec 0 を除くと、spec 1 のウィンドウが候補になる
  const next = oldestCapacityWindowOf(
    tables,
    evolvedHourSpecOfTable,
    3_600_000n,
    new Set([spec0.relativePath]),
  );
  assert.equal(next?.specId, 1);
  assert.deepEqual(next?.files, [spec1]);
});

test("テーブルごとの spec の時間 transform で終了時刻を決める", () => {
  const hour = 3_600_000;
  const day = 24 * hour;
  const fileA = { relativePath: "tables/a/p/0/000000.parquet", partitionStartMs: 0 };
  const fileB = { relativePath: "tables/b/p/0/000000.parquet", partitionStartMs: 0 };
  const oldest = oldestCapacityWindowOf(
    [
      { table: "a", files: [fileA] },
      { table: "b", files: [fileB] },
    ],
    hourOrDaySpecOfTable,
    BigInt(day),
    new Set(),
  );
  // 同じ開始時刻でも、テーブル a は hour、テーブル b は day の終了時刻を使う
  assert.equal(oldest?.table, "a");
  assert.equal(oldest?.endMs, BigInt(hour));
});

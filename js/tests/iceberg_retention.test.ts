// リテンションの境界と、物理削除の対象になるパスを検証する。

import { parquetReadObjects } from "hyparquet";
import { assert, test } from "vite-plus/test";

import { encodeBase64Url } from "../src/base64url.ts";
import { partitionHistoryOfMetadata } from "../src/iceberg/catalog_schema.ts";
import {
  expiryCutoffOf,
  isTimeExpired,
  minimumWindowMsOf,
  oldestCapacityWindowOf,
  partitionEndOf,
  partitionPreviousSnapshots,
  partitionSnapshotsByData,
  snapshotAtTime,
} from "../src/iceberg/retention.ts";
import { columnsFromBatch, fieldsOf } from "../src/schema.ts";
import type { PartitionDefinition } from "../src/schema.ts";
import { parseSealedSegmentPath } from "../src/segment_path.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  HOUR_MS,
  TABLE,
  dataFilesOf,
  snapshotWithCatalog,
  startTestEngine,
} from "./helpers/iceberg_records.ts";
import { decompressZstd } from "./helpers/zstd.ts";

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
  const boundary = requiredPartitionEnd("tables/debug/p/3600000/000000.parquet");
  assert.equal(boundary, 7_200_000n);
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
    partitionEndOf({ relativePath: "tables/debug/p/3600000/000000.parquet" }, () => [
      { column: "label", transform: "identity" },
    ]),
  );
});

// Date の上限は 275760 年 9 月 13 日。月初は表せても、翌月の 1 日は表せない。
const lastMonthStartMs = Date.UTC(275_760, 8, 1);
// hour の境界には揃っていても、整数を正確に表せる範囲を超えている。
const unsafeStartMs = 3_000_000_000 * HOUR_MS;

test.each([
  { reason: "パスを解析できない", key: "v1_broken", startMs: 0, spec: HOUR_SPEC },
  { reason: "単一キーが時刻でない", key: "s_QQ", startMs: 0, spec: HOUR_SPEC },
  { reason: "単一キーの時刻と異なる", key: "7200000", startMs: 0, spec: HOUR_SPEC },
  {
    reason: "複合キーの時刻と異なる",
    key: "s_QQ.t7200000",
    startMs: 0,
    spec: [...STRING_IDENTITY_SPEC, ...HOUR_SPEC],
  },
  {
    reason: "取り込み時刻の位置が異なる",
    key: "t0.s_QQ",
    startMs: 0,
    spec: [...STRING_IDENTITY_SPEC, ...HOUR_SPEC],
  },
  {
    reason: "値の位置に時刻がある",
    key: "t0.t0",
    startMs: 0,
    spec: [...HOUR_SPEC, ...STRING_IDENTITY_SPEC],
  },
  {
    reason: "文字列が正準な表現でない",
    key: "t0.s_QR",
    startMs: 0,
    spec: [...HOUR_SPEC, ...STRING_IDENTITY_SPEC],
  },
  {
    reason: "bucket の値が分割数以上",
    key: "t0.bucket_4",
    startMs: 0,
    spec: [...HOUR_SPEC, { column: "kind", transform: "bucket[4]" } as const],
  },
  {
    reason: "void は入力値が NULL でも void でなければならない",
    key: "t0.null",
    startMs: 0,
    spec: [...HOUR_SPEC, { column: "kind", transform: "void" } as const],
  },
  {
    reason: "列由来の day の値が日付の境界でない",
    key: "t0.t3600000",
    startMs: 0,
    spec: [...HOUR_SPEC, { column: "event_at", transform: "day" } as const],
  },
  {
    reason: "複合キーのフィールド数が異なる",
    key: "t0.s_QQ.s_Qg",
    startMs: 0,
    spec: [...HOUR_SPEC, ...STRING_IDENTITY_SPEC],
  },
  { reason: "開始時刻が負数", key: "0", startMs: -HOUR_MS, spec: HOUR_SPEC },
  { reason: "開始時刻が小数", key: "0", startMs: 0.5, spec: HOUR_SPEC },
  {
    reason: "hour の値が Iceberg の int の範囲を超える",
    key: String(2_147_483_648 * HOUR_MS),
    startMs: 2_147_483_648 * HOUR_MS,
    spec: HOUR_SPEC,
  },
  {
    reason: "開始時刻が安全な整数の範囲を超える",
    key: String(unsafeStartMs),
    startMs: unsafeStartMs,
    spec: HOUR_SPEC,
  },
  { reason: "hour の境界でない", key: "10000", startMs: 10_000, spec: HOUR_SPEC },
  {
    reason: "day の境界でない",
    key: String(HOUR_MS),
    startMs: HOUR_MS,
    spec: [{ transform: "day" } as const],
  },
  {
    reason: "month の境界でない",
    key: String(24 * HOUR_MS),
    startMs: 24 * HOUR_MS,
    spec: [{ transform: "month" } as const],
  },
  {
    reason: "終了時刻が日付の範囲を超える",
    key: String(lastMonthStartMs),
    startMs: lastMonthStartMs,
    spec: [{ transform: "month" } as const],
  },
])("カタログの異常を時間と容量の削除対象にしない: $reason", ({ key, startMs, spec }) => {
  const file = { relativePath: `tables/a/p/${key}/000000.parquet`, partitionStartMs: startMs };
  const history = [spec];
  const lookup = (id: number) => history[id];
  // 十分に遅い締め切りでも、壊れた記録から削除候補を作らない。
  const deadline = BigInt(unsafeStartMs) + BigInt(HOUR_MS);
  assert.isUndefined(partitionEndOf(file, lookup));
  assert.isFalse(isTimeExpired(file, lookup, deadline));
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: [file] }],
      (_table, id) => lookup(id),
      deadline,
      new Set(),
    ),
  );
});

test("二つの day が正しい値でも、記録が発生日だけに一致する場合は期限を求めない", () => {
  const spec = [{ transform: "day" }, { column: "event_at", transform: "day" }] as const;
  const lookup = () => spec;
  const relativePath = "tables/a/p/t86400000.t0/000000.parquet";
  // 取り込み日の記録がパスと一致するときだけ、取り込みウィンドウの終了を求める。
  assert.equal(
    partitionEndOf({ relativePath, partitionStartMs: 86_400_000 }, lookup),
    BigInt(2 * 86_400_000),
  );
  // 記録が発生日の値にだけ一致する場合は、取り込み日の根拠にならない。
  assert.isUndefined(partitionEndOf({ relativePath, partitionStartMs: 0 }, lookup));
  assert.isUndefined(partitionEndOf({ relativePath }, lookup));
});

test("パス構文のキャッシュは spec と記録の照合結果を変えない", () => {
  const relativePath = "tables/a/p/0/000000.parquet";
  const hour = [{ transform: "hour" }] as const;
  const day = [{ transform: "day" }] as const;
  assert.equal(
    partitionEndOf({ relativePath, partitionStartMs: 0 }, () => hour),
    BigInt(HOUR_MS),
  );
  // 同じパスでも、spec が異なれば終了時刻は変わる。
  assert.equal(
    partitionEndOf({ relativePath, partitionStartMs: 0 }, () => day),
    BigInt(24 * HOUR_MS),
  );
  // 同じパスと spec でも、記録が開始時刻と異なれば対象外にする。
  assert.isUndefined(partitionEndOf({ relativePath, partitionStartMs: HOUR_MS }, () => hour));
});

test("時間 transform の上限と月初の境界を受理し、境界外を拒否する", () => {
  const hourMax = 2_147_483_647 * HOUR_MS;
  const hourSpec = [{ transform: "hour" }] as const;
  assert.equal(
    partitionEndOf(
      {
        relativePath: `tables/a/p/${hourMax}/000000.parquet`,
        partitionStartMs: hourMax,
      },
      () => hourSpec,
    ),
    BigInt(hourMax + HOUR_MS),
  );
  assert.isUndefined(
    partitionEndOf(
      {
        relativePath: `tables/a/p/${2_147_483_648 * HOUR_MS}/000000.parquet`,
        partitionStartMs: 2_147_483_648 * HOUR_MS,
      },
      () => hourSpec,
    ),
  );
  const monthStart = Date.UTC(2024, 0, 1);
  const monthSpec = [{ transform: "month" }] as const;
  assert.equal(
    partitionEndOf(
      { relativePath: `tables/a/p/${monthStart}/000000.parquet`, partitionStartMs: monthStart },
      () => monthSpec,
    ),
    BigInt(Date.UTC(2024, 1, 1)),
  );
  assert.isUndefined(
    partitionEndOf(
      {
        relativePath: `tables/a/p/${monthStart + HOUR_MS}/000000.parquet`,
        partitionStartMs: monthStart + HOUR_MS,
      },
      () => monthSpec,
    ),
  );
});

test("day の開始時刻は安全整数内の最後の境界だけを受理する", () => {
  const dayMs = 24 * HOUR_MS;
  const lastSafeDayStart = Math.floor(Number.MAX_SAFE_INTEGER / dayMs) * dayMs;
  const daySpec = [{ transform: "day" }] as const;
  assert.equal(
    partitionEndOf(
      {
        relativePath: `tables/a/p/${lastSafeDayStart}/000000.parquet`,
        partitionStartMs: lastSafeDayStart,
      },
      () => daySpec,
    ),
    BigInt(lastSafeDayStart + dayMs),
  );
  assert.isUndefined(
    partitionEndOf(
      {
        relativePath: `tables/a/p/${lastSafeDayStart + dayMs}/000000.parquet`,
        partitionStartMs: lastSafeDayStart + dayMs,
      },
      () => daySpec,
    ),
  );
});

test.each([
  { name: "0", specId: 0, hours: 1 },
  { name: "v1_0", specId: 1, hours: 24 },
])("パスの spec ID とセグメントの記録を照合する: $name", ({ name, specId, hours }) => {
  // 開始時刻だけでは hour と day を区別できない。両方の spec が履歴にあっても、
  // パスと記録のどちらか片方の spec を選んで削除してはならない。
  const specs = [HOUR_SPEC, [{ transform: "day" }]] as const;
  const lookup = (id: number) => specs[id];
  const file = {
    relativePath: `tables/a/p/${name}/000000.parquet`,
    partitionStartMs: 0,
    partitionSpecId: specId,
  };
  const deadline = BigInt(hours * HOUR_MS);
  assert.equal(partitionEndOf(file, lookup, "a"), deadline);
  const mismatch = { ...file, partitionSpecId: 1 - specId };
  assert.isUndefined(partitionEndOf(mismatch, lookup, "a"));
  assert.isFalse(isTimeExpired(mismatch, lookup, deadline, "a"));
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: [mismatch] }],
      (_table, id) => lookup(id),
      deadline,
      new Set(),
    ),
  );
});

test("bucket の最後の値、NULL、void の配置はいずれも同じ取り込み期限を使う", () => {
  const spec = [
    ...HOUR_SPEC,
    { column: "kind", transform: "bucket[4]" },
    { column: "unused", transform: "void" },
  ] as const;
  for (const value of ["bucket_3", "null"]) {
    const file = {
      relativePath: `tables/a/p/t0.${value}.void/000000.parquet`,
      partitionStartMs: 0,
    };
    assert.equal(
      partitionEndOf(file, () => spec),
      BigInt(HOUR_MS),
    );
  }
});

test("遅れて届いた行を発生日と地域で分けても、時間と容量の判定では取り込みウィンドウごとにまとめる", async () => {
  // 現行の API では day(event_at) の代わりに、UTC の発生日をエポックからの日数で渡す。
  const schema = {
    id: "int32",
    event_at: "timestamp",
    event_day: "int64",
    region: "string",
  } as const;
  const partition = [
    { transform: "hour" },
    { column: "event_day", transform: "identity" },
    { column: "region", transform: "identity" },
  ] as const;
  const fields = fieldsOf(schema);
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    runner.createTable(TABLE, fields, partition);
    // 1 月 2 日の 10:30 に昨日の 2 地域分と今日の 1 地域分、11:30 に昨日の同じ地域分を受け付ける。
    const day = 24 * HOUR_MS;
    const ten = day + 10 * HOUR_MS;
    const eleven = ten + HOUR_MS;
    // 最初の 2 行は発生時刻が異なるが、発生日と地域が同じなので同じファイルに入る。
    const first = columnsFromBatch(fields, {
      id: Int32Array.of(1, 2, 3, 4),
      event_at: BigInt64Array.of(1n, 2n, 1n, BigInt(day) * 1000n),
      event_day: BigInt64Array.of(0n, 0n, 0n, 1n),
      region: ["east", "east", "west", "east"],
    });
    assert.equal(runner.append(TABLE, first.columns, ten + HOUR_MS / 2), "ok");
    await runner.commit();
    const second = columnsFromBatch(fields, {
      id: Int32Array.of(5),
      event_at: BigInt64Array.of(1n),
      event_day: BigInt64Array.of(0n),
      region: ["east"],
    });
    assert.equal(runner.append(TABLE, second.columns, eleven + HOUR_MS / 2), "ok");
    await runner.commit();

    const snapshot = await snapshotWithCatalog(runner, storage, schema, [partition]);
    try {
      const record = snapshot.records.get(TABLE);
      assert.ok(record !== undefined);
      const history = partitionHistoryOfMetadata(record.metadataBytes);
      assert.ok(history !== undefined);
      assert.deepEqual(history.specs, [partition]);
      const lookup = (id: number) => history.specs[id];
      const files = dataFilesOf(record);
      // ファイル数と行数だけでは、同じ件数の地域や発生日の取り違えを検出できない。
      // 期待する取り込み時刻・発生日・地域のパスをそれぞれ開き、実際の行を突き合わせる。
      const partitions = [
        {
          startMs: ten,
          eventDay: 0n,
          region: "east",
          events: [
            { id: 1, event_at: 1n },
            { id: 2, event_at: 2n },
          ],
        },
        { startMs: ten, eventDay: 0n, region: "west", events: [{ id: 3, event_at: 1n }] },
        {
          startMs: ten,
          eventDay: 1n,
          region: "east",
          events: [{ id: 4, event_at: BigInt(day) * 1000n }],
        },
        { startMs: eleven, eventDay: 0n, region: "east", events: [{ id: 5, event_at: 1n }] },
      ];
      assert.lengthOf(files, partitions.length);
      for (const { startMs, eventDay, region, events } of partitions) {
        const dayKey = eventDay.toString(16).padStart(16, "0");
        const key = `t${startMs}.i64_${dayKey}.s_${encodeBase64Url(region)}`;
        const directory = `tables/${TABLE}/p/${key}/`;
        const file = files.find((candidate) => candidate.relativePath.startsWith(directory));
        assert.isDefined(file, `パーティションがない: ${directory}`);
        assert.equal(file.partitionStartMs, startMs);
        assert.equal(file.recordCount, String(events.length));
        const bytes = storage.files.get(file.relativePath);
        assert.isDefined(bytes);
        const rows = await parquetReadObjects({
          file: new Uint8Array(bytes).buffer,
          compressors: { ZSTD: decompressZstd },
          // 同じミリ秒内に発生した先頭 2 行を区別するため、マイクロ秒のまま読み戻す。
          parsers: { timestampFromMicroseconds: (micros) => micros },
        });
        assert.sameDeepMembers(
          rows,
          events.map(({ id, event_at }) => ({
            id,
            event_at,
            event_day: eventDay,
            region,
            _ake_partition_start: BigInt(startMs) * 1000n,
          })),
          file.relativePath,
        );
        // 複合キーは、カタログに取り込み開始時刻がない場合は判定に使わない。
        assert.isUndefined(partitionEndOf({ relativePath: file.relativePath }, lookup));
      }
      const tenFiles = files.filter((file) => file.partitionStartMs === ten);
      const oldest = oldestCapacityWindowOf(
        [{ table: TABLE, files }],
        (_table, id) => lookup(id),
        BigInt(eleven),
        new Set(),
      );
      const oldestFiles = oldest?.files;
      assert.isDefined(oldestFiles);
      assert.sameDeepMembers([...oldestFiles], tenFiles);

      // 保持期間が 24 時間なら翌日の 11:00 ちょうどに 3 ファイル、12:00 に残りの 1 ファイルが期限を迎える。
      const expiredAt = (now: number) => {
        const cutoff = expiryCutoffOf(day, { wallMs: ten, elapsedMs: now - ten });
        return files.filter((file) => isTimeExpired(file, lookup, cutoff));
      };
      assert.deepEqual(expiredAt(eleven + day - 1), []);
      assert.deepEqual(expiredAt(eleven + day), tenFiles);
      assert.deepEqual(expiredAt(eleven + day + HOUR_MS), files);
    } finally {
      await snapshot.close();
    }
  } finally {
    await runner.close();
  }
});

test("物理削除は有効な確定済みセグメントのパスに限定する", () => {
  const partition = "tables/debug/p/3600000";
  const parsed = parseSealedSegmentPath(`${partition}/000000-000002.parquet`);
  assert.deepEqual(parsed, { table: "debug", partitionStartMs: 3_600_000n });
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

test("U+FEFF で始まる string identity を spec 1 の値として復元し、時間の削除対象にしない", () => {
  // spec 0 は hour、spec 1 は string identity である。パスの解析に失敗しても終了時刻は
  // 決まらないため、先頭の U+FEFF を含む値と spec ID が復元できたことも確認する。
  const path = `tables/events/p/v1_s_${encodeBase64Url("\uFEFF")}/000000.parquet`;
  assert.deepEqual(parseSealedSegmentPath(path), {
    table: "events",
    specId: 1,
    partitionStringIdentity: "\uFEFF",
  });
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

test("同じパスでも版ごとに記録が矛盾するときは、その版だけ期限切れにしない", () => {
  const file = dataFile(0, "000000");
  const mismatched = { ...file, partitionStartMs: HOUR_MS };
  const first = { dataFiles: [file] };
  const second = { dataFiles: [mismatched] };
  const third = { dataFiles: [file] };
  assert.deepEqual(
    partitionSnapshotsByData([first, second, third], (candidate: typeof file) =>
      isTimeExpired(candidate, specOf, BigInt(HOUR_MS)),
    ),
    { retained: [second], expired: [first, third] },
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

test("パスのテーブルがカタログと異なるファイルを、時間と容量の削除対象にしない", () => {
  // 同じ spec を持つテーブルでも、テーブル a のファイルをテーブル b として外してはならない。
  const file = dataFile(0, "000000");
  const endMs = BigInt(HOUR_MS);
  assert.isTrue(isTimeExpired(file, specOf, endMs, "a"));
  assert.isFalse(isTimeExpired(file, specOf, endMs, "b"));
  assert.isUndefined(
    oldestCapacityWindowOf([{ table: "b", files: [file] }], hourSpecOfTable, endMs, new Set()),
  );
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
      BigInt(HOUR_MS),
      new Set(),
    ),
  );
  // 完了済みの時刻でも、複合キーだけから開始時刻を復元しない。
  const missingStart = [{ relativePath: "tables/a/p/t0.s_QQ/000000.parquet" }];
  assert.isUndefined(
    oldestCapacityWindowOf(
      [{ table: "a", files: missingStart }],
      () => [{ transform: "hour" }, { column: "kind", transform: "identity" }],
      BigInt(HOUR_MS),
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

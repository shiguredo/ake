// Iceberg のストアを開くときの設定を検証する。

import { assert, test } from "vite-plus/test";

import {
  currentSnapshotTotalFilesSizeOfMetadata,
  partitionHistoryOfMetadata,
} from "../src/iceberg/catalog_schema.ts";
import {
  capacityWindowKeyOf,
  normalizeIcebergRetention,
  oldestCapacityWindowOf,
  tableMaxAgeMsOf,
} from "../src/iceberg/retention.ts";
import {
  expiredSegmentPathsOf,
  isRetiredCapacitySegment,
  isUnpublishedSegment,
  normalizeSnapshotRetention,
  normalizeUnsupportedOptions,
  partitionRetiredCapacityWindows,
  validateDeletionVectors,
} from "../src/iceberg/store.ts";
import { PartitionSpecMismatchError, Store } from "../src/index.ts";
import type { CatalogDeleteFile, CatalogRecord, SegmentInfo } from "../src/index.ts";
import { columnsFromBatch, fieldsOf } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  HOUR_MS,
  TABLE,
  snapshotOf,
  snapshotWithCatalog,
  startTestEngine,
} from "./helpers/iceberg_records.ts";

/** 設定の検証で拒否されたエラーを取り出す */
async function errorOf(operation: Promise<unknown>): Promise<unknown> {
  try {
    await operation;
  } catch (error) {
    return error;
  }
  return undefined;
}

function rejectionOf(options: Parameters<typeof Store.open>[0]): Promise<unknown> {
  return errorOf(Store.open(options));
}

/** metadata.json のテスト用のバイト列を作る */
function metadataBytesOf(value: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

test("同じディレクトリへの移行、鍵の指定漏れ、無効な移行元や移行先は拒否する", async () => {
  const from = { directory: "original" };
  const to = { directory: "encrypted", encryption: crypto.getRandomValues(new Uint8Array(32)) };
  assert.instanceOf(await errorOf(Store.copyEncrypted(to, to)), RangeError);
  assert.instanceOf(await errorOf(Store.copyEncrypted({ directory: "../" }, to)), RangeError);
  assert.instanceOf(
    // @ts-expect-error 暗号化を意図した移行で平文を保存してはならない
    await errorOf(Store.copyEncrypted(from, { directory: "encrypted" })),
    TypeError,
  );
  const invalid = new Uint8Array(31);
  assert.instanceOf(
    await errorOf(Store.copyEncrypted({ ...from, encryption: invalid }, to)),
    RangeError,
  );
  assert.instanceOf(
    await errorOf(Store.copyEncrypted(from, { ...to, encryption: invalid })),
    RangeError,
  );
});

test("ストアの既定の保持期間は 30 日で、明示したときだけテーブルの上限になる", () => {
  const dayMs = 86_400_000;
  const maxAgeMs = 30 * dayMs;
  const archive = { maxAgeMs: 60 * dayMs };
  for (const options of [undefined, {}]) {
    const store = normalizeIcebergRetention(options);
    assert.equal(store.maxAgeMs, maxAgeMs);
    assert.equal(tableMaxAgeMsOf(store, "archive", undefined, archive), archive.maxAgeMs);
  }
  const store = normalizeIcebergRetention({ maxAgeMs });
  // 新しい指定だけでなく、保存済みの値も上限と照合する
  assert.equal(tableMaxAgeMsOf(store, "archive", undefined, { maxAgeMs }), maxAgeMs);
  assert.throws(() => {
    tableMaxAgeMsOf(store, "archive", undefined, archive);
  }, RangeError);
  assert.throws(() => {
    tableMaxAgeMsOf(store, "archive", archive.maxAgeMs);
  }, RangeError);
});

test("テーブルの保持期間は省略で維持し、再指定で更新し、空の設定で解除する", () => {
  const store = normalizeIcebergRetention();
  const hour = 3_600_000;
  assert.equal(tableMaxAgeMsOf(store, "events", hour), hour);
  assert.equal(tableMaxAgeMsOf(store, "events", hour, { maxAgeMs: 2 * hour }), 2 * hour);
  assert.isUndefined(tableMaxAgeMsOf(store, "events", hour, {}));
  // 不正な値を設定の解除とみなさない
  for (const maxAgeMs of [0, -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => {
      tableMaxAgeMsOf(store, "events", hour, { maxAgeMs });
    }, RangeError);
  }
  assert.throws(() => {
    // @ts-expect-error テーブル単位でも保持を無効にできない
    tableMaxAgeMsOf(store, "events", hour, false);
  }, TypeError);
  assert.throws(() => {
    // @ts-expect-error 設定名の間違いで保存済みの期間を消さない
    tableMaxAgeMsOf(store, "events", hour, { maxAge: hour });
  }, TypeError);
});

test("データの保持期間は無効にできない", async () => {
  // 型と、型検査を通さない JavaScript からの呼び出しの両方で拒否する
  // @ts-expect-error 公開ストアの保持設定に false は指定できない
  const error = await rejectionOf({ directory: "ake", retention: false });
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.match(error.message, /retention/u);
});

test("暗号鍵が 32 バイトでなければストレージに触れる前に拒否する", async () => {
  // Web Crypto では有効な AES-128 と AES-192 も、ストアでは受け付けない。
  for (const length of [0, 16, 24, 31, 33]) {
    const rejection = await rejectionOf({ directory: "ake", encryption: new Uint8Array(length) });
    assert.ok(rejection instanceof RangeError, `RangeError ではない: ${String(rejection)}`);
    assert.match(rejection.message, /encryption/u);
  }
});

test("データの有効期限が正の安全な整数でなければ Iceberg のストアを開けない", async () => {
  // 不正な値は、ブラウザのカタログやストレージに触れる前に拒否する。有効期限がテーブルの
  // 時間 transform の幅以上であることは、テーブルを登録するときに公開 API が検証する
  const rejection = await rejectionOf({ directory: "ake", retention: { maxAgeMs: 0 } });
  assert.ok(rejection instanceof RangeError, `RangeError ではない: ${String(rejection)}`);
  assert.match(rejection.message, /retention\.maxAgeMs/u, "不正な設定名が示されていない");
});

test("ストアを開くときにはテーブルごとの保持期間を指定できない", async () => {
  const error = await rejectionOf({
    directory: "ake",
    // @ts-expect-error テーブルごとの設定はテーブルを開くときに渡す
    retention: { tableMaxAgeMs: { events: 3_600_000 } },
  });
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.match(error.message, /retention\.tableMaxAgeMs/u);
});

test("容量の上限はストア全体だけで指定でき、省略時は容量による削除をしない", () => {
  const store = normalizeIcebergRetention({ maxAgeMs: 86_400_000, maxBytes: 1024 });
  assert.equal(store.maxAgeMs, 86_400_000);
  assert.equal(store.maxBytes, 1024);
  assert.equal(store.explicit, true);
  // 省略時は undefined で、容量による削除をしない
  assert.isUndefined(normalizeIcebergRetention().maxBytes);
  // 容量の上限だけを指定しても、テーブルごとの保持期間の上限は有効にしない
  assert.isFalse(normalizeIcebergRetention({ maxBytes: 1024 }).explicit);
  // テーブルの保持期間には容量の上限を指定できない
  assert.throws(() => {
    // @ts-expect-error 容量の上限はストア全体だけで指定する
    tableMaxAgeMsOf(store, "events", undefined, { maxBytes: 1024 });
  }, TypeError);
  // 正の安全な整数でなければ拒否する
  for (const maxBytes of [0, -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => {
      normalizeIcebergRetention({ maxBytes });
    }, RangeError);
  }
  // 不正な値の表示から、実際の値の型と内容が分かる
  assert.throws(() => {
    // @ts-expect-error maxBytes は数値だけを受け付ける
    normalizeIcebergRetention({ maxBytes: "1024" });
  }, /actual="1024"/u);
  let objectError: unknown;
  try {
    // @ts-expect-error maxBytes は数値だけを受け付ける
    normalizeIcebergRetention({ maxBytes: { value: 1024 } });
  } catch (error) {
    objectError = error;
  }
  assert.ok(objectError instanceof RangeError);
  assert.ok(objectError.message.includes('actual={"value":1024}'));
  // 設定名の間違いは容量の指定として受け付けない
  assert.throws(() => {
    // @ts-expect-error 設定名の間違い
    normalizeIcebergRetention({ maxByte: 1024 });
  }, TypeError);
});

test("現行スナップショットのデータファイルの合計は summary から読む", () => {
  const current = metadataBytesOf({
    "format-version": 3,
    "current-snapshot-id": 10,
    snapshots: [
      { "snapshot-id": 9, summary: { "total-files-size": "1" } },
      { "snapshot-id": 10, summary: { "total-files-size": "42" } },
    ],
  });
  assert.equal(currentSnapshotTotalFilesSizeOfMetadata(current), 42n);
  // 現行スナップショットがない場合は読まない
  assert.isUndefined(
    currentSnapshotTotalFilesSizeOfMetadata(
      metadataBytesOf({
        "format-version": 3,
        "current-snapshot-id": 11,
        snapshots: [{ "snapshot-id": 10, summary: { "total-files-size": "42" } }],
      }),
    ),
  );
  // summary がない場合と、先頭に 0 を付けた表現は読まない
  assert.isUndefined(
    currentSnapshotTotalFilesSizeOfMetadata(
      metadataBytesOf({
        "format-version": 3,
        "current-snapshot-id": 10,
        snapshots: [{ "snapshot-id": 10 }],
      }),
    ),
  );
  assert.isUndefined(
    currentSnapshotTotalFilesSizeOfMetadata(
      metadataBytesOf({
        "format-version": 3,
        "current-snapshot-id": 10,
        snapshots: [{ "snapshot-id": 10, summary: { "total-files-size": "0042" } }],
      }),
    ),
  );
  // 壊れた JSON、v3 でない metadata、数値でない現行スナップショット ID は読まない
  assert.isUndefined(currentSnapshotTotalFilesSizeOfMetadata(new TextEncoder().encode("{")));
  assert.isUndefined(
    currentSnapshotTotalFilesSizeOfMetadata(
      metadataBytesOf({
        "format-version": 2,
        "current-snapshot-id": 10,
        snapshots: [{ "snapshot-id": 10, summary: { "total-files-size": "42" } }],
      }),
    ),
  );
  assert.isUndefined(
    currentSnapshotTotalFilesSizeOfMetadata(
      metadataBytesOf({
        "format-version": 3,
        "current-snapshot-id": "10",
        snapshots: [{ "snapshot-id": 10, summary: { "total-files-size": "42" } }],
      }),
    ),
  );
});

test("公開 API では過去版の保持も読み取りも指定できない", async () => {
  // 型検査を通さない呼び出しでも、指定を無視して最新版だけを残してはならない
  const error = await rejectionOf({
    directory: "ake",
    // @ts-expect-error 履歴の保持は内部設定であり、サポート対象外の設定にも含めない
    unsupportedOptions: { snapshotRetention: { minCount: 2 } },
  });
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.match(error.message, /unsupportedOptions\.snapshotRetention/u);
  assert.notProperty(Store.prototype, "snapshotVersions");
  assert.notProperty(Store.prototype, "snapshotAt");
});

test("通常は最新版だけを残し、内部では件数と期間で過去版を保持できる", () => {
  // 保持数には最新版を含む。期間による保持も止めないと、直近の版が残ってしまう
  assert.deepEqual(normalizeSnapshotRetention(), { minCount: 1, maxAgeMs: 0 });
  assert.deepEqual(normalizeSnapshotRetention({ minCount: 3 }), { minCount: 3, maxAgeMs: 0 });
  assert.deepEqual(normalizeSnapshotRetention({ maxAgeMs: 500 }), { minCount: 1, maxAgeMs: 500 });
  assert.isFalse(normalizeSnapshotRetention(false));
  assert.throws(() => {
    normalizeSnapshotRetention({ minCount: 0 });
  }, RangeError);
  assert.throws(() => {
    normalizeSnapshotRetention({ maxAgeMs: -1 });
  }, RangeError);
});

test("サポート対象外の設定はバックグラウンド処理の周期だけを含む", () => {
  assert.deepEqual(normalizeUnsupportedOptions(), { backgroundTaskIntervalMs: 5000 });
  // ブラウザのタイマーで表せる最大の周期まで指定できる
  assert.deepEqual(normalizeUnsupportedOptions({ backgroundTaskIntervalMs: 2_147_483_647 }), {
    backgroundTaskIntervalMs: 2_147_483_647,
  });
});

test("ブラウザのタイマーで表せないバックグラウンド処理の周期を拒否する", async () => {
  // setInterval が符号付き 32 bit に変換すると、長い周期が短い周期に化ける
  for (const backgroundTaskIntervalMs of [0, 1.5, 2 ** 31]) {
    const error = await rejectionOf({
      directory: "ake",
      unsupportedOptions: { backgroundTaskIntervalMs },
    });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /unsupportedOptions\.backgroundTaskIntervalMs/u);
  }
});

test("サポート対象外のオプションを含め、設定名の間違いを見逃さない", async () => {
  // 正しい設定と一緒に渡された場合でも、誤った設定名を見逃さない
  const options = [
    { unsupportedOptions: { backgroundTaskIntervalMs: 100, backgroundTaskInterval: 60 } },
    { compaction: { automatic: true, minFiles: 10 } },
    { retention: { maxAgeMs: 86_400_000, tableMaxAge: { events: 3_600_000 } } },
    { snapshotRetention: { minCount: 1 } },
    { dataExpiration: { maxAgeMs: 86_400_000 } },
  ];
  for (const option of options) {
    const error = await rejectionOf({ directory: "ake", ...option });
    assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
    assert.match(error.message, /unknown option/u);
  }
});

test("自動コンパクションの下限をサポート対象外の設定に指定できない", async () => {
  // 古い指定を無視して既定の 12 個で実行しないよう、型と実行時の両方で拒否する
  const error = await rejectionOf({
    directory: "ake",
    // @ts-expect-error ファイル数はコンパクションの設定で指定する
    unsupportedOptions: { autoCompactionMinFileCount: 8 },
  });
  assert.ok(error instanceof TypeError, `TypeError ではない: ${String(error)}`);
  assert.match(error.message, /unsupportedOptions\.autoCompactionMinFileCount/u);
});

test("自動コンパクションの下限は 2 以上で、Wasm の u32 で表せる整数に限る", async () => {
  // 0 は無効化を意味しない。1 ファイルだけを書き直すこともない
  for (const minFileCount of [0, 1, 2.5, Number.NaN, 2 ** 32]) {
    const error = await rejectionOf({ directory: "ake", compaction: { minFileCount } });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /compaction\.minFileCount/u);
  }
});

test("コンパクションの目標サイズは 1 MiB 以上 128 MiB 以下の整数に限る", async () => {
  const mib = 1024 * 1024;
  for (const targetFileSizeBytes of [mib - 1, mib + 0.5, 128 * mib + 1]) {
    const error = await rejectionOf({ directory: "ake", compaction: { targetFileSizeBytes } });
    assert.ok(error instanceof RangeError, `RangeError ではない: ${String(error)}`);
    assert.match(error.message, /compaction\.targetFileSizeBytes/u);
  }
});

test("削除ベクターは参照先のデータファイル、cardinality、Puffin 内の範囲を公開前に検証する", () => {
  // 実在するデータファイル 1 つと、その行数を上限にした削除ベクターを作る。
  // 正常な値では例外にならず、参照先・cardinality・offset と size の不整合だけを拒否する
  const dataFile = { relativePath: "tables/events/p/0/000000.parquet", rows: 3n };
  const valid: CatalogDeleteFile = {
    puffinPath: "opfs://ake/tables/events/p/000000-deletes.puffin",
    puffinRelativePath: "tables/events/p/000000-deletes.puffin",
    puffinSizeInBytes: "100",
    referencedDataFile: dataFile.relativePath,
    contentOffset: "10",
    contentSizeInBytes: "20",
    cardinality: "2",
    partitionStartMs: 0,
    addedSnapshotId: 1,
    dataSequenceNumber: 1,
  };
  validateDeletionVectors("events", [valid], [dataFile]);
  // 参照するデータファイルが現在の版に無い場合は拒否する
  assert.throws(() => {
    validateDeletionVectors(
      "events",
      [{ ...valid, referencedDataFile: "tables/events/p/0/missing.parquet" }],
      [dataFile],
    );
  }, /references an unknown data file/u);
  // 行数が分からないデータファイルは、cardinality を確かめられないため拒否する
  assert.throws(() => {
    validateDeletionVectors("events", [valid], [{ ...dataFile, rows: undefined }]);
  }, /references an unknown data file/u);
  // cardinality は参照先の行数を超えられない
  assert.throws(() => {
    validateDeletionVectors("events", [{ ...valid, cardinality: "4" }], [dataFile]);
  }, /exceeds the data file rows/u);
  // cardinality の桁区切りや負数、非数値は受け付けない
  for (const cardinality of ["-1", "1.5", "", "x"]) {
    assert.throws(() => {
      validateDeletionVectors("events", [{ ...valid, cardinality }], [dataFile]);
    }, /invalid deletion vector cardinality/u);
  }
  // offset と size は Puffin ファイルの長さに収まらなければならない
  assert.throws(() => {
    validateDeletionVectors(
      "events",
      [{ ...valid, contentOffset: "90", contentSizeInBytes: "20" }],
      [dataFile],
    );
  }, /exceeds the puffin file/u);
  // offset や size が非負の整数でなければ拒否する
  for (const change of [
    { contentOffset: "-1" },
    { contentOffset: "x" },
    { contentSizeInBytes: "1.5" },
    { puffinSizeInBytes: "" },
  ]) {
    assert.throws(() => {
      validateDeletionVectors("events", [{ ...valid, ...change }], [dataFile]);
    }, /invalid deletion vector range/u);
  }
});

/** テスト用のセグメントを作る */
function segmentOf(overrides: Partial<SegmentInfo> = {}): SegmentInfo {
  return {
    id: "0",
    path: "tables/events/p/0/000000.parquet",
    table: "events",
    partitionStartMs: 0,
    partitionIsTime: true,
    partitionName: "0",
    partitionSpecId: 0,
    sequence: 0n,
    lastSequence: 0n,
    bytes: 1n,
    rows: 1n,
    ...overrides,
  };
}

/** 一時的な ID や行数を除き、パスから復元する情報だけを比較する */
function recoveredKeysOf(segments: readonly SegmentInfo[]) {
  return segments.map((segment) => [
    segment.path,
    segment.partitionSpecId,
    segment.partitionIsTime,
    segment.partitionStartMs,
    segment.sequence,
    segment.lastSequence,
  ]);
}

test("復旧直後のテーブル登録前でも、書き込み時の spec で期限と容量の削除対象を分ける", async () => {
  // 1 月 2 日 00:00 始まりの 2 つの spec では、取り込み用フィールドの位置と幅が異なる。
  // 最後の spec は発生日と地域だけなので、どの時点でも削除対象にしない。
  const startMs = 24 * HOUR_MS;
  const schema = { event_day: "int64?", region: "string" } as const;
  const fields = fieldsOf(schema);
  const values = [
    { column: "event_day", transform: "identity" },
    { column: "region", transform: "identity" },
  ] as const;
  const specs = [
    [...values, { transform: "hour" }],
    [{ transform: "day" }, ...values],
    values,
  ] as const;
  const { columns } = columnsFromBatch(fields, {
    event_day: [-1n, 0n, 0n, 1n, undefined],
    region: ["東", "東", "西", "東", "東"],
  });
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  let written: readonly SegmentInfo[];
  let record: CatalogRecord;
  try {
    const appendAndCommit = async () => {
      assert.equal(runner.append(TABLE, columns, startMs + HOUR_MS / 2), "ok");
      await runner.commit();
    };
    runner.createTable(TABLE, fields, specs[0]);
    await appendAndCommit();
    assert.equal(runner.alterPartition(TABLE, specs[1]), 1);
    await appendAndCommit();
    assert.equal(runner.alterPartition(TABLE, specs[2]), 2);
    await appendAndCommit();
    const snapshot = await snapshotWithCatalog(runner, storage, schema, specs);
    try {
      const current = snapshot.records.get(TABLE);
      assert.isDefined(current);
      record = current;
      written = snapshot.segments;
    } finally {
      await snapshot.close();
    }
  } finally {
    await runner.close();
  }

  const history = partitionHistoryOfMetadata(record.metadataBytes);
  assert.isDefined(history);
  assert.deepEqual(history.specs, specs);
  const pathsOf = (specId: number) =>
    written.filter((segment) => segment.partitionSpecId === specId).map((segment) => segment.path);
  const hourly = pathsOf(0);
  const daily = pathsOf(1);
  assert.deepEqual([hourly.length, daily.length, pathsOf(2).length], [5, 5, 5]);
  const dayEnd = BigInt(startMs * 2);
  const oldest = oldestCapacityWindowOf(
    [{ table: TABLE, files: record.dataFiles }],
    (_table, specId) => history.specs[specId],
    dayEnd,
    new Set(),
  );
  assert.isDefined(oldest);
  assert.sameMembers(
    oldest.files.map((file) => file.relativePath),
    hourly,
  );

  // 起動時の容量削除の復旧は openTable() を待たない。エンジンに履歴を登録せずに、
  // パスから復旧したセグメントとカタログから読んだ履歴だけで対象を特定する。
  const reopened = await startTestEngine(storage);
  try {
    const snapshot = snapshotOf(reopened.segments(), storage);
    try {
      const { segments } = snapshot;
      assert.sameDeepMembers(recoveredKeysOf(segments), recoveredKeysOf(written));
      const histories = new Map([[TABLE, history]]);
      const expiredAt = (cutoff: bigint) =>
        expiredSegmentPathsOf(segments, histories, new Map([[TABLE, cutoff]]), new Set());
      const hourEnd = BigInt(startMs + HOUR_MS);
      assert.isEmpty(expiredAt(hourEnd - 1n));
      assert.deepEqual(expiredAt(hourEnd), new Set(hourly));
      assert.deepEqual(expiredAt(dayEnd), new Set([...hourly, ...daily]));
      // 時計が戻ったときは、時間の締め切りではなく、容量で落とした組だけを外す。
      const retired = new Set([capacityWindowKeyOf(oldest)]);
      assert.deepEqual(
        expiredSegmentPathsOf(segments, histories, new Map(), retired),
        new Set(hourly),
      );
    } finally {
      await snapshot.close();
    }
  } finally {
    await reopened.close();
  }
});

test("パスが矛盾する未公開のセグメントは削除せず、容量で落とした記録も解除せず例外にする", () => {
  const history = {
    specs: [[{ transform: "hour" }], [{ transform: "day" }]],
    currentSpecId: 1,
  } as const;
  const histories = new Map([["events", history]]);
  const deadline = new Map([["events", 86_400_000n]]);
  const retired = new Set([capacityWindowKeyOf({ table: "events", specId: 0, startMs: 0 })]);
  for (const path of [
    "tables/other/p/0/000000.parquet",
    "tables/events/p/v1_0/000000.parquet",
    "tables/events/p/3600000/000000.parquet",
    "tables/events/p/t0.null/000000.parquet",
    "tables/events/p/0/000000.parquet.tmp",
  ]) {
    const segments = [segmentOf({ path })];
    assert.isEmpty(expiredSegmentPathsOf(segments, histories, deadline, new Set()), path);
    // ここで空集合を返すと、古いファイルを残したまま削除の記録だけを消してしまう。
    assert.throws(
      () => {
        expiredSegmentPathsOf(segments, histories, new Map(), retired);
      },
      PartitionSpecMismatchError,
      /table=events/u,
      path,
    );
  }
});

test("時計が戻ったときだけ、再び追記できる容量削除の記録を古いファイルに限定する", () => {
  const earlier = { table: "events", specId: 0, startMs: 9 * HOUR_MS };
  const current = { table: "events", specId: 0, startMs: 10 * HOUR_MS };
  const future = { table: "events", specId: 0, startMs: 11 * HOUR_MS };
  const day = { table: "events", specId: 1, startMs: 0 };
  const windows = [earlier, current, future, day];
  // 以前の spec の hour を、現在の spec の day と取り違えると、9 時台の扱いが変わる。
  const history = {
    specs: [
      [{ column: "region", transform: "identity" }, { transform: "hour" }],
      [{ transform: "day" }],
    ],
    currentSpecId: 1,
  } as const;
  const histories = new Map([["events", history]]);
  const wallMs = 10 * HOUR_MS + HOUR_MS / 2;
  const restart = partitionRetiredCapacityWindows(windows, histories, { wallMs, elapsedMs: 0 });
  assert.deepEqual(restart.completed, [earlier]);
  assert.deepEqual(
    restart.reopened,
    new Set([current, future, day].map((window) => capacityWindowKeyOf(window))),
  );

  // 同じワーカーに合流したタブでは起動時刻だけで判断しない。終了ちょうどなら、
  // 未確定のセグメントを後で除外するためにウィンドウの記録を残す。
  const joined = partitionRetiredCapacityWindows(windows, histories, {
    wallMs,
    elapsedMs: HOUR_MS / 2,
  });
  assert.deepEqual(joined.completed, [earlier, current]);
  assert.deepEqual(
    joined.reopened,
    new Set([future, day].map((window) => capacityWindowKeyOf(window))),
  );
  const later = partitionRetiredCapacityWindows(windows, histories, {
    wallMs,
    elapsedMs: 24 * HOUR_MS,
  });
  assert.deepEqual(later.completed, windows);
  assert.equal(later.reopened.size, 0);
});

test("書き込み時の spec で容量削除の記録を復元できない場合は記録を解除せず例外にする", () => {
  const histories = new Map([
    [
      "events",
      {
        specs: [[{ transform: "hour" }], [{ column: "id", transform: "identity" }]],
        currentSpecId: 1,
      } as const,
    ],
  ]);
  const clock = { wallMs: 0, elapsedMs: 0 };
  for (const window of [
    { table: "other", specId: 0, startMs: 0 },
    { table: "events", specId: 2, startMs: 0 },
    { table: "events", specId: 1, startMs: 0 },
    { table: "events", specId: 0, startMs: 1 },
  ]) {
    assert.throws(() => {
      partitionRetiredCapacityWindows([window], histories, clock);
    }, PartitionSpecMismatchError);
  }
});

test("容量で落としたウィンドウのセグメントを退役として判定する", () => {
  const retiredKey = capacityWindowKeyOf({ table: "events", specId: 0, startMs: 0 });
  const retired = new Set([retiredKey]);
  assert.equal(isRetiredCapacitySegment(segmentOf(), retired), true);
  // 開始時刻が違うウィンドウは退役にしない
  assert.equal(
    isRetiredCapacitySegment(segmentOf({ partitionStartMs: 3_600_000 }), retired),
    false,
  );
  // 時間 transform を持たないセグメントは退役にしない
  assert.equal(isRetiredCapacitySegment(segmentOf({ partitionIsTime: false }), retired), false);
  // spec ID が違うセグメントは退役にしない
  assert.equal(isRetiredCapacitySegment(segmentOf({ partitionSpecId: 1 }), retired), false);
});

test("スキーマの書き換えで未公開のセグメントだけを対象にする", () => {
  const retiredKey = capacityWindowKeyOf({ table: "events", specId: 0, startMs: 0 });
  const options = {
    tables: new Set(["events"]),
    retainedPaths: new Set<string>(),
    supersededPaths: new Set<string>(),
    retiredCapacityWindows: new Set<string>(),
    retiredFiles: new Set<string>(),
  };
  const segment = segmentOf();
  assert.equal(isUnpublishedSegment(segment, options), true);
  // カタログの版が参照するファイルは対象にしない
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      retainedPaths: new Set([segment.path]),
    }),
    false,
  );
  // 置き換え済みの未公開セグメントは対象にしない
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      supersededPaths: new Set([segment.path]),
    }),
    false,
  );
  // 容量で落としたウィンドウのセグメントは対象にしない
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      retiredCapacityWindows: new Set([retiredKey]),
    }),
    false,
  );
  // 削除待ちのファイルは対象にしない
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      retiredFiles: new Set([segment.path]),
    }),
    false,
  );
  // 登録していないテーブルのセグメントは対象にしない
  assert.equal(isUnpublishedSegment(segment, { ...options, tables: new Set(["metrics"]) }), false);
  // 現在の版のファイルと連番が重なるセグメントは対象にしない
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      currentSegments: [segmentOf({ sequence: 0n, lastSequence: 0n })],
    }),
    false,
  );
  // 連番が重ならなければ対象にする
  assert.equal(
    isUnpublishedSegment(segment, {
      ...options,
      currentSegments: [segmentOf({ sequence: 1n, lastSequence: 1n })],
    }),
    true,
  );
});

// ブラウザ上で Wasm を読み込み、OPFS へ Parquet として保存できることを検証する。
//
// 保存したファイルは DuckDB-Wasm で読み戻し、書き込んだ値と突き合わせる。

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { Page } from "@playwright/test";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";
import { nullableRow, sampleRow } from "./sample.ts";

/** 全データ型のテーブルの名前 */
const TABLE = "samples";

/** 条件が満たされるのを待つ時間の上限 (ミリ秒) */
const WAIT_TIMEOUT_MS = 10_000;

/** 条件が満たされたかを確かめ直す間隔 (ミリ秒) */
const WAIT_INTERVAL_MS = 50;

/**
 * 条件を満たす値が得られるまで、一定の間隔で読み直して待つ
 *
 * page.waitForFunction() は、渡した関数が返した Promise の解決を待たずに真とみなす。
 * 非同期の関数の結果で待つために、スペックの側で読み直す。
 */
async function waitUntil<Value>(
  description: string,
  read: () => Promise<Value>,
  isReady: (value: Value) => boolean,
): Promise<Value> {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  for (;;) {
    const value = await read();
    if (isReady(value)) {
      return value;
    }
    if (Date.now() >= deadline) {
      assert.fail(`${description}を待ったが、時間内に満たされなかった: ${JSON.stringify(value)}`);
    }
    await sleep(WAIT_INTERVAL_MS);
  }
}

/** テストページを開き、公開される関数が使えるようになるまで待つ */
async function openPage(page: Page): Promise<void> {
  await page.goto("/index.html");
  await page.waitForFunction(() => "akeTest" in window);
}

/** OPFS にあるファイルのパスを列挙する */
async function listPaths(page: Page, directory: string): Promise<string[]> {
  const files = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
  return files.map((file) => file.path);
}

test("全データ型の行を保存し、DuckDB-Wasm で同じ値を読み戻せる", async ({ page }) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  // ローグループが複数に分かれるよう、出力の目安を小さくする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    rowGroupTargetBytes: 64 * 1024,
  });
  // 前半は行単位の API、後半はカラム単位の API で追加する
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 5000, false);
    await window.akeTest.appendSampleRows(table, 5000, 5000, true);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // 確定済みのセグメントが 1 つだけあり、書き込み中のファイルは残っていない
  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.table, TABLE);
  assert.equal(segments[0]?.rows, "10000");
  const storedPaths = await listPaths(page, directory);
  assert.equal(storedPaths.length, segments.length);
  assert.match(storedPaths[0] ?? "", /\.parquet$/u);

  // 件数と集計値が、行番号から求めた値と一致する
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT count(*) AS row_count,
                min(sequence) AS min_sequence,
                max(sequence) AS max_sequence,
                CAST(sum(sequence) AS BIGINT) AS sum_sequence,
                count(*) FILTER (WHERE vad) AS vad_true,
                count(DISTINCT kind) AS kinds,
                CAST(sum(octet_length(payload)) AS BIGINT) AS payload_bytes
         FROM t`,
      ),
    TABLE,
  );
  const expectedRows = Array.from({ length: 10_000 }, (_, index) => sampleRow(index));
  assert.deepEqual(summary, {
    row_count: "10000",
    min_sequence: "0",
    max_sequence: "9999",
    sum_sequence: String((9999 * 10_000) / 2),
    vad_true: String(expectedRows.filter((row) => row.vad).length),
    kinds: "3",
    payload_bytes: String(expectedRows.reduce((total, row) => total + row.payload.length, 0)),
  });

  // 行単位の API とカラム単位の API の境界を含む行で、すべてのカラムの値が一致する
  const indexes = [0, 1, 2, 4999, 5000, 5001, 9999];
  const rows = await page.evaluate(
    ([table, list]) =>
      window.akeTest.query(
        table,
        `SELECT sequence, timestamp_ns, sample_rate, rms, clock_drift, vad, kind, payload
         FROM t WHERE sequence IN (${list}) ORDER BY sequence`,
      ),
    [TABLE, indexes.join(", ")] as const,
  );
  assert.deepEqual(
    rows,
    indexes.map((index) => {
      const row = sampleRow(index);
      return {
        sequence: row.sequence.toString(),
        timestamp_ns: row.timestamp_ns.toString(),
        sample_rate: row.sample_rate,
        rms: row.rms,
        clock_drift: row.clock_drift,
        vad: row.vad,
        kind: row.kind,
        payload: [...row.payload],
      };
    }),
  );

  // 追加した順に保存されている
  const [order] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT count(*) AS row_count FROM t WHERE sequence <> file_row_number",
      ),
    TABLE,
  );
  assert.deepEqual(order, { row_count: "0" });

  // Zstandard で圧縮された複数のローグループに分かれ、ローグループごとの統計情報を持つ
  const [metadata] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT count(DISTINCT row_group_id) AS row_groups,
                count(DISTINCT compression) AS codecs,
                min(compression) AS codec,
                count(*) FILTER (WHERE stats_min_value IS NULL) AS without_statistics
         FROM files`,
      ),
    TABLE,
  );
  assert.equal(metadata?.["codecs"], "1");
  assert.equal(metadata?.["codec"], "ZSTD");
  assert.equal(metadata?.["without_statistics"], "0");
  assert.ok(Number(metadata?.["row_groups"]) > 1, "ローグループが 1 つにまとまっている");

  // ローグループの統計情報は、そのローグループに含まれる行番号の範囲と一致し、隙間なく続く
  const statistics = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT CAST(stats_min_value AS BIGINT) AS min_sequence,
                CAST(stats_max_value AS BIGINT) AS max_sequence,
                row_group_num_rows AS rows
         FROM files WHERE path_in_schema = 'sequence' ORDER BY row_group_id`,
      ),
    TABLE,
  );
  let next = 0;
  for (const rowGroup of statistics) {
    assert.equal(Number(rowGroup["min_sequence"]), next);
    next += Number(rowGroup["rows"]);
    assert.equal(Number(rowGroup["max_sequence"]), next - 1);
  }
  assert.equal(next, 10_000);

  await page.evaluate(() => window.akeTest.closeStore());
});

test("DATE と TIME の行を保存し、DuckDB-Wasm で読み戻せる", async ({ page }) => {
  const directory = storeDirectory("date_time");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate((table) => window.akeTest.appendDateTimeRows(table), "events");
  await page.evaluate(() => window.akeTest.commit());

  // DuckDB は DATE と TIME をそれぞれの型として読み、文字列にすると正規化される
  const rows = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT CAST(day AS VARCHAR) AS day_text, CAST(clock AS VARCHAR) AS clock_text FROM t ORDER BY day",
      ),
    "events",
  );
  assert.deepEqual(rows, [
    { day_text: "1969-12-31", clock_text: "00:00:00" },
    { day_text: "2024-05-19", clock_text: "12:34:56.789123" },
  ]);

  await page.evaluate(() => window.akeTest.closeStore());
});

test("NULL を含む行を保存し、DuckDB-Wasm で NULL の位置と値を読み戻せる", async ({ page }) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  // 行数が 8 の倍数にならないローグループに分かれるよう、出力の目安を小さくする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    rowGroupTargetBytes: 3000,
  });
  // 前半は行単位の API、後半はカラム単位の API で追加する
  await page.evaluate(async () => {
    await window.akeTest.appendNullableRows("nullable", 0, 300, false);
    await window.akeTest.appendNullableRows("nullable", 300, 300, true);
  });
  await page.evaluate(() => window.akeTest.commit());
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // すべての行で、NULL の位置と NULL でない値が、行番号から求めた値と一致する
  const rows = await page.evaluate(() =>
    window.akeTest.query(
      "nullable",
      "SELECT sequence, rtt_ms, label, flag, count, total, ratio, payload FROM t ORDER BY sequence",
    ),
  );
  assert.deepEqual(
    rows,
    Array.from({ length: 600 }, (_, index) => {
      const row = nullableRow(index);
      // SQL の NULL は、テストページが JSON の null にして返す
      // oxlint-disable-next-line unicorn/no-null
      const nothing = null;
      return {
        sequence: row.sequence.toString(),
        rtt_ms: row.rtt_ms ?? nothing,
        label: row.label ?? nothing,
        flag: row.flag ?? nothing,
        count: row.count ?? nothing,
        total: row.total?.toString() ?? nothing,
        ratio: row.ratio ?? nothing,
        payload: row.payload === undefined ? nothing : [...row.payload],
      };
    }),
  );

  // スキーマ上も NULL を許容するカラムとして記録され、ローグループごとの NULL の個数が合う
  const metadata = await page.evaluate(() =>
    window.akeTest.query(
      "nullable",
      `SELECT path_in_schema AS name,
              count(DISTINCT row_group_id) AS row_groups,
              CAST(sum(stats_null_count) AS BIGINT) AS nulls
       FROM files GROUP BY path_in_schema ORDER BY path_in_schema`,
    ),
  );
  const expected = Array.from({ length: 600 }, (_, index) => nullableRow(index));
  const nullCount = (pick: (row: (typeof expected)[number]) => unknown): string =>
    String(expected.filter((row) => pick(row) === undefined).length);
  assert.ok(Number(metadata[0]?.["row_groups"]) > 1, "ローグループが 1 つにまとまっている");
  assert.deepEqual(
    metadata.map((row) => [row["name"], row["nulls"]]),
    [
      ["_ake_partition_start", "0"],
      ["count", nullCount((row) => row.count)],
      ["flag", nullCount((row) => row.flag)],
      ["label", nullCount((row) => row.label)],
      ["payload", nullCount((row) => row.payload)],
      ["ratio", nullCount((row) => row.ratio)],
      ["rtt_ms", nullCount((row) => row.rtt_ms)],
      ["sequence", "0"],
      ["total", nullCount((row) => row.total)],
    ],
  );
  await page.evaluate(() => window.akeTest.closeStore());
});

test("1 MiB を超える書き込みをコミットし、すべての行を読み戻せる", async ({ page }) => {
  const directory = storeDirectory("large-writes");
  await openPage(page);
  // ローグループを小さくし、複数回の write と中間フラッシュを通す
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    rowGroupTargetBytes: 64 * 1024,
  });
  const rowCount = 2048;
  const payloadSize = 2048;
  await page.evaluate(
    async ([table, count, size]) => {
      await window.akeTest.appendLargePayloadRows(table, count, size);
    },
    ["large_payload", rowCount, payloadSize] as const,
  );
  await page.evaluate(() => window.akeTest.commit());
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // コミット後に全行が読み戻せて、payload の長さの合計も一致する
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT count(*) AS rows,
                min(sequence) AS min_sequence,
                max(sequence) AS max_sequence,
                CAST(sum(octet_length(payload)) AS BIGINT) AS payload_bytes
         FROM t`,
      ),
    "large_payload",
  );
  assert.deepEqual(summary, {
    rows: String(rowCount),
    min_sequence: "0",
    max_sequence: String(rowCount - 1),
    payload_bytes: String(rowCount * payloadSize),
  });

  await page.evaluate(() => window.akeTest.closeStore());
});

test("再読み込みしてもデータが残り、新しいセグメントの追加と合わせて読める", async ({ page }) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 1000, false);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate(() => window.akeTest.closeStore());

  // ページを読み込み直すと、ワーカーも Wasm のインスタンスも作り直される
  await page.reload();
  await page.waitForFunction(() => "akeTest" in window);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);

  // 前回のセグメントが一覧に含まれる (行数はファイルを読まないと分からない)
  const before = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(before.length, 1);
  assert.equal(before[0]?.rows, undefined);

  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 1000, 500, true);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());

  const after = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(after.length, 2);
  const afterFiles = await listPaths(page, directory);
  const afterPaths = afterFiles.filter((path) => path.endsWith(".parquet"));
  assert.equal(new Set(afterPaths).size, after.length, "セグメントのファイルが使い回されている");

  // 2 つのセグメントを合わせて、欠けも重複もなく読める
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT count(*) AS row_count, count(DISTINCT sequence) AS distinct_sequences, max(sequence) AS max_sequence FROM t",
      ),
    TABLE,
  );
  assert.deepEqual(summary, {
    row_count: "1500",
    distinct_sequences: "1500",
    max_sequence: "1499",
  });

  // コミットの完了を待たずに閉じても、依頼済みのコミットは保存され、読み戻せる
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 1500, 10, true);
    const pending = window.akeTest.commit();
    await window.akeTest.closeStore();
    await pending;
  }, TABLE);
  await page.reload();
  await page.waitForFunction(() => "akeTest" in window);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  const [committedOnClose] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT count(*) AS row_count, max(sequence) AS max_sequence FROM t",
      ),
    TABLE,
  );
  assert.deepEqual(committedOnClose, { row_count: "1510", max_sequence: "1509" });
  await page.evaluate(() => window.akeTest.closeStore());
});

test("コミットせずに終了すると、書き込み途中のセグメントは次の起動で片付けられる", async ({
  page,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  // 追加のたびにローグループが書き出されるよう、出力の目安を最小にする
  await page.evaluate((options) => window.akeTest.openStore(options), {
    directory,
    rowGroupTargetBytes: 1,
  });
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 100, true);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());

  // コミットしていない行が、書き込み中のファイルとして OPFS に現れるまで待つ
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 100, 100, true);
  }, TABLE);
  await waitUntil(
    "書き込み中のファイルが現れること",
    () => listPaths(page, directory),
    (paths) => paths.some((path) => path.endsWith(".parquet.tmp")),
  );

  // ストアを閉じずにページを読み込み直す (異常終了に見立てる)
  await page.reload();
  await page.waitForFunction(() => "akeTest" in window);
  const leftover = await listPaths(page, directory);
  assert.ok(
    leftover.some((path) => path.endsWith(".parquet.tmp")),
    `書き込み途中のファイルが残っていない: ${leftover.join(", ")}`,
  );

  // 次の起動で書き込み途中のファイルは削除され、コミット済みの行だけが読める
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  const remaining = await listPaths(page, directory);
  assert.equal(remaining.length, 1);
  assert.ok(
    remaining[0]?.endsWith("/000000.parquet") === true,
    `想定外のファイル: ${remaining[0]}`,
  );
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT count(*) AS row_count, max(sequence) AS max_sequence FROM t",
      ),
    TABLE,
  );
  assert.deepEqual(summary, { row_count: "100", max_sequence: "99" });
  await page.evaluate(() => window.akeTest.closeStore());
});

/** ストアを開き、失敗した場合はそのメッセージを、成功した場合は空文字列を返す */
function tryOpen(
  page: Page,
  directory: string,
  options: { readonly segmentMaxBytes?: number; readonly tickIntervalMs?: number },
): Promise<string> {
  return page.evaluate(
    async ([name, extra]) => {
      try {
        await window.akeTest.openStore({ directory: name, ...extra });
        return "";
      } catch (error) {
        return error instanceof Error ? error.message : String(error);
      }
    },
    [directory, options] as const,
  );
}

test("2 つのタブから同じストアを開くと、両方の行が 1 つのエンジンで保存される", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  const second = await context.newPage();
  await openPage(second);
  await second.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);

  // 同じテーブルへ、2 つのタブから重ならない行番号の行を追加する
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 300, false);
  }, TABLE);
  await second.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 300, 200, true);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());
  await second.evaluate(() => window.akeTest.commit());

  // どちらのタブから見ても、同じセグメントの一覧になる
  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.deepEqual(await second.evaluate(() => window.akeTest.snapshot()), segments);

  // 片方のタブがストアを閉じても、もう片方は追加を続けられる
  await page.evaluate(() => window.akeTest.closeStore());
  await second.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 500, 100, false);
  }, TABLE);
  await second.evaluate(() => window.akeTest.commit());

  const [summary] = await second.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT count(*) AS row_count, count(DISTINCT sequence) AS distinct_sequences, max(sequence) AS max_sequence FROM t",
      ),
    TABLE,
  );
  assert.deepEqual(summary, { row_count: "600", distinct_sequences: "600", max_sequence: "599" });
  assert.equal(await second.evaluate(() => window.akeTest.droppedRows()), 0);
  await second.evaluate(() => window.akeTest.closeStore());
});

test("起動済みのエンジンと違う設定では開けず、違う定義のテーブルはその場で拒否される", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 10, false);
  }, TABLE);
  await page.evaluate(() => window.akeTest.commit());
  const second = await context.newPage();
  await openPage(second);
  // エンジンの設定は起動した後に変えられないため、違う設定は拒否する
  assert.equal(
    await tryOpen(second, directory, { segmentMaxBytes: 1024 }),
    "store is already open with different options: segmentMaxBytes: expected=33554432, actual=1024",
  );
  assert.equal(
    await tryOpen(second, directory, { tickIntervalMs: 2000 }),
    "store is already open with different options: tickIntervalMs: expected=1000, actual=2000",
  );
  // 起動済みのエンジンと同じ設定の場合は開ける
  assert.equal(await tryOpen(second, directory, {}), "");

  // 同じ名前のテーブルを違う定義で使うと、table() がその場で拒否する
  const conflict = await second.evaluate(async (table) => {
    try {
      await window.akeTest.appendNullableRows(table, 0, 5, false);
      return "";
    } catch (error) {
      return error instanceof Error ? error.message : String(error);
    }
  }, TABLE);
  assert.ok(
    conflict.includes("schema does not match the engine") && conflict.includes(`table=${TABLE}`),
    `違う定義がその場で拒否されていない: ${conflict}`,
  );
  // 拒否された呼び出しは、行をテーブルへ送らないため、捨てた行として数えない
  assert.equal(await second.evaluate(() => window.akeTest.droppedRows()), 0);
  // 正しい定義で同じテーブルを取得し直すと、そのタブからも行を保存できる
  await second.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 10, 5, false);
  }, TABLE);
  await second.evaluate(() => window.akeTest.commit());
  // 保存した値は、先に開いたタブからも読める
  const saved = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT sequence, kind, sample_rate FROM t WHERE sequence >= 10 ORDER BY sequence",
      ),
    TABLE,
  );
  assert.deepEqual(
    saved.map((row) => [row["sequence"], row["kind"], row["sample_rate"]]),
    Array.from({ length: 5 }, (_, offset) => {
      const row = sampleRow(10 + offset);
      return [row.sequence.toString(), row.kind, row.sample_rate];
    }),
  );

  await page.evaluate(() => window.akeTest.closeStore());
  await second.evaluate(() => window.akeTest.closeStore());
});

test("タブが閉じると切り離され、開いているタブがなくなるとエンジンが止まる", async ({
  page,
  context,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  const second = await context.newPage();
  await openPage(second);
  // 残るタブが先にストアを開き、SharedWorker を作る。WebKit 27.2 には、SharedWorker を
  // 作成したタブを閉じると、残ったタブから SharedWorker を使えなくなる不具合がある。
  // 閉じるタブで SharedWorker を作らないようにし、不具合は次のテストで確かめる
  assert.equal(await tryOpen(second, directory, {}), "");
  assert.equal(await tryOpen(page, directory, {}), "");

  // 後から開いたタブを、ストアを閉じずに閉じる
  await page.close();
  await second.evaluate(() => window.akeTest.closeStore());

  // 開いているタブがなくなれば、エンジンは止まり、違う設定で開き直せる。
  // 閉じたタブが切り離されるまでは、起動済みのエンジンと違う設定として拒否される
  const newOptions = { segmentMaxBytes: 1024 };
  await waitUntil(
    "閉じたタブが切り離されること",
    () => tryOpen(second, directory, newOptions),
    (message) => message === "",
  );
  await second.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 10, false);
  }, TABLE);
  await second.evaluate(() => window.akeTest.commit());
  const segments = await second.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1);
  const newPaths = await listPaths(second, directory);
  assert.match(newPaths[0] ?? "", /^tables\/samples\/p\/\d+\/000000\.parquet$/u);
  await second.evaluate(() => window.akeTest.closeStore());
});

test("ストアを開くと永続化が要求され、永続化の状態と容量の見積もりを取得できる", async ({
  page,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  // 永続化を認めるかどうかはブラウザが決めるため、要求してもストアが開けることと、
  // 要求しない設定でも開けることを確かめる
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);
  await page.evaluate(() => window.akeTest.closeStore());
  await page.evaluate(
    (name) => window.akeTest.openStore({ directory: name, persist: false }),
    directory,
  );

  const status = await page.evaluate(() => window.akeTest.storageStatus());
  assert.equal(typeof status.persisted, "boolean");
  // Chromium は見積もりを必ず返す。使っている量は、使える量を超えない
  const { usageBytes, quotaBytes } = status;
  assert.ok(usageBytes !== undefined, "使っているバイト数の見積もりが返らない");
  assert.ok(quotaBytes !== undefined, "使えるバイト数の見積もりが返らない");
  assert.ok(usageBytes <= quotaBytes, `見積もりが逆転している: ${usageBytes} > ${quotaBytes}`);
  await page.evaluate(() => window.akeTest.closeStore());
});

test("時間の経過だけでローグループが書き出され、セグメントがローテーションされる", async ({
  page,
}) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  await page.evaluate(
    (options) =>
      window.akeTest.openStore({
        ...options,
        rowGroupIntervalMs: 100,
        segmentIntervalMs: 300,
        tickIntervalMs: 20,
      }),
    { directory },
  );
  await page.evaluate(async (table) => {
    await window.akeTest.appendSampleRows(table, 0, 50, false);
  }, TABLE);

  // コミットを呼ばなくても、ローテーションによって確定済みのセグメントが現れる
  const segments = await waitUntil(
    "確定済みのセグメントが現れること",
    () => page.evaluate(() => window.akeTest.snapshot()),
    (found) => found.length > 0,
  );
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.rows, "50");
  const [summary] = await page.evaluate(
    (table) => window.akeTest.query(table, "SELECT count(*) AS row_count FROM t"),
    TABLE,
  );
  assert.deepEqual(summary, { row_count: "50" });
  await page.evaluate(() => window.akeTest.closeStore());
});

test("コンパクションは、OPFS のセグメントを 1 つにまとめ、行をそのまま残す", async ({ page }) => {
  const directory = storeDirectory("observations");
  await openPage(page);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);

  // コミットのたびにセグメントが 1 つできる。3 つのセグメントに 100 行ずつ入れる
  for (let segment = 0; segment < 3; segment += 1) {
    await page.evaluate(
      async ([table, start]) => {
        await window.akeTest.appendSampleRows(table, start, 100, false);
      },
      [TABLE, segment * 100] as const,
    );
    await page.evaluate(() => window.akeTest.commit());
  }
  const before = await listPaths(page, directory);
  assert.equal(before.length, 3);

  assert.deepEqual(await page.evaluate(() => window.akeTest.compact()), {
    compacted: 1,
    replaced: 3,
  });
  // 置き換えた元のセグメントは、書き直したセグメントの公開の後に削除される
  const paths = await waitUntil(
    "元のセグメントの削除",
    () => listPaths(page, directory),
    (list) => list.length === 1,
  );
  assert.match(paths[0] ?? "", /\/000000-000002\.parquet$/u);

  // 一覧は、書き直したセグメント 1 つになる。行数は、元のセグメントの合計と一致する
  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.rows, "300");

  // 行は 1 つも失われず、重複もせず、追加した順に並んでいる
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT count(*) AS row_count,
                count(DISTINCT sequence) AS distinct_sequences,
                min(sequence) AS min_sequence,
                max(sequence) AS max_sequence,
                count(*) FILTER (WHERE sequence <> file_row_number) AS out_of_order
         FROM t`,
      ),
    TABLE,
  );
  assert.deepEqual(summary, {
    row_count: "300",
    distinct_sequences: "300",
    min_sequence: "0",
    max_sequence: "299",
    out_of_order: "0",
  });
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // まとめられるセグメントがなければ、何もしない
  assert.deepEqual(await page.evaluate(() => window.akeTest.compact()), {
    compacted: 0,
    replaced: 0,
  });
  await page.evaluate(() => window.akeTest.closeStore());
});

test("古い Snapshot は、削除して作り直したストアの新しいファイルを返さない", async ({ page }) => {
  const directory = storeDirectory("observations");
  // パーティションの幅はテーブルの時間 transform (hour) から決まるため、実行中に境界を
  // またぐことは通常ない。新旧のファイルのパスが実際に同じになったことは、書き込みの後に
  // 実測して確かめる
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  await page.evaluate(() => window.akeTest.commit());

  // ストアを閉じる前に取得した一覧を、閉じた後も保持する
  assert.equal(await page.evaluate(() => window.akeTest.holdSnapshot()), 1);
  const oldFiles = await listPaths(page, directory);
  const oldPaths = oldFiles.filter((path) => path.endsWith(".parquet"));
  assert.equal(oldPaths.length, 1, "閉じる前のセグメントが 1 つではない");
  await page.evaluate(() => window.akeTest.closeStore());
  await page.evaluate((name) => window.akeTest.destroyStore(name), directory);

  // 同じパーティションと連番で新しいファイルを作る
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 10, false);
  });
  await page.evaluate(() => window.akeTest.commit());
  const newFiles = await listPaths(page, directory);
  const newPaths = newFiles.filter((path) => path.endsWith(".parquet"));
  assert.deepEqual(
    newPaths,
    oldPaths,
    `古い Snapshot と同じパスを作れていない: old=${oldPaths.join(",")}, new=${newPaths.join(",")}`,
  );
  const read = await page.evaluate(() => window.akeTest.readHeldSnapshot());
  assert.equal(read.segments, 1);
  assert.notEqual(read.read, "returned", "古い Snapshot が新しいファイルを返している");
  assert.ok(!read.read.includes("timed out"), `古い Snapshot の読み取りが終わらない: ${read.read}`);
  await page.evaluate(() => window.akeTest.closeStore());
});

test("Store.destroy でストアのファイルをすべて削除できる", async ({ page }) => {
  const directory = storeDirectory("store-destroy");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate(async () => {
    await window.akeTest.appendSampleRows("samples", 0, 10, false);
    await window.akeTest.holdSampleTable("samples");
  });
  await page.evaluate(() => window.akeTest.commit());
  await page.evaluate(() => window.akeTest.closeStore());

  // 閉じた後に、閉じる前から持っているテーブルへ追加しようとすると拒否される
  const appendError = await page.evaluate(() => window.akeTest.appendHeldTableRow());
  assert.match(
    appendError,
    /closed/u,
    `閉じたストアのテーブルへの追加が拒否されていない: ${appendError}`,
  );

  const before = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
  assert.ok(before.length > 0, "削除前のファイルがない");
  await page.evaluate((name) => window.akeTest.destroyStore(name), directory);
  const after = await page.evaluate((name) => window.akeTest.listOpfs(name), directory);
  assert.deepEqual(after, [], "ストアのファイルが残っている");
});

test("Store.destroy は開いているストアを削除しない", async ({ page }) => {
  const directory = storeDirectory("store-destroy-open");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await assert.rejects(
    page.evaluate((name) => window.akeTest.destroyStore(name), directory),
    /store is already open/u,
  );
  await page.evaluate(() => window.akeTest.closeStore());
  await page.evaluate((name) => window.akeTest.destroyStore(name), directory);
});

test("Store.destroy は不正なディレクトリ名を拒否する", async ({ page }) => {
  await openPage(page);
  await assert.rejects(
    page.evaluate(() => window.akeTest.destroyStore("")),
    /invalid directory/u,
  );
});

test("appendBatch で Object.prototype と同名のカラムを省略しても、NULL と既定値になる", async ({
  page,
}) => {
  // toString、constructor、__proto__ と同名のカラムを持つテーブルに、そのカラムをすべて
  // 省略したバッチを渡す。バッチのオブジェクトは Object.prototype を継承しているため、
  // 自身のプロパティだけを見なければ、継承した関数や Object.prototype を値と取り違えて
  // 追加が失敗する。省略したカラムは、NULL を許容するものは NULL に、既定値を持つものは
  // 既定値になる
  const directory = storeDirectory("prototype-batch");
  await openPage(page);
  await page.evaluate((options) => window.akeTest.openStore(options), { directory });
  await page.evaluate((table) => window.akeTest.appendPrototypeBatchRows(table), "prototype_batch");
  await page.evaluate(() => window.akeTest.commit());
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // Object.prototype と同名の列は、DuckDB の行オブジェクトのプロパティと取り違えないよう、
  // 別の名前で受け取る。__proto__ は代入でプロトタイプを変更するキーでもある
  const rows = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT id, "toString" AS string_value, "constructor" AS constructor_value,
                "__proto__" AS proto FROM t ORDER BY id`,
      ),
    "prototype_batch",
  );
  // DuckDB は NULL を null として返す
  // oxlint-disable unicorn/no-null -- NULL が null として返ることを確かめる
  assert.deepEqual(
    rows,
    [
      { id: 1, string_value: null, constructor_value: "fallback", proto: null },
      { id: 2, string_value: null, constructor_value: "fallback", proto: null },
    ],
    `省略したカラムが NULL または既定値になっていない: ${JSON.stringify(rows)}`,
  );
  // oxlint-enable unicorn/no-null
  await page.evaluate(() => window.akeTest.closeStore());
});

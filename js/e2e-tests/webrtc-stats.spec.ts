// ブラウザの WebRTC 接続から得た統計情報 (getStats) を、@shiguredo/ake で溜め込めることを検証する。
//
// テストページの中でループバックの接続を張り、一定の間隔で getStats() の結果を追加する。
// 保存した内容は DuckDB-Wasm で読み戻し、テストページ側で数えた値と突き合わせる。

import assert from "node:assert/strict";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** 統計情報を溜めるテーブルの名前 */
const TABLE = "webrtc-stats";

test("WebRTC の統計情報を溜め込み、DuckDB-Wasm で集計できる", async ({ page, browserName }) => {
  // Firefox は、同じページの中で 2 つの接続をつなぐループバックの接続を確立できない
  test.skip(browserName === "firefox", "ループバックの WebRTC 接続を確立できない環境がある");
  await page.goto("/index.html");
  await page.waitForFunction(() => "akeTest" in window);
  // ローカルネットワークへのアクセスが許可されていない環境では、ICE の候補の収集が
  // 完了せず、ループバックの接続を張れない。CI の macOS のランナーがこれに当たる
  const loopbackAvailable = await page.evaluate(() => window.akeTest.loopbackAvailable());
  test.skip(!loopbackAvailable, "ICE の候補を収集できない環境がある");
  // WebKit は、テストを実行するたびに OPFS の内容が残る。テストごとにディレクトリの名前を
  // 変え、前回のテストのセグメントを読み込まないようにする
  const directory = storeDirectory("webrtc");
  // 収集中に Row Group が複数回書き出されるよう、出力の目安を小さくする
  await page.evaluate(
    (name) =>
      window.akeTest.openStore({
        directory: name,
        rowGroupTargetBytes: 64 * 1024,
        rowGroupIntervalMs: 500,
        tickIntervalMs: 100,
      }),
    directory,
  );

  const tally = await page.evaluate(() =>
    window.akeTest.collectWebRtcStats({ durationMs: 3000, intervalMs: 100 }),
  );
  await page.evaluate(() => window.akeTest.commit());
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 0);

  // 収集そのものが成立していること (接続が確立し、データが流れていること) を先に確かめる
  assert.ok(tally.samples >= 10, `getStats() の回数が少なすぎる: ${tally.samples}`);
  assert.ok(tally.callerDataChannelBytesSent > 0, "Data Channel でデータが送られていない");
  for (const type of ["candidate-pair", "data-channel", "outbound-rtp", "transport"]) {
    assert.ok((tally.rowsByType[type] ?? 0) > 0, `統計情報の種類 ${type} が収集されていない`);
  }

  // 追加した行が 1 行も欠けずに保存されている
  const [summary] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT count(*) AS rows,
                count(DISTINCT sample) AS samples,
                count(DISTINCT connection) AS connections
         FROM t`,
      ),
    TABLE,
  );
  assert.deepEqual(summary, {
    rows: String(tally.rows),
    samples: String(tally.samples),
    connections: "2",
  });

  // 統計情報の種類ごとの行数が、テストページ側で数えた値と一致する
  const byType = await page.evaluate(
    (table) => window.akeTest.query(table, "SELECT type, count(*) AS rows FROM t GROUP BY type"),
    TABLE,
  );
  assert.deepEqual(
    Object.fromEntries(byType.map((row) => [row["type"], Number(row["rows"])])),
    tally.rowsByType,
  );

  // 累積値である bytesSent は最後に観測した値が最大であり、時間とともに減ることがない
  const [dataChannel] = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `WITH sent AS (
           SELECT value, value - lag(value) OVER (ORDER BY sample) AS delta
           FROM t
           WHERE connection = 'caller' AND type = 'data-channel' AND name = 'bytesSent'
         )
         SELECT max(value) AS max_bytes_sent,
                count(*) FILTER (WHERE delta < 0) AS decreases,
                count(*) FILTER (WHERE delta > 0) AS increases
         FROM sent`,
      ),
    TABLE,
  );
  assert.equal(dataChannel?.["max_bytes_sent"], tally.callerDataChannelBytesSent);
  assert.equal(dataChannel?.["decreases"], "0");
  assert.ok(Number(dataChannel?.["increases"]) > 0, "bytesSent が一度も増えていない");

  // 文字列の項目も保存されている (Data Channel のラベルは接続時に指定した値である)
  const labels = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        "SELECT DISTINCT text FROM t WHERE type = 'data-channel' AND name = 'label'",
      ),
    TABLE,
  );
  assert.deepEqual(labels, [{ text: "ake" }]);

  // 収集中に複数の Row Group が書き出され、通し番号の統計情報が Row Group ごとに付いている
  const rowGroups = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT CAST(stats_min_value AS INTEGER) AS min_sample,
                CAST(stats_max_value AS INTEGER) AS max_sample
         FROM files WHERE path_in_schema = 'sample' ORDER BY row_group_id`,
      ),
    TABLE,
  );
  assert.ok(rowGroups.length > 1, `Row Group が 1 つにまとまっている: ${rowGroups.length}`);
  assert.equal(rowGroups[0]?.["min_sample"], 0);
  assert.equal(rowGroups.at(-1)?.["max_sample"], tally.samples - 1);

  await page.evaluate(() => window.akeTest.closeStore());
});

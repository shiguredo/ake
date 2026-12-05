// ブラウザ上で JSON のテキストを行として取り込み、OPFS へ Parquet として保存できることを検証する。
//
// 保存したファイルは DuckDB-Wasm で読み戻し、追加したテキストと突き合わせる。

import assert from "node:assert/strict";

import type { Page } from "@playwright/test";

import { storeDirectory } from "./directory.ts";
import { test } from "./fixtures.ts";

/** JSON のテキストを取り込むテーブルの名前 */
const TABLE = "http_log";

/** テストページを開き、公開される関数が使えるようになるまで待つ */
async function openPage(page: Page): Promise<void> {
  await page.goto("/index.html");
  await page.waitForFunction(() => "akeTest" in window);
}

test("JSON のテキストを行として保存し、DuckDB-Wasm で時刻と値を読み戻せる", async ({ page }) => {
  const directory = storeDirectory("json-logs");
  await openPage(page);
  await page.evaluate((name) => window.akeTest.openStore({ directory: name }), directory);

  // 行にできるテキストと、行にできないテキストを混ぜて追加する。
  // 行にできるテキストは行ごとに形が違い、時刻の表記もオフセットつき・UTC・マイクロ秒の桁つきを混ぜる
  const texts = [
    '{"time":"2026-12-01T09:00:00.123456+09:00","ts":1796083200123.456,"status":200,"path":"/"}',
    "not json",
    '{"time":"2026-12-01T00:00:01Z","path":"/データ","big":9007199254740993}',
    '{"status":500}',
    '{"time":"2026-12-01T00:00:02Z","status":"ok"}',
    '{"time":"1969-12-31T23:59:59.999999Z","ts":-0.001,"status":null,"tags":["a",null,true]}',
  ];
  await page.evaluate(
    async ([table, list]) => {
      await window.akeTest.appendJsonTexts(table, list);
    },
    [TABLE, texts] as const,
  );
  await page.evaluate(() => window.akeTest.commit());

  // 行にできなかった 3 件は保存されず、理由とともに知らされる
  assert.equal(await page.evaluate(() => window.akeTest.droppedRows()), 3);
  assert.deepEqual(await page.evaluate(() => window.akeTest.droppedReasons()), [
    "invalid json: position=1, message=unexpected char while parsing Null at byte position 1",
    'json value is missing: column="event_time", key="time"',
    'json value does not match the column type: column="status", position=40',
  ]);

  const segments = await page.evaluate(() => window.akeTest.snapshot());
  assert.equal(segments.length, 1);
  assert.equal(segments[0]?.rows, "3");

  // 型付きのカラムは、時刻として読める。マイクロ秒の桁まで保たれ、追加した順に並ぶ。
  // NULL は、結果を比べやすいよう文字列にして受け取る
  const rows = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT typeof(event_time) AS time_type,
                epoch_us(event_time) AS event_micros,
                coalesce(CAST(epoch_us(sampled_at) AS VARCHAR), 'NULL') AS sampled_micros,
                coalesce(CAST(status AS VARCHAR), 'NULL') AS status
         FROM t ORDER BY file_row_number`,
      ),
    TABLE,
  );
  assert.deepEqual(rows, [
    {
      time_type: "TIMESTAMP WITH TIME ZONE",
      event_micros: "1796083200123456",
      sampled_micros: "1796083200123456",
      status: "200",
    },
    {
      time_type: "TIMESTAMP WITH TIME ZONE",
      event_micros: "1796083201000000",
      sampled_micros: "NULL",
      status: "NULL",
    },
    {
      time_type: "TIMESTAMP WITH TIME ZONE",
      // 1970 年より前の時刻も、マイクロ秒より細かい桁は負の無限大の方向へ切り捨てられる
      event_micros: "-1",
      sampled_micros: "-1",
      status: "NULL",
    },
  ]);

  // テキストの全体は VARIANT のカラムに入り、型付きのカラムへ写していないキーも取り出せる
  const payloads = await page.evaluate(
    (table) =>
      window.akeTest.query(
        table,
        `SELECT typeof(payload) AS payload_type,
                coalesce(CAST(payload.path AS VARCHAR), 'NULL') AS path,
                coalesce(CAST(payload.big AS VARCHAR), 'NULL') AS big,
                CAST(payload.time AS VARCHAR) AS time
         FROM t ORDER BY file_row_number`,
      ),
    TABLE,
  );
  assert.deepEqual(payloads, [
    {
      payload_type: "VARIANT",
      path: "/",
      big: "NULL",
      time: "2026-12-01T09:00:00.123456+09:00",
    },
    {
      payload_type: "VARIANT",
      path: "/データ",
      // 53 bit を超える整数も、丸められずに保存されている
      big: "9007199254740993",
      time: "2026-12-01T00:00:01Z",
    },
    {
      payload_type: "VARIANT",
      path: "NULL",
      big: "NULL",
      time: "1969-12-31T23:59:59.999999Z",
    },
  ]);

  await page.evaluate(() => window.akeTest.closeStore());
});

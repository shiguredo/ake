// WebRTC の統計情報を 1 秒に 1 回、接続の数だけまとめて投入したときの、
// 追加の速度と保存容量を計測する。
//
// 実際のループバック接続 (映像・音声・Data Channel) から採取した getStats() の出力を使う。
// 接続の数を増やすときは、採取した統計を接続ごとに時点をずらして使い回す。そのため
// 採取した回数より接続が多い計測では、同じ内容の統計が同じ回に重複し、圧縮後のサイズが
// 実際より小さく出る。

import { test } from "@playwright/test";

import type { RunResult, StatsFormat } from "./api.ts";

/** 統計情報を採取する回数。接続ごとに時点をずらすため、多めに採取する */
const CAPTURE_SAMPLES = 120;

/** 統計情報を採取する間隔 (ミリ秒) */
const CAPTURE_INTERVAL_MS = 200;

/** 1 つの計測で投入する回数 */
const TICKS = 20;

/** 投入する間隔 (ミリ秒) */
const INTERVAL_MS = 1000;

/** 計測する接続の数 */
const CONNECTIONS = [1, 10, 100, 1000] as const;

/** 計測する保存の形式 */
const FORMATS: readonly StatsFormat[] = ["wide", "long"];

/** Row Group を出力する間隔 (ミリ秒) の既定値 */
const DEFAULT_ROW_GROUP_INTERVAL_MS = 5000;

/**
 * Row Group を出力する間隔を長くした場合の値 (ミリ秒)
 *
 * 計測の時間 (20 秒) より長くし、時間の経過による出力が起きないようにする。
 */
const LONG_ROW_GROUP_INTERVAL_MS = 60_000;

/** 数値の並びの、指定した割合の位置にある値を返す */
function percentile(values: readonly number[], ratio: number): number {
  const sorted = values.toSorted((left, right) => left - right);
  const index = Math.min(sorted.length - 1, Math.floor(sorted.length * ratio));
  return sorted[index] ?? 0;
}

/** 数値を、指定した小数点以下の桁数の文字列にする */
function fixed(value: number, digits: number): string {
  return value.toFixed(digits);
}

/** 計測結果を、表の 1 行にする */
function row(result: RunResult): string {
  const append = result.ticks.map((tick) => tick.appendMs);
  const flush = result.ticks.map((tick) => tick.flushMs);
  const snapshot = result.ticks.map((tick) => tick.snapshotMs);
  const ingest = result.ticks.map((tick) => tick.ingestMs);
  const late = result.ticks.map((tick) => tick.lateMs);
  const rowsPerTick = result.rows / result.ticks.length;
  return [
    result.format,
    result.connections,
    result.rowGroupIntervalMs / 1000,
    result.tables,
    Math.round(rowsPerTick),
    fixed(percentile(append, 0.5), 1),
    fixed(Math.max(...append), 1),
    fixed(percentile(flush, 0.5), 1),
    fixed(Math.max(...flush), 1),
    fixed(percentile(snapshot, 0.5), 1),
    fixed(Math.max(...snapshot), 1),
    fixed(percentile(ingest, 0.5), 1),
    fixed(Math.max(...ingest), 1),
    fixed(Math.max(...late), 1),
    fixed(result.commitMs, 1),
    result.segments,
    result.parquetBytes,
    fixed(result.parquetBytes / result.ticks.length, 0),
    result.jsonBytes,
    result.gzipBytes,
    fixed(result.jsonBytes / result.parquetBytes, 1),
    fixed(result.gzipBytes / result.parquetBytes, 2),
    result.droppedRows,
  ].join("\t");
}

test("WebRTC の統計情報を 1 秒に 1 回投入したときの速度と容量を計測する", async ({
  page,
  browser,
  headless,
}) => {
  // どのブラウザで取った値かを、結果と一緒に残す
  const userAgent = await page.evaluate(() => navigator.userAgent);
  console.log(
    "BROWSER",
    JSON.stringify({
      name: browser.browserType().name(),
      version: browser.version(),
      headless,
      userAgent,
    }),
  );
  await page.goto("/index.html");
  await page.waitForFunction(() => "akeBench" in window);

  const summary = await page.evaluate((options) => window.akeBench.captureStats(options), {
    samples: CAPTURE_SAMPLES,
    intervalMs: CAPTURE_INTERVAL_MS,
  });
  console.log("CAPTURE", JSON.stringify(summary));

  console.log(
    [
      "RESULT",
      "format",
      "connections",
      "row_group_interval_s",
      "tables",
      "rows/tick",
      "append_p50_ms",
      "append_max_ms",
      "flush_p50_ms",
      "flush_max_ms",
      "snapshot_p50_ms",
      "snapshot_max_ms",
      "ingest_p50_ms",
      "ingest_max_ms",
      "late_max_ms",
      "commit_ms",
      "segments",
      "parquet_bytes",
      "parquet_bytes/tick",
      "jsonl_bytes",
      "jsonl_gzip_bytes",
      "jsonl/parquet",
      "gzip/parquet",
      "dropped_rows",
    ].join("\t"),
  );
  for (const format of FORMATS) {
    for (const connections of CONNECTIONS) {
      const result = await page.evaluate((options) => window.akeBench.run(options), {
        format,
        connections,
        ticks: TICKS,
        intervalMs: INTERVAL_MS,
        rowGroupIntervalMs: DEFAULT_ROW_GROUP_INTERVAL_MS,
      });
      console.log(`RESULT\t${row(result)}`);
    }
  }
  // 接続が少ないときは Row Group 1 つあたりの行数が少なく、カラムごとの固定の大きさが
  // 支配的になる。出力の間隔を長くした場合の容量も計測する
  for (const format of FORMATS) {
    for (const connections of [1, 10]) {
      const result = await page.evaluate((options) => window.akeBench.run(options), {
        format,
        connections,
        ticks: TICKS,
        intervalMs: INTERVAL_MS,
        rowGroupIntervalMs: LONG_ROW_GROUP_INTERVAL_MS,
      });
      console.log(`RESULT\t${row(result)}`);
    }
  }
});

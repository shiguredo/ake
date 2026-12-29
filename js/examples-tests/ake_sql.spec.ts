// Ake SQL のサンプルで、WebRTC の統計情報を型付きのテーブルへ保存し、Ake SQL で集計する。

import assert from "node:assert/strict";

import type { Locator, Page } from "@playwright/test";

import { test } from "../e2e-tests/fixtures.ts";
import {
  READY,
  collectAndCommit,
  isSettled,
  listStoreFiles,
  loopbackAvailable,
  readTab,
  waitUntil,
} from "./sample_helpers.ts";

/**
 * テスト全体の時間の上限 (ミリ秒)
 *
 * 収集とコミット、Ake SQL の実行を順に待つ。WebRTC の接続と Ake SQL の Wasm の読み込みにも
 * 時間がかかるため、playwright.config.ts の既定値より長く取る。
 */
const TEST_TIMEOUT_MS = 120_000;

/** Ake SQL のサンプルのストアのディレクトリ。サンプルの DIRECTORY と同じ値を使う */
const STORE_DIRECTORY = "ake-example-sql";

/** Ake SQL の集計の区画を返す */
function querySectionOf(page: Page): Locator {
  return page.locator("section", {
    has: page.getByRole("heading", { name: "4. Ake SQL で集計する" }),
  });
}

/** 結果の表の列名を返す */
function headersOf(section: Locator): Promise<string[]> {
  return section.locator("thead th").allTextContents();
}

/** 結果の表の行を、セルの文字列の並びとして返す */
function rowsOf(section: Locator): Promise<string[][]> {
  return section
    .locator("tbody tr")
    .evaluateAll((rows) =>
      rows.map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent ?? "")),
    );
}

/** 結果の 1 行を、列名からセルを引ける対応にする */
function recordOf(headers: readonly string[], row: readonly string[]): ReadonlyMap<string, string> {
  return new Map(headers.map((name, index): readonly [string, string] => [name, row[index] ?? ""]));
}

/**
 * プリセットを選び、期待した列の結果が表示されるまで待つ
 *
 * 結果の各行は、列名からセルを引ける対応として返す。集計に失敗した場合は、
 * 結果の列を確かめる前に失敗させる。
 */
async function runPreset(
  page: Page,
  section: Locator,
  label: string,
  headers: readonly string[],
): Promise<readonly ReadonlyMap<string, string>[]> {
  await section.getByRole("button", { name: label }).click();
  const result = await waitUntil(
    `${label}の結果が表示されること`,
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) =>
      (value.headers.join(",") === headers.join(",") && value.rows.length > 0) ||
      value.state.errors.length > 0,
  );
  assert.deepEqual(result.state.errors, [], `${label}の実行で失敗している`);
  assert.deepEqual(result.headers, [...headers]);
  assert.ok(result.rows.length > 0, `${label}の結果が空である`);
  return result.rows.map((row) => recordOf(headers, row));
}

/**
 * 次の収集結果を確定してから、接続の最新状態を返す
 *
 * WebKit では Data Channel の統計に受信数が反映されるまで時間がかかることがある。
 * 収集を続け、確定した結果に callee の受信数が入るまで呼び出し側で待つ。
 */
async function commitAndRunLatest(
  page: Page,
  section: Locator,
  headers: readonly string[],
): Promise<readonly ReadonlyMap<string, string>[]> {
  const before = await readTab(page);
  await waitUntil(
    "次の統計情報が追加されること",
    () => readTab(page),
    (state) => state.appendedRows > before.appendedRows,
  );
  const beforeCommit = await readTab(page);
  await page.getByRole("button", { name: "今すぐ保存する" }).click();
  await waitUntil(
    "最新の統計情報が確定すること",
    () => readTab(page),
    (state) => state.segmentPaths.join("\n") !== beforeCommit.segmentPaths.join("\n"),
  );
  return runPreset(page, section, "接続の最新状態", headers);
}

test("Ake SQL のサンプルで統計情報を保存し、集計する", async ({ page }) => {
  test.setTimeout(TEST_TIMEOUT_MS);

  await page.goto("/");
  await page.getByText(READY, { exact: true }).waitFor();

  // メインのページは Browser Data Lake Ake のサンプルであり、別ページへのリンクを持つ
  await page.getByRole("heading", { name: "Browser Data Lake Ake のサンプル" }).waitFor();
  await page
    .getByText("WebRTC の統計情報を Browser Data Lake Ake で保存し、集計します。", { exact: false })
    .waitFor();
  assert.equal(
    await page.getByRole("link", { name: "DuckDB-Wasm で集計するサンプル" }).getAttribute("href"),
    "./duckdb-wasm/",
    "DuckDB-Wasm のサンプルへのリンクが違う",
  );
  assert.equal(
    await page.getByRole("link", { name: "Ake で暗号化のサンプル" }).getAttribute("href"),
    "./encryption/",
    "暗号化のサンプルへのリンクが違う",
  );

  // 初期表示の SQL は Ake SQL のテーブルを参照する
  const initialSql = await page.locator("textarea").inputValue();
  assert.ok(initialSql.includes("FROM rtc_stats"), "初期表示の SQL に FROM rtc_stats がない");
  assert.ok(!initialSql.includes("iceberg_scan"), "初期表示の SQL に iceberg_scan がある");
  // SQL 入力欄の上に重ねたハイライト表示があり、キーワードに色が付いている
  const highlightedSql = page.locator("[data-sql-highlight]");
  assert.equal(await highlightedSql.count(), 1, "SQL 入力欄のハイライト表示がない");
  assert.ok(
    (await highlightedSql.locator("span[style]").count()) > 0,
    "SQL 入力欄がハイライトされていない",
  );

  // 以前の実行で残ったデータがあると、最初の集計結果が空であることを前提にできない。
  // ページの削除操作で空にしてから始める。Ake SQL モードの削除もここで確かめる
  page.once("dialog", (dialog) => {
    void dialog.accept();
  });
  await page.getByRole("button", { name: "すべて削除する" }).click();
  await waitUntil(
    "空のストアを開き直すこと",
    () => readTab(page),
    (state) => isSettled(state) && state.segmentPaths.length === 0,
  );
  const remaining = await listStoreFiles(page, STORE_DIRECTORY);
  assert.deepEqual(
    remaining,
    ["iceberg-catalog"],
    "削除後に Ake SQL のストアにデータファイルが残っている",
  );

  // データがない間は、集計結果の場所に案内を出す
  await page
    .getByText("データを保存すると、ここに集計結果が表示されます。", { exact: true })
    .waitFor();

  test.skip(!(await loopbackAvailable(page)), "ICE の候補を収集できない環境がある");

  const paths = await collectAndCommit(page);
  assert.ok(paths.length > 0, "確定済みのセグメントが表示されていない");

  const section = querySectionOf(page);

  // コミットの後に、初期の SQL が自動で実行される
  const initial = await waitUntil(
    "Ake SQL の集計結果が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) => value.rows.length > 0 || value.state.errors.length > 0,
  );
  assert.deepEqual(initial.state.errors, [], "Ake SQL の集計で失敗している");
  assert.deepEqual(
    initial.headers,
    ["type", "rows", "first_time", "last_time"],
    "初期の SQL の結果の列が違う",
  );
  assert.ok(initial.rows.length > 0, "種類ごとの行数の結果が空である");
  for (const row of initial.rows) {
    assert.ok(Number(row.at(1)) > 0, `種類ごとの行数が正の数でない: ${JSON.stringify(row)}`);
  }

  // プリセットを選ぶと、確定済みのセグメントに対して SQL を実行する
  await section.getByRole("button", { name: "種類と接続ごとの行数" }).click();
  const byConnection = await waitUntil(
    "種類と接続ごとの行数が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) =>
      (value.headers.join(",") === "type,connection,rows" && value.rows.length > 0) ||
      value.state.errors.length > 0,
  );
  assert.deepEqual(byConnection.state.errors, [], "プリセットの実行で失敗している");
  assert.deepEqual(byConnection.headers, ["type", "connection", "rows"]);
  assert.ok(byConnection.rows.length > 0, "種類と接続ごとの行数の結果が空である");
  for (const row of byConnection.rows) {
    assert.ok(Number(row.at(-1)) > 0, `種類と接続ごとの行数が正の数でない: ${JSON.stringify(row)}`);
  }

  // 接続の最新状態は、caller と callee の 2 行になり、それぞれの最新の transport、
  // candidate-pair、data-channel、outbound-rtp、inbound-rtp の値が 1 行にまとまる
  const latestHeaders = [
    "connection",
    "ice_state",
    "dtls_state",
    "candidate_pair_state",
    "rtt_seconds",
    "available_outgoing_bitrate",
    "channel_label",
    "channel_state",
    "messages_sent",
    "messages_received",
    "outbound_fps",
    "quality_limitation_reason",
    "inbound_fps",
    "inbound_jitter",
  ] as const;
  const latest = await waitUntil(
    "callee の受信メッセージ数が正になること",
    () => commitAndRunLatest(page, section, latestHeaders),
    (rows) => {
      const callee = rows.find((row) => row.get("connection") === "callee");
      return callee !== undefined && Number(callee.get("messages_received")) > 0;
    },
  );
  await page.getByRole("button", { name: "収集を止める" }).click();
  assert.equal(latest.length, 2, "接続の最新状態の行数が 2 でない");
  const latestByConnection = new Map(latest.map((record) => [record.get("connection"), record]));
  assert.ok(latestByConnection.has("caller"), "接続の最新状態に caller がない");
  assert.ok(latestByConnection.has("callee"), "接続の最新状態に callee がない");
  for (const record of latest) {
    // ICE は接続が確立した後に connected から completed へ変わる
    assert.ok(
      ["connected", "completed"].includes(record.get("ice_state") ?? ""),
      "ICE の状態が connected でも completed でもない",
    );
    assert.equal(record.get("dtls_state"), "connected", "DTLS の状態が connected でない");
    assert.equal(
      record.get("candidate_pair_state"),
      "succeeded",
      "候補ペアの状態が succeeded でない",
    );
    assert.equal(record.get("channel_label"), "ake", "Data Channel のラベルが ake でない");
    assert.equal(record.get("channel_state"), "open", "Data Channel の状態が open でない");
  }
  // Data Channel は caller から送り、callee が受け取る
  const callerLatest = latestByConnection.get("caller");
  assert.ok(callerLatest !== undefined, "caller の最新状態がない");
  assert.ok(
    Number(callerLatest.get("messages_sent")) > 0,
    "caller の送信メッセージ数が正の数でない",
  );
  assert.equal(callerLatest.get("messages_received"), "0", "caller の受信メッセージ数が 0 でない");
  const calleeLatest = latestByConnection.get("callee");
  assert.ok(calleeLatest !== undefined, "callee の最新状態がない");
  assert.ok(
    Number(calleeLatest.get("messages_received")) > 0,
    "callee の受信メッセージ数が正の数でない",
  );
  assert.equal(calleeLatest.get("messages_sent"), "0", "callee の送信メッセージ数が 0 でない");

  // Data Channel のスループットは、直前の観測との差分と 1 秒あたりの送信量を新しい順に並べる
  const throughputHeaders = [
    "stats_time",
    "bytes_sent",
    "delta_bytes",
    "delta_messages",
    "bytes_per_second",
  ] as const;
  const throughput = await runPreset(
    page,
    section,
    "Data Channel のスループット",
    throughputHeaders,
  );
  for (const record of throughput) {
    assert.ok(Number(record.get("bytes_sent")) > 0, "bytes_sent が正の数でない");
    assert.ok(Number(record.get("delta_bytes")) > 0, "delta_bytes が正の数でない");
    assert.ok(Number(record.get("delta_messages")) > 0, "delta_messages が正の数でない");
    assert.ok(Number(record.get("bytes_per_second")) > 0, "bytes_per_second が正の数でない");
  }
  const statsTimes = throughput.map((record) => Number(record.get("stats_time")));
  assert.deepEqual(
    statsTimes,
    statsTimes.toSorted((left, right) => right - left),
    "スループットの結果が新しい順に並んでいない",
  );

  // 送信と受信の突き合わせは、outbound-rtp と inbound-rtp を kind で結合し、
  // codec の mime_type も左結合で付ける
  const matchHeaders = [
    "kind",
    "mime_type",
    "bytes_sent",
    "bytes_received",
    "packets_sent",
    "packets_received",
    "frames_encoded",
    "frames_decoded",
    "sent_fps",
    "received_fps",
    "frame_width",
    "frame_height",
    "jitter",
    "packets_lost",
    "total_encode_time",
    "total_decode_time",
  ] as const;
  const matched = await runPreset(page, section, "送信と受信の突き合わせ", matchHeaders);
  for (const record of matched) {
    for (const name of [
      "bytes_sent",
      "bytes_received",
      "packets_sent",
      "packets_received",
      "frames_encoded",
      "frames_decoded",
    ]) {
      assert.ok(Number(record.get(name)) > 0, `${name} が正の数でない`);
    }
  }

  // 送信側の品質は、outbound-rtp の最新の行からエンコードの項目を取り出す
  const qualityHeaders = [
    "connection",
    "kind",
    "frames_encoded",
    "key_frames_encoded",
    "frames_per_second",
    "frame_width",
    "frame_height",
    "target_bitrate",
    "total_encode_time",
    "total_packet_send_delay",
    "retransmitted_bytes_sent",
    "retransmitted_packets_sent",
    "nack_count",
    "pli_count",
    "fir_count",
    "quality_limitation_reason",
  ] as const;
  const quality = await runPreset(page, section, "送信側の品質", qualityHeaders);
  const sender = quality.find((record) => record.get("connection") === "caller");
  assert.ok(sender !== undefined, "caller の送信側の品質がない");
  assert.ok(Number(sender.get("frames_encoded")) > 0, "frames_encoded が正の数でない");

  // 種類ごとの項目の埋まり具合は、count(カラム) で種類ごとに項目があるかを見る
  const coverageHeaders = [
    "type",
    "rows",
    "bytes_sent",
    "bytes_received",
    "packets_sent",
    "packets_lost",
    "frames_encoded",
    "frames_decoded",
    "jitter",
    "rtt",
    "quality_limit",
    "candidate_type",
    "mime_type",
    "codec_id",
    "state",
  ] as const;
  const coverage = await runPreset(page, section, "種類ごとの項目の埋まり具合", coverageHeaders);
  const coverageByType = new Map(coverage.map((record) => [record.get("type"), record]));
  for (const type of ["candidate-pair", "data-channel", "outbound-rtp", "transport"]) {
    const record = coverageByType.get(type);
    assert.ok(record !== undefined, `種類 ${type} の行がない`);
    assert.ok(Number(record.get("rows")) > 0, `種類 ${type} の行数が正の数でない`);
  }
  assert.ok(
    Number(coverageByType.get("candidate-pair")?.get("state")) > 0,
    "candidate-pair に state がない",
  );
  assert.ok(
    Number(coverageByType.get("data-channel")?.get("state")) > 0,
    "data-channel に state がない",
  );
  assert.ok(Number(coverageByType.get("codec")?.get("mime_type")) > 0, "codec に mime_type がない");

  // 1 秒ごとのスループットは、recorded_at を time_bucket で区切り、秒ごとに数える
  const perSecondHeaders = [
    "bucket",
    "connection",
    "rows",
    "types",
    "packets_sent",
    "max_bytes_sent",
  ] as const;
  const perSecond = await runPreset(page, section, "1 秒ごとのスループット", perSecondHeaders);
  for (const record of perSecond) {
    // time_bucket の結果を文字列にした、UTC の秒までの表記である
    assert.match(
      record.get("bucket") ?? "",
      /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\+00$/u,
      "バケットの表記が UTC の秒まででない",
    );
    assert.ok(Number(record.get("rows")) > 0, "rows が正の数でない");
    assert.ok(Number(record.get("types")) > 0, "types が正の数でない");
    assert.ok(Number(record.get("packets_sent")) > 0, "packets_sent が正の数でない");
    assert.ok(Number(record.get("max_bytes_sent")) > 0, "max_bytes_sent が正の数でない");
  }

  // 送信と受信の一覧は、UNION ALL で outbound-rtp と inbound-rtp の行を縦に並べる
  const unionHeaders = ["connection", "type", "kind", "bytes", "frames", "packets"] as const;
  const union = await runPreset(page, section, "送信と受信の一覧", unionHeaders);
  assert.equal(union.length, 2, "送信と受信の一覧の行数が 2 でない");
  const unionByType = new Map(union.map((record) => [record.get("type"), record]));
  assert.equal(
    unionByType.get("outbound-rtp")?.get("connection"),
    "caller",
    "outbound-rtp の接続が caller でない",
  );
  assert.equal(
    unionByType.get("inbound-rtp")?.get("connection"),
    "callee",
    "inbound-rtp の接続が callee でない",
  );
  for (const record of union) {
    assert.ok(Number(record.get("bytes")) > 0, "bytes が正の数でない");
    assert.ok(Number(record.get("frames")) > 0, "frames が正の数でない");
    assert.ok(Number(record.get("packets")) > 0, "packets が正の数でない");
  }

  // 入力した SQL を「今すぐ実行する」で実行できる
  await page.locator("textarea").fill("SELECT count(*) AS rows FROM rtc_stats");
  // 入力した SQL に合わせて、ハイライト表示も更新される
  assert.equal(
    (await highlightedSql.textContent()) ?? "",
    "SELECT count(*) AS rows FROM rtc_stats",
    "SQL 入力欄のハイライト表示が入力内容と一致しない",
  );
  await page.getByRole("button", { name: "今すぐ実行する" }).click();
  const counted = await waitUntil(
    "入力した SQL の集計結果が表示されること",
    async () => ({
      state: await readTab(page),
      headers: await headersOf(section),
      rows: await rowsOf(section),
    }),
    (value) =>
      (value.headers.join(",") === "rows" && value.rows.length > 0) ||
      value.state.errors.length > 0,
  );
  assert.deepEqual(counted.state.errors, [], "入力した SQL の実行で失敗している");
  assert.deepEqual(counted.headers, ["rows"]);
  assert.ok(Number(counted.rows[0]?.[0]) > 0, "行数の集計結果が正の数でない");
});

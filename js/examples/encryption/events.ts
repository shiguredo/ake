// パスキーで鍵を取得するたびにストアを開き、処理が終わるまでにストアと DuckDB の両方を閉じる。
// 暗号化したストアには、WebRTC の統計情報を追記し続ける。

import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import { Store } from "@shiguredo/ake";
import type { CatalogSnapshot } from "@shiguredo/ake";

import { quote, registerSnapshot, startDuckdb, stopDuckdb } from "../duckdb.ts";
import { STATS_SCHEMA, STATS_TABLE, statsRowsOf } from "../stats.ts";
import { startLoopback } from "../webrtc.ts";
import type { Loopback } from "../webrtc.ts";

/** WebRTC のストアやその SQL 入力欄とは共有しない。 */
export const DIRECTORY = "ake-example-encryption";

/** getStats() を呼び出す間隔 (ミリ秒) */
const COLLECT_INTERVAL_MS = 1000;

/** 集計に使う、読み取り方法ごとの値 */
export interface Totals {
  readonly rows: number;
  readonly types: number;
}

/** 鍵を登録せずに DuckDB で集計したときの結果 */
export interface WithoutKey {
  /** 暗号化されたファイルを読もうとしたときのエラー */
  readonly error: string;
  /** count(*) は manifest の行数だけで答えられる場合がある。答えられなかった場合は undefined */
  readonly count: number | undefined;
}

/** 鍵や復号後のファイルは画面に渡さない。 */
export interface Results {
  readonly version: number;
  readonly fileCount: number;
  readonly bytes: number;
  readonly ake: Totals;
  readonly iceberg: Totals;
  readonly parquet: Totals;
  readonly withoutKey: WithoutKey;
  readonly sql: string;
}

/** 鍵そのものではなく、登録時に付けた名前を SQL に指定する。 */
function aggregateSql(scan: "iceberg_scan" | "read_parquet", source: string): string {
  return `SELECT count(*)::INTEGER AS row_count,
       count(DISTINCT type)::INTEGER AS type_count
FROM ${scan}(
  ${source},
  encryption_config = {footer_key: 'demo'}
)`;
}

async function aggregate(connection: AsyncDuckDBConnection, sql: string): Promise<Totals> {
  const result = await connection.query(sql);
  const rows: unknown = result.getChild("row_count")?.get(0);
  const types: unknown = result.getChild("type_count")?.get(0);
  if (typeof rows !== "number" || typeof types !== "number") {
    throw new TypeError("expected integer row and type counts from DuckDB");
  }
  return { rows, types };
}

/** 失敗の内容を画面へ出せる文字列にする */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * ファイルの形式と、Ake がカタログに公開したセグメントのサイズを実物と照合する。
 * PARE は Apache Parquet Format の Encryption.md §5.3 で定義され、将来変更される可能性がある。
 */
async function encryptedBytes(snapshot: CatalogSnapshot): Promise<number> {
  let bytes = 0;
  for (const segment of snapshot.segments) {
    const file = await snapshot.getFile(segment);
    if ((await file.slice(0, 4).text()) !== "PARE" || BigInt(file.size) !== segment.bytes) {
      throw new Error("invalid encrypted Parquet header or size");
    }
    bytes += file.size;
  }
  return bytes;
}

/**
 * 鍵を登録せずに DuckDB で集計したときに何が起きるかを確かめる
 *
 * 暗号化されたファイルを読む集計は失敗する。count(*) は manifest の行数だけで答えられる
 * 場合があるため、それとは別に試す。
 */
async function withoutKey(
  connection: AsyncDuckDBConnection,
  tablePath: string,
): Promise<WithoutKey> {
  let message = "";
  try {
    await aggregate(connection, aggregateSql("iceberg_scan", quote(tablePath)));
  } catch (error) {
    message = messageOf(error);
  }
  let count: number | undefined;
  try {
    const result = await connection.query(
      `SELECT count(*)::INTEGER AS row_count FROM iceberg_scan(${quote(tablePath)})`,
    );
    const value: unknown = result.getChild("row_count")?.get(0);
    count = typeof value === "number" ? value : undefined;
  } catch {
    count = undefined;
  }
  return { error: message, count };
}

/** 暗号化したままのスナップショットを渡す。DuckDB の両方の経路で同じファイルを読む。 */
async function compareReads(
  snapshot: CatalogSnapshot,
  key: Uint8Array,
  ake: Totals,
): Promise<Results> {
  const record = snapshot.records.get(STATS_TABLE);
  if (record === undefined || record.dataFiles.length === 0) {
    throw new Error("missing Iceberg data files");
  }
  const bytes = await encryptedBytes(snapshot);
  const duckdb = await startDuckdb();
  try {
    const { database, connection } = duckdb;
    const { tablePath } = await registerSnapshot(snapshot, STATS_TABLE, duckdb);
    // 鍵を登録する前に、鍵を使わない場合に何が起きるかを確かめる
    const withoutKeyResult = await withoutKey(connection, tablePath);
    // 鍵を SQL に埋め込むとエラーに含まれ得る。複製をワーカーのメモリ上にだけ置き、
    // DuckDB の中で Base64 に変換して登録する。仮想ファイルは OPFS には書かれない。
    // registerFileBuffer は渡した配列の所有権を受け取り、元の配列を切り離す。
    // 鍵のバイト列は DuckDB の仮想 FS の中だけに置かれ、OPFS には書かれない。
    await database.registerFileBuffer("demo.key", new Uint8Array(key));
    try {
      await connection.query(
        "SET VARIABLE demo_key = (SELECT to_base64(content) FROM read_blob('demo.key'))",
      );
      await connection.query("PRAGMA add_parquet_key('demo', getvariable('demo_key'))");
      await connection.query("RESET VARIABLE demo_key");
    } finally {
      await database.dropFile("demo.key");
    }

    const sql = aggregateSql("iceberg_scan", quote(tablePath));
    const iceberg = await aggregate(connection, sql);
    // このサンプルでは追記と保持期間による削除だけで、削除ベクターはないため、
    // 直接読んだ結果とも一致する。
    const paths = record.dataFiles.map((file) => quote(file.path));
    const parquet = await aggregate(
      connection,
      aggregateSql("read_parquet", `[${paths.join(", ")}]`),
    );
    for (const result of [iceberg, parquet]) {
      if (result.rows !== ake.rows || result.types !== ake.types) {
        throw new Error("DuckDB and Ake aggregation results differ");
      }
    }
    return {
      version: record.version,
      fileCount: paths.length,
      bytes,
      ake,
      iceberg,
      parquet,
      withoutKey: withoutKeyResult,
      sql,
    };
  } finally {
    await stopDuckdb(duckdb);
  }
}

/** 予備の登録時にも同じストアを開き、保存済みのデータと鍵が合うかを確認する。 */
export function openEventStore(key: Uint8Array) {
  return Store.open({
    directory: DIRECTORY,
    encryption: key,
    // 追記ごとに暗号化されたファイルが 1 つ増える様子を確認できるようにする。
    compaction: { automatic: false },
  });
}

/** 収集を止めるまで、統計情報を追記し続ける */
export interface Collection {
  /** 収集を止め、残っている行を保存してストアを閉じる */
  readonly stop: () => Promise<void>;
}

/**
 * WebRTC の統計情報を、暗号化したストアへ追記し始める
 *
 * 取得は 1 秒ごとに行い、1 つの統計情報を 1 行として追加する。返した Collection の
 * stop を呼ぶまで、ストアは開いたままになる。
 */
export async function startCollection(
  key: Uint8Array,
  onRows: (rows: number) => void,
  onError: (message: string) => void,
): Promise<Collection> {
  const store = await openEventStore(key);
  let loopback: Loopback | undefined;
  let timer: ReturnType<typeof setInterval> | undefined;
  let table: Awaited<ReturnType<Store["openJsonTable"]>> | undefined;
  let rows = 0;
  let busy = false;
  const collect = async (): Promise<void> => {
    if (loopback === undefined || table === undefined || busy) {
      return;
    }
    busy = true;
    try {
      for (const row of await statsRowsOf(loopback)) {
        table.appendJson(row);
        rows += 1;
      }
      onRows(rows);
    } catch (error) {
      onError(`統計情報を追加できませんでした: ${messageOf(error)}`);
    } finally {
      busy = false;
    }
  };
  try {
    table = await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
    loopback = await startLoopback();
    await collect();
    timer = setInterval(() => {
      void collect();
    }, COLLECT_INTERVAL_MS);
  } catch (error) {
    clearInterval(timer);
    loopback?.stop();
    await store.close();
    throw error;
  }
  return {
    stop: async () => {
      clearInterval(timer);
      loopback?.stop();
      await store.commit();
      await store.close();
    },
  };
}

/** 保存済みの統計情報を、Ake と DuckDB の 3 通りで集計して比べる */
export async function runAggregate(key: Uint8Array): Promise<Results | undefined> {
  const store = await openEventStore(key);
  try {
    await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
    // Ake は内部で Web Crypto API で復号する。復号済みのファイルを DuckDB には渡さない。
    const rows = await store.read(STATS_TABLE);
    if (rows.length === 0) {
      return undefined;
    }
    const types = new Set(rows.map((row) => String(row["type"])));
    const ake: Totals = { rows: rows.length, types: types.size };
    return await store.withSnapshot((snapshot) => compareReads(snapshot, key, ake));
  } finally {
    await store.close();
  }
}

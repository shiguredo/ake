// パスキーで鍵を取得するたびにストアを開き、処理が終わるまでにストアと DuckDB の両方を閉じる。

import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import { PartitionSpecMismatchError, Store } from "@shiguredo/ake";
import type { CatalogSnapshot } from "@shiguredo/ake";

import { quote, registerSnapshot, startDuckdb, stopDuckdb } from "../duckdb.ts";

/** WebRTC のストアやその SQL 入力欄とは共有しない。 */
export const DIRECTORY = "ake-example-encryption";
const TABLE = "events";
export const DURATIONS_MS = [12, 23, 7] as const;

export interface Totals {
  readonly count: number;
  readonly totalMs: number;
}

/** 鍵や復号後のファイルは画面に渡さない。 */
export interface Results {
  readonly version: number;
  readonly fileCount: number;
  readonly bytes: number;
  readonly ake: Totals;
  readonly iceberg: Totals;
  readonly parquet: Totals;
  readonly sql: string;
}

/** 鍵そのものではなく、登録時に付けた名前を SQL に指定する。 */
function aggregateSql(scan: "iceberg_scan" | "read_parquet", source: string): string {
  return `SELECT count(*)::INTEGER AS events,
       sum(duration_ms)::INTEGER AS total_ms
FROM ${scan}(
  ${source},
  encryption_config = {footer_key: 'demo'}
)`;
}

async function aggregate(connection: AsyncDuckDBConnection, sql: string): Promise<Totals> {
  const result = await connection.query(sql);
  const count: unknown = result.getChild("events")?.get(0);
  const totalMs: unknown = result.getChild("total_ms")?.get(0);
  if (typeof count !== "number" || typeof totalMs !== "number") {
    throw new TypeError("expected integer count and duration from DuckDB");
  }
  return { count, totalMs };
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

/** 暗号化したままのスナップショットを渡す。DuckDB の両方の経路で同じファイルを読む。 */
async function compareReads(
  snapshot: CatalogSnapshot,
  key: Uint8Array,
  ake: Totals,
): Promise<Results> {
  const record = snapshot.records.get(TABLE);
  if (record === undefined || record.dataFiles.length === 0) {
    throw new Error("missing Iceberg data files");
  }
  const bytes = await encryptedBytes(snapshot);
  const duckdb = await startDuckdb();
  try {
    const { database, connection } = duckdb;
    const { tablePath } = await registerSnapshot(snapshot, TABLE, duckdb);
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
    // このサンプルでは追記しか行わず、削除ベクターはないため、直接読んだ結果とも一致する。
    const paths = record.dataFiles.map((file) => quote(file.path));
    const parquet = await aggregate(
      connection,
      aggregateSql("read_parquet", `[${paths.join(", ")}]`),
    );
    for (const result of [iceberg, parquet]) {
      if (result.count !== ake.count || result.totalMs !== ake.totalMs) {
        throw new Error("DuckDB and Ake aggregation results differ");
      }
    }
    return { version: record.version, fileCount: paths.length, bytes, ake, iceberg, parquet, sql };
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

/** 受付時刻だけで区切る。処理時間を平文のパーティション値にせず、既定の保持期間を適用する。 */
async function openEvents(store: Store, append: boolean) {
  const schema = { duration_ms: "int64" } as const;
  try {
    return await store.openTable(TABLE, schema, { partition: "hour" });
  } catch (error) {
    if (!(error instanceof PartitionSpecMismatchError)) {
      throw error;
    }
    // 以前のサンプルのファイルは書き直さず、次の追記から時間で区切る。
    const table = await store.openTable(TABLE, schema, {
      partition: { column: "duration_ms", transform: "void" },
    });
    if (append) {
      await store.alterPartition(TABLE, "hour");
    }
    return table;
  }
}

/** 追記しない場合も同じストアを開き、既存データだけを集計できる。 */
export async function runEvents(
  key: Uint8Array,
  append: boolean,
  committed: () => void,
): Promise<Results | undefined> {
  const store = await openEventStore(key);
  try {
    const table = await openEvents(store, append);
    if (append) {
      for (const duration of DURATIONS_MS) {
        table.append({ duration_ms: BigInt(duration) });
      }
      await store.commit();
      committed();
    }
    // Ake は内部で Web Crypto API で復号する。復号済みのファイルを DuckDB には渡さない。
    const rows = await store.read(TABLE);
    if (rows.length === 0 && !append) {
      return undefined;
    }
    const totalMs = rows.reduce((sum, row) => sum + Number(row["duration_ms"]), 0);
    const ake = { count: rows.length, totalMs };
    return await store.withSnapshot((snapshot) => compareReads(snapshot, key, ake));
  } finally {
    await store.close();
  }
}

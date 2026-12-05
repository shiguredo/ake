// 確定済みのセグメントを DuckDB-Wasm に登録し、SQL で集計する。

import { AsyncDuckDB, DuckDBDataProtocol, VoidLogger } from "@duckdb/duckdb-wasm";
import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import duckdbWasmUrl from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import duckdbWorkerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";
import type { Snapshot } from "@shiguredo/ake";

/** サンプルが使うストアのパーティションの幅。保持期間を変えても 1 時間である */
const PARTITION_MS = 3_600_000;

/** クエリの結果。値は表示用の文字列にしてある */
export interface QueryResult {
  readonly columns: readonly string[];
  readonly rows: readonly (readonly string[])[];
}

/** DuckDB-Wasm のデータベースと接続 */
interface Duckdb {
  readonly database: AsyncDuckDB;
  readonly connection: AsyncDuckDBConnection;
}

/** DuckDB-Wasm のデータベースと接続。最初に使うときに初期化する */
let duckdb: Promise<Duckdb> | undefined;

/**
 * DuckDB-Wasm に登録済みのセグメント。キーはセグメントを識別する内部の値、値は登録した名前である
 *
 * 確定済みのセグメントは書き換えられないため、一度登録したものは登録し直さない。
 */
const registered = new Map<string, string>();

/** DuckDB-Wasm に登録したファイルの通し番号 */
let registeredFiles = 0;

/** DuckDB-Wasm を初期化する */
async function startDuckdb(): Promise<Duckdb> {
  const worker = new Worker(duckdbWorkerUrl);
  const database = new AsyncDuckDB(new VoidLogger(), worker);
  await database.instantiate(duckdbWasmUrl);
  const connection = await database.connect();
  return { database, connection };
}

/** SQL の文字列リテラルにする */
function quote(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/** クエリの結果の値を、表示用の文字列にする */
function display(value: unknown): string {
  if (value === null || value === undefined) {
    return "NULL";
  }
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean") {
    return String(value);
  }
  // リストや構造体は JSON にする。bigint は JSON にできないため文字列にする
  return JSON.stringify(value, (_key, inner: unknown) =>
    typeof inner === "bigint" ? inner.toString() : inner,
  );
}

/** クエリの結果の 1 行から、指定した列の値を取り出す */
function columnOf(row: unknown, columnName: string): unknown {
  if (typeof row !== "object" || row === null) {
    return undefined;
  }
  return Reflect.get(row, columnName);
}

/**
 * 登録済みのセグメントをすべて取り消す
 *
 * 保存したファイルを削除するために、ストアを閉じるときに呼び出す。
 */
export async function forgetSegments(): Promise<void> {
  // 登録したものがなければ、DuckDB-Wasm を待たない。初期化に失敗していた場合に、
  // その失敗を閉じるたびに繰り返さないためである
  if (duckdb === undefined || registered.size === 0) {
    return;
  }
  const { database } = await duckdb;
  for (const name of registered.values()) {
    await database.dropFile(name);
  }
  registered.clear();
}

/**
 * テーブルの確定済みのセグメントを `view` という名前のビューにして、SQL を実行する
 *
 * セグメントは、ファイル全体をメモリへ読み込まない File として登録する。
 * 確定済みのセグメントが 1 つもない場合は、何も実行せずに undefined を返す。
 */
export async function runQuery(
  snapshot: Snapshot,
  table: string,
  view: string,
  sql: string,
): Promise<QueryResult | undefined> {
  const targets = snapshot.segments.filter((segment) => segment.table === table);
  if (targets.length === 0) {
    // リテンションなどでセグメントが消えた場合は、登録を解除する
    if (duckdb !== undefined) {
      const { database } = await duckdb;
      for (const name of registered.values()) {
        await database.dropFile(name);
      }
      registered.clear();
    }
    return undefined;
  }
  duckdb ??= startDuckdb();
  const { database, connection } = await duckdb;

  // コンパクションやリテンションで一覧から外れたセグメントは、登録を取り消す
  const ids = new Set(targets.map((segment) => segment.id));
  for (const [id, name] of registered) {
    if (!ids.has(id)) {
      await database.dropFile(name);
      registered.delete(id);
    }
  }

  const names: string[] = [];
  for (const segment of targets) {
    const key = segment.id;
    let name = registered.get(key);
    if (name === undefined) {
      const file = await snapshot.getFile(segment);
      registeredFiles += 1;
      // OPFS のパスには依存せず、DuckDB に登録する名前だけを Hive 形式にする。
      // 根拠: DuckDB 1.5 の文書「Hive Partitioning」節。読み取りオプションは将来変更される可能性がある。
      name = `partition_ms=${PARTITION_MS}/partition_start_ms=${segment.partitionStartMs}/segment-${registeredFiles}.parquet`;
      await database.registerFileHandle(name, file, DuckDBDataProtocol.BROWSER_FILEREADER, true);
      registered.set(key, name);
    }
    names.push(quote(name));
  }
  // スキーマはセグメントごとに決まるため、カラム名でも突き合わせて読む
  await connection.query(
    `CREATE OR REPLACE VIEW ${view} AS SELECT * FROM read_parquet([${names.join(", ")}], hive_partitioning = true, union_by_name = true)`,
  );

  const result = await connection.query(sql);
  const columns = result.schema.fields.map((field) => field.name);
  // 行と値の型は SQL によって実行時に決まるため、unknown として受け取って変換する
  const resultRows: readonly unknown[] = result.toArray();
  return {
    columns,
    rows: resultRows.map((row) => columns.map((column) => display(columnOf(row, column)))),
  };
}

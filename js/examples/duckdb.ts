// 確定済みのデータを Iceberg のテーブルとして DuckDB-Wasm に登録し、SQL で集計する。

import { AsyncDuckDB, DuckDBDataProtocol, VoidLogger } from "@duckdb/duckdb-wasm";
import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import duckdbWorkerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";
import duckdbWasmUrl from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import type { CatalogSnapshot } from "@shiguredo/ake";

/** クエリの結果。値は表示用の文字列にしてある */
export interface QueryResult {
  readonly columns: readonly string[];
  readonly rows: readonly (readonly string[])[];
  /** 実際に実行した SQL。iceberg_scan の呼び出しを展開したものである */
  readonly sql: string;
}

/** SQL の中で iceberg_scan の呼び出しに置き換える目印 */
export const ICEBERG_SCAN = "{{iceberg_scan}}";

/** 登録済みのパスはワーカーごとに管理する。別のワーカーに登録したファイルは参照できない。 */
interface Duckdb {
  readonly database: AsyncDuckDB;
  readonly connection: AsyncDuckDBConnection;
  readonly registered: Set<string>;
}

/** DuckDB-Wasm のデータベースと接続。最初に使うときに初期化する */
let duckdb: Promise<Duckdb> | undefined;

/** バイト列を複製する */
function copyBytes(bytes: Uint8Array): Uint8Array {
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  return copy;
}

/** DuckDB-Wasm を初期化し、Iceberg 拡張を読み込む */
export async function startDuckdb(): Promise<Duckdb> {
  const worker = new Worker(duckdbWorkerUrl);
  const database = new AsyncDuckDB(new VoidLogger(), worker);
  try {
    await database.instantiate(duckdbWasmUrl);
    const connection = await database.connect();
    await connection.query("LOAD iceberg");
    return { database, connection, registered: new Set() };
  } catch (error) {
    await database.terminate();
    throw error;
  }
}

/** 正規表現のメタ文字をエスケープする */
function escapeRegExp(text: string): string {
  return text.replaceAll(/[.*+?^${}()|[\]\\]/gu, String.raw`\$&`);
}

/** SQL の文字列リテラルにする */
export function quote(text: string): string {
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
 * DuckDB-Wasm を終了し、登録したファイルをすべて取り消す
 *
 * ストアを削除して作り直すと、同じパスとバージョンの metadata が別の内容になる。
 * DuckDB は一度読んだ metadata を接続の中で覚えることがあるため、登録を外すだけでなく、
 * データベースごと作り直す。
 */
export async function forgetFiles(): Promise<void> {
  const current = duckdb;
  // 初期化に失敗していた場合に、閉じるたびにその失敗を繰り返さないよう先に消す
  duckdb = undefined;
  if (current === undefined) {
    return;
  }
  await stopDuckdb(await current);
}

/** 接続を閉じられなくても、鍵やファイルを登録したワーカーを残さない */
export async function stopDuckdb({ connection, database }: Duckdb): Promise<void> {
  try {
    await connection.close();
  } finally {
    await database.terminate();
  }
}

/**
 * スナップショットの Iceberg のファイルを、仮想ファイルシステムへ登録する
 *
 * metadata と manifest はバッファとして、データファイルと削除ベクターは File として登録する。
 * 登録したパスの集合を返すため、参照しなくなったファイルを見分けられる。
 */
export async function registerSnapshot(
  snapshot: CatalogSnapshot,
  table: string,
  { database, registered }: Duckdb,
): Promise<{ readonly tablePath: string; readonly paths: Set<string> }> {
  const record = snapshot.records.get(table);
  if (record === undefined) {
    throw new Error(`table is not registered: table=${table}`);
  }

  const paths = new Set<string>();
  // 同じ DuckDB を使っている間は、登録したファイルの内容は変わらない。
  // ストアを作り直すときは forgetFiles() が DuckDB ごと終了する
  const registerBuffer = async (path: string, bytes: Uint8Array): Promise<void> => {
    paths.add(path);
    if (registered.has(path)) {
      return;
    }
    // registerFileBuffer() はバッファを Worker へ転送する。呼び出し側の配列を
    // 切り離さないよう、毎回複製して渡す
    await database.registerFileBuffer(path, copyBytes(bytes));
    registered.add(path);
  };

  await registerBuffer(record.metadataPath, record.metadataBytes);
  await registerBuffer(record.manifestListPath, record.manifestListBytes);
  // 追記型の manifest では複数の manifest を参照する。すべて登録する
  const manifests =
    record.manifestBytesByPath ??
    (record.manifestBytes === undefined ? {} : { [record.manifestPath]: record.manifestBytes });
  for (const [path, bytes] of Object.entries(manifests)) {
    await registerBuffer(path, bytes);
  }
  if (record.deleteManifestPath !== undefined && record.deleteManifestBytes !== undefined) {
    await registerBuffer(record.deleteManifestPath, record.deleteManifestBytes);
  }

  const segments = new Map(
    snapshot.segments
      .filter((segment) => segment.table === table)
      .map((segment) => [segment.path, segment]),
  );
  for (const dataFile of record.dataFiles) {
    const segment = segments.get(dataFile.relativePath);
    if (segment === undefined) {
      throw new Error(`data file is missing: path=${dataFile.relativePath}`);
    }
    paths.add(dataFile.path);
    if (!registered.has(dataFile.path)) {
      const file = await snapshot.getFile(segment);
      await database.registerFileHandle(
        dataFile.path,
        file,
        DuckDBDataProtocol.BROWSER_FILEREADER,
        true,
      );
      registered.add(dataFile.path);
    }
  }
  for (const deleteFile of record.deleteFiles ?? []) {
    paths.add(deleteFile.puffinPath);
    if (!registered.has(deleteFile.puffinPath)) {
      const file = await snapshot.getDeleteFile(deleteFile);
      await database.registerFileHandle(
        deleteFile.puffinPath,
        file,
        DuckDBDataProtocol.BROWSER_FILEREADER,
        true,
      );
      registered.add(deleteFile.puffinPath);
    }
  }

  // version-hint.text は版が上がるたびに内容が変わるため、登録済みでも毎回登録し直す
  await database.registerFileBuffer(
    record.versionHintPath,
    new TextEncoder().encode(record.versionHint),
  );
  paths.add(record.versionHintPath);
  registered.add(record.versionHintPath);

  return { tablePath: record.tablePath, paths };
}

/**
 * Iceberg のテーブルを `view` という名前のビューにして、SQL を実行する
 *
 * テーブルにデータファイルがない場合は、何も実行せずに undefined を返す。
 */
export async function runQuery(
  snapshot: CatalogSnapshot,
  table: string,
  view: string,
  sql: string,
): Promise<QueryResult | undefined> {
  const record = snapshot.records.get(table);
  if (record === undefined || record.dataFiles.length === 0) {
    // リテンションなどでテーブルが空になった場合は、登録を解除する
    if (duckdb !== undefined) {
      const { database, registered } = await duckdb;
      for (const path of registered) {
        await database.dropFile(path);
      }
      registered.clear();
    }
    return undefined;
  }
  duckdb ??= startDuckdb();
  const current = await duckdb;
  const { database, connection, registered } = current;
  const { tablePath, paths } = await registerSnapshot(snapshot, table, current);

  // コンパクションやリテンションで参照されなくなったファイルは、登録を取り消す
  for (const path of registered) {
    if (!paths.has(path)) {
      await database.dropFile(path);
      registered.delete(path);
    }
  }

  // version-hint.text を登録しているため、版を指定しなくても最新版が読まれる
  const scan = `iceberg_scan(${quote(tablePath)})`;
  // パーティションの開始時刻は Iceberg のパーティション列としてそのまま読める
  await connection.query(`CREATE OR REPLACE VIEW ${view} AS SELECT * FROM ${scan}`);

  // 画面の SQL は前回のスナップショットの版を持つことがある。版は実行時に
  // 現在のスナップショットへ結び直す。版を持たない SQL はそのまま最新版を読む
  const quotedTablePath = escapeRegExp(quote(tablePath));
  const tableScan = new RegExp(
    `\\{\\{iceberg_scan\\}\\}|\\(SELECT \\*, \\d+ AS partition_ms FROM iceberg_scan\\(${quotedTablePath}(?:, version = '[^']*')?\\)\\) AS ake_scan|iceberg_scan\\(${quotedTablePath}(?:, version = '[^']*')?\\)`,
    "gu",
  );
  const expandedSql = sql.replaceAll(tableScan, scan);
  const result = await connection.query(expandedSql);
  const columns = result.schema.fields.map((field) => field.name);
  // 行と値の型は SQL によって実行時に決まるため、unknown として受け取って変換する
  const resultRows: readonly unknown[] = result.toArray();
  return {
    columns,
    rows: resultRows.map((row) => columns.map((column) => display(columnOf(row, column)))),
    sql: expandedSql,
  };
}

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

/** 統計情報の種類ごとの行数 */
export interface TypeRows {
  readonly type: string;
  readonly rows: number;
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
  /** Ake が復号して読んだ、種類ごとの行数 */
  readonly ake: readonly TypeRows[];
  /** iceberg_scan で集計した、種類ごとの行数 */
  readonly iceberg: readonly TypeRows[];
  /** read_parquet で集計した、種類ごとの行数 */
  readonly parquet: readonly TypeRows[];
  readonly withoutKey: WithoutKey;
  readonly sql: string;
}

/** 鍵そのものではなく、登録時に付けた名前を SQL に指定する。 */
function aggregateSql(scan: "iceberg_scan" | "read_parquet", source: string): string {
  return `SELECT type, count(*)::INTEGER AS row_count
FROM ${scan}(
  ${source},
  encryption_config = {footer_key: 'demo'}
)
GROUP BY type
ORDER BY type`;
}

/** DuckDB の集計結果を、種類ごとの行数へ変える */
async function aggregate(
  connection: AsyncDuckDBConnection,
  sql: string,
): Promise<readonly TypeRows[]> {
  const result = await connection.query(sql);
  const types = result.getChild("type");
  const counts = result.getChild("row_count");
  if (types === null || counts === null) {
    throw new TypeError("expected type and row count columns from DuckDB");
  }
  const rows: TypeRows[] = [];
  for (let index = 0; index < result.numRows; index += 1) {
    const type: unknown = types.get(index);
    const count: unknown = counts.get(index);
    if (typeof type !== "string" || typeof count !== "number") {
      throw new TypeError("expected string type and integer count from DuckDB");
    }
    rows.push({ type, rows: count });
  }
  return rows;
}

/** Ake が復号して読んだ行を、種類ごとに数える */
function totalsOf(rows: readonly Readonly<Record<string, unknown>>[]): readonly TypeRows[] {
  const counts = new Map<string, number>();
  for (const row of rows) {
    const type = String(row["type"]);
    counts.set(type, (counts.get(type) ?? 0) + 1);
  }
  const entries = [...counts.entries()].map(([type, count]) => ({ type, rows: count }));
  // 種類の名前は ASCII のため、符号の比較で DuckDB の ORDER BY と同じ順になる
  return entries.toSorted((left, right) => {
    if (left.type === right.type) {
      return 0;
    }
    return left.type < right.type ? -1 : 1;
  });
}

/** 2 つの集計の、種類と行数が一致するか確かめる */
function sameTypes(left: readonly TypeRows[], right: readonly TypeRows[]): boolean {
  return (
    left.length === right.length &&
    left.every(
      (entry, index) => right[index]?.type === entry.type && right[index]?.rows === entry.rows,
    )
  );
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
  ake: readonly TypeRows[],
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
      if (!sameTypes(result, ake)) {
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

/** 収集の間に呼ばれる処理 */
export interface CollectionCallbacks {
  /** この収集で追加した行数 */
  readonly onRows: (rows: number) => void;
  /** 失敗の内容 */
  readonly onError: (message: string) => void;
  /** 自動で確定された、保存済みの行数 */
  readonly onCommitted: (rows: number) => void;
}

/**
 * WebRTC の統計情報を、暗号化したストアへ追記し始める
 *
 * 取得は 1 秒ごとに行い、1 つの統計情報を 1 行として追加する。返した Collection の
 * stop を呼ぶまで、ストアは開いたままになる。自動で確定された行数も 1 秒ごとに知らせる。
 */
export async function startCollection(
  key: Uint8Array,
  callbacks: CollectionCallbacks,
): Promise<Collection> {
  const store = await openEventStore(key);
  let loopback: Loopback | undefined;
  let timer: ReturnType<typeof setInterval> | undefined;
  let committedTimer: ReturnType<typeof setInterval> | undefined;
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
      callbacks.onRows(rows);
    } catch (error) {
      callbacks.onError(`統計情報を追加できませんでした: ${messageOf(error)}`);
    } finally {
      busy = false;
    }
  };
  /** カタログから、いま確定されている行数を読む */
  const reportCommitted = async (): Promise<void> => {
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(STATS_TABLE);
      callbacks.onCommitted(
        record === undefined
          ? 0
          : record.dataFiles.reduce((sum, file) => sum + Number(file.recordCount), 0),
      );
    } finally {
      await snapshot.close();
    }
  };
  try {
    table = await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
    loopback = await startLoopback();
    await collect();
    timer = setInterval(() => {
      void collect();
    }, COLLECT_INTERVAL_MS);
    committedTimer = setInterval(() => {
      void (async () => {
        try {
          await reportCommitted();
        } catch {
          // 次の周期で読み直す
        }
      })();
    }, COLLECT_INTERVAL_MS);
  } catch (error) {
    clearInterval(timer);
    clearInterval(committedTimer);
    loopback?.stop();
    await store.close();
    throw error;
  }
  return {
    stop: async () => {
      clearInterval(timer);
      clearInterval(committedTimer);
      loopback?.stop();
      await store.commit();
      await store.close();
    },
  };
}

/** 保存先にある暗号化された Parquet のファイル */
export interface StoredFile {
  /** ストアのルートからの相対パス */
  readonly path: string;
  readonly bytes: number;
}

/**
 * 鍵を使わずに、保存先にある暗号化された Parquet の一覧を返す
 *
 * 暗号文のままなので、鍵もストアを開く操作も要らない。
 */
export async function storedFiles(): Promise<readonly StoredFile[]> {
  const origin = await navigator.storage.getDirectory();
  let directory: FileSystemDirectoryHandle;
  try {
    directory = await origin.getDirectoryHandle(DIRECTORY);
  } catch {
    // まだ保存先のディレクトリが無い
    return [];
  }
  const files: StoredFile[] = [];
  const collect = async (
    handle: FileSystemDirectoryHandle,
    segments: readonly string[],
  ): Promise<void> => {
    for await (const [name, entry] of handle.entries()) {
      if (entry.kind === "directory") {
        await collect(entry, [...segments, name]);
      } else if (name.endsWith(".parquet")) {
        const file = await entry.getFile();
        files.push({ path: [...segments, name].join("/"), bytes: file.size });
      }
    }
  };
  await collect(directory, []);
  return files.toSorted((left, right) => left.path.localeCompare(right.path));
}

/**
 * 保存済みのテーブルの行数を返す
 *
 * セグメントのカタログに記録された行数を使い、ファイルは復号しない。
 * 鍵を取得していない場合は undefined を返す。
 */
export async function storedRowsOf(key: Uint8Array): Promise<number> {
  const store = await openEventStore(key);
  try {
    await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(STATS_TABLE);
      if (record === undefined) {
        return 0;
      }
      // 暗号化したストアでは、行数はカタログの記録にだけある
      return record.dataFiles.reduce((sum, file) => sum + Number(file.recordCount), 0);
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }
}

/** 一覧からダウンロードしたときのファイル名 */
export function encryptedDownloadName(path: string): string {
  return `encrypted-${path.replaceAll("/", "-")}`;
}

/** 作ったリンクから、ファイルを 1 つダウンロードする */
function clickDownload(file: File, name: string): void {
  const url = URL.createObjectURL(file);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = name;
  anchor.click();
  URL.revokeObjectURL(url);
}

/** 一覧から復号してダウンロードしたときのファイル名 */
export function decryptedDownloadName(path: string): string {
  return `decrypted-${path.replaceAll("/", "-")}`;
}

/**
 * 暗号化されたままの Parquet を 1 つ、鍵を使わずに OPFS から読み出してダウンロードする
 *
 * 保存先のファイルは暗号文のままなので、鍵もストアを開く操作も要らない。
 */
export async function downloadEncryptedFile(path: string): Promise<void> {
  const origin = await navigator.storage.getDirectory();
  let directory = await origin.getDirectoryHandle(DIRECTORY);
  const segments = path.split("/");
  for (const segment of segments.slice(0, -1)) {
    directory = await directory.getDirectoryHandle(segment);
  }
  const name = segments.at(-1) ?? "";
  const handle = await directory.getFileHandle(name);
  const file = await handle.getFile();
  clickDownload(file, encryptedDownloadName(path));
}

/**
 * 復号した Parquet を 1 つダウンロードする
 *
 * decrypt: true で開いたスナップショットの getFile は復号したファイルを返す。
 */
export async function downloadDecryptedFile(key: Uint8Array, path: string): Promise<void> {
  const store = await openEventStore(key);
  try {
    await store.openJsonTable(STATS_TABLE, STATS_SCHEMA);
    const snapshot = await store.snapshot({ decrypt: true });
    try {
      const segment = snapshot.segments.find((item) => item.path === path);
      if (segment === undefined) {
        throw new Error(`missing segment: path=${path}`);
      }
      const file = await snapshot.getFile(segment);
      clickDownload(file, decryptedDownloadName(path));
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 鍵を取得せずに集計しようとすると、暗号化されたストアを開けずに失敗することを確かめる
 *
 * 保存先のディレクトリが無い場合は、鍵無しで開くと平文のストアを作ってしまうため、
 * 何もせずに undefined を返す。失敗した場合はそのエラーの内容を返す。
 */
export async function aggregateWithoutKey(): Promise<string | undefined> {
  const origin = await navigator.storage.getDirectory();
  try {
    await origin.getDirectoryHandle(DIRECTORY);
  } catch {
    return undefined;
  }
  try {
    const store = await Store.open({ directory: DIRECTORY, compaction: { automatic: false } });
    await store.close();
    return "鍵がなくてもストアを開けました。";
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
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
    return await store.withSnapshot((snapshot) => compareReads(snapshot, key, totalsOf(rows)));
  } finally {
    await store.close();
  }
}

// 組み立てた Iceberg のメタデータを、DuckDB-Wasm の仮想ファイルシステムに登録する。
//
// このモジュールは実験用である。OPFS のファイルを DuckDB に直接開かせず、
// metadata と manifest は registerFileBuffer()、Parquet は registerFileHandle() で
// 仮想の opfs:// パスへ登録する。DuckDB 側は OPFS を認識しない。
//
// 根拠: DuckDB-Wasm の AsyncDuckDB.registerFileBuffer() と
// registerFileHandle() の実装。API は将来変更される可能性がある。

import { AsyncDuckDB, DuckDBDataProtocol, VoidLogger } from "@duckdb/duckdb-wasm";
import type { AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import duckdbWorkerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";
import duckdbWasmUrl from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import type { CatalogRecord } from "@shiguredo/ake";

/** バイト列を複製する */
function copyBytes(bytes: Uint8Array): Uint8Array {
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  return copy;
}

/** DuckDB-Wasm で Iceberg のテーブルを読むための実験用のアダプター */
export class DuckDbIceberg {
  #database: AsyncDuckDB | undefined;
  #connection: AsyncDuckDBConnection | undefined;
  readonly #registered: string[] = [];

  /** DuckDB-Wasm を起動し、Iceberg 拡張を読み込む */
  async open(): Promise<void> {
    if (this.#database !== undefined) {
      throw new Error("duckdb is already open");
    }
    const worker = new Worker(duckdbWorkerUrl);
    const database = new AsyncDuckDB(new VoidLogger(), worker);
    await database.instantiate(duckdbWasmUrl);
    const connection = await database.connect();
    await connection.query("LOAD iceberg");
    // Ake の SQL は UTC 固定なので、比較する DuckDB-Wasm も UTC にそろえる。
    // 既定のタイムゾーン名は Etc/GMT+0 になり、strftime の %Z が一致しない。
    await connection.query("SET TimeZone='UTC'");
    this.#database = database;
    this.#connection = connection;
  }

  /**
   * Iceberg のテーブルを仮想ファイルシステムに登録する
   *
   * metadata と manifest はバッファとして、データファイルは File として登録する。
   * File は OPFS から取得したスナップショットであり、元のパスが削除されても読める。
   */
  async register(
    record: CatalogRecord,
    files: readonly File[],
    deleteFiles: readonly { readonly path: string; readonly file: File }[] = [],
  ): Promise<void> {
    const database = this.#database;
    if (database === undefined) {
      throw new Error("duckdb is not open");
    }
    if (files.length !== record.dataFiles.length) {
      throw new Error(
        `data file count mismatch: expected=${record.dataFiles.length}, actual=${files.length}`,
      );
    }

    // registerFileBuffer() はバッファを Worker へ転送する。呼び出し側の配列を
    // 切り離さないよう、毎回複製して渡す
    await database.registerFileBuffer(record.metadataPath, copyBytes(record.metadataBytes));
    this.#registered.push(record.metadataPath);
    await database.registerFileBuffer(record.manifestListPath, copyBytes(record.manifestListBytes));
    this.#registered.push(record.manifestListPath);
    // manifest list が参照する manifest を、すべて仮想 FS に登録する
    for (const [path, bytes] of Object.entries(record.manifestBytesByPath ?? {})) {
      await database.registerFileBuffer(path, copyBytes(bytes));
      this.#registered.push(path);
    }
    for (const deleteFile of deleteFiles) {
      await database.registerFileHandle(
        deleteFile.path,
        deleteFile.file,
        DuckDBDataProtocol.BROWSER_FILEREADER,
        true,
      );
      this.#registered.push(deleteFile.path);
    }

    for (const [index, dataFile] of record.dataFiles.entries()) {
      const file = files[index];
      if (file === undefined) {
        throw new Error(`data file is missing: index=${index}`);
      }
      await database.registerFileHandle(
        dataFile.path,
        file,
        DuckDBDataProtocol.BROWSER_FILEREADER,
        true,
      );
      this.#registered.push(dataFile.path);
    }

    // version-hint.text は、指す先の metadata と manifest を登録した後に最後に登録する
    await database.registerFileBuffer(
      record.versionHintPath,
      new TextEncoder().encode(record.versionHint),
    );
    this.#registered.push(record.versionHintPath);
  }

  /** Iceberg のテーブルに対して、集計などの問い合わせを行う */
  async scan(
    tablePath: string,
    version: number | undefined,
    select: string,
  ): Promise<readonly unknown[]> {
    const connection = this.#connection;
    if (connection === undefined) {
      throw new Error("duckdb is not open");
    }
    // 版を省略すると version-hint.text が使われる
    const scan =
      version === undefined
        ? `iceberg_scan('${tablePath}')`
        : `iceberg_scan('${tablePath}', version = '${version}')`;
    const result = await connection.query(`SELECT ${select} FROM ${scan}`);
    const rows: readonly unknown[] = result.toArray();
    return rows;
  }

  /**
   * 任意の File を仮想ファイルシステムに登録する
   *
   * 仮想 FS と実 OPFS のどちらが優先されるかを確かめる実験に使う。
   */
  async registerFile(name: string, file: File): Promise<void> {
    const database = this.#database;
    if (database === undefined) {
      throw new Error("duckdb is not open");
    }
    await database.registerFileHandle(name, file, DuckDBDataProtocol.BROWSER_FILEREADER, true);
    this.#registered.push(name);
  }

  /** 任意の SQL を実行する */
  async query(sql: string): Promise<readonly unknown[]> {
    const connection = this.#connection;
    if (connection === undefined) {
      throw new Error("duckdb is not open");
    }
    const result = await connection.query(sql);
    const rows: readonly unknown[] = result.toArray();
    return rows;
  }

  /** 登録したファイルをすべて解除する */
  async dropRegistered(): Promise<void> {
    const database = this.#database;
    if (database === undefined) {
      return;
    }
    for (const name of this.#registered.splice(0)) {
      await database.dropFile(name).catch(() => {});
    }
  }

  /** DuckDB-Wasm を閉じる */
  async close(): Promise<void> {
    await this.dropRegistered();
    await this.#connection?.close();
    this.#connection = undefined;
    const database = this.#database;
    this.#database = undefined;
    // Worker を止めないと、シナリオを重ねるほど WebKit の資源が残る
    await database?.terminate();
  }
}

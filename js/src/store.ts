// ストアの公開 API を定義する。SharedWorker につなぎ、メッセージで操作を依頼する。

import { JsonTable, jsonColumnsOf } from "./json.ts";
import type { JsonColumnDefinition, JsonSchema } from "./json.ts";
import type { ResultValue, WorkerRequest, WorkerResponse } from "./messages.ts";
import { readStorageStatus, requestPersistence } from "./persistence.ts";
import type { StorageStatus } from "./persistence.ts";
import { fieldsOf, transferablesOf, validateName } from "./schema.ts";
import type { ColumnData, FieldDefinition, Schema } from "./schema.ts";
import { encodeStrings } from "./strings.ts";
import { Table } from "./table.ts";
import type {
  CompactionResult,
  Compression,
  EncodedStringColumn,
  SegmentInfo,
  WireColumnData,
} from "./wasm.ts";
import wasmUrl from "./wasm/ake_wasm_bg.wasm?url";
import workerUrl from "./worker.ts?worker&url";

/** メインスレッドで UTF-8 にした文字列カラムを作る */
function encodeStringColumn(column: ColumnData & { readonly type: "string" }): EncodedStringColumn {
  const { data, lengths } = encodeStrings(column.values);
  if (column.validity === undefined) {
    return { type: "encoded-string", data, lengths };
  }
  return { type: "encoded-string", data, lengths, validity: column.validity };
}

/** worker へ送るカラムの、所有権ごと渡せるバッファを集める */
function transferablesOfWire(columns: readonly WireColumnData[]): ArrayBufferLike[] {
  const buffers: ArrayBufferLike[] = [];
  for (const column of columns) {
    if (column.type === "encoded-string") {
      buffers.push(column.data.buffer, column.lengths.buffer);
      if (column.validity !== undefined) {
        buffers.push(column.validity.buffer);
      }
    } else {
      buffers.push(...transferablesOf([column]));
    }
  }
  return buffers;
}

/** ストアを開くときの設定 */
export interface StoreOptions {
  /** OPFS の直下に作る、ストアのディレクトリの名前 */
  readonly directory: string;
  /**
   * セッションの名前
   *
   * セグメントを置くディレクトリの名前になる。省略した場合は、エンジンを起動するたびに
   * 新しい名前を作る。
   */
  readonly session?: string;
  /**
   * ブラウザにストレージの永続化を要求するかどうか。既定値は true
   *
   * 永続化されていないストレージは、容量が足りなくなったときに、ブラウザの判断で消される
   * ことがある。認めるかどうかはブラウザが決め、許可のダイアログを表示するブラウザもある。
   * `Store.open()` は結果を待たない。結果は `Store.storageStatus()` で確かめられる。
   */
  readonly persist?: boolean;
  /** ページの圧縮方式。既定値は "zstd" */
  readonly compression?: Compression;
  /** Row Group 単位のカラム統計情報を生成するかどうか。既定値は true */
  readonly statistics?: boolean;
  /** Row Group を出力する目安のサイズ (バイト)。既定値は 256 KiB */
  readonly rowGroupTargetBytes?: number;
  /** Row Group を出力する間隔 (ミリ秒)。既定値は 5 秒 */
  readonly rowGroupIntervalMs?: number;
  /** セグメントの最大サイズ (バイト)。既定値は 32 MiB */
  readonly segmentMaxBytes?: number;
  /**
   * セグメントをローテーションする間隔 (ミリ秒)。既定値は 5 秒
   *
   * 確定していないセグメントの行は、タブを閉じると失われる。間隔を短くすると失われる行は
   * 減るが、小さなファイルが増える。増えたファイルは、自動のコンパクションがまとめる。
   */
  readonly segmentIntervalMs?: number;
  /** 完了していない書き込みのバイト数の上限。既定値は 16 MiB */
  readonly maxPendingIoBytes?: number;
  /**
   * コンパクションを自動で始める、まとめられるセグメントの数。既定値は 12
   *
   * 同じテーブルの同じセッションに、連番が隣り合う小さなセグメントがこの数以上たまると、
   * 自動でまとめて書き直す。0 を指定すると、自動では始めない。`Store.compact()` は、
   * この設定に関係なく呼べる。
   */
  readonly compactionMinSegments?: number;
  /** エンジンへ時刻を通知する間隔 (ミリ秒)。既定値は 1 秒 */
  readonly tickIntervalMs?: number;
  /**
   * `Table.append()` で溜めた行をワーカーへ送る行数
   *
   * 既定値は 1024 行。テーブルが 1 つだけのときは 4096 行になる。
   */
  readonly batchRows?: number;
  /** `Table.append()` で溜めた行をワーカーへ送る間隔 (ミリ秒)。既定値は 250 ミリ秒 */
  readonly batchIntervalMs?: number;
}

/** 確定済みのセグメントの一覧 */
export interface Snapshot {
  /** 取得した時点で確定済みだったセグメント */
  readonly segments: readonly SegmentInfo[];
  /**
   * セグメントのファイルを取得する
   *
   * 返す File はファイル全体をメモリへ読み込まずに扱えるため、DuckDB-Wasm などへ
   * そのまま登録できる。
   */
  readonly getFile: (segment: SegmentInfo) => Promise<File>;
  /** 一覧を解放する */
  readonly close: () => Promise<void>;
}

/** 行を保存できずに捨てたことを表す情報 */
export interface DroppedRows {
  /** 行を追加しようとしたテーブルの名前。特定できない場合は空文字列 */
  readonly table: string;
  readonly rows: number;
  /** 捨てた理由 */
  readonly reason: string;
}

/** 応答を待っている依頼を解決するための関数の組 */
interface PendingRequest {
  readonly resolve: (value: ResultValue) => void;
  readonly reject: (error: Error) => void;
}

/** 応答を返す依頼から、ストアが割り当てる ID を除いたもの */
type RequestBody = WorkerRequest extends infer Request
  ? Request extends { readonly id: number }
    ? Omit<Request, "id">
    : never
  : never;

const KIBIBYTE = 1024;
const MEBIBYTE = KIBIBYTE * KIBIBYTE;
const SECOND_MS = 1000;
/** テーブルが 1 つだけのときに、行をまとめて送る行数 */
const SINGLE_TABLE_BATCH_ROWS = 4096;

/** タブが開いている間だけ保持する、ロックの名前の接頭辞 */
const CLIENT_LOCK_PREFIX = "ake-client:";

/**
 * このタブだけが知っている名前のロックを取得する
 *
 * ロックを解放する関数を返す。タブが閉じるか、読み込み直されるか、異常終了すると、
 * ロックはブラウザによって解放される。ワーカーは同じ名前のロックを要求しておき、
 * 取得できたことで、タブがいなくなったことを知る。
 *
 * 根拠: Web Locks API (W3C Working Draft) の 3.2.1 節 "The request() method"。
 * Working Draft であり、将来変更される可能性がある。
 */
function holdClientLock(name: string): Promise<() => void> {
  const {
    promise: held,
    resolve: resolveHeld,
    reject: rejectHeld,
  } = Promise.withResolvers<() => void>();
  const request = async (): Promise<void> => {
    try {
      // コールバックが返した Promise が解決するまで、ロックは保持され続ける
      await navigator.locks.request(name, async () => {
        const { promise: released, resolve: release } = Promise.withResolvers<void>();
        resolveHeld(release);
        await released;
      });
    } catch (error) {
      rejectHeld(error instanceof Error ? error : new Error(String(error)));
    }
  };
  // ロックを解放するまで完了しないため、完了は待たない。失敗は request の中で処理している
  void request();
  return held;
}

/**
 * ストア
 *
 * 追記専用のテーブルの集まりである。データは OPFS 上の Parquet ファイルとして保存する。
 * 同じディレクトリを複数のタブから開くと、すべてのタブが 1 つのエンジンを共有する。
 */
export class Store {
  readonly #port: MessagePort;
  readonly #releaseClientLock: () => void;
  readonly #directory: string;
  readonly #batchRows: { rows: number };
  readonly #batchRowsFixed: boolean;
  readonly #tables = new Map<string, Table<Schema>>();
  readonly #jsonTables = new Map<string, JsonTable>();
  readonly #pending = new Map<number, PendingRequest>();
  readonly #flushTimer: ReturnType<typeof setInterval>;
  #nextRequestId = 0;
  #droppedRows = 0;
  #closed = false;

  /** 行を保存できずに捨てたときに呼ばれる関数 */
  onDropped: ((dropped: DroppedRows) => void) | undefined;

  private constructor(worker: SharedWorker, releaseClientLock: () => void, options: StoreOptions) {
    this.#port = worker.port;
    this.#releaseClientLock = releaseClientLock;
    this.#directory = options.directory;
    this.#batchRows = { rows: options.batchRows ?? KIBIBYTE };
    this.#batchRowsFixed = options.batchRows !== undefined;
    worker.port.addEventListener("message", (event: MessageEvent<WorkerResponse>) => {
      this.#handleResponse(event.data);
    });
    worker.port.start();
    worker.addEventListener("error", (event) => {
      this.#failAll(new Error(`worker failed: ${event.message}`));
    });
    // 行数が少ないテーブルの行も、一定の時間でワーカーへ送る
    this.#flushTimer = setInterval(
      () => {
        this.#flushTables();
      },
      options.batchIntervalMs ?? SECOND_MS / 4,
    );
  }

  /**
   * ストアを開く
   *
   * 同じディレクトリを開いているタブがなければ、ワーカーの中でエンジンを起動し、異常終了で
   * 残った不完全なセグメントを片付けてから解決する。すでに開いているタブがあれば、
   * そのエンジンを共有する。その場合、`directory` と `persist` と `batchRows` と
   * `batchIntervalMs` 以外の設定が、起動済みのエンジンの設定と違うと reject する。
   * `session` は、省略すれば起動済みのエンジンのものを使う。
   *
   * ブラウザにストレージの永続化も要求する。認められなくても、ストアは開ける。
   */
  static async open(options: StoreOptions): Promise<Store> {
    validateName("directory", options.directory);
    if (options.session !== undefined) {
      validateName("session", options.session);
    }
    if (options.persist ?? true) {
      await requestPersistence();
    }

    const clientLock = `${CLIENT_LOCK_PREFIX}${crypto.randomUUID()}`;
    const releaseClientLock = await holdClientLock(clientLock);
    // 同じ名前の SharedWorker は 1 つのワーカーを共有する。ストアごとにワーカーを分ける
    const worker = new SharedWorker(workerUrl, {
      type: "module",
      name: `ake:${options.directory}`,
    });
    const store = new Store(worker, releaseClientLock, options);
    try {
      await store.#request({
        type: "open",
        directory: options.directory,
        // ワーカーは自分のスクリプトの場所しか知らないため、絶対 URL にして渡す
        wasmUrl: new URL(wasmUrl, import.meta.url).href,
        tickIntervalMs: options.tickIntervalMs ?? SECOND_MS,
        session: options.session,
        clientLock,
        options: {
          rowGroupTargetBytes: options.rowGroupTargetBytes ?? 256 * KIBIBYTE,
          rowGroupIntervalMs: options.rowGroupIntervalMs ?? 5 * SECOND_MS,
          segmentMaxBytes: options.segmentMaxBytes ?? 32 * MEBIBYTE,
          segmentIntervalMs: options.segmentIntervalMs ?? 5 * SECOND_MS,
          maxPendingIoBytes: options.maxPendingIoBytes ?? 16 * MEBIBYTE,
          compactionMinSegments: options.compactionMinSegments ?? 12,
          compression: options.compression ?? "zstd",
          statistics: options.statistics ?? true,
        },
      });
    } catch (error) {
      store.#terminate();
      throw error;
    }
    return store;
  }

  /**
   * ストレージが永続化されているかどうかと、容量の見積もりを取得する
   *
   * 値はオリジン全体のものであり、ストアを開いていなくても取得できる。
   */
  static storageStatus(): Promise<StorageStatus> {
    return readStorageStatus();
  }

  /** 保存できずに捨てた行数の合計 */
  get droppedRows(): number {
    return this.#droppedRows;
  }

  /**
   * テーブルを取得する
   *
   * 初めて指定した名前の場合はテーブルを作る。同じ名前で 2 度目以降に呼び出した場合は、
   * スキーマを検証せずに作成済みのテーブルを返す。`jsonTable()` で作ったテーブルと同じ名前を
   * 指定した場合は例外を投げる。
   */
  table<const TableSchema extends Schema>(name: string, schema: TableSchema): Table<TableSchema> {
    this.#ensureOpen();
    const existing = this.#tables.get(name);
    if (existing !== undefined) {
      // 同じ名前のテーブルは最初に指定したスキーマで作成済みであり、型引数だけが異なる
      return existing;
    }
    validateName("table name", name);
    if (this.#jsonTables.has(name)) {
      throw new RangeError(`table is a json table: name=${name}`);
    }
    const fields = fieldsOf(schema);
    const table = new Table<TableSchema>(
      name,
      fields,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#append(...arguments_);
      },
    );
    this.#tables.set(name, table);
    this.#updateBatchRows();
    // 完了は待たない。失敗は #createTable の中で処理している
    void this.#createTable(name, fields);
    return table;
  }

  /**
   * ワーカーへテーブルの作成を依頼する
   *
   * 作成に失敗した場合、そのテーブルへの行の追加はすべて捨てられ、onDropped で知らされる。
   * 名前とスキーマはメインスレッドで検証済みのため、通常は失敗しない。
   */
  async #createTable(name: string, fields: readonly FieldDefinition[]): Promise<void> {
    try {
      await this.#request({ type: "createTable", name, fields });
    } catch {
      // 行の追加が捨てられたことの通知に任せる
    }
  }

  /**
   * JSON のテキストを行として取り込むテーブルを取得する
   *
   * JSON のテキスト 1 件が 1 行になる。テキストの全体が VARIANT のカラムに入り、
   * `schema.columns` で指定したキーの値が、型付きのカラムにも入る。
   *
   * 初めて指定した名前の場合はテーブルを作る。同じ名前で 2 度目以降に呼び出した場合は、
   * 定義を検証せずに作成済みのテーブルを返す。`table()` で作ったテーブルと同じ名前を
   * 指定した場合は例外を投げる。
   */
  jsonTable(name: string, schema: JsonSchema): JsonTable {
    this.#ensureOpen();
    const existing = this.#jsonTables.get(name);
    if (existing !== undefined) {
      return existing;
    }
    validateName("table name", name);
    if (this.#tables.has(name)) {
      throw new RangeError(`table is not a json table: name=${name}`);
    }
    const columns = jsonColumnsOf(schema);
    const table = new JsonTable(
      name,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#appendJson(...arguments_);
      },
    );
    this.#jsonTables.set(name, table);
    this.#updateBatchRows();
    // 完了は待たない。失敗は #createJsonTable の中で処理している
    void this.#createJsonTable(name, columns, schema.payload);
    return table;
  }

  /**
   * ワーカーへ、JSON のテキストを行として取り込むテーブルの作成を依頼する
   *
   * 作成に失敗した場合、そのテーブルへの行の追加はすべて捨てられ、onDropped で知らされる。
   */
  async #createJsonTable(
    name: string,
    columns: readonly JsonColumnDefinition[],
    payload: string,
  ): Promise<void> {
    try {
      await this.#request({ type: "createJsonTable", name, columns, payload });
    } catch {
      // 行の追加が捨てられたことの通知に任せる
    }
  }

  /**
   * これまでに追加した行をすべて確定済みのセグメントとして公開する
   *
   * 公開が終わると解決する。解決した時点で、追加した行は OPFS へ同期された
   * Parquet ファイルになっている。
   */
  async commit(): Promise<void> {
    this.#ensureOpen();
    this.#flushTables();
    await this.#request({ type: "commit" });
  }

  /**
   * 小さなセグメントをまとめて書き直す
   *
   * 同じテーブルの同じセッションにあり、連番が隣り合う確定済みのセグメントを、
   * 1 つのセグメントへ書き直す。まとめられるセグメントがなくなると解決する。
   * 行は失われず、内容も変わらない。書き直したセグメントのファイル名は、まとめた連番の
   * 範囲になる (`000003-000010.parquet`)。
   *
   * 置き換えた元のセグメントは削除される。`snapshot()` で取得済みの一覧や File は、
   * 元のセグメントを指したままになるため、コンパクションの後は取得し直すこと。
   *
   * I/O の失敗でまとめられなかった場合は reject する。その場合も、行は失われない。
   */
  async compact(): Promise<CompactionResult> {
    this.#ensureOpen();
    const value = await this.#request({ type: "compact" });
    if (value.kind !== "compacted") {
      throw new Error(`unexpected response: expected compacted, actual=${value.kind}`);
    }
    return value.result;
  }

  /** 確定済みのセグメントの一覧を取得する */
  async snapshot(): Promise<Snapshot> {
    this.#ensureOpen();
    const value = await this.#request({ type: "snapshot" });
    if (value.kind !== "snapshot") {
      throw new Error(`unexpected response: expected snapshot, actual=${value.kind}`);
    }
    const directory = this.#directory;
    return {
      segments: value.segments,
      async getFile(segment: SegmentInfo): Promise<File> {
        // 確定済みのセグメントは書き込み用に開かれていないため、メインスレッドから読める
        const origin = await navigator.storage.getDirectory();
        let current = await origin.getDirectoryHandle(directory);
        const names = segment.path.split("/");
        const fileName = names.pop();
        if (fileName === undefined) {
          throw new RangeError(`invalid segment path: actual=${JSON.stringify(segment.path)}`);
        }
        for (const name of names) {
          current = await current.getDirectoryHandle(name);
        }
        const handle = await current.getFileHandle(fileName);
        return handle.getFile();
      },
      close(): Promise<void> {
        return Promise.resolve();
      },
    };
  }

  /**
   * ストアを閉じる
   *
   * 追加した行のうちコミットしていないものは、保存される保証がない。同じストアを開いている
   * タブがほかになければ、エンジンが止まり、保存されない。
   */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    try {
      await this.#request({ type: "close" });
    } finally {
      this.#terminate();
    }
  }

  /** ワーカーとの接続とタイマーを止め、以降の操作を受け付けないようにする */
  #terminate(): void {
    this.#closed = true;
    clearInterval(this.#flushTimer);
    this.#port.close();
    // ワーカーは、このロックが解放されたことで、タブがいなくなったことを知る
    this.#releaseClientLock();
    this.#failAll(new Error("store is closed"));
  }

  /** テーブルが 1 つだけなら、行を多めにまとめる */
  #updateBatchRows(): void {
    if (this.#batchRowsFixed) {
      return;
    }
    const tableCount = this.#tables.size + this.#jsonTables.size;
    this.#batchRows.rows = tableCount === 1 ? SINGLE_TABLE_BATCH_ROWS : KIBIBYTE;
  }

  /** 閉じた後の操作であれば例外を投げる */
  #ensureOpen(): void {
    if (this.#closed) {
      throw new Error("store is closed");
    }
  }

  /** すべてのテーブルについて、メインスレッドに溜まっている行をワーカーへ送る */
  #flushTables(): void {
    for (const table of this.#tables.values()) {
      table.flush();
    }
    for (const table of this.#jsonTables.values()) {
      table.flush();
    }
  }

  /** JSON のテキストの並びをワーカーへ送る */
  #appendJson(table: string, texts: string[]): void {
    this.#ensureOpen();
    const { data, lengths } = encodeStrings(texts);
    const request: WorkerRequest = { type: "appendJson", table, data, lengths };
    this.#port.postMessage(request, [data.buffer, lengths.buffer]);
  }

  /** カラム単位のデータをワーカーへ送る */
  #append(table: string, rowCount: number, columns: ColumnData[]): void {
    this.#ensureOpen();
    const wireColumns = columns.map((column): WireColumnData =>
      column.type === "string" ? encodeStringColumn(column) : column,
    );
    const request: WorkerRequest = { type: "append", table, rowCount, columns: wireColumns };
    // 数値とバイト列のバッファは、コピーせずに所有権ごとワーカーへ渡す
    this.#port.postMessage(request, transferablesOfWire(wireColumns));
  }

  /** 応答を返す依頼をワーカーへ送り、その応答を待つ */
  #request(body: RequestBody): Promise<ResultValue> {
    const id = this.#nextRequestId;
    this.#nextRequestId += 1;
    const { promise, resolve, reject } = Promise.withResolvers<ResultValue>();
    this.#pending.set(id, { resolve, reject });
    const request: WorkerRequest = { ...body, id };
    this.#port.postMessage(request);
    return promise;
  }

  /** ワーカーからのメッセージを処理する */
  #handleResponse(response: WorkerResponse): void {
    if (response.type === "dropped") {
      this.#droppedRows += response.rows;
      this.onDropped?.({
        table: response.table,
        rows: response.rows,
        reason: response.reason,
      });
      return;
    }
    const pending = this.#pending.get(response.id);
    if (pending === undefined) {
      return;
    }
    this.#pending.delete(response.id);
    if (response.type === "result") {
      pending.resolve(response.value);
    } else {
      pending.reject(new Error(response.message));
    }
  }

  /** 応答を待っている依頼をすべて失敗させる */
  #failAll(error: Error): void {
    for (const pending of this.#pending.values()) {
      pending.reject(error);
    }
    this.#pending.clear();
  }
}

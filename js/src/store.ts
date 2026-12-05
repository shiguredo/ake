// ストアの公開 API を定義する。SharedWorker につなぎ、メッセージで操作を依頼する。

import { JsonTable, jsonColumnsOf } from "./json.ts";
import type { JsonColumnDefinition, JsonSchema } from "./json.ts";
import type { ResultValue, WorkerRequest, WorkerResponse } from "./messages.ts";
import { readStorageStatus, requestPersistence } from "./persistence.ts";
import type { StorageStatus } from "./persistence.ts";
import { fieldsOf, transferablesOf, validateName } from "./schema.ts";
import type { ColumnData, FieldDefinition, Schema } from "./schema.ts";
import { encodeStrings, messageOf } from "./strings.ts";
import { Table } from "./table.ts";
import type {
  CompactionResult,
  Compression,
  EncodedStringColumn,
  StartupDrops,
  WireColumnData,
} from "./wasm.ts";
import wasmUrl from "./wasm/ake_wasm_bg.wasm?url";
import workerUrl from "./worker.ts?worker&url";
import { storeLockName } from "./lock.ts";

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

/** 既に開いているストアとリテンションが違うことを示すエラー名 */
const RETENTION_CONFLICT_ERROR_NAME = "StoreRetentionConflictError";

/**
 * 既に開いているストアと、リテンションの期間が違うことを示すエラーを作る
 *
 * 2 つ目のタブが、先に開いたエンジンと違う値を明示した場合に使う。
 */
function retentionConflictError(message: string): Error {
  const error = new Error(message);
  error.name = RETENTION_CONFLICT_ERROR_NAME;
  return error;
}

/**
 * エラーが、既に開いているストアとのリテンションの不一致を表すかどうかを返す
 */
export function isStoreRetentionConflictError(error: unknown): boolean {
  return error instanceof Error && error.name === RETENTION_CONFLICT_ERROR_NAME;
}

/** ストアを開くときの設定 */
export interface StoreOptions {
  /** OPFS の直下に作る、ストアのディレクトリの名前 */
  readonly directory: string;
  /**
   * リテンションの期間。指定した場合だけ、期限切れのデータをドロップする
   *
   * パーティション幅 (既定値は 1 時間) 以上でなければならない。実際に残るのは、最大で
   * この期間に 1 時間とティック間隔を加えた時間までである。2 つ目のタブが省略した場合は、
   * 先に開いたタブの値を使う。
   */
  readonly retention?: {
    /** この期間を過ぎたパーティションをドロップする (ミリ秒) */
    readonly maxAgeMs: number;
  };
}

/** テーブルを作るときの設定 */
export interface TableOptions {
  /**
   * このテーブルだけの保持期間
   *
   * 省略した場合はストア全体の `StoreOptions.retention` を使う。
   */
  readonly retention?: { readonly maxAgeMs: number };
}

/**
 * @internal テスト用の内部設定
 *
 * 公開 API には出さない。E2E テストで小さいパーティション幅を使うためにだけ使う。
 */
export interface StoreInternalOptions {
  readonly persist?: boolean;
  readonly compression?: Compression;
  readonly statistics?: boolean;
  readonly rowGroupTargetBytes?: number;
  readonly rowGroupIntervalMs?: number;
  readonly segmentMaxBytes?: number;
  readonly segmentIntervalMs?: number;
  readonly maxPendingIoBytes?: number;
  readonly compactionMinSegments?: number;
  readonly tickIntervalMs?: number;
  readonly batchRows?: number;
  readonly batchIntervalMs?: number;
  readonly partitionMs?: number;
  readonly initialWallMs?: number;
  readonly maxWallJumpMs?: number;
}

/** 確定済みのセグメント */
export interface SegmentInfo {
  /** セグメントを一意に識別する ID。パーティションをまたいでも衝突しない */
  readonly id: string;
  /** セグメントが属するテーブルの名前 */
  readonly table: string;
  /** セグメントが属するパーティションの開始時刻 (エポックミリ秒) */
  readonly partitionStartMs: number;
  /** パーティションの中でのセグメントの連番 */
  readonly sequence: bigint;
  /** まとめた範囲の最後の連番 */
  readonly lastSequence: bigint;
  /** ファイルサイズ (バイト) */
  readonly bytes: bigint;
  /** 行数。分からない場合は undefined */
  readonly rows: bigint | undefined;
}

/** 期限切れでドロップしたデータ */
export interface RetentionDrop {
  /** テーブルの名前 */
  readonly table: string;
  /** ドロップしたセグメントの数 */
  readonly segments: number;
  /** ドロップしたセグメントの合計バイト数 */
  readonly bytes: bigint;
  /** この時刻より前のデータをドロップした (エポックミリ秒) */
  readonly droppedBeforeMs: number;
}

/** 期限切れデータのドロップに失敗した。内容は [`RetentionDrop`] と同じである */
export type RetentionDropFailed = RetentionDrop;

/** 確定済みのセグメントの一覧 */
export interface Snapshot {
  /** 取得した時点で確定済みだったセグメント */
  readonly segments: readonly SegmentInfo[];
  /**
   * セグメントのファイルを取得する
   *
   * 返す File はファイル全体をメモリへ読み込まずに扱えるため、DuckDB-Wasm などへ
   * そのまま登録できる。リテンションのドロップの後はファイルが消えている可能性があるため、
   * 一覧を取り直してから呼ぶこと。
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

/** 旧版の設定の移行先を返す */
function migrationOf(key: string): string {
  if (key === "retentionMaxAgeMs") {
    return "use the retention option: retention.maxAgeMs";
  }
  if (key === "session") {
    return "the session option was removed";
  }
  if (key === "persist") {
    return "use @shiguredo/ake/api";
  }
  return "use the internal argument or @shiguredo/ake/api";
}

/** テーブルごとの保持期間を検証する */
function validateTableRetention(
  partitionMs: number,
  storeRetentionMaxAgeMs: number | undefined,
  retentionMaxAgeMs: number,
): void {
  if (!Number.isSafeInteger(retentionMaxAgeMs)) {
    throw new RangeError(
      `invalid table retention maxAgeMs: expected a safe integer, actual=${retentionMaxAgeMs}`,
    );
  }
  if (retentionMaxAgeMs < partitionMs) {
    throw new RangeError(
      `invalid table retention maxAgeMs: expected at least ${partitionMs}, actual=${retentionMaxAgeMs}`,
    );
  }
  if (storeRetentionMaxAgeMs !== undefined && retentionMaxAgeMs > storeRetentionMaxAgeMs) {
    throw new RangeError(
      `invalid table retention maxAgeMs: expected at most the store retention ${storeRetentionMaxAgeMs}, actual=${retentionMaxAgeMs}`,
    );
  }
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
  readonly #partitionMs: number;
  #retentionMaxAgeMs: number | undefined;
  /** テーブルごとの保持期間。2 回目以降の table() の指定と比べる */
  readonly #tableRetentions = new Map<string, number | undefined>();
  /** 作成に失敗したテーブル。以後の行はワーカーへ送らずに捨てた行として数える */
  readonly #failedTables = new Set<string>();

  /** 行を保存できずに捨てたときに呼ばれる関数 */
  onDropped: ((dropped: DroppedRows) => void) | undefined;

  /** 期限切れのデータをドロップしたときに呼ばれる関数 */
  onRetentionDrop: ((dropped: RetentionDrop) => void) | undefined;
  /** 期限切れデータのドロップに失敗したときに呼ばれる関数 */
  onRetentionDropFailed: ((failed: RetentionDropFailed) => void) | undefined;
  /** テーブルの作成に失敗したときに呼ばれる関数 */
  onTableError: ((failed: { readonly name: string; readonly message: string }) => void) | undefined;

  #startupDrops: StartupDrops = { partitions: 0, segments: 0, bytes: 0n };

  private constructor(
    worker: SharedWorker,
    releaseClientLock: () => void,
    options: StoreOptions,
    internal: StoreInternalOptions,
  ) {
    this.#port = worker.port;
    this.#releaseClientLock = releaseClientLock;
    this.#directory = options.directory;
    this.#partitionMs = internal.partitionMs ?? 3_600_000;
    this.#batchRows = { rows: internal.batchRows ?? KIBIBYTE };
    this.#batchRowsFixed = internal.batchRows !== undefined;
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
      internal.batchIntervalMs ?? SECOND_MS / 4,
    );
  }

  /**
   * ストアを開く
   *
   * 同じディレクトリを開いているタブがなければ、ワーカーの中でエンジンを起動し、異常終了で
   * 残った不完全なセグメントを片付けてから解決する。すでに開いているタブがあれば、
   * そのエンジンを共有する。その場合、内部のテスト設定が起動済みのエンジンの設定と違うと
   * リジェクトする。
   *
   * ブラウザにストレージの永続化も要求する。認められなくても、ストアは開ける。
   */
  static async open(options: StoreOptions, internal: StoreInternalOptions = {}): Promise<Store> {
    validateName("directory", options.directory);
    // 旧版の設定は、黙って無視せずに移行先を案内する。無視すると、指定したつもりの
    // 設定が効かないまま書き込みが続くためである
    for (const key of [
      "partitionMs",
      "initialWallMs",
      "maxWallJumpMs",
      "retentionMaxAgeMs",
      "persist",
      "session",
      "compression",
      "statistics",
      "rowGroupTargetBytes",
      "rowGroupIntervalMs",
      "segmentMaxBytes",
      "segmentIntervalMs",
      "maxPendingIoBytes",
      "compactionMinSegments",
      "tickIntervalMs",
      "batchRows",
      "batchIntervalMs",
    ]) {
      if (key in options) {
        throw new TypeError(`unknown store option: name=${key}, ${migrationOf(key)}`);
      }
    }
    const partitionMs = internal.partitionMs ?? 3_600_000;
    if (!Number.isSafeInteger(partitionMs) || partitionMs <= 0) {
      throw new RangeError(
        `invalid partitionMs: expected a positive safe integer, actual=${partitionMs}`,
      );
    }
    if (
      options.retention !== undefined &&
      (!Number.isSafeInteger(options.retention.maxAgeMs) ||
        options.retention.maxAgeMs < partitionMs)
    ) {
      throw new RangeError(
        `invalid retention maxAgeMs: expected a safe integer of at least ${partitionMs}, actual=${options.retention.maxAgeMs}`,
      );
    }
    if (internal.persist ?? true) {
      await requestPersistence();
    }

    const clientLock = `${CLIENT_LOCK_PREFIX}${crypto.randomUUID()}`;
    const releaseClientLock = await holdClientLock(clientLock);
    // 同じ名前の SharedWorker は 1 つのワーカーを共有する。ストアごとにワーカーを分ける
    const worker = new SharedWorker(workerUrl, {
      type: "module",
      name: `ake:${options.directory}`,
    });
    const store = new Store(worker, releaseClientLock, options, internal);
    try {
      const opened = await store.#request({
        type: "open",
        directory: options.directory,
        // ワーカーは自分のスクリプトの場所しか知らないため、絶対 URL にして渡す
        wasmUrl: new URL(wasmUrl, import.meta.url).href,
        tickIntervalMs: internal.tickIntervalMs ?? SECOND_MS,
        clientLock,
        options: {
          rowGroupTargetBytes: internal.rowGroupTargetBytes ?? 256 * KIBIBYTE,
          rowGroupIntervalMs: internal.rowGroupIntervalMs ?? 5 * SECOND_MS,
          segmentMaxBytes: internal.segmentMaxBytes ?? 32 * MEBIBYTE,
          segmentIntervalMs: internal.segmentIntervalMs ?? 5 * SECOND_MS,
          maxPendingIoBytes: internal.maxPendingIoBytes ?? 16 * MEBIBYTE,
          compactionMinSegments: internal.compactionMinSegments ?? 12,
          compression: internal.compression ?? "zstd",
          statistics: internal.statistics ?? true,
          partitionMs,
          initialWallMs: internal.initialWallMs ?? Date.now(),
          retentionMaxAgeMs: options.retention?.maxAgeMs ?? 0,
          maxWallJumpMs: internal.maxWallJumpMs ?? 60_000,
        },
      });
      if (opened.kind !== "opened") {
        throw new Error("unexpected response: expected opened");
      }
      store.#startupDrops = opened.startupDrops;
      // 2 つ目のタブは自分のリテンションをエンジンに反映できないため、エンジンの実効値を使う
      const effective = opened.retentionMaxAgeMs === 0 ? undefined : opened.retentionMaxAgeMs;
      // 明示的に違うリテンションを指定した場合は、黙って無視せずに拒否する
      if (options.retention !== undefined && options.retention.maxAgeMs !== effective) {
        throw retentionConflictError(
          `store retention differs from the already open store: expected=${effective ?? "none"}, actual=${options.retention.maxAgeMs}`,
        );
      }
      store.#retentionMaxAgeMs = effective;
    } catch (error) {
      store.#terminate();
      throw error;
    }
    return store;
  }

  /**
   * ストアを破棄する
   *
   * ストアのディレクトリと、その中のすべてのファイルを削除する。ストアを開いている
   * タブやワーカーがある場合は削除せずにリジェクトする。
   */
  static async destroy(directory: string): Promise<void> {
    validateName("directory", directory);
    const origin = await navigator.storage.getDirectory();
    await navigator.locks.request(storeLockName(directory), { ifAvailable: true }, async (lock) => {
      if (lock === null) {
        throw new Error(`store is already open in another worker: directory=${directory}`);
      }
      try {
        await origin.removeEntry(directory, { recursive: true });
      } catch (error) {
        // 存在しないストアの破棄は成功として扱う
        if (error instanceof DOMException && error.name === "NotFoundError") {
          return;
        }
        throw error;
      }
    });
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

  /** 起動時にドロップ待ちだった期限切れデータの概要 */
  get startupDrops(): StartupDrops {
    return this.#startupDrops;
  }

  /**
   * エンジンが実際に使っているストア全体のリテンションの期間 (ミリ秒)
   *
   * 指定していない場合は undefined。2 つ目のタブが指定を省略した場合は、先に開いた
   * タブの値になる。
   */
  get retentionMaxAgeMs(): number | undefined {
    return this.#retentionMaxAgeMs;
  }

  /**
   * テーブルを取得する
   *
   * 初めて指定した名前の場合はテーブルを作る。同じ名前で 2 度目以降に呼び出した場合は、
   * 作成済みのテーブルを返す。ただしリテンションはテーブルの定義の一部であり、2 度目以降も
   * 同じ値を指定しなければならない。`jsonTable()` で作ったテーブルと同じ名前を指定した
   * 場合は例外を投げる。
   */
  table<const TableSchema extends Schema>(
    name: string,
    schema: TableSchema,
    options?: TableOptions,
  ): Table<TableSchema> {
    this.#ensureOpen();
    const existing = this.#tables.get(name);
    if (existing !== undefined) {
      const existingRetention = this.#tableRetentions.get(name);
      const requestedRetention = options?.retention?.maxAgeMs;
      if (existingRetention !== requestedRetention) {
        throw new RangeError(
          `table retention conflicts with the existing table: name=${name}, expected=${existingRetention ?? "none"}, actual=${requestedRetention ?? "none"}`,
        );
      }
      // 同じ名前のテーブルは最初に指定したスキーマで作成済みであり、型引数だけが異なる
      return existing;
    }
    validateName("table name", name);
    if (this.#jsonTables.has(name)) {
      throw new RangeError(`table is a json table: name=${name}`);
    }
    const fields = fieldsOf(schema);
    if (options?.retention !== undefined && options.retention.maxAgeMs === undefined) {
      throw new TypeError("invalid table retention: expected maxAgeMs, actual=undefined");
    }
    const retentionMaxAgeMs = options?.retention?.maxAgeMs;
    if (retentionMaxAgeMs !== undefined) {
      validateTableRetention(this.#partitionMs, this.#retentionMaxAgeMs, retentionMaxAgeMs);
    }
    this.#tableRetentions.set(name, retentionMaxAgeMs);
    const table = new Table<TableSchema>(
      name,
      fields,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#append(...arguments_);
      },
    );
    this.#tables.set(name, table);
    this.#failedTables.delete(name);
    this.#updateBatchRows();
    // 完了は待たない。作成に失敗した場合は、次の table() で作り直せる
    void this.#createTable(name, fields, retentionMaxAgeMs);
    return table;
  }

  /**
   * ワーカーへテーブルの作成を依頼する
   *
   * 作成に失敗した場合は、作成待ちのテーブルを消して次の table() で作り直せるようにする。
   * 名前とスキーマと保持期間はメインスレッドで検証済みのため、通常は失敗しない。
   */
  async #createTable(
    name: string,
    fields: readonly FieldDefinition[],
    retentionMaxAgeMs?: number,
  ): Promise<void> {
    try {
      await this.#request({ type: "createTable", name, fields, retentionMaxAgeMs });
    } catch (error) {
      // 作成に失敗したテーブルの行は、既存のテーブルへ送らずに捨てる
      this.#failedTables.add(name);
      const instance = this.#tables.get(name);
      instance?.flush();
      this.#tables.delete(name);
      this.#tableRetentions.delete(name);
      this.#updateBatchRows();
      try {
        this.onTableError?.({ name, message: messageOf(error) });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
    }
  }

  /**
   * JSON のテキストを行として取り込むテーブルを取得する
   *
   * JSON のテキスト 1 件が 1 行になる。テキストの全体が VARIANT のカラムに入り、
   * `schema.columns` で指定したキーの値が、型付きのカラムにも入る。
   *
   * 初めて指定した名前の場合はテーブルを作る。同じ名前で 2 度目以降に呼び出した場合は、
   * 作成済みのテーブルを返す。ただしリテンションは定義の一部であり、違う値を指定すると
   * 例外を投げる。`table()` で作ったテーブルと同じ名前を指定した場合も例外を投げる。
   */
  jsonTable(name: string, schema: JsonSchema, options?: TableOptions): JsonTable {
    this.#ensureOpen();
    const existing = this.#jsonTables.get(name);
    if (existing !== undefined) {
      const existingRetention = this.#tableRetentions.get(name);
      const requestedRetention = options?.retention?.maxAgeMs;
      if (existingRetention !== requestedRetention) {
        throw new RangeError(
          `table retention conflicts with the existing table: name=${name}, expected=${existingRetention ?? "none"}, actual=${requestedRetention ?? "none"}`,
        );
      }
      return existing;
    }
    validateName("table name", name);
    if (this.#tables.has(name)) {
      throw new RangeError(`table is not a json table: name=${name}`);
    }
    const columns = jsonColumnsOf(schema);
    if (options?.retention !== undefined && options.retention.maxAgeMs === undefined) {
      throw new TypeError("invalid table retention: expected maxAgeMs, actual=undefined");
    }
    const retentionMaxAgeMs = options?.retention?.maxAgeMs;
    if (retentionMaxAgeMs !== undefined) {
      validateTableRetention(this.#partitionMs, this.#retentionMaxAgeMs, retentionMaxAgeMs);
    }
    this.#tableRetentions.set(name, retentionMaxAgeMs);
    const table = new JsonTable(
      name,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#appendJson(...arguments_);
      },
    );
    this.#jsonTables.set(name, table);
    this.#failedTables.delete(name);
    this.#updateBatchRows();
    // 完了は待たない。作成に失敗した場合は、次の jsonTable() で作り直せる
    void this.#createJsonTable(name, columns, schema.payload, retentionMaxAgeMs);
    return table;
  }

  /**
   * ワーカーへ、JSON のテキストを行として取り込むテーブルの作成を依頼する
   *
   * 作成に失敗した場合は、作成待ちのテーブルを消して次の jsonTable() で作り直せるようにする。
   */
  async #createJsonTable(
    name: string,
    columns: readonly JsonColumnDefinition[],
    payload: string,
    retentionMaxAgeMs?: number,
  ): Promise<void> {
    try {
      await this.#request({ type: "createJsonTable", name, columns, payload, retentionMaxAgeMs });
    } catch (error) {
      // 作成に失敗したテーブルの行は、既存のテーブルへ送らずに捨てる
      this.#failedTables.add(name);
      const instance = this.#jsonTables.get(name);
      instance?.flush();
      this.#jsonTables.delete(name);
      this.#tableRetentions.delete(name);
      this.#updateBatchRows();
      try {
        this.onTableError?.({ name, message: messageOf(error) });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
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
   * 同じテーブルにあり、連番が隣り合う確定済みのセグメントを、
   * 1 つのセグメントへ書き直す。まとめられるセグメントがなくなると解決する。
   * 行は失われず、内容も変わらない。書き直したセグメントのファイル名は、まとめた連番の
   * 範囲になる (`000003-000010.parquet`)。
   *
   * 置き換えた元のセグメントは削除される。`snapshot()` で取得済みの一覧や File は、
   * 元のセグメントを指したままになるため、コンパクションの後は取得し直すこと。
   *
   * I/O の失敗や、入力のパーティションの期限切れでまとめられなかった場合はリジェクトする。
   * 中止自体では行は失われないが、期限切れの場合は入力のパーティションがリテンションで
   * ドロップされる。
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
    // 内部のパスは公開せず、取得したセグメントとファイルの対応だけをこの一覧の中で持つ
    const paths = new Map<string, string>();
    const segments: SegmentInfo[] = value.segments.map((segment) => {
      const info: SegmentInfo = {
        id: `${segment.table}/${segment.partitionStartMs}/${segment.sequence}-${segment.lastSequence}`,
        table: segment.table,
        partitionStartMs: segment.partitionStartMs,
        sequence: segment.sequence,
        lastSequence: segment.lastSequence,
        bytes: segment.bytes,
        rows: segment.rows,
      };
      paths.set(info.id, segment.path);
      return info;
    });
    return {
      segments,
      getFile: async (segment: SegmentInfo): Promise<File> => {
        const path = paths.get(segment.id);
        if (path === undefined) {
          throw new Error(`unknown segment: id=${JSON.stringify(segment.id)}`);
        }
        // 確定済みのセグメントは書き込み用に開かれていないため、メインスレッドから読める
        const origin = await navigator.storage.getDirectory();
        let current = await origin.getDirectoryHandle(directory);
        const names = path.split("/");
        const fileName = names.pop();
        if (fileName === undefined) {
          throw new Error(`unknown segment: id=${JSON.stringify(segment.id)}`);
        }
        for (const name of names) {
          current = await current.getDirectoryHandle(name);
        }
        const handle = await current.getFileHandle(fileName);
        return handle.getFile();
      },
      close(): Promise<void> {
        paths.clear();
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
    if (this.#failedTables.has(table)) {
      this.#droppedRows += texts.length;
      try {
        this.onDropped?.({ table, rows: texts.length, reason: "table could not be created" });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
      return;
    }
    const { data, lengths } = encodeStrings(texts);
    const request: WorkerRequest = { type: "appendJson", table, data, lengths };
    this.#port.postMessage(request, [data.buffer, lengths.buffer]);
  }

  /** カラム単位のデータをワーカーへ送る */
  #append(table: string, rowCount: number, columns: ColumnData[]): void {
    this.#ensureOpen();
    if (this.#failedTables.has(table)) {
      this.#droppedRows += rowCount;
      try {
        this.onDropped?.({ table, rows: rowCount, reason: "table could not be created" });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
      return;
    }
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
    if (response.type === "retentionDrop") {
      try {
        this.onRetentionDrop?.({
          table: response.table,
          segments: response.segments,
          bytes: response.bytes,
          droppedBeforeMs: response.droppedBeforeMs,
        });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
      return;
    }
    if (response.type === "retentionDropFailed") {
      try {
        this.onRetentionDropFailed?.({
          table: response.table,
          segments: response.segments,
          bytes: response.bytes,
          droppedBeforeMs: response.droppedBeforeMs,
        });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
      return;
    }
    if (response.type === "dropped") {
      this.#droppedRows += response.rows;
      try {
        this.onDropped?.({
          table: response.table,
          rows: response.rows,
          reason: response.reason,
        });
      } catch {
        // 利用者のコールバックの例外は、ほかの処理を止めない
      }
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

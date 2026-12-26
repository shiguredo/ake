// oxlint-disable import/max-dependencies
// ストアの公開 API を定義する。SharedWorker につなぎ、メッセージで操作を依頼する。

import { StoreEncryptionError } from "./encryption/errors.ts";
import { JsonTable, jsonColumnsOf, jsonShreddedKeysOf } from "./json.ts";
import type { JsonSchema } from "./json.ts";
import {
  fieldsExtend,
  missingDefaultsOf,
  tableDefinitionConflict,
  tableDefinitionOf,
  WORKER_PROTOCOL_VERSION,
} from "./messages.ts";
import type { MaintenanceClock, ResultValue, WorkerRequest, WorkerResponse } from "./messages.ts";
import {
  currentPartitionOf,
  normalizePartition,
  normalizePartitionHistory,
  partitionHistoryOf,
  validatePartition,
} from "./partition.ts";
import type { PartitionHistory } from "./partition.ts";
import { readStorageStatus, requestPersistence } from "./persistence.ts";
import type { StorageStatus } from "./persistence.ts";
import { normalizeRetention } from "./retention.ts";
import type { RetentionOptions } from "./retention.ts";
import {
  compatibleFieldIds,
  defaultsOf,
  ensureRewritableDefaults,
  fieldsOf,
  hasDefaultValue,
  transferablesOf,
  validateName,
  resolvedFieldsOf,
  wireDefaultsOf,
} from "./schema.ts";
import type {
  ColumnData,
  ColumnDefaults,
  FieldDefinition,
  TableFieldIds,
  PartitionDefinition,
  PartitionSpec,
  Schema,
} from "./schema.ts";
import { OpfsStorage } from "./storage/opfs.ts";
import {
  acquireReadLock,
  connectStoreWorker,
  holdClientLock,
  snapshotLockName,
  wasmUrl,
} from "./store_worker.ts";
import { encodeStrings } from "./strings.ts";
import { Table } from "./table.ts";
import type {
  CompactionResult,
  Compression,
  EncodedStringColumn,
  SegmentInfo as WorkerSegmentInfo,
  StartupExpiryCandidates,
  WireColumnData,
} from "./wasm.ts";

/** メインスレッドで UTF-8 にした文字列カラムを作る */
function encodeStringColumn(column: ColumnData & { readonly type: "string" }): EncodedStringColumn {
  const { data, lengths } = encodeStrings(column.values);
  if (column.validity === undefined) {
    return { type: "encoded-string", data, lengths };
  }
  return { type: "encoded-string", data, lengths, validity: column.validity };
}

/**
 * ワーカーから受け取ったセグメントの、パーティションを識別する名前を返す
 *
 * 保存パスのパーティションのディレクトリ名をそのまま使う。時間 transform は開始時刻、
 * 値 transform は transform の結果の表現であり、複数フィールドではそれらを `.` で結合した
 * 名前である。値そのものを ID に使わないため、`/` などを含む値でも衝突しない。
 */
function segmentPartitionKey(segment: WorkerSegmentInfo): string {
  return segment.partitionName;
}

/** セグメントが時間 transform のコンポーネントを持つパーティションに属するかを返す */
export function isTimePartitionSegment(segment: SegmentInfo): boolean {
  return segment.partitionIsTime;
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

/** 共有しているエンジンの登録を広げられないことを示すエラー名 */
const SCHEMA_MISMATCH_ERROR_NAME = "StoreSchemaMismatchError";

/**
 * 共有しているエンジンの既存の登録を、送ったスキーマで広げられないことを示すエラーを作る
 *
 * ワーカーは、共有しているエンジンの既存の登録と同じテーブル種別で、末尾へのカラム追加
 * 以外の違いがある場合と、末尾へのカラム追加で NULL を許容しないカラムに既定値が無い
 * 場合に、エンジンを変更せずにこのコードで拒否する。高レベル API は、これをカタログとの
 * スキーマの不一致と同じエラーに変換する。
 */
function schemaMismatchError(message: string): Error {
  const error = new Error(message);
  error.name = SCHEMA_MISMATCH_ERROR_NAME;
  return error;
}

/**
 * エラーが、共有しているエンジンの登録を広げられなかったことを表すかどうかを返す
 */
export function isStoreSchemaMismatchError(error: unknown): boolean {
  return error instanceof Error && error.name === SCHEMA_MISMATCH_ERROR_NAME;
}

/** 共有しているエンジンの partition spec と登録しようとしている指定が違うことを示すエラー名 */
const PARTITION_SPEC_MISMATCH_ERROR_NAME = "StorePartitionSpecMismatchError";

/**
 * 共有しているエンジンの既存の登録と、送った partition spec が違うことを示すエラーを作る
 *
 * ワーカーは、同じテーブル種別で partition spec だけが違う場合に、エンジンを変更せずに
 * このコードで拒否する。高レベル API は、これをカタログとの partition spec の不一致と
 * 同じエラーに変換する。
 */
function partitionSpecMismatchError(message: string): Error {
  const error = new Error(message);
  error.name = PARTITION_SPEC_MISMATCH_ERROR_NAME;
  return error;
}

/**
 * エラーが、共有しているエンジンの partition spec と違うことを表すかどうかを返す
 */
export function isStorePartitionSpecMismatchError(error: unknown): boolean {
  return error instanceof Error && error.name === PARTITION_SPEC_MISMATCH_ERROR_NAME;
}

/** 同じ名前を、別の種別のテーブルとして登録しようとしたことを示すエラー名 */
const TABLE_KIND_MISMATCH_ERROR_NAME = "StoreTableKindMismatchError";

/**
 * 同じ名前を、スカラーカラムのテーブルと JSON テーブルの別の種別で登録しようとした
 * ことを示すエラーを作る
 *
 * このタブがすでに取得しているテーブルと種別が違う場合と、共有しているエンジンに別の
 * 種別の登録がある場合に使う。高レベル API は、カタログの metadata.json から判定した
 * 種別との不一致も、これを変換した同じエラーにする。
 */
function tableKindMismatchError(name: string): Error {
  return storeTableKindMismatchError(`table kind does not match the existing table: name=${name}`);
}

/** 種別の不一致を示すエラーを、ワーカーが返したメッセージから作る */
function storeTableKindMismatchError(message: string): Error {
  const error = new Error(message);
  error.name = TABLE_KIND_MISMATCH_ERROR_NAME;
  return error;
}

/**
 * エラーが、同じ名前を別の種別のテーブルとして登録しようとしたことを表すかどうかを返す
 */
export function isStoreTableKindMismatchError(error: unknown): boolean {
  return error instanceof Error && error.name === TABLE_KIND_MISMATCH_ERROR_NAME;
}

export interface StoreOptions {
  /** OPFS の直下に作る、ストアのディレクトリの名前 */
  readonly directory: string;
  /**
   * ストア全体とテーブルごとの保持期間
   *
   * 保持期間は、テーブルの時間 transform のウィンドウの幅以上でなければならない。時間の
   * 単位はテーブルごとに違うため、この検証はテーブルの登録と復旧のときにエンジンが行う。
   * 省略して開くと、すでに起動したストアの設定を引き継ぐ。新しく起動する場合はドロップ
   * しない。`false` はリテンションなしを明示する。
   */
  readonly retention?: RetentionOptions | false;
}

/**
 * @internal テスト用の内部設定
 *
 * 公開 API には出さない。E2E テストで公開 API にない設定を使うためにだけ使う。
 */
export interface StoreInternalOptions {
  /** 32 バイトの鍵。ワーカーが取り出せない鍵に変換する */
  readonly encryption?: Uint8Array;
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
  /**
   * 起動時の復旧で、置き換え済みのセグメントを削除せずに一覧へ残すかどうか
   *
   * Iceberg のカタログのように、外の索引が過去のスナップショットのファイルを参照する
   * 場合は真にする。省略した場合は偽であり、復旧で削除する。
   */
  readonly keepSupersededSegments?: boolean;
  /**
   * テスト専用: エンジンを起動する実時刻をずらすミリ秒
   *
   * 過去に書いたデータを作るために、E2E テストだけが使う。ストアを起動するときにだけ
   * 効く。配布エントリには含めない。
   */
  readonly initialWallOffsetMs?: number;
  /**
   * Iceberg の設定を表す文字列
   *
   * カタログ名と、期限、保持、統合、自動処理の実効設定を JSON にしたもの。
   * 同じエンジンを共有する接続は、すべて同じ値を使わなければならない。省略した
   * 接続は照合に加えず、最初に設定を持つ接続の値へ束縛する。
   */
  readonly icebergSettings?: string;
  /**
   * Iceberg のカタログの名前
   *
   * 指定した場合は、OPFS のディレクトリが同じカタログに属することを、ストアの排他を
   * 保持している間に確かめてからエンジンを起動する。別のカタログに属するディレクトリは
   * 開けない。省略した場合は、Iceberg を使わない生の接続として開く。
   */
  readonly icebergCatalogName?: string;
  /**
   * ワーカーとの接続が失われてストアを止めるときに呼ばれる関数
   *
   * Iceberg のストアのように、このストアの外側でカタログの読み取りロックを持つ場合に、
   * その解放を依頼する。通常の close() では呼ばない。配布エントリには含めない。
   */
  readonly onTerminate?: () => void;
}

/** 非公開の実装を、このモジュール内の試験用入口から呼ぶ */
let openStoreWithOptions: (options: StoreOptions, internal: StoreInternalOptions) => Promise<Store>;

/** 配布エントリには含めない。リポジトリ内の結合試験でだけ設定を変更する */
export function openConfiguredStore(
  options: StoreOptions,
  internal: StoreInternalOptions = {},
): Promise<Store> {
  return openStoreWithOptions(options, internal);
}

/** テスト専用の内部操作 */
export interface StoreInternalOperations {
  /**
   * ストアの時計を進める
   *
   * 実時間を待たずに、パーティションの切り替えと保持期間によるドロップを進める。配布
   * エントリには含めない。
   */
  readonly advanceClock: (ms: number) => Promise<void>;
  /**
   * テスト専用: 保守用の時計だけを進める
   *
   * エンジンのティックを起こさず、開いているセグメントを確定させずに、保持期間と容量の
   * 判定だけを進める。配布エントリには含めない。
   */
  readonly advanceMaintenanceClock: (ms: number) => Promise<void>;
  /**
   * テスト専用: ワーカーとの接続が失われたときの後始末を再現する
   *
   * 開いているスナップショットの読み取りリースが解放されることを E2E テストで確かめる
   * ためにだけ使う。配布エントリには含めない。
   */
  readonly terminate: () => void;
}

/** ストアごとのテスト専用の内部操作。Iceberg のストアも登録する */
const internalOperationsOf = new WeakMap<object, StoreInternalOperations>();

/**
 * テスト専用の内部操作を返す
 *
 * 配布エントリには含めない。E2E テストで、実時間を待たずに時間を進めるためにだけ使う。
 */
export function storeInternalOperations(store: object): StoreInternalOperations {
  const operations = internalOperationsOf.get(store);
  if (operations === undefined) {
    throw new Error("store has no internal operations");
  }
  return operations;
}

/**
 * テスト専用の内部操作を登録する
 *
 * 配布エントリには含めない。Iceberg のストアのように、別のストアを包むクラスが、包んだ
 * ストアの内部操作をそのまま使えるようにするためにだけ使う。
 */
export function registerStoreInternalOperations(
  store: object,
  operations: StoreInternalOperations,
): void {
  internalOperationsOf.set(store, operations);
}

/** 確定済みのセグメント */
export interface SegmentInfo {
  /** 同じストアを開いている間、セグメントを識別する ID */
  readonly id: string;
  /** ストアのルートからの相対パス。エンジンが作った値をそのまま返す */
  readonly path: string;
  /** セグメントが属するテーブルの名前 */
  readonly table: string;
  /**
   * セグメントが属するパーティションの、時間 transform のウィンドウの開始時刻 (エポックミリ秒)
   *
   * 時間 transform のフィールドを持たないパーティションでは 0 になる。
   */
  readonly partitionStartMs: number;
  /** 時間 transform のコンポーネントを持つパーティションに属するかどうか */
  readonly partitionIsTime: boolean;
  /** パーティションのディレクトリ名。複数フィールドでは `.` で結合した名前である */
  readonly partitionName: string;
  /** パーティションが使う partition spec の ID。spec 0 は 0 である */
  readonly partitionSpecId: number;
  /** Int64 の identity transform のパーティションの値。identity transform では無い場合 undefined */
  readonly partitionIdentity?: bigint;
  /** String の identity transform のパーティションの値。String の identity では無い場合 undefined */
  readonly partitionStringIdentity?: string;
  /** bucket transform のパーティションの値。bucket transform では無い場合 undefined */
  readonly partitionBucket?: number;
  /** void transform のパーティションであれば true */
  readonly partitionVoid?: boolean;
  /** 値 transform のソースが NULL である行のパーティションであれば true */
  readonly partitionNull?: boolean;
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
  /** ドロップしたパーティションの終了時刻。単位はエポックミリ秒 */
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
   * この一覧から得たセグメントをそのまま渡す。元のストアや一覧を閉じた場合、ファイルが
   * すでに削除されている場合は取得できない。一覧を閉じるまでは、コンパクションと
   * リテンションの削除が待つため、取得した File は読める。一覧を閉じた後に削除されると
   * 読めなくなるため、読み終わったら閉じる。
   */
  readonly getFile: (segment: SegmentInfo) => Promise<File>;
  /**
   * 一覧を解放する
   *
   * この一覧が保持している読み取りロックを解放する。閉じた後にファイルを取得したり、
   * 一覧のセグメントを使ったりすると失敗する。
   */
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

/** ストレージの I/O に失敗したことを表す情報 */
export interface StorageFailure {
  /** ブラウザが返したエラーの名前。`QuotaExceededError` などである */
  readonly name: string;
  /** ブラウザが返したエラーのメッセージ */
  readonly message: string;
  /** 対象のパス。特定できない場合は undefined */
  readonly path: string | undefined;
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

/** 旧版の設定の移行先を返す */
function migrationOf(key: string): string {
  if (key === "retentionMaxAgeMs") {
    return "use the retention option: retention.maxAgeMs";
  }
  if (key === "partitionMs") {
    return "use the per-table partition option: partition";
  }
  if (key === "session") {
    return "the session option was removed";
  }
  return "use @shiguredo/ake/api";
}

/**
 * カラム定義の並びが同じかどうかを返す
 *
 * `tableDefinitionOf` はカラム定義と現在の partition spec をまとめた文字列を返すため、
 * 定義が変わった理由がスキーマの変更なのか partition spec の変更なのかは分からない。
 * `Table` を作り直す必要があるのはスキーマが変わった場合だけである。
 */
function isSameFieldDefinitions(
  left: readonly FieldDefinition[],
  right: readonly FieldDefinition[],
): boolean {
  return (
    left.length === right.length &&
    left.every((field, index) => {
      const other = right[index];
      return (
        other !== undefined &&
        field.name === other.name &&
        field.type === other.type &&
        field.nullable === other.nullable
      );
    })
  );
}

/** ワーカーの登録に成功したテーブルと、その定義 */
type RegisteredTable =
  | {
      readonly type: "table";
      readonly definition: string;
      /** 登録しているスキーマのカラム定義 */
      readonly fields: readonly FieldDefinition[];
      readonly fieldIds: TableFieldIds;
      /** 現在の partition spec の指定 */
      readonly partition?: readonly PartitionDefinition[];
      readonly table: Table<Schema>;
    }
  | {
      readonly type: "jsonTable";
      readonly definition: string;
      readonly table: JsonTable;
      readonly fieldIds: TableFieldIds;
    };

/** `Store.table()` で受け付ける、テーブルの登録の指定 */
export interface TableRegistrationOptions {
  readonly defaults?: ColumnDefaults;
  /** パーティションの指定。省略した場合は受け付けた時刻の 1 時間ごとになる */
  readonly partition?: PartitionSpec;
  /**
   * partition spec の履歴。spec ID の昇順に並ぶ
   *
   * 省略した場合は `partition` を spec 0 だけの履歴として扱う。Iceberg のカタログに
   * 記録した履歴を、ストアを開き直すときに渡す。
   */
  readonly partitions?: readonly PartitionSpec[];
  /** 新しい書き込みに使う spec の ID。省略した場合は履歴の最後の spec を使う */
  readonly defaultSpecId?: number;
  /** カタログから復元する ID。未公開のカラムは共有エンジンの ID を使う */
  readonly fieldIds?: TableFieldIds;
}

/**
 * ストア
 *
 * 追記専用のテーブルの集まりである。データは OPFS 上の Parquet ファイルとして保存する。
 * 同じディレクトリを複数のタブから開くと、すべてのタブが 1 つのエンジンを共有する。
 */
export class Store {
  static {
    openStoreWithOptions = (options, internal) => Store.#open(options, internal);
  }

  readonly #port: MessagePort;
  readonly #releaseClientLock: () => void;
  readonly #snapshotLock: string;
  /** 閉じていない Snapshot が保持している読み取りロックの解放関数 */
  readonly #snapshotReleases = new Set<() => Promise<void>>();
  /** ワーカーとの接続が失われたときに、外側のストアへ後始末を依頼する関数 */
  readonly #onTerminate: (() => void) | undefined;
  readonly #batchRows: { rows: number };
  readonly #batchRowsFixed: boolean;
  readonly #tables = new Map<string, RegisteredTable>();
  /** カタログから取り込んだ定義に合わせ直したが、Table が古い定義のままのテーブル */
  readonly #staleTables = new Set<string>();
  readonly #pending = new Map<number, PendingRequest>();
  readonly #flushTimer: ReturnType<typeof setInterval>;
  #nextRequestId = 0;
  #droppedRows = 0;
  #closed = false;
  #closing: Promise<void> | undefined;
  #retention: RetentionOptions | undefined;

  /** 行を保存できずに捨てたときに呼ばれる関数 */
  onDropped: ((dropped: DroppedRows) => void) | undefined;

  /** ストレージの I/O に失敗したときに呼ばれる関数 */
  onStorageError: ((failure: StorageFailure) => void) | undefined;

  /** 期限切れのデータをドロップしたときに呼ばれる関数 */
  onRetentionDrop: ((dropped: RetentionDrop) => void) | undefined;
  /** 期限切れデータのドロップに失敗したときに呼ばれる関数 */
  onRetentionDropFailed: ((failed: RetentionDropFailed) => void) | undefined;
  #startupExpiryCandidates: StartupExpiryCandidates = { partitions: 0, segments: 0, bytes: 0n };

  private constructor(
    worker: SharedWorker,
    releaseClientLock: () => void,
    internal: StoreInternalOptions,
    snapshotLock: string,
  ) {
    this.#port = worker.port;
    this.#releaseClientLock = releaseClientLock;
    this.#snapshotLock = snapshotLock;
    this.#onTerminate = internal.onTerminate;
    this.#batchRows = { rows: internal.batchRows ?? KIBIBYTE };
    this.#batchRowsFixed = internal.batchRows !== undefined;
    worker.port.addEventListener("message", (event: MessageEvent<WorkerResponse>) => {
      this.#handleResponse(event.data);
    });
    worker.port.addEventListener("messageerror", () => {
      this.#terminate(new Error("worker response could not be deserialized"));
    });
    worker.port.start();
    worker.addEventListener("error", (event) => {
      this.#terminate(new Error(`worker failed: ${event.message}`));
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
   * そのエンジンを共有する。起動済みのエンジンと異なるリテンションを明示するとリジェクトする。
   *
   * ブラウザにストレージの永続化も要求する。認められなくても、ストアは開ける。
   */
  static open(options: StoreOptions): Promise<Store> {
    return Store.#open(options, {});
  }

  /** ストアを検証し、ワーカーとの接続を開始する */
  static async #open(options: StoreOptions, internal: StoreInternalOptions): Promise<Store> {
    const { directory, retention: requestedRetention } = options;
    validateName("directory", directory);
    // 旧版の設定は、黙って無視せずに移行先を案内する。無視すると、指定したつもりの
    // 設定が効かないまま書き込みが続くためである
    for (const key of [
      "initialClock",
      "initialWallMs",
      "maxWallJumpMs",
      "retentionMaxAgeMs",
      "partitionMs",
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
    const retention = normalizeRetention(requestedRetention);
    if (internal.persist ?? true) {
      await requestPersistence();
    }

    const clientLock = `${CLIENT_LOCK_PREFIX}${crypto.randomUUID()}`;
    const releaseClientLock = await holdClientLock(clientLock);
    let store: Store | undefined;
    try {
      const worker = connectStoreWorker(directory);
      store = new Store(worker, releaseClientLock, internal, snapshotLockName(directory));
      const opened = await store.#request({
        type: "open",
        protocolVersion: WORKER_PROTOCOL_VERSION,
        directory,
        // 復旧で置き換え済みのセグメントを残すかどうかは、エンジンを起動するときにだけ使う。
        // すでに開いているエンジンには影響しないため、設定の一致の判定には含めない
        keepSupersededSegments: internal.keepSupersededSegments ?? false,
        icebergSettings: internal.icebergSettings,
        icebergCatalogName: internal.icebergCatalogName,
        encryption: internal.encryption,
        // ワーカーは自分のスクリプトの場所しか知らないため、絶対 URL にして渡す
        wasmUrl: new URL(wasmUrl, import.meta.url).href,
        tickIntervalMs: internal.tickIntervalMs ?? SECOND_MS,
        initialWallOffsetMs: internal.initialWallOffsetMs ?? 0,
        clientLock,
        retention: requestedRetention === undefined ? undefined : (retention ?? false),
        options: {
          rowGroupTargetBytes: internal.rowGroupTargetBytes ?? 256 * KIBIBYTE,
          rowGroupIntervalMs: internal.rowGroupIntervalMs ?? 5 * SECOND_MS,
          segmentMaxBytes: internal.segmentMaxBytes ?? 32 * MEBIBYTE,
          segmentIntervalMs: internal.segmentIntervalMs ?? 5 * SECOND_MS,
          maxPendingIoBytes: internal.maxPendingIoBytes ?? 16 * MEBIBYTE,
          compactionMinSegments: internal.compactionMinSegments ?? 12,
          compression: internal.compression ?? "zstd",
          statistics: internal.statistics ?? true,
        },
      });
      if (opened?.kind !== "opened" || opened.protocolVersion !== WORKER_PROTOCOL_VERSION) {
        throw new Error("incompatible store worker: reload the application with matching assets");
      }
      const openedStore = store;
      openedStore.#startupExpiryCandidates = Object.freeze(opened.startupExpiryCandidates);
      internalOperationsOf.set(openedStore, {
        advanceClock: async (ms) => {
          const value = await openedStore.#request({ type: "advanceClock", ms });
          if (value.kind !== "done") {
            throw new Error(`unexpected response: expected done, actual=${value.kind}`);
          }
          openedStore.#ensureOpen();
        },
        advanceMaintenanceClock: async (ms) => {
          const value = await openedStore.#request({ type: "advanceMaintenanceClock", ms });
          if (value.kind !== "done") {
            throw new Error(`unexpected response: expected done, actual=${value.kind}`);
          }
          openedStore.#ensureOpen();
        },
        // テスト専用: ワーカーとの接続が失われた場合を再現する
        terminate: () => {
          openedStore.#terminate();
        },
      });
      if (opened.retention !== undefined) {
        if (opened.retention.tableMaxAgeMs !== undefined) {
          Object.freeze(opened.retention.tableMaxAgeMs);
        }
        store.#retention = Object.freeze(opened.retention);
      }
      store.#ensureOpen();
      return store;
    } catch (error) {
      if (store === undefined) {
        releaseClientLock();
      } else {
        store.#terminate();
      }
      throw error;
    }
  }

  /**
   * ストアを破棄する
   *
   * ストアのディレクトリと、その中のすべてのファイルを削除する。ストアを開いている
   * タブやワーカーがある場合は削除せずにリジェクトする。
   */
  static destroy(directory: string): Promise<void> {
    return OpfsStorage.destroy(directory);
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
   * このエンジンの起動時に期限切れに見えたデータの概要
   *
   * パーティションの終了時刻はテーブルの partition spec から決まるため、テーブルを登録する
   * たびに、そのテーブルの分が加わる。起動後のドロップでは更新しない。
   */
  get startupExpiryCandidates(): StartupExpiryCandidates {
    return this.#startupExpiryCandidates;
  }

  /**
   * エンジンが実際に使っているリテンションの設定
   *
   * 指定していない場合は undefined。2 つ目のタブが指定を省略した場合は、先に開いた
   * タブの値になる。
   */
  get retention(): RetentionOptions | undefined {
    return this.#retention;
  }

  /**
   * テーブルを取得する
   *
   * テーブルの登録が成功してから解決する。同じエンジンですでに登録されている場合は、
   * カラムの順序とテーブルの種別を含めて定義が一致するときだけ取得できる。
   */
  async table<const TableSchema extends Schema>(
    name: string,
    schema: TableSchema,
    options: TableRegistrationOptions = {},
  ): Promise<Table<TableSchema>> {
    const registered = await this.tableWithRegistration(name, schema, options);
    return registered.table;
  }

  /**
   * テーブルを取得し、共有エンジンの登録を広げたかどうかと、拡張時の既定値を返す
   *
   * `table()` と同じ登録を行う。このタブの登録もカタログのレコードも無い初回の登録でも、
   * 別のタブが同じテーブルを旧スキーマで登録していれば、ワーカーはエンジンのスキーマを
   * 広げ、旧スキーマの未公開セグメントを確定させる。別のタブがすでに広げたときも、
   * このタブが先に commit する場合は、その既定値で旧セグメントを書き直す必要がある。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async tableWithRegistration<const TableSchema extends Schema>(
    name: string,
    schema: TableSchema,
    options: TableRegistrationOptions = {},
  ): Promise<{
    readonly table: Table<TableSchema>;
    readonly extended: boolean;
    readonly extensionDefaults: ColumnDefaults | undefined;
  }> {
    this.#ensureOpen();
    validateName("table name", name);
    const fields = fieldsOf(schema);
    const defaults = defaultsOf(fields, options.defaults);
    ensureRewritableDefaults(fields, defaults);
    const existing = this.#tables.get(name);
    // 履歴が指定された場合は、現在の spec を履歴から決める。指定が無ければ、現在の
    // パーティションの指定を spec 1 つだけの履歴として扱う
    const history =
      options.partitions === undefined
        ? partitionHistoryOf(options.partition)
        : normalizePartitionHistory(options.partitions, options.defaultSpecId);
    const currentPartition = currentPartitionOf(history);
    const request = {
      type: "createTable",
      name,
      fields,
      ...(options.fieldIds === undefined ? {} : { fieldIds: options.fieldIds }),
      defaults,
      partition: currentPartition,
      ...(options.partitions === undefined
        ? {}
        : { partitions: history.specs, defaultSpecId: history.currentSpecId }),
    } as const;
    const definition = tableDefinitionOf(request);
    if (existing !== undefined) {
      // 同じ名前を別の種別のテーブルとして取得しようとしている場合は、定義の衝突とは
      // 区別して、呼び出し側が判別できるエラーにする
      if (existing.type !== "table") {
        throw tableKindMismatchError(name);
      }
      if (
        options.fieldIds !== undefined &&
        !compatibleFieldIds(existing.fieldIds, options.fieldIds)
      ) {
        throw tableDefinitionConflict(name);
      }
      if (existing.definition === definition) {
        // このタブの定義が変わっていなくても、別のタブが共有エンジンのスキーマや
        // partition spec を変えている場合がある。stale の有無にかかわらず、同じ定義でも
        // ワーカーへ問い合わせ、共有エンジンの現在の登録と照合してから Table を返す
        const stale = this.#staleTables.has(name);
        const { extended, extensionDefaults } = await this.#registerTable(request);
        if (!stale) {
          return { table: existing.table, extended, extensionDefaults };
        }
        this.#staleTables.delete(name);
        // カタログから取り込んだスキーマや spec に合わせ直したテーブルは、Table だけが
        // 古い定義のままである。呼び出し側が渡した既定値で作り直す
        const refreshed = new Table<TableSchema>(
          name,
          fields,
          defaults,
          () => this.#batchRows.rows,
          (...arguments_) => {
            this.#append(...arguments_);
          },
          () => {
            this.#ensureOpen();
          },
        );
        this.#replaceTable(name, {
          type: "table",
          definition,
          fields,
          fieldIds: existing.fieldIds,
          partition: currentPartition,
          table: refreshed,
        });
        this.#updateBatchRows();
        return { table: refreshed, extended: false, extensionDefaults: undefined };
      }
      // 末尾へのカラム追加は、ワーカーがエンジンのスキーマを広げる
      if (!fieldsExtend(existing.fields, fields)) {
        throw tableDefinitionConflict(name);
      }
      // 既存の行を埋める必要があるため、NULL を許容しない追加カラムには既定値が要る
      const missing = missingDefaultsOf(existing.fields, fields, (column) =>
        hasDefaultValue(defaults, column),
      );
      if (missing.length > 0) {
        throw new RangeError(
          `default value is required for a non-nullable added column: table=${name}, columns=${missing.join(",")}`,
        );
      }
      // スキーマを広げる前に、旧スキーマの未送信の行をワーカーへ送る。ワーカーは
      // 登録の依頼を受けた時点でエンジンのスキーマを広げるため、この後に旧スキーマの
      // 行を送るとカラム数が合わずに拒否され、onDropped で捨てられる。docs/API.md の
      // とおりカラム追加前の行は既定値で埋めるため、先に確定したセグメントにしてから
      // スキーマを広げる。既定値の補完は、その後の commit の #rewriteUnpublishedSegments
      // (高レベル API) が行う
      existing.table.flush();
      const { extended, extensionDefaults, fieldIds } = await this.#registerTable(request);
      const table = new Table<TableSchema>(
        name,
        fields,
        defaults,
        () => this.#batchRows.rows,
        (...arguments_) => {
          this.#append(...arguments_);
        },
        () => {
          this.#ensureOpen();
        },
      );
      this.#replaceTable(name, {
        type: "table",
        definition,
        fields,
        fieldIds,
        partition: currentPartition,
        table,
      });
      this.#staleTables.delete(name);
      this.#updateBatchRows();
      return { table, extended, extensionDefaults };
    }
    const { extended, extensionDefaults, fieldIds } = await this.#registerTable(request);
    // 同じ定義で同時に登録を求めた呼び出しが先に解決した場合は、同じバッファを使う
    const registered = this.#tables.get(name);
    if (registered?.type === "table" && registered.definition === definition) {
      return { table: registered.table, extended, extensionDefaults };
    }
    const table = new Table<TableSchema>(
      name,
      fields,
      defaults,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#append(...arguments_);
      },
      () => {
        this.#ensureOpen();
      },
    );
    this.#replaceTable(name, {
      type: "table",
      definition,
      fields,
      fieldIds,
      partition: currentPartition,
      table,
    });
    this.#staleTables.delete(name);
    this.#updateBatchRows();
    return { table, extended, extensionDefaults };
  }

  /**
   * テーブルの登録を、カタログから取り込んだスキーマと partition spec の履歴に合わせ直す
   *
   * エンジンはタブ間で共有される。別のタブがスキーマや spec を変えて公開すると、エンジンと
   * ワーカーの登録は新しいが、このタブの登録は古い。古い定義のままにすると、同じ定義で
   * `table()` を呼び直したときに `tableDefinitionConflict` になる。エンジンとワーカーの
   * 登録はすでに新しいため、ワーカーへは依頼せず、このタブの登録だけを合わせ直す。
   *
   * spec の履歴だけが伸びて現在の spec が変わらない場合、テーブルの定義
   * ([`tableDefinitionOf`]) も変わらないため、登録も `Table` もそのままにする。`Table` を
   * 作り直すと、メインスレッドに溜まっていた未送信の行が `#flushTables` の対象から外れ、
   * 黙って失われる。
   *
   * スキーマが広がった場合は、呼び出し側が渡す既定値で `Table` を作り直す必要がある。
   * ここでは古い `Table` を残し、次の `table()` で作り直す対象として記録する。古い
   * `Table` の未送信の行は、置き換える前に flush する。新しいスキーマと食い違う行は
   * ワーカーが拒否し、`onDropped` で通知される。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  synchronizeTable(
    name: string,
    fields: readonly FieldDefinition[],
    partitions: readonly (readonly PartitionDefinition[])[],
    defaultSpecId: number,
    fieldIds: TableFieldIds,
  ): void {
    this.#ensureOpen();
    const existing = this.#tables.get(name);
    if (existing === undefined || existing.type !== "table") {
      return;
    }
    const partition = partitions[defaultSpecId];
    if (partition === undefined) {
      throw new RangeError(
        `invalid partition spec id: table=${name}, specId=${defaultSpecId}, history=${partitions.length}`,
      );
    }
    if (
      fieldIds.fields.length !== fields.length ||
      !compatibleFieldIds(existing.fieldIds, fieldIds)
    ) {
      throw tableDefinitionConflict(name);
    }
    const definition = tableDefinitionOf({
      type: "createTable",
      name,
      fields,
      partition,
      partitions,
      defaultSpecId,
    });
    // spec の履歴だけが伸びて現在の spec が変わらない場合、定義も Table も変わらない。
    // 登録を置き換える必要はない
    if (definition === existing.definition) {
      return;
    }
    this.#tables.set(name, {
      type: "table",
      definition,
      fields,
      fieldIds,
      partition,
      table: existing.table,
    });
    // 定義が変わった理由が spec の変更だけなら、Table はそのまま使える。Table は
    // partition spec を持たず、ワーカーの現在の spec を使うためである
    if (!isSameFieldDefinitions(existing.fields, fields)) {
      this.#staleTables.add(name);
    }
  }

  /** テーブルの登録を置き換える。置き換える Table に溜まっている行は、先にワーカーへ送る */
  #replaceTable(
    name: string,
    registered: Extract<RegisteredTable, { readonly type: "table" }>,
  ): void {
    const existing = this.#tables.get(name);
    if (existing?.type === "table" && existing.table !== registered.table) {
      // 置き換えた Table は `#flushTables` の対象から外れるため、未送信の行をここで送る。
      // このタブがスキーマを広げる経路では、スキーマを広げる前に flush 済みである。
      // 別のタブが広げたスキーマを取り込んだ経路では、エンジンのスキーマが先に広がって
      // いるため、旧スキーマの行をワーカーが拒否し、onDropped で通知する。黙って失うより、
      // 捨てたことを利用者へ知らせる
      existing.table.flush();
    }
    this.#tables.set(name, registered);
  }

  /**
   * テーブルの partition spec を変更する
   *
   * 履歴に同じ spec が無ければ末尾へ追加し、あればその spec へ切り替えて、現在の
   * spec の ID を返す。以降の行の追加は現在の spec で行う。開いているセグメントは
   * 先に確定する。既存のデータファイルは、作成時の spec のまま読める。
   *
   * 存在しないテーブルを指定した場合と、パーティションの指定が正しくない場合は例外を
   * 投げる。
   */
  async alterPartition(name: string, partition: PartitionSpec): Promise<number> {
    this.#ensureOpen();
    const existing = this.#tables.get(name);
    if (existing === undefined || existing.type !== "table") {
      throw new RangeError(`unknown table: name=${name}`);
    }
    const current = normalizePartition(partition);
    validatePartition(current, existing.fields);
    const value = await this.#request({
      type: "alterPartition",
      name,
      partition: current,
    });
    if (value.kind !== "alteredPartition") {
      throw new Error(`unexpected response: expected alteredPartition, actual=${value.kind}`);
    }
    this.#ensureOpen();
    this.#tables.set(name, {
      type: "table",
      definition: tableDefinitionOf({
        type: "createTable",
        name,
        fields: existing.fields,
        partition: current,
      }),
      fields: existing.fields,
      fieldIds: existing.fieldIds,
      partition: current,
      table: existing.table,
    });
    return value.specId;
  }

  /**
   * テーブルの partition spec の履歴と、現在の spec ID を返す
   *
   * エンジンはタブ間で共有されるため、カタログを更新する側は、spec を変更する前に
   * エンジンの履歴と、自分が記録している履歴を照合する。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async partitionSpecs(name: string): Promise<PartitionHistory> {
    this.#ensureOpen();
    const value = await this.#request({ type: "partitionSpecs", name });
    if (value.kind !== "partitionSpecs") {
      throw new Error(`unexpected response: expected partitionSpecs, actual=${value.kind}`);
    }
    return { specs: value.specs, currentSpecId: value.currentSpecId };
  }

  /** 登録と同じ応答で受け取った ID を返す。別のタブの後続の変更は混ぜない */
  fieldIdsOf(name: string): TableFieldIds {
    this.#ensureOpen();
    const table = this.#tables.get(name);
    if (table === undefined) {
      throw new Error(`table is not registered: table=${name}`);
    }
    return table.fieldIds;
  }

  /**
   * 共有ワーカーの登録種別、別のタブがスキーマを広げたときの既定値、現在の field ID を読む
   *
   * このタブがまだ登録していないテーブルでも、別のタブが同じ共有エンジンへ登録して
   * いれば、その種別と既定値、field ID を返す。登録が無ければすべて undefined である。登録も
   * エンジンの変更も行わない。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async inspectTableRegistration(name: string): Promise<{
    readonly tableType: "createTable" | "createJsonTable" | undefined;
    readonly extensionDefaults: ColumnDefaults | undefined;
    readonly fieldIds: TableFieldIds | undefined;
  }> {
    this.#ensureOpen();
    validateName("table name", name);
    const value = await this.#request({ type: "inspectTable", name });
    if (value.kind !== "inspectedTable") {
      throw new Error(`unexpected response: expected inspectedTable, actual=${value.kind}`);
    }
    return {
      tableType: value.tableType,
      extensionDefaults: value.extensionDefaults,
      fieldIds: value.fieldIds,
    };
  }

  /**
   * JSON のテキストを行として取り込むテーブルを取得する
   *
   * JSON のテキスト 1 件が 1 行になる。テキストの全体が VARIANT のカラムに入り、
   * `schema.columns` で指定したキーの値が、型付きのカラムにも入る。
   * `options.partition` には時間 transform だけを指定でき、省略した場合は `hour` になる。
   *
   * テーブルの登録が成功してから解決する。同じエンジンですでに登録されている場合は、
   * カラムの順序とテーブルの種別を含めて定義が一致するときだけ取得できる。
   */
  async jsonTable(
    name: string,
    schema: JsonSchema,
    options: {
      readonly partition?: PartitionSpec;
      /** カタログに記録済みの型付きカラム、payload、合成カラムの ID */
      readonly fieldIds?: TableFieldIds;
    } = {},
  ): Promise<JsonTable> {
    this.#ensureOpen();
    validateName("table name", name);
    const columns = jsonColumnsOf(schema);
    const shredded = jsonShreddedKeysOf(schema, columns);
    const partition = normalizePartition(options.partition);
    const request = {
      type: "createJsonTable",
      name,
      columns,
      payload: schema.payload,
      shredded,
      ...(options.fieldIds === undefined ? {} : { fieldIds: options.fieldIds }),
      partition,
    } as const;
    const definition = tableDefinitionOf(request);
    const existing = this.#registeredTable(name, definition, "jsonTable");
    if (existing !== undefined) {
      if (
        options.fieldIds !== undefined &&
        !compatibleFieldIds(existing.fieldIds, options.fieldIds)
      ) {
        throw tableDefinitionConflict(name);
      }
      return existing.table;
    }
    const { fieldIds } = await this.#registerTable(request);
    const registered = this.#registeredTable(name, definition, "jsonTable");
    if (registered !== undefined) {
      return registered.table;
    }
    const table = new JsonTable(
      name,
      () => this.#batchRows.rows,
      (...arguments_) => {
        this.#appendJson(...arguments_);
      },
      () => {
        this.#ensureOpen();
      },
    );
    this.#tables.set(name, { type: "jsonTable", definition, table, fieldIds });
    this.#updateBatchRows();
    return table;
  }

  /**
   * すでに取得したテーブルでも、別の種別や異なる定義で使わせない
   *
   * 種別が違う場合は、スキーマや partition spec の不一致とは区別できるエラーにする。
   * 種別ごとに戻り値の型を絞り込み、呼び出し側が種別を確かめ直さなくて済むようにする。
   */
  #registeredTable(
    name: string,
    definition: string,
    kind: "table",
  ): Extract<RegisteredTable, { readonly type: "table" }> | undefined;
  #registeredTable(
    name: string,
    definition: string,
    kind: "jsonTable",
  ): Extract<RegisteredTable, { readonly type: "jsonTable" }> | undefined;
  #registeredTable(
    name: string,
    definition: string,
    kind: RegisteredTable["type"],
  ): RegisteredTable | undefined {
    const existing = this.#tables.get(name);
    if (existing === undefined) {
      return undefined;
    }
    if (existing.type !== kind) {
      throw tableKindMismatchError(name);
    }
    if (existing.definition !== definition) {
      throw tableDefinitionConflict(name);
    }
    return existing;
  }

  /** ワーカーの登録が成功し、ストアもまだ有効なことを確認する */
  async #registerTable(
    request: Extract<RequestBody, { type: "createTable" | "createJsonTable" }>,
  ): Promise<Extract<ResultValue, { kind: "registered" }>> {
    const result = await this.#request(request);
    if (result.kind !== "registered") {
      throw new Error(`unexpected response: expected registered, actual=${result.kind}`);
    }
    // テーブルの spec が分かったため、期限切れに見えるパーティションの概要を更新する
    this.#startupExpiryCandidates = Object.freeze(result.startupExpiryCandidates);
    this.#ensureOpen();
    return result;
  }

  /**
   * これまでに追加した行をすべて確定済みのセグメントとして公開する
   *
   * 対象の行がすべて一度同期され、公開されると解決する。公開後のドロップは妨げない。
   */
  async commit(): Promise<void> {
    this.#ensureOpen();
    this.#flushTables();
    await this.#request({ type: "commit" });
  }

  /**
   * 小さなセグメントをまとめて書き直す。重なった依頼は同じ処理を待ち、同じ結果を受け取る
   *
   * 同じテーブルにあり、連番が隣り合う確定済みのセグメントを、
   * 1 つのセグメントへ書き直す。まとめられるセグメントがなくなると解決する。
   * 行は失われず、内容も変わらない。書き直したセグメントのファイル名は、まとめた連番の
   * 範囲になる (`000003-000010.parquet`)。
   *
   * 置き換えた元のセグメントは削除される。`snapshot()` を閉じるまでは、その一覧が
   * 保持している読み取りロックにより削除が待たされる。読み終わったら一覧を閉じること。
   * 閉じた後に古い File を読むと失敗する。
   *
   * リテンションで期限切れになった入力はドロップの対象とし、残りをまとめる。I/O の失敗で
   * 処理を続けられない場合はリジェクトする。
   */
  async compact(): Promise<CompactionResult> {
    this.#ensureOpen();
    const value = await this.#request({ type: "compact" });
    if (value.kind !== "compacted") {
      throw new Error(`unexpected response: expected compacted, actual=${value.kind}`);
    }
    return value.result;
  }

  /**
   * 入力を残したまま、小さなセグメントをまとめて書き直す
   *
   * 出力を確定済みの一覧へ追加し、元のセグメントも一覧に残す。Iceberg のカタログを
   * 切り替えた後で finalize を呼び、元のセグメントを削除する。
   *
   * `lineage` を渡した場合は、渡した来歴を持つセグメントだけを候補にする。行 ID を
   * 引き継ぐ来歴が分からないセグメントは書き直さない。呼び出し側は、書き直してよい
   * セグメントすべての来歴を渡すこと。
   */
  async rewrite(
    tables?: readonly string[],
    lineage?: Readonly<Record<string, readonly [string, string]>>,
    minSegments?: number,
  ): Promise<CompactionResult> {
    this.#ensureOpen();
    const value = await this.#request({
      type: "rewrite",
      ...(tables === undefined ? {} : { tables }),
      ...(lineage === undefined ? {} : { lineage }),
      ...(minSegments === undefined ? {} : { minSegments }),
    });
    if (value.kind !== "compacted") {
      throw new Error(`unexpected response: expected compacted, actual=${value.kind}`);
    }
    return value.result;
  }

  /**
   * 指定したセグメントを、指定したスキーマで書き直す
   *
   * スキーマは末尾へのカラム追加でなければならない。元のセグメントは、カタログを
   * 新しいスナップショットへ切り替えた後に finalize で削除する。
   *
   * `lineage` を省略した場合は行リネージを引き継がない。まだカタログへ公開していない
   * セグメントは行 ID を持たないため、書き直すときは省略する。
   */
  async rewriteSegments(
    table: string,
    paths: readonly string[],
    fields: readonly FieldDefinition[],
    defaults: ColumnDefaults,
    lineage?: Readonly<Record<string, readonly [string, string]>>,
  ): Promise<CompactionResult> {
    this.#ensureOpen();
    const wireFields = resolvedFieldsOf(fields, this.fieldIdsOf(table));
    const value = await this.#request({
      type: "rewriteSegments",
      table,
      paths,
      fields: wireFields,
      defaults: wireDefaultsOf(fields, defaults),
      ...(lineage === undefined ? {} : { lineage }),
    });
    if (value.kind !== "compacted") {
      throw new Error(`unexpected response: expected compacted, actual=${value.kind}`);
    }
    return value.result;
  }

  /**
   * rewrite が残した元のセグメントを、確定済みの一覧から外す
   *
   * Iceberg の新しいスナップショットを公開した後で呼ぶ。削除は読み取りリースが
   * 解放されるまで待たされる。
   */
  async finalize(paths: readonly string[]): Promise<number> {
    this.#ensureOpen();
    const value = await this.#request({ type: "finalize", paths });
    if (value.kind !== "finalized") {
      throw new Error(`unexpected response: expected finalized, actual=${value.kind}`);
    }
    return value.removed;
  }

  /**
   * 指定したセグメントを確定済みの一覧から外す。ファイルは削除しない
   *
   * 期限切れにした Iceberg のスナップショットのファイルを、次の GC で削除できるようにする。
   */
  async removeSealed(paths: readonly string[]): Promise<number> {
    this.#ensureOpen();
    const value = await this.#request({ type: "removeSealed", paths });
    if (value.kind !== "removedSealed") {
      throw new Error(`unexpected response: expected removedSealed, actual=${value.kind}`);
    }
    return value.removed;
  }

  /**
   * メンテナンスで使う時計の値を取得する
   *
   * エンジンを起動したときと同じ起点の時計である。`wallMs` は起点の実時刻、`elapsedMs` は
   * 起点から経過した単調時計のミリ秒である。Iceberg のスナップショットを期限切れにするかの
   * 判定に、エンジンがデータへ付ける時刻と同じ基準を使うために使う。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async maintenanceClock(): Promise<MaintenanceClock> {
    this.#ensureOpen();
    const value = await this.#request({ type: "maintenanceClock" });
    if (value.kind !== "maintenanceClock") {
      throw new Error(`unexpected response: expected maintenanceClock, actual=${value.kind}`);
    }
    return value.clock;
  }

  /**
   * 参照されなくなったセグメントを、確定済みの一覧から外して削除する
   *
   * 送信したパスのうち、削除できたものを返す。削除するファイルが存在しない場合は成功と
   * して扱う。読み取り中の一覧がある間は削除せずに空の配列を返すが、一覧から外すのは
   * 読み取り中の一覧があるかどうかによらない。削除できなかったパスは返さないため、
   * 呼び出し側は次の保守で再試行する。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async reclaimFiles(paths: readonly string[]): Promise<readonly string[]> {
    this.#ensureOpen();
    // 一覧から外す対象も削除する対象もない場合は、ワーカーとの往復を省く
    if (paths.length === 0) {
      return [];
    }
    const value = await this.#request({ type: "reclaimFiles", paths });
    if (value.kind !== "reclaimed") {
      throw new Error(`unexpected response: expected reclaimed, actual=${value.kind}`);
    }
    return value.paths;
  }

  /**
   * 確定済みの一覧に属さないファイルを削除する
   *
   * Puffin など、エンジンが管理しないファイルを回収するために使う。読み取り中の
   * 一覧がある場合は削除せず、削除できたパスだけを返す。
   *
   * @internal 高レベル API の実装でだけ使う
   */
  async deleteFiles(paths: readonly string[]): Promise<readonly string[]> {
    this.#ensureOpen();
    if (paths.length === 0) {
      return [];
    }
    const value = await this.#request({ type: "deleteFiles", paths });
    if (value.kind !== "reclaimed") {
      throw new Error(`unexpected response: expected reclaimed, actual=${value.kind}`);
    }
    return value.paths;
  }

  /** 確定済みのセグメントの一覧を取得する */
  snapshot(decrypt = false): Promise<Snapshot> {
    return this.#snapshot(true, decrypt);
  }

  /**
   * 読み取りリースを取らずに、現在の確定済みセグメントの一覧を取得する
   *
   * @internal カタログの切り替え中に、既に保持している読み取りリースの範囲で使う
   */
  snapshotWithoutLease(): Promise<Snapshot> {
    return this.#snapshot(false, false);
  }

  /** 確定済みのセグメントの一覧を取得する。lease が true の場合は読み取りロックを取る */
  async #snapshot(lease: boolean, decrypt: boolean): Promise<Snapshot> {
    this.#ensureOpen();
    // 一覧を取得する前に読み取りロックを取る。取得中にコンパクションがファイルを
    // 削除しないようにするためである
    const release = lease ? await acquireReadLock(this.#snapshotLock) : undefined;
    if (release !== undefined) {
      this.#snapshotReleases.add(release);
    }
    try {
      const value = await this.#request({ type: "snapshot" });
      this.#ensureOpen();
      if (value.kind !== "snapshot") {
        throw new Error(`unexpected response: expected snapshot, actual=${value.kind}`);
      }
      // この一覧を通して得たセグメントだけにファイルの取得を許可する。
      const paths = new Map<SegmentInfo, string>();
      let closed = false;
      const ensureOpen = (): void => {
        this.#ensureOpen();
        if (closed) {
          throw new Error("snapshot is closed");
        }
      };
      const segments: SegmentInfo[] = value.segments.map((segment) => {
        // 値 transform のパーティションは、開始時刻ではなく transform の結果で区別する
        const partition = segmentPartitionKey(segment);
        const info: SegmentInfo = {
          id: `${segment.table}/${partition}/${segment.sequence}-${segment.lastSequence}`,
          path: segment.path,
          table: segment.table,
          partitionStartMs: segment.partitionStartMs,
          partitionIsTime: segment.partitionIsTime,
          partitionName: segment.partitionName,
          partitionSpecId: segment.partitionSpecId,
          sequence: segment.sequence,
          lastSequence: segment.lastSequence,
          bytes: segment.bytes,
          rows: segment.rows,
        };
        if (segment.partitionIdentity !== undefined) {
          Object.assign(info, { partitionIdentity: segment.partitionIdentity });
        }
        if (segment.partitionStringIdentity !== undefined) {
          Object.assign(info, { partitionStringIdentity: segment.partitionStringIdentity });
        }
        if (segment.partitionBucket !== undefined) {
          Object.assign(info, { partitionBucket: segment.partitionBucket });
        }
        if (segment.partitionVoid !== undefined) {
          Object.assign(info, { partitionVoid: segment.partitionVoid });
        }
        if (segment.partitionNull !== undefined) {
          Object.assign(info, { partitionNull: segment.partitionNull });
        }
        paths.set(info, segment.path);
        return info;
      });
      return {
        segments,
        getFile: async (segment: SegmentInfo): Promise<File> => {
          ensureOpen();
          const path = paths.get(segment);
          if (path === undefined) {
            throw new Error(`unknown segment: id=${JSON.stringify(segment.id)}`);
          }
          // ディレクトリ名を再解決せず、元のストアを所有するワーカーに取得を依頼する
          const reply = await this.#request({ type: "getFile", path, decrypt });
          ensureOpen();
          if (reply.kind !== "file") {
            throw new Error(`unexpected response: expected file, actual=${reply.kind}`);
          }
          return reply.file;
        },
        close: async (): Promise<void> => {
          if (closed) {
            return;
          }
          closed = true;
          paths.clear();
          if (release !== undefined) {
            this.#snapshotReleases.delete(release);
            await release();
          }
        },
      };
    } catch (error) {
      if (release !== undefined) {
        this.#snapshotReleases.delete(release);
        await release();
      }
      throw error;
    }
  }

  /**
   * ストアを閉じる
   *
   * 追加した行のうちコミットしていないものは、保存される保証がない。同じストアを開いている
   * タブがほかになければ、エンジンが止まり、保存されない。
   */
  close(): Promise<void> {
    if (this.#closing !== undefined) {
      return this.#closing;
    }
    if (this.#closed) {
      return Promise.resolve();
    }
    clearInterval(this.#flushTimer);
    this.#closing = this.#close();
    return this.#closing;
  }

  /** ワーカーがこのタブを切り離すまで待つ */
  async #close(): Promise<void> {
    // 閉じていない一覧の読み取りロックを解放する。一覧を閉じ忘れたままストアを閉じても、
    // ほかのタブのコンパクションとリテンションを妨げないようにする
    await this.#releaseSnapshotLeases();
    try {
      await this.#request({ type: "close" });
    } finally {
      // 通常の close では、外側のストア自身が後始末をする
      this.#terminate(new Error("store is closed"), false);
    }
  }

  /** 閉じていない一覧が保持している読み取りリースをすべて解放する */
  async #releaseSnapshotLeases(): Promise<void> {
    const releases = [...this.#snapshotReleases];
    this.#snapshotReleases.clear();
    await Promise.allSettled(releases.map((release) => release()));
  }

  /** ワーカーとの接続とタイマーを止め、以降の操作を受け付けないようにする */
  #terminate(error: Error = new Error("store is closed"), notify = true): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    clearInterval(this.#flushTimer);
    this.#port.close();
    this.#tables.clear();
    // 閉じていない一覧が保持する読み取りリースを解放する。残したままにすると、
    // このタブが生きている間、別のタブのコンパクションと削除が待ち続ける
    void this.#releaseSnapshotLeases();
    // 外側のストアがカタログの読み取りロックを持っている場合は、その解放も依頼する。
    // 通常の close() では、外側のストア自身が後始末をするため呼ばない
    if (notify) {
      try {
        this.#onTerminate?.();
      } catch {
        // 通知の失敗で、ほかのリソースの後始末を止めない
      }
    }
    // ワーカーは、このロックが解放されたことで、タブがいなくなったことを知る
    this.#releaseClientLock();
    this.#failAll(error);
  }

  /** テーブルが 1 つだけなら、行を多めにまとめる */
  #updateBatchRows(): void {
    if (this.#batchRowsFixed) {
      return;
    }
    this.#batchRows.rows = this.#tables.size === 1 ? SINGLE_TABLE_BATCH_ROWS : KIBIBYTE;
  }

  /** 閉じた後の操作であれば例外を投げる */
  #ensureOpen(): void {
    if (this.#closed || this.#closing !== undefined) {
      throw new Error("store is closed");
    }
  }

  /** すべてのテーブルについて、メインスレッドに溜まっている行をワーカーへ送る */
  #flushTables(): void {
    for (const { table } of this.#tables.values()) {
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
    try {
      this.#port.postMessage(request);
    } catch (error) {
      this.#pending.delete(id);
      reject(error);
    }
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
    if (response.type === "storageError") {
      try {
        this.onStorageError?.({
          name: response.name,
          message: response.message,
          path: response.path,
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
    } else if (response.code === "retentionConflict") {
      pending.reject(retentionConflictError(response.message));
    } else if (response.code === "schemaMismatch") {
      pending.reject(schemaMismatchError(response.message));
    } else if (response.code === "partitionSpecMismatch") {
      pending.reject(partitionSpecMismatchError(response.message));
    } else if (response.code === "tableKindMismatch") {
      pending.reject(storeTableKindMismatchError(response.message));
    } else if (response.code === "encryption") {
      pending.reject(new StoreEncryptionError(response.message));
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

// ake-wasm が wasm-bindgen で公開するクラスと関数を、@shiguredo/ake の型で包む。
//
// 境界のコードと型定義 (src/wasm/) は ake-wasm から生成される。種別を表す値は生成された
// 列挙型を参照し、このファイルでは定義し直さない。

import type { JsonColumnDefinition, JsonValueType } from "./json_types.ts";
import { normalizePartition, partitionTransformOf } from "./partition.ts";
import type { PartitionHistory } from "./partition.ts";
import { normalizeRetention } from "./retention.ts";
import type { RetentionOptions } from "./retention.ts";
import { hasDefaultValue, isValidFieldId } from "./schema.ts";
import type {
  ColumnData,
  FieldDefinition,
  ResolvedFieldDefinition,
  PartitionDefinition,
  PartitionSpec,
  TableFieldIds,
  ValueType,
} from "./schema.ts";
import init, {
  ActionKind,
  AppendOutcome,
  ColumnType,
  CompressionCodec,
  Engine,
  JsonColumnType,
  NotificationKind,
  panic_message as panicMessage,
  panicked,
} from "./wasm/ake_wasm.js";

/** UTF-16 の 1 コード単位を UTF-8 にしたときの最大のバイト数 */
const UTF8_MAX_BYTES_PER_UNIT = 3;

/** データ型に対応する、ake-wasm の列挙型の値 */
const COLUMN_TYPES: Readonly<Record<ValueType, ColumnType>> = {
  boolean: ColumnType.Boolean,
  int32: ColumnType.Int32,
  int64: ColumnType.Int64,
  timestamp: ColumnType.Timestamp,
  date: ColumnType.Date,
  time: ColumnType.Time,
  float32: ColumnType.Float32,
  float64: ColumnType.Float64,
  binary: ColumnType.Binary,
  string: ColumnType.String,
};

/** JSON の値を写す先のデータ型に対応する、ake-wasm の列挙型の値 */
const JSON_COLUMN_TYPES: Readonly<Record<JsonValueType, JsonColumnType>> = {
  boolean: JsonColumnType.Boolean,
  int64: JsonColumnType.Int64,
  float64: JsonColumnType.Float64,
  string: JsonColumnType.String,
  timestampRfc3339: JsonColumnType.TimestampRfc3339,
  timestampUnixSeconds: JsonColumnType.TimestampUnixSeconds,
  timestampUnixMilliseconds: JsonColumnType.TimestampUnixMillis,
};

/** 圧縮方式に対応する、ake-wasm の列挙型の値 */
const COMPRESSION_CODECS: Readonly<Record<Compression, CompressionCodec>> = {
  uncompressed: CompressionCodec.Uncompressed,
  zstd: CompressionCodec.Zstd,
};

/** i32 への変換で小数や桁あふれが別の有効な ID に化ける前に検証する */
function checkedFieldId(id: number): number {
  if (!isValidFieldId(id)) {
    throw new RangeError(
      `invalid field id: expected=positive non-reserved integer, actual=${String(id)}`,
    );
  }
  return id;
}

function optionalFieldId(id: number | undefined): number | undefined {
  return id === undefined ? undefined : checkedFieldId(id);
}

/** Wasm の i32 配列へ変換する前に、すべてのカラムの ID を検証する */
export function fieldIdArray(ids: readonly number[]): Int32Array {
  return Int32Array.from(ids, checkedFieldId);
}

/** カラム追加、書き直しでもテーブル作成時と同じ定義を渡す */
function setSchema(
  engine: Engine,
  fields: readonly FieldDefinition[],
  defaults?: Readonly<Record<string, string>>,
): void {
  engine.schemaClear();
  for (const field of fields) {
    engine.schemaAdd(
      field.name,
      COLUMN_TYPES[field.type],
      field.nullable,
      optionalFieldId(field.id),
    );
    if (defaults !== undefined && hasDefaultValue(defaults, field.name)) {
      const value = defaults[field.name];
      if (value !== undefined) {
        engine.schemaSetDefault(field.name, COLUMN_TYPES[field.type], value);
      }
    }
  }
}

/** テーブルの field ID の JSON を読み取る */
function parseTableFieldIds(text: string): TableFieldIds {
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== "object" || parsed === null) {
    throw new Error(`invalid table field ids: expected=object, actual=${text}`);
  }
  const rawFields: unknown = Reflect.get(parsed, "fields");
  const partitionColumnId: unknown = Reflect.get(parsed, "partitionColumnId");
  if (!Array.isArray(rawFields)) {
    throw new TypeError(
      `invalid table field ids: expectedFields=array, actualFields=${JSON.stringify(rawFields)}`,
    );
  }
  if (!isValidFieldId(partitionColumnId)) {
    throw new Error(
      `invalid table partition column id: expected=positive non-reserved integer, actual=${JSON.stringify(partitionColumnId)}`,
    );
  }
  const fields: { readonly name: string; readonly id: number }[] = rawFields.map((raw, index) => {
    if (typeof raw !== "object" || raw === null) {
      throw new Error(
        `invalid table field id entry: index=${index}, expected=object, actual=${JSON.stringify(raw)}`,
      );
    }
    const name: unknown = Reflect.get(raw, "name");
    const id: unknown = Reflect.get(raw, "id");
    if (typeof name !== "string" || !isValidFieldId(id)) {
      throw new Error(
        `invalid table field id entry: index=${index}, expectedName=string, actualName=${JSON.stringify(name)}, ` +
          `expectedId=positive non-reserved integer, actualId=${JSON.stringify(id)}`,
      );
    }
    return { name, id };
  });
  return { fields, partitionColumnId };
}

/** ページの圧縮方式 */
export type Compression = "uncompressed" | "zstd";

/**
 * メインスレッドで UTF-8 にした STRING カラム
 *
 * 文字列の配列をそのまま worker へ渡すと、structured clone で値ごとに文字列を複写し、
 * worker でも UTF-8 にする。メインスレッドで UTF-8 にし、バイト列を transfer するための
 * 形式である。
 */
export interface EncodedStringColumn {
  readonly type: "encoded-string";
  readonly data: Uint8Array;
  readonly lengths: Uint32Array;
  readonly validity?: Uint8Array;
}

/** worker へ送るカラム */
export type WireColumnData = ColumnData | EncodedStringColumn;

/** エンジンの動作設定 */
export interface EngineOptions {
  /** 起動時に同時に取得した実時刻と単調時刻。省略時は現在の値を使う */
  readonly initialClock?: { readonly wallMs: number; readonly monotonicMs: number };
  /** ストアやテーブルごとの保持期間。省略するとドロップしない */
  readonly retention?: RetentionOptions;
  /** ローグループを出力する目安のサイズ (バイト) */
  readonly rowGroupTargetBytes: number;
  /** ローグループを出力する間隔 (ミリ秒) */
  readonly rowGroupIntervalMs: number;
  /** セグメントの最大サイズ (バイト) */
  readonly segmentMaxBytes: number;
  /** セグメントをローテーションする間隔 (ミリ秒) */
  readonly segmentIntervalMs: number;
  /** 完了していない書き込みのバイト数の上限 */
  readonly maxPendingIoBytes: number;
  /** コンパクションを自動で始める、まとめられるセグメントの数。0 の場合は自動では始めない */
  readonly compactionMinSegments: number;
  /** ページの圧縮方式 */
  readonly compression: Compression;
  /** ローグループ単位のカラム統計情報を生成するかどうか */
  readonly statistics: boolean;
  /**
   * 起動時の復旧で、置き換え済みのセグメントを削除せずに一覧へ残すかどうか
   *
   * Iceberg のカタログのように、外の索引が過去のスナップショットのファイルを参照する
   * 場合は真にする。省略した場合は偽であり、復旧で削除する。
   */
  readonly keepSupersededSegments?: boolean;
}

/** エンジンが依頼する I/O 操作 */
export type Action =
  | { readonly kind: "list"; readonly operation: bigint }
  | { readonly kind: "create"; readonly operation: bigint; readonly path: string }
  | {
      readonly kind: "write";
      readonly operation: bigint;
      readonly path: string;
      readonly offset: bigint;
      readonly bytes: Uint8Array;
    }
  | { readonly kind: "sync"; readonly operation: bigint; readonly path: string }
  | {
      readonly kind: "rename";
      readonly operation: bigint;
      readonly from: string;
      readonly to: string;
    }
  | { readonly kind: "delete"; readonly operation: bigint; readonly path: string }
  | { readonly kind: "read"; readonly operation: bigint; readonly path: string }
  | {
      readonly kind: "deleteDirectory";
      readonly operation: bigint;
      readonly path: string;
    };

/** 起動時刻では期限を過ぎているが、起動後の保持期間が経過するまで残すデータの概要 */
export interface StartupExpiryCandidates {
  /** パーティションの数 */
  readonly partitions: number;
  /** セグメントの数 */
  readonly segments: number;
  /** セグメントの合計バイト数 */
  readonly bytes: bigint;
}

/** エンジンからの通知 */
export type Notification =
  | {
      readonly kind: "ready";
      readonly deletedIncompleteSegments: number;
      /** 削除を依頼した、まとめたセグメントに置き換え済みのセグメントの数 */
      readonly deletedSupersededSegments: number;
    }
  | { readonly kind: "recoveryFailed"; readonly reason: string }
  | {
      readonly kind: "segmentSealed";
      readonly path: string;
      readonly rows: bigint;
      readonly bytes: bigint;
    }
  | {
      readonly kind: "segmentFailed";
      readonly table: number;
      readonly path: string;
      readonly lostRows: bigint;
    }
  | { readonly kind: "commitCompleted"; readonly commit: bigint }
  | { readonly kind: "commitFailed"; readonly commit: bigint }
  | {
      readonly kind: "compactionCompleted";
      /** 書き直したセグメントのパス */
      readonly path: string;
      readonly rows: bigint;
      readonly bytes: bigint;
      /** 置き換えた元のセグメントの数 */
      readonly replaced: number;
    }
  | {
      readonly kind: "compactionFailed";
      /**
       * コンパクションの対象から外したセグメントのパス
       *
       * 読めなかった、またはスキーマが他と合わなかったセグメントである。I/O の失敗などで
       * 中止した場合は undefined になる。
       */
      readonly skipped: string | undefined;
    }
  | { readonly kind: "compactionCancelledByRetention" }
  | {
      readonly kind: "partitionDropped";
      readonly table: string;
      readonly partitionStartMs: number;
      /** パーティションの終了時刻 (次のウィンドウの開始時刻)。単位はエポックミリ秒 */
      readonly partitionEndMs: number;
      readonly segments: number;
      readonly bytes: bigint;
    }
  | {
      readonly kind: "partitionDropFailed";
      readonly table: string;
      readonly partitionStartMs: number;
      /** パーティションの終了時刻 (次のウィンドウの開始時刻)。単位はエポックミリ秒 */
      readonly partitionEndMs: number;
      readonly segments: number;
      readonly bytes: bigint;
    };

/** 確定済みのセグメント (完全な Parquet ファイル) 1 つ分の情報 */
export interface SegmentInfo {
  /** ストアのディレクトリからの相対パス。区切り文字は `/` である */
  readonly path: string;
  /** セグメントが属するテーブルの名前 */
  readonly table: string;
  /**
   * 時間 transform のウィンドウの開始時刻 (エポックミリ秒)
   *
   * 時間 transform のフィールドを持たないパーティションでは 0 になる。パーティションの幅は
   * テーブルの partition spec の時間 transform から決まるため、ここには持たない。
   */
  readonly partitionStartMs: number;
  /** 時間 transform のコンポーネントを持つパーティションかどうか */
  readonly partitionIsTime: boolean;
  /** パーティションのディレクトリ名。型付きのコンポーネントを `.` で結合した名前である */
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
  /** パーティションの中でのセグメントの連番。まとめたセグメントでは、まとめた範囲の最初の連番 */
  readonly sequence: bigint;
  /** まとめた範囲の最後の連番。まとめたセグメントでなければ sequence と同じである */
  readonly lastSequence: bigint;
  /** ファイルサイズ (バイト) */
  readonly bytes: bigint;
  /** 行数。過去に書き込まれたセグメントでは分からないため undefined になる */
  readonly rows: bigint | undefined;
}

/** ストアにあるファイル 1 つ分の情報 */
export interface FileEntry {
  /** ストアのディレクトリからの相対パス。区切り文字は `/` である */
  readonly path: string;
  /** ファイルサイズ (バイト) */
  readonly size: number;
}

/** 行の追加の結果 */
export type AppendStatus = "ok" | "backpressure";

/** 行にできなかった JSON のテキスト 1 件分の情報 */
export interface RejectedJson {
  /** 渡したテキストの並びの中での位置 */
  readonly index: number;
  /** 行にできなかった理由 */
  readonly reason: string;
}

/** コンパクションの結果 */
export interface CompactionResult {
  /** 書き直してできたセグメントの数 */
  readonly compacted: number;
  /** 置き換えた元のセグメントの数 */
  readonly replaced: number;
  /**
   * 書き直してできたセグメントのパス
   *
   * 書き直さなかった場合は undefined になる。`compact()` は繰り返し書き直すため、
   * 最後に書き直したセグメントのパスになる。
   */
  readonly path?: string;
}

/** JSON のテキストの追加の結果 */
export interface AppendJsonResult {
  /**
   * 行にできたテキストの追加の結果
   *
   * "backpressure" の場合は、行にできたテキストも追加されていない。
   */
  readonly status: AppendStatus;
  /** 行にできなかったテキスト。位置の昇順に並ぶ */
  readonly rejected: readonly RejectedJson[];
}

/**
 * Wasm のインスタンスの準備。最初にエンジンを作るときに始める
 *
 * 生成された境界のコードは、モジュールごとにインスタンスを 1 つだけ持つ。
 * そのため、同じ JavaScript の実行環境で作るエンジンは、すべて同じインスタンスの上で動く。
 */
let instantiation: Promise<void> | undefined;

/**
 * インスタンスを使えなくした失敗の内容。使える間は undefined
 *
 * パニックのメッセージ、またはパニックの記録を伴わないトラップの内容を保持する。
 */
let panicReport: string | undefined;

/** 使用中のエンジンごとの、パニックを受け取る関数 */
const panicListeners = new Set<(message: string) => void>();

/** Wasm のバイト列からインスタンスを準備する。準備済みであれば何もしない */
async function instantiate(wasm: BufferSource): Promise<void> {
  instantiation ??= (async (): Promise<void> => {
    await init({ module_or_path: wasm });
  })();
  try {
    await instantiation;
  } catch (error) {
    // 次の呼び出しでやり直せるよう、失敗した準備を捨てる
    instantiation = undefined;
    throw error;
  }
}

/** パニックまたはトラップの後であれば、インスタンスを使えないことを例外として投げる */
function ensureNotPanicked(): void {
  if (panicReport !== undefined) {
    throw new Error(`wasm instance is unusable after a panic or trap: message=${panicReport}`);
  }
}

/**
 * 呼び出しが投げた例外から、インスタンスを使えなくする失敗の内容を取り出す
 *
 * パニックが記録されていれば、そのメッセージを返す。記録がなくても、例外が Wasm のトラップで
 * あれば、その内容を返す。メモリの確保に失敗した場合は、パニックとして記録されずにトラップ
 * するためである。どちらでもない (エンジンが返した通常の失敗である) 場合は undefined を返す。
 */
function fatalMessage(error: unknown): string | undefined {
  if (panicked()) {
    try {
      return panicMessage();
    } catch {
      // メッセージの読み出しにはメモリの確保が要るため、失敗することがある
      return "message is unavailable";
    }
  }
  if (error instanceof WebAssembly.RuntimeError) {
    return `trapped without a panic record: ${error.message}`;
  }
  return undefined;
}

/**
 * パニックまたはトラップが発生していれば、使用中のすべてのエンジンへ知らせる
 *
 * その後は、エンジンの内部の状態が分からない。インスタンスを共有しているため、
 * 失敗を起こしたエンジンだけでなく、すべてのエンジンを使えなくする。
 */
function reportPanic(error: unknown): void {
  if (panicReport !== undefined) {
    return;
  }
  const message = fatalMessage(error);
  if (message === undefined) {
    return;
  }
  panicReport = message;
  const listeners = [...panicListeners];
  panicListeners.clear();
  for (const listener of listeners) {
    listener(message);
  }
}

/**
 * Wasm の関数を呼び出す
 *
 * 呼び出しが例外を投げた場合は、パニックまたはトラップによるものかどうかを必ず確かめる。
 * エンジンが返す通常の失敗と違い、これらの後はインスタンスを使い続けられないためである。
 */
function call<Result>(body: () => Result): Result {
  ensureNotPanicked();
  try {
    return body();
  } catch (error) {
    reportPanic(error);
    throw error;
  }
}

/**
 * Wasm が返した partition spec の履歴と現在の spec ID を読み取る
 *
 * `{"specs": [[{"column": "kind", "transform": "identity"}], [{"transform": "hour"}]], "currentSpecId": 1}`
 * の形を読む。値 transform のフィールドは `column` を持ち、時間 transform のフィールドは
 * 持たない。読めない場合は失敗させる。
 */
function parsePartitionHistory(text: string): PartitionHistory {
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== "object" || parsed === null) {
    throw new Error("invalid partition spec history: not an object");
  }
  const specsValue: unknown = Reflect.get(parsed, "specs");
  const currentSpecId: unknown = Reflect.get(parsed, "currentSpecId");
  if (!Array.isArray(specsValue)) {
    throw new TypeError("invalid partition spec history: specs is not an array");
  }
  const specs: (readonly PartitionDefinition[])[] = [];
  for (const specValue of specsValue) {
    if (!Array.isArray(specValue) || specValue.length === 0) {
      throw new Error("invalid partition spec history: a spec has no fields");
    }
    const definitions: PartitionDefinition[] = [];
    for (const fieldValue of specValue) {
      if (typeof fieldValue !== "object" || fieldValue === null) {
        throw new Error("invalid partition spec history: a field is not an object");
      }
      const transform: unknown = Reflect.get(fieldValue, "transform");
      const column: unknown = Reflect.get(fieldValue, "column");
      if (typeof transform !== "string") {
        throw new TypeError("invalid partition spec history: a transform is not a string");
      }
      const normalizedTransform = partitionTransformOf(transform);
      if (normalizedTransform === undefined) {
        throw new Error(`invalid partition spec history: transform=${JSON.stringify(transform)}`);
      }
      if (column === undefined) {
        definitions.push({ transform: normalizedTransform });
      } else if (typeof column === "string") {
        definitions.push({ column, transform: normalizedTransform });
      } else {
        throw new Error("invalid partition spec history: a column is not a string");
      }
    }
    // ここで検証するのは transform の名前だけである。時間 transform とカラムの組み合わせは、
    // この履歴を使う側が validatePartition で検証する
    specs.push(normalizePartition(definitions));
  }
  if (
    typeof currentSpecId !== "number" ||
    !Number.isSafeInteger(currentSpecId) ||
    currentSpecId < 0 ||
    currentSpecId >= specs.length
  ) {
    throw new Error("invalid partition spec history: currentSpecId is out of range");
  }
  return { specs, currentSpecId };
}

/**
 * ake-wasm のエンジン 1 つを包むクラス
 *
 * ここでは I/O を行わない。エンジンが依頼する操作を取り出し、結果を通知するだけである。
 */
export class AkeEngine {
  readonly #engine: Engine;
  readonly #onPanic: (message: string) => void;
  readonly #encoder = new TextEncoder();
  /** 文字列のカラムを UTF-8 にするための作業領域。足りなくなったら作り直す */
  #scratch = new Uint8Array(0);

  private constructor(engine: Engine, onPanic: (message: string) => void) {
    this.#engine = engine;
    this.#onPanic = onPanic;
    panicListeners.add(onPanic);
  }

  /**
   * Wasm のインスタンスを準備し、その上にエンジンを作る
   *
   * インスタンスは JavaScript の実行環境ごとに 1 つだけ作られ、`wasm` は最初の呼び出しの
   * ものだけが使われる。
   *
   * `onPanic` は、エンジンのバグなどで Wasm がパニックしたときにメッセージを受け取る。
   * パニックした後は、同じインスタンスの上のどのエンジンも使えない。
   */
  static async create(
    wasm: BufferSource,
    options: EngineOptions,
    onPanic: (message: string) => void,
  ): Promise<AkeEngine> {
    const retention = normalizeRetention(options.retention);
    const tables = Object.entries(retention?.tableMaxAgeMs ?? {});
    await instantiate(wasm);
    // High Resolution Time Level 3 §2.1 の単調時計を実時刻と同じ実行環境で取得する。
    // Working Draft であり、仕様が変わる可能性がある。
    const clock = options.initialClock ?? { wallMs: Date.now(), monotonicMs: performance.now() };
    const engine = call(
      () =>
        new Engine(
          options.rowGroupTargetBytes,
          options.rowGroupIntervalMs,
          options.segmentMaxBytes,
          options.segmentIntervalMs,
          options.maxPendingIoBytes,
          options.compactionMinSegments,
          COMPRESSION_CODECS[options.compression],
          options.statistics,
          clock.wallMs,
          clock.monotonicMs,
          tables.map(([name]) => name),
          Float64Array.from(tables, ([, age]) => age),
          retention?.maxAgeMs,
          options.keepSupersededSegments ?? false,
        ),
    );
    return new AkeEngine(engine, onPanic);
  }

  /** エンジンを破棄する。破棄した後はこのオブジェクトを使えない */
  free(): void {
    panicListeners.delete(this.#onPanic);
    if (panicReport !== undefined) {
      // パニックした後のインスタンスには触れない。メモリはインスタンスごと捨てられる
      return;
    }
    call(() => {
      this.#engine.free();
    });
  }

  /** 起動時と同じ時計の単調時刻を通知する */
  tick(monotonicMs: number): void {
    call(() => {
      this.#engine.tick(monotonicMs);
    });
  }

  /** テーブルを作り、その ID を返す */
  createTable(
    name: string,
    fields: readonly FieldDefinition[],
    partition?: PartitionSpec,
    partitionColumnId?: number,
  ): number {
    return call(() => {
      const engine = this.#engine;
      setSchema(engine, fields);
      return engine.createTable(
        name,
        partition === undefined ? undefined : JSON.stringify(normalizePartition(partition)),
        optionalFieldId(partitionColumnId),
      );
    });
  }

  /**
   * partition spec の履歴を持つテーブルを作り、その ID を返す
   *
   * `partitions` は spec ID の昇順に並ぶ spec の指定である。既存のストアを開き直すときに、
   * カタログに記録した履歴を渡す。`defaultSpecId` は新しい書き込みに使う spec の ID である。
   */
  createTableWithHistory(
    name: string,
    fields: readonly FieldDefinition[],
    partitions: readonly (readonly PartitionDefinition[])[],
    defaultSpecId: number,
    partitionColumnId?: number,
  ): number {
    return call(() => {
      const engine = this.#engine;
      setSchema(engine, fields);
      return engine.createTableWithHistory(
        name,
        JSON.stringify(partitions),
        defaultSpecId,
        optionalFieldId(partitionColumnId),
      );
    });
  }

  /** テーブルの partition spec を変更し、履歴に同じ spec が無ければ末尾へ追加し、あればその spec へ切り替えて、現在の spec の ID を返す */
  alterPartition(table: number, partition: readonly PartitionDefinition[]): number {
    return call(() => this.#engine.alterPartition(table, JSON.stringify(partition)));
  }

  /** テーブルの partition spec の履歴と、現在の spec ID を返す */
  partitionSpecs(table: number): PartitionHistory {
    return call(() => parsePartitionHistory(this.#engine.partitionSpecs(table)));
  }

  /** テーブルの field ID を返す */
  tableFieldIds(table: number): TableFieldIds {
    return call(() => parseTableFieldIds(this.#engine.tableFieldIds(table)));
  }

  /** テーブルのスキーマを、末尾へのカラム追加で広げる */
  alterTable(table: number, fields: readonly FieldDefinition[]): void {
    call(() => {
      const engine = this.#engine;
      setSchema(engine, fields);
      engine.alterTable(table);
    });
  }

  /**
   * 起動時と同じ時計の単調時刻で、テーブルに行を追加する
   *
   * 完了していない書き込みが多すぎて拒否された場合は "backpressure" を返す。
   * スキーマに合わないなど、それ以外の理由で追加できなかった場合は例外を投げる。
   */
  append(table: number, columns: readonly WireColumnData[], monotonicMs: number): AppendStatus {
    return call(() => {
      const engine = this.#engine;
      engine.batchClear();
      for (const column of columns) {
        this.#addColumn(column);
        if (column.validity !== undefined) {
          // 直前に追加したカラムへ、行ごとの有効フラグを設定する
          engine.batchSetValidity(column.validity);
        }
      }
      switch (engine.append(table, monotonicMs)) {
        case AppendOutcome.Appended: {
          return "ok";
        }
        case AppendOutcome.Backpressure: {
          return "backpressure";
        }
      }
    });
  }

  /**
   * JSON のテキストを行として取り込むテーブルを作り、その ID を返す
   *
   * `payload` は、テキストの全体を入れる VARIANT のカラムの名前である。
   */
  createJsonTable(
    name: string,
    columns: readonly JsonColumnDefinition[],
    payload: string,
    shredded: readonly string[],
    partition: readonly PartitionDefinition[],
    fieldIds?: readonly number[],
    partitionColumnId?: number,
  ): number {
    return call(() => {
      const engine = this.#engine;
      engine.jsonMappingClear();
      for (const column of columns) {
        engine.jsonMappingAdd(
          column.name,
          column.key,
          JSON_COLUMN_TYPES[column.type],
          column.nullable,
        );
      }
      for (const key of shredded) {
        engine.jsonShreddingAdd(key);
      }
      return engine.createJsonTable(
        name,
        payload,
        JSON.stringify(partition),
        fieldIds === undefined ? undefined : fieldIdArray(fieldIds),
        optionalFieldId(partitionColumnId),
      );
    });
  }

  /**
   * JSON のテキストを 1 件 1 行として、テーブルに追加する
   *
   * 行にできなかったテキストは取り込まず、残りのテキストだけを追加する。
   * JSON を取り込むテーブルではない場合は例外を投げる。
   */
  appendJson(table: number, texts: readonly string[], monotonicMs: number): AppendJsonResult {
    const { data, lengths } = this.#encodeStrings(texts);
    return this.appendJsonEncoded(table, data, lengths, monotonicMs);
  }

  /**
   * UTF-8 にした JSON のテキストを 1 件 1 行として、テーブルに追加する
   *
   * 呼び出し側で UTF-8 にしておくことで、worker の structured clone と変換を省く。
   * `lengths` は `data` の値を区切る長さである。
   */
  appendJsonEncoded(
    table: number,
    data: Uint8Array,
    lengths: Uint32Array,
    monotonicMs: number,
  ): AppendJsonResult {
    return call(() => {
      const engine = this.#engine;
      const outcome = engine.appendJson(table, data, lengths, monotonicMs);
      const rejected: RejectedJson[] = [];
      const count = engine.jsonRejectedCount();
      for (let index = 0; index < count; index += 1) {
        rejected.push({
          index: engine.jsonRejectedIndex(index),
          reason: engine.jsonRejectedReason(index),
        });
      }
      switch (outcome) {
        case AppendOutcome.Appended: {
          return { status: "ok", rejected };
        }
        case AppendOutcome.Backpressure: {
          return { status: "backpressure", rejected };
        }
      }
    });
  }

  /** コミットを依頼し、その ID を返す */
  commit(): bigint {
    return call(() => this.#engine.commit());
  }

  /**
   * 次に実行すべき I/O 操作を取り出す
   *
   * 書き込むバイト列は Wasm のメモリからコピーして返す。
   */
  pollAction(): Action | undefined {
    return call(() => {
      const engine = this.#engine;
      const kind = engine.pollAction();
      if (kind === undefined) {
        return;
      }
      const operation = engine.actionOperation();
      switch (kind) {
        case ActionKind.List: {
          return { kind: "list", operation };
        }
        case ActionKind.Create: {
          return { kind: "create", operation, path: engine.actionPath() };
        }
        case ActionKind.Write: {
          return {
            kind: "write",
            operation,
            path: engine.actionPath(),
            offset: engine.actionOffset(),
            bytes: engine.takeActionBytes(),
          };
        }
        case ActionKind.Sync: {
          return { kind: "sync", operation, path: engine.actionPath() };
        }
        case ActionKind.Rename: {
          return {
            kind: "rename",
            operation,
            from: engine.actionPath(),
            to: engine.actionRenameTarget(),
          };
        }
        case ActionKind.Delete: {
          return { kind: "delete", operation, path: engine.actionPath() };
        }
        case ActionKind.Read: {
          return { kind: "read", operation, path: engine.actionPath() };
        }
        case ActionKind.DeleteDirectory: {
          return {
            kind: "deleteDirectory",
            operation,
            path: engine.actionPath(),
          };
        }
      }
    });
  }

  /** I/O 操作の成功を通知する */
  ioCompleted(operation: bigint): void {
    call(() => {
      this.#engine.ioCompleted(operation);
    });
  }

  /** I/O 操作の失敗を通知する */
  ioFailed(operation: bigint): void {
    call(() => {
      this.#engine.ioFailed(operation);
    });
  }

  /** ファイルの読み込みの成功を、読んだ内容とともに通知する */
  readCompleted(operation: bigint, bytes: Uint8Array): void {
    call(() => {
      this.#engine.readCompleted(operation, bytes);
    });
  }

  /** ファイルの列挙の成功を、その結果とともに通知する */
  listed(operation: bigint, entries: readonly FileEntry[]): void {
    call(() => {
      const engine = this.#engine;
      engine.listClear();
      for (const entry of entries) {
        engine.listAdd(entry.path, entry.size);
      }
      engine.listed(operation);
    });
  }

  /** 次の通知を取り出す */
  pollNotification(): Notification | undefined {
    return call(() => {
      const engine = this.#engine;
      const kind = engine.pollNotification();
      if (kind === undefined) {
        return;
      }
      switch (kind) {
        case NotificationKind.Ready: {
          return {
            kind: "ready",
            deletedIncompleteSegments: engine.notificationDeletedSegments(),
            deletedSupersededSegments: engine.notificationSupersededSegments(),
          };
        }
        case NotificationKind.RecoveryFailed: {
          return { kind: "recoveryFailed", reason: engine.notificationRecoveryReason() };
        }
        case NotificationKind.SegmentSealed: {
          return {
            kind: "segmentSealed",
            path: engine.notificationPath(),
            rows: engine.notificationRows(),
            bytes: engine.notificationBytes(),
          };
        }
        case NotificationKind.SegmentFailed: {
          return {
            kind: "segmentFailed",
            table: engine.notificationTable(),
            path: engine.notificationPath(),
            lostRows: engine.notificationRows(),
          };
        }
        case NotificationKind.CommitCompleted: {
          return { kind: "commitCompleted", commit: engine.notificationCommit() };
        }
        case NotificationKind.CommitFailed: {
          return { kind: "commitFailed", commit: engine.notificationCommit() };
        }
        case NotificationKind.CompactionCompleted: {
          return {
            kind: "compactionCompleted",
            path: engine.notificationPath(),
            rows: engine.notificationRows(),
            bytes: engine.notificationBytes(),
            replaced: engine.notificationReplacedSegments(),
          };
        }
        case NotificationKind.CompactionFailed: {
          const skipped = engine.notificationPath();
          return { kind: "compactionFailed", skipped: skipped === "" ? undefined : skipped };
        }
        case NotificationKind.CompactionCancelledByRetention: {
          return { kind: "compactionCancelledByRetention" };
        }
        case NotificationKind.PartitionDropped: {
          return {
            kind: "partitionDropped",
            table: engine.notificationPartitionTable(),
            partitionStartMs: engine.notificationPartitionStartMs(),
            partitionEndMs: engine.notificationPartitionEndMs(),
            segments: engine.notificationPartitionSegments(),
            bytes: engine.notificationPartitionBytes(),
          };
        }
        case NotificationKind.PartitionDropFailed: {
          return {
            kind: "partitionDropFailed",
            table: engine.notificationPartitionTable(),
            partitionStartMs: engine.notificationPartitionStartMs(),
            partitionEndMs: engine.notificationPartitionEndMs(),
            segments: engine.notificationPartitionSegments(),
            bytes: engine.notificationPartitionBytes(),
          };
        }
      }
    });
  }

  /** 確定済みのセグメントの一覧を返す */
  segments(): SegmentInfo[] {
    return call(() => {
      const engine = this.#engine;
      const segments: SegmentInfo[] = [];
      const count = engine.segmentCount();
      for (let index = 0; index < count; index += 1) {
        const partitionIdentity = engine.segmentPartitionIdentityValue(index);
        const partitionStringIdentity = engine.segmentPartitionStringIdentityValue(index);
        const partitionBucket = engine.segmentPartitionBucketValue(index);
        const partitionVoid = engine.segmentPartitionIsVoid(index);
        const partitionNull = engine.segmentPartitionIsNull(index);
        const path = engine.segmentPath(index);
        // パーティションのディレクトリ名は、パスの末尾から 1 つ前の要素である。値を文字列に
        // 戻すと型を取り違えやすいため、保存パスの表現をそのまま識別に使う
        const partitionName = path.split("/").at(-2) ?? "";
        segments.push({
          path,
          table: engine.segmentTable(index),
          partitionStartMs: engine.segmentPartitionStartMs(index),
          partitionIsTime: engine.segmentPartitionIsTime(index),
          partitionName,
          partitionSpecId: engine.segmentPartitionSpecId(index),
          ...(partitionIdentity === undefined ? {} : { partitionIdentity }),
          ...(partitionStringIdentity === undefined ? {} : { partitionStringIdentity }),
          ...(partitionBucket === undefined ? {} : { partitionBucket }),
          ...(partitionVoid === undefined ? {} : { partitionVoid }),
          ...(partitionNull === undefined ? {} : { partitionNull }),
          sequence: engine.segmentSequence(index),
          lastSequence: engine.segmentLastSequence(index),
          bytes: engine.segmentBytes(index),
          rows: engine.segmentRows(index),
        });
      }
      return segments;
    });
  }

  /**
   * 小さなセグメントをまとめて書き直すコンパクションを、1 つ始める
   *
   * 始めた場合は true を返す。まとめられるセグメントがない場合と、既にコンパクションが
   * 進行中の場合は false を返す。完了または中止は通知で知らされる。
   */
  compact(): boolean {
    return call(() => this.#engine.compact());
  }

  /** 入力を残したまま、小さなセグメントをまとめて書き直す */
  rewrite(
    tables?: readonly string[],
    lineage?: Readonly<Record<string, readonly [string, string]>>,
    minSegments?: number,
  ): boolean {
    return call(() =>
      this.#engine.rewrite(
        tables === undefined ? undefined : [...tables],
        lineage === undefined ? undefined : JSON.stringify(lineage),
        minSegments,
      ),
    );
  }

  /**
   * 指定したセグメントを、指定したスキーマで書き直す
   *
   * `lineage` を省略した場合は行リネージを引き継がず、出力に行 ID のカラムを書かない。
   */
  rewriteSegments(
    table: number,
    paths: readonly string[],
    fields: readonly ResolvedFieldDefinition[],
    defaults: Readonly<Record<string, string>>,
    lineage: Readonly<Record<string, readonly [string, string]>> | undefined,
  ): boolean {
    return call(() => {
      const engine = this.#engine;
      setSchema(engine, fields, defaults);
      return engine.rewriteSegments(
        table,
        [...paths],
        lineage === undefined ? undefined : JSON.stringify(lineage),
      );
    });
  }

  /** 指定したパスを確定済みの一覧から外す。ファイルは削除しない */
  removeSealed(paths: readonly string[]): number {
    return call(() => this.#engine.removeSealed([...paths]));
  }

  /** rewrite が残した元のセグメントを、一覧から外して削除する */
  finalize(paths: readonly string[]): number {
    return call(() => this.#engine.finalize([...paths]));
  }

  /** コンパクションが進行中かどうかを返す */
  isCompacting(): boolean {
    return call(() => this.#engine.isCompacting());
  }

  /** 完了していない書き込みの合計バイト数を返す */
  pendingIoBytes(): number {
    return call(() => this.#engine.pendingIoBytes());
  }

  /**
   * 起動した実時刻の上で期限切れに見えるパーティションの概要を返す
   *
   * パーティションの終了時刻はテーブルの partition spec の時間 transform から決まるため、
   * テーブルを登録した分だけを数える。
   */
  startupExpiryCandidates(): StartupExpiryCandidates {
    return call(() => {
      const engine = this.#engine;
      return {
        partitions: engine.startupExpiryCandidatePartitions(),
        segments: engine.startupExpiryCandidateSegments(),
        bytes: engine.startupExpiryCandidateBytes(),
      };
    });
  }

  /** 組み立て中のバッチにカラムを 1 つ追加する */
  #addColumn(column: WireColumnData): void {
    const engine = this.#engine;
    if (column.type === "encoded-string") {
      engine.batchAddString(column.data, column.lengths);
      return;
    }
    switch (column.type) {
      case "boolean": {
        engine.batchAddBoolean(column.values);
        return;
      }
      case "int32": {
        engine.batchAddInt32(column.values);
        return;
      }
      case "int64": {
        engine.batchAddInt64(column.values);
        return;
      }
      case "timestamp": {
        engine.batchAddTimestamp(column.values);
        return;
      }
      case "date": {
        engine.batchAddDate(column.values);
        return;
      }
      case "time": {
        engine.batchAddTime(column.values);
        return;
      }
      case "float32": {
        engine.batchAddFloat32(column.values);
        return;
      }
      case "float64": {
        engine.batchAddFloat64(column.values);
        return;
      }
      case "binary": {
        this.#addBinaries(column.values);
        return;
      }
      case "string": {
        this.#addStrings(column.values);
      }
    }
  }

  /** 文字列のカラムを追加する */
  #addStrings(values: readonly string[]): void {
    const { data, lengths } = this.#encodeStrings(values);
    this.#engine.batchAddString(data, lengths);
  }

  /**
   * 文字列の並びを「連結した UTF-8 のバイト列」と「値ごとの長さの並び」にする
   *
   * 値ごとにバイト列を作ると、行数に比例して小さな配列の確保が発生して遅い。
   * そのため、すべての値を連結した文字列を 1 つの作業領域へ UTF-8 として書き込む。
   * 返すバイト列は作業領域の一部であり、次に呼び出すまでの間だけ有効である。
   */
  #encodeStrings(values: readonly string[]): { data: Uint8Array; lengths: Uint32Array } {
    const joined = values.join("");
    // UTF-8 では、UTF-16 の 1 コード単位が最大で 3 バイトになる
    const capacity = joined.length * UTF8_MAX_BYTES_PER_UNIT;
    if (this.#scratch.length < capacity) {
      this.#scratch = new Uint8Array(capacity);
    }
    const data = this.#scratch;
    const lengths = new Uint32Array(values.length);
    let dataLength = this.#encoder.encodeInto(joined, data).written;
    if (dataLength === joined.length) {
      // すべて ASCII であれば、値ごとのバイト数は文字数と等しい
      for (const [index, value] of values.entries()) {
        lengths[index] = value.length;
      }
    } else {
      // ASCII 以外を含む場合は、値ごとのバイト数を知るために 1 つずつ書き込み直す
      dataLength = 0;
      for (const [index, value] of values.entries()) {
        const { written } = this.#encoder.encodeInto(value, data.subarray(dataLength));
        lengths[index] = written;
        dataLength += written;
      }
    }
    return { data: data.subarray(0, dataLength), lengths };
  }

  /** バイト列のカラムを「連結したバイト列」と「値ごとの長さの並び」にして追加する */
  #addBinaries(values: readonly Uint8Array[]): void {
    let dataLength = 0;
    for (const value of values) {
      dataLength += value.length;
    }
    const data = new Uint8Array(dataLength);
    const lengths = new Uint32Array(values.length);
    let offset = 0;
    for (const [index, value] of values.entries()) {
      data.set(value, offset);
      offset += value.length;
      lengths[index] = value.length;
    }
    this.#engine.batchAddBinary(data, lengths);
  }
}

/**
 * Parquet の読み出しで使う、生成されたバインディング。
 *
 * `@shiguredo/ake/api` の Parquet 読み取りから使う内部向けの輸出である。公開 API ではない。
 */
export {
  ParquetFile as WasmParquetFile,
  parquetFooter as wasmParquetFooter,
} from "./wasm/ake_wasm.js";

/** Wasm のインスタンスの準備が始まっているかを返す */
export function wasmReady(): boolean {
  return instantiation !== undefined;
}

/**
 * Wasm のインスタンスを、バイト列から準備する
 *
 * インスタンスは JavaScript の実行環境ごとに 1 つだけ持つ。既に準備済みの場合は
 * 何もしない。準備中の場合は、その準備の完了を待ち、渡されたバイト列は使わない。
 * 準備に失敗した場合はリジェクトし、次の呼び出しで新しいバイト列を使える。Wasm が
 * パニックした後は復帰しない。呼び直しても例外を投げずに解決するが、インスタンスは
 * 使えないままである。
 */
export async function initWasm(wasm: BufferSource): Promise<void> {
  await instantiate(wasm);
}

/** 既に始まっている Wasm の準備を待つ */
export async function waitForWasm(): Promise<void> {
  if (instantiation === undefined) {
    throw new Error("wasm is not initialized");
  }
  await instantiation;
}

/** 初期化済みの Wasm の関数を呼び、パニックを通常のエラーと区別する */
export function callInitializedWasm<Result>(body: () => Result): Result {
  return call(body);
}

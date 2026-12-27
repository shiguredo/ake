// ストアを開かずに、確定済みの Parquet ファイルを読む API。
//
// `@shiguredo/ake/api` から公開する。
// 公開する項目を増減した場合は、`./index.ts` の明示的な export も更新する。
//
// Footer だけを読む関数と、列を読む関数を分けている。Footer はファイルの末尾だけを
// 読むため、ファイル全体をメモリに載せない。列を読む場合は、渡されたファイルの全体を
// 読み、指定した列だけを展開する。

import {
  WasmParquetFile,
  callInitializedWasm,
  waitForWasm,
  wasmParquetFooter,
  wasmReady,
} from "../wasm.ts";
import { ensurePackagedWasm } from "../wasm_loader.ts";

/**
 * Parquet のカラムのデータ型
 *
 * `timestamp` は UTC の instant を表し、値はエポックからのマイクロ秒である。SQL の結果型の
 * `timestamp` (naive な日時) とは意味が異なるため、SQL の UTC の instant は `timestamptz`
 * として扱う。
 *
 * `date` は 1970-01-01 からの日数、`time` は真夜中からのマイクロ秒である。
 */
export type ParquetColumnType =
  | "boolean"
  | "int32"
  | "int64"
  | "float32"
  | "float64"
  | "binary"
  | "string"
  | "timestamp"
  | "date"
  | "time"
  | "variant";

/** VARIANT の Shredding で typed_value に切り出すフィールドのデータ型 */
export type ParquetShreddedColumnType = "boolean" | "int64" | "float64" | "string";

/** VARIANT の Shredding で typed_value に切り出すフィールド 1 つ分の情報 */
export interface ParquetVariantShreddedField {
  /** JSON のキー */
  readonly name: string;
  /** typed_value に書かれたデータ型 */
  readonly type: ParquetShreddedColumnType;
}

/** Footer から読み取ったカラムの情報 */
export interface ParquetColumnInfo {
  /** カラム名 */
  readonly name: string;
  /** Parquet のスキーマに記録された field ID。記録のないカラムでは省略する */
  readonly fieldId?: number;
  /** データ型 */
  readonly type: ParquetColumnType;
  /** NULL を許容するかどうか */
  readonly nullable: boolean;
  /**
   * VARIANT のカラムの Shredding の定義
   *
   * Shredding しない VARIANT のカラムと、VARIANT 以外のカラムでは省略する。
   */
  readonly shredding?: readonly ParquetVariantShreddedField[];
  /**
   * カラムの統計情報
   *
   * Variant のカラムなど、統計情報を持てないカラムでは `undefined` になる。
   */
  readonly statistics: ParquetColumnStatistics | undefined;
}

/** Footer から読み取ったカラムの統計情報 */
export interface ParquetColumnStatistics {
  /** 全ローグループの合計の、圧縮後のバイト数 */
  readonly compressedBytes: number;
  /** 値の数 (NULL を含む) */
  readonly numValues: number;
  /** NULL の数。分からない場合は `undefined` */
  readonly nullCount: number | undefined;
  /** 最小値。Parquet の PLAIN エンコードのバイト列 */
  readonly minValue: Uint8Array | undefined;
  /** 最大値。Parquet の PLAIN エンコードのバイト列 */
  readonly maxValue: Uint8Array | undefined;
}

/** 値として読み出せるカラムのデータ型 */
export type ParquetReadableColumnType = Exclude<ParquetColumnType, "variant">;

/** 値として読み出せるカラムの情報 */
export interface ParquetReadableColumnInfo {
  /** カラム名 */
  readonly name: string;
  /** データ型 */
  readonly type: ParquetReadableColumnType;
  /** NULL を許容するかどうか */
  readonly nullable: boolean;
  /** カラムの統計情報 */
  readonly statistics: ParquetColumnStatistics | undefined;
}

/** Footer から読み取ったメタデータ */
export interface ParquetFooter {
  /** 総行数 */
  readonly numRows: number;
  /** 行グループの数 */
  readonly numRowGroups: number;
  /** 行グループごとの行数 */
  readonly rowGroupRows: readonly number[];
  /** 行グループごとの、最初のページのファイル内オフセット */
  readonly rowGroupOffsets: readonly number[];
  /** Footer のメタデータのバイト数 */
  readonly footerBytes: number;
  /** カラムの定義 */
  readonly columns: readonly ParquetColumnInfo[];
}

/** 読み取りの対象 */
export type ParquetSource = Blob | ArrayBuffer | Uint8Array;

/** 列を読み出すときの設定 */
export interface ReadParquetOptions {
  /** 読み出すカラム。省略した場合はすべてのカラムを読む。VARIANT がある場合はエラー */
  readonly columns?: readonly string[];
  /** 読み出す行数の上限。既定は 1,000,000 行 */
  readonly maxRows?: number;
  /** 読み出した値の推定バイト数の合計の上限。既定は 256 MiB */
  readonly maxDecodedBytes?: number;
  /** 1 ページの展開後のバイト数の上限。既定は 16 MiB */
  readonly maxPageBytes?: number;
  /** Footer のメタデータのバイト数の上限。既定は 16 MiB */
  readonly maxFooterBytes?: number;
  /** ファイル全体のバイト数の上限。既定は 128 MiB */
  readonly maxBytes?: number;
  /**
   * ファイルの読み取りや Wasm の初期化を待つ間に中断できる。
   * 共有の初期化自体は中断せず、成否が分かった時点で元の中断理由を投げる。
   * Wasm で同期的に解析している間は中断できない。
   */
  readonly signal?: AbortSignal;
}

/** 読み出したカラム 1 つ分の共通部分 */
interface ParquetColumnDataBase {
  /** カラム名 */
  readonly name: string;
  /** 行ごとの有効フラグ。0 が NULL。NULL を許容しないカラムでは省略する */
  readonly validity?: Uint8Array;
}

/** 読み出したカラム 1 つ分 */
export type ParquetColumnData =
  | (ParquetColumnDataBase & { readonly type: "boolean"; readonly values: Uint8Array })
  | (ParquetColumnDataBase & { readonly type: "int32"; readonly values: Int32Array })
  | (ParquetColumnDataBase & { readonly type: "int64"; readonly values: BigInt64Array })
  | (ParquetColumnDataBase & { readonly type: "float32"; readonly values: Float32Array })
  | (ParquetColumnDataBase & { readonly type: "float64"; readonly values: Float64Array })
  | (ParquetColumnDataBase & { readonly type: "binary"; readonly values: readonly Uint8Array[] })
  | (ParquetColumnDataBase & { readonly type: "string"; readonly values: readonly string[] })
  | (ParquetColumnDataBase & { readonly type: "timestamp"; readonly values: BigInt64Array })
  | (ParquetColumnDataBase & { readonly type: "date"; readonly values: Int32Array })
  | (ParquetColumnDataBase & { readonly type: "time"; readonly values: BigInt64Array });

/** 読み出したカラムの値 */
export type ParquetColumnValues = ParquetColumnData["values"];

/** 列を読み出した結果 */
export interface ParquetReadResult {
  /** 実際に読み出した行数 */
  readonly numRows: number;
  /** 読み出したカラム。要求した順に並ぶ */
  readonly columns: readonly ParquetColumnData[];
  /** 行数の上限で打ち切ったかどうか */
  readonly truncated: boolean;
}

/** 読み取りの既定の行数の上限 */
const DEFAULT_MAX_ROWS = 1_000_000;

/** 読み取りの既定の、読み出した値の推定バイト数の上限 */
const DEFAULT_MAX_DECODED_BYTES = 256 * 1024 * 1024;

/** 読み取りの既定の、1 ページの展開後のバイト数の上限 */
const DEFAULT_MAX_PAGE_BYTES = 16 * 1024 * 1024;

/** 読み取りの既定の、Footer のメタデータのバイト数の上限 */
const DEFAULT_MAX_FOOTER_BYTES = 16 * 1024 * 1024;

/** 読み取りの既定の、ファイル全体のバイト数の上限 */
const DEFAULT_MAX_BYTES = 128 * 1024 * 1024;

/** wasm32 の usize で表せる最大値 */
const MAX_WASM_USIZE = 4_294_967_295;

/** Parquet の読み取りで起きた失敗の種類 */
export type ParquetErrorKind =
  | "unsupported"
  | "invalid"
  | "tooLarge"
  | "unknownColumn"
  | "unsupportedColumn";

/** Parquet を読むときに投げるエラー */
export class ParquetReadError extends Error {
  override readonly name = "ParquetReadError";
  /** 失敗の種類 */
  readonly kind: ParquetErrorKind;

  constructor(kind: ParquetErrorKind, message: string, options?: ErrorOptions) {
    super(message, options);
    this.kind = kind;
  }
}

/** 対応していない形式のファイルによるエラーかどうかを返す */
export function isUnsupportedParquetError(error: unknown): error is ParquetReadError {
  return error instanceof ParquetReadError && error.kind === "unsupported";
}

/** 壊れたファイルによるエラーかどうかを返す */
export function isInvalidParquetError(error: unknown): error is ParquetReadError {
  return error instanceof ParquetReadError && error.kind === "invalid";
}

/** 読み取りの上限を超えたエラーかどうかを返す */
export function isTooLargeParquetError(error: unknown): error is ParquetReadError {
  return error instanceof ParquetReadError && error.kind === "tooLarge";
}

/** 存在しないカラムを要求したエラーかどうかを返す */
export function isUnknownParquetColumnError(error: unknown): error is ParquetReadError {
  return error instanceof ParquetReadError && error.kind === "unknownColumn";
}

/** 読めないカラムを要求したエラーかどうかを返す */
export function isUnsupportedParquetColumnError(error: unknown): error is ParquetReadError {
  return error instanceof ParquetReadError && error.kind === "unsupportedColumn";
}

/**
 * Footer のバイト列を、末尾のバイト数と Magic Bytes を含めて読む
 *
 * @internal 配布物の公開 API には含めない。Parquet の読み取りと Footer の検査で共有する
 */
export async function readParquetTail(
  source: ParquetSource,
  options: ReadParquetOptions = {},
): Promise<{ readonly tail: Uint8Array; readonly size: number; readonly maxFooterBytes: number }> {
  const maxFooterBytes = normalizeLimit(
    options.maxFooterBytes,
    DEFAULT_MAX_FOOTER_BYTES,
    "maxFooterBytes",
  );
  const size = sourceSize(source);
  if (size < 12) {
    throw new ParquetReadError("invalid", `file is too short: size=${size}`);
  }
  options.signal?.throwIfAborted();

  // Footer の前に、ファイルの先頭の Magic Bytes も確かめる
  const head = await readSourceRange(source, 0, 4, options.signal);
  if (!isMagic(head)) {
    throw new ParquetReadError("invalid", "file does not start with the magic bytes");
  }

  const trailer = await readSourceRange(source, size - 8, size, options.signal);
  if (!isMagic(trailer.subarray(4, 8))) {
    throw new ParquetReadError("invalid", "file does not end with the magic bytes");
  }
  const trailerView = new DataView(trailer.buffer, trailer.byteOffset, trailer.byteLength);
  const footerLength = trailerView.getUint32(0, true);
  if (footerLength > maxFooterBytes) {
    throw new ParquetReadError(
      "tooLarge",
      `footer size limit exceeded: size=${footerLength}, limit=${maxFooterBytes}`,
    );
  }
  if (footerLength > size - 12) {
    throw new ParquetReadError(
      "invalid",
      `footer length exceeds the file size: size=${footerLength}, fileSize=${size}`,
    );
  }
  const footerStart = size - 8 - footerLength;
  const tail = await readSourceRange(source, footerStart, size, options.signal);
  return { tail, size, maxFooterBytes };
}

/** Footer だけを読む。ファイル全体をメモリに載せない */
export async function readParquetFooter(
  source: ParquetSource,
  options: ReadParquetOptions = {},
): Promise<ParquetFooter> {
  // 読み取りを始めた時点で開始済みの初期化があれば、その完了を待つ。待っている間に
  // 初期化が失敗しても、後から配布用の Wasm を取り直して読み取りを成功させない。
  // 中断された場合は、初期化の成否にかかわらず中断理由を返す
  const pendingInitialization = wasmReady() ? waitForWasm() : undefined;
  // 末尾の読み取りが失敗して待たない経路でも、初期化の失敗を未処理にしない
  // oxlint-disable-next-line promise/prefer-await-to-then -- 後で待つ Promise に失敗の受け皿を付ける
  void pendingInitialization?.catch(() => {});
  const { tail, size, maxFooterBytes } = await readParquetTail(source, options);
  try {
    await (pendingInitialization ?? ensurePackagedWasm());
  } finally {
    // 共有する Wasm の初期化が失敗しても、待機中に中断した読み取りには元の中断理由を返す。
    options.signal?.throwIfAborted();
  }
  let json: string;
  try {
    json = callInitializedWasm(() => wasmParquetFooter(tail, BigInt(size), maxFooterBytes));
  } catch (error) {
    throw mapWasmError(error);
  }
  return parseFooterJson(json);
}

/** 行数だけを返す。Footer だけを読む */
export async function numRows(
  source: ParquetSource,
  options: ReadParquetOptions = {},
): Promise<number> {
  const footer = await readParquetFooter(source, options);
  return footer.numRows;
}

/** 指定した列を読み出す */
export async function readParquetColumns(
  source: ParquetSource,
  options: ReadParquetOptions = {},
): Promise<ParquetReadResult> {
  const footer = await readParquetFooter(source, options);
  const maxRows = normalizeLimit(options.maxRows, DEFAULT_MAX_ROWS, "maxRows");
  const maxDecodedBytes = normalizeLimit(
    options.maxDecodedBytes,
    DEFAULT_MAX_DECODED_BYTES,
    "maxDecodedBytes",
  );
  const maxPageBytes = normalizeLimit(options.maxPageBytes, DEFAULT_MAX_PAGE_BYTES, "maxPageBytes");
  const maxBytes = normalizeLimit(options.maxBytes, DEFAULT_MAX_BYTES, "maxBytes");
  const size = sourceSize(source);
  if (size > maxBytes) {
    throw new ParquetReadError(
      "tooLarge",
      `file size limit exceeded: size=${size}, limit=${maxBytes}`,
    );
  }

  const selected = selectColumns(footer, options.columns);
  if (selected.length === 0) {
    // 列を読まない場合も、行数の打ち切りは行グループの境界に揃える
    let rows = 0;
    let truncated = false;
    for (const rowGroupRows of footer.rowGroupRows) {
      const nextRows = rows + rowGroupRows;
      if (nextRows > maxRows) {
        truncated = true;
        break;
      }
      rows = nextRows;
    }
    return { numRows: rows, columns: [], truncated };
  }

  const bytes = await readSourceAll(source, maxBytes, options.signal);
  options.signal?.throwIfAborted();
  let file: WasmParquetFile;
  try {
    file = callInitializedWasm(() => new WasmParquetFile(bytes));
  } catch (error) {
    throw mapWasmError(error);
  }
  try {
    const names = selected.map((column) => column.name);
    callInitializedWasm(() => {
      file.read(names, maxRows, maxDecodedBytes, maxPageBytes);
    });
    const readRows = file.readRows();
    const truncated = file.truncated();
    const columns: ParquetColumnData[] = [];
    for (const [index, info] of selected.entries()) {
      columns.push(readColumnData(file, info, index));
    }
    return { numRows: readRows, columns, truncated };
  } catch (error) {
    throw mapWasmError(error);
  } finally {
    try {
      callInitializedWasm(() => {
        file.free();
      });
    } catch {
      // 破棄の失敗で、元の読み取りエラーを隠さない
    }
  }
}

/** UTC のマイクロ秒を Date にする */
export function timestampToDate(microseconds: bigint): Date {
  const milliseconds = microseconds / 1000n;
  // BigInt の除算は 0 方向へ切り捨てるため、負の値では 1 ms だけ未来になるのを避ける
  const floored = microseconds % 1000n < 0n ? milliseconds - 1n : milliseconds;
  return new Date(Number(floored));
}

/** 読み取りの対象の大きさを返す */
function sourceSize(source: ParquetSource): number {
  if (source instanceof Blob) {
    return source.size;
  }
  return source.byteLength;
}

/** 読み取りの対象の、指定した範囲を返す */
async function readSourceRange(
  source: ParquetSource,
  start: number,
  end: number,
  signal: AbortSignal | undefined,
): Promise<Uint8Array> {
  signal?.throwIfAborted();
  if (source instanceof Blob) {
    const buffer = await source.slice(start, end).arrayBuffer();
    signal?.throwIfAborted();
    return new Uint8Array(buffer);
  }
  if (source instanceof Uint8Array) {
    return source.subarray(start, end);
  }
  return new Uint8Array(source, start, end - start);
}

/** 読み取りの対象の全体を返す */
async function readSourceAll(
  source: ParquetSource,
  maxBytes: number,
  signal: AbortSignal | undefined,
): Promise<Uint8Array> {
  const size = sourceSize(source);
  if (size > maxBytes) {
    throw new ParquetReadError(
      "tooLarge",
      `file size limit exceeded: size=${size}, limit=${maxBytes}`,
    );
  }
  signal?.throwIfAborted();
  if (source instanceof Blob) {
    const buffer = await source.arrayBuffer();
    signal?.throwIfAborted();
    return new Uint8Array(buffer);
  }
  if (source instanceof Uint8Array) {
    return source;
  }
  return new Uint8Array(source);
}

/** 4 バイトが Parquet の Magic Bytes かどうかを返す */
function isMagic(bytes: Uint8Array): boolean {
  return (
    bytes.length === 4 &&
    bytes[0] === 0x50 &&
    bytes[1] === 0x41 &&
    bytes[2] === 0x52 &&
    bytes[3] === 0x31
  );
}

/** 数値の上限を検証する */
function normalizeLimit(value: number | undefined, fallback: number, name: string): number {
  if (value === undefined) {
    return fallback;
  }
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_WASM_USIZE) {
    throw new RangeError(
      `invalid ${name}: expected a non-negative integer within ${MAX_WASM_USIZE}, actual=${value}`,
    );
  }
  return value;
}

/** 読み出すカラムを決める */
function selectColumns(
  footer: ParquetFooter,
  requested: readonly string[] | undefined,
): readonly ParquetReadableColumnInfo[] {
  if (requested === undefined) {
    // すべてのカラムを読む。VARIANT は初期実装では読めないため、明示的な指定を求める
    const unsupported = footer.columns.find((column) => column.type === "variant");
    if (unsupported !== undefined) {
      throw new ParquetReadError(
        "unsupportedColumn",
        `variant column is not supported: name=${unsupported.name}`,
      );
    }
    return footer.columns.filter(isReadableColumn);
  }

  const selected: ParquetReadableColumnInfo[] = [];
  for (const name of requested) {
    const info = footer.columns.find((column) => column.name === name);
    if (info === undefined) {
      throw new ParquetReadError("unknownColumn", `column is unknown: name=${name}`);
    }
    if (!isReadableColumn(info)) {
      throw new ParquetReadError(
        "unsupportedColumn",
        `variant column is not supported: name=${info.name}`,
      );
    }
    if (!selected.some((column) => column.name === info.name)) {
      selected.push(info);
    }
  }
  return selected;
}

/** VARIANT のカラム 1 つ分の、読み出した値 */
export interface ParquetVariantColumnData {
  /** カラム名 */
  readonly name: string;
  /** データ型 */
  readonly type: "variant";
  /**
   * 行ごとの有効フラグ。0 が NULL。NULL を許容しないカラムでは省略する
   *
   * `values` の行は SQL の NULL でも JSON の `null` と同じ文字列になる。
   * NULL と JSON の null を区別するにはこのフラグを見る。
   */
  readonly validity?: Uint8Array;
  /** 行ごとの JSON のテキスト */
  readonly values: readonly string[];
}

/** VARIANT のカラムを読み出した結果 */
export interface ParquetVariantReadResult {
  /** 実際に読み出した行数 */
  readonly numRows: number;
  /** 読み出したカラム。要求した順に並ぶ */
  readonly columns: readonly ParquetVariantColumnData[];
  /** 行数の上限で打ち切ったかどうか */
  readonly truncated: boolean;
}

/** 指定した VARIANT のカラムを読み出す */
export async function readParquetVariants(
  source: ParquetSource,
  options: ReadParquetOptions & { readonly columns: readonly string[] },
): Promise<ParquetVariantReadResult> {
  if (options.columns.length === 0) {
    throw new ParquetReadError("invalid", "columns must not be empty");
  }
  const footer = await readParquetFooter(source, options);
  const selected: ParquetColumnInfo[] = [];
  for (const name of options.columns) {
    const info = footer.columns.find((column) => column.name === name);
    if (info === undefined) {
      throw new ParquetReadError("unknownColumn", `column is unknown: name=${name}`);
    }
    if (info.type !== "variant") {
      throw new ParquetReadError(
        "invalid",
        `column is not variant: name=${name}, type=${info.type}`,
      );
    }
    if (!selected.some((column) => column.name === name)) {
      selected.push(info);
    }
  }
  const maxRows = normalizeLimit(options.maxRows, DEFAULT_MAX_ROWS, "maxRows");
  const maxDecodedBytes = normalizeLimit(
    options.maxDecodedBytes,
    DEFAULT_MAX_DECODED_BYTES,
    "maxDecodedBytes",
  );
  const maxPageBytes = normalizeLimit(options.maxPageBytes, DEFAULT_MAX_PAGE_BYTES, "maxPageBytes");
  const maxBytes = normalizeLimit(options.maxBytes, DEFAULT_MAX_BYTES, "maxBytes");
  const size = sourceSize(source);
  if (size > maxBytes) {
    throw new ParquetReadError(
      "tooLarge",
      `file size limit exceeded: size=${size}, limit=${maxBytes}`,
    );
  }
  const bytes = await readSourceAll(source, maxBytes, options.signal);
  options.signal?.throwIfAborted();
  let file: WasmParquetFile;
  try {
    file = callInitializedWasm(() => new WasmParquetFile(bytes));
  } catch (error) {
    throw mapWasmError(error);
  }
  try {
    const names = selected.map((column) => column.name);
    callInitializedWasm(() => {
      file.read(names, maxRows, maxDecodedBytes, maxPageBytes);
    });
    const readRows = file.readRows();
    const truncated = file.truncated();
    const columns: ParquetVariantColumnData[] = [];
    for (const [index, info] of selected.entries()) {
      // takeVariantJson がカラムを取り出すため、NULL を表す有効フラグを先に読む
      const validity = callInitializedWasm(() => file.takeColumnValidity(index));
      const values = callInitializedWasm(() => file.takeVariantJson(index));
      columns.push({
        name: info.name,
        type: "variant",
        ...(validity === undefined ? {} : { validity }),
        values,
      });
    }
    return { numRows: readRows, columns, truncated };
  } catch (error) {
    throw mapWasmError(error);
  } finally {
    try {
      callInitializedWasm(() => {
        file.free();
      });
    } catch {
      // 破棄の失敗で、元の読み取りエラーを隠さない
    }
  }
}

/** カラムの情報が、値として読み出せる型かどうかを返す */
function isReadableColumn(column: ParquetColumnInfo): column is ParquetReadableColumnInfo {
  return column.type !== "variant";
}

/** 列の値を、型ごとの関数で取り出す */
function readColumnData(
  file: WasmParquetFile,
  info: ParquetReadableColumnInfo,
  index: number,
): ParquetColumnData {
  const validity = callInitializedWasm(() => file.takeColumnValidity(index));
  const common = {
    name: info.name,
    ...(validity === undefined ? {} : { validity }),
  };
  switch (info.type) {
    case "boolean": {
      return {
        ...common,
        type: "boolean",
        values: callInitializedWasm(() => file.takeColumnBoolean(index)),
      };
    }
    case "int32": {
      return {
        ...common,
        type: "int32",
        values: callInitializedWasm(() => file.takeColumnInt32(index)),
      };
    }
    case "int64": {
      return {
        ...common,
        type: "int64",
        values: callInitializedWasm(() => file.takeColumnInt64(index)),
      };
    }
    case "float32": {
      return {
        ...common,
        type: "float32",
        values: callInitializedWasm(() => file.takeColumnFloat32(index)),
      };
    }
    case "float64": {
      return {
        ...common,
        type: "float64",
        values: callInitializedWasm(() => file.takeColumnFloat64(index)),
      };
    }
    case "string": {
      return {
        ...common,
        type: "string",
        values: callInitializedWasm(() => file.takeColumnString(index)),
      };
    }
    case "timestamp": {
      return {
        ...common,
        type: "timestamp",
        values: callInitializedWasm(() => file.takeColumnTimestamp(index)),
      };
    }
    case "date": {
      return {
        ...common,
        type: "date",
        values: callInitializedWasm(() => file.takeColumnDate(index)),
      };
    }
    case "time": {
      return {
        ...common,
        type: "time",
        values: callInitializedWasm(() => file.takeColumnTime(index)),
      };
    }
    case "binary": {
      const data = callInitializedWasm(() => file.takeColumnBinary(index));
      const lengths = callInitializedWasm(() => file.takeColumnBinaryLengths(index));
      return { ...common, type: "binary", values: splitBinary(data, lengths) };
    }
  }
}

/** 連結されたバイト列を、値ごとの長さに従って切り分ける */
function splitBinary(data: Uint8Array, lengths: Uint32Array): Uint8Array[] {
  const values: Uint8Array[] = [];
  let offset = 0;
  for (const length of lengths) {
    const end = offset + length;
    if (end > data.length) {
      throw new ParquetReadError(
        "invalid",
        `binary lengths exceed the data: offset=${offset}, length=${length}, dataLength=${data.length}`,
      );
    }
    values.push(data.subarray(offset, end));
    offset = end;
  }
  if (offset !== data.length) {
    throw new ParquetReadError(
      "invalid",
      `binary lengths do not match the data: consumed=${offset}, dataLength=${data.length}`,
    );
  }
  return values;
}

/** Footer の JSON を検証して返す */
function parseFooterJson(text: string): ParquetFooter {
  const value: unknown = JSON.parse(text);
  if (!isRecord(value)) {
    throw new ParquetReadError("invalid", "footer is not a JSON object");
  }
  const numRowsText = value["numRows"];
  if (typeof numRowsText !== "string") {
    throw new ParquetReadError("invalid", "footer numRows is not a string");
  }
  const totalRows = Number(numRowsText);
  if (!Number.isSafeInteger(totalRows) || totalRows < 0) {
    throw new ParquetReadError(
      "tooLarge",
      `footer numRows is not a safe integer: value=${numRowsText}`,
    );
  }
  const { numRowGroups } = value;
  if (typeof numRowGroups !== "number" || !Number.isSafeInteger(numRowGroups) || numRowGroups < 0) {
    throw new ParquetReadError("invalid", "footer numRowGroups is not a safe integer");
  }
  const rowGroupRowsValue = value["rowGroupRows"];
  if (!Array.isArray(rowGroupRowsValue)) {
    throw new ParquetReadError("invalid", "footer rowGroupRows is not an array");
  }
  const rowGroupRows: number[] = [];
  for (const rowGroupRowsText of rowGroupRowsValue) {
    if (typeof rowGroupRowsText !== "string") {
      throw new ParquetReadError("invalid", "footer rowGroupRows is not a string array");
    }
    const rowGroupRowsCount = Number(rowGroupRowsText);
    if (!Number.isSafeInteger(rowGroupRowsCount) || rowGroupRowsCount < 0) {
      throw new ParquetReadError("invalid", "footer rowGroupRows is not a safe integer");
    }
    rowGroupRows.push(rowGroupRowsCount);
  }
  const rowGroupOffsetsValue = value["rowGroupOffsets"];
  if (!Array.isArray(rowGroupOffsetsValue)) {
    throw new ParquetReadError("invalid", "footer rowGroupOffsets is not an array");
  }
  const rowGroupOffsets: number[] = [];
  for (const rowGroupOffsetText of rowGroupOffsetsValue) {
    if (typeof rowGroupOffsetText !== "string") {
      throw new ParquetReadError("invalid", "footer rowGroupOffsets is not a string array");
    }
    const rowGroupOffset = Number(rowGroupOffsetText);
    if (!Number.isSafeInteger(rowGroupOffset) || rowGroupOffset < 0) {
      throw new ParquetReadError("invalid", "footer rowGroupOffsets is not a safe integer");
    }
    rowGroupOffsets.push(rowGroupOffset);
  }
  const { footerBytes } = value;
  if (typeof footerBytes !== "number" || !Number.isSafeInteger(footerBytes) || footerBytes < 0) {
    throw new ParquetReadError("invalid", "footer footerBytes is not a safe integer");
  }
  const columnsValue = value["columns"];
  if (!Array.isArray(columnsValue)) {
    throw new ParquetReadError("invalid", "footer columns is not an array");
  }
  const columns: ParquetColumnInfo[] = [];
  for (const columnValue of columnsValue) {
    if (!isRecord(columnValue)) {
      throw new ParquetReadError("invalid", "footer column is not an object");
    }
    const { name, fieldId } = columnValue;
    if (typeof name !== "string") {
      throw new ParquetReadError("invalid", "footer column name is not a string");
    }
    // Parquet には Iceberg の予約 ID を使う行リネージのカラムも含まれる。
    if (
      fieldId !== undefined &&
      (typeof fieldId !== "number" || !Number.isInteger(fieldId) || fieldId <= 0)
    ) {
      throw new ParquetReadError(
        "invalid",
        `invalid footer column field id: name=${name}, expected=positive integer, actual=${JSON.stringify(fieldId)}`,
      );
    }
    const typeValue = columnValue["type"];
    if (typeof typeValue !== "string") {
      throw new ParquetReadError("invalid", "footer column type is not a string");
    }
    const { nullable } = columnValue;
    if (typeof nullable !== "boolean") {
      throw new ParquetReadError("invalid", "footer column nullable is not a boolean");
    }
    const type = parseColumnType(typeValue);
    const shredding = parseColumnShredding(columnValue, type);
    columns.push({
      name,
      ...(fieldId === undefined ? {} : { fieldId }),
      type,
      nullable,
      ...(shredding === undefined ? {} : { shredding }),
      statistics: parseColumnStatistics(columnValue),
    });
  }
  return {
    numRows: totalRows,
    numRowGroups,
    rowGroupRows,
    rowGroupOffsets,
    footerBytes,
    columns,
  };
}

/** Footer のカラムの Shredding の定義を読む。Variant 以外のカラムには付かない */
function parseColumnShredding(
  value: Record<string, unknown>,
  type: ParquetColumnType,
): readonly ParquetVariantShreddedField[] | undefined {
  const { shredding } = value;
  if (shredding === undefined) {
    return undefined;
  }
  if (type !== "variant") {
    throw new ParquetReadError(
      "invalid",
      `footer column shredding is only allowed for variant: type=${type}`,
    );
  }
  if (!Array.isArray(shredding) || shredding.length === 0) {
    throw new ParquetReadError("invalid", "footer column shredding is not a non-empty array");
  }
  const fields: ParquetVariantShreddedField[] = [];
  const names = new Set<string>();
  for (const fieldValue of shredding) {
    if (!isRecord(fieldValue)) {
      throw new ParquetReadError("invalid", "footer shredded variant field is not an object");
    }
    const { name, type: fieldType } = fieldValue;
    if (typeof name !== "string" || name === "") {
      throw new ParquetReadError(
        "invalid",
        "footer shredded variant field name is not a non-empty string",
      );
    }
    if (
      fieldType !== "boolean" &&
      fieldType !== "int64" &&
      fieldType !== "float64" &&
      fieldType !== "string"
    ) {
      throw new ParquetReadError(
        "invalid",
        `footer shredded variant field type is not supported: name=${name}, type=${JSON.stringify(fieldType)}`,
      );
    }
    if (names.has(name)) {
      throw new ParquetReadError(
        "invalid",
        `footer shredded variant field name is duplicated: name=${name}`,
      );
    }
    names.add(name);
    fields.push({ name, type: fieldType });
  }
  return fields;
}

/** Footer のカラムの統計情報を読む。統計情報を持たないカラムでは `undefined` を返す */
function parseColumnStatistics(
  value: Record<string, unknown>,
): ParquetColumnStatistics | undefined {
  const { compressedBytes } = value;
  if (compressedBytes === undefined) {
    return undefined;
  }
  const { numValues, nullCount } = value;
  return {
    compressedBytes: parseSizeText(compressedBytes, "compressedBytes"),
    numValues: parseSizeText(numValues, "numValues"),
    nullCount: parseOptionalCount(nullCount, "nullCount"),
    minValue: parseHexBytes(value["minValue"], "minValue"),
    maxValue: parseHexBytes(value["maxValue"], "maxValue"),
  };
}

/** Footer の中で省略できる、0 以上の整数を読む。null の場合は `undefined` を返す */
function parseOptionalCount(value: unknown, name: string): number | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new ParquetReadError("invalid", `footer ${name} is not a non-negative integer`);
  }
  return value;
}

/** Footer の中で文字列になった、0 以上の安全な整数を読む */
function parseSizeText(value: unknown, name: string): number {
  if (typeof value !== "string") {
    throw new ParquetReadError("invalid", `footer ${name} is not a string`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 0) {
    throw new ParquetReadError("tooLarge", `footer ${name} is not a safe integer: value=${value}`);
  }
  return number;
}

/** 16 進数の文字列をバイト列にする。null の場合は `undefined` を返す */
function parseHexBytes(value: unknown, name: string): Uint8Array | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  if (typeof value !== "string" || value.length % 2 !== 0 || !/^[0-9a-f]*$/u.test(value)) {
    throw new ParquetReadError("invalid", `footer ${name} is not a hexadecimal string`);
  }
  const bytes = new Uint8Array(value.length / 2);
  for (let index = 0; index < bytes.length; index += 1) {
    bytes[index] = Number.parseInt(value.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
}

/** JSON のオブジェクトかどうかを返す */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/** データ型の名前を、公開する型にする */
function parseColumnType(value: string): ParquetColumnType {
  switch (value) {
    case "boolean":
    case "int32":
    case "int64":
    case "float32":
    case "float64":
    case "binary":
    case "string":
    case "timestamp":
    case "date":
    case "time":
    case "variant": {
      return value;
    }
    default: {
      throw new ParquetReadError("unsupported", `unsupported column type: type=${value}`);
    }
  }
}

/** Wasm のエラーを、判別可能なエラーにする */
function mapWasmError(error: unknown): ParquetReadError {
  if (error instanceof ParquetReadError) {
    return error;
  }
  const message = error instanceof Error ? error.message : String(error);
  if (message.startsWith("unsupported parquet file:")) {
    return new ParquetReadError("unsupported", message, { cause: error });
  }
  if (message.startsWith("invalid parquet file:")) {
    return new ParquetReadError("invalid", message, { cause: error });
  }
  if (
    message.startsWith("footer size limit exceeded:") ||
    message.startsWith("page is too large:") ||
    message.startsWith("decoded bytes limit exceeded:") ||
    message.startsWith("row group has too many rows:")
  ) {
    return new ParquetReadError("tooLarge", message, { cause: error });
  }
  if (message.startsWith("column is unknown:")) {
    return new ParquetReadError("unknownColumn", message, { cause: error });
  }
  if (message.startsWith("unexpected column type:")) {
    return new ParquetReadError("unsupportedColumn", message, { cause: error });
  }
  return new ParquetReadError("invalid", message, { cause: error });
}

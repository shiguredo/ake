// SQL の実行結果の型。

/**
 * 結果のカラムの型
 *
 * `timestamp` はタイムゾーンを持たない naive な日時、`timestamptz` は UTC の instant を
 * 表す。どちらの値もエポックからのマイクロ秒を `BigInt64Array` で返す。
 * `date` は 1970-01-01 からの日数を `Int32Array`、`time` は真夜中からのマイクロ秒を
 * `BigInt64Array` で返す。`interval` は DuckDB の INTERVAL 表記の文字列を返す。
 * `decimal` はスケールを保った 10 進の文字列を返す。
 * `list` は JSON の配列の文字列を返す。
 */
export type QueryColumnType =
  | "boolean"
  | "int32"
  | "int64"
  | "int128"
  | "decimal"
  | "list"
  | "float32"
  | "float64"
  | "string"
  | "binary"
  | "timestamp"
  | "timestamptz"
  | "date"
  | "time"
  | "interval"
  | "null";

/** 結果のカラムの値 */
export type QueryColumnValues =
  | Uint8Array
  | Int32Array
  | BigInt64Array
  | readonly bigint[]
  | Float32Array
  | Float64Array
  | readonly string[]
  | readonly Uint8Array[];

/** 結果の 1 カラム */
export interface QueryColumn {
  /** カラム名 */
  readonly name: string;
  /** カラムの型 */
  readonly type: QueryColumnType;
  /** 行ごとの値。NULL の行にも要素があり、内容は意味を持たない */
  readonly values: QueryColumnValues;
  /**
   * 行ごとの有効フラグ
   *
   * 1 なら値があり、0 なら NULL である。NULL が 1 つもない列では省略する。
   */
  readonly validity?: Uint8Array;
}

/** SQL の実行結果 */
export interface QueryResult {
  /** 行数 */
  readonly rowCount: number;
  /** カラムの並び */
  readonly columns: readonly QueryColumn[];
}

/** `Store.query()` のオプション */
export interface QueryOptions {
  /** 実行を中止するためのシグナル */
  readonly signal?: AbortSignal | undefined;
  /** 読み出す行数の上限。既定値は 1,000,000 */
  readonly maxRows?: number | undefined;
  /** 読み出した値が占める推定バイト数の上限。既定値は 256 MiB */
  readonly maxBytes?: number | undefined;
  /** 1 ページの展開後のバイト数の上限。既定値は 16 MiB */
  readonly maxPageBytes?: number | undefined;
  /** 1 つのファイルのバイト数の上限。既定値は 128 MiB */
  readonly maxFileBytes?: number | undefined;
}

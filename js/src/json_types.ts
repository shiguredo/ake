// JSON のテキストを行として取り込むテーブルの定義 (型のみ)。
//
// 高レベル API と低レベル API の両方が、この型だけを参照する。

/**
 * JSON の値を写す先の、型付きのカラムのデータ型
 *
 * - `boolean`: JSON の真偽値
 * - `int64`: 小数点も指数も含まない JSON の数値。符号付き 64 bit に収まらない値は拒否する
 * - `float64`: JSON の数値
 * - `string`: JSON の文字列
 * - `timestampRfc3339`: RFC 3339 の文字列 (`"2026-12-01T09:00:00.123+09:00"`)
 * - `timestampUnixSeconds`: 1970-01-01T00:00:00 (UTC) からの秒数を表す数値
 * - `timestampUnixMilliseconds`: 1970-01-01T00:00:00 (UTC) からのミリ秒数を表す数値
 *
 * 時刻は、UTC のマイクロ秒として保存する。マイクロ秒より細かい桁は切り捨てる。
 * 数値が秒かミリ秒かは値から確実には区別できないため、推測せずにカラムごとに指定する。
 */
export type JsonValueType =
  | "boolean"
  | "int64"
  | "float64"
  | "string"
  | "timestampRfc3339"
  | "timestampUnixSeconds"
  | "timestampUnixMilliseconds";

/**
 * JSON の値を写す先の、型付きのカラムのデータ型
 *
 * 末尾に `?` を付けると NULL を許容するカラムになる。
 */
export type JsonColumnType = JsonValueType | `${JsonValueType}?`;

/** JSON のキー 1 つから型付きのカラム 1 つへの対応 */
export interface JsonColumn {
  /** 値を探す、最上位のオブジェクトのキー */
  readonly key: string;
  /** 写す先のカラムのデータ型 */
  readonly type: JsonColumnType;
}

/**
 * JSON のテキストを行として取り込むテーブルの定義
 *
 * 型付きのカラムが先に並び、VARIANT のカラムが最後に並ぶ。payload のカラムは
 * テキストの全体を保持する。
 */
export interface JsonSchema {
  /** 型付きのカラム。キーがカラム名である */
  readonly columns: Readonly<Record<string, JsonColumn>>;
  /** テキストの全体を入れる、VARIANT のカラムの名前 */
  readonly payload: string;
  /**
   * VARIANT のカラムで Shredding する JSON のキー
   *
   * キーは `columns` で宣言した型付きのカラムのものでなければならない。指定したキーの値は、
   * VARIANT のカラムの `typed_value` としても書く。省略した場合は Shredding しない。
   *
   * 時刻のカラムのキーは指定できない。VARIANT の値は時刻ではなく文字列や数値で持つため、
   * 仕様の `typed_value` (時刻を表す整数) へは切り出せない。
   *
   * 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding"。
   */
  readonly shredded?: readonly string[];
}

/** 型付きのカラム 1 つ分の、検証済みの定義 */
export interface JsonColumnDefinition {
  /** 写す先のカラム名 */
  readonly name: string;
  /** 値を探す、最上位のオブジェクトのキー */
  readonly key: string;
  readonly type: JsonValueType;
  /** NULL を許容するかどうか */
  readonly nullable: boolean;
}

/** JSON のテキストの並びをワーカーへ送る関数 */
export type SendJson = (table: string, texts: string[]) => void;

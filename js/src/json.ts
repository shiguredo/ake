// JSON のテキストを行として取り込むテーブルの定義と、テキストを追加する公開 API を定義する。

/** JSON の値を写す先の、型付きのカラムの値のデータ型 */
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
 * テーブルのカラムは、`columns` に列挙した順に型付きのカラムが並び、最後に `payload` の
 * 名前を持つ VARIANT のカラムが並ぶ。VARIANT のカラムにはテキストの全体が入るため、
 * 型付きのカラムへ写した値も、元の表記のまま残る。
 */
export interface JsonSchema {
  /**
   * 型付きのカラム。キーがカラム名である
   *
   * 時刻や種別のように、検索の条件によく使う値を指定する。空でもよい。
   */
  readonly columns: Readonly<Record<string, JsonColumn>>;
  /** テキストの全体を入れる、VARIANT のカラムの名前 */
  readonly payload: string;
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

/** NULL を許容するカラムのデータ型の末尾に付ける記号 */
const NULLABLE_SUFFIX = "?";

/** 値のデータ型として使える文字列の一覧 */
const JSON_VALUE_TYPES: ReadonlySet<string> = new Set<JsonValueType>([
  "boolean",
  "int64",
  "float64",
  "string",
  "timestampRfc3339",
  "timestampUnixSeconds",
  "timestampUnixMilliseconds",
]);

/** 値が、値のデータ型を表す文字列かどうかを判定する */
function isJsonValueType(value: unknown): value is JsonValueType {
  return typeof value === "string" && JSON_VALUE_TYPES.has(value);
}

/**
 * テーブルの定義を検証し、型付きのカラムの並びにする
 *
 * カラム名が空である、VARIANT のカラムと同じ名前である、キーが文字列ではない、
 * データ型が正しくない場合は例外を投げる。
 */
export function jsonColumnsOf(schema: JsonSchema): JsonColumnDefinition[] {
  const payload: unknown = schema.payload;
  if (typeof payload !== "string" || payload === "") {
    throw new RangeError(
      `invalid payload column name: expected a non-empty string, actual=${JSON.stringify(payload)}`,
    );
  }
  const columns: JsonColumnDefinition[] = [];
  for (const [name, column] of Object.entries(schema.columns)) {
    if (name === "") {
      throw new RangeError("invalid column name: expected a non-empty string, actual=''");
    }
    if (name === payload) {
      throw new RangeError(
        `invalid column name: expected a name other than the payload column, actual=${JSON.stringify(name)}`,
      );
    }
    const key: unknown = column.key;
    if (typeof key !== "string") {
      throw new TypeError(
        `invalid json key: column=${name}, expected a string, actual=${typeof key}`,
      );
    }
    const text: unknown = column.type;
    const nullable = typeof text === "string" && text.endsWith(NULLABLE_SUFFIX);
    const type = nullable ? text.slice(0, -NULLABLE_SUFFIX.length) : text;
    if (!isJsonValueType(type)) {
      throw new TypeError(
        `invalid column type: column=${name}, expected one of ${[...JSON_VALUE_TYPES].join("|")} with an optional "?" suffix, actual=${JSON.stringify(text)}`,
      );
    }
    columns.push({ name, key, type, nullable });
  }
  return columns;
}

/**
 * JSON のテキストを行として取り込むテーブル
 *
 * `Store.jsonTable()` で取得する。追加した行はコミットするまで永続化されない。
 */
export class JsonTable {
  /** テーブルの名前 */
  readonly name: string;
  readonly #send: SendJson;
  readonly #batchRows: () => number;
  /** まだワーカーへ送っていないテキスト */
  #texts: string[] = [];

  /** @internal `Store.jsonTable()` から呼び出す */
  constructor(name: string, batchRows: () => number, send: SendJson) {
    this.name = name;
    this.#batchRows = batchRows;
    this.#send = send;
  }

  /**
   * JSON のテキスト 1 件を、1 行として追加する
   *
   * テキストはいったんメインスレッドに溜め、一定の件数または時間ごとにまとめてワーカーへ送る。
   * JSON としての解釈と、型付きのカラムへ値を写す処理は、ワーカーの中で行う。
   *
   * 行にできないテキストは保存されず、`Store.onDropped` で理由とともに知らされる。
   * JSON として正しくない場合、キーが重複している場合、NULL を許容しないカラムへ写す値が
   * ない場合、値の種類やその表記がカラムのデータ型に合わない場合がこれに当たる。
   * 行にできないテキストがあっても、同じときに追加した他のテキストは保存される。
   *
   * 文字列ではない値を渡した場合は例外を投げる。
   */
  appendJson(text: string): void {
    const value: unknown = text;
    if (typeof value !== "string") {
      throw new TypeError(`invalid json text: expected a string, actual=${typeof value}`);
    }
    this.#texts.push(value);
    if (this.#texts.length >= this.#batchRows()) {
      this.flush();
    }
  }

  /**
   * メインスレッドに溜まっているテキストをワーカーへ送る
   *
   * コミットの前には自動で呼ばれるため、通常は呼び出す必要はない。
   */
  flush(): void {
    if (this.#texts.length === 0) {
      return;
    }
    const texts = this.#texts;
    this.#texts = [];
    this.#send(this.name, texts);
  }
}

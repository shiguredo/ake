// JSON のテキストを行として取り込むテーブルの公開 API を定義する。

import type { JsonColumnDefinition, JsonSchema, JsonValueType, SendJson } from "./json_types.ts";
import { RESERVED_COLUMN_NAMES } from "./schema.ts";

export type {
  JsonColumn,
  JsonColumnDefinition,
  JsonColumnType,
  JsonSchema,
  JsonValueType,
  SendJson,
} from "./json_types.ts";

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
  if (RESERVED_COLUMN_NAMES.has(payload.toLowerCase())) {
    throw new RangeError(
      `invalid payload column name: name is reserved by Ake: column=${JSON.stringify(payload)}`,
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
    if (RESERVED_COLUMN_NAMES.has(name.toLowerCase())) {
      throw new RangeError(
        `invalid column name: name is reserved by Ake: column=${JSON.stringify(name)}`,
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
 * Shredding するキーを検証して返す
 *
 * 指定がなければ空の並びを返す。キーが文字列ではない、同じキーを 2 つ以上指定した、
 * 型付きのカラムにないキーを指定した、時刻のカラムのキーを指定した場合は例外を投げる。
 */
export function jsonShreddedKeysOf(
  schema: JsonSchema,
  columns: readonly JsonColumnDefinition[],
): string[] {
  const keys: unknown = schema.shredded;
  if (keys === undefined) {
    return [];
  }
  if (!Array.isArray(keys)) {
    throw new TypeError(
      `invalid shredded keys: expected an array of strings, actual=${typeof keys}`,
    );
  }
  const shredded: string[] = [];
  for (const [index, key] of keys.entries()) {
    if (typeof key !== "string") {
      throw new TypeError(
        `invalid shredded key: expected a string, index=${index}, actual=${typeof key}`,
      );
    }
    if (shredded.includes(key)) {
      throw new RangeError(`invalid shredded key: key is duplicated, key=${JSON.stringify(key)}`);
    }
    const column = columns.find((definition) => definition.key === key);
    if (column === undefined) {
      throw new RangeError(
        `invalid shredded key: key has no typed column, key=${JSON.stringify(key)}`,
      );
    }
    if (column.type.startsWith("timestamp")) {
      throw new RangeError(
        `invalid shredded key: timestamp columns cannot be shredded, key=${JSON.stringify(key)}`,
      );
    }
    shredded.push(key);
  }
  return shredded;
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
  readonly #ensureOpen: () => void;
  /** まだワーカーへ送っていないテキスト */
  #texts: string[] = [];

  /** @internal `Store.jsonTable()` から呼び出す */
  constructor(name: string, batchRows: () => number, send: SendJson, ensureOpen: () => void) {
    this.name = name;
    this.#batchRows = batchRows;
    this.#send = send;
    this.#ensureOpen = ensureOpen;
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
    this.#ensureOpen();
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
    this.#ensureOpen();
    if (this.#texts.length === 0) {
      return;
    }
    const texts = this.#texts;
    this.#texts = [];
    this.#send(this.name, texts);
  }
}

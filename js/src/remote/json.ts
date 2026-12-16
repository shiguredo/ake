// oxlint-disable unicorn/no-null -- JSON の null を表現するため
//
// 64 bit の整数を失わずに JSON を読み書きする。
//
// Iceberg の REST の応答には、スナップショット ID や sequence number のように
// JavaScript の number では正確に表せない整数が含まれる。整数は安全な範囲なら
// number、そうでなければ bigint として読み、書き出すときは bigint を引用符なしの
// 整数にする。それ以外の値は JSON の規則に従う。

/** JSON の値。整数のうち安全な範囲を超えるものは bigint で表す */
export type JsonValue =
  | null
  | boolean
  | string
  | number
  | bigint
  | readonly JsonValue[]
  | JsonObject;

/** JSON のオブジェクト。キーの順は入力の順を保つ */
export interface JsonObject {
  readonly [key: string]: JsonValue;
}

/** number で正確に表せる整数の最大値 */
const MAX_SAFE_INTEGER = BigInt(Number.MAX_SAFE_INTEGER);

/** number で正確に表せる整数の最小値 */
const MIN_SAFE_INTEGER = BigInt(Number.MIN_SAFE_INTEGER);

/** JSON の数値の並び。整数かどうかは小数部と指数部の有無で判定する */
const NUMBER_PATTERN = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/u;

/** JSON の文字列に含まれる、そのままでは書けない文字の判定 */
const CONTROL_CHARACTER_LIMIT = 0x20;

/** JSON の 4 桁の 16 進数 */
const HEX_DIGITS = 4;

/** 16 進数の文字列かどうか */
const HEX_PATTERN = /^[0-9a-fA-F]{4}$/u;

/** JSON の文字列を読み解くときの、空白を飛ばす対象 */
function isWhitespace(character: string | undefined): boolean {
  return character === " " || character === "\t" || character === "\n" || character === "\r";
}

/** JSON を読む位置と文字列を持つ読み取り器 */
class JsonReader {
  readonly #text: string;
  #position = 0;

  constructor(text: string) {
    this.#text = text;
  }

  /** 値を 1 つ読み、末尾に余分な文字がないことを確かめる */
  read(): JsonValue {
    this.#skipWhitespace();
    const value = this.#readValue();
    this.#skipWhitespace();
    if (this.#position !== this.#text.length) {
      throw this.#error("unexpected trailing characters");
    }
    return value;
  }

  /** 現在位置の文字を返す */
  #peek(): string | undefined {
    return this.#text[this.#position];
  }

  /** 空白文字を飛ばす */
  #skipWhitespace(): void {
    while (isWhitespace(this.#peek())) {
      this.#position += 1;
    }
  }

  /** 解釈に失敗したことを表す例外を作る */
  #error(message: string): SyntaxError {
    return new SyntaxError(`invalid JSON: ${message} at position ${this.#position}`);
  }

  /** 現在位置の値を読む */
  #readValue(): JsonValue {
    const character = this.#peek();
    if (character === undefined) {
      throw this.#error("unexpected end of input");
    }
    if (character === "{") {
      return this.#readObject();
    }
    if (character === "[") {
      return this.#readArray();
    }
    if (character === '"') {
      return this.#readString();
    }
    if (character === "t") {
      return this.#readLiteral("true", true);
    }
    if (character === "f") {
      return this.#readLiteral("false", false);
    }
    if (character === "n") {
      return this.#readLiteral("null", null);
    }
    if (character === "-" || (character >= "0" && character <= "9")) {
      return this.#readNumber();
    }
    throw this.#error(`unexpected character ${JSON.stringify(character)}`);
  }

  /** 文字列のリテラルを読む */
  #readLiteral(text: string, value: JsonValue): JsonValue {
    if (!this.#text.startsWith(text, this.#position)) {
      throw this.#error(`expected ${text}`);
    }
    this.#position += text.length;
    return value;
  }

  /** 文字列を読む。エスケープを解き、制御文字を拒否する */
  #readString(): string {
    if (this.#peek() !== '"') {
      throw this.#error("expected a string");
    }
    this.#position += 1;
    let result = "";
    while (true) {
      const character = this.#text[this.#position];
      if (character === undefined) {
        throw this.#error("unterminated string");
      }
      this.#position += 1;
      if (character === '"') {
        return result;
      }
      if (character === "\\") {
        result += this.#readEscape();
      } else {
        const codePoint = character.codePointAt(0);
        if (codePoint === undefined || codePoint < CONTROL_CHARACTER_LIMIT) {
          throw this.#error("control character in string");
        }
        result += character;
      }
    }
  }

  /** 文字列の中のエスケープを 1 つ読む */
  #readEscape(): string {
    const escape = this.#text[this.#position];
    if (escape === undefined) {
      throw this.#error("unterminated escape");
    }
    this.#position += 1;
    switch (escape) {
      case '"': {
        return '"';
      }
      case "\\": {
        return "\\";
      }
      case "/": {
        return "/";
      }
      case "b": {
        return "\b";
      }
      case "f": {
        return "\f";
      }
      case "n": {
        return "\n";
      }
      case "r": {
        return "\r";
      }
      case "t": {
        return "\t";
      }
      case "u": {
        const digits = this.#text.slice(this.#position, this.#position + HEX_DIGITS);
        if (!HEX_PATTERN.test(digits)) {
          throw this.#error("invalid unicode escape");
        }
        this.#position += HEX_DIGITS;
        return String.fromCodePoint(Number.parseInt(digits, 16));
      }
      default: {
        throw this.#error(`invalid escape ${JSON.stringify(escape)}`);
      }
    }
  }

  /** 数値を読む。整数で安全な範囲を超えるものは bigint にする */
  #readNumber(): JsonValue {
    const match = NUMBER_PATTERN.exec(this.#text.slice(this.#position));
    if (match === null) {
      throw this.#error("invalid number");
    }
    const [lexeme] = match;
    if (lexeme === undefined) {
      throw this.#error("invalid number");
    }
    this.#position += lexeme.length;
    if (!/[.eE]/u.test(lexeme)) {
      const integer = BigInt(lexeme);
      if (integer >= MIN_SAFE_INTEGER && integer <= MAX_SAFE_INTEGER) {
        // -0 を -0 のまま返すため、数値の文字列から number を作る
        return Number(lexeme);
      }
      return integer;
    }
    return Number(lexeme);
  }

  /** 配列を読む */
  #readArray(): JsonValue[] {
    this.#position += 1;
    this.#skipWhitespace();
    const values: JsonValue[] = [];
    if (this.#peek() === "]") {
      this.#position += 1;
      return values;
    }
    while (true) {
      values.push(this.#readValue());
      this.#skipWhitespace();
      const character = this.#peek();
      if (character === ",") {
        this.#position += 1;
        this.#skipWhitespace();
        // 末尾のカンマは認めない。次の値の読み取りで失敗する
      } else if (character === "]") {
        this.#position += 1;
        return values;
      } else {
        throw this.#error("expected ',' or ']'");
      }
    }
  }

  /** オブジェクトを読む。__proto__ のようなキーでもプロトタイプを変えない */
  #readObject(): JsonObject {
    this.#position += 1;
    this.#skipWhitespace();
    const entries: [string, JsonValue][] = [];
    if (this.#peek() === "}") {
      this.#position += 1;
      return Object.fromEntries(entries);
    }
    while (true) {
      if (this.#peek() !== '"') {
        throw this.#error("expected an object key");
      }
      const key = this.#readString();
      this.#skipWhitespace();
      if (this.#peek() !== ":") {
        throw this.#error("expected ':'");
      }
      this.#position += 1;
      this.#skipWhitespace();
      const value = this.#readValue();
      entries.push([key, value]);
      this.#skipWhitespace();
      const character = this.#peek();
      if (character === ",") {
        this.#position += 1;
        this.#skipWhitespace();
      } else if (character === "}") {
        this.#position += 1;
        return Object.fromEntries(entries);
      } else {
        throw this.#error("expected ',' or '}'");
      }
    }
  }
}

/**
 * JSON のテキストを読む
 *
 * 安全な整数の範囲を超える整数は bigint として返す。構文が正しくなければ
 * SyntaxError を投げる。
 */
export function parseJson(text: string): JsonValue {
  return new JsonReader(text).read();
}

/** 値を JSON の文字列にする。bigint は引用符を付けずに整数として書く */
export function stringifyJson(value: unknown): string {
  const active = new Set<object>();
  const text = writeJson(value, active);
  if (text === undefined) {
    throw new TypeError("value cannot be represented as JSON");
  }
  return text;
}

/**
 * 値を JSON の文字列にする
 *
 * オブジェクトのプロパティは JSON.stringify と同じように扱い、undefined の
 * プロパティは省き、配列の undefined と関数は null にする。循環参照は拒否する。
 */
function writeJson(value: unknown, active: Set<object>): string | undefined {
  if (value === null) {
    return "null";
  }
  switch (typeof value) {
    case "boolean": {
      return value ? "true" : "false";
    }
    case "string": {
      return JSON.stringify(value);
    }
    case "number": {
      if (!Number.isFinite(value)) {
        throw new TypeError("JSON cannot represent a non-finite number");
      }
      // JSON.stringify と同じく、-0 は 0 として書く
      return Object.is(value, -0) ? "0" : JSON.stringify(value);
    }
    case "bigint": {
      return value.toString();
    }
    case "undefined":
    case "function":
    case "symbol": {
      return undefined;
    }
    case "object": {
      break;
    }
    default: {
      throw new TypeError(`value cannot be represented as JSON: type=${typeof value}`);
    }
  }
  if (active.has(value)) {
    throw new TypeError("JSON cannot represent a circular reference");
  }
  active.add(value);
  try {
    if (Array.isArray(value)) {
      const items = value.map((item: unknown) => writeJson(item, active) ?? "null");
      return `[${items.join(",")}]`;
    }
    const entries: string[] = [];
    for (const key of Object.keys(value)) {
      const member = Reflect.get(value, key) as unknown;
      const text = writeJson(member, active);
      if (text !== undefined) {
        entries.push(`${JSON.stringify(key)}:${text}`);
      }
    }
    return `{${entries.join(",")}}`;
  } finally {
    active.delete(value);
  }
}

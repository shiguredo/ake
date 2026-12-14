// Ake の Parquet が使う Thrift Compact Protocol のうち、配置の変更に必要な部分だけを扱う。
// スキーマ、統計値、エンコーディングなど、変更しないフィールドは元のバイト列を使う。
// 根拠: Apache Thrift の Thrift Compact protocol encoding の Struct、Field、List and Set 節。
// 仕様の改訂により将来変更される可能性がある。

const I16 = 4;
const I32 = 5;
const I64 = 6;
const LIST = 9;
const STRUCT = 12;

export function check(valid: boolean): asserts valid {
  if (!valid) {
    throw new Error("invalid parquet encryption format");
  }
}

export function join(parts: readonly Uint8Array[]): Uint8Array<ArrayBuffer> {
  const bytes = new Uint8Array(parts.reduce((sum, part) => sum + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.byteLength;
  }
  return bytes;
}

/** サイズ、位置、序数はすべて非負。ZigZag では最下位ビットが 0 になる */
export function encodeInteger(value: number): Uint8Array<ArrayBuffer> {
  let remaining = value * 2;
  check(value >= 0 && Number.isSafeInteger(remaining));
  const bytes: number[] = [];
  while (remaining >= 128) {
    bytes.push((remaining % 128) + 128);
    remaining = Math.floor(remaining / 128);
  }
  return Uint8Array.of(...bytes, remaining);
}

/** 入力の数値を読み、書き換えが必要なら出力時に新しい値を使う */
interface IntegerField {
  value: number;
}

/**
 * 入力順にフィールドを読みながら、置換する区間だけを記録する。
 * 出力位置はページの処理後に決まるため、整数の再エンコードは finish まで遅らせる。
 */
export class CompactEditor {
  readonly #bytes: Uint8Array;
  readonly #parts: (Uint8Array | IntegerField)[] = [];
  #offset = 0;
  #copied = 0;

  constructor(bytes: Uint8Array) {
    this.#bytes = bytes;
  }

  get offset(): number {
    return this.#offset;
  }

  #byte(): number {
    const value = this.#bytes[this.#offset++];
    check(value !== undefined);
    return value;
  }

  #varint(): number {
    let value = 0;
    for (let scale = 1; scale <= Number.MAX_SAFE_INTEGER; scale *= 128) {
      const byte = this.#byte();
      value += (byte & 127) * scale;
      check(Number.isSafeInteger(value));
      if (byte < 128) {
        return value;
      }
    }
    throw new Error("invalid parquet varint");
  }

  #list(): { type: number; count: number } {
    const header = this.#byte();
    const type = header & 15;
    const count = header >> 4 === 15 ? this.#varint() : header >> 4;
    // Ake のリスト要素はどれも最低 1 バイトを消費する。
    check(
      (type === STRUCT || type === I32 || type === 8) && count <= this.#bytes.length - this.#offset,
    );
    return { type, count };
  }

  /** フィールドの上位 4 ビットは直前の ID との差。VARIANT のように ID を別に書く場合もある */
  #field(previous: number): { id: number; type: number } {
    const header = this.#byte();
    const delta = header >> 4;
    const id = delta === 0 ? this.#varint() / 2 : previous + delta;
    check(Number.isInteger(id) && id > previous && id <= 32_767);
    return { id, type: header & 15 };
  }

  #skip(type: number, depth: number): void {
    check(depth <= 16);
    switch (type) {
      case 1:
      case 2: {
        // 真偽値は型 ID だけで表す。
        return;
      }
      case 3: {
        this.#byte();
        return;
      }
      case I16:
      case I32:
      case I64: {
        this.#varint();
        return;
      }
      case 8: {
        const length = this.#varint();
        check(length <= this.#bytes.length - this.#offset);
        this.#offset += length;
        return;
      }
      case LIST: {
        const list = this.#list();
        for (let index = 0; index < list.count; index += 1) {
          this.#skip(list.type, depth + 1);
        }
        return;
      }
      case STRUCT: {
        this.end(0, depth + 1);
        return;
      }
      default: {
        throw new Error("unsupported parquet field type");
      }
    }
  }

  /** 構造体の残りを読み飛ばし、終端の STOP を消費する */
  end(previous: number, depth = 0): void {
    let last = previous;
    while (this.#bytes[this.#offset] !== 0) {
      const field = this.#field(last);
      this.#skip(field.type, depth);
      last = field.id;
    }
    this.#offset += 1;
  }

  /** 指定したフィールドまで読み進める。Ake は ID の昇順に書く */
  #seek(previous: number, id: number, type: number): void {
    let last = previous;
    while (this.#bytes[this.#offset] !== 0) {
      const field = this.#field(last);
      if (field.id === id) {
        check(field.type === type);
        return;
      }
      check(field.id < id);
      this.#skip(field.type, 0);
      last = field.id;
    }
    throw new Error("missing parquet field");
  }

  /** 省略可能なフィールドの有無を、読み取り位置を進めずに調べる */
  nextIs(previous: number, id: number): boolean {
    if (this.#bytes[this.#offset] === 0) {
      return false;
    }
    const start = this.#offset;
    const field = this.#field(previous);
    this.#offset = start;
    return field.id === id;
  }

  /** ローグループと列のリスト。追加認証データの序数は非負の i16 に収まる必要がある */
  structList(id: number): number {
    this.#seek(0, id, LIST);
    const { type, count } = this.#list();
    check(type === STRUCT && count <= 32_768);
    return count;
  }

  struct(id: number): void {
    this.#seek(0, id, STRUCT);
  }

  /** ページヘッダーの整数は i32、Footer にあるサイズと位置は i64 */
  integer(previous: number, id: number, type: "i32" | "i64"): IntegerField {
    this.#seek(previous, id, type === "i32" ? I32 : I64);
    const start = this.#offset;
    const value = this.#varint() / 2;
    check(Number.isInteger(value) && (type === "i64" || value <= 2_147_483_647));
    const field = { value };
    this.#replace(start, field);
    return field;
  }

  #replace(start: number, replacement: Uint8Array | IntegerField): void {
    this.#parts.push(this.#bytes.subarray(this.#copied, start), replacement);
    this.#copied = this.#offset;
  }

  /** 構造体の末尾のフィールドを追加、または内容を照合してから取り除く */
  suffix(field: Uint8Array, remove: boolean): void {
    const start = this.#offset;
    if (remove) {
      check(field.every((byte) => this.#byte() === byte));
    }
    this.#replace(start, remove ? new Uint8Array() : field);
    check(this.#byte() === 0);
  }

  finish(): Uint8Array<ArrayBuffer> {
    const parts = this.#parts.map((part) =>
      part instanceof Uint8Array ? part : encodeInteger(part.value),
    );
    parts.push(this.#bytes.subarray(this.#copied, this.#offset));
    return join(parts);
  }
}

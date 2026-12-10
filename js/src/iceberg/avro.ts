// Apache Avro の Object Container File (OCF) を、Iceberg の manifest を書くために
// 必要な範囲で実装する。
//
// 根拠: Apache Avro Specification 1.12.0 の "Object Container Files" 節と
// "Binary Encoding" 節。仕様はバージョン付きだが、将来変更される可能性はある。
//
// この実装は汎用の Avro 実装ではない。Iceberg の manifest と manifest list を書くために、
// 次の制限を置いている。
//
// - codec は null のみであり、圧縮しない
// - OCF のブロックは 1 つだけである
// - スキーマは呼び出し側が渡す固定のものであり、スキーマから汎用に値を組み立てない

/**
 * Avro のバイナリ表現を組み立てるバッファ
 *
 * Avro の int と long は同じ可変長整数の表現を使う。値は 64 bit の範囲に収める。
 */
export class AvroBuffer {
  readonly #bytes: number[] = [];

  /** 1 バイトを書く */
  writeByte(value: number): void {
    this.#bytes.push(value & 255);
  }

  /** バイト列を書く */
  writeBytes(value: Uint8Array): void {
    for (const byte of value) {
      this.#bytes.push(byte);
    }
  }

  /**
   * Avro の long を zigzag 符号化して書く
   *
   * 符号なしの値は 2 倍、負の値は 1 の補数を使って絶対値を表現する。Avro の仕様では
   * 64 bit の符号付き整数を可変長で書く。
   */
  writeLong(value: bigint): void {
    let remaining = (value << 1n) ^ (value >> 63n);
    while (remaining > 127n) {
      this.writeByte(Number((remaining & 127n) | 128n));
      remaining >>= 7n;
    }
    this.writeByte(Number(remaining));
  }

  /** Avro の int を書く。int と long は同じ可変長整数の表現を使う */
  writeInt(value: number): void {
    this.writeLong(BigInt(value));
  }

  /** Avro の string を書く。長さは UTF-8 にしたときのバイト数である */
  writeString(value: string): void {
    const encoded = new TextEncoder().encode(value);
    this.writeLong(BigInt(encoded.length));
    this.writeBytes(encoded);
  }

  /** Avro の boolean を書く */
  writeBoolean(value: boolean): void {
    this.writeByte(value ? 1 : 0);
  }

  /** union の null を書く。union の先頭が null であるスキーマだけで使う */
  writeNull(): void {
    this.writeLong(0n);
  }

  /** Avro の array を書き始める。要素は呼び出し側が続けて書く */
  writeArrayStart(count: number): void {
    this.writeLong(BigInt(count));
  }

  /** Avro の array を書き終える。要素のあとに 0 を書く */
  writeArrayEnd(): void {
    this.writeLong(0n);
  }

  /** 書き込んだ内容をバイト列にする */
  toUint8Array(): Uint8Array {
    return Uint8Array.from(this.#bytes);
  }
}

/** OCF に書く内容 */
export interface ObjectContainerFile {
  /** OCF のヘッダーに書く Avro スキーマ */
  readonly schema: string;
  /** OCF のヘッダーに書く追加のメタデータ */
  readonly metadata: ReadonlyMap<string, string>;
  /** ブロックに書くレコード。それぞれが Avro のバイナリ表現である */
  readonly records: readonly Uint8Array[];
}

/**
 * OCF のヘッダーのメタデータを書く
 *
 * Avro の map は、要素数の符号付き可変長整数、キーと値の並び、0 の順に書く。
 * 値の型は bytes だが、表現は string と同じ長さ付きのバイト列である。
 */
function writeMetadata(buffer: AvroBuffer, metadata: ReadonlyMap<string, string>): void {
  buffer.writeLong(BigInt(metadata.size));
  for (const [key, value] of metadata) {
    buffer.writeString(key);
    buffer.writeString(value);
  }
  buffer.writeLong(0n);
}

/**
 * OCF を組み立てる
 *
 * ヘッダーは magic、メタデータ、同期マーカーである。その後に、レコード数とブロックの
 * バイト数を持つブロックを 1 つ書き、最後に同期マーカーをもう一度書く。
 */
export function writeObjectContainerFile(container: ObjectContainerFile): Uint8Array {
  const metadata = new Map<string, string>([
    ...container.metadata.entries(),
    ["avro.schema", container.schema],
    ["avro.codec", "null"],
  ]);

  const sync = crypto.getRandomValues(new Uint8Array(16));
  const block = new AvroBuffer();
  for (const record of container.records) {
    block.writeBytes(record);
  }
  const blockBytes = block.toUint8Array();

  const output = new AvroBuffer();
  output.writeBytes(new TextEncoder().encode("Obj\u0001"));
  writeMetadata(output, metadata);
  output.writeBytes(sync);
  output.writeLong(BigInt(container.records.length));
  output.writeLong(BigInt(blockBytes.length));
  output.writeBytes(blockBytes);
  output.writeBytes(sync);
  return output.toUint8Array();
}

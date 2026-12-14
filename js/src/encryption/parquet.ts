// Ake の Parquet ファイルを、全列で Footer 鍵を使う AES_GCM_V1 に変換する。
// 根拠: Apache Parquet Format の Encryption.md (4.2、4.4、5.3、5.4 節)。
// 仕様の改訂により将来変更される可能性がある。
//
// ページは独立したモジュールとして暗号化するため、変換にはセグメント全体を
// 結合した出力を必要としない。完成したファイルをまとめて変換する
// writeEncryptedParquet() と、書き込みのたびに変換する ParquetEncryptor の
// 2 つの入口を置き、ページと Footer の処理を共有する。

import { AES_GCM_OVERHEAD, decrypt, encrypt } from "./aes_gcm.ts";
import { check, CompactEditor, join } from "./compact.ts";
import { chunkedInput, MAX_HEADER_BYTES, rewriteFooter, rewriteHeader } from "./layout.ts";
import type { Page, ParquetInput } from "./layout.ts";

const PLAIN = new TextEncoder().encode("PAR1");
const ENCRYPTED = new TextEncoder().encode("PARE");
// モジュールには IV と認証タグのほかに 4 バイトの長さを付ける。
const MODULE_OVERHEAD = 4 + AES_GCM_OVERHEAD;
const FILE_ID_BYTES = 8;
const MAX_U32 = 4_294_967_295;
const MAX_ORDINAL = 32_767;

/** 暗号化したバイト列を、ファイル内の順に受け取る関数 */
export type EncryptedSink = (bytes: Uint8Array<ArrayBuffer>) => Promise<void>;

/** 追加認証データに含める、ページの位置 */
export interface PagePosition {
  readonly group: number;
  readonly column: number;
  readonly dictionary: boolean;
}

/** フッターの書き換えに使う、暗号化したページ 1 つ分の情報 */
interface PageRecord extends PagePosition {
  /** 平文のファイル内でのページの開始位置 */
  readonly start: number;
  /** 暗号化したページのバイト数。ヘッダーのモジュールも含む */
  readonly compressed: number;
  /** 復号したあとのページのバイト数。ヘッダーのモジュールも含む */
  readonly uncompressed: number;
}

/** FileCryptoMetaData の encryption_algorithm.AES_GCM_V1.aad_file_unique だけを書く */
function cryptoMetadata(id: Uint8Array): Uint8Array<ArrayBuffer> {
  // Compact Thrift のフィールドは上位 4 ビットが直前の番号との差、下位 4 ビットが型。
  // フィールド 1 の構造体を 2 回開き、フィールド 2 のバイト列を書いて、3 階層を閉じる。
  const firstStruct = (1 << 4) | 12;
  const secondBinary = (2 << 4) | 8;
  return Uint8Array.of(firstStruct, firstStruct, secondBinary, FILE_ID_BYTES, ...id, 0, 0, 0);
}

function lengthBytes(length: number): Uint8Array<ArrayBuffer> {
  check(length <= MAX_U32);
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setUint32(0, length, true);
  return bytes;
}

function lengthOf(bytes: Uint8Array, offset: number): number {
  check(offset + 4 <= bytes.length);
  return new DataView(bytes.buffer, bytes.byteOffset + offset, 4).getUint32(0, true);
}

/** モジュールを出力先に直接書く。長さにはモジュールごとの Nonce と認証タグを含める */
async function sealInto(
  output: Uint8Array,
  offset: number,
  key: CryptoKey,
  aad: Uint8Array<ArrayBuffer>,
  bytes: Uint8Array<ArrayBuffer>,
): Promise<number> {
  const [iv, encrypted] = await encrypt(key, aad, bytes);
  output.set(lengthBytes(iv.length + encrypted.length), offset);
  output.set(iv, offset + 4);
  output.set(encrypted, offset + 4 + iv.length);
  const end = offset + 4 + iv.length + encrypted.length;
  // Web Crypto の戻り値は専用のバッファなので、出力に移した後は次の GC を待たずに切り離せる。
  encrypted.buffer.transfer(0);
  return end;
}

/** 必ずモジュールの終端を照合してから認証する。余分なバイトも受け付けない */
function unseal(
  key: CryptoKey,
  aad: Uint8Array<ArrayBuffer>,
  bytes: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> {
  check(bytes.length >= MODULE_OVERHEAD && lengthOf(bytes, 0) === bytes.length - 4);
  return decrypt(key, aad, bytes.subarray(4));
}

/** 先頭と末尾の Magic を照合し、Footer の開始位置を求める */
function footerOffset(bytes: ParquetInput, magic: Uint8Array): number {
  check(bytes.length >= 12 && bytes.length <= MAX_U32);
  const first = bytes.subarray(0, 4);
  const trailer = bytes.length - 8;
  const tail = bytes.subarray(trailer, bytes.length);
  check(magic.every((byte, index) => first[index] === byte && tail[4 + index] === byte));
  const start = trailer - lengthOf(tail, 0);
  check(start >= 4);
  return start;
}

/** ファイル識別子に、モジュール種別、ローグループと列の序数、データページの序数を続ける */
function pageAad(id: Uint8Array, page: PagePosition, header: boolean): Uint8Array<ArrayBuffer> {
  check(
    page.group >= 0 && page.group <= MAX_ORDINAL && page.column >= 0 && page.column <= MAX_ORDINAL,
  );
  // 辞書にはページ序数を付けない。各列で唯一のデータページの序数は常に 0。
  const aad = new Uint8Array(FILE_ID_BYTES + (page.dictionary ? 5 : 7));
  aad.set(id);
  const type = page.dictionary ? 3 : 2;
  aad[FILE_ID_BYTES] = header ? type + 2 : type;
  const view = new DataView(aad.buffer, FILE_ID_BYTES + 1);
  view.setInt16(0, page.group, true);
  view.setInt16(2, page.column, true);
  return aad;
}

/**
 * 平文のページ 1 つを、ヘッダーと本体に分けて暗号化する。
 *
 * 出力するバイト列と、フッターに書く圧縮後・圧縮前のサイズを返す。サイズには
 * ヘッダーのモジュールも含むが、本体の暗号化で増えた分は含めない。
 */
async function sealPage(
  key: CryptoKey,
  id: Uint8Array,
  position: PagePosition,
  plain: Uint8Array<ArrayBuffer>,
): Promise<{ bytes: Uint8Array<ArrayBuffer>; compressed: number; uncompressed: number }> {
  const { header, consumed, compressed, uncompressed } = rewriteHeader(
    plain.subarray(0, Math.min(MAX_HEADER_BYTES, plain.length)),
    position.dictionary,
    MODULE_OVERHEAD,
  );
  // ページの区切りを渡す側が間違っていれば、ヘッダーが示す長さと本体の長さが合わない
  check(consumed + compressed === plain.length);
  const bytes = new Uint8Array(header.length + MODULE_OVERHEAD + compressed + MODULE_OVERHEAD);
  let offset = await sealInto(bytes, 0, key, pageAad(id, position, true), header);
  offset = await sealInto(
    bytes,
    offset,
    key,
    pageAad(id, position, false),
    plain.subarray(consumed),
  );
  check(offset === bytes.length);
  return {
    bytes,
    compressed: header.length + MODULE_OVERHEAD + compressed + MODULE_OVERHEAD,
    uncompressed: header.length + MODULE_OVERHEAD + uncompressed,
  };
}

/** 暗号化の情報、暗号化したフッター、その長さ、末尾の Magic を出力し、そのバイト数を返す */
async function sealFooter(
  key: CryptoKey,
  id: Uint8Array,
  footer: Uint8Array<ArrayBuffer>,
  sink: EncryptedSink,
): Promise<number> {
  const metadata = cryptoMetadata(id);
  const module = new Uint8Array(footer.length + MODULE_OVERHEAD);
  const end = await sealInto(module, 0, key, Uint8Array.of(...id, 0), footer);
  check(end === module.length);
  // 長さは、暗号化の情報の先頭から暗号化したフッターの終わりまでを指す
  const length = metadata.length + module.length;
  await sink(metadata);
  await sink(module);
  await sink(join([lengthBytes(length), ENCRYPTED]));
  return length + 8;
}

/**
 * 平文の Parquet をページ単位で暗号化し、ファイル内の順に sink へ渡す。
 *
 * セグメント全体を結合した出力を作らないため、呼び出し側はページ 1 つ分の
 * バイト列だけを余分に保持する。
 */
export async function writeEncryptedParquet(
  input: Uint8Array<ArrayBuffer> | readonly Uint8Array<ArrayBuffer>[],
  key: CryptoKey,
  sink: EncryptedSink,
): Promise<number> {
  // 連続した入力と、ページの境目で分かれた入力を同じように読む
  const bytes: ParquetInput = input instanceof Uint8Array ? input : chunkedInput(input);
  const start = footerOffset(bytes, PLAIN);
  const id = crypto.getRandomValues(new Uint8Array(FILE_ID_BYTES));
  const pages: Page[] = [];
  // 先に各ページの出力サイズを求め、Footer が指す位置を書き換える
  const trailer = bytes.length - 8;
  const layout = await rewriteFooter(bytes.subarray(start, trailer), start, false, (page) => {
    const prefix = bytes.subarray(page.start, Math.min(page.start + MAX_HEADER_BYTES, page.end));
    const { header, compressed, uncompressed } = rewriteHeader(
      prefix,
      page.dictionary,
      MODULE_OVERHEAD,
    );
    pages.push(page);
    const headerLength = header.length + MODULE_OVERHEAD;
    return {
      compressed: headerLength + compressed + MODULE_OVERHEAD,
      uncompressed: headerLength + uncompressed,
    };
  });
  await sink(ENCRYPTED);
  let offset = ENCRYPTED.length;
  for (const page of pages) {
    const sealed = await sealPage(key, id, page, bytes.subarray(page.start, page.end));
    await sink(sealed.bytes);
    offset += sealed.bytes.length;
  }
  check(offset === layout.offset);
  return offset + (await sealFooter(key, id, layout.footer, sink));
}

/**
 * 平文の Parquet を暗号化し、暗号文を 1 つのバイト列として返す。
 *
 * 戻り値を作るためにページごとの暗号文をいったん集めるため、変換の間は暗号文と
 * 同じ大きさの領域を余分に確保する。セグメントを書き出すときは、代わりに
 * ParquetEncryptor を使い、暗号文をページごとに書き込み先へ渡す。
 */
export async function encryptParquet(
  input: Uint8Array<ArrayBuffer> | readonly Uint8Array<ArrayBuffer>[],
  key: CryptoKey,
): Promise<Uint8Array<ArrayBuffer>> {
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  await writeEncryptedParquet(input, key, (bytes) => {
    chunks.push(bytes);
    return Promise.resolve();
  });
  return join(chunks);
}

/** 平文のページを 1 つ読み取る。ページとして読めない場合は undefined を返す */
function readPage(
  bytes: Uint8Array,
  offset: number,
): { end: number; dictionary: boolean } | undefined {
  const prefix = bytes.subarray(offset, Math.min(offset + MAX_HEADER_BYTES, bytes.length));
  let kind: number;
  try {
    kind = new CompactEditor(prefix).integer(0, 1, "i32").value;
  } catch {
    // ヘッダーが揃っていないか、ページではないバイト列である
    return undefined;
  }
  // Ake は Data Page (0) と Dictionary Page (2) だけを書く。Footer の先頭は
  // version (1) であるため、ここでページの並びが終わったことを見分けられる。
  if (kind !== 0 && kind !== 2) {
    return undefined;
  }
  const dictionary = kind === 2;
  let compressed: number;
  let consumed: number;
  try {
    ({ compressed, consumed } = rewriteHeader(prefix, dictionary, MODULE_OVERHEAD));
  } catch {
    // ヘッダーの途中で書き込みが切れている
    return undefined;
  }
  const end = offset + consumed + compressed;
  if (end > bytes.length) {
    return undefined;
  }
  return { end, dictionary };
}

/**
 * ローグループ単位で届く平文を、ページごとに暗号化して返す。
 *
 * エンジンは 1 回の書き込みで 1 つのローグループ (最後はローグループと Footer) を
 * 渡す。そのため書き込みの先頭でローグループの序数を進め、ページの並びから列の
 * 序数を求める。求めた序数が正しいかは、Footer が届いた時点で rewriteFooter に
 * 照合させる。セグメント全体を保持せず、ページ 1 つ分だけを余分に確保する。
 */
export class ParquetEncryptor {
  readonly #key: CryptoKey;
  readonly #id = crypto.getRandomValues(new Uint8Array(FILE_ID_BYTES));
  /** ページとして確定していない平文。最後は Footer と末尾の長さ、Magic になる */
  #rest: Uint8Array<ArrayBuffer> | undefined;
  /** 受け取った平文のバイト数 */
  #plaintextBytes = 0;
  /** 出力した暗号文のバイト数 */
  #outputBytes = 0;
  /** フッターの書き換えに使う、暗号化したページの情報 */
  readonly #pages: PageRecord[] = [];
  /** これまでに受け取ったローグループの数 */
  #groups = 0;
  #group = -1;
  #column = -1;
  /** 直前のページが、現在の列の辞書ページだったかどうか */
  #dictionarySeen = false;
  #finished = false;

  constructor(key: CryptoKey) {
    this.#key = key;
  }

  /** 受け取った平文のバイト数。書き込みの位置を照合するために使う */
  get plaintextBytes(): number {
    return this.#plaintextBytes;
  }

  /** 1 つのローグループ (最後はローグループと Footer) を変換し、暗号文を返す */
  async push(bytes: Uint8Array<ArrayBuffer>): Promise<Uint8Array<ArrayBuffer>[]> {
    if (this.#finished) {
      throw new Error("encrypted parquet is already finished");
    }
    // 前回の書き込みから残している端数は、すでに受け取ったバイト数に含まれている
    const buffered = this.#rest;
    const start = this.#plaintextBytes - (buffered?.length ?? 0);
    const data = buffered === undefined ? bytes : join([buffered, bytes]);
    this.#rest = undefined;
    const chunks: Uint8Array<ArrayBuffer>[] = [];
    let offset = 0;
    // 平文の Magic は、暗号化したファイルであることを示す Magic に置き換える
    if (start === 0) {
      check(data.length >= ENCRYPTED.length && PLAIN.every((byte, index) => data[index] === byte));
      chunks.push(ENCRYPTED);
      this.#outputBytes += ENCRYPTED.length;
      offset = ENCRYPTED.length;
    }
    let first = true;
    for (;;) {
      const page = readPage(data, offset);
      if (page === undefined) {
        break;
      }
      if (first) {
        // 書き込みの先頭のページは、必ず新しいローグループの先頭である
        this.#group = this.#groups;
        this.#groups += 1;
        this.#column = -1;
        this.#dictionarySeen = false;
        first = false;
      }
      if (page.dictionary) {
        // 辞書ページは、必ず列の先頭に置かれる
        this.#column += 1;
        this.#dictionarySeen = true;
      } else {
        // 辞書ページの直後のデータページは、その辞書と同じ列である
        if (!this.#dictionarySeen) {
          this.#column += 1;
        }
        this.#dictionarySeen = false;
      }
      const position = { group: this.#group, column: this.#column, dictionary: page.dictionary };
      const sealed = await sealPage(this.#key, this.#id, position, data.subarray(offset, page.end));
      this.#pages.push({
        ...position,
        start: start + offset,
        compressed: sealed.compressed,
        uncompressed: sealed.uncompressed,
      });
      chunks.push(sealed.bytes);
      this.#outputBytes += sealed.bytes.length;
      offset = page.end;
    }
    this.#plaintextBytes = start + data.length;
    if (offset < data.length) {
      // Footer と末尾の長さ、Magic は、すべてのページを書き終えてから変換する。
      // 受け取ったローグループを保持し続けないよう、残りだけを複製する
      this.#rest = new Uint8Array(data.subarray(offset));
    }
    return chunks;
  }

  /** Footer を書き換えて末尾まで出力し、暗号文の総バイト数を返す */
  async finish(): Promise<{ chunks: Uint8Array<ArrayBuffer>[]; size: number }> {
    if (this.#finished) {
      throw new Error("encrypted parquet is already finished");
    }
    this.#finished = true;
    const region = this.#rest;
    if (region === undefined || region.length < 12) {
      throw new Error("encrypted parquet footer is missing");
    }
    // 末尾の 8 バイトは、Footer の長さと Magic である
    const trailer = region.length - 8;
    check(PLAIN.every((byte, index) => region[trailer + 4 + index] === byte));
    // 長さは直前の Footer のバイト数であり、Footer はこの領域の先頭から始まる
    check(lengthOf(region, trailer) === trailer);
    // ページ領域の平文の終端が、書き換えたフッターの検算に使う出力位置になる
    const pagesEnd = this.#plaintextBytes - region.length;
    let index = 0;
    const layout = await rewriteFooter(region.subarray(0, trailer), pagesEnd, false, (page) => {
      const record = this.#pages[index];
      index += 1;
      // 書き込みの区切りから求めた序数と、Footer が示す序数が一致しなければ、
      // 暗号化したページと追加認証データの組み合わせが食い違ってしまう
      check(
        record !== undefined &&
          page.start === record.start &&
          page.group === record.group &&
          page.column === record.column &&
          page.dictionary === record.dictionary,
      );
      return { compressed: record.compressed, uncompressed: record.uncompressed };
    });
    check(index === this.#pages.length && layout.offset === this.#outputBytes);
    const chunks: Uint8Array<ArrayBuffer>[] = [];
    const length = await sealFooter(this.#key, this.#id, layout.footer, (bytes) => {
      chunks.push(bytes);
      return Promise.resolve();
    });
    return { chunks, size: layout.offset + length };
  }
}

/**
 * 暗号化したセグメントを復号する。
 *
 * 先に Footer を認証し、その配置に従って全ページを認証してから平文を返す。
 * 呼び出し側が所有するバイト列を渡した場合は、認証済みの範囲を先頭から
 * 平文で上書きし、復号したバイト列をもう 1 つ確保しない。
 */
export async function decryptParquet(
  source: Uint8Array<ArrayBuffer> | Blob,
  key: CryptoKey,
): Promise<Uint8Array<ArrayBuffer>> {
  const bytes = source instanceof Uint8Array ? source : new Uint8Array(await source.arrayBuffer());
  const start = footerOffset(bytes, ENCRYPTED);
  const id = bytes.subarray(start + 4, start + 4 + FILE_ID_BYTES);
  const metadata = cryptoMetadata(id);
  check(
    id.length === FILE_ID_BYTES && metadata.every((byte, index) => bytes[start + index] === byte),
  );
  const footer = await unseal(
    key,
    Uint8Array.of(...id, 0),
    bytes.subarray(start + metadata.length, -8),
  );
  // 暗号化前のページは必ず短い。File を読んだ専用のバッファなら、認証済みの範囲を
  // 先頭から平文で上書きできる。借りたバイト列には書き込まない。
  const output = source instanceof Uint8Array ? new Uint8Array(bytes.length) : bytes;
  output.set(PLAIN);
  let offset = PLAIN.length;
  const layout = await rewriteFooter(footer, start, true, async (page) => {
    const input = bytes.subarray(page.start, page.end);
    const end = 4 + lengthOf(input, 0);
    check(end <= input.length && end <= MODULE_OVERHEAD + MAX_HEADER_BYTES);
    const opened = await unseal(key, pageAad(id, page, true), input.subarray(0, end));
    const { header, consumed, compressed, uncompressed } = rewriteHeader(
      opened,
      page.dictionary,
      -MODULE_OVERHEAD,
    );
    check(consumed === opened.length && end + compressed === input.length);
    const body = await unseal(key, pageAad(id, page, false), input.subarray(end));
    check(offset + header.length + body.length <= page.end);
    output.set(header, offset);
    output.set(body, offset + header.length);
    const size = header.length + body.length;
    offset += size;
    // 暗号化時と同様、復号済みのページ本体を次のページまで保持しない。
    body.buffer.transfer(0);
    return { compressed: size, uncompressed: header.length + uncompressed };
  });
  const end = layout.offset + layout.footer.length;
  check(offset === layout.offset && end + 8 <= output.length);
  output.set(layout.footer, offset);
  output.set(lengthBytes(layout.footer.length), end);
  output.set(PLAIN, end + 4);
  return output.subarray(0, end + 8);
}

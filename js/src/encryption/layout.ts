// Ake が出力する Parquet の配置だけを扱う。鍵や暗号方式は扱わず、本体の圧縮も解かない。
// 根拠: Apache Parquet Format の parquet.thrift の PageHeader、ColumnMetaData、ColumnChunk、
// RowGroup、FileMetaData と Encryption.md の 5.3、5.4 節。将来の改訂で変更される可能性がある。

import { check, CompactEditor, encodeInteger, join } from "./compact.ts";

/** ファイル内の絶対位置で区間を読む。連続した入力には Uint8Array をそのまま使う */
export interface ParquetInput {
  readonly length: number;
  readonly subarray: (start: number, end: number) => Uint8Array<ArrayBuffer>;
}

/**
 * 順に追記されたバイト列を、ファイル全体を結合せずに読む。
 * ページの走査中は前回の位置から先に進むだけで、次の走査で先頭に戻る。
 * 複数の追記にまたがる範囲だけコピーし、通常のページは入力のビューを返す。
 */
export function chunkedInput(chunks: readonly Uint8Array<ArrayBuffer>[]): ParquetInput {
  const length = chunks.reduce((total, chunk) => total + chunk.length, 0);
  let index = 0;
  let offset = 0;
  return {
    length,
    subarray(start, end) {
      check(start >= 0 && start <= end && end <= length);
      if (start < offset) {
        index = 0;
        offset = 0;
      }
      const parts: Uint8Array[] = [];
      while (offset < end) {
        const chunk = chunks[index];
        check(chunk !== undefined);
        const next = offset + chunk.length;
        if (start < next) {
          const view = chunk.subarray(Math.max(0, start - offset), end - offset);
          if (next >= end && parts.length === 0) {
            return view;
          }
          parts.push(view);
        }
        if (next >= end) {
          break;
        }
        offset = next;
        index += 1;
      }
      return join(parts);
    },
  };
}

/** 入力のページの範囲と、ファイル内での位置 */
export interface Page {
  readonly start: number;
  readonly end: number;
  readonly group: number;
  readonly column: number;
  readonly dictionary: boolean;
}

/** 出力したページのサイズ。どちらも出力先のヘッダーを含む */
interface PageSize {
  readonly compressed: number;
  readonly uncompressed: number;
}

// Ake の PageHeader は i32 のフィールドが最大 7 個で、各値は可変長で最大 5 バイト。
export const MAX_HEADER_BYTES = 64;

/** ページ本体の長さだけを変更する。値が可変長なので、ヘッダーの長さ自体も変わり得る */
export function rewriteHeader(
  bytes: Uint8Array,
  dictionary: boolean,
  delta: number,
): { header: Uint8Array<ArrayBuffer>; consumed: number; compressed: number; uncompressed: number } {
  const editor = new CompactEditor(bytes.subarray(0, MAX_HEADER_BYTES));
  const kind = editor.integer(0, 1, "i32").value;
  check(kind === (dictionary ? 2 : 0));
  const uncompressed = editor.integer(1, 2, "i32").value;
  const size = editor.integer(2, 3, "i32");
  const compressed = size.value;
  size.value += delta;
  check(size.value >= 0 && size.value <= 2_147_483_647);
  editor.end(3);
  return { header: editor.finish(), consumed: editor.offset, compressed, uncompressed };
}

// ColumnChunk の meta_data (3) の直後に crypto_metadata (8) を追加する。
// 型は STRUCT (12)。中身は ENCRYPTION_WITH_FOOTER_KEY (1) を表す空の構造体。
const FOOTER_KEY = Uint8Array.of((5 << 4) | 12, (1 << 4) | 12, 0, 0);

/**
 * Footer が示す順にページの出力サイズを求め、各列とローグループの位置を更新する。
 * Ake の各列は、任意の辞書ページと 1 つのデータページが隙間なく並ぶ。
 */
export async function rewriteFooter(
  footer: Uint8Array,
  footerOffset: number,
  decrypt: boolean,
  transform: (page: Page) => PageSize | Promise<PageSize>,
): Promise<{ footer: Uint8Array<ArrayBuffer>; offset: number }> {
  const editor = new CompactEditor(footer);
  // ファイル先頭の Magic Bytes は平文でも暗号文でも 4 バイト。
  let input = 4;
  let output = 4;
  const groups = editor.structList(4);
  for (let group = 0; group < groups; group += 1) {
    const groupStart = output;
    let groupSize = 0;
    const columns = editor.structList(1);
    for (let column = 0; column < columns; column += 1) {
      // ColumnChunk.meta_data 内の total_uncompressed_size、total_compressed_size、
      // data_page_offset と、省略可能な dictionary_page_offset を読み取る。
      editor.struct(3);
      const uncompressed = editor.integer(0, 6, "i64");
      const compressed = editor.integer(6, 7, "i64");
      const data = editor.integer(7, 9, "i64");
      const dictionary = editor.nextIs(9, 11) ? editor.integer(9, 11, "i64") : undefined;
      editor.end(dictionary === undefined ? 9 : 11);
      editor.suffix(FOOTER_KEY, decrypt);

      const end = input + compressed.value;
      check((dictionary?.value ?? data.value) === input && data.value < end && end <= footerOffset);
      const columnStart = output;
      let columnSize = 0;
      if (dictionary !== undefined) {
        check(input < data.value);
        dictionary.value = output;
        const size = await transform({
          start: input,
          end: data.value,
          group,
          column,
          dictionary: true,
        });
        output += size.compressed;
        columnSize += size.uncompressed;
      }
      const size = await transform({ start: data.value, end, group, column, dictionary: false });
      data.value = output;
      output += size.compressed;
      input = end;
      compressed.value = output - columnStart;
      uncompressed.value = columnSize + size.uncompressed;
      groupSize += uncompressed.value;
    }

    // RowGroup の total_byte_size、file_offset、total_compressed_size を更新する。
    editor.integer(1, 2, "i64").value = groupSize;
    if (columns > 0) {
      editor.integer(2, 5, "i64").value = groupStart;
    }
    editor.integer(columns > 0 ? 5 : 2, 6, "i64").value = output - groupStart;
    // フィールド 6 の直後に i16 (4) の ordinal (7) を置く。復号時には同じ序数を要求する。
    editor.suffix(Uint8Array.of((1 << 4) | 4, ...encodeInteger(group)), decrypt);
  }
  editor.end(4);
  check(editor.offset === footer.length && input === footerOffset);
  return { footer: editor.finish(), offset: output };
}

// 文字列の並びを、worker へ渡す UTF-8 のバイト列と長さの並びにする。
//
// 文字列の配列をそのまま postMessage すると、値ごとに文字列を複写してから worker の
// 中で UTF-8 にする。複写を避けるため、メインスレッドで UTF-8 にし、バイト列の
// バッファを transfer する。

/** UTF-16 の 1 コード単位を UTF-8 にしたときの最大のバイト数 */
const UTF8_MAX_BYTES_PER_UNIT = 3;

/** 文字列を UTF-8 に変換するためのエンコーダー */
const ENCODER = new TextEncoder();

/** 文字列の値を UTF-8 にするときの作業領域 */
let scratch = new Uint8Array(0);

/** 文字列の並びを、連結した UTF-8 のバイト列と値ごとの長さにする */
export function encodeStrings(values: readonly string[]): {
  data: Uint8Array;
  lengths: Uint32Array;
} {
  const lengths = new Uint32Array(values.length);
  // 値を 1 つずつエンコードする。値を join("") してからエンコードすると、ある値の
  // 末尾の高位サロゲートと次の値の先頭の低位サロゲートが 1 つのサロゲートペアに
  // まとめられ、値ごとの長さと連結したバイト列が食い違う
  let total = 0;
  for (const [index, value] of values.entries()) {
    const capacity = value.length * UTF8_MAX_BYTES_PER_UNIT;
    if (scratch.length < capacity) {
      scratch = new Uint8Array(capacity);
    }
    const { written } = ENCODER.encodeInto(value, scratch);
    lengths[index] = written;
    total += written;
  }
  // 値ごとの長さが決まったので、連結したバイト列へ書き込む
  const data = new Uint8Array(total);
  let offset = 0;
  for (const [index, value] of values.entries()) {
    const length = lengths[index] ?? 0;
    const { written } = ENCODER.encodeInto(value, data.subarray(offset, offset + length));
    if (written !== length) {
      // 同じ値を同じエンコーダーでもう一度書いているため、ここへ来ることはない
      throw new Error(
        `encoded string length changed: expected=${length}, actual=${written}, index=${index}`,
      );
    }
    offset += written;
  }
  return { data, lengths };
}

/** 例外をメッセージの文字列にする */
export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * 例外の名前を取り出す
 *
 * ブラウザの `DOMException` は、`Error` ではなくても `name` に種類を持つ。
 * 容量不足は `QuotaExceededError` として判別できる。
 */
export function nameOf(error: unknown): string {
  if (typeof error === "object" && error !== null) {
    const name: unknown = Reflect.get(error, "name");
    if (typeof name === "string" && name !== "") {
      return name;
    }
  }
  return "Error";
}

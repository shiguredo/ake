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
  const joined = values.join("");
  const data = ENCODER.encode(joined);
  const lengths = new Uint32Array(values.length);
  if (data.length === joined.length) {
    // ASCII だけなら、UTF-8 のバイト数は UTF-16 のコード単位数と等しい
    for (const [index, value] of values.entries()) {
      lengths[index] = value.length;
    }
    return { data, lengths };
  }
  // ASCII 以外を含む場合は、値ごとのバイト数を知るために書き込み直す
  for (const [index, value] of values.entries()) {
    const capacity = value.length * UTF8_MAX_BYTES_PER_UNIT;
    if (scratch.length < capacity) {
      scratch = new Uint8Array(capacity);
    }
    const { written } = ENCODER.encodeInto(value, scratch);
    lengths[index] = written;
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

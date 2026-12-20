// URL-safe base64 (RFC 4648 の base64url、パディングなし) の符号化と復号を行う。
//
// パーティションの保存パスのように、値の文字列をそのままファイル名にできない場所で、
// 任意の文字列を一意に表現するために使う。Rust 側の `src/base64url.rs` と同じ規則であり、
// 標準の base64 と違い、`+` と `/` の代わりに `-` と `_` を使い、末尾のパディング (`=`) は
// 付けない。
//
// 復号は厳密に行う。アルファベットにない文字、長さが 1 余る入力、UTF-8 として読めない
// バイト列、末尾のビットが 0 でない (同じ文字列を表す別の表現がある) 入力は受け付けない。

/** URL-safe base64 のアルファベット */
const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/** base64url の 1 文字に入るビット数のマスク (下位 6 bit) */
const SIX_BITS = 63;

/** 1 バイトに収めるためのマスク (下位 8 bit) */
const BYTE_MASK = 255;

/** URL-safe base64 の 1 文字を、6 bit の値に対応させる表 */
const VALUES: ReadonlyMap<string, number> = new Map(
  ALPHABET.split("").map((character, index) => [character, index]),
);

/**
 * 復号したバイト列を UTF-8 の文字列として読む。読めなければ undefined を返す
 *
 * `ignoreBOM: true` を指定して、先頭の U+FEFF を除去しない。既定の `ignoreBOM: false` は
 * 先頭の U+FEFF を BOM とみなして落とすため、U+FEFF で始まる文字列を往復させると
 * 別の文字列になり、書き出した表現と一致しなくなる。U+FEFF も文字列の値の一部である。
 */
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/**
 * 文字列を URL-safe base64 (パディングなし) にする
 *
 * UTF-8 のバイト列を符号化するため、Unicode も空文字列も一意な文字列になる。
 */
export function encodeBase64Url(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let encoded = "";
  for (let index = 0; index < bytes.length; index += 3) {
    const remaining = bytes.length - index;
    // 3 バイトを 24 bit として読み、6 bit ずつアルファベットへ写す
    const bits =
      ((bytes[index] ?? 0) << 16) |
      ((remaining > 1 ? (bytes[index + 1] ?? 0) : 0) << 8) |
      (remaining > 2 ? (bytes[index + 2] ?? 0) : 0);
    encoded += ALPHABET[(bits >> 18) & SIX_BITS];
    encoded += ALPHABET[(bits >> 12) & SIX_BITS];
    if (remaining > 1) {
      encoded += ALPHABET[(bits >> 6) & SIX_BITS];
    }
    if (remaining > 2) {
      encoded += ALPHABET[bits & SIX_BITS];
    }
  }
  return encoded;
}

/**
 * URL-safe base64 (パディングなし) の文字列を元の文字列に戻す
 *
 * 書き出した表現と一致する場合だけ受け付ける。復号できない場合は undefined を返す。
 */
export function decodeBase64Url(encoded: string): string | undefined {
  // 4 文字で 3 バイトになるため、4 で割って 1 余る長さはどのバイト列も表さない
  if (encoded.length % 4 === 1) {
    return;
  }
  const bytes: number[] = [];
  for (let index = 0; index < encoded.length; index += 4) {
    // 最後の 4 文字に満たない塊も、同じように 6 bit ずつ読む
    let bits = 0;
    let characters = 0;
    for (let offset = 0; offset < 4 && index + offset < encoded.length; offset += 1) {
      const value = VALUES.get(encoded[index + offset] ?? "");
      if (value === undefined) {
        return;
      }
      bits |= value << (18 - 6 * offset);
      characters += 1;
    }
    for (let offset = 0; offset < characters - 1; offset += 1) {
      bytes.push((bits >> (16 - 8 * offset)) & BYTE_MASK);
    }
  }
  let text: string;
  try {
    text = UTF8_DECODER.decode(new Uint8Array(bytes));
  } catch {
    return;
  }
  // 同じ文字列を表す別の表現 (末尾のビットが 0 でないもの) を受け付けない
  if (encodeBase64Url(text) !== encoded) {
    return;
  }
  return text;
}

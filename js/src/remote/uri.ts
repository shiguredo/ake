// URL のパスとクエリに値を埋め込むためのエンコードをまとめる。
//
// SigV4 の正規化した URI と、実際に送る URL のパスが一致するよう、RFC 3986 の
// 非予約文字以外をエンコードする。encodeURIComponent は !'()* を残すため、
// それらの文字もパーセントエンコードする。

/** パーセントエンコードへ書き換える文字 */
const RESERVED_IN_COMPONENT = /[!'()*]/gu;

/** UTF-16 のコード単位を 16 進数にするときの基数 */
const HEX_RADIX = 16;

/**
 * 1 つのパスセグメントまたはクエリの値をエンコードする
 *
 * スラッシュもエンコードする。パス全体を組み立てるときは、呼び出し側が
 * セグメントの間へスラッシュを入れる。
 */
export function encodePathSegment(value: string): string {
  return encodeURIComponent(value).replaceAll(RESERVED_IN_COMPONENT, (character) => {
    const code = character.codePointAt(0);
    if (code === undefined) {
      throw new TypeError(`invalid character in URI component: character=${character}`);
    }
    return `%${code.toString(HEX_RADIX).toUpperCase()}`;
  });
}

/** クエリの値をエンコードする。パスセグメントと同じ規則を使う */
export function encodeQueryValue(value: string): string {
  return encodePathSegment(value);
}

/** S3 のオブジェクトキーを、スラッシュを保ったままパスへ入れる形にする */
export function encodeObjectKey(key: string): string {
  return key
    .split("/")
    .map((part) => encodePathSegment(part))
    .join("/");
}

/**
 * 名前空間のレベルをパスに入れる形にする
 *
 * Iceberg REST では、名前空間のレベルを 0x1F で区切る。パスでは %1F として送る。
 * 各レベルは個別にエンコードする。
 */
export function encodeNamespacePath(namespace: readonly string[]): string {
  return namespace.map((part) => encodePathSegment(part)).join("%1F");
}

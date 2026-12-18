// テーブルの UUID を検証し、ブラウザでリクエスト用の UUIDv7 を作る。
//
// RFC 9562 の UUIDv7 は、48 bit の Unix 時刻 (ミリ秒)、4 bit の version、12 bit の
// 乱数、2 bit の variant、62 bit の乱数から組み立てる。ブラウザの Crypto API には
// UUIDv7 を作る関数がないため、乱数は crypto.getRandomValues、時刻は Date.now から
// 取得する。仕様は将来変更される可能性がある。

/** 16 進数の 1 桁のための文字 */
const HEX_DIGITS = "0123456789abcdef";

/** タイムスタンプに使える最大のミリ秒 (48 bit) */
const MAX_TIMESTAMP_MS = 2n ** 48n - 1n;

/** カタログと IndexedDB の両方で、版を限定せずに UUID の書式を検証する */
export function isUuid(value: unknown): value is string {
  return typeof value === "string" && /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/iu.test(value);
}

/** UUIDv7 の時刻と乱数から文字列を作る */
export function uuidV7(nowMs: number = Date.now()): string {
  if (!Number.isSafeInteger(nowMs) || nowMs < 0) {
    throw new RangeError(`UUIDv7 timestamp is invalid: ${String(nowMs)}`);
  }
  const timestamp = BigInt(nowMs);
  if (timestamp > MAX_TIMESTAMP_MS) {
    throw new RangeError(`UUIDv7 timestamp is out of range: ${String(nowMs)}`);
  }
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  // 先頭 48 bit に時刻を書き、残りのバイトは乱数のまま使う
  bytes[0] = Number((timestamp >> 40n) & 255n);
  bytes[1] = Number((timestamp >> 32n) & 255n);
  bytes[2] = Number((timestamp >> 24n) & 255n);
  bytes[3] = Number((timestamp >> 16n) & 255n);
  bytes[4] = Number((timestamp >> 8n) & 255n);
  bytes[5] = Number(timestamp & 255n);
  // version は 7、variant は RFC 9562 の 10xx にする
  bytes[6] = ((bytes[6] ?? 0) & 15) | 112;
  bytes[8] = ((bytes[8] ?? 0) & 63) | 128;
  const text = Array.from(
    bytes,
    (byte) => HEX_DIGITS.charAt(byte >>> 4) + HEX_DIGITS.charAt(byte & 15),
  ).join("");
  return `${text.slice(0, 8)}-${text.slice(8, 12)}-${text.slice(12, 16)}-${text.slice(16, 20)}-${text.slice(20)}`;
}

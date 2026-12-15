// AWS Signature Version 4 で HTTP リクエストに署名する。
//
// S3 互換オブジェクトストレージのオブジェクト操作と、SigV4 を使う Iceberg REST
// カタログの両方から使う。サービス名とリージョンは呼び出し側が指定する。
// 根拠: AWS Signature Version 4 の署名手順と、s3-md の
// api/sig-v4-header-based-auth.md にある S3 のヘッダーによる署名の仕様。
// 仕様は将来変更される可能性がある。

import { encodePathSegment, encodeQueryValue } from "./uri.ts";

/** SigV4 に使う認証情報 */
export interface SigV4Credentials {
  /** アクセスキー ID */
  readonly accessKeyId: string;
  /** シークレットアクセスキー */
  readonly secretAccessKey: string;
  /** 一時的な認証情報のセッショントークン。任意 */
  readonly sessionToken?: string;
}

/** 署名するリクエスト */
export interface SigV4Request {
  /** HTTP メソッド */
  readonly method: string;
  /** 送る URL。パスは URL の規則で既にエンコードされているものとする */
  readonly url: string;
  /** 署名に含める追加のヘッダー。すべて署名対象になる */
  readonly headers?: Readonly<Record<string, string>>;
  /** 本文のハッシュに使う値。省略した場合は body から計算する */
  readonly payloadHash?: string;
  /** 本文。文字列またはバイト列 */
  readonly body?: string | Uint8Array;
  /** 署名に使うリージョン */
  readonly region: string;
  /** 署名に使うサービス名。例: s3 */
  readonly service: string;
  /** 署名に使う認証情報 */
  readonly credentials: SigV4Credentials;
  /** 署名の時刻。省略した場合は現在時刻 */
  readonly date?: Date;
}

/** 署名に使う日時の形式 */
interface AmzDate {
  /** YYYYMMDDTHHMMSSZ */
  readonly timestamp: string;
  /** YYYYMMDD */
  readonly date: string;
}

/** UTF-8 への変換に使う */
const ENCODER = new TextEncoder();

/** ハッシュの 16 進数の桁数 */
const HEX_PAD_LENGTH = 2;

/** 日時の桁数 */
const DATE_PART_LENGTH = 2;

/** ヘッダーの値の中で 1 つの空白にまとめる空白文字 */
const HEADER_SPACE = /[\t\n\r ]+/gu;

/** 署名を付けないヘッダー。Authorization は署名の結果として作り、Host と
 * x-amz-date とセッショントークンはこの処理が値を作る */
const UNSIGNED_HEADERS = new Set(["authorization", "host", "x-amz-date", "x-amz-security-token"]);

/** 1 バイトを 2 桁の 16 進数にする */
function hexOfBytes(bytes: Uint8Array): string {
  let text = "";
  for (const byte of bytes) {
    text += byte.toString(16).padStart(HEX_PAD_LENGTH, "0");
  }
  return text;
}

/** 文字列またはバイト列の SHA-256 を 16 進数で返す */
export async function sha256Hex(data: string | Uint8Array): Promise<string> {
  const bytes = typeof data === "string" ? ENCODER.encode(data) : new Uint8Array(data);
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return hexOfBytes(new Uint8Array(digest));
}

/** HMAC-SHA256 の結果を返す */
async function hmacSha256(
  key: Uint8Array<ArrayBuffer>,
  message: string,
): Promise<Uint8Array<ArrayBuffer>> {
  const cryptoKey = await crypto.subtle.importKey(
    "raw",
    key,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, ENCODER.encode(message)));
}

/** 署名鍵を作る */
async function signingKeyOf(
  secretAccessKey: string,
  date: string,
  region: string,
  service: string,
): Promise<Uint8Array<ArrayBuffer>> {
  const initial = ENCODER.encode(`AWS4${secretAccessKey}`);
  const dateKey = await hmacSha256(initial, date);
  const regionKey = await hmacSha256(dateKey, region);
  const serviceKey = await hmacSha256(regionKey, service);
  return hmacSha256(serviceKey, "aws4_request");
}

/** 日時を SigV4 の形式にする */
function amzDateOf(date: Date): AmzDate {
  if (Number.isNaN(date.getTime())) {
    throw new RangeError("SigV4 date is invalid");
  }
  const year = date.getUTCFullYear().toString().padStart(4, "0");
  const month = (date.getUTCMonth() + 1).toString().padStart(DATE_PART_LENGTH, "0");
  const day = date.getUTCDate().toString().padStart(DATE_PART_LENGTH, "0");
  const hour = date.getUTCHours().toString().padStart(DATE_PART_LENGTH, "0");
  const minute = date.getUTCMinutes().toString().padStart(DATE_PART_LENGTH, "0");
  const second = date.getUTCSeconds().toString().padStart(DATE_PART_LENGTH, "0");
  const datePart = `${year}${month}${day}`;
  return {
    timestamp: `${datePart}T${hour}${minute}${second}Z`,
    date: datePart,
  };
}

/**
 * URL のパスを正規化した URI にする
 *
 * URL のパスはセグメントごとに 1 回だけエンコードした形にする。URL の
 * パスに入っているエスケープを解いてから、RFC 3986 の規則でエンコードし直す。
 */
function canonicalUriOf(url: URL): string {
  const { pathname } = url;
  if (pathname === "") {
    return "/";
  }
  return pathname
    .split("/")
    .map((segment) => encodePathSegment(decodeURIComponent(segment)))
    .join("/");
}

/** クエリを、キーと値の順に並べて正規化する */
function canonicalQueryOf(url: URL): string {
  const pairs: [string, string][] = [...url.searchParams.entries()].map(([key, value]) => [
    encodeQueryValue(key),
    encodeQueryValue(value),
  ]);
  pairs.sort(([leftKey, leftValue], [rightKey, rightValue]) => {
    const keyOrder = compareStrings(leftKey, rightKey);
    return keyOrder === 0 ? compareStrings(leftValue, rightValue) : keyOrder;
  });
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

/** 文字列の大小を、コードの順で比べる */
function compareStrings(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

/** ヘッダーの値を正規化する。前後の空白を除き、連続する空白を 1 つにする */
function normalizedHeaderValue(value: string): string {
  return value.trim().replaceAll(HEADER_SPACE, " ");
}

/**
 * リクエストに署名し、追加するヘッダーを返す
 *
 * `headers` に渡したヘッダーはすべて署名対象になる。Host、x-amz-date、
 * x-amz-security-token はこの処理が作る。x-amz-content-sha256 のように
 * 呼び出し側が渡したヘッダーはそのまま署名対象になる。
 */
export async function signAwsRequest(
  request: SigV4Request,
): Promise<Readonly<Record<string, string>>> {
  if (request.method === "") {
    throw new TypeError("SigV4 method must not be empty");
  }
  if (request.region === "" || request.service === "") {
    throw new TypeError("SigV4 region and service must not be empty");
  }
  if (request.credentials.accessKeyId === "" || request.credentials.secretAccessKey === "") {
    throw new TypeError("SigV4 credentials must not be empty");
  }
  const url = new URL(request.url);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError(`unsupported URL protocol for SigV4: protocol=${url.protocol}`);
  }
  const date = request.date ?? new Date();
  const amzDate = amzDateOf(date);
  const payloadHash =
    request.payloadHash ?? (await sha256Hex(request.body ?? new Uint8Array(new ArrayBuffer(0))));

  const headers = new Map<string, string>();
  const addHeader = (name: string, value: string): void => {
    const lower = name.toLowerCase();
    const normalized = normalizedHeaderValue(value);
    const previous = headers.get(lower);
    headers.set(lower, previous === undefined ? normalized : `${previous},${normalized}`);
  };
  for (const [name, value] of Object.entries(request.headers ?? {})) {
    const lower = name.toLowerCase();
    if (!UNSIGNED_HEADERS.has(lower)) {
      addHeader(lower, value);
    }
  }
  addHeader("host", url.host);
  addHeader("x-amz-date", amzDate.timestamp);
  if (request.credentials.sessionToken !== undefined) {
    addHeader("x-amz-security-token", request.credentials.sessionToken);
  }

  const sortedHeaders = [...headers.entries()].toSorted(([left], [right]) =>
    compareStrings(left, right),
  );
  const signedHeaders = sortedHeaders.map(([name]) => name).join(";");
  const canonicalHeaders = sortedHeaders.map(([name, value]) => `${name}:${value}\n`).join("");
  const canonicalRequest = [
    request.method.toUpperCase(),
    canonicalUriOf(url),
    canonicalQueryOf(url),
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");

  const scope = `${amzDate.date}/${request.region}/${request.service}/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate.timestamp,
    scope,
    await sha256Hex(canonicalRequest),
  ].join("\n");
  const signingKey = await signingKeyOf(
    request.credentials.secretAccessKey,
    amzDate.date,
    request.region,
    request.service,
  );
  const signature = hexOfBytes(await hmacSha256(signingKey, stringToSign));
  const authorization = `AWS4-HMAC-SHA256 Credential=${request.credentials.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;

  const result: Record<string, string> = {
    authorization,
    "x-amz-date": amzDate.timestamp,
  };
  if (headers.has("x-amz-content-sha256")) {
    result["x-amz-content-sha256"] = payloadHash;
  }
  if (request.credentials.sessionToken !== undefined) {
    result["x-amz-security-token"] = request.credentials.sessionToken;
  }
  return result;
}

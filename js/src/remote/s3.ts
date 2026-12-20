// oxlint-disable max-classes-per-file -- クライアントとそのエラーを同じモジュールに置く
//
// S3 互換オブジェクトストレージへオブジェクトを書き込むクライアント。
//
// カタログの REST API とは別に、データファイル、manifest、manifest list を
// S3 の API で送るために使う。この段階ではオブジェクトの存在確認とアップロード
// だけを扱う。カタログからの認証情報の払い出しや、どのファイルを送るかの判断は
// 呼び出し側に残す。
//
// 根拠: s3-md の api/API_HeadObject.md、api/API_PutObject.md、および
// path-style と virtual-hosted-style のアクセス。S3 API は将来変更される可能性がある。

import { defaultFetch } from "./http.ts";
import type { FetchLike } from "./http.ts";
import { sha256Hex, signAwsRequest } from "./sig_v4.ts";
import type { SigV4Credentials } from "./sig_v4.ts";
import { encodeObjectKey, encodePathSegment } from "./uri.ts";

/** S3 の認証情報。SigV4 の認証情報と同じ形を使う */
export type S3Credentials = SigV4Credentials;

/** 認証情報、または認証情報を非同期に取得する関数 */
export type S3CredentialsProvider = S3Credentials | (() => S3Credentials | Promise<S3Credentials>);

/** s3:// のロケーションのバケットとキー */
export interface S3Location {
  /** バケット名 */
  readonly bucket: string;
  /** オブジェクトのキー。スラッシュを含んでよい */
  readonly key: string;
}

/** オブジェクトの存在確認の結果 */
export interface S3ObjectInfo {
  /** Content-Length が分かる場合のバイト数 */
  readonly size?: bigint;
}

/** オブジェクトをアップロードするときの指定 */
export interface S3PutOptions {
  /** Content-Type */
  readonly contentType?: string;
  /**
   * 本文のハッシュの扱い
   *
   * unsigned は UNSIGNED-PAYLOAD を送る。sha256 は本文の SHA-256 を計算して送る。
   * 省略した場合は、Blob と File では unsigned、Uint8Array では sha256 にする。
   */
  readonly payloadHash?: "unsigned" | "sha256";
  /** 中断するためのシグナル */
  readonly signal?: AbortSignal;
}

/** 存在確認の指定 */
export interface S3HeadOptions {
  /** 中断するためのシグナル */
  readonly signal?: AbortSignal;
}

/** オブジェクトを読み込むときの指定 */
export interface S3GetOptions {
  /** 中断するためのシグナル */
  readonly signal?: AbortSignal;
}

/** S3 のバケットへのアドレスの形式 */
export type S3Addressing = "path" | "virtual";

/** S3 互換オブジェクトストレージの接続設定 */
export interface S3ObjectClientOptions {
  /** エンドポイントの URL。例: https://s3.example.com */
  readonly endpoint: string;
  /** SigV4 のリージョン */
  readonly region: string;
  /** 認証情報、または認証情報を取得する関数 */
  readonly credentials: S3CredentialsProvider;
  /** パス形式か仮想ホスト形式か。既定値は path */
  readonly addressing?: S3Addressing;
  /** 送信に使う fetch。省略した場合は既定の fetch */
  readonly fetch?: FetchLike;
  /** 署名に使う時刻。省略した場合は現在時刻 */
  readonly now?: () => Date;
}

/** S3 のリクエストが失敗したことを表す例外 */
export class S3ClientError extends Error {
  /** HTTP の状態 */
  readonly status: number;
  /** S3 のエラーコード。応答から取れない場合は undefined */
  readonly code: string | undefined;

  constructor(status: number, code: string | undefined, message: string) {
    super(message);
    this.name = "S3ClientError";
    this.status = status;
    this.code = code;
  }
}

/** HTTP の 404 */
const STATUS_NOT_FOUND = 404;

/** S3 のロケーションのスキーム */
const S3_SCHEME = "s3://";

/** URL の解決で特別な意味を持つ、ドットだけのパスセグメント */
const SPECIAL_PATH_SEGMENTS = new Set([".", ".."]);

/**
 * 仮想ホスト形式のバケット名に使える形式
 *
 * バケット名はホスト名の先頭に付くラベルになる。ホスト名として解釈できない
 * 文字を含むと、別のホストや不正な URL になる。S3 のバケット名の規則に
 * 合わせ、ドットで区切った各ラベルを英小文字、数字、ハイフンにする。
 * 根拠: Amazon S3 のバケット名の規則と RFC 3986 の host の規則。
 * 仕様は将来変更される可能性がある。
 */
const VIRTUAL_HOST_BUCKET =
  /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$/u;

/** 空の本文の SHA-256。S3 の HEAD に付ける */
const EMPTY_PAYLOAD_HASH = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/**
 * s3:// のロケーションを読む
 *
 * キーはスラッシュを含んでよい。バケットとキーのどちらかが空なら失敗する。
 */
export function parseS3Uri(uri: string): S3Location {
  if (!uri.startsWith(S3_SCHEME)) {
    throw new TypeError(`invalid s3 URI: expected s3://..., actual=${JSON.stringify(uri)}`);
  }
  const rest = uri.slice(S3_SCHEME.length);
  const slash = rest.indexOf("/");
  if (slash <= 0 || slash === rest.length - 1) {
    throw new TypeError(
      `invalid s3 URI: expected s3://<bucket>/<key>, actual=${JSON.stringify(uri)}`,
    );
  }
  return {
    bucket: rest.slice(0, slash),
    key: rest.slice(slash + 1),
  };
}

/** エンドポイントの URL を検査し、末尾のスラッシュを除いたパスを返す */
function endpointPathOf(endpoint: URL): string {
  const path = endpoint.pathname === "/" ? "" : endpoint.pathname;
  return path.replace(/\/+$/u, "");
}

/**
 * オブジェクトのバケットとキーを検査する
 *
 * parseS3Uri を通らない呼び出しでも、URL にできないロケーションを受け付けない。
 */
function validateLocation(addressing: S3Addressing, location: S3Location): void {
  if (location.bucket === "") {
    throw new TypeError("S3 bucket must not be empty");
  }
  if (location.key === "") {
    throw new TypeError("S3 object key must not be empty");
  }
  if (location.bucket.includes("/") || SPECIAL_PATH_SEGMENTS.has(location.bucket)) {
    throw new TypeError(`invalid S3 bucket: bucket=${JSON.stringify(location.bucket)}`);
  }
  for (const segment of location.key.split("/")) {
    // "." や ".." だけのセグメントは、URL の解決で別のパスに変わる。キーを
    // 保ったまま URL にできないため、別のオブジェクトを指さないよう拒否する
    if (SPECIAL_PATH_SEGMENTS.has(segment)) {
      throw new TypeError(
        `invalid S3 object key: path segment ${JSON.stringify(segment)} is resolved by URL parsers, key=${JSON.stringify(location.key)}`,
      );
    }
  }
  if (addressing === "virtual" && !VIRTUAL_HOST_BUCKET.test(location.bucket)) {
    throw new TypeError(
      `invalid S3 bucket for virtual-host addressing: bucket=${JSON.stringify(location.bucket)}`,
    );
  }
}

/**
 * オブジェクトの送り先の URL を作る
 *
 * パス形式ではバケットをパスに入れる。仮想ホスト形式ではバケットをホスト名の
 * 先頭に付ける。どちらもキーの各セグメントをエンコードする。
 */
export function s3ObjectUrlOf(
  endpoint: string,
  addressing: S3Addressing,
  location: S3Location,
): string {
  const endpointUrl = new URL(endpoint);
  if (endpointUrl.protocol !== "http:" && endpointUrl.protocol !== "https:") {
    throw new TypeError(`unsupported S3 endpoint protocol: protocol=${endpointUrl.protocol}`);
  }
  if (endpointUrl.search !== "" || endpointUrl.hash !== "") {
    throw new TypeError("S3 endpoint must not have a query or fragment");
  }
  validateLocation(addressing, location);
  const basePath = endpointPathOf(endpointUrl);
  const encodedKey = encodeObjectKey(location.key);
  if (addressing === "path") {
    return `${endpointUrl.origin}${basePath}/${encodePathSegment(location.bucket)}/${encodedKey}`;
  }
  return `${endpointUrl.protocol}//${location.bucket}.${endpointUrl.host}${basePath}/${encodedKey}`;
}

/** S3 のエラー応答から、コードとメッセージを取り出す */
function parseS3Error(body: string): { readonly code?: string; readonly message?: string } {
  const code = /<Code>(?<code>[^<]*)<\/Code>/u.exec(body)?.groups?.["code"];
  const message = /<Message>(?<message>[^<]*)<\/Message>/u.exec(body)?.groups?.["message"];
  return {
    ...(code === undefined ? {} : { code }),
    ...(message === undefined ? {} : { message }),
  };
}

/** 失敗した S3 の応答からエラーを作る */
async function errorOfResponse(response: Response, method: string): Promise<S3ClientError> {
  let code: string | undefined;
  let message: string | undefined;
  if (method !== "HEAD") {
    try {
      const parsed = parseS3Error(await response.text());
      ({ code, message } = parsed);
    } catch {
      // 応答本文が読めなくても、状態コードだけで失敗を表す
    }
  }
  const details =
    message === undefined
      ? `status=${response.status}`
      : `status=${response.status}, message=${message}`;
  return new S3ClientError(response.status, code, `S3 ${method} request failed: ${details}`);
}

/** S3 互換オブジェクトストレージのクライアント */
export class S3ObjectClient {
  readonly #endpoint: URL;
  readonly #region: string;
  readonly #credentials: S3CredentialsProvider;
  readonly #addressing: S3Addressing;
  readonly #fetch: FetchLike;
  readonly #now: () => Date;

  constructor(options: S3ObjectClientOptions) {
    const endpoint = new URL(options.endpoint);
    if (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") {
      throw new TypeError(`unsupported S3 endpoint protocol: protocol=${endpoint.protocol}`);
    }
    if (endpoint.search !== "" || endpoint.hash !== "") {
      throw new TypeError("S3 endpoint must not have a query or fragment");
    }
    this.#endpoint = endpoint;
    this.#region = options.region;
    this.#credentials = options.credentials;
    this.#addressing = options.addressing ?? "path";
    this.#fetch = options.fetch ?? defaultFetch;
    this.#now = options.now ?? (() => new Date());
  }

  /** 認証情報を取得する */
  #credentialsOf(): S3Credentials | Promise<S3Credentials> {
    return typeof this.#credentials === "function" ? this.#credentials() : this.#credentials;
  }

  /** オブジェクトが存在すれば情報を返す。存在しなければ undefined を返す */
  async head(uri: string, options: S3HeadOptions = {}): Promise<S3ObjectInfo | undefined> {
    const location = parseS3Uri(uri);
    const url = s3ObjectUrlOf(this.#endpoint.href, this.#addressing, location);
    const headers: Record<string, string> = { "x-amz-content-sha256": EMPTY_PAYLOAD_HASH };
    const signed = await signAwsRequest({
      method: "HEAD",
      url,
      headers,
      payloadHash: EMPTY_PAYLOAD_HASH,
      region: this.#region,
      service: "s3",
      credentials: await this.#credentialsOf(),
      date: this.#now(),
    });
    const response = await this.#fetch(url, {
      method: "HEAD",
      headers: { ...headers, ...signed },
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    if (response.status === STATUS_NOT_FOUND) {
      return undefined;
    }
    if (!response.ok) {
      throw await errorOfResponse(response, "HEAD");
    }
    const contentLength = response.headers.get("content-length");
    if (contentLength !== null && /^\d+$/u.test(contentLength)) {
      return { size: BigInt(contentLength) };
    }
    return {};
  }

  /** オブジェクトを読み込む。存在しなければ undefined を返す */
  async get(uri: string, options: S3GetOptions = {}): Promise<Uint8Array | undefined> {
    const location = parseS3Uri(uri);
    const url = s3ObjectUrlOf(this.#endpoint.href, this.#addressing, location);
    const headers: Record<string, string> = { "x-amz-content-sha256": EMPTY_PAYLOAD_HASH };
    const signed = await signAwsRequest({
      method: "GET",
      url,
      headers,
      payloadHash: EMPTY_PAYLOAD_HASH,
      region: this.#region,
      service: "s3",
      credentials: await this.#credentialsOf(),
      date: this.#now(),
    });
    const response = await this.#fetch(url, {
      method: "GET",
      headers: { ...headers, ...signed },
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    if (response.status === STATUS_NOT_FOUND) {
      return undefined;
    }
    if (!response.ok) {
      throw await errorOfResponse(response, "GET");
    }
    return new Uint8Array(await response.arrayBuffer());
  }

  /** オブジェクトをアップロードする */
  async put(uri: string, body: Blob | Uint8Array, options: S3PutOptions = {}): Promise<void> {
    const location = parseS3Uri(uri);
    const url = s3ObjectUrlOf(this.#endpoint.href, this.#addressing, location);
    const isBlob = body instanceof Blob;
    const payloadHashOption = options.payloadHash ?? (isBlob ? "unsigned" : "sha256");
    let payloadHash: string;
    if (payloadHashOption === "unsigned") {
      payloadHash = "UNSIGNED-PAYLOAD";
    } else if (isBlob) {
      payloadHash = await sha256Hex(new Uint8Array(await body.arrayBuffer()));
    } else {
      payloadHash = await sha256Hex(body);
    }
    const headers: Record<string, string> = { "x-amz-content-sha256": payloadHash };
    if (options.contentType !== undefined) {
      headers["content-type"] = options.contentType;
    }
    const signed = await signAwsRequest({
      method: "PUT",
      url,
      headers,
      payloadHash,
      region: this.#region,
      service: "s3",
      credentials: await this.#credentialsOf(),
      date: this.#now(),
    });
    const fetchBody: BodyInit = body instanceof Blob ? body : new Uint8Array(body);
    const response = await this.#fetch(url, {
      method: "PUT",
      headers: { ...headers, ...signed },
      body: fetchBody,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    if (!response.ok) {
      throw await errorOfResponse(response, "PUT");
    }
  }
}

// リモートのリクエストに認証ヘッダーを付ける。
//
// 認証の手順そのものはクライアントから分け、bearer token と SigV4 を差し込める
// 形にする。OAuth 2 の token の取得は、同じインターフェースを実装する別の
// プロバイダーとして後から追加できる。

import { sha256Hex, signAwsRequest } from "./sig_v4.ts";
import type { SigV4Credentials } from "./sig_v4.ts";

/** 認証プロバイダーへ渡すリクエスト */
export interface AuthRequest {
  /** HTTP メソッド */
  readonly method: string;
  /** 送る URL */
  readonly url: string;
  /** すでに付けるヘッダー。署名の対象にする */
  readonly headers: Readonly<Record<string, string>>;
  /** JSON の本文など。文字列またはバイト列 */
  readonly body?: string | Uint8Array;
}

/** リクエストにヘッダーを追加する認証プロバイダー */
export interface RequestAuth {
  /** 追加するヘッダーを返す */
  readonly authorize: (request: AuthRequest) => Promise<Readonly<Record<string, string>>>;
}

/** bearer token を Authorization ヘッダーに付ける認証プロバイダー */
export function bearerAuth(token: string | (() => string | Promise<string>)): RequestAuth {
  return {
    async authorize(): Promise<Readonly<Record<string, string>>> {
      const value = typeof token === "function" ? await token() : token;
      if (value === "") {
        throw new TypeError("bearer token must not be empty");
      }
      return { authorization: `Bearer ${value}` };
    },
  };
}

/** SigV4 認証プロバイダーの設定 */
export interface SigV4AuthOptions {
  /** 署名に使うリージョン */
  readonly region: string;
  /** 署名に使うサービス名 */
  readonly service: string;
  /** 認証情報、または認証情報を取得する関数 */
  readonly credentials: SigV4Credentials | (() => SigV4Credentials | Promise<SigV4Credentials>);
  /**
   * x-amz-content-sha256 ヘッダーを付けるか
   *
   * S3 の API はこのヘッダーを必要とする。S3 以外の AWS の API では通常は
   * 不要なので、既定値は false にする。
   */
  readonly includeContentSha256?: boolean;
  /** 署名に使う時刻。省略した場合は現在時刻 */
  readonly now?: () => Date;
}

/** SigV4 でリクエストを署名する認証プロバイダー */
export function sigV4Auth(options: SigV4AuthOptions): RequestAuth {
  return {
    async authorize(request: AuthRequest): Promise<Readonly<Record<string, string>>> {
      const credentials =
        typeof options.credentials === "function"
          ? await options.credentials()
          : options.credentials;
      let { headers } = request;
      let payloadHash: string | undefined;
      if (options.includeContentSha256 === true) {
        payloadHash = await sha256Hex(request.body ?? new Uint8Array(new ArrayBuffer(0)));
        headers = { ...headers, "x-amz-content-sha256": payloadHash };
      }
      return signAwsRequest({
        method: request.method,
        url: request.url,
        headers,
        ...(payloadHash === undefined ? {} : { payloadHash }),
        ...(request.body === undefined ? {} : { body: request.body }),
        region: options.region,
        service: options.service,
        credentials,
        ...(options.now === undefined ? {} : { date: options.now() }),
      });
    },
  };
}

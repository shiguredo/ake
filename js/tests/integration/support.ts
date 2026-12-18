// 実サービス結合テストで共通に使う処理。
//
// kikyo-local は認証を有効にすると、warehouse バケットを署名付きの S3 リクエストで
// 先に作る必要がある。テスト自身が S3 クライアントの署名処理を使ってバケットを
// 用意することで、CI に別の S3 クライアントを追加しない。

import { IcebergRestCatalogError } from "../../src/remote/iceberg_rest_catalog.ts";
import { sha256Hex, signAwsRequest } from "../../src/remote/sig_v4.ts";

/** REST カタログの拒否応答だけを取り出し、接続エラーや成功とは区別する */
export async function restErrorOf(operation: Promise<unknown>): Promise<IcebergRestCatalogError> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof IcebergRestCatalogError) {
      return error;
    }
    throw error;
  }
  throw new Error("REST catalog operation must fail");
}

/** 環境変数を取り出す。設定されていなければ結合テストを実行できないため失敗する */
export function environmentOf(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === "") {
    throw new Error(`integration environment variable is missing: name=${name}`);
  }
  return value;
}

/** テスト用のバケットを作るための接続情報 */
export interface IntegrationBucket {
  /** S3 互換 API のエンドポイント */
  readonly endpoint: string;
  /** SigV4 のリージョン */
  readonly region: string;
  /** 作るバケット */
  readonly bucket: string;
  /** アクセスキー ID */
  readonly accessKeyId: string;
  /** シークレットアクセスキー */
  readonly secretAccessKey: string;
}

/**
 * テスト用のバケットを用意する
 *
 * すでに存在する場合も成功する。kikyo-local は既存のバケットへの CreateBucket に
 * 200 を返すため、複数のテストが並行して呼んでも問題ない。
 */
export async function ensureBucket(bucket: IntegrationBucket): Promise<void> {
  const payloadHash = await sha256Hex("");
  const url = `${bucket.endpoint.replace(/\/+$/u, "")}/${encodeURIComponent(bucket.bucket)}`;
  const headers = { "x-amz-content-sha256": payloadHash };
  const signed = await signAwsRequest({
    method: "PUT",
    url,
    headers,
    payloadHash,
    region: bucket.region,
    service: "s3",
    credentials: {
      accessKeyId: bucket.accessKeyId,
      secretAccessKey: bucket.secretAccessKey,
    },
  });
  const response = await fetch(url, {
    method: "PUT",
    headers: { ...headers, ...signed },
  });
  if (!response.ok) {
    throw new Error(
      `failed to create integration bucket: status=${response.status}, body=${await response.text()}`,
    );
  }
}

/** XML の文字列をエスケープする */
function xmlEscape(value: string): string {
  return value
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&apos;");
}

/**
 * テスト用のバケットにブラウザからの S3 リクエストを許可する CORS を設定する
 *
 * kikyo-local はバケットごとの CORS 設定を参照して、プリフライトと応答の CORS
 * ヘッダーを決める。ブラウザのテストページと同じオリジンだけを許可する。
 */
export async function configureBucketCors(
  bucket: IntegrationBucket,
  origin: string,
): Promise<void> {
  const body = `<?xml version="1.0" encoding="UTF-8"?>
<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <CORSRule>
    <AllowedOrigin>${xmlEscape(origin)}</AllowedOrigin>
    <AllowedMethod>PUT</AllowedMethod>
    <AllowedMethod>HEAD</AllowedMethod>
    <AllowedMethod>GET</AllowedMethod>
    <AllowedHeader>authorization</AllowedHeader>
    <AllowedHeader>content-type</AllowedHeader>
    <AllowedHeader>x-amz-content-sha256</AllowedHeader>
    <AllowedHeader>x-amz-date</AllowedHeader>
    <AllowedHeader>x-amz-security-token</AllowedHeader>
    <ExposeHeader>ETag</ExposeHeader>
    <MaxAgeSeconds>600</MaxAgeSeconds>
  </CORSRule>
</CORSConfiguration>`;
  const payloadHash = await sha256Hex(body);
  const url = `${bucket.endpoint.replace(/\/+$/u, "")}/${encodeURIComponent(bucket.bucket)}?cors`;
  const headers = {
    "content-type": "application/xml",
    "x-amz-content-sha256": payloadHash,
  };
  const signed = await signAwsRequest({
    method: "PUT",
    url,
    headers,
    payloadHash,
    region: bucket.region,
    service: "s3",
    credentials: {
      accessKeyId: bucket.accessKeyId,
      secretAccessKey: bucket.secretAccessKey,
    },
  });
  const response = await fetch(url, {
    method: "PUT",
    headers: { ...headers, ...signed },
    body,
  });
  if (!response.ok) {
    throw new Error(
      `failed to configure bucket CORS: status=${response.status}, body=${await response.text()}`,
    );
  }
}

/** S3 Tables のテスト用接続情報 */
export interface IntegrationS3Tables {
  /** S3 Tables 管理 API のベース URL */
  readonly managementEndpoint: string;
  /** SigV4 のリージョン */
  readonly region: string;
  /** アクセスキー ID */
  readonly accessKeyId: string;
  /** シークレットアクセスキー */
  readonly secretAccessKey: string;
}

/** S3 Tables のテーブルバケットを作り、ARN を返す */
export async function createS3TablesBucket(
  tables: IntegrationS3Tables,
  name: string,
): Promise<string> {
  const url = `${tables.managementEndpoint.replace(/\/+$/u, "")}/buckets`;
  const body = JSON.stringify({ name });
  const headers = { "content-type": "application/json" };
  const signed = await signAwsRequest({
    method: "PUT",
    url,
    headers,
    body,
    region: tables.region,
    service: "s3tables",
    credentials: {
      accessKeyId: tables.accessKeyId,
      secretAccessKey: tables.secretAccessKey,
    },
  });
  const response = await fetch(url, {
    method: "PUT",
    headers: { ...headers, ...signed },
    body,
  });
  const text = await response.text();
  if (!response.ok) {
    throw new Error(`failed to create S3 Tables bucket: status=${response.status}, body=${text}`);
  }
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new Error(`S3 Tables bucket response is not JSON: body=${text}`);
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`S3 Tables bucket response is not an object: body=${text}`);
  }
  const { arn } = value as { readonly arn?: unknown };
  if (typeof arn !== "string") {
    throw new TypeError(`S3 Tables bucket response has no ARN: body=${text}`);
  }
  return arn;
}

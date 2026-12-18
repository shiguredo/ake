// 実サービス結合テストで共通に使う処理。
//
// S3 Tables は管理 API でテーブルバケットを作り、Polaris は S3 互換 API で
// 通常のバケットを用意する。いずれも Ake の署名処理を使う。

import { IcebergRestCatalogError } from "../../src/remote/iceberg_rest_catalog.ts";
import { S3ObjectClient } from "../../src/remote/s3.ts";
import { sha256Hex, signAwsRequest } from "../../src/remote/sig_v4.ts";
import type { IntegrationCatalog } from "./catalog.ts";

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

/** S3 互換 API の接続先と、通常の S3 操作および Polaris で使うバケット */
export function integrationBucket(): IntegrationBucket {
  return {
    endpoint: environmentOf("AKE_REMOTE_S3_ENDPOINT"),
    region: environmentOf("AKE_REMOTE_S3_REGION"),
    bucket: environmentOf("AKE_REMOTE_S3_BUCKET"),
    accessKeyId: environmentOf("AKE_REMOTE_S3_ACCESS_KEY_ID"),
    secretAccessKey: environmentOf("AKE_REMOTE_S3_SECRET_ACCESS_KEY"),
  };
}

/** カタログが返した S3 URI に直接アクセスするクライアント */
export function integrationStorage(): S3ObjectClient {
  const { endpoint, region, accessKeyId, secretAccessKey } = integrationBucket();
  return new S3ObjectClient({ endpoint, region, credentials: { accessKeyId, secretAccessKey } });
}

/** カタログごとに保存先を用意して、ブラウザにも渡せる接続設定を返す */
export async function prepareCatalog(): Promise<IntegrationCatalog> {
  const type = environmentOf("AKE_REMOTE_CATALOG");
  const uri = environmentOf("AKE_REMOTE_REST_URI");
  const bucket = integrationBucket();
  if (type === "s3tables") {
    const { region, accessKeyId, secretAccessKey } = bucket;
    const managementEndpoint = environmentOf("AKE_REMOTE_S3TABLES_ENDPOINT");
    const warehouse = await createS3TablesBucket(
      { managementEndpoint, region, accessKeyId, secretAccessKey },
      `ake-${crypto.randomUUID()}`,
    );
    return { type, uri, warehouse, region, credentials: { accessKeyId, secretAccessKey } };
  }
  if (type === "polaris") {
    await ensureBucket(bucket);
    return {
      type,
      uri,
      warehouse: environmentOf("AKE_REMOTE_REST_WAREHOUSE"),
      token: environmentOf("AKE_REMOTE_REST_TOKEN"),
    };
  }
  throw new Error(`expected s3tables or polaris: AKE_REMOTE_CATALOG=${type}`);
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

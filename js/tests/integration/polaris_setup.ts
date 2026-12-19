// リモート結合テストで使う Apache Polaris のカタログを作成し、Bearer トークンを返す。
//
// Docker Compose で起動した Polaris と kikyo-local を前提にする。kikyo-local の
// バケットと CORS はテスト側が用意するため、ここでは Polaris のカタログだけを作る。
// 標準エラー出力に進捗を書き、標準出力にはテストで使うトークンだけを書く。
//
// 環境変数の既定値は Docker Compose のサービス構成に合わせる。
// Node.js 24 がそのまま TypeScript を実行するため、型の除去だけで済む構文だけを使う。

import { setTimeout as delay } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";

import { parseJson } from "../../src/remote/json.ts";
import type { JsonObject, JsonValue } from "../../src/remote/json.ts";

/** 起動待ちの間隔 (ミリ秒) */
const POLARIS_POLL_INTERVAL_MS = 1000;

/** 個々の HTTP 要求に設ける期限 (ミリ秒)。応答が返らない場合でも CI が止まらないようにする */
const REQUEST_TIMEOUT_MS = 30_000;

/** JSON の値がオブジェクトかどうかを返す */
function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 環境変数を取り出す。空文字列は未設定として扱う */
function environmentOf(name: string, defaultValue: string): string {
  const value = process.env[name];
  return value === undefined || value === "" ? defaultValue : value;
}

/** カタログを作るときに使う設定 */
interface CatalogConfig {
  /** カタログの名前 */
  readonly catalog: string;
  /** テストが使う S3 のエンドポイント */
  readonly s3Endpoint: string;
  /** Polaris 自身が使う S3 のエンドポイント */
  readonly s3InternalEndpoint: string;
  /** テーブルの保存先にするバケット */
  readonly bucket: string;
  /** S3 のリージョン */
  readonly region: string;
}

/** 指定した URL の Polaris が応答するまで待つ */
async function waitForPolaris(healthUrl: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  // 接続や応答本文の読み取りが止まっても、起動待ち全体の期限で中断する。
  const signal = AbortSignal.timeout(timeoutMs);
  while (!signal.aborted) {
    try {
      const response = await fetch(healthUrl, { signal });
      if (response.ok) {
        const body = parseJson(await response.text());
        if (isJsonObject(body) && body["status"] === "UP") {
          return;
        }
      } else {
        // 応答本文を使わないので、接続を解放してから次の試行に進む
        await response.body?.cancel();
      }
    } catch {
      // 起動前の接続失敗は、期限まで待ち続ける
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      break;
    }
    await delay(Math.min(POLARIS_POLL_INTERVAL_MS, remaining));
  }
  throw new Error(`Polaris did not become healthy: url=${healthUrl}`);
}

/** OAuth の client credentials でアクセストークンを得る */
async function issueToken(
  polarisUrl: string,
  clientId: string,
  clientSecret: string,
): Promise<string> {
  const body = new URLSearchParams({
    grant_type: "client_credentials",
    client_id: clientId,
    client_secret: clientSecret,
    scope: "PRINCIPAL_ROLE:ALL",
  });
  const response = await fetch(`${polarisUrl}/api/catalog/v1/oauth/tokens`, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body,
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  // トークンを含む応答本文はエラーや CI のログに出さない。
  if (!response.ok) {
    // 応答本文は読まずに破棄し、内容が例外に含まれないようにする
    await response.body?.cancel();
    throw new Error(`failed to issue Polaris token: status=${response.status}`);
  }
  const value = parseJson(await response.text());
  if (!isJsonObject(value)) {
    throw new Error("Polaris token response is not an object");
  }
  const token = value["access_token"];
  if (typeof token !== "string" || token === "" || /[\r\n]/u.test(token)) {
    throw new Error("Polaris token response has no valid single-line access token");
  }
  return token;
}

/** Polaris が追加した属性は無視するが、保存先の許可リストなどの配列は全体を照合する */
function matchesCatalogConfig(actual: JsonValue | undefined, expected: JsonValue): boolean {
  if (!isJsonObject(expected)) {
    return isDeepStrictEqual(actual, expected);
  }
  return (
    isJsonObject(actual) &&
    Object.entries(expected).every(([key, value]) => matchesCatalogConfig(actual[key], value))
  );
}

/** S3 をストレージに使うカタログを作る。既存のものは設定が一致する場合だけ再利用する */
async function createCatalog(
  polarisUrl: string,
  token: string,
  config: CatalogConfig,
): Promise<void> {
  // Management API の CreateCatalogRequest は Catalog を catalog キーで包む。
  // Catalog スキーマに readOnly は無い (Apache Polaris 1.9.1 の Management API 仕様)。
  const payload = {
    catalog: {
      name: config.catalog,
      type: "INTERNAL",
      properties: {
        "default-base-location": `s3://${config.bucket}/`,
      },
      storageConfigInfo: {
        storageType: "S3",
        allowedLocations: [`s3://${config.bucket}/`],
        endpoint: config.s3Endpoint,
        endpointInternal: config.s3InternalEndpoint,
        pathStyleAccess: true,
        // kikyo-local は STS を実装していないため、Polaris から STS を呼ばない。
        // テストは Ake が S3 へ直接アクセスするための静的な資格情報を使う
        stsUnavailable: true,
        region: config.region,
      },
    },
  };
  const url = `${polarisUrl}/api/management/v1/catalogs`;
  const headers = { authorization: `Bearer ${token}`, accept: "application/json" };
  const response = await fetch(url, {
    method: "POST",
    headers: { ...headers, "content-type": "application/json" },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (response.status === 409) {
    // 409 の応答本文は使わないので、接続を解放してから既存の設定を読みに行く
    await response.body?.cancel();
    const existing = await fetch(`${url}/${encodeURIComponent(config.catalog)}`, {
      headers,
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });
    if (!existing.ok) {
      await existing.body?.cancel();
      throw new Error(`failed to load existing Polaris catalog: status=${existing.status}`);
    }
    // GET /catalogs/{name} は Catalog を直接返すため、POST の包みを外した
    // catalog オブジェクトと照合する
    // 設定が違う場合も、資格情報を含み得る応答はログに残さない。
    if (!matchesCatalogConfig(parseJson(await existing.text()), payload.catalog)) {
      throw new Error(`existing Polaris catalog configuration differs: name=${config.catalog}`);
    }
    process.stderr.write(`既存の Polaris のカタログを再利用します: name=${config.catalog}\n`);
    return;
  }
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`failed to create Polaris catalog: status=${response.status}`);
  }
  process.stderr.write(`Polaris のカタログを作成しました: name=${config.catalog}\n`);
}

const polarisUrl = environmentOf("AKE_REMOTE_POLARIS_URL", "http://127.0.0.1:8181").replace(
  /\/+$/u,
  "",
);
const healthUrl = environmentOf("AKE_REMOTE_POLARIS_HEALTH_URL", "http://127.0.0.1:8182/q/health");
const clientId = environmentOf("AKE_REMOTE_POLARIS_CLIENT_ID", "root");
const clientSecret = environmentOf("AKE_REMOTE_POLARIS_CLIENT_SECRET", "s3cr3t");
const catalog = environmentOf("AKE_REMOTE_REST_WAREHOUSE", "ake");
const s3Endpoint = environmentOf("AKE_REMOTE_S3_ENDPOINT", "http://127.0.0.1:9000");
const s3InternalEndpoint = environmentOf(
  "AKE_REMOTE_POLARIS_S3_INTERNAL_ENDPOINT",
  "http://kikyo-local:9000",
);
const bucket = environmentOf("AKE_REMOTE_S3_BUCKET", "warehouse");
const region = environmentOf("AKE_REMOTE_S3_REGION", "us-east-1");

await waitForPolaris(healthUrl, 120_000);
const token = await issueToken(polarisUrl, clientId, clientSecret);
await createCatalog(polarisUrl, token, { catalog, s3Endpoint, s3InternalEndpoint, bucket, region });
process.stdout.write(`${token}\n`);

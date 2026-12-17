// ブラウザのリモート結合テストの準備。
//
// kikyo-local の S3 互換 API は、ブラウザから直接アクセスするためにバケットの
// CORS 設定を必要とする。Playwright のテストを始める前に、テスト用バケットと
// テストページのオリジンを許可する CORS を用意する。

import { configureBucketCors, ensureBucket, environmentOf } from "../tests/integration/support.ts";
import type { IntegrationBucket } from "../tests/integration/support.ts";

/** 既定のテストページのポート */
const DEFAULT_PORT = 5179;

export default async function remoteGlobalSetup(): Promise<void> {
  const port = Number(process.env["AKE_REMOTE_E2E_PORT"] ?? DEFAULT_PORT);
  const bucket: IntegrationBucket = {
    endpoint: environmentOf("AKE_REMOTE_S3_ENDPOINT"),
    region: environmentOf("AKE_REMOTE_S3_REGION"),
    bucket: environmentOf("AKE_REMOTE_S3_BUCKET"),
    accessKeyId: environmentOf("AKE_REMOTE_S3_ACCESS_KEY_ID"),
    secretAccessKey: environmentOf("AKE_REMOTE_S3_SECRET_ACCESS_KEY"),
  };
  await ensureBucket(bucket);
  await configureBucketCors(bucket, `http://localhost:${port}`);
}

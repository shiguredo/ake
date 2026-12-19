// ブラウザのリモート結合テストの準備。
//
// kikyo-local の S3 互換 API は、ブラウザから直接アクセスするためにバケットの
// CORS 設定を必要とする。Playwright のテストを始める前に、テスト用バケットと
// テストページのオリジンを許可する CORS を用意する。

import {
  configureBucketCors,
  ensureBucket,
  integrationBucket,
} from "../tests/integration/support.ts";

/** 既定のテストページのポート */
const DEFAULT_PORT = 5179;

export default async function remoteGlobalSetup(): Promise<void> {
  const port = Number(process.env["AKE_REMOTE_E2E_PORT"] ?? DEFAULT_PORT);
  const bucket = integrationBucket();
  await ensureBucket(bucket);
  await configureBucketCors(bucket, `http://localhost:${port}`);
}

// Node.js とブラウザの両方から同じ REST カタログに接続する。
// Playwright に渡す設定には関数を含めず、リクエストを送る側で認証を組み立てる。

import { bearerAuth, sigV4Auth } from "../../src/remote/auth.ts";
import type { SigV4Credentials } from "../../src/remote/sig_v4.ts";

/** S3 Tables の warehouse はテーブルバケットの ARN、Polaris ではカタログ名を使う */
export type IntegrationCatalog = {
  readonly uri: string;
  readonly warehouse: string;
} & (
  | { readonly type: "s3tables"; readonly region: string; readonly credentials: SigV4Credentials }
  | { readonly type: "polaris"; readonly token: string }
);

/** REST クライアントと Store.push で同じ認証を使う */
export function catalogOptions(config: IntegrationCatalog) {
  const auth =
    config.type === "s3tables"
      ? sigV4Auth({ service: "s3tables", region: config.region, credentials: config.credentials })
      : bearerAuth(config.token);
  return { uri: config.uri, warehouse: config.warehouse, auth };
}

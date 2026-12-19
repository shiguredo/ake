// Node.js とブラウザの両方から同じ REST カタログに接続する。
// Playwright に渡す設定には関数を含めず、リクエストを送る側で認証を組み立てる。

import { bearerAuth, sigV4Auth } from "../../src/remote/auth.ts";
import {
  icebergRestCatalogBaseUri,
  icebergRestCatalogUrl,
} from "../../src/remote/iceberg_rest_catalog.ts";
import type { IcebergRestCatalogClient } from "../../src/remote/iceberg_rest_catalog.ts";
import type { SigV4Credentials } from "../../src/remote/sig_v4.ts";
import { encodeNamespacePath } from "../../src/remote/uri.ts";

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

/** push で作った Polaris のテスト用テーブルを外部から削除する */
export async function dropPolarisTestTable(
  client: IcebergRestCatalogClient,
  config: IntegrationCatalog,
  namespace: readonly string[],
): Promise<Response> {
  const { defaults, overrides } = client.config;
  const url = icebergRestCatalogUrl(
    icebergRestCatalogBaseUri(overrides["uri"] ?? config.uri),
    overrides["prefix"] ?? defaults["prefix"] ?? "",
    `namespaces/${encodeNamespacePath(namespace)}/tables/events`,
  );
  // テスト対象以外のカタログや、別のオリジンには認証情報を転送しない。
  if (config.type !== "polaris" || new URL(url).origin !== new URL(config.uri).origin) {
    throw new Error("unexpected catalog for test table removal");
  }
  const headers = await catalogOptions(config).auth.authorize({
    method: "DELETE",
    url,
    headers: {},
  });
  return fetch(url, { method: "DELETE", headers, redirect: "error" });
}

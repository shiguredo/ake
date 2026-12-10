// 配布物 (dist) を相手にする E2E テストでストアを開くための入口。
//
// 公開 API の Store.open だけを使う。内部設定は公開 API ではないため渡せない。渡された
// 場合は、設定を黙って無視してテストが偶然通らないよう、その場で失敗させる。
// そのため、配布物を相手にするプロジェクトは、内部設定を必要としないテストだけを実行する。
// パーティション幅は公開設定なので、内部設定から分けて Store.open へ渡す。

import { Store } from "@shiguredo/ake/api";
import type { StoreOptions } from "@shiguredo/ake/api";

import type { StoreTestOptions } from "./api.ts";

/** ストアを開く。内部設定が渡された場合は失敗する */
export function openStore(options: StoreTestOptions): Promise<Store> {
  const { directory, partitionMs, retention, ...internal } = options;
  const internalKeys = Object.keys(internal);
  if (internalKeys.length > 0) {
    throw new Error(
      `internal store options are not available with the published package: keys=${internalKeys.join(",")}`,
    );
  }
  // exactOptionalPropertyTypes のため、指定がある場合だけ渡す
  const publicOptions: StoreOptions = {
    directory,
    ...(partitionMs === undefined ? {} : { partitionMs }),
    ...(retention === undefined ? {} : { retention }),
  };
  return Store.open(publicOptions);
}

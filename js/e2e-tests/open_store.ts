// ソースの E2E テストでストアを開くための入口。
//
// E2E テストは、公開 API にない内部設定を使う。内部設定はパッケージの公開エントリには
// 出さないため、ソースを直接参照するこの E2E だけで、store.ts の openConfiguredStore を
// このモジュールに閉じ込めて使う。パーティション幅は公開設定なので、内部設定とは分けて
// Store.open へ渡す。
//
// 配布物 (dist) を相手にする E2E は、公開 API だけを使う public_main.ts を使う。切り替えは
// vite.config.ts の alias と tsconfig.json の paths で行う。

import { openConfiguredStore } from "../src/store.ts";
import type { Store, StoreOptions } from "../src/store.ts";
import type { StoreTestOptions } from "./api.ts";

/** 公開設定とテスト用設定を分けてストアを開く */
export function openStore(options: StoreTestOptions): Promise<Store> {
  const { directory, partitionMs, retention, ...internal } = options;
  // exactOptionalPropertyTypes のため、指定がある場合だけ渡す
  const publicOptions: StoreOptions = {
    directory,
    ...(partitionMs === undefined ? {} : { partitionMs }),
    ...(retention === undefined ? {} : { retention }),
  };
  return openConfiguredStore(publicOptions, internal);
}

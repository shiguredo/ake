// 画面に出す失敗の発生源の判定を確かめる。
//
// サンプルは、利用者の操作、自動で実行し直すクエリ、統計情報の収集の失敗を、同じ 1 か所に
// 表示する。文言の一致で判定すると、たまたま同じ文言の失敗を、別の発生源の成功が消して
// しまう。表示した発生源が回復したときだけ、その失敗を消すことを確かめる。

import { assert, test } from "vite-plus/test";

import { NO_SHOWN_ERROR, clearedShownErrorOf, shownErrorOf } from "../examples/error_display.ts";

test("自動クエリの成功は、自動クエリの失敗を消す", () => {
  const shown = shownErrorOf("autoQuery", "query failed");
  const cleared = clearedShownErrorOf(shown, "autoQuery");
  assert.deepEqual(
    cleared,
    NO_SHOWN_ERROR,
    `自動クエリの失敗が消えていない: ${JSON.stringify(cleared)}`,
  );
});

test("自動クエリの成功は、利用者の操作の失敗を消さない", () => {
  // 文言が同じでも、発生源が違う失敗は消さない。文言の一致で判定すると、たまたま同じ
  // 文言になった利用者の操作の失敗を、自動のクエリの成功が消してしまう
  const shown = shownErrorOf("operation", "query failed");
  const cleared = clearedShownErrorOf(shown, "autoQuery");
  assert.deepEqual(
    cleared,
    shown,
    `自動クエリの成功が利用者の操作の失敗を消している: ${JSON.stringify(cleared)}`,
  );
});

test("統計情報の収集の成功は、収集の失敗だけを消す", () => {
  // 収集の失敗も、自動のクエリの失敗と同じく、文言ではなく発生源で判定する
  const collected = clearedShownErrorOf(shownErrorOf("collect", "stats failed"), "collect");
  assert.deepEqual(
    collected,
    NO_SHOWN_ERROR,
    `収集の失敗が消えていない: ${JSON.stringify(collected)}`,
  );
  const operation = shownErrorOf("operation", "stats failed");
  assert.deepEqual(
    clearedShownErrorOf(operation, "collect"),
    operation,
    "収集の成功が利用者の操作の失敗を消している",
  );
  const autoQuery = shownErrorOf("autoQuery", "stats failed");
  assert.deepEqual(
    clearedShownErrorOf(autoQuery, "collect"),
    autoQuery,
    "収集の成功が自動クエリの失敗を消している",
  );
});

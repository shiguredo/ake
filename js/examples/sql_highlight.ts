// SQL を Shiki で構文ハイライトする。
//
// サンプルで使うのは SQL の言語と GitHub の明暗 2 テーマだけなので、すべての言語とテーマを
// 含む shiki 本体ではなく、必要なものだけを読み込む fine-grained bundle を使う。
// 正規表現エンジンは、Wasm の読み込みが不要な JavaScript エンジンにする。

import { createHighlighterCoreSync } from "shiki/core";
import { createJavaScriptRegexEngine } from "shiki/engine/javascript";
import sql from "shiki/langs/sql.mjs";
import githubDark from "shiki/themes/github-dark.mjs";
import githubLight from "shiki/themes/github-light.mjs";

/** 画面の背景に合わせたハイライトのテーマ */
export type SqlHighlightTheme = "light" | "dark";

/** テーマごとの Shiki のテーマ名 */
const THEME_NAMES = {
  light: "github-light",
  dark: "github-dark",
} as const satisfies Record<SqlHighlightTheme, string>;

// ハイライターの生成は高価なので、モジュールで 1 度だけ作って使い回す
const highlighter = createHighlighterCoreSync({
  themes: [githubLight, githubDark],
  langs: [sql],
  engine: createJavaScriptRegexEngine(),
});

/** SQL を、<pre><code> を含む HTML にハイライトする */
export function highlightSqlBlock(sqlText: string, theme: SqlHighlightTheme): string {
  return highlighter.codeToHtml(sqlText, {
    lang: "sql",
    theme: THEME_NAMES[theme],
  });
}

/** SQL を、pre や code を含まないインラインの HTML にハイライトする。改行は <br> になる */
export function highlightSqlInline(sqlText: string, theme: SqlHighlightTheme): string {
  return highlighter.codeToHtml(sqlText, {
    lang: "sql",
    theme: THEME_NAMES[theme],
    structure: "inline",
  });
}

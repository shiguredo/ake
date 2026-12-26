import { readFile } from "node:fs/promises";
import { basename, dirname, relative, resolve } from "node:path";

import { defineConfig } from "vite-plus";
import { Rolldown } from "vite-plus/pack";

/** ワーカーのエントリを、単独で読み込めるスクリプトの URL として import する指定 */
const WORKER_QUERY = "?worker&url";

/** ファイルを、その URL として import する指定 */
const URL_QUERY = "?url";

/**
 * Rolldown のプラグインの文脈のうち、このプラグインが使う部分
 *
 * 配布するワーカーと .wasm は、asset として出力する。
 */
interface AssetEmitContext {
  emitFile: (file: { type: "asset"; source: string | Uint8Array; fileName: string }) => string;
}

/**
 * コードに残った「import.meta.url を基準にした相対 URL の参照」
 *
 * Rolldown はこの形の参照を解決せず、参照先のファイルも出力しない。ワーカーに残っていると、
 * 配布物にないファイルを指すことになる。
 */
const IMPORT_META_URL_REFERENCE = /new URL\([^)]*,\s*import\.meta\.url\s*\)/u;

/**
 * ワーカーのエントリを単独でバンドルし、import を持たない ES module のコードを返す
 *
 * 本体のビルドに相乗りさせると、共有のチャンクへの相対 import が残る。利用側のバンドラーは、
 * ワーカーのスクリプトをファイルとしてコピーするだけなので、その import を解決できない。
 */
async function bundleWorker(workerPath: string): Promise<string> {
  const build = await Rolldown.rolldown({
    input: workerPath,
    platform: "browser",
    transform: { target: "esnext" },
  });
  try {
    const { output } = await build.generate({ format: "esm" });
    const [chunk, ...rest] = output;
    if (chunk.type !== "chunk" || rest.length > 0) {
      throw new Error(
        `worker must be a single chunk: expected 1 output, actual=${output.length}, path=${workerPath}`,
      );
    }
    if (chunk.imports.length > 0 || chunk.dynamicImports.length > 0) {
      throw new Error(
        `worker must not have imports: static=${chunk.imports.length}, dynamic=${chunk.dynamicImports.length}, path=${workerPath}`,
      );
    }
    if (IMPORT_META_URL_REFERENCE.test(chunk.code)) {
      throw new Error(
        `worker must not reference files relative to import.meta.url: path=${workerPath}`,
      );
    }
    return chunk.code;
  } finally {
    // Rolldown のネイティブのリソースを解放する
    await build.close();
  }
}

/** ワーカーを出力するときのファイル名を返す */
function workerFileName(workerPath: string): string {
  const sourceRoot = resolve(import.meta.dirname, "src");
  const relativePath = relative(sourceRoot, workerPath).replaceAll("\\", "/");
  return `${relativePath.replace(/\.ts$/u, "").replaceAll("/", "-")}.js`;
}

/**
 * ワーカーと .wasm を、配布物に同梱するためのプラグイン
 *
 * `?worker&url` で import したワーカーは、単独でバンドルして asset として出力する。
 * `.wasm?url` で import したファイルは、そのまま asset として出力する。どちらの import も、
 * 出力したファイルの URL に置き換える。開発時は、同じ import を Vite が解決する。
 */
function akeAssetPlugin(): {
  name: string;
  resolveId: (source: string, importer?: string) => string | undefined;
  load: (this: AssetEmitContext, id: string) => Promise<string | undefined>;
} {
  return {
    name: "ake-asset",
    resolveId(source, importer) {
      const query = [WORKER_QUERY, URL_QUERY].find((candidate) => source.endsWith(candidate));
      if (importer === undefined || query === undefined) {
        return;
      }
      return resolve(dirname(importer), source.slice(0, -query.length)) + query;
    },
    async load(id) {
      const isWorker = id.endsWith(WORKER_QUERY);
      if (!isWorker && !id.endsWith(URL_QUERY)) {
        return;
      }
      const path = id.slice(0, -(isWorker ? WORKER_QUERY : URL_QUERY).length);
      const reference = this.emitFile({
        type: "asset",
        source: isWorker ? await bundleWorker(path) : await readFile(path),
        fileName: isWorker ? workerFileName(path) : basename(path),
      });
      return `export default import.meta.ROLLUP_FILE_URL_${reference};`;
    },
  };
}

export default defineConfig({
  // ===== 配布用のビルド (vp pack) =====
  pack: {
    entry: [
      resolve(import.meta.dirname, "src/index.ts"),
      resolve(import.meta.dirname, "src/api/index.ts"),
    ],
    format: ["esm"],
    outDir: "dist",
    dts: true,
    platform: "browser",
    // ブラウザ向けであり、構文は変換しない (tsconfig.json の target と同じ扱いにする)
    target: "esnext",
    plugins: [akeAssetPlugin()],
  },
  test: {
    // 単体テストと PBT を対象にする (E2E テストは Playwright で実行する)
    include: ["tests/*.test.ts", "tests/*.prop.ts"],
  },
  fmt: {
    // import の並び順は、lint ではなくフォーマッタで揃える
    sortImports: true,
    // src/wasm は ake-wasm から生成したコードであり、整形しない
    ignorePatterns: [
      "dist/**",
      "test-results/**",
      "playwright-report/**",
      "src/wasm/**",
      "src/wasm-sql/**",
    ],
  },
  // ===== oxlint =====
  lint: {
    // src/wasm は ake-wasm から生成したコードであり、lint しない
    ignorePatterns: [
      "dist/**",
      "test-results/**",
      "playwright-report/**",
      "src/wasm/**",
      "src/wasm-sql/**",
    ],
    options: {
      // 型情報を使う lint を有効化する
      typeAware: true,
      typeCheck: true,
      // 不要な lint ディレクティブが残ったらエラーにする
      reportUnusedDisableDirectives: "error",
    },
    plugins: ["typescript", "oxc", "unicorn", "import", "promise", "vitest", "jsx-a11y"],
    categories: {
      // 明らかに間違っているコード
      correctness: "error",
      // パフォーマンスに影響するコード
      perf: "error",
      // 疑わしいコード
      suspicious: "error",
      // 厳格なルール
      pedantic: "error",
      // 制限ルールは rules で個別に設定する
      restriction: "off",
      // スタイルルール
      style: "error",
    },
    rules: {
      // ===== 必ず error にするもの =====
      // any 型の明示的使用を禁止
      "typescript/no-explicit-any": "error",
      // 非 null アサーション (!) を禁止
      "typescript/no-non-null-assertion": "error",
      // 未処理の Promise を禁止
      "typescript/no-floating-promises": "error",
      // import type を強制
      "typescript/consistent-type-imports": "error",
      // export type を強制
      "typescript/consistent-type-exports": "error",
      // 厳密等価演算子を強制
      eqeqeq: "error",
      // var を禁止
      "no-var": "error",
      // debugger を禁止
      "no-debugger": "error",
      // eval を禁止
      "no-eval": "error",
      // ライブラリでは console.log を禁止
      "no-console": "error",
      // モジュールの循環参照を禁止する
      "import/no-cycle": "error",
      // 1 文字の識別子を禁止する。使わない引数を表す `_` だけは許可する
      "id-length": ["error", { exceptions: ["_"] }],

      // ===== プロジェクトの特性上、無効にするもの =====
      // バイト数や時間など、数値リテラルが必須である。
      // 意味のある値は名前の付いた定数にしている
      "no-magic-numbers": "off",
      // 宣言は 1 行に 1 つとし、それぞれにコメントを付けられるようにする
      "one-var": "off",
      // DOM のオブジェクトや型付き配列など、readonly にできない引数が多い
      "typescript/prefer-readonly-parameter-types": "off",
      // export は default を使わず、宣言の位置で名前付きで行う
      "import/no-named-export": "off",
      "import/prefer-default-export": "off",
      "import/group-exports": "off",
      "import/exports-last": "off",
      // オブジェクトのキーは、スキーマの列順や種別の定義順など意味のある順に並べる
      "sort-keys": "off",
      // 関数は宣言で定義する (呼び出しより後ろに書けるようにするため)
      "func-style": "off",
      // Wasm との境界を包むクラスとテストは、必然的に長くなる
      "max-lines": "off",
      "max-lines-per-function": "off",
      "max-statements": "off",
      "max-params": "off",
      // 日本語のコメントには大文字と小文字の区別がない
      "capitalized-comments": "off",
      // import の並び順はフォーマッタに任せる
      "sort-imports": "off",
      // 型と値の import を別の文に分ける (typescript/consistent-type-imports) ため、
      // 同じモジュールからの import が 2 文になる
      "no-duplicate-imports": "off",
      // I/O は依頼された順に 1 つずつ実行しなければならない
      "no-await-in-loop": "off",
      // 三項演算子は可読性を損なわない範囲で使う
      "no-ternary": "off",
      // 初期値のない宣言は undefined になる。明示すると unicorn/no-useless-undefined と衝突する
      "init-declarations": "off",
      // 網羅的な switch で値を返す関数は、TypeScript (noImplicitReturns) が検査している
      "typescript/consistent-return": "off",
      // インデックスシグネチャへのアクセスは、TypeScript (noPropertyAccessFromIndexSignature)
      // がブラケット記法を要求する
      "typescript/dot-notation": "off",
      // Worker.postMessage() には targetOrigin がない (Window.postMessage() と誤認される)
      "unicorn/require-post-message-target-origin": "off",
      // Vite がワーカーや Wasm を静的に解決できるよう、new URL("./file", import.meta.url) の
      // 形で書く
      "unicorn/relative-url-style": "off",
      // ワーカーと .wasm は、`?worker&url` と `?url` を付けて import する。この形の import は
      // バンドラーが解決するため、lint は import 先の default export を見つけられない。
      // default export の有無は、TypeScript が src/assets.d.ts の宣言で検査している
      "import/default": "off",
      // テストは describe やフックを使わず、Vitest の test / assert だけで書く。
      // テスト名は日本語で書く
      "vitest/require-top-level-describe": "off",
      "vitest/require-hook": "off",
      "vitest/prefer-expect-assertions": "off",
      "vitest/prefer-lowercase-title": "off",
      "vitest/no-importing-vitest-globals": "off",
    },
    overrides: [
      {
        // TypeScript のファイル名は snake_case に統一する
        files: ["**/*.ts", "**/*.tsx"],
        rules: {
          "unicorn/filename-case": ["error", { case: "snakeCase" }],
        },
      },
      {
        // ビルド用の .mjs は npm script から直接呼ぶため、名前を変えない
        files: ["scripts/**/*.mjs"],
        rules: {
          "unicorn/filename-case": "off",
        },
      },
      {
        // テスト・設定・ビルド用のスクリプトは Node.js 上で動く
        files: [
          "tests/**/*.ts",
          "e2e-tests/**/*.ts",
          "examples-tests/**/*.ts",
          "benchmarks/**/*.ts",
          "examples/vite.config.ts",
          "scripts/**/*.mjs",
          "*.config.ts",
        ],
        rules: {
          "import/no-nodejs-modules": "off",
        },
      },
      {
        // ビルド用のスクリプトとベンチマークは、結果を標準出力へ書く
        files: ["scripts/**/*.mjs", "benchmarks/**/*.bench.ts"],
        rules: {
          "no-console": "off",
        },
      },
      {
        // e2e-tests/*.spec.ts と benchmarks/*.bench.ts は Playwright で実行するものであり、
        // Vitest のテストではない
        files: [
          "e2e-tests/**/*.spec.ts",
          "examples-tests/**/*.spec.ts",
          "benchmarks/**/*.bench.ts",
        ],
        rules: {
          "vitest/consistent-test-filename": "off",
        },
      },
      {
        // テストページは検証用の関数を window に公開し、スペックは page.evaluate() の中で
        // window を通してそれを呼び出す
        files: ["e2e-tests/**/*.ts", "benchmarks/**/*.ts"],
        rules: {
          "unicorn/prefer-global-this": "off",
        },
      },
    ],
  },
});

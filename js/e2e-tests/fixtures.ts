// Playwright の E2E テストで使う test を定義する。
//
// WebKit の既定のコンテキストは OPFS を使えない。Safari のプライベートウィンドウと同じ扱いで、
// navigator.storage.getDirectory() が UnknownError で失敗する。Ake は OPFS に保存するため、
// WebKit では永続コンテキストでブラウザを起動する。永続コンテキストは Playwright Test の
// 既定の page と context のフィクスチャでは作れないため、ここで作る。
//
// Chromium と Firefox は、ワーカーごとに 1 つのブラウザを起動し、テストごとに独立した
// コンテキストを作る。WebKit は、テストごとに一時的なユーザーデータディレクトリを持つ
// 永続コンテキストを作る。どちらも、テストごとに OPFS の内容が独立する。

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { test as base, webkit } from "@playwright/test";
import type {
  Browser,
  BrowserContext,
  BrowserContextOptions,
  Page,
  ViewportSize,
} from "@playwright/test";

import { takeStoreDirectories } from "./directory.ts";

/** テストごとに作るフィクスチャ */
interface TestFixtures {
  context: BrowserContext;
  page: Page;
}

/** ワーカーごとに作るフィクスチャ */
interface WorkerFixtures {
  /**
   * ワーカーで共有するブラウザを返す関数
   *
   * WebKit は永続コンテキストを使うため、このブラウザを起動しない。使うときだけ起動する
   * よう、関数にしてある。
   */
  browserProvider: () => Promise<Browser>;
}

/** コンテキストの設定を組み立てるときに使う値 */
interface ContextOptionValues {
  readonly baseURL: string | undefined;
  readonly deviceScaleFactor: number | undefined;
  readonly hasTouch: boolean;
  readonly isMobile: boolean;
  readonly screen: ViewportSize | undefined;
  readonly userAgent: string | undefined;
  readonly viewport: ViewportSize | null;
}

/**
 * コンテキストの設定を組み立てる
 *
 * Playwright の型は exactOptionalPropertyTypes を前提としていないため、値が undefined の
 * キーをそのまま渡すと型エラーになる。値があるキーだけを設定する。
 */
function contextOptions(values: ContextOptionValues): BrowserContextOptions {
  const options: BrowserContextOptions = {
    hasTouch: values.hasTouch,
    isMobile: values.isMobile,
    viewport: values.viewport,
  };
  if (values.baseURL !== undefined) {
    options.baseURL = values.baseURL;
  }
  if (values.deviceScaleFactor !== undefined) {
    options.deviceScaleFactor = values.deviceScaleFactor;
  }
  if (values.screen !== undefined) {
    options.screen = values.screen;
  }
  if (values.userAgent !== undefined) {
    options.userAgent = values.userAgent;
  }
  return options;
}

/**
 * テストが作ったストアのディレクトリを、OPFS から削除する
 *
 * WebKit は、ユーザーデータディレクトリを分けても OPFS をプロファイルの外に残す。
 * テストが終わった後も残り続けるため、ここで削除する。削除に失敗しても、テストの結果には
 * 影響させない。
 */
async function removeStoreDirectories(
  context: BrowserContext,
  baseURL: string | undefined,
): Promise<void> {
  const directories = takeStoreDirectories();
  if (directories.length === 0 || baseURL === undefined) {
    return;
  }
  try {
    const page = await context.newPage();
    try {
      // OPFS はオリジンごとに分かれるため、テストページと同じオリジンを開く
      await page.goto(baseURL);
      await page.evaluate(async (names) => {
        const origin = await navigator.storage.getDirectory();
        for (const name of names) {
          await origin.removeEntry(name, { recursive: true }).catch(() => {
            // テストがストアを開く前に失敗した場合など、削除するものがない
          });
        }
      }, directories);
    } finally {
      await page.close();
    }
  } catch {
    // 次のテストはディレクトリの名前を分けるため、削除できなくても干渉しない
  }
}

export const test = base.extend<TestFixtures, WorkerFixtures>({
  browserProvider: [
    async ({ playwright, browserName, headless, launchOptions }, use) => {
      let browser: Browser | undefined;
      await use(async () => {
        browser ??= await playwright[browserName].launch({ headless, ...launchOptions });
        return browser;
      });
      // 一度も使われなかった場合は、起動していないため閉じる必要がない
      await browser?.close();
    },
    { scope: "worker" },
  ],

  context: async (
    {
      browserProvider,
      browserName,
      headless,
      launchOptions,
      baseURL,
      deviceScaleFactor,
      hasTouch,
      isMobile,
      screen,
      userAgent,
      viewport,
    },
    use,
  ) => {
    // 前のテストが残した名前を捨てる。WebKit 以外では OPFS がコンテキストと一緒に
    // 消えるが、名前が残ると、あとで WebKit のテストが削除しようとする
    takeStoreDirectories();
    const options = contextOptions({
      baseURL,
      deviceScaleFactor,
      hasTouch,
      isMobile,
      screen,
      userAgent,
      viewport,
    });
    if (browserName !== "webkit") {
      const browser = await browserProvider();
      const context = await browser.newContext(options);
      try {
        await use(context);
      } finally {
        await context.close();
      }
      return;
    }

    // WebKit は、OPFS を使えるように永続コンテキストで起動する。テストごとに
    // ユーザーデータディレクトリを分け、OPFS の内容がテストの間で混ざらないようにする
    const userDataDir = await mkdtemp(join(tmpdir(), "ake-webkit-"));
    const context = await webkit.launchPersistentContext(userDataDir, {
      ...launchOptions,
      headless,
      ...options,
    });
    try {
      await use(context);
    } finally {
      await removeStoreDirectories(context, baseURL);
      await context.close();
      await rm(userDataDir, { recursive: true, force: true });
    }
  },

  page: async ({ context }, use) => {
    const page = await context.newPage();
    try {
      await use(page);
    } finally {
      await page.close();
    }
  },
});

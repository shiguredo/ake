// Playwright の E2E テストで使う test を定義する。
//
// WebKit の既定のコンテキストは OPFS を使えない。Safari のプライベートウィンドウと同じ扱いで、
// navigator.storage.getDirectory() が UnknownError で失敗する。Ake は OPFS に保存するため、
// WebKit では永続コンテキストでブラウザを起動する。永続コンテキストは Playwright Test の
// 既定の page と context のフィクスチャでは作れないため、ここで作る。
//
// Chromium は、ワーカーごとに 1 つのブラウザを起動し、テストごとに独立した
// コンテキストを作る。WebKit は、テストごとに一時的なユーザーデータディレクトリを持つ
// 永続コンテキストを作る。どちらも、テストごとに OPFS の内容が独立する。

import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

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
  /** ワーカーの終了時に、残った WebKit のプロセスを片付ける */
  strayWebKitProcessCleanup: void;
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

/** ps の 1 行 (プロセス ID、親のプロセス ID、コマンド) */
const PROCESS_LINE = /^\s*(?<pid>\d+)\s+(?<parent>\d+)\s+(?<command>.*)$/u;

/** プロセスを強制終了する。既に終了している場合は何もしない */
function killProcess(pid: number): void {
  try {
    process.kill(pid, "SIGKILL");
  } catch {
    // 既に終了している場合は、片付ける必要がない
  }
}

/**
 * 終了せずに残った WebKit のプロセスを終了させる
 *
 * WebKit の補助プロセスが終了せず、標準入出力のパイプを握ったままになることがある。
 * パイプが閉じないと Playwright のワーカーのプロセスが終了できず、テストがすべて成功して
 * いても、ランナーが待ち時間の後にワーカーを強制終了してジョブが失敗する。macOS の
 * ランナーで再現した。テストはすべて終わっているため、残ったプロセスは終了させてよい。
 *
 * ブラウザ本体と補助プロセスの実行ファイルは、同じディレクトリの下にある。このワーカーの
 * 子孫だけを対象にし、他のワーカーのブラウザを巻き込まないようにする。
 */
function terminateStrayWebKitProcesses(): void {
  const root = dirname(webkit.executablePath());
  let listing: string;
  try {
    listing = execFileSync("ps", ["-eo", "pid=,ppid=,command="], { encoding: "utf8" });
  } catch {
    // ps を実行できない環境では、片付けずにそのまま終わる
    return;
  }
  /** 親のプロセス ID から、子のプロセスの一覧を引けるようにする */
  const children = new Map<number, { readonly pid: number; readonly command: string }[]>();
  for (const line of listing.split("\n")) {
    const groups = PROCESS_LINE.exec(line)?.groups;
    const pid = groups?.["pid"];
    const parent = groups?.["parent"];
    const command = groups?.["command"];
    if (pid !== undefined && parent !== undefined && command !== undefined) {
      const parentId = Number(parent);
      const entry = { pid: Number(pid), command };
      const siblings = children.get(parentId);
      if (siblings === undefined) {
        children.set(parentId, [entry]);
      } else {
        siblings.push(entry);
      }
    }
  }
  const pending = [process.pid];
  while (pending.length > 0) {
    const parent = pending.pop();
    if (parent !== undefined) {
      for (const child of children.get(parent) ?? []) {
        pending.push(child.pid);
        if (child.command.includes(root)) {
          killProcess(child.pid);
        }
      }
    }
  }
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
  strayWebKitProcessCleanup: [
    async ({ browserName }, use) => {
      await use();
      // Linux の WebKit では、ワーカーが終了しない問題は起きていない
      if (browserName === "webkit" && process.platform === "darwin") {
        terminateStrayWebKitProcesses();
      }
    },
    { scope: "worker", auto: true },
  ],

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
    testInfo,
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
    // テストの実行中にコンテキストが閉じると、テスト本体の失敗原因がページ操作の
    // エラーだけになる。どのブラウザのどのテストで閉じたかをログに残す。
    if (browserName !== "webkit") {
      const browser = await browserProvider();
      const context = await browser.newContext(options);
      let contextFinished = false;
      context.on("close", () => {
        if (!contextFinished) {
          process.stderr.write(
            `context closed during test: browser=${browserName}, test=${testInfo.title}\n`,
          );
        }
      });
      try {
        await use(context);
      } finally {
        contextFinished = true;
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
    let contextFinished = false;
    context.on("close", () => {
      if (!contextFinished) {
        process.stderr.write(
          `context closed during test: browser=${browserName}, test=${testInfo.title}\n`,
        );
      }
    });
    try {
      await use(context);
    } finally {
      contextFinished = true;
      await removeStoreDirectories(context, baseURL);
      await context.close();
      await rm(userDataDir, { recursive: true, force: true });
    }
  },

  // テストの実行中にページが閉じる・クラッシュすると、テスト本体は
  // 「page, context or browser has been closed」というエラーになる。原因を追えるよう、
  // テスト名と一緒にログへ残す。テストが意識的に page.close() を呼んだ場合も残るため、
  // テスト名を見て判断する。
  page: async ({ context, browserName }, use, testInfo) => {
    const page = await context.newPage();
    let pageFinished = false;
    page.on("crash", () => {
      if (!pageFinished) {
        process.stderr.write(`page crashed: browser=${browserName}, test=${testInfo.title}\n`);
      }
    });
    page.on("close", () => {
      if (!pageFinished) {
        process.stderr.write(
          `page closed during test: browser=${browserName}, test=${testInfo.title}\n`,
        );
      }
    });
    try {
      await use(page);
    } finally {
      pageFinished = true;
      await page.close();
    }
  },
});

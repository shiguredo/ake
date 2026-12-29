// 独立したサンプルページ。鍵は初回だけパスキーで取得し、メモリに保持して使い回す。
// ページを読み込み直すか、鍵を破棄すると消える。

import { signal } from "@preact/signals";
import { Store } from "@shiguredo/ake";
import { render } from "preact";
import type { JSX } from "preact";

import { highlightSqlBlock } from "../sql_highlight.ts";
import {
  DIRECTORY,
  aggregateWithoutKey,
  decryptedDownloadName,
  downloadDecryptedFile,
  downloadEncryptedFile,
  encryptedDownloadName,
  openEventStore,
  runAggregate,
  startCollection,
  storedFiles,
  storedRowsOf,
} from "./events.ts";
import type { Collection, Results, StoredFile } from "./events.ts";
import {
  BACKUP_NAME,
  PASSKEY_NAME,
  PrfUnavailableError,
  registerBackup,
  registerPasskey,
  discardPasskey,
  requestPasskeyDeletion,
  withUnlockedKey,
} from "./passkey.ts";

const REGISTRATION = `${DIRECTORY}:passkey`;
const BACKUP = `${DIRECTORY}:backup`;
const MANUAL_REMOVAL = `パスキーの管理画面で「${location.hostname}」を検索し、このサンプルで作成した「${PASSKEY_NAME}」や「${BACKUP_NAME}」が残っていれば削除してください。`;
const REMOVE_BACKUP = `パスキーの管理画面で「${location.hostname}」を検索し、今回作成した「${BACKUP_NAME}」が残っていれば削除してください。元のパスキーは削除しないでください。`;
const running = signal(false);
const registration = signal<string | undefined>();
const backup = signal<string | undefined>();
const useBackup = signal(false);
const result = signal<Results | undefined>();
const collecting = signal(false);
const collectedRows = signal(0);
const unlocked = signal(false);
const stored = signal<readonly StoredFile[]>([]);
const storedRows = signal<number | undefined>();
let stopCollection: (() => void) | undefined;
const status = signal("");
const statusError = signal(false);
const supported =
  globalThis.isSecureContext &&
  typeof PublicKeyCredential !== "undefined" &&
  typeof SharedWorker !== "undefined" &&
  typeof navigator.credentials?.create === "function" &&
  typeof navigator.credentials?.get === "function" &&
  typeof navigator.storage?.getDirectory === "function" &&
  navigator.locks !== undefined &&
  typeof Uint8Array.prototype.toBase64 === "function" &&
  typeof Uint8Array.fromBase64 === "function";

/** 操作の結果を表示する */
function showStatus(message: string, error = false): void {
  status.value = message;
  statusError.value = error;
}

/** 失敗を赤で表示する */
function showError(message: string): void {
  showStatus(message, true);
}

/** 他のタブで初期化した場合、以前の集計結果を表示し続けない。 */
function refreshRegistration(): void {
  result.value = undefined;
  try {
    registration.value = localStorage.getItem(REGISTRATION) ?? undefined;
    backup.value = localStorage.getItem(BACKUP) ?? undefined;
    useBackup.value = registration.value === undefined && backup.value !== undefined;
    showStatus(
      registration.value === undefined && backup.value === undefined
        ? "まず、このサンプル専用のパスキーを登録してください。"
        : "パスキーは登録済みです。「鍵を取得する」から進めてください。",
    );
  } catch {
    showError("ブラウザのサイトデータへのアクセスを許可してください。");
  }
}

type Action =
  | "register"
  | "backup"
  | "unlock"
  | "read"
  | "downloadEncryptedFile"
  | "downloadDecryptedFile"
  | "clear"
  | "reset";

/** 操作が完了したときに表示するメッセージ */
interface Completion {
  readonly message: string;
  readonly error: boolean;
}

/**
 * 本人確認を済ませた鍵で処理する。まだ本人確認をしていなければ、ここでパスキーの
 * 本人確認を行い、得た鍵をページを閉じるまで使い回す。
 */
async function withKey<Result>(
  kind: "passkey" | "backup",
  credential: string,
  operation: (key: Uint8Array<ArrayBuffer>) => Promise<Result>,
): Promise<Result> {
  if (!unlocked.value) {
    showStatus("登録したパスキーで本人確認をしてください。");
  }
  const value = await withUnlockedKey(kind, credential, operation);
  unlocked.value = true;
  return value;
}

/** 失敗の内容を画面に添える文字列にする */
function errorTextOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** 本人確認を済ませた鍵を破棄する */
function discardKey(): void {
  discardPasskey();
  unlocked.value = false;
  storedRows.value = undefined;
  showStatus("鍵を破棄しました。次の操作で本人確認を行います。");
}

/** 保存先のファイルと、保存済みのテーブルの行数を読み直す */
async function refreshStored(): Promise<void> {
  stored.value = await storedFiles();
  const selected = useBackup.value ? backup.value : registration.value;
  if (!unlocked.value || selected === undefined) {
    storedRows.value = undefined;
    return;
  }
  try {
    storedRows.value = await withKey(useBackup.value ? "backup" : "passkey", selected, (key) =>
      storedRowsOf(key),
    );
  } catch {
    storedRows.value = undefined;
  }
}

/**
 * 別のタブで登録、書き込み、初期化のいずれかを実行中なら、順番待ちせずに戻る。
 * Web Locks API §2.4、§3.2 の ifAvailable を使う。草案のため、将来変更される可能性がある。
 */
async function run(action: Action, path?: string): Promise<void> {
  if (running.value) {
    return;
  }
  const saved = registration.value;
  const savedBackup = backup.value;
  const credentials = [saved, savedBackup].filter((value) => value !== undefined);
  if (action === "clear") {
    const message =
      "保存したデータをすべて削除します。パスキーの登録情報は残るため、続きから収集できます。元に戻せません。よろしいですか？";
    if (!globalThis.confirm(message)) {
      return;
    }
  }
  if (action === "reset") {
    const message =
      credentials.length === 0
        ? "この暗号化サンプルの保存データをすべて削除します。元に戻せません。よろしいですか？"
        : "この暗号化サンプルの全データと登録情報を削除し、予備を含む登録済みのパスキーの削除を依頼します。元に戻せません。よろしいですか？";
    if (!globalThis.confirm(message)) {
      return;
    }
  }
  running.value = true;
  if (action !== "downloadEncryptedFile" && action !== "downloadDecryptedFile") {
    result.value = undefined;
  }
  showStatus("登録情報を確認しています…");
  let failure = "登録情報の確認に失敗しました。ブラウザのサイトデータの設定を確認してください。";
  // 完了のメッセージは、操作を受け付ける状態に戻してから表示する。
  // 先に表示すると、完了と書いてあるのにボタンが押せない状態が見えてしまう。
  let completion: Completion | undefined;
  const complete = (message: string, error = false): void => {
    completion = { message, error };
  };
  try {
    await navigator.locks.request(DIRECTORY, { ifAvailable: true }, async (lock) => {
      if (lock === null) {
        complete("別のタブで操作中です。操作が終わってからもう一度お試しください。");
        return;
      }
      if (
        (localStorage.getItem(REGISTRATION) ?? undefined) !== saved ||
        (localStorage.getItem(BACKUP) ?? undefined) !== savedBackup
      ) {
        refreshRegistration();
        return;
      }
      if (action === "reset") {
        failure = "初期化に失敗しました。別のタブを閉じて再度お試しください。";
        // データを削除できなかった場合に、復号に必要な登録情報やパスキーを失わないようにする。
        await Store.destroy(DIRECTORY);
        discardPasskey();
        unlocked.value = false;
        await refreshStored();
        if (credentials.length === 0) {
          complete("このサンプルの保存データを削除しました。");
          return;
        }
        localStorage.removeItem(REGISTRATION);
        localStorage.removeItem(BACKUP);
        refreshRegistration();
        const requested = await Promise.all(
          credentials.map((item) => requestPasskeyDeletion(item)),
        );
        complete(
          requested.every(Boolean)
            ? `データと登録情報を削除し、パスキーの削除を依頼しました。${MANUAL_REMOVAL}`
            : `データと登録情報を削除しました。パスキーの削除は依頼できませんでした。${MANUAL_REMOVAL}`,
        );
        return;
      }
      if (action === "register" || action === "backup") {
        if (savedBackup !== undefined) {
          return;
        }
        let created: string;
        if (action === "register" && saved === undefined) {
          showStatus("パスキーを登録しています…");
          failure = "パスキーの登録に失敗しました。";
          created = await registerPasskey();
        } else if (action === "backup" && saved !== undefined) {
          failure = "予備の登録に失敗しました。元のパスキーと登録情報を確認してください。";
          created = await withKey("passkey", saved, async (key) => {
            // 登録情報が破損している場合、保存済みのデータと合わない鍵を予備に登録しない。
            const store = await openEventStore(key);
            await store.close();
            showStatus("予備のパスキーを別の認証器に作成し、予備で本人確認をしてください。");
            return registerBackup(saved, key);
          });
        } else {
          return;
        }
        try {
          localStorage.setItem(action === "register" ? REGISTRATION : BACKUP, created);
        } catch {
          // 登録情報を保存できないと、後からこのパスキーを指定して削除を依頼できない。
          await requestPasskeyDeletion(created);
          complete(
            `登録情報を保存できませんでした。${action === "backup" ? REMOVE_BACKUP : MANUAL_REMOVAL}`,
            true,
          );
          return;
        }
        refreshRegistration();
        complete(
          action === "register"
            ? "パスキーを登録しました。次は「鍵を取得する」を押してください。"
            : "予備を登録しました。「予備のパスキーを使う」を選ぶと、予備で収集や集計ができます。",
        );
        return;
      }
      if (action === "downloadEncryptedFile") {
        if (path === undefined) {
          return;
        }
        // 暗号文はそのまま保存されているため、鍵を使わずにダウンロードできる
        const name = encryptedDownloadName(path);
        showStatus(`「${name}」をダウンロードしています…`);
        await downloadEncryptedFile(path);
        complete(`「${name}」をダウンロードしました。`);
        return;
      }
      if (action === "clear") {
        // 保存したデータだけを削除する。パスキーの登録情報は残す
        await Store.destroy(DIRECTORY);
        await refreshStored();
        complete("保存したデータをすべて削除しました。パスキーの登録情報は残っています。");
        return;
      }
      if (action === "read" && !unlocked.value) {
        // 鍵を取得していないときは、鍵なしでストアを開けるか試し、エラーの内容を見せる
        showStatus("鍵を使わずに集計しようとしています…");
        const message = await aggregateWithoutKey();
        if (message === undefined) {
          complete("保存済みのデータはありません。先に鍵を取得して収集してください。");
        } else {
          complete(`鍵がないため集計できません: ${message}`, true);
        }
        return;
      }
      const selected = useBackup.value ? savedBackup : saved;
      if (selected === undefined) {
        return;
      }
      failure = useBackup.value
        ? "復号に失敗しました。予備のパスキーと登録情報を確認してください。"
        : "本人確認に失敗しました。登録したパスキーを使用してください。";
      if (action === "downloadDecryptedFile") {
        if (path === undefined) {
          return;
        }
        const name = decryptedDownloadName(path);
        await withKey(useBackup.value ? "backup" : "passkey", selected, async (key) => {
          showStatus(`「${name}」をダウンロードしています…`);
          await downloadDecryptedFile(key, path);
          complete(`「${name}」をダウンロードしました。`);
        });
        return;
      }
      if (action === "unlock") {
        await withKey(useBackup.value ? "backup" : "passkey", selected, async (key) => {
          showStatus("鍵を取得し、保存済みのデータを開いて確かめています…");
          // 保存済みのデータと違う鍵ではストアを開けない。開いて閉じるだけで確かめられる。
          const store = await openEventStore(key);
          await store.close();
        });
        await refreshStored();
        complete("鍵を取得しました。「収集を始める」で暗号化して保存できます。");
        return;
      }
      result.value = await withKey(useBackup.value ? "backup" : "passkey", selected, (key) => {
        showStatus("保存済みのデータを集計しています…");
        failure =
          "集計に失敗しました。パスキーと、Iceberg 拡張を取得できるネットワーク環境を確認してください。";
        return runAggregate(key);
      });
      await refreshStored();
      complete(
        result.value === undefined
          ? "保存済みのデータはありません。「収集を始める」で統計情報を追加できます。"
          : "集計が完了しました。3 通りの結果が一致しました。",
      );
    });
  } catch (error) {
    let message: string;
    if (error instanceof PrfUnavailableError) {
      const prfMessage =
        "このブラウザまたはパスキーは PRF に対応していません。データは書き込みません。";
      message = action === "register" ? prfMessage + MANUAL_REMOVAL : prfMessage;
    } else if (error instanceof DOMException && error.name === "NotAllowedError") {
      message = "操作がキャンセルされたか、パスキーの使用が許可されませんでした。";
    } else {
      // 失敗の理由がコンソールにしか出ないと分からないため、例外の内容も画面に出す
      message = `${failure} (${errorTextOf(error)})`;
    }
    if (action === "backup") {
      message += REMOVE_BACKUP;
    }
    complete(message, true);
  } finally {
    running.value = false;
    if (completion !== undefined) {
      showStatus(completion.message, completion.error);
    }
  }
}

/** 操作ごとの、メッセージを表示する節 */
/** 収集を始める。収集を止めるまで、この操作は終わらない */
async function startCollect(): Promise<void> {
  if (running.value || collecting.value) {
    return;
  }
  const saved = registration.value;
  const savedBackup = backup.value;
  if (saved === undefined && savedBackup === undefined) {
    return;
  }
  running.value = true;
  result.value = undefined;
  collectedRows.value = 0;
  showStatus("登録情報を確認しています…");
  let failure = "統計情報の収集を始められませんでした。";
  // 完了のメッセージは、操作を受け付ける状態に戻してから表示する。
  let completion: Completion | undefined;
  const complete = (message: string, error = false): void => {
    completion = { message, error };
  };
  try {
    await navigator.locks.request(DIRECTORY, { ifAvailable: true }, async (lock) => {
      if (lock === null) {
        complete("別のタブで操作中です。操作が終わってからもう一度お試しください。");
        return;
      }
      if (
        (localStorage.getItem(REGISTRATION) ?? undefined) !== saved ||
        (localStorage.getItem(BACKUP) ?? undefined) !== savedBackup
      ) {
        refreshRegistration();
        return;
      }
      const selected = useBackup.value ? savedBackup : saved;
      if (selected === undefined) {
        return;
      }
      failure = useBackup.value
        ? "復号に失敗しました。予備のパスキーと登録情報を確認してください。"
        : "本人確認に失敗しました。登録したパスキーを使用してください。";
      await withKey(useBackup.value ? "backup" : "passkey", selected, async (key) => {
        showStatus("WebRTC の統計情報を収集しています…");
        const stopped = Promise.withResolvers<void>();
        stopCollection = () => {
          stopped.resolve();
        };
        let collection: Collection | undefined;
        // 自動で確定されたファイルが増えるので、収集の間も一覧を読み直す
        const filesTimer = setInterval(() => {
          void (async () => {
            try {
              stored.value = await storedFiles();
            } catch {
              // 次の周期で読み直す
            }
          })();
        }, 1000);
        try {
          collection = await startCollection(key, {
            onRows: (rows) => {
              collectedRows.value = rows;
            },
            onError: (message) => {
              showError(message);
            },
            onCommitted: (rows) => {
              storedRows.value = rows;
            },
          });
          collecting.value = true;
          await stopped.promise;
        } finally {
          clearInterval(filesTimer);
          collecting.value = false;
          stopCollection = undefined;
          await collection?.stop();
        }
        await refreshStored();
        complete("収集を止めました。「保存済みのデータを集計」で確かめられます。");
      });
    });
  } catch (error) {
    if (error instanceof PrfUnavailableError) {
      complete("このブラウザまたはパスキーは PRF に対応していません。", true);
    } else if (error instanceof DOMException && error.name === "NotAllowedError") {
      complete("操作がキャンセルされたか、パスキーの使用が許可されませんでした。", true);
    } else {
      complete(`${failure} (${errorTextOf(error)})`, true);
    }
  } finally {
    running.value = false;
    if (completion !== undefined) {
      showStatus(completion.message, completion.error);
    }
  }
}

/** 収集を止める。ストアを閉じてから収集の操作が終わる */
function stopCollecting(): void {
  stopCollection?.();
}

function Summary({ data }: { readonly data: Results }): JSX.Element {
  const total = data.ake.reduce((sum, entry) => sum + entry.rows, 0);
  return (
    <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
      <h2 class="mb-3 text-lg font-semibold">集計結果</h2>
      <p class="mt-2 text-sm text-slate-600">
        メタデータ v{data.version} / 暗号化 Parquet {data.fileCount} ファイル (
        {data.bytes.toLocaleString("ja-JP")} バイト)
      </p>
      <p class="mt-1 text-sm">
        全ファイルの先頭 4 バイトが <code class="font-bold text-ake-800">PARE</code>{" "}
        であることを確認しました。
      </p>
      <table class="my-4 w-full text-right text-sm tabular-nums">
        <caption class="sr-only">統計情報の集計</caption>
        <thead class="text-slate-600">
          <tr>
            <th scope="col" class="py-2 text-left">
              統計情報の種類
            </th>
            <th scope="col">iceberg_scan</th>
            <th scope="col">read_parquet</th>
            <th scope="col">Ake store.read</th>
          </tr>
        </thead>
        <tbody>
          {data.ake.map((entry, index) => (
            <tr key={entry.type} class="border-t border-slate-200">
              <th scope="row" class="py-2 text-left font-mono font-normal">
                {entry.type}
              </th>
              <td>{data.iceberg[index]?.rows}</td>
              <td>{data.parquet[index]?.rows}</td>
              <td class="font-semibold">{entry.rows}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p class="mt-2 text-sm text-slate-600">
        合計 {total} 行。種類ごとの行数は、3 通りの読み取り方法で一致しています。
      </p>
      <h3 class="text-sm font-semibold">Iceberg 拡張で実行した SQL</h3>
      <div
        class="mt-2 overflow-hidden rounded text-sm [&_pre]:m-0 [&_pre]:p-3 [&_pre]:font-mono [&_pre]:whitespace-pre-wrap [&_pre]:[overflow-wrap:anywhere]"
        dangerouslySetInnerHTML={{ __html: highlightSqlBlock(data.sql, "dark") }}
      />
      <p class="mt-2 text-sm text-slate-600">
        SQL の中の <code>demo</code> は、DuckDB に登録した鍵の名前です
        (鍵そのものではありません)。DuckDB-Wasm は Iceberg のメタデータから Parquet
        ファイルの場所をたどり、その鍵で暗号化されたファイルを自分で復号して読みます。Ake
        は暗号化したままのファイルを渡しているだけで、復号には関与していません。
      </p>
      <h3 class="mt-4 text-sm font-semibold">鍵を登録しない場合</h3>
      <p class="mt-2 text-sm text-slate-600">
        暗号化されたファイルの値を使って集計すると、鍵を登録しない場合は次のエラーで止まります。
      </p>
      <pre class="mt-2 rounded bg-slate-100 p-3 text-sm whitespace-pre-wrap wrap-anywhere">
        <code>{data.withoutKey.error === "" ? "失敗しませんでした" : data.withoutKey.error}</code>
      </pre>
      <p class="mt-2 text-sm text-slate-600">
        <code>count(*)</code> は manifest の行数だけで答えられる場合があります。この実行では{" "}
        {data.withoutKey.count === undefined
          ? "答えられませんでした。"
          : `鍵がなくても ${data.withoutKey.count} 行になりました。`}
      </p>
    </section>
  );
}

/**
 * 操作の結果や失敗を表示する
 *
 * 高さを固定し、メッセージの長さが変わっても、ほかの部分の位置が動かないようにする。
 * メッセージがあるときは、確保した高さ全体を色のついた枠で埋める。
 */
/**
 * 操作の結果を表示する
 *
 * ステータスはシグナルを直接読まず、親から props で受け取る。ボタンの disabled は
 * 親の running シグナルから決まるため、別コンポーネントで直接読むと、ステータスだけが
 * 先に描画されてボタンがまだ無効に見えることがある。親と同じ描画で更新する。
 */
function StatusMessage({
  message,
  error,
}: {
  readonly message: string;
  readonly error: boolean;
}): JSX.Element {
  return (
    <div class="pointer-events-none sticky top-2 z-10 h-24">
      {message !== "" && (
        <output
          class={`${
            error
              ? "border-red-300 bg-red-50 text-red-900"
              : "border-ake-200 bg-ake-50 text-ake-950"
          } pointer-events-auto block h-full overflow-y-auto rounded-lg border px-3 py-2 text-base font-medium shadow-sm`}
        >
          {message}
        </output>
      )}
    </div>
  );
}

function EncryptionApp(): JSX.Element {
  const registered = registration.value !== undefined || backup.value !== undefined;
  const busy = running.value || !supported;
  const storedBytes = stored.value.reduce((sum, file) => sum + file.bytes, 0);
  const primary =
    "rounded bg-ake-600 px-4 py-2 text-sm font-medium text-white hover:bg-ake-700 disabled:opacity-50";
  return (
    <main class="mx-auto flex max-w-4xl flex-col gap-4 p-4">
      <header>
        <h1 class="text-2xl font-bold">Ake で暗号化のサンプル</h1>
        <p class="mt-1 text-sm text-slate-600">
          WebAuthn の PRF 拡張で鍵を取得し、Ake で暗号化したストアへ WebRTC
          の統計情報を追記して、DuckDB-Wasm の Iceberg 拡張で集計します。
        </p>
        <a class="mt-2 inline-block text-sm text-ake-700 underline" href="../">
          Browser Data Lake Ake のサンプルに戻る
        </a>
      </header>
      <StatusMessage message={status.value} error={statusError.value} />
      <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">1. パスキーを登録</h2>
        <p class="my-2 text-sm text-slate-600">
          PRF 対応のブラウザと認証器が必要です。資格情報 ID とソルトだけをこのブラウザに保存します。
        </p>
        {registered ? (
          <p class="text-sm font-medium">
            {registration.value === undefined ? BACKUP_NAME : PASSKEY_NAME} を登録済み
          </p>
        ) : (
          <button
            type="button"
            class={primary}
            disabled={busy}
            onClick={() => void run("register")}
          >
            パスキーを登録
          </button>
        )}
      </section>
      <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">2. パスキーを使って鍵を取得</h2>
        <p class="my-2 text-sm text-slate-600">
          「鍵を取得する」を押すと、パスキーの秘密鍵に結びついた PRF の出力を 32
          バイトの鍵として取り出します。鍵でストアを開いて確かめ、ページを閉じるか「鍵を破棄する」まで保持します。
        </p>
        {unlocked.value ? (
          <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-sm">
            <span class="font-medium">鍵を取得済み</span>
            <button
              type="button"
              class="rounded border border-slate-300 px-3 py-2 disabled:opacity-50"
              disabled={busy || collecting.value}
              onClick={() => {
                discardKey();
              }}
            >
              鍵を破棄する
            </button>
          </div>
        ) : (
          <button
            type="button"
            class={primary}
            disabled={busy || !registered}
            onClick={() => void run("unlock")}
          >
            鍵を取得する
          </button>
        )}
      </section>
      <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">3. WebRTC の統計情報を収集する</h2>
        <p class="my-2 text-sm text-slate-600">
          取得した鍵で暗号化したストアへ、ループバック接続の WebRTC の統計情報を毎秒追記します。
        </p>
        <div class="flex flex-wrap gap-2">
          <button
            type="button"
            class={primary}
            disabled={busy || !unlocked.value || collecting.value}
            onClick={() => void startCollect()}
          >
            収集を始める
          </button>
          <button
            type="button"
            class="rounded border border-ake-700 px-4 py-2 text-sm font-medium text-ake-800 hover:bg-ake-50 disabled:opacity-50"
            disabled={!collecting.value}
            onClick={() => {
              stopCollecting();
            }}
          >
            収集を止める
          </button>
        </div>
        <p class="mt-3 text-sm">追加した行: {collectedRows.value.toLocaleString()}</p>
      </section>
      <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">4. 保存済みのデータ</h2>
        <p class="my-2 text-sm text-slate-600">
          保存済みのファイルの一覧です。各行のボタンでダウンロードできます。
        </p>
        <p class="text-sm">
          テーブル <code class="font-mono">rtc_stats</code> / ファイル {stored.value.length} 個 /
          合計 {storedBytes.toLocaleString("ja-JP")} バイト /{" "}
          {storedRows.value === undefined
            ? "行数は鍵を取得すると表示されます"
            : `行数 ${storedRows.value.toLocaleString("ja-JP")} 行`}
        </p>
        <div class="mt-3 h-56 overflow-y-auto rounded border border-slate-200 [scrollbar-gutter:stable]">
          <table class="w-full table-fixed text-sm">
            <caption class="sr-only">保存済みの Parquet ファイル</caption>
            <thead class="sticky top-0 bg-white text-left text-xs text-slate-500">
              <tr>
                <th scope="col" class="py-1 px-2 font-normal">
                  ファイル
                </th>
                <th scope="col" class="w-28 py-1 px-2 text-right font-normal">
                  サイズ
                </th>
                <th scope="col" class="w-36 py-1 px-2 text-right font-normal">
                  ダウンロード
                </th>
              </tr>
            </thead>
            <tbody>
              {stored.value.map((file) => (
                <tr key={file.path} class="border-t border-slate-100">
                  <td class="px-2 py-1 font-mono text-xs break-all">
                    {encryptedDownloadName(file.path)}
                  </td>
                  <td class="px-2 py-1 text-right text-xs tabular-nums">
                    {file.bytes.toLocaleString("ja-JP")} バイト
                  </td>
                  <td class="py-1 px-2">
                    <span class="sr-only">ダウンロード</span>
                    <div class="flex flex-col gap-1 text-xs">
                      <button
                        type="button"
                        class="rounded border border-ake-700 px-2 py-1 text-ake-800 hover:bg-ake-50 disabled:opacity-50"
                        disabled={busy}
                        onClick={() => void run("downloadEncryptedFile", file.path)}
                      >
                        暗号化したまま
                      </button>
                      <button
                        type="button"
                        class="rounded border border-ake-700 px-2 py-1 text-ake-800 hover:bg-ake-50 disabled:opacity-50"
                        disabled={busy || !unlocked.value}
                        onClick={() => void run("downloadDecryptedFile", file.path)}
                      >
                        復号した
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {stored.value.length === 0 && (
            <p class="p-2 text-sm text-slate-500">まだデータがありません。</p>
          )}
        </div>
        <p class="my-2 text-sm text-slate-600">
          「暗号化したまま」は鍵が無くてもダウンロードできます。「復号した」には鍵が必要です。
        </p>
        <div class="flex flex-wrap items-center gap-3">
          <button
            type="button"
            class="rounded border border-red-300 px-4 py-2 text-sm font-medium text-red-800 hover:bg-red-50 disabled:opacity-50"
            disabled={busy}
            onClick={() => void run("clear")}
          >
            すべて削除する
          </button>
          <span class="text-xs text-slate-500">
            保存したデータだけを削除します。パスキーの登録情報は残ります。
          </span>
        </div>
      </section>
      <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">5. 集計する</h2>
        <p class="my-2 text-sm text-slate-600">
          Ake と DuckDB-Wasm の Iceberg 拡張 (<code>iceberg_scan</code> / <code>read_parquet</code>)
          の 3 通りで、種類ごとの行数を比べます。鍵が無いと失敗します。
        </p>
        <button type="button" class={primary} disabled={busy} onClick={() => void run("read")}>
          保存済みのデータを集計
        </button>
      </section>
      {result.value !== undefined && <Summary data={result.value} />}
      <section class="rounded-lg border border-slate-200 bg-white p-4 text-sm shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">パスキーの管理</h2>
        {registered ? (
          <>
            <p class="my-2 text-slate-600">
              別の認証器に予備のパスキーを登録できます。使えるパスキーが無くなると復号できません。
            </p>
            <div class="flex flex-wrap items-center gap-x-4 gap-y-2">
              {backup.value === undefined ? (
                <button
                  type="button"
                  class="rounded border border-ake-700 px-3 py-2 text-ake-800 disabled:opacity-50"
                  disabled={busy}
                  onClick={() => void run("backup")}
                >
                  予備を登録
                </button>
              ) : (
                <label class="flex items-center gap-2">
                  <input
                    type="checkbox"
                    checked={useBackup.value}
                    disabled={busy || registration.value === undefined}
                    onChange={(event) => {
                      useBackup.value = event.currentTarget.checked;
                    }}
                  />
                  予備のパスキーを使う
                </label>
              )}
              <button
                type="button"
                class="rounded border border-red-300 px-3 py-2 text-red-800 hover:bg-red-50 disabled:opacity-50"
                disabled={busy}
                onClick={() => void run("reset")}
              >
                パスキーとデータを削除
              </button>
            </div>
          </>
        ) : (
          <details class="mt-2">
            <summary class="cursor-pointer text-ake-800">パスキーやデータが残っている場合</summary>
            <p class="mt-2 text-slate-600">{MANUAL_REMOVAL}</p>
            <p class="mt-2 text-slate-600">
              登録情報を失うと、以前のデータは復号できません。データだけが残っている場合はここで削除できます。
            </p>
            <button
              type="button"
              class="mt-2 py-1 text-red-800 underline disabled:opacity-50"
              disabled={busy}
              onClick={() => void run("reset")}
            >
              このサンプルの保存データを削除
            </button>
          </details>
        )}
      </section>
      <section class="rounded-lg border border-slate-200 bg-white p-4 text-sm shadow-sm">
        <h2 class="mb-3 text-lg font-semibold">ブラウザに残るデータ</h2>
        <p class="mt-2 text-slate-600">
          Parquet の全カラムと Footer を暗号化して OPFS に保存します。Iceberg
          のメタデータは平文です。
        </p>
      </section>
    </main>
  );
}

// 画面に出ない失敗をコンソールだけに残さない
globalThis.addEventListener("unhandledrejection", (event) => {
  showError(`予期しないエラーが発生しました。(${errorTextOf(event.reason)})`);
});

if (supported) {
  refreshRegistration();
  void refreshStored();
  globalThis.addEventListener("storage", (event) => {
    if (event.key === REGISTRATION || event.key === BACKUP || event.key === null) {
      discardPasskey();
      unlocked.value = false;
      refreshRegistration();
    }
  });
} else {
  showError(
    "HTTPS または localhost で、WebAuthn、OPFS、Web Locks、SharedWorker に対応する新しいブラウザを使用してください。",
  );
}

const root = document.querySelector("#app");
if (root === null) {
  throw new Error("root element is missing: selector=#app");
}
render(<EncryptionApp />, root);

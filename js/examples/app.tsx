// サンプルの画面を定義する。状態は state.ts の signal から読む。

import type { SegmentInfo } from "@shiguredo/ake";
import type { ComponentChildren, JSX } from "preact";

import {
  COMPACTION_MIN_SEGMENTS,
  PRESETS,
  SEGMENT_INTERVAL_MS,
  VIEW,
  activeQuery,
  appendedRows,
  busy,
  clearStorage,
  collecting,
  commit,
  compact,
  download,
  droppedReasons,
  droppedRows,
  errorMessage,
  executeQuery,
  openStore,
  opfsEntries,
  opfsTruncated,
  RETENTION_OPTIONS,
  queryResult,
  queryText,
  retentionDrops,
  retentionDropFailures,
  retentionMaxAgeMs,
  segments,
  selectPreset,
  setRetention,
  startCollecting,
  startupExpiryCandidates,
  stopCollecting,
  storeStatus,
} from "./state.ts";

const KIBIBYTE = 1024;

/** セグメントを自動で確定する間隔 (秒) */
const SEGMENT_INTERVAL_SECONDS = SEGMENT_INTERVAL_MS / 1000;

/** バイト数を、読みやすい単位の文字列にする */
function formatBytes(bytes: number | bigint): string {
  const value = Number(bytes);
  if (value < KIBIBYTE) {
    return `${value} B`;
  }
  if (value < KIBIBYTE * KIBIBYTE) {
    return `${(value / KIBIBYTE).toFixed(1)} KiB`;
  }
  return `${(value / (KIBIBYTE * KIBIBYTE)).toFixed(1)} MiB`;
}

/** 見出しつきの区画 */
function Section(props: {
  readonly title: string;
  readonly children: ComponentChildren;
}): JSX.Element {
  return (
    <section class="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
      <h2 class="mb-3 text-lg font-semibold">{props.title}</h2>
      {props.children}
    </section>
  );
}

/** ボタンの見た目の種類ごとの、色のクラス */
const BUTTON_COLORS = {
  primary: "bg-sky-600 text-white hover:bg-sky-700",
  secondary: "bg-slate-200 text-slate-900 hover:bg-slate-300",
  danger: "border border-red-300 bg-white text-red-700 hover:bg-red-50",
} as const;

/** ボタン。操作の途中やストアを開く前は押せない */
function Button(props: {
  readonly label: string;
  readonly onClick: () => void;
  /** 見た目の種類。省略した場合は secondary */
  readonly variant?: keyof typeof BUTTON_COLORS;
  /** 幅を決めるクラス。文言が状態によって変わるボタンでは、幅が変わらないよう指定する */
  readonly width?: string;
  /** ストアを開けなかった状態でも押せるかどうか */
  readonly allowWhenFailed?: boolean;
}): JSX.Element {
  const color = BUTTON_COLORS[props.variant ?? "secondary"];
  const disabled =
    busy.value ||
    (storeStatus.value !== "ready" &&
      !(props.allowWhenFailed === true && storeStatus.value === "failed"));
  return (
    <button
      type="button"
      class={`rounded px-3 py-1.5 text-sm font-medium whitespace-nowrap disabled:cursor-not-allowed disabled:opacity-50 ${color} ${props.width ?? ""}`}
      disabled={disabled}
      onClick={props.onClick}
    >
      {props.label}
    </button>
  );
}

/** 数値を 1 つ表示する枠 */
function Counter(props: { readonly label: string; readonly value: string }): JSX.Element {
  return (
    <div class="rounded border border-slate-200 px-3 py-2">
      <div class="text-xs text-slate-500">{props.label}</div>
      <div class="text-xl font-semibold tabular-nums">{props.value}</div>
    </div>
  );
}

/** 収集の開始と停止、コミットを行う区画 */
function Collector(): JSX.Element {
  const totalBytes = segments.value.reduce((total, segment) => total + segment.bytes, 0n);
  return (
    <Section title="1. 統計情報を溜める">
      <p class="mb-3 text-sm text-slate-600">
        同じページの中で 2 つの WebRTC の接続をつなぎ、1 秒ごとの getStats() の結果を JSON
        のまま追加します。追加した行は、{SEGMENT_INTERVAL_SECONDS} 秒ごとに自動で Parquet
        ファイルとして確定されます。
      </p>
      <div class="mb-3 flex gap-2">
        {collecting.value ? (
          <Button label="収集を止める" width="w-32" onClick={stopCollecting} />
        ) : (
          <Button
            label="収集を始める"
            variant="primary"
            width="w-32"
            onClick={() => {
              void startCollecting();
            }}
          />
        )}
        <Button
          label="今すぐコミットする"
          onClick={() => {
            void commit();
          }}
        />
      </div>
      <RetentionSelect />
      <div class="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Counter label="追加した行" value={appendedRows.value.toLocaleString()} />
        <Counter label="捨てた行" value={droppedRows.value.toLocaleString()} />
        <Counter label="確定済みのセグメント" value={segments.value.length.toLocaleString()} />
        <Counter label="保存したサイズ" value={formatBytes(totalBytes)} />
      </div>
      {/* 件数が変わっても下の区画が動かないよう、高さを固定して中をスクロールさせる */}
      <div class="mt-3 h-16 overflow-y-auto rounded border border-slate-200 px-3 py-2 text-xs">
        {droppedReasons.value.length === 0 ? (
          <p class="text-slate-500">捨てた行はありません。</p>
        ) : (
          <ul class="list-disc pl-4 text-amber-700">
            {droppedReasons.value.map((reason) => (
              <li>{reason}</li>
            ))}
          </ul>
        )}
      </div>
    </Section>
  );
}

/** リテンションの期間を選ぶ。変更するとストアを開き直す */
function RetentionSelect(): JSX.Element {
  return (
    <div class="mb-3 flex flex-wrap items-center gap-2 text-sm">
      <label class="flex items-center gap-2">
        <span class="text-slate-600">リテンション</span>
        <select
          class="rounded border border-slate-300 px-2 py-1 text-sm disabled:opacity-50"
          disabled={busy.value || (storeStatus.value !== "ready" && storeStatus.value !== "failed")}
          value={String(retentionMaxAgeMs.value)}
          onChange={(event) => {
            void setRetention(Number(event.currentTarget.value));
          }}
        >
          {RETENTION_OPTIONS.map((option) => (
            <option key={option.label} value={String(option.maxAgeMs)}>
              {option.label}
            </option>
          ))}
        </select>
      </label>
      <span class="text-xs text-slate-500">
        変更すると、ストアを開き直します。開き直すと、起動時の猶予もやり直しになります。ほかの
        タブと違う設定にすると、開き直しに失敗します。
      </span>
      {storeStatus.value === "failed" && (
        <Button
          label="既存の設定を引き継いで開く"
          allowWhenFailed
          onClick={() => {
            void openStore(true);
          }}
        />
      )}
    </div>
  );
}

/** 確定済みのセグメント 1 つ分の行 */
function SegmentRow(props: { readonly segment: SegmentInfo }): JSX.Element {
  const { segment } = props;
  return (
    <tr class="border-t border-slate-100">
      <td class="truncate py-1 pr-3 font-mono text-xs" title={segment.id}>
        {segment.table} / {segment.sequence.toString()}
        {segment.lastSequence === segment.sequence ? "" : `-${segment.lastSequence.toString()}`}
      </td>
      <td class="py-1 pr-3 text-right tabular-nums">
        {segment.rows === undefined ? "不明" : segment.rows.toLocaleString()}
      </td>
      <td class="py-1 pr-3 text-right tabular-nums">{formatBytes(segment.bytes)}</td>
      <td class="py-1 text-right">
        <Button
          label="ダウンロード"
          onClick={() => {
            void download(segment);
          }}
        />
      </td>
    </tr>
  );
}

/** 確かめてから、保存したファイルをすべて削除する */
function confirmAndClear(): void {
  // 取り消せない操作のため、実行する前に確かめる
  if (
    globalThis.confirm(
      "保存したファイルをすべて削除します。このサンプルを開いているほかのタブも、収集を止めて開き直します。よろしいですか？",
    )
  ) {
    void clearStorage();
  }
}

/** 確定済みのセグメントの一覧 */
function Segments(): JSX.Element {
  return (
    <Section title="2. 保存された Parquet ファイル">
      <p class="mb-3 text-sm text-slate-600">
        確定されたファイルは OPFS に保存されます。ダウンロードしたファイルは、手元の DuckDB
        でもそのまま読めます。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        小さなファイルが {COMPACTION_MIN_SEGMENTS} 個たまると、自動で 1
        つのファイルへまとめて書き直します。行は失われず、内容も変わりません。ただしリテンションが有効な場合、期限切れの時間区間はドロップされ得ます。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        {retentionMaxAgeMs.value === 0
          ? "リテンションは無効です。古いパーティションはドロップされません。"
          : `リテンションの期間 (${Math.round(retentionMaxAgeMs.value / 60_000)} 分) は、パーティションの終了時刻から数えます。過ぎたパーティションを、自動でドロップします。`}
        これまでにドロップしたパーティションは {retentionDrops.value} 個、ドロップに失敗した回数は{" "}
        {retentionDropFailures.value} 回です。起動時に期限切れに見えたパーティションは{" "}
        {startupExpiryCandidates.value.partitions} 個です。起動から保持期間が過ぎるまでは、
        期限切れに見えても猶予として残します。
      </p>
      {/* ファイルは数秒ごとに増え、まとめると減る。そのたびに下の区画が動かないよう、
          高さを固定して中をスクロールさせる。スクロールバーの分の幅も常に確保する */}
      <div class="h-56 overflow-y-auto rounded border border-slate-200 px-3 [scrollbar-gutter:stable]">
        <table class="w-full table-fixed text-sm">
          <thead class="sticky top-0 bg-white">
            <tr class="text-left text-xs text-slate-500">
              <th class="py-2 pr-3 font-normal">セグメント</th>
              <th class="w-20 py-2 pr-3 text-right font-normal">行数</th>
              <th class="w-24 py-2 pr-3 text-right font-normal">サイズ</th>
              <th class="w-32 py-2">
                <span class="sr-only">ダウンロード</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {segments.value.map((segment) => (
              <SegmentRow key={segment.id} segment={segment} />
            ))}
          </tbody>
        </table>
        {segments.value.length === 0 && (
          <p class="py-2 text-sm text-slate-500">確定済みのセグメントは、まだありません。</p>
        )}
      </div>
      <div class="mt-3 flex items-center gap-3">
        <Button
          label="今すぐまとめる"
          onClick={() => {
            void compact();
          }}
        />
        <Button label="すべて削除する" variant="danger" allowWhenFailed onClick={confirmAndClear} />
        <span class="text-xs text-slate-500">
          OPFS
          のストアのディレクトリを削除し、空の状態から始め直します。保存形式が変わって開けない場合も、ここから削除できます。ほかのタブも収集を止めて開き直します。
        </span>
      </div>
    </Section>
  );
}

/** パスの階層の深さ */
function pathDepth(path: string): number {
  return path.split("/").length - 1;
}

/** OPFS に保存されているファイルの構造 */
function OpfsTree(): JSX.Element {
  return (
    <Section title="3. OPFS のファイル構造">
      <p class="mb-3 text-sm text-slate-600">
        保存されたファイルが、OPFS
        の中でどのように置かれているかを表示します。パーティションの値が、ディレクトリの名前になっています。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        <code class="font-mono">key=value</code> のディレクトリは、DuckDB の{" "}
        <code class="font-mono">hive_partitioning</code>{" "}
        を有効にすると、その値がカラムとして読めます。
      </p>
      {/* ファイルは数秒ごとに増え、まとめると減る。そのたびに下の区画が動かないよう、
          高さを固定して中をスクロールさせる。スクロールバーの分の幅も常に確保する */}
      <div class="h-56 overflow-y-auto rounded border border-slate-200 px-3 py-1 font-mono text-xs [scrollbar-gutter:stable]">
        {opfsEntries.value.map((entry) => (
          <div key={entry.path} class="flex items-baseline gap-2 py-0.5">
            <span class="truncate" style={{ paddingLeft: `${pathDepth(entry.path) * 12}px` }}>
              {entry.path.split("/").at(-1)}
              {entry.kind === "directory" ? "/" : ""}
            </span>
            {entry.size !== undefined && (
              <span class="ml-auto shrink-0 text-slate-500">{formatBytes(entry.size)}</span>
            )}
          </div>
        ))}
        {opfsEntries.value.length === 0 && (
          <p class="py-2 text-slate-500">OPFS には、まだファイルがありません。</p>
        )}
        {opfsTruncated.value && (
          <p class="py-2 text-slate-500">項目が多いため、途中までを表示しています。</p>
        )}
      </div>
    </Section>
  );
}

/** SQL の入力と、その結果の表 */
function Query(): JSX.Element {
  const result = queryResult.value;
  return (
    <Section title="4. DuckDB-Wasm で集計する">
      <p class="mb-3 text-sm text-slate-600">
        確定済みのセグメントを、<code class="font-mono">{VIEW}</code>{" "}
        という名前のビューとして参照できます。共通の項目は型付きのカラムに、統計情報の全体は{" "}
        <code class="font-mono">payload</code> (VARIANT) に入っています。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        Hive パーティショニングにより、<code class="font-mono">partition_start_ms</code>{" "}
        に開始時刻、
        <code class="font-mono">partition_ms</code> にパーティションの幅が入ります。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        ファイルが確定されるたびに、自動で実行し直します。「今すぐ実行する」は、その時点までの行を
        コミットしてから実行します。
      </p>
      <div class="mb-2 flex flex-wrap gap-2">
        {PRESETS.map((preset) => (
          <button
            type="button"
            class="rounded border border-slate-300 px-2 py-1 text-xs hover:bg-slate-100"
            onClick={() => {
              void selectPreset(preset.sql);
            }}
          >
            {preset.label}
          </button>
        ))}
      </div>
      <textarea
        class="mb-2 h-40 w-full rounded border border-slate-300 p-2 font-mono text-xs"
        spellcheck={false}
        value={queryText.value}
        onInput={(event) => {
          queryText.value = event.currentTarget.value;
        }}
      />
      <div class="flex items-center gap-3">
        <Button
          label="今すぐ実行する"
          variant="primary"
          onClick={() => {
            void executeQuery();
          }}
        />
        {/* 表示と非表示で他の要素が動かないよう、場所は常に確保する */}
        <span
          class={`text-xs text-amber-700 ${queryText.value === activeQuery.value ? "invisible" : ""}`}
        >
          入力中の SQL は、まだ実行していません。
        </span>
      </div>
      {/* 結果の行数は実行のたびに変わる。高さを固定して中をスクロールさせる */}
      <div class="mt-3 h-72 overflow-auto rounded border border-slate-200 px-3 [scrollbar-gutter:stable]">
        {result === undefined ? (
          <p class="py-2 text-sm text-slate-500">
            確定済みのファイルがまだありません。ファイルが確定されると、自動で実行します。
          </p>
        ) : (
          <table class="w-full text-sm">
            <thead class="sticky top-0 bg-white">
              <tr class="text-left text-xs text-slate-500">
                {result.columns.map((column) => (
                  <th class="py-2 pr-3 font-normal">{column}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {result.rows.map((row) => (
                <tr class="border-t border-slate-100">
                  {row.map((cell) => (
                    <td class="py-1 pr-3 font-mono text-xs">{cell}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        )}
        {result?.rows.length === 0 && <p class="py-2 text-sm text-slate-500">結果は 0 行です。</p>}
      </div>
    </Section>
  );
}

/** ストアの状態と、直近の失敗の内容 */
function Status(): JSX.Element {
  const labels = {
    opening: "ストアを開いています",
    ready: "ストアを開きました",
    clearing: "保存したファイルを削除しています",
    failed: "ストアを開けませんでした",
  } as const;
  return (
    <div class="text-sm">
      <span class="text-slate-600">{labels[storeStatus.value]}</span>
      {/* 出たり消えたりしても他の要素が動かないよう、画面の下に重ねて表示する */}
      {errorMessage.value !== "" && (
        <p class="fixed inset-x-4 bottom-4 z-10 mx-auto max-w-4xl rounded border border-red-200 bg-red-50 p-3 font-mono text-xs text-red-700 shadow">
          {errorMessage.value}
        </p>
      )}
    </div>
  );
}

/** サンプルの画面の全体 */
export function App(): JSX.Element {
  return (
    <main class="mx-auto flex max-w-4xl flex-col gap-4 p-4">
      <header>
        <h1 class="text-2xl font-bold">Ake のサンプル</h1>
        <p class="mt-1 text-sm text-slate-600">
          WebRTC の統計情報をブラウザの中の Parquet
          ファイルに溜め、その場で集計します。データはブラウザの外へ送りません。
        </p>
      </header>
      <Status />
      <Collector />
      <Segments />
      <OpfsTree />
      <Query />
    </main>
  );
}

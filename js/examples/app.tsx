// サンプルの画面を定義する。状態は state.ts の signal から読む。

import type { SegmentInfo } from "@shiguredo/ake";
import type { ComponentChildren, JSX } from "preact";
import { useEffect, useRef } from "preact/hooks";

import { PRESETS, sampleInfo } from "./sample.ts";
import { highlightSqlInline } from "./sql_highlight.ts";
import {
  HOUR_MS,
  RETENTION_HOURS,
  activeQuery,
  appendedRows,
  busy,
  notice,
  clearStorage,
  collecting,
  commit,
  compact,
  downloadSegments,
  droppedReasons,
  droppedRows,
  errorMessage,
  executeQuery,
  opfsEntries,
  opfsTruncated,
  queryResult,
  queryText,
  segments,
  selectPreset,
  startCollecting,
  stopCollecting,
  storeStatus,
  compositePartitionRows,
  compositePartitionRunning,
  runCompositePartitionDemoOnce,
  partitionEvolutionRows,
  partitionEvolutionRunning,
  runPartitionEvolutionDemoOnce,
  runStringIdentityDemoOnce,
  stringIdentityRows,
  stringIdentityRunning,
  nullPartitionRows,
  nullPartitionRunning,
  runNullPartitionDemoOnce,
} from "./state.ts";

const KIBIBYTE = 1024;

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
  primary: "bg-ake-600 text-white hover:bg-ake-700",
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
    <Section title="1. 統計情報を収集する">
      <p class="mb-3 text-sm text-slate-600">
        WebRTC の統計情報を 1 秒ごとに収集し、およそ 5 秒ごとに自動で保存します。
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
          label="今すぐ保存する"
          onClick={() => {
            void commit();
          }}
        />
      </div>
      <div class="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Counter label="追加した行" value={appendedRows.value.toLocaleString()} />
        <Counter label="捨てた行" value={droppedRows.value.toLocaleString()} />
        <Counter label="保存したファイル" value={segments.value.length.toLocaleString()} />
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

/** 時刻を UTC の分まで表示する */
function formatPartitionTime(ms: number): string {
  return new Date(ms).toISOString().slice(0, 16).replace("T", " ");
}

/** パーティションの期間を表示する */
function formatPartitionRange(startMs: number, widthMs: number): string {
  return `${formatPartitionTime(startMs)} – ${formatPartitionTime(startMs + widthMs)} UTC`;
}

/** パーティション 1 つ分の、データファイルのまとまり */
interface PartitionGroup {
  readonly startMs: number;
  readonly widthMs: number;
  readonly files: readonly SegmentInfo[];
}

/** 統計情報のファイルを、既定の 1 時間ごとのパーティションに分けて表示する */
function partitionGroupsOf(files: readonly SegmentInfo[]): readonly PartitionGroup[] {
  const groups = new Map<string, { startMs: number; widthMs: number; files: SegmentInfo[] }>();
  for (const file of files) {
    const key = `${file.partitionStartMs}`;
    const group = groups.get(key);
    if (group === undefined) {
      groups.set(key, {
        startMs: file.partitionStartMs,
        widthMs: HOUR_MS,
        files: [file],
      });
    } else {
      group.files.push(file);
    }
  }
  return [...groups.values()].toSorted((left, right) => left.startMs - right.startMs);
}

/** パーティション 1 つ分の行 */
function PartitionRow(props: { readonly group: PartitionGroup }): JSX.Element {
  const { group } = props;
  const rows = group.files.every((file) => file.rows !== undefined)
    ? group.files.reduce((total, file) => total + (file.rows ?? 0n), 0n)
    : undefined;
  const bytes = group.files.reduce((total, file) => total + file.bytes, 0n);
  return (
    <tr
      class="border-t border-slate-100"
      data-files={group.files.map((file) => file.path).join("\n")}
    >
      <td class="py-1 pr-3 text-xs">{formatPartitionRange(group.startMs, group.widthMs)}</td>
      <td class="py-1 pr-3 text-right tabular-nums">{group.files.length.toLocaleString()}</td>
      <td class="py-1 pr-3 text-right tabular-nums">
        {rows === undefined ? "不明" : rows.toLocaleString()}
      </td>
      <td class="py-1 pr-3 text-right tabular-nums">{formatBytes(bytes)}</td>
      <td class="py-1 text-right">
        <Button
          label="ダウンロード"
          onClick={() => {
            void downloadSegments(group.files);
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

/** 確定済みのデータファイルの一覧 */
function DataFiles(): JSX.Element {
  return (
    <Section title="2. 保存したデータを確認する">
      <p class="mb-3 text-sm text-slate-600">
        このサンプルでは、統計情報を 1 時間ごとに区切り、区間の終わりから {RETENTION_HOURS}{" "}
        時間保持します。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        同じパーティションの小さなファイルを自動でまとめます。手動なら 2 個からまとめられます。
      </p>
      {/* ファイルは数秒ごとに増え、まとめると減る。そのたびに下の区画が動かないよう、
          高さを固定して中をスクロールさせる。スクロールバーの分の幅も常に確保する */}
      <div class="h-56 overflow-y-auto rounded border border-slate-200 px-3 [scrollbar-gutter:stable]">
        <table class="w-full table-fixed text-sm">
          <thead class="sticky top-0 bg-white">
            <tr class="text-left text-xs text-slate-500">
              <th class="py-2 pr-3 font-normal">パーティション (UTC)</th>
              <th class="w-24 py-2 pr-3 text-right font-normal">ファイル数</th>
              <th class="w-20 py-2 pr-3 text-right font-normal">行数</th>
              <th class="w-24 py-2 pr-3 text-right font-normal">サイズ</th>
              <th class="w-32 py-2">
                <span class="sr-only">ダウンロード</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {partitionGroupsOf(segments.value).map((group) => (
              <PartitionRow key={`${group.startMs}:${group.widthMs}`} group={group} />
            ))}
          </tbody>
        </table>
        {segments.value.length === 0 && (
          <p class="py-2 text-sm text-slate-500">まだデータがありません。</p>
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
          削除すると、ほかのタブでも収集が止まり、空の状態から始め直します。
        </span>
      </div>
      {notice.value !== "" && <p class="mt-2 text-sm text-slate-600">{notice.value}</p>}
    </Section>
  );
}

/** パスの階層の深さ */
function pathDepth(path: string): number {
  return path.split("/").length - 1;
}

/** OPFS に保存されているデータファイルの構造 */
function OpfsTree(): JSX.Element {
  return (
    <Section title="3. ファイルの保存先を確認する">
      <p class="mb-3 text-sm text-slate-600">
        パーティションごとに、ブラウザ内のストレージ (OPFS) にあるファイルを表示します。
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
          <p class="py-2 text-slate-500">まだファイルがありません。</p>
        )}
        {opfsTruncated.value && (
          <p class="py-2 text-slate-500">項目が多いため、途中までを表示しています。</p>
        )}
      </div>
    </Section>
  );
}

/** SQL の入力欄。入力中の SQL を Shiki でハイライトし、入力欄の下に重ねて表示する */
function SqlEditor(): JSX.Element {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const highlightRef = useRef<HTMLDivElement>(null);

  /** 入力欄のスクロール位置を、ハイライト表示にそろえる */
  const syncScroll = (): void => {
    const textarea = textareaRef.current;
    const highlight = highlightRef.current;
    if (textarea === null || highlight === null) {
      return;
    }
    highlight.scrollTop = textarea.scrollTop;
    highlight.scrollLeft = textarea.scrollLeft;
  };

  // 入力やプリセットの選択で内容が変わったときも、スクロール位置をそろえ直す
  useEffect(syncScroll, [queryText.value]);

  return (
    <div class="relative mb-2 h-64 w-full overflow-hidden rounded border border-slate-300 focus-within:ring-2 focus-within:ring-ake-500/40">
      {/* 入力欄の文字は透明にして、下に重ねたハイライト表示を見せる */}
      <div
        ref={highlightRef}
        aria-hidden="true"
        class="pointer-events-none absolute inset-0 overflow-x-hidden overflow-y-scroll p-2 font-mono text-xs whitespace-pre-wrap break-words [scrollbar-color:transparent_transparent] [scrollbar-gutter:stable]"
      >
        <code
          data-sql-highlight
          class="font-mono"
          dangerouslySetInnerHTML={{ __html: highlightSqlInline(queryText.value, "light") }}
        />
        {/* 末尾の改行でできる空の行にも高さを持たせるため、不可視のゼロ幅空白を置く */}
        <span class="invisible">\u200B</span>
      </div>
      <textarea
        ref={textareaRef}
        class="absolute inset-0 h-full w-full resize-none overflow-x-hidden overflow-y-auto border-0 bg-transparent p-2 font-mono text-xs whitespace-pre-wrap break-words text-transparent caret-slate-900 outline-none selection:bg-slate-300/40 [scrollbar-gutter:stable]"
        spellcheck={false}
        value={queryText.value}
        onInput={(event) => {
          queryText.value = event.currentTarget.value;
        }}
        onScroll={syncScroll}
      />
    </div>
  );
}

/** SQL の入力と、その結果の表 */
function Query(): JSX.Element {
  const result = queryResult.value;
  return (
    <Section title={sampleInfo.querySectionTitle}>
      <p class="mb-3 text-sm text-slate-600">
        集計方法を選ぶと、データを保存するたびに結果が更新されます。SQL
        を編集したら「今すぐ実行する」を押してください。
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
      <SqlEditor />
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
            データを保存すると、ここに集計結果が表示されます。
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

/** 文字列の値ごとに行数と保存先を表示する */
function StringIdentityDemo(): JSX.Element {
  const rows = stringIdentityRows.value;
  return (
    <Section title="5. 文字列の値で分ける">
      <p class="mb-3 text-sm text-slate-600">
        同じ文字列を持つ行を 1 つのファイルにまとめます。空文字列や日本語も使えます。
      </p>
      <Button
        label="デモを実行する"
        variant="secondary"
        onClick={() => {
          void runStringIdentityDemoOnce();
        }}
      />
      {stringIdentityRunning.value && (
        <span class="ml-3 text-xs text-slate-500">デモを実行しています。</span>
      )}
      {rows !== undefined && (
        <div class="mt-3 overflow-auto rounded border border-slate-200">
          <table class="w-full text-sm">
            <thead>
              <tr class="text-left text-xs text-slate-500">
                <th class="px-3 py-2 font-normal">値</th>
                <th class="px-3 py-2 font-normal">行数</th>
                <th class="px-3 py-2 font-normal">データファイル</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr class="border-t border-slate-100">
                  <td class="px-3 py-1 font-mono text-xs">{JSON.stringify(row.value)}</td>
                  <td class="px-3 py-1 tabular-nums">{row.rows}</td>
                  <td class="px-3 py-1 font-mono text-xs">{row.path}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Section>
  );
}

/** 時間と文字列の組み合わせごとに行数と保存先を表示する */
function CompositePartitionDemo(): JSX.Element {
  const rows = compositePartitionRows.value;
  return (
    <Section title="7. 時間と文字列の値で分ける">
      <p class="mb-3 text-sm text-slate-600">
        データを 1 時間ごとに区切り、さらに文字列の値ごとにファイルを分けます。
      </p>
      <Button
        label="デモを実行する"
        variant="secondary"
        onClick={() => {
          void runCompositePartitionDemoOnce();
        }}
      />
      {compositePartitionRunning.value && (
        <span class="ml-3 text-xs text-slate-500">デモを実行しています。</span>
      )}
      {rows !== undefined && (
        <div class="mt-3 overflow-auto rounded border border-slate-200">
          <table class="w-full text-sm">
            <thead>
              <tr class="text-left text-xs text-slate-500">
                <th class="px-3 py-2 font-normal">パーティション</th>
                <th class="px-3 py-2 font-normal">行数</th>
                <th class="px-3 py-2 font-normal">データファイル</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr class="border-t border-slate-100">
                  <td class="px-3 py-1 font-mono text-xs">{row.partition}</td>
                  <td class="px-3 py-1 tabular-nums">{row.rows}</td>
                  <td class="px-3 py-1 font-mono text-xs">{row.path}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Section>
  );
}

/** パーティションの変更前と変更後のファイルを並べて表示する */
function PartitionEvolutionDemo(): JSX.Element {
  const rows = partitionEvolutionRows.value;
  return (
    <Section title="8. パーティションの分け方を変える">
      <p class="mb-3 text-sm text-slate-600">
        時間で分ける方法から、文字列の値で分ける方法に切り替えます。変更前のファイルも同じテーブルに残ります。
      </p>
      <Button
        label="デモを実行する"
        variant="secondary"
        onClick={() => {
          void runPartitionEvolutionDemoOnce();
        }}
      />
      {partitionEvolutionRunning.value && (
        <span class="ml-3 text-xs text-slate-500">デモを実行しています。</span>
      )}
      {rows !== undefined && (
        <div class="mt-3 overflow-auto rounded border border-slate-200">
          <table class="w-full text-sm">
            <thead>
              <tr class="text-left text-xs text-slate-500">
                <th class="px-3 py-2 font-normal">パーティション</th>
                <th class="px-3 py-2 font-normal">設定の ID</th>
                <th class="px-3 py-2 font-normal">行数</th>
                <th class="px-3 py-2 font-normal">データファイル</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr class="border-t border-slate-100">
                  <td class="px-3 py-1 font-mono text-xs">{row.partition}</td>
                  <td class="px-3 py-1 tabular-nums">{row.specId}</td>
                  <td class="px-3 py-1 tabular-nums">{row.rows}</td>
                  <td class="px-3 py-1 font-mono text-xs">{row.path}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Section>
  );
}

/** 値が NULL の行とそれ以外の行の保存先を並べて表示する */
function NullPartitionDemo(): JSX.Element {
  const rows = nullPartitionRows.value;
  return (
    <Section title="6. 値が NULL の行を分ける">
      <p class="mb-3 text-sm text-slate-600">
        どちらのテーブルでも、値が NULL の行は専用のパーティションにまとめます。
      </p>
      <Button
        label="デモを実行する"
        variant="secondary"
        onClick={() => {
          void runNullPartitionDemoOnce();
        }}
      />
      {nullPartitionRunning.value && (
        <span class="ml-3 text-xs text-slate-500">デモを実行しています。</span>
      )}
      {rows !== undefined && (
        <div class="mt-3 overflow-auto rounded border border-slate-200">
          <table class="w-full text-sm">
            <thead>
              <tr class="text-left text-xs text-slate-500">
                <th class="px-3 py-2 font-normal">テーブル</th>
                <th class="px-3 py-2 font-normal">分け方</th>
                <th class="px-3 py-2 font-normal">データファイル</th>
                <th class="px-3 py-2 font-normal">行数</th>
                <th class="px-3 py-2 font-normal">NULL の行</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr class="border-t border-slate-100">
                  <td class="px-3 py-1 font-mono text-xs">{row.table}</td>
                  <td class="px-3 py-1 font-mono text-xs">{row.transform}</td>
                  <td class="px-3 py-1 font-mono text-xs">{row.path}</td>
                  <td class="px-3 py-1 tabular-nums">{row.rows}</td>
                  <td class="px-3 py-1">{row.nullPartition ? "はい" : "いいえ"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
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
        <h1 class="text-2xl font-bold">{sampleInfo.title}</h1>
        <p class="mt-1 text-sm text-slate-600">{sampleInfo.description}</p>
        <div class="mt-2 flex flex-wrap gap-4">
          <a class="inline-block text-sm text-ake-700 underline" href={sampleInfo.encryptionHref}>
            Ake で暗号化のサンプル
          </a>
          <a class="inline-block text-sm text-ake-700 underline" href={sampleInfo.otherSampleHref}>
            {sampleInfo.otherSampleLabel}
          </a>
        </div>
      </header>
      <Status />
      <Collector />
      <DataFiles />
      <OpfsTree />
      <Query />
      <StringIdentityDemo />
      <NullPartitionDemo />
      <CompositePartitionDemo />
      <PartitionEvolutionDemo />
    </main>
  );
}

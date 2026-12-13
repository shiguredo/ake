// サンプルの画面を定義する。状態は state.ts の signal から読む。

import type { SegmentInfo } from "@shiguredo/ake";
import type { ComponentChildren, JSX } from "preact";

import {
  COMPACTION_MIN_SEGMENTS,
  PRESETS,
  RETENTION_MINUTES,
  SEGMENT_INTERVAL_MS,
  SNAPSHOT_RETENTION_COUNT,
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

/** デモのテーブルの時間 transform (hour) のウィンドウの幅 (ミリ秒) */
const HOUR_MS = 3_600_000;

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
        のまま追加します。追加した行は、{SEGMENT_INTERVAL_SECONDS} 秒ごとに Iceberg
        のスナップショットとして公開されます。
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
      <div class="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Counter label="追加した行" value={appendedRows.value.toLocaleString()} />
        <Counter label="捨てた行" value={droppedRows.value.toLocaleString()} />
        <Counter label="確定済みのデータファイル" value={segments.value.length.toLocaleString()} />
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

/**
 * データファイルをパーティションごとにまとめる
 *
 * このデモのテーブルは、受け付けた時刻の 1 時間ごとのパーティションを使う。パーティション
 * の幅はテーブルの partition spec の時間 transform から決まるため、ここでは 1 時間として
 * 表示する。
 */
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
    <Section title="2. 保存された Iceberg のデータファイル">
      <p class="mb-3 text-sm text-slate-600">
        Iceberg のデータファイルは OPFS に保存されます。Iceberg のメタデータとカタログは IndexedDB
        にあります。ダウンロードしたデータファイルは、Parquet として手元の DuckDB でも読めます。 1
        時間ごとのパーティションごとに、データファイルの数と行数を表示します。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        小さなデータファイルが {COMPACTION_MIN_SEGMENTS} 個たまると、自動で 1
        つのデータファイルへまとめて書き直します。行は失われず、内容も変わりません。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        テーブルごとに最新のスナップショットを最大 {SNAPSHOT_RETENTION_COUNT} 件保持します。
        ログをまとめた 1 時間の区間が終わってから {RETENTION_MINUTES}
        分を過ぎると、その区間のデータと、それを参照する過去の版を削除します。
        読み取りが終われば、ストアを開いたままファイルの容量が空きます。
        開き直したときは、時計のずれに備えて保存済みのデータに猶予を置きます。
      </p>
      {/* ファイルは数秒ごとに増え、まとめると減る。そのたびに下の区画が動かないよう、
          高さを固定して中をスクロールさせる。スクロールバーの分の幅も常に確保する */}
      <div class="h-56 overflow-y-auto rounded border border-slate-200 px-3 [scrollbar-gutter:stable]">
        <table class="w-full table-fixed text-sm">
          <thead class="sticky top-0 bg-white">
            <tr class="text-left text-xs text-slate-500">
              <th class="py-2 pr-3 font-normal">パーティション (UTC)</th>
              <th class="w-24 py-2 pr-3 text-right font-normal">データファイル</th>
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
          <p class="py-2 text-sm text-slate-500">確定済みのパーティションは、まだありません。</p>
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
    <Section title="3. OPFS のデータファイル構造">
      <p class="mb-3 text-sm text-slate-600">
        Iceberg のデータファイルが、OPFS
        の中でどのように置かれているかを表示します。パーティションの値が、ディレクトリの名前になっています。metadata.json
        と manifest は IndexedDB にあり、OPFS には出ません。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        <code class="font-mono">key=value</code> のディレクトリは、Iceberg
        のパーティションを表します。パーティションの値は manifest に記録されます。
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
        <code class="font-mono">iceberg_scan</code> は、IndexedDB の metadata.json と manifest
        を読み、OPFS のデータファイルを Iceberg
        のテーブルとして読みます。共通の項目は型付きのカラムに、統計情報の全体は{" "}
        <code class="font-mono">payload</code> (VARIANT) に入っています。
      </p>
      <p class="mb-3 text-sm text-slate-600">
        Iceberg のパーティションは <code class="font-mono">hour</code> transform で、
        <code class="font-mono">_ake_partition_start</code> に開始時刻が入ります。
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

/**
 * String の identity transform のデモを行う区画
 *
 * 値ごとにデータファイルが分かれ、保存パスが `p/s_<URL-safe base64>/` になることを見せる。
 * 本体のデータと混ぜないよう、このデモは別の、保持期間を設定しないストアを使う。値
 * transform だけのパーティションは時間では期限切れにならない。
 */
function StringIdentityDemo(): JSX.Element {
  const rows = stringIdentityRows.value;
  return (
    <Section title="5. String の identity transform">
      <p class="mb-3 text-sm text-slate-600">
        文字列のカラムの値ごとにデータファイルを分ける identity transform
        のデモです。値そのものではなく、UTF-8 のバイト列を URL-safe base64
        にした名前のディレクトリへ保存するため、Unicode や空文字列も一意に扱えます。
        本体のデータと混ぜないよう、このデモは別の、保持期間を設定しないストアを使います。 値
        transform だけのパーティションは時間では期限切れになりません。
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

/**
 * 複数フィールドのパーティションのデモを行う区画
 *
 * 時間 transform と String の identity transform を組み合わせ、複合キーごとにデータ
 * ファイルが分かれ、保存パスが型付きのコンポーネントを `.` で結合した名前になることを
 * 見せる。時間 transform と値 transform の複合は保持期間と併用できるが、本体のデータと
 * 混ぜないよう、このデモも別の、保持期間を設定しないストアを使う。
 */
function CompositePartitionDemo(): JSX.Element {
  const rows = compositePartitionRows.value;
  return (
    <Section title="7. 複数フィールドのパーティション">
      <p class="mb-3 text-sm text-slate-600">
        受け付けた時刻の時間 transform と、文字列のカラムの identity transform
        を組み合わせたデモです。行ごとに両方のフィールドのキーを並べた複合キーで
        パーティションを決め、保存パスは型付きのコンポーネントを `.` で結合した名前になります。時間
        transform のコンポーネントには `t` の接頭辞が付き、String の identity transform
        のコンポーネントは <code class="font-mono text-xs">s_&lt;URL-safe base64&gt;</code>{" "}
        になります。時間 transform と値 transform
        の複合は保持期間と併用できますが、本体のデータと混ぜないよう、このデモも別の、
        保持期間を設定しないストアを使います。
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

/**
 * partition spec の変更のデモを行う区画
 *
 * 最初は時間 transform の spec で行を書き、そのあと spec を kind の identity transform に
 * 変える。古いデータファイルは spec 0 のまま、新しいデータファイルは `v1_` の接頭辞を持つ
 * パスに書かれ、両方が 1 つのテーブルに残ることを見せる。
 */
function PartitionEvolutionDemo(): JSX.Element {
  const rows = partitionEvolutionRows.value;
  return (
    <Section title="8. パーティションの変更">
      <p class="mb-3 text-sm text-slate-600">
        実行中に partition spec を変えるデモです。最初は時間 transform で行を書き、そのあと
        保存済みのテーブルの spec を <code class="font-mono text-xs">kind</code> の identity
        transform に変えて続きの行を書きます。古いデータファイルは作成時の spec ID のまま残り、
        新しいデータファイルは <code class="font-mono text-xs">p/v1_&lt;キー&gt;</code>{" "}
        のパスに書かれます。時間 transform と値 transform
        の複合は保持期間と併用できますが、本体のデータと混ぜないよう、このデモも別の、
        保持期間を設定しないストアを使います。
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
                <th class="px-3 py-2 font-normal">spec ID</th>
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

/**
 * NULL を含む値 transform のデモを行う区画
 *
 * ソースのカラムが NULL の行は transform を適用せず、`p/null` の 1 つのパーティションへ
 * まとめることを、transform ごとの保存パスと行数で見せる。本体のデータと混ぜないよう、
 * このデモも別の、保持期間を設定しないストアを使う。値 transform だけのパーティションは時間
 * では期限切れにならない。
 */
function NullPartitionDemo(): JSX.Element {
  const rows = nullPartitionRows.value;
  return (
    <Section title="6. NULL を含む値 transform">
      <p class="mb-3 text-sm text-slate-600">
        値 transform のソースのカラムが NULL の行を、NULL の 1
        つのパーティションへまとめるデモです。NULL には transform を適用できないため、NULL の行は
        `p/null` のデータファイルへ入ります。行の値は transform の結果のパーティションへ入り、NULL
        の行はそちらには混ざりません。このデモも、本体とは別の、保持期間を設定しないストアを使います。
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
                <th class="px-3 py-2 font-normal">transform</th>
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
        <h1 class="text-2xl font-bold">Ake と DuckDB-Wasm Iceberg 拡張のサンプル</h1>
        <p class="mt-1 text-sm text-slate-600">
          WebRTC の統計情報をブラウザの中の Iceberg
          のテーブルに溜め、その場で集計します。データはブラウザの外へ送りません。
        </p>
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

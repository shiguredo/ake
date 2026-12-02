// ベンチマークのページが window に公開する関数の型。
//
// Playwright のスクリプト (Node.js) とページ (ブラウザ) の両方から参照する。

/** 実際の WebRTC 接続から統計情報を採取するときの設定 */
export interface CaptureOptions {
  /** getStats() を呼び出す回数 */
  readonly samples: number;
  /** getStats() を呼び出す間隔 (ミリ秒) */
  readonly intervalMs: number;
}

/** 採取した統計情報の概要 */
export interface CaptureSummary {
  /** getStats() を呼び出した回数 */
  readonly samples: number;
  /** 1 つの接続の 1 回の getStats() に含まれる統計 (RTCStats) の数の平均 */
  readonly reportsPerConnection: number;
  /** 1 つの接続の 1 回の getStats() に含まれる項目の数の平均 */
  readonly membersPerConnection: number;
  /** 統計の種類 (RTCStats.type) ごとの、項目の種類の数 */
  readonly membersByType: Readonly<Record<string, number>>;
}

/** 統計情報の保存の形式 */
export type StatsFormat =
  /** 統計の種類ごとにテーブルを分け、1 統計を 1 行、1 項目を 1 カラムにする */
  | "wide"
  /** 1 つのテーブルに、1 項目を 1 行として入れる */
  | "long";

/** 計測の設定 */
export interface RunOptions {
  readonly format: StatsFormat;
  /** 同時に観測している接続 (RTCPeerConnection) の数 */
  readonly connections: number;
  /** 投入する回数 */
  readonly ticks: number;
  /** 投入する間隔 (ミリ秒) */
  readonly intervalMs: number;
  /** Row Group を出力する間隔 (ミリ秒) */
  readonly rowGroupIntervalMs: number;
}

/** 1 回の投入の計測結果 */
export interface TickResult {
  /** 追加した行数 */
  readonly rows: number;
  /** メインスレッドで行を追加し終えるまでの時間 (ミリ秒) */
  readonly appendMs: number;
  /** 行からカラムを作り、ワーカーへ送り終えるまでの時間 (ミリ秒) */
  readonly flushMs: number;
  /** 送信済みの行をワーカーが取り込み、スナップショットを返すまでの時間 (ミリ秒) */
  readonly snapshotMs: number;
  /** 追加した行をワーカーが取り込み終えるまでの、投入の開始からの時間 (ミリ秒) */
  readonly ingestMs: number;
  /** 予定の時刻から、実際に投入を始めた時刻までの遅れ (ミリ秒) */
  readonly lateMs: number;
}

/** 計測の結果 */
export interface RunResult {
  readonly format: StatsFormat;
  readonly connections: number;
  readonly rowGroupIntervalMs: number;
  readonly ticks: readonly TickResult[];
  /** テーブルの数 */
  readonly tables: number;
  /** 追加した行数の合計 */
  readonly rows: number;
  /** 最後のコミットにかかった時間 (ミリ秒) */
  readonly commitMs: number;
  /** 保存された Parquet ファイルの数 */
  readonly segments: number;
  /** 保存された Parquet ファイルの合計サイズ (バイト) */
  readonly parquetBytes: number;
  /** 同じ内容を JSON Lines にした場合のサイズ (バイト) */
  readonly jsonBytes: number;
  /** 同じ内容の JSON Lines を、投入 1 回分ごとに gzip で圧縮した場合のサイズ (バイト) */
  readonly gzipBytes: number;
  /** 保存できずに捨てた行数 */
  readonly droppedRows: number;
}

/** ベンチマークのページが window.akeBench として公開する関数 */
export interface AkeBenchApi {
  /** ループバックの WebRTC 接続 (映像・音声・Data Channel) から、統計情報を採取する */
  readonly captureStats: (options: CaptureOptions) => Promise<CaptureSummary>;
  /** 採取した統計情報を、指定した数の接続の分だけ一定の間隔で投入して計測する */
  readonly run: (options: RunOptions) => Promise<RunResult>;
}

declare global {
  interface Window {
    akeBench: AkeBenchApi;
  }
}

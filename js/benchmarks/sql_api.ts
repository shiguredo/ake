// SQL ベンチマークのページが window に公開する関数の型。
//
// Playwright のスクリプト (Node.js) とページ (ブラウザ) の両方から参照する。

/** SQL ベンチマークの設定 */
export interface SqlBenchOptions {
  /** events テーブルに追加する行数 */
  readonly eventsRows: number;
  /** labels テーブルに追加する行数 */
  readonly labelsRows: number;
  /** events テーブルを 1 回のコミットで追加する行数 */
  readonly eventsPerCommit: number;
  /** labels テーブルを 1 回のコミットで追加する行数 */
  readonly labelsPerCommit: number;
  /** 計測の前に実行する回数 */
  readonly warmup: number;
  /** 計測する回数 */
  readonly iterations: number;
}

/** SQL ベンチマークの 1 クエリの結果 */
export interface SqlBenchQueryResult {
  /** クエリの名前 */
  readonly name: string;
  /** 実行した SQL */
  readonly sql: string;
  /** 結果の行数 */
  readonly rowCount: number;
  /** 各計測の所要時間 (ミリ秒) */
  readonly durationsMs: readonly number[];
  /** 所要時間の中央値 (ミリ秒) */
  readonly medianMs: number;
  /** 所要時間の最小値 (ミリ秒) */
  readonly minMs: number;
  /** 所要時間の最大値 (ミリ秒) */
  readonly maxMs: number;
  /** 計測前の JS ヒープ使用量 (バイト) */
  readonly jsHeapBefore: number | undefined;
  /** 計測後の JS ヒープ使用量 (バイト) */
  readonly jsHeapAfter: number | undefined;
  /** 計測前後の JS ヒープ使用量の差 (バイト) */
  readonly jsHeapDelta: number | undefined;
}

/** SQL ベンチマークの結果 */
export interface SqlBenchResult {
  /** 計測の設定 */
  readonly options: SqlBenchOptions;
  /** データセットの作成にかかった時間 (ミリ秒) */
  readonly setupMs: number;
  /** events テーブルのデータファイル数 */
  readonly eventsDataFiles: number;
  /** labels テーブルのデータファイル数 */
  readonly labelsDataFiles: number;
  /** events テーブルのデータファイルの合計バイト数 */
  readonly eventsBytes: number;
  /** labels テーブルのデータファイルの合計バイト数 */
  readonly labelsBytes: number;
  /** クエリごとの結果 */
  readonly queries: readonly SqlBenchQueryResult[];
  /** ブラウザの User-Agent */
  readonly userAgent: string;
  /** クロスオリジン分離されているかどうか */
  readonly crossOriginIsolated: boolean;
  /** performance.memory が使えるかどうか */
  readonly hasPerformanceMemory: boolean;
  /** GC を明示的に呼べるかどうか */
  readonly hasGc: boolean;
}

/** SQL ベンチマークのページが window.sqlBench として公開する関数 */
export interface SqlBenchApi {
  /** データセットを作り、クエリを実行して計測する */
  readonly run: (options: SqlBenchOptions) => Promise<SqlBenchResult>;
}

declare global {
  interface Window {
    sqlBench: SqlBenchApi;
  }
}

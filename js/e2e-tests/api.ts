// テストページが window に公開する関数の型。
//
// Playwright のスペック (Node.js) とテストページ (ブラウザ) の両方から参照する。
// page.evaluate() を通して受け渡すため、引数と戻り値は構造化複製できる値だけにする。
// bigint は Playwright が受け渡せるが、JSON として扱える文字列にして返す。

import type { StorageStatus, StoreOptions } from "@shiguredo/ake";

/** OPFS にあるファイル 1 つ分の情報 */
export interface OpfsFile {
  readonly path: string;
  readonly size: number;
}

/** 確定済みのセグメント 1 つ分の情報 (bigint は 10 進の文字列にする) */
export interface SegmentSummary {
  readonly path: string;
  readonly table: string;
  readonly session: string;
  readonly sequence: string;
  readonly bytes: string;
  readonly rows: string | undefined;
}

/** クエリの結果の値 (bigint は 10 進の文字列、バイト列は数値の配列にする) */
export type QueryValue = string | number | boolean | null | readonly number[];

/** クエリの結果の 1 行 */
export type QueryRow = Readonly<Record<string, QueryValue>>;

/** WebRTC の統計情報を収集するときの設定 */
export interface WebRtcCollectOptions {
  /** 収集を続ける時間 (ミリ秒) */
  readonly durationMs: number;
  /** getStats() を呼び出す間隔 (ミリ秒) */
  readonly intervalMs: number;
}

/** テストページ側で数えた、WebRTC の統計情報の収集結果 */
export interface WebRtcTally {
  /** getStats() を呼び出した回数 */
  readonly samples: number;
  /** テーブルへ追加した行数 */
  readonly rows: number;
  /** 統計情報の種類 (RTCStats.type) ごとの行数 */
  readonly rowsByType: Readonly<Record<string, number>>;
  /** 最後に観測した、送信側の Data Channel の bytesSent */
  readonly callerDataChannelBytesSent: number;
}

/** テストページが window.akeTest として公開する関数 */
export interface AkeTestApi {
  /** ストアを開く */
  readonly openStore: (options: StoreOptions) => Promise<void>;
  /** ストアを閉じる */
  readonly closeStore: () => Promise<void>;
  /** ストレージが永続化されているかどうかと、容量の見積もりを取得する */
  readonly storageStatus: () => Promise<StorageStatus>;
  /**
   * 全データ型のテーブルに、行番号から決まる値を持つ行を追加する
   *
   * `start` 以上 `start + count` 未満の行番号を追加する。`useBatch` が true の場合は
   * カラム単位の API (appendBatch) を、false の場合は行単位の API (append) を使う。
   */
  readonly appendSampleRows: (
    table: string,
    start: number,
    count: number,
    useBatch: boolean,
  ) => void;
  /**
   * NULL を許容するカラムを持つテーブルに、行番号から決まる値を持つ行を追加する
   *
   * 引数の意味は appendSampleRows と同じである。
   */
  readonly appendNullableRows: (
    table: string,
    start: number,
    count: number,
    useBatch: boolean,
  ) => void;
  /**
   * 1 MiB を超える書き込みを作るため、大きなバイナリの値を持つ行を追加する
   *
   * 行番号から決まる疑似乱数のバイト列を payload に入れる。行数と 1 行あたりの
   * バイト数は引数で指定する。
   */
  readonly appendLargePayloadRows: (table: string, count: number, payloadSize: number) => void;
  /**
   * JSON のテキストを行として取り込むテーブルに、テキストを 1 件ずつ追加する
   *
   * テーブルは、キー `time` (RFC 3339 の文字列) を `event_time` に、キー `ts` (ミリ秒の数値) を
   * NULL を許容する `sampled_at` に、キー `status` を NULL を許容する `status` に写し、
   * テキストの全体を `payload` に入れる。
   */
  readonly appendJsonTexts: (table: string, texts: readonly string[]) => void;
  /** コミットする */
  readonly commit: () => Promise<void>;
  /** 小さなセグメントをまとめて書き直し、書き直してできた数と、置き換えた数を返す */
  readonly compact: () => Promise<{ readonly compacted: number; readonly replaced: number }>;
  /** 確定済みのセグメントの一覧を取得する */
  readonly snapshot: () => Promise<SegmentSummary[]>;
  /**
   * テーブルの確定済みのセグメントを DuckDB-Wasm に登録し、SQL を実行する
   *
   * SQL の中では、テーブルの全セグメントを `t` という名前のビューとして参照できる。
   * `files` という名前のビューで、セグメントの Parquet メタデータ (parquet_metadata) を
   * 参照できる。
   */
  readonly query: (table: string, sql: string) => Promise<QueryRow[]>;
  /** OPFS のディレクトリにあるすべてのファイルを列挙する */
  readonly listOpfs: (directory: string) => Promise<OpfsFile[]>;
  /** 保存できずに捨てた行数の合計を返す */
  readonly droppedRows: () => number;
  /** 行を保存できずに捨てた理由を、知らされた順に返す */
  readonly droppedReasons: () => string[];
  /**
   * この環境で ICE の候補を収集できるかどうかを返す
   *
   * ループバックの WebRTC 接続を張れるかどうかを、接続を張る前に確かめるために使う。
   * macOS の CI のように、ローカルネットワークへのアクセスが許可されていない環境では、
   * 候補の収集が完了しない。
   */
  readonly loopbackAvailable: () => Promise<boolean>;
  /** ループバックの WebRTC 接続を張り、getStats() の結果をテーブル webrtc-stats へ溜める */
  readonly collectWebRtcStats: (options: WebRtcCollectOptions) => Promise<WebRtcTally>;
}

declare global {
  interface Window {
    akeTest: AkeTestApi;
  }
}

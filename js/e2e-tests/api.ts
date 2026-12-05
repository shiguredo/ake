// テストページが window に公開する関数の型。
//
// Playwright のスペック (Node.js) とテストページ (ブラウザ) の両方から参照する。
// page.evaluate() を通して受け渡すため、引数と戻り値は構造化複製できる値だけにする。
// bigint は Playwright が受け渡せるが、JSON として扱える文字列にして返す。

import type { StorageStatus, StoreOptions } from "@shiguredo/ake";

/** テストページだけで使う、内部のパーティション幅を渡すための設定 */
export interface StoreTestOptions extends StoreOptions {
  readonly persist?: boolean;
  readonly compression?: "uncompressed" | "zstd";
  readonly statistics?: boolean;
  readonly rowGroupTargetBytes?: number;
  readonly rowGroupIntervalMs?: number;
  readonly segmentMaxBytes?: number;
  readonly segmentIntervalMs?: number;
  readonly maxPendingIoBytes?: number;
  readonly compactionMinSegments?: number;
  readonly tickIntervalMs?: number;
  readonly batchRows?: number;
  readonly batchIntervalMs?: number;
  readonly partitionMs?: number;
  readonly initialWallMs?: number;
  readonly maxWallJumpMs?: number;
}

/** 低レベル API でストアを開くときの設定 */
export interface LowLevelOptions {
  readonly directory: string;
  readonly partitionMs: number;
  readonly initialWallMs: number;
  readonly retentionMaxAgeMs: number;
  readonly maxWallJumpMs?: number;
  /** deleteDirectory を失敗させるかどうか */
  readonly failDeleteDirectory?: boolean;
  /** sync を失敗させるかどうか */
  readonly failSync?: boolean;
  /** rename を失敗させるかどうか */
  readonly failRename?: boolean;
}

/** 低レベル API の、パスとパーティションを持つセグメント */
export interface LowLevelSegment {
  readonly path: string;
  readonly table: string;
  readonly partitionMs: string;
  readonly partitionStartMs: string;
  readonly sequence: string;
  readonly bytes: string;
  readonly rows: string | undefined;
}

/** 低レベル API のパーティションドロップ */
export interface LowLevelDrop {
  readonly table: string;
  readonly partitionStartMs: string;
  readonly segments: number;
  readonly bytes: string;
}

/** OPFS にあるファイル 1 つ分の情報 */
export interface OpfsFile {
  readonly path: string;
  readonly size: number;
}

/** 確定済みのセグメント 1 つ分の情報 (bigint は 10 進の文字列にする) */
export interface SegmentSummary {
  readonly table: string;
  readonly partitionStartMs: string;
  readonly sequence: string;
  readonly bytes: string;
  readonly rows: string | undefined;
}

/** 期限切れでドロップしたデータの概要 (bigint は 10 進の文字列にする) */
export interface RetentionDropSummary {
  readonly table: string;
  readonly segments: number;
  readonly bytes: string;
  readonly droppedBeforeMs: number;
}

/** 起動時にドロップ待ちだった期限切れデータの概要 (bigint は 10 進の文字列にする) */
export interface StartupDropsSummary {
  readonly partitions: number;
  readonly segments: number;
  readonly bytes: string;
}

/** Hive 形式のディレクトリを DuckDB-Wasm で読むときの設定 */
export interface QueryHiveOptions {
  /** 読むストアのディレクトリ */
  readonly directory: string;
  /** 読むテーブルの名前 */
  readonly table: string;
  /** 実行する SQL。テーブルは t として参照できる */
  readonly sql: string;
  /** read_parquet に glob を渡すかどうか。省略した場合は登録したファイルの一覧を渡す */
  readonly glob?: boolean;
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
  readonly openStore: (options: StoreTestOptions) => Promise<void>;
  /** ストアを閉じる */
  readonly closeStore: () => Promise<void>;
  /** ストアのディレクトリと、その中のすべてのファイルを削除する */
  readonly destroyStore: (directory: string) => Promise<void>;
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
   * テーブルごとの保持期間を指定して、行番号から決まる値を持つ行を追加する
   *
   * 引数の意味は appendSampleRows と同じであり、最後の引数がそのテーブルの保持期間 (ミリ秒) である。
   */
  readonly appendSampleRowsWithRetention: (
    table: string,
    start: number,
    count: number,
    useBatch: boolean,
    retentionMaxAgeMs: number,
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
  /** JSON のテキストを、テーブルごとのリテンションを指定して追加する */
  readonly appendJsonTextsWithRetention: (
    table: string,
    texts: readonly string[],
    retentionMaxAgeMs: number,
  ) => void;
  /** コミットする */
  readonly commit: () => Promise<void>;
  /** 小さなセグメントをまとめて書き直し、書き直してできた数と、置き換えた数を返す */
  readonly compact: () => Promise<{ readonly compacted: number; readonly replaced: number }>;
  /** 確定済みのセグメントの一覧を取得する */
  readonly snapshot: () => Promise<SegmentSummary[]>;
  /** 期限切れでドロップしたデータの一覧を返す */
  readonly retentionDrops: () => readonly RetentionDropSummary[];
  /** 起動時にドロップ待ちだった期限切れデータの概要を返す */
  readonly startupDrops: () => StartupDropsSummary;
  /** テーブルの作成に失敗したときの通知を返す */
  readonly tableErrors: () => readonly { readonly name: string; readonly message: string }[];
  /**
   * Hive 形式の時間パーティションを DuckDB-Wasm で読み、SQL を実行する
   *
   * SQL の中では、テーブルの全 Parquet ファイルを `t` という名前のビューとして参照できる。
   */
  readonly queryHive: (options: QueryHiveOptions) => Promise<QueryRow[]>;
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
  /** 低レベル API でエンジンを起動する */
  readonly openLowLevel: (options: LowLevelOptions) => Promise<void>;
  /** 低レベル API のテーブルへ行を追加する */
  readonly appendLowLevelRows: (count: number) => Promise<void>;
  /** 低レベル API でコミットする */
  readonly commitLowLevel: () => Promise<void>;
  /** 低レベル API へ時刻を通知し、I/O を進める */
  readonly tickLowLevel: (monotonicMs: number, wallMs: number) => Promise<void>;
  /** 低レベル API でコンパクションする */
  readonly compactLowLevel: () => Promise<{
    readonly compacted: number;
    readonly replaced: number;
  }>;
  /** 低レベル API のセグメント一覧を返す */
  readonly snapshotLowLevel: () => readonly LowLevelSegment[];
  /** 低レベル API のパーティションドロップを返す */
  readonly dropsLowLevel: () => readonly LowLevelDrop[];
  /** 低レベル API のパーティションドロップの失敗を返す */
  readonly failuresLowLevel: () => readonly LowLevelDropFailure[];
  /** 低レベル API の deleteDirectory の失敗を切り替える */
  readonly setLowLevelFailDeleteDirectory: (fail: boolean) => void;
  /** 低レベル API で観測したセグメントの失敗を返す */
  readonly segmentFailuresLowLevel: () => readonly LowLevelSegmentFailure[];
  /** 低レベル API を閉じる */
  readonly closeLowLevel: () => Promise<void>;
}

declare global {
  interface Window {
    akeTest: AkeTestApi;
  }
}
/** 低レベル API で観測したパーティションドロップの失敗 */
export interface LowLevelDropFailure {
  readonly table: string;
  readonly partitionStartMs: string;
  readonly segments: number;
  readonly bytes: string;
}
/** 低レベル API で観測したセグメントの失敗 */
export interface LowLevelSegmentFailure {
  readonly path: string;
}

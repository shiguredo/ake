// ストアを開いたタブと、SharedWorker の間でやり取りするメッセージを定義する。

import type { JsonColumnDefinition } from "./json.ts";
import type { FieldDefinition } from "./schema.ts";
import type {
  CompactionResult,
  EngineOptions,
  SegmentInfo,
  StartupDrops,
  WireColumnData,
} from "./wasm.ts";

/** ストアを開く依頼 */
export interface OpenRequest {
  readonly type: "open";
  readonly id: number;
  /** OPFS の直下に作る、ストアのディレクトリの名前 */
  readonly directory: string;
  /** ake-wasm の .wasm の URL */
  readonly wasmUrl: string;
  /** エンジンへ時刻を通知する間隔 (ミリ秒) */
  readonly tickIntervalMs: number;
  readonly options: EngineOptions;
  /**
   * 依頼したタブが保持している、Web Locks のロックの名前
   *
   * タブが閉じるとロックが解放される。ワーカーは、このロックを取得できたことで、
   * タブがいなくなったことを知る。
   */
  readonly clientLock: string;
}

/** テーブルを作る依頼 */
export interface CreateTableRequest {
  readonly type: "createTable";
  readonly id: number;
  readonly name: string;
  readonly fields: readonly FieldDefinition[];
  /** このテーブルだけの保持期間 (ミリ秒)。省略した場合はストア全体の設定を使う。 */
  readonly retentionMaxAgeMs?: number | undefined;
}

/**
 * 行を追加する依頼
 *
 * 追加のたびに応答を待つと高頻度の追加で遅延が積み重なるため、応答は返さない。
 * 追加できなかった場合は DroppedEvent で知らせる。
 */
export interface AppendRequest {
  readonly type: "append";
  readonly table: string;
  readonly rowCount: number;
  readonly columns: readonly WireColumnData[];
}

/** JSON のテキストを行として取り込むテーブルを作る依頼 */
export interface CreateJsonTableRequest {
  readonly type: "createJsonTable";
  readonly id: number;
  readonly name: string;
  /** 型付きのカラム */
  readonly columns: readonly JsonColumnDefinition[];
  /** テキストの全体を入れる、VARIANT のカラムの名前 */
  readonly payload: string;
  /** このテーブルだけの保持期間 (ミリ秒)。省略した場合はストア全体の設定を使う。 */
  readonly retentionMaxAgeMs?: number | undefined;
}

/**
 * JSON のテキストを行として追加する依頼
 *
 * AppendRequest と同じく、応答は返さない。行にできなかったテキストと、追加できなかった行は
 * DroppedEvent で知らせる。
 */
export interface AppendJsonRequest {
  readonly type: "appendJson";
  readonly table: string;
  /** 1 件が 1 行になる、JSON のテキストを連結した UTF-8 のバイト列 */
  readonly data: Uint8Array;
  /** `data` をテキストごとに区切る長さの並び */
  readonly lengths: Uint32Array;
}

/** コミットの依頼 */
export interface CommitRequest {
  readonly type: "commit";
  readonly id: number;
}

/**
 * 小さなセグメントをまとめて書き直す依頼
 *
 * 終わるまでに時間がかかるため、ワーカーは終了を待たずに、続くメッセージを処理する。
 */
export interface CompactRequest {
  readonly type: "compact";
  readonly id: number;
}

/** 確定済みのセグメントの一覧を得る依頼 */
export interface SnapshotRequest {
  readonly type: "snapshot";
  readonly id: number;
}

/** ストアを閉じる依頼 */
export interface CloseRequest {
  readonly type: "close";
  readonly id: number;
}

/** タブからワーカーへ送るメッセージ */
export type WorkerRequest =
  | OpenRequest
  | CreateTableRequest
  | AppendRequest
  | CreateJsonTableRequest
  | AppendJsonRequest
  | CommitRequest
  | CompactRequest
  | SnapshotRequest
  | CloseRequest;

/** 依頼が成功したときに返す値 */
export type ResultValue =
  | {
      readonly kind: "opened";
      readonly deletedIncompleteSegments: number;
      readonly startupDrops: StartupDrops;
      /** エンジンが実際に使っているストア全体の保持期間 (ミリ秒)。0 は保持期間なし */
      readonly retentionMaxAgeMs: number;
    }
  | { readonly kind: "snapshot"; readonly segments: readonly SegmentInfo[] }
  | { readonly kind: "compacted"; readonly result: CompactionResult }
  | { readonly kind: "done" };

/** 依頼の成功を知らせる応答 */
export interface ResultResponse {
  readonly type: "result";
  readonly id: number;
  readonly value: ResultValue;
}

/** 依頼の失敗を知らせる応答 */
export interface ErrorResponse {
  readonly type: "error";
  readonly id: number;
  readonly message: string;
}

/** 行を保存できずに捨てたことを知らせる通知 */
export interface DroppedEvent {
  readonly type: "dropped";
  /** 行を追加しようとしたテーブルの名前。特定できない場合は空文字列 */
  readonly table: string;
  readonly rows: number;
  /** 捨てた理由 */
  readonly reason: string;
}

/** 期限切れのデータをドロップしたことを知らせる通知 */
export interface RetentionDropEvent {
  readonly type: "retentionDrop";
  readonly table: string;
  readonly segments: number;
  readonly bytes: bigint;
  readonly droppedBeforeMs: number;
}

/** 期限切れのデータのドロップに失敗したことを知らせる通知 */
export interface RetentionDropFailedEvent {
  readonly type: "retentionDropFailed";
  readonly table: string;
  readonly segments: number;
  readonly bytes: bigint;
  readonly droppedBeforeMs: number;
}

/** ワーカーからタブへ送るメッセージ */
export type WorkerResponse =
  | ResultResponse
  | ErrorResponse
  | DroppedEvent
  | RetentionDropEvent
  | RetentionDropFailedEvent;

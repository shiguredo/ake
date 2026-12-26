// ストアを開いたタブと、SharedWorker の間でやり取りするメッセージを定義する。

import { jsonColumnsOf, jsonShreddedKeysOf } from "./json.ts";
import type { JsonColumnDefinition, JsonSchema } from "./json_types.ts";
import type { RetentionOptions } from "./retention.ts";
import type {
  ColumnDefaults,
  FieldDefinition,
  PartitionDefinition,
  ResolvedFieldDefinition,
  TableFieldIds,
} from "./schema.ts";
import type {
  CompactionResult,
  EngineOptions,
  SegmentInfo,
  StartupExpiryCandidates,
  WireColumnData,
} from "./wasm.ts";

/**
 * タブと共有ワーカーで照合する版
 *
 * メッセージの互換性を壊す変更では値を上げる。ワーカーの名前にも含めるため、値が
 * 違えば別のワーカーになり、古い版のワーカーと新しい版のタブが接続することはない。
 */
export const WORKER_PROTOCOL_VERSION = 22;

/** メンテナンスで使う時計の値 */
export interface MaintenanceClock {
  /** エンジンを起動したときの実時刻。単位はエポックミリ秒 */
  readonly wallMs: number;
  /** エンジンを起動してから経過した単調時計のミリ秒 */
  readonly elapsedMs: number;
}

/** ストアを開く依頼 */
export interface OpenRequest {
  readonly type: "open";
  readonly id: number;
  readonly protocolVersion: number;
  /** OPFS の直下に作る、ストアのディレクトリの名前 */
  readonly directory: string;
  /** ake-wasm の .wasm の URL */
  readonly wasmUrl: string;
  /**
   * Iceberg の設定を表す文字列
   *
   * カタログ名と、期限、保持、統合、自動処理の実効設定を JSON にしたもの。
   * 同じエンジンを共有する接続は、すべて同じ値を使わなければならない。省略した
   * 接続は Iceberg を使わない生の接続であり、値の照合には加えない。最初に Iceberg の設定を
   * 持つ接続が来たときに、その値へ束縛する。
   */
  readonly icebergSettings: string | undefined;
  /**
   * Iceberg のカタログの名前
   *
   * 省略した接続は Iceberg を使わない生の接続である。指定した接続は、OPFS のディレクトリが
   * 同じカタログに属することを、ストアの排他を保持している間に確かめ、記録する。別の
   * カタログに属するディレクトリは開けない。
   */
  readonly icebergCatalogName: string | undefined;
  /**
   * 32 バイトの鍵
   *
   * JSON 化する設定とは分けて、構造化複製で渡す。ワーカー側で取り出せない鍵に変換する。
   * WebKit は CryptoKey を SharedWorker へ複製できないため、鍵そのものではなく
   * バイト列の写しを渡し、ワーカーが受け取った後に消す。
   */
  readonly encryption: Uint8Array | undefined;
  /**
   * 起動時の復旧で、置き換え済みのセグメントを削除せずに一覧へ残すかどうか
   *
   * エンジンを起動するときにだけ使う。すでに開いているエンジンには影響しない。
   */
  readonly keepSupersededSegments: boolean;
  /** エンジンへ時刻を通知する間隔 (ミリ秒) */
  readonly tickIntervalMs: number;
  /**
   * テスト用に、起動した実時刻をずらすミリ秒
   *
   * 0 の場合は実時刻を使う。E2E テストで、過去に書いたデータを作るためにだけ使う。
   */
  readonly initialWallOffsetMs: number;
  readonly options: Omit<EngineOptions, "initialClock" | "retention">;
  /** 省略は既存の設定を継承する。false はリテンションなしを明示する */
  readonly retention: RetentionOptions | false | undefined;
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
  /** ユーザーカラムの定義 */
  readonly fields: readonly FieldDefinition[];
  /** カタログに記録済みの ID。新しいカラムの採番はエンジンが行う */
  readonly fieldIds?: TableFieldIds;
  /**
   * 末尾へ追加するカラムの検証済みの既定値
   *
   * 共有しているエンジンに、このタブがまだ登録していないテーブルがある場合、ワーカーは
   * 既存の登録のスキーマを末尾へのカラム追加で広げる。そのとき、NULL を許容しない追加
   * カラムには、既存の行を埋める既定値が要る。ワーカーは `alterTable` の前に、この対応に
   * 値があるかを確かめる。別のタブにも既定値を引き継げるように、文字列には変換せず、
   * カラムの型に合わせた値をそのまま構造化複製で送る。
   */
  readonly defaults?: ColumnDefaults;
  /**
   * パーティションの指定。省略した場合は受け付けた時刻の 1 時間ごとのパーティションになる
   *
   * 1 つ以上のフィールドの指定である。値 transform (`identity`、`bucket[N]`、`void`) の
   * ソースはユーザーのカラムに限る。指定はテーブルの定義の一部で
   * あり、同じ名前で違う指定のテーブルは登録できない。
   */
  readonly partition?: readonly PartitionDefinition[];
  /**
   * partition spec の履歴。spec ID の昇順に並び、添字が spec ID である
   *
   * 省略した場合は `partition` を spec 0 だけの履歴として扱う。既存のストアを開き直す
   * ときに、カタログに記録した履歴を渡す。
   */
  readonly partitions?: readonly (readonly PartitionDefinition[])[];
  /** 新しい書き込みに使う spec の ID。省略した場合は履歴の最後の spec を使う */
  readonly defaultSpecId?: number;
}

/** テーブルの partition spec を変更する依頼 */
export interface AlterPartitionRequest {
  readonly type: "alterPartition";
  readonly id: number;
  readonly name: string;
  /** 新しい spec のパーティションの指定 */
  readonly partition: readonly PartitionDefinition[];
}

/** テーブルの partition spec の履歴を得る依頼 */
export interface PartitionSpecsRequest {
  readonly type: "partitionSpecs";
  readonly id: number;
  readonly name: string;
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
  /** VARIANT のカラムで Shredding する JSON のキー */
  readonly shredded: readonly string[];
  /** カタログに記録済みの型付きカラム、payload、合成カラムの ID */
  readonly fieldIds?: TableFieldIds;
  /** パーティションの指定。時間 transform だけを使う。省略した場合は hour になる */
  readonly partition?: readonly PartitionDefinition[];
}

/** 共有ワーカーのテーブル登録を、変更せずに調べる依頼 */
export interface InspectTableRequest {
  readonly type: "inspectTable";
  readonly id: number;
  readonly name: string;
}

/**
 * JSON テーブルのスキーマを、照合に使う形にする
 *
 * 型付きのカラムの並び、payload のカラム名、Shredding するキーの並びを含める。
 * ワーカーが受け取る `createJsonTable` の依頼と、高レベル API が持つ `JsonSchema` の
 * どちらからも同じ形を作れるよう、1 つの実装にまとめる。キーの順序も、照合に使う
 * 文字列表現を等しくするために固定する。
 */
function jsonSchemaDefinitionPartsOf(
  columns: readonly JsonColumnDefinition[],
  payload: string,
  shredded: readonly string[],
): Readonly<Record<string, unknown>> {
  // 種別も含める。ワーカーの createTable の依頼と、高レベル API の JsonSchema から
  // 組み立てた定義が、同じ文字列表現になるようにするためである
  return { type: "createJsonTable", columns, payload, shredded };
}

/** JSON テーブルのスキーマを、照合に使う文字列表現にする */
function jsonSchemaDefinitionOfColumns(
  columns: readonly JsonColumnDefinition[],
  payload: string,
  shredded: readonly string[],
): string {
  return JSON.stringify(jsonSchemaDefinitionPartsOf(columns, payload, shredded));
}

/**
 * JsonSchema から、JSON テーブルのスキーマの照合に使う文字列表現にする
 *
 * 高レベル API が持つスキーマと、ワーカーが受け取る `createJsonTable` の依頼が、
 * 同じ文字列表現になるようにする。partition spec は含めない。
 */
export function jsonTableSchemaDefinitionOf(schema: JsonSchema): string {
  const columns = jsonColumnsOf(schema);
  return jsonSchemaDefinitionOfColumns(
    columns,
    schema.payload,
    jsonShreddedKeysOf(schema, columns),
  );
}

/**
 * テーブル種別とスキーマの照合に使う値。カラムの順序も定義の一部である
 *
 * partition spec は含めない。field ID は新規登録ではまだ決まっていないため、
 * 定義には含めず、カタログにあるときだけエンジンの ID と直接照合する。
 */
function tableSchemaDefinitionPartsOf(
  request: Omit<CreateTableRequest, "id"> | Omit<CreateJsonTableRequest, "id">,
): Readonly<Record<string, unknown>> {
  return request.type === "createTable"
    ? { type: request.type, fields: request.fields }
    : jsonSchemaDefinitionPartsOf(request.columns, request.payload, request.shredded);
}

/** テーブル種別とスキーマの照合に使う文字列表現。partition spec は含めない */
export function tableSchemaDefinitionOf(
  request: Omit<CreateTableRequest, "id"> | Omit<CreateJsonTableRequest, "id">,
): string {
  return JSON.stringify(tableSchemaDefinitionPartsOf(request));
}

/** テーブル種別とスキーマ、partition spec の照合に使う文字列表現 */
export function tableDefinitionOf(
  request: Omit<CreateTableRequest, "id"> | Omit<CreateJsonTableRequest, "id">,
): string {
  return JSON.stringify({
    ...tableSchemaDefinitionPartsOf(request),
    // 省略は既定の時間 transform を明示したのと同じ扱いにする。Iceberg のストアと
    // 生のストアが同じテーブルを登録しても、定義が食い違わないようにするためである
    partition: request.partition ?? [{ transform: "hour" }],
  });
}

/**
 * スキーマが、既存のカラムを変えずに末尾へ追加する形になっているかどうかを返す
 *
 * 追加するカラムに既定値が必要かどうかは、呼び出し側が確かめる。
 */
export function fieldsExtend(
  current: readonly FieldDefinition[],
  next: readonly FieldDefinition[],
): boolean {
  return (
    next.length > current.length &&
    current.every((field, index) => {
      const other = next[index];
      return (
        other !== undefined &&
        field.name === other.name &&
        field.type === other.type &&
        field.nullable === other.nullable
      );
    })
  );
}

/**
 * 末尾へ追加するカラムのうち、既定値の無いものの名前を返す
 *
 * `current` から `next` へ末尾へのカラム追加で広げるとき、NULL を許容しないカラムには
 * 既存の行を埋める既定値が要る。`current` の長さより後ろのカラムだけを対象にする。
 * 既定値があるかどうかは呼び出し側が判定する。
 */
export function missingDefaultsOf(
  current: readonly FieldDefinition[],
  next: readonly FieldDefinition[],
  hasDefault: (name: string) => boolean,
): string[] {
  const missing: string[] = [];
  for (const field of next.slice(current.length)) {
    if (!field.nullable && !hasDefault(field.name)) {
      missing.push(field.name);
    }
  }
  return missing;
}

/** 同名のテーブルが異なる定義で登録されている */
export function tableDefinitionConflict(name: string): Error {
  return new Error(`table is already open with a different definition: name=${name}`);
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

/**
 * 入力を残したまま、小さなセグメントをまとめて書き直す依頼
 *
 * カタログを新しいスナップショットへ切り替えた後に、finalize で元のセグメントを削除する。
 */
export interface RewriteRequest {
  readonly type: "rewrite";
  readonly id: number;
  /** 対象にするテーブルの名前。省略した場合はすべてのテーブルを対象にする */
  readonly tables?: readonly string[];
  /** 入力パスごとの、先頭行 ID とデータ sequence number。64 bit は文字列 */
  readonly lineage?: Readonly<Record<string, readonly [string, string]>>;
  /** 書き直しを始める最小セグメント数。省略した場合はエンジンの既定値 */
  readonly minSegments?: number;
}

/** 指定したセグメントを、指定したスキーマで書き直す依頼 */
export interface RewriteSegmentsRequest {
  readonly type: "rewriteSegments";
  readonly id: number;
  readonly table: string;
  readonly paths: readonly string[];
  readonly fields: readonly ResolvedFieldDefinition[];
  /** 追加したカラムの既定値。値は文字列にしたものである */
  readonly defaults: Readonly<Record<string, string>>;
  /**
   * 入力パスごとの、先頭行 ID とデータ sequence number。64 bit は文字列
   *
   * 省略した場合は行リネージを引き継がない。まだカタログへ公開していないセグメントは
   * 行 ID を持たないため、書き直すときは省略する。
   */
  readonly lineage?: Readonly<Record<string, readonly [string, string]>>;
}

/** 指定したセグメントを確定済みの一覧から外す依頼 */
export interface RemoveSealedRequest {
  readonly type: "removeSealed";
  readonly id: number;
  readonly paths: readonly string[];
}

/** メンテナンスで使う時計を得る依頼 */
export interface MaintenanceClockRequest {
  readonly type: "maintenanceClock";
  readonly id: number;
}

/**
 * 指定したセグメントを一覧から外し、削除する依頼
 *
 * 一覧から外すのは、読み取り中の一覧があるかどうかによらない。削除は、読み取り中の
 * 一覧がなければ行う。
 */
export interface ReclaimFilesRequest {
  readonly type: "reclaimFiles";
  readonly id: number;
  /** 削除する、テーブルのセグメントの相対パス */
  readonly paths: readonly string[];
}

/** 確定済みの一覧に属さないファイルを削除する依頼 */
export interface DeleteFilesRequest {
  readonly type: "deleteFiles";
  readonly id: number;
  /** 削除する、ストアからの相対パス */
  readonly paths: readonly string[];
}

/** rewrite が残した元のセグメントを削除する依頼 */
export interface FinalizeRequest {
  readonly type: "finalize";
  readonly id: number;
  readonly paths: readonly string[];
}

/** 確定済みのセグメントの一覧を得る依頼 */
export interface SnapshotRequest {
  readonly type: "snapshot";
  readonly id: number;
}

/** この接続が取得した一覧にあるファイルを取得する依頼 */
export interface GetFileRequest {
  readonly type: "getFile";
  readonly id: number;
  readonly path: string;
  readonly decrypt: boolean;
}

/**
 * テスト用に時計を進める依頼
 *
 * 公開 API には出さない。E2E テストで、実時間を待たずにパーティションの切り替えと
 * 保持期間によるドロップを確かめるためにだけ使う。
 */
export interface AdvanceClockRequest {
  readonly type: "advanceClock";
  readonly id: number;
  /** 進めるミリ秒 */
  readonly ms: number;
}

/**
 * テスト用に保守用の時計だけを進める依頼
 *
 * 公開 API には出さない。エンジンのティックを起こさず、開いているセグメントを確定させずに、
 * 保持期間と容量の判定だけを進めるために E2E テストで使う。
 */
export interface AdvanceMaintenanceClockRequest {
  readonly type: "advanceMaintenanceClock";
  readonly id: number;
  /** 進めるミリ秒 */
  readonly ms: number;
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
  | InspectTableRequest
  | AlterPartitionRequest
  | PartitionSpecsRequest
  | AppendRequest
  | CreateJsonTableRequest
  | AppendJsonRequest
  | CommitRequest
  | CompactRequest
  | RewriteRequest
  | RewriteSegmentsRequest
  | FinalizeRequest
  | RemoveSealedRequest
  | MaintenanceClockRequest
  | ReclaimFilesRequest
  | DeleteFilesRequest
  | SnapshotRequest
  | GetFileRequest
  | AdvanceClockRequest
  | AdvanceMaintenanceClockRequest
  | CloseRequest;

/** 依頼が成功したときに返す値 */
export type ResultValue =
  | {
      readonly kind: "opened";
      readonly protocolVersion: number;
      readonly startupExpiryCandidates: StartupExpiryCandidates;
      readonly retention: RetentionOptions | undefined;
    }
  | { readonly kind: "snapshot"; readonly segments: readonly SegmentInfo[] }
  | { readonly kind: "file"; readonly file: File }
  | { readonly kind: "compacted"; readonly result: CompactionResult }
  | { readonly kind: "finalized"; readonly removed: number }
  | { readonly kind: "removedSealed"; readonly removed: number }
  | { readonly kind: "maintenanceClock"; readonly clock: MaintenanceClock }
  | { readonly kind: "reclaimed"; readonly paths: readonly string[] }
  | { readonly kind: "alteredPartition"; readonly specId: number }
  | {
      readonly kind: "partitionSpecs";
      readonly specs: readonly (readonly PartitionDefinition[])[];
      readonly currentSpecId: number;
    }
  | { readonly kind: "done" }
  | {
      readonly kind: "registered";
      /** 登録と同じ操作でエンジンが確定した ID。別タブの未公開の変更も含む */
      readonly fieldIds: TableFieldIds;
      /**
       * 起動した実時刻の上で期限切れに見えるパーティションの概要
       *
       * テーブルの登録では、登録したテーブルの分を足した値を返す。
       */
      readonly startupExpiryCandidates: StartupExpiryCandidates;
      /**
       * 共有しているエンジンの既存の登録を、末尾へのカラム追加で広げたかどうか
       *
       * テーブルの登録の応答でだけ返す。このタブの登録もカタログのレコードも無い
       * 初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、ワーカーは
       * エンジンのスキーマを広げ、旧スキーマの未公開セグメントを確定させる。高レベル API
       * は、そのセグメントを commit 時に新しいスキーマで書き直すためにこれを使う。
       */
      readonly extended: boolean;
      /**
       * 共有エンジンでスキーマを広げたときの既定値。広げたことがなければ undefined
       *
       * 別のタブが先に広げてから今回と同じ定義を登録した場合にも返す。NULL を許容する
       * カラムだけを既定値なしで追加した場合も、旧セグメントの書き直しが要るので空の
       * 対応を返す。公開済みかどうかはカタログを持つ側で判断する。
       */
      readonly extensionDefaults: ColumnDefaults | undefined;
    }
  | {
      readonly kind: "inspectedTable";
      /** 登録されているテーブルの種別。登録が無ければ undefined */
      readonly tableType: "createTable" | "createJsonTable" | undefined;
      /** 共有エンジンでスキーマを広げたときの既定値。無ければ undefined */
      readonly extensionDefaults: ColumnDefaults | undefined;
      /** 共有エンジンに登録された現在の field ID。登録が無ければ undefined */
      readonly fieldIds: TableFieldIds | undefined;
    };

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
  readonly code?:
    | "retentionConflict"
    | "schemaMismatch"
    | "partitionSpecMismatch"
    | "tableKindMismatch"
    | "encryption";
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
export interface RetentionDropFailedEvent extends Omit<RetentionDropEvent, "type"> {
  readonly type: "retentionDropFailed";
}

/** ストレージの I/O に失敗したことを知らせる通知 */
export interface StorageErrorEvent {
  readonly type: "storageError";
  /** ブラウザが返したエラーの名前。`QuotaExceededError` などである */
  readonly name: string;
  /** ブラウザが返したエラーのメッセージ */
  readonly message: string;
  /** 対象のパス。特定できない場合は undefined */
  readonly path: string | undefined;
}

/** ワーカーからタブへ送るメッセージ */
export type WorkerResponse =
  | ResultResponse
  | ErrorResponse
  | DroppedEvent
  | RetentionDropEvent
  | RetentionDropFailedEvent
  | StorageErrorEvent;

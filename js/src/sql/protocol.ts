// `Store.query()` と SQL の Worker の間でやり取りするメッセージ。

import type { CatalogColumnStatistics } from "../iceberg/catalog.ts";
import type { QueryResult } from "./types.ts";

/** SQL のスキーマの 1 カラム */
export interface SqlTableColumn {
  readonly name: string;
  readonly type: string;
  readonly nullable: boolean;
  readonly fieldId: number;
}

/** SQL のデータファイル */
export interface SqlDataFile {
  readonly relativePath: string;
  readonly recordCount: string;
  readonly statistics?: CatalogColumnStatistics | undefined;
}

/** SQL の削除ファイル */
export interface SqlDeleteFile {
  readonly puffinRelativePath: string;
  readonly contentOffset: string;
  readonly contentSizeInBytes: string;
  readonly referencedDataFile: string;
  readonly cardinality: string;
}

/** SQL が読むテーブルの情報 */
export interface SqlTableInfo {
  readonly table: string;
  readonly columns: readonly SqlTableColumn[];
  readonly dataFiles: readonly SqlDataFile[];
  readonly deleteFiles: readonly SqlDeleteFile[];
}

/** SQL の読み取りの上限 */
export interface SqlLimits {
  readonly maxRows: number;
  readonly maxBytes: number;
  readonly maxPageBytes: number;
}

/** メインスレッドから Worker へ送る、リクエストの種類 */
export type SqlWorkerRequestPayload =
  | { readonly type: "needTable"; readonly table: string }
  | {
      readonly type: "needFile";
      readonly table: string;
      readonly kind: "data" | "puffin";
      readonly path: string;
    };

/** メインスレッドから Worker へ送るリクエスト */
export type SqlWorkerRequest = SqlWorkerRequestPayload & { readonly id: number };

/** メインスレッドから Worker へ送るメッセージ */
export type SqlMainMessage =
  | {
      readonly type: "query";
      readonly wasmUrl: string;
      readonly sql: string;
      readonly limits: SqlLimits;
      /** クエリで使う現在時刻。エポックからのミリ秒 */
      readonly nowMs: number;
    }
  | { readonly type: "table"; readonly id: number; readonly table: SqlTableInfo }
  | { readonly type: "file"; readonly id: number; readonly bytes: ArrayBuffer }
  | { readonly type: "requestError"; readonly id: number; readonly message: string };

/** Worker からメインスレッドへ送るメッセージ */
export type SqlWorkerMessage =
  | SqlWorkerRequest
  | { readonly type: "result"; readonly result: QueryResult }
  | { readonly type: "error"; readonly message: string };

// @shiguredo/ake の公開 API。
//
// 追記専用のテーブルへ観測データを溜め、OPFS 上の Parquet ファイルとして保存する。
// 保存したデータの検索や集計は行わない。DuckDB-Wasm などの外部のクエリエンジンを使う。

export { Store, isStoreRetentionConflictError } from "./store.ts";
export type { TableOptions } from "./store.ts";
export type {
  DroppedRows,
  RetentionDrop,
  RetentionDropFailed,
  SegmentInfo,
  Snapshot,
  StoreOptions,
} from "./store.ts";
export type { StorageStatus } from "./persistence.ts";
export { Table } from "./table.ts";
export { JsonTable } from "./json.ts";
export type { JsonColumn, JsonColumnType, JsonSchema } from "./json.ts";
export type { BatchOf, ColumnType, RowOf, Schema } from "./schema.ts";
export type { CompactionResult, Compression, StartupDrops } from "./wasm.ts";

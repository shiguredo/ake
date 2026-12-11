// @shiguredo/ake の公開 API。
//
// Ake は、OPFS に Parquet のデータファイルを、IndexedDB に Iceberg のメタデータと
// カタログを保存する、ブラウザ向けの Apache Iceberg 対応ストレージエンジンである。
//
// 低レベル API は `@shiguredo/ake/api` にある。通常は、このエントリの Store を使う。

export {
  IcebergStore as Store,
  SchemaMismatchError,
  IcebergSnapshotAtNotFoundError,
  IcebergSnapshotOpenError,
  IcebergSnapshotVersionNotFoundError,
  UnsupportedReadError,
  UnpublishedSegmentsError,
} from "./iceberg/store.ts";
export { UnsupportedIcebergFormatError } from "./iceberg/encode.ts";
export type { IcebergSnapshot, IcebergStoreOptions as StoreOptions } from "./iceberg/store.ts";
export type { FilterScalar, IcebergFilter } from "./iceberg/filter.ts";
export type { IcebergCatalogDeleteFile, IcebergCatalogRecord } from "./iceberg/catalog.ts";
export type { DroppedRows, SegmentInfo, Snapshot, StorageFailure } from "./store.ts";
export type { StorageStatus } from "./persistence.ts";
export type { RetentionOptions } from "./retention.ts";
export { isStoreRetentionConflictError } from "./store.ts";
export { Table } from "./table.ts";
export { JsonTable } from "./json.ts";
export type { JsonColumn, JsonColumnType, JsonSchema } from "./json.ts";
export type { BatchOf, ColumnType, RowOf, Schema } from "./schema.ts";
export type { CompactionResult, StartupExpiryCandidates } from "./wasm.ts";

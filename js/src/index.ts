// @shiguredo/ake の公開 API。
//
// Ake は、OPFS に Parquet のデータファイルを、IndexedDB に Iceberg のメタデータと
// カタログを保存する、ブラウザ向けの Apache Iceberg 対応ストレージエンジンである。
//
// 低レベル API は `@shiguredo/ake/api` にある。通常は、このエントリの Store を使う。

export { IcebergStore as Store } from "./iceberg/store.ts";
export {
  PartitionSpecMismatchError,
  RetentionShorterThanPartitionUnitError,
  SchemaMismatchError,
  SnapshotOpenError,
  TableKindMismatchError,
  UnpublishedSegmentsError,
} from "./iceberg/errors.ts";
export { StoreEncryptionError } from "./encryption/errors.ts";
export { UnsupportedFormatError } from "./iceberg/encode.ts";
export type { RetentionOptions } from "./iceberg/retention.ts";
export type {
  CatalogSnapshot,
  CompactionOptions,
  IcebergStoreOptions as StoreOptions,
  UnsupportedOptions,
} from "./iceberg/store.ts";
export type {
  PartitionDefinition,
  PartitionInput,
  PartitionSpec,
  PartitionTransform,
} from "./partition.ts";
export type { FilterScalar, ReadFilter } from "./iceberg/filter.ts";
export type { CatalogDeleteFile, CatalogRecord } from "./iceberg/catalog.ts";
export type { DroppedRows, SegmentInfo, Snapshot, StorageFailure } from "./store.ts";
export type { StorageStatus } from "./persistence.ts";
export { isStoreRetentionConflictError } from "./store.ts";
export { Table } from "./table.ts";
export { JsonTable } from "./json.ts";
export type { JsonColumn, JsonColumnType, JsonSchema } from "./json.ts";
export type { BatchOf, ColumnType, RowOf, Schema } from "./schema.ts";
export type { CompactionResult, StartupExpiryCandidates } from "./wasm.ts";

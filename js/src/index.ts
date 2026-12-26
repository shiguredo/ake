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
  UnsupportedFormatError,
  UnpublishedSegmentsError,
} from "./iceberg/errors.ts";
export { StoreEncryptionError } from "./encryption/errors.ts";
export type { RetentionOptions, TableRetentionOptions } from "./iceberg/retention.ts";
export type {
  CatalogSnapshot,
  CompactionOptions,
  IcebergStoreOptions as StoreOptions,
  StorePushOptions,
  StorePushStateOptions,
  UnsupportedOptions,
} from "./iceberg/store.ts";
export { PushStateResetRequiredError } from "./remote/push_errors.ts";
export { IcebergRestCatalogError } from "./remote/iceberg_rest_catalog.ts";
export { IcebergRestProtocolError } from "./remote/iceberg_rest_types.ts";
export { S3ClientError } from "./remote/s3.ts";
export { bearerAuth, sigV4Auth } from "./remote/auth.ts";
export type { AuthRequest, RequestAuth, SigV4AuthOptions } from "./remote/auth.ts";
export type { IcebergRestCatalogClientOptions } from "./remote/iceberg_rest_catalog.ts";
export type { ConflictRetryOptions, PushTableResult as StorePushResult } from "./remote/push.ts";
export type {
  S3Addressing,
  S3Credentials,
  S3CredentialsProvider,
  S3ObjectClientOptions,
} from "./remote/s3.ts";
export type { SigV4Credentials } from "./remote/sig_v4.ts";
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
export type {
  QueryColumn,
  QueryColumnType,
  QueryColumnValues,
  QueryOptions,
  QueryResult,
} from "./sql/types.ts";
export type { CompactionResult, StartupExpiryCandidates } from "./wasm.ts";

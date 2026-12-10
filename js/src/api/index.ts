// 低レベル API。
//
// エンジンの設定、Hive 形式のパーティション、I/O を細かく制御したい利用者向けである。
// ストアを開かない Parquet の読み取りも、この低レベル API に含む。
// 通常の利用者は高レベルの `@shiguredo/ake` を使う。

import defaultWasmUrl from "../wasm/ake_wasm_bg.wasm?url";

export { AkeEngine, initWasm } from "../wasm.ts";
export type {
  Action,
  AppendJsonResult,
  AppendStatus,
  CompactionResult,
  Compression,
  EngineOptions,
  FileEntry,
  Notification,
  RejectedJson,
  SegmentInfo,
  StartupExpiryCandidates,
  WireColumnData,
} from "../wasm.ts";
export { EngineRunner } from "../engine.ts";
export type { EngineListener, EngineStartResult } from "../engine.ts";
export { OpfsStorage } from "../storage/opfs.ts";
export type { StorageBackend } from "../storage/backend.ts";
export type { RetentionOptions } from "../retention.ts";
export type { ColumnData, FieldDefinition, Schema, ValueType } from "../schema.ts";
export type { JsonColumnDefinition } from "../json-types.ts";
export {
  IcebergCatalog,
  IcebergStore,
  buildIcebergJsonTable,
  buildIcebergTable,
  exportIceberg,
  openCatalog,
  segmentRelativePathOf,
  toCatalogRecord,
  writeIcebergTable,
} from "../iceberg/index.ts";
export type {
  BuildIcebergJsonOptions,
  BuildIcebergOptions,
  CatalogDataFile,
  CatalogRecord,
  IcebergDataFile,
  IcebergExport,
  IcebergStoreOptions,
  IcebergTableData,
} from "../iceberg/index.ts";

// `./parquet.ts` の公開項目と一致させる。増減した場合はこの一覧も更新する
export {
  ParquetReadError,
  isInvalidParquetError,
  isTooLargeParquetError,
  isUnknownParquetColumnError,
  isUnsupportedParquetColumnError,
  isUnsupportedParquetError,
  numRows,
  readParquetColumns,
  readParquetFooter,
  timestampToDate,
} from "./parquet.ts";
export type {
  ParquetColumnData,
  ParquetColumnInfo,
  ParquetColumnType,
  ParquetColumnValues,
  ParquetErrorKind,
  ParquetFooter,
  ParquetReadableColumnInfo,
  ParquetReadableColumnType,
  ParquetReadResult,
  ParquetSource,
  ReadParquetOptions,
} from "./parquet.ts";

/** 配布物に含まれる Wasm の URL */
export const wasmUrl: string = defaultWasmUrl;

/**
 * 配布物の Wasm を読み込む
 *
 * ブラウザの場合は、`wasmUrl` をそのまま使える。別の場所から読み込む場合は `url` を指定する。
 */
export async function loadWasm(url: string = wasmUrl): Promise<Uint8Array<ArrayBuffer>> {
  const response = await fetch(url);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${url}, status=${response.status}`);
  }
  return new Uint8Array(await response.arrayBuffer());
}

// 低レベル API のストア。Iceberg のカタログを使わず、OPFS のセグメントを直接扱う
export * from "../store.ts";

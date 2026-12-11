// Iceberg の metadata とカタログを扱う。
//
// 確定済みのセグメント一覧から Iceberg の metadata を組み立て、必要なら OPFS へ
// 書き出す。IndexedDB をカタログとして使う実装もここに含む。

export { IcebergCatalog, openCatalog, toCatalogRecord } from "./catalog.ts";
export { CompactionWithDeletionVectorsError, IcebergStore, UnsupportedReadError } from "./store.ts";
export type { IcebergStoreOptions } from "./store.ts";
export type { CatalogDataFile, CatalogRecord } from "./catalog.ts";
export {
  buildIcebergJsonTable,
  buildIcebergTable,
  exportIceberg,
  writeIcebergTable,
} from "./export.ts";
export type {
  BuildIcebergOptions,
  IcebergDataFile,
  IcebergExport,
  IcebergTableData,
  BuildIcebergJsonOptions,
} from "./export.ts";

export { segmentRelativePathOf } from "./export.ts";

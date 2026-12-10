// Iceberg の metadata を組み立てる実験用の実装。
//
// 公開 API には含めない。Iceberg の metadata を ake の書き込み経路から切り離し、
// 確定済みのセグメント一覧から後付けで作れることを確かめるためのものである。

export { buildIcebergTable, exportIceberg, writeIcebergTable } from "./export.ts";
export type {
  BuildIcebergOptions,
  IcebergDataFile,
  IcebergExport,
  IcebergTableData,
} from "./export.ts";

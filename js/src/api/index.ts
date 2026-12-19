// 低レベル API。
//
// 公開するのは、Iceberg の可視性やカタログを変えないものだけである。
//
// - ストアを開かずに、確定済みの Parquet を読む API
// - スナップショットから Iceberg のメタデータを組み立て、書き出す API
//
// エンジン、OPFS、IndexedDB のカタログを直接操作する API は、IcebergStore の可視性、
// リテンション、コンパクションの前提を壊し得るため、パッケージの公開面には出さない。
// 通常の読み書きは `@shiguredo/ake` の Store を使う。

import defaultWasmUrl from "../wasm/ake_wasm_bg.wasm?url";

export { initWasm } from "../wasm.ts";

export {
  buildIcebergJsonTable,
  buildIcebergTable,
  exportIceberg,
  writeIcebergTable,
} from "../iceberg/export.ts";
export type {
  BuildIcebergJsonOptions,
  BuildIcebergOptions,
  IcebergDataFile,
  IcebergExport,
  IcebergTableData,
} from "../iceberg/export.ts";
export { SchemaMismatchError, UnsupportedFormatError } from "../iceberg/errors.ts";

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
  readParquetVariants,
  timestampToDate,
} from "./parquet.ts";

/** 配布物に含まれる Wasm の URL */
export const wasmUrl: string = defaultWasmUrl;

/**
 * 配布物の Wasm を読み込む
 *
 * Node.js など `fetch` が `file://` を読めない環境では、`wasmUrl` をパスに変換して
 * 自分で読み、`initWasm` に渡す。
 */
export async function loadWasm(url: string = wasmUrl): Promise<Uint8Array<ArrayBuffer>> {
  const response = await fetch(url);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${url}, status=${response.status}`);
  }
  return new Uint8Array(await response.arrayBuffer());
}
export type {
  ParquetColumnData,
  ParquetColumnInfo,
  ParquetColumnStatistics,
  ParquetColumnType,
  ParquetColumnValues,
  ParquetErrorKind,
  ParquetFooter,
  ParquetReadableColumnInfo,
  ParquetReadableColumnType,
  ParquetReadResult,
  ParquetSource,
  ParquetShreddedColumnType,
  ParquetVariantColumnData,
  ParquetVariantShreddedField,
  ParquetVariantReadResult,
  ReadParquetOptions,
} from "./parquet.ts";

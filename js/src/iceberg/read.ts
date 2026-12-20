// カタログの可視性と削除ベクターを反映して、テーブルの行を読む。
//
// 削除ベクターはデータファイル内の行位置を記録する。Parquet をファイル単位でそのまま
// 読むと削除済みの行が見えてしまうため、行を組み立てる時点で位置を除外する。

import { readParquetColumns, readParquetVariants } from "../api/parquet.ts";
import type { ResolvedFieldDefinition } from "../schema.ts";
import type { Snapshot, SegmentInfo } from "../store.ts";
import { fromCatalogStatistics } from "./catalog.ts";
import type { IcebergCatalogDataFile, CatalogDeleteFile } from "./catalog.ts";
import { matchesFilter, mayMatchStatistics, normalizeFilter, validateFilter } from "./filter.ts";
import type { ReadFilter } from "./filter.ts";
import { readDeletionPositions } from "./positions.ts";
import { rowAt } from "./rows.ts";

/** テーブルの行を読む入力 */
export interface ReadTableInput {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** 現在のカタログが参照するセグメント */
  readonly segments: readonly SegmentInfo[];
  /** セグメントのファイルを取得する */
  readonly getFile: Snapshot["getFile"];
  /** 現在のカタログが参照するデータファイル */
  readonly dataFiles: readonly IcebergCatalogDataFile[];
  /** 現在のカタログが参照する削除ファイル */
  readonly deleteFiles: readonly CatalogDeleteFile[];
  /** ユーザーのカラム定義 */
  readonly fields: readonly ResolvedFieldDefinition[];
  /** 行のフィルタ。統計で一致しないと分かったファイルは読まない */
  readonly where?: ReadFilter | undefined;
}

/** データファイル 1 つ分の削除位置を読む。削除ベクターが無ければ空を返す */
async function deletedPositionsOf(
  directory: string,
  deleteFiles: readonly CatalogDeleteFile[],
  relativePath: string,
  cache: Map<string, Uint8Array>,
): Promise<ReadonlySet<string>> {
  if (deleteFiles.length === 0) {
    return new Set<string>();
  }
  const positions = await readDeletionPositions(directory, deleteFiles, cache);
  return positions.get(relativePath) ?? new Set<string>();
}

/** 1 つのデータファイルを読み、削除済みの位置を除いた行を返す */
async function readDataFile(
  input: ReadTableInput,
  dataFile: IcebergCatalogDataFile,
  deleted: ReadonlySet<string>,
): Promise<readonly Readonly<Record<string, unknown>>[]> {
  const segment = input.segments.find(
    (candidate) => candidate.table === input.table && candidate.path === dataFile.relativePath,
  );
  if (segment === undefined) {
    throw new Error(`data file is missing from the snapshot: path=${dataFile.relativePath}`);
  }
  const file = await input.getFile(segment);
  const result = await readParquetColumns(file, {
    columns: input.fields.map((field) => field.name),
  });
  if (result.truncated) {
    throw new Error(`too many rows to read: path=${dataFile.relativePath}`);
  }
  const columns = new Map(result.columns.map((column) => [column.name, column]));
  const rows: Readonly<Record<string, unknown>>[] = [];
  for (let position = 0; position < result.numRows; position += 1) {
    if (!deleted.has(String(position))) {
      rows.push(rowAt(columns, input.fields, position));
    }
  }
  return rows;
}

/** カタログが参照するデータファイルを、削除ベクターを適用して読む */
export async function readTableRows(
  input: ReadTableInput,
): Promise<readonly Readonly<Record<string, unknown>>[]> {
  const rows: Readonly<Record<string, unknown>>[] = [];
  for await (const row of iterateTableRows(input)) {
    rows.push(row);
  }
  return rows;
}

/**
 * カタログが参照するデータファイルを、1 ファイルずつ読む
 *
 * すべての行をメモリに載せない。ファイルの境界で待つため、読み取り中にファイルが
 * 削除されても、次に読むファイルから取り直せる。
 */
export async function* iterateTableRows(
  input: ReadTableInput,
): AsyncGenerator<Readonly<Record<string, unknown>>> {
  if (input.where !== undefined) {
    // 統計の有無や `and` の枝刈りに左右されず、不正なフィルタは読み取りの前に拒否する
    validateFilter(input.fields, input.where);
  }
  // float32 のカラムは値を 32 bit に丸めて比べる。統計の判定と行の判定で同じ値を使う
  const where = input.where === undefined ? undefined : normalizeFilter(input.fields, input.where);
  // 複数のデータファイルが同じ Puffin を参照しても、反復の間は 1 回だけ読む
  const puffinCache = new Map<string, Uint8Array>();
  for (const dataFile of input.dataFiles) {
    // 統計から一致する行がないと分かるファイルは読まない
    const statistics =
      dataFile.statistics === undefined ? undefined : fromCatalogStatistics(dataFile.statistics);
    const mayMatch = where === undefined || mayMatchStatistics(statistics, input.fields, where);
    if (mayMatch) {
      // 刈り込んだファイルの Puffin は読まない。削除ベクターはファイルごとに読む
      const deleteFiles = input.deleteFiles.filter(
        (file) => file.referencedDataFile === dataFile.relativePath,
      );
      const deleted = await deletedPositionsOf(
        input.directory,
        deleteFiles,
        dataFile.relativePath,
        puffinCache,
      );
      const fileRows = await readDataFile(input, dataFile, deleted);
      for (const row of fileRows) {
        if (where === undefined || matchesFilter(row, where)) {
          yield row;
        }
      }
    }
  }
}

/** JSON テーブルの行を読む入力 */
export interface ReadJsonTableInput {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** 現在のカタログが参照するセグメント */
  readonly segments: readonly SegmentInfo[];
  /** セグメントのファイルを取得する */
  readonly getFile: Snapshot["getFile"];
  /** 現在のカタログが参照するデータファイル */
  readonly dataFiles: readonly IcebergCatalogDataFile[];
  /** 現在のカタログが参照する削除ファイル */
  readonly deleteFiles: readonly CatalogDeleteFile[];
  /** payload のカラム名 */
  readonly payload: string;
}

/**
 * JSON テーブルの行を、payload の JSON の値として読む
 *
 * 行の順序は、データファイルの順序と、ファイル内の行の位置の順序に従う。
 * 削除ベクターに記録された位置の行は除く。
 */
export async function readJsonTableRows(
  input: ReadJsonTableInput,
): Promise<readonly Readonly<Record<string, unknown>>[]> {
  const rows: Readonly<Record<string, unknown>>[] = [];
  for await (const row of iterateJsonTableRows(input)) {
    rows.push(row);
  }
  return rows;
}

/**
 * JSON テーブルの行を、1 ファイルずつ読む
 *
 * 行の順序と削除ベクターの適用は [`readJsonTableRows`] と同じである。
 */
export async function* iterateJsonTableRows(
  input: ReadJsonTableInput,
): AsyncGenerator<Readonly<Record<string, unknown>>> {
  const puffinCache = new Map<string, Uint8Array>();
  for (const dataFile of input.dataFiles) {
    const segment = input.segments.find(
      (candidate) => candidate.table === input.table && candidate.path === dataFile.relativePath,
    );
    if (segment === undefined) {
      throw new Error(`data file is missing from the snapshot: path=${dataFile.relativePath}`);
    }
    const file = await input.getFile(segment);
    const result = await readParquetVariants(file, { columns: [input.payload] });
    if (result.truncated) {
      throw new Error(`too many rows to read: path=${dataFile.relativePath}`);
    }
    const [column] = result.columns;
    const values = column?.values ?? [];
    const validity = column?.validity;
    const deleteFiles = input.deleteFiles.filter(
      (deleteFile) => deleteFile.referencedDataFile === dataFile.relativePath,
    );
    const deleted = await deletedPositionsOf(
      input.directory,
      deleteFiles,
      dataFile.relativePath,
      puffinCache,
    );
    for (let position = 0; position < values.length; position += 1) {
      if (!deleted.has(String(position))) {
        if (validity !== undefined && validity[position] === 0) {
          // VARIANT の NULL は JSON の null とは別物であり、payload として読む値を持たない
          throw new Error(
            `json payload is NULL: table=${input.table}, path=${dataFile.relativePath}, position=${position}`,
          );
        }
        const text = values[position];
        if (text === undefined) {
          throw new Error(
            `json payload is missing: path=${dataFile.relativePath}, position=${position}`,
          );
        }
        const parsed: unknown = JSON.parse(text);
        if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
          throw new Error(
            `json payload is not an object: table=${input.table}, path=${dataFile.relativePath}, position=${position}`,
          );
        }
        yield Object.fromEntries(Object.entries(parsed));
      }
    }
  }
}

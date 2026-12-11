// カタログの可視性と削除ベクターを反映して、テーブルの行を読む。
//
// 削除ベクターはデータファイル内の行位置を記録する。Parquet をファイル単位でそのまま
// 読むと削除済みの行が見えてしまうため、行を組み立てる時点で位置を除外する。

import { readParquetColumns } from "../api/parquet.ts";
import type { FieldDefinition } from "../schema.ts";
import type { Snapshot, SegmentInfo } from "../store.ts";
import type { CatalogDataFile, CatalogDeleteFile } from "./catalog.ts";
import { segmentRelativePathOf } from "./export.ts";
import { rowAt } from "./rows.ts";

/** テーブルの行を読む入力 */
export interface ReadTableInput {
  /** テーブルの名前 */
  readonly table: string;
  /** 現在のカタログが参照するセグメント */
  readonly segments: readonly SegmentInfo[];
  /** セグメントのファイルを取得する */
  readonly getFile: Snapshot["getFile"];
  /** 現在のカタログが参照するデータファイル */
  readonly dataFiles: readonly CatalogDataFile[];
  /** 現在のカタログが参照する削除ファイル */
  readonly deleteFiles: readonly CatalogDeleteFile[];
  /** ユーザーのカラム定義 */
  readonly fields: readonly FieldDefinition[];
}

/** データファイルの相対パスごとの、削除済みの行位置 */
function deletedPositionsOf(
  deleteFiles: readonly CatalogDeleteFile[],
): Map<string, ReadonlySet<string>> {
  const positions = new Map<string, Set<string>>();
  for (const file of deleteFiles) {
    let target = positions.get(file.referencedDataFile);
    if (target === undefined) {
      target = new Set<string>();
      positions.set(file.referencedDataFile, target);
    }
    for (const position of file.deletedPositions) {
      target.add(position);
    }
  }
  return positions;
}

/** 1 つのデータファイルを読み、削除済みの位置を除いた行を返す */
async function readDataFile(
  input: ReadTableInput,
  dataFile: CatalogDataFile,
  deleted: ReadonlySet<string>,
): Promise<readonly Readonly<Record<string, unknown>>[]> {
  const segment = input.segments.find(
    (candidate) =>
      candidate.table === input.table && segmentRelativePathOf(candidate) === dataFile.relativePath,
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
  const deletedByFile = deletedPositionsOf(input.deleteFiles);
  const rows: Readonly<Record<string, unknown>>[] = [];
  for (const dataFile of input.dataFiles) {
    const deleted = deletedByFile.get(dataFile.relativePath) ?? new Set<string>();
    const fileRows = await readDataFile(input, dataFile, deleted);
    for (const row of fileRows) {
      rows.push(row);
    }
  }
  return rows;
}

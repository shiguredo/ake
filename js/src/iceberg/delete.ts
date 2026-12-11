// 述語に一致する行を探し、Iceberg v3 の削除ベクターを書き出す。

import { readParquetColumns } from "../api/parquet.ts";
import type { ParquetColumnData } from "../api/parquet.ts";
import type { FieldDefinition } from "../schema.ts";
import { parseSealedSegmentPath } from "../segment-path.ts";
import type { Snapshot, SegmentInfo } from "../store.ts";
import type { CatalogDataFile, CatalogDeleteFile } from "./catalog.ts";
import { writeIcebergFile } from "./export.ts";
import { buildPuffinDeletionVectors } from "./puffin.ts";

/** 行の削除を調べる入力 */
export interface DeletionScanInput {
  /** テーブルの確定済みセグメント */
  readonly segments: readonly SegmentInfo[];
  /** セグメントのファイルを取得する */
  readonly getFile: Snapshot["getFile"];
  /** 現在のカタログにあるデータファイル */
  readonly dataFiles: readonly CatalogDataFile[];
  /** ユーザーのカラム定義 */
  readonly fields: readonly FieldDefinition[];
  /** すでに削除済みの位置。キーはデータファイルの相対パス */
  readonly existing: ReadonlyMap<string, ReadonlySet<string>>;
  /** 削除する行を選ぶ述語 */
  readonly predicate: (row: Readonly<Record<string, unknown>>) => boolean;
}

/** 行の削除を調べた結果 */
export interface DeletionScan {
  /** データファイルごとの削除位置。変更のあったファイルだけを含む */
  readonly affected: ReadonlyMap<string, ReadonlySet<string>>;
  /** 新しく削除する行数 */
  readonly newlyDeleted: number;
}

/** Parquet のカラムから、指定した位置の値を取り出す */
function columnValueAt(column: ParquetColumnData | undefined, position: number): unknown {
  if (column === undefined) {
    return undefined;
  }
  if (column.validity !== undefined && column.validity[position] === 0) {
    return undefined;
  }
  switch (column.type) {
    case "boolean": {
      return column.values[position] !== 0;
    }
    case "int32":
    case "float32":
    case "float64":
    case "string": {
      return column.values[position];
    }
    case "int64":
    case "timestamp":
    case "binary": {
      return column.values[position];
    }
    default: {
      return undefined;
    }
  }
}

/** Parquet の行を、ユーザーのカラム名を持つオブジェクトにする */
function rowAt(
  columns: ReadonlyMap<string, ParquetColumnData>,
  fields: readonly FieldDefinition[],
  position: number,
): Record<string, unknown> {
  const row: Record<string, unknown> = {};
  for (const field of fields) {
    row[field.name] = columnValueAt(columns.get(field.name), position);
  }
  return row;
}

/** データファイル 1 つを読み、述語に一致する新しい位置を返す */
async function scanDataFile(
  input: DeletionScanInput,
  dataFile: CatalogDataFile,
): Promise<{ readonly positions: Set<string>; readonly newlyDeleted: number }> {
  const segment = input.segments.find((candidate) => candidate.path === dataFile.relativePath);
  if (segment === undefined) {
    throw new Error(`data file is missing from the snapshot: path=${dataFile.relativePath}`);
  }
  const handle = await input.getFile(segment);
  const result = await readParquetColumns(handle, {
    columns: input.fields.map((field) => field.name),
  });
  if (result.truncated) {
    throw new Error(`too many rows to delete: path=${dataFile.relativePath}`);
  }
  const columns = new Map(result.columns.map((column) => [column.name, column]));
  const positions = new Set(input.existing.get(dataFile.relativePath) ?? new Set<string>());
  const before = positions.size;
  for (let position = 0; position < result.numRows; position += 1) {
    if (input.predicate(rowAt(columns, input.fields, position))) {
      positions.add(String(position));
    }
  }
  return { positions, newlyDeleted: positions.size - before };
}

/** 述語に一致する行の位置を、データファイルごとに集める */
export async function scanForDeletions(input: DeletionScanInput): Promise<DeletionScan> {
  const affected = new Map<string, Set<string>>();
  let newlyDeleted = 0;
  for (const dataFile of input.dataFiles) {
    const { positions, newlyDeleted: added } = await scanDataFile(input, dataFile);
    newlyDeleted += added;
    if (positions.size > 0) {
      affected.set(dataFile.relativePath, positions);
    }
  }
  return { affected, newlyDeleted };
}

/** 位置を `bigint` の昇順で比べる */
function comparePositions(left: bigint, right: bigint): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

/** Puffin と削除 manifest 用のカタログ情報を書き出す */
export async function writeDeletionVectors(input: {
  readonly directory: string;
  readonly table: string;
  readonly version: number;
  readonly affected: ReadonlyMap<string, ReadonlySet<string>>;
  readonly dataFiles: readonly CatalogDataFile[];
}): Promise<{
  readonly puffinRelativePath: string;
  readonly deleteFiles: readonly CatalogDeleteFile[];
}> {
  const dataFilesByRelativePath = new Map(input.dataFiles.map((file) => [file.relativePath, file]));
  const vectors = [...input.affected].map(([relativePath, positions]) => ({
    referencedDataFile: `opfs://${input.directory}/${relativePath}`,
    positions: [...positions].map(BigInt).toSorted(comparePositions),
  }));
  const puffin = await buildPuffinDeletionVectors(vectors);
  const puffinRelativePath = `tables/${input.table}/metadata/dv-${input.version}-${crypto.randomUUID()}.puffin`;
  await writeIcebergFile(input.directory, puffinRelativePath, puffin.bytes);
  const prefix = `opfs://${input.directory}/`;
  const deleteFiles: CatalogDeleteFile[] = [];
  for (const blob of puffin.blobs) {
    if (!blob.referencedDataFile.startsWith(prefix)) {
      throw new Error(`invalid deletion vector data file: path=${blob.referencedDataFile}`);
    }
    const relativePath = blob.referencedDataFile.slice(prefix.length);
    const dataFile = dataFilesByRelativePath.get(relativePath);
    if (dataFile === undefined) {
      throw new Error(`deletion vector data file is unknown: path=${relativePath}`);
    }
    const parsed = parseSealedSegmentPath(relativePath);
    if (parsed === undefined) {
      throw new Error(`invalid deletion vector data file: path=${relativePath}`);
    }
    if (parsed.partitionStartMs > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error(`deletion vector partition is too large: path=${relativePath}`);
    }
    const positions = input.affected.get(relativePath);
    if (positions === undefined) {
      throw new Error(`deletion vector positions are missing: path=${relativePath}`);
    }
    deleteFiles.push({
      puffinRelativePath,
      puffinSizeInBytes: String(puffin.bytes.byteLength),
      referencedDataFile: relativePath,
      contentOffset: String(blob.offset),
      contentSizeInBytes: String(blob.length),
      cardinality: String(blob.cardinality),
      partitionStartMs: Number(parsed.partitionStartMs),
      deletedPositions: [...positions].map(BigInt).toSorted(comparePositions).map(String),
      addedSnapshotId: input.version,
      dataSequenceNumber: input.version,
    });
  }
  return { puffinRelativePath, deleteFiles };
}

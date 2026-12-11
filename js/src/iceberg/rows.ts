// Parquet のカラムから、行を組み立てる。
//
// 削除ベクターの位置はデータファイル内の行位置である。削除の探索と、削除を反映した
// 読み取りの両方で、同じ方法で行を組み立てる必要がある。

import type { ParquetColumnData } from "../api/parquet.ts";
import type { FieldDefinition } from "../schema.ts";

/** Parquet のカラムから、指定した位置の値を取り出す */
export function columnValueAt(column: ParquetColumnData | undefined, position: number): unknown {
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
export function rowAt(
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

// Parquet のカラムから、行を組み立てる。
//
// 削除ベクターの位置はデータファイル内の行位置である。削除の探索と、削除を反映した
// 読み取りの両方で、同じ方法で行を組み立てる必要がある。

import type { ParquetColumnData } from "../api/parquet.ts";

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
    case "time":
    case "binary": {
      return column.values[position];
    }
    case "date": {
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
  fields: readonly { readonly name: string }[],
  position: number,
): Record<string, unknown> {
  const row: Record<string, unknown> = {};
  for (const field of fields) {
    const value = columnValueAt(columns.get(field.name), position);
    // `__proto__` への代入は Object.prototype のセッターに吸収され、自身のプロパティに
    // ならない。同じ名前のカラムも読めるよう、その名前だけ自身のデータプロパティとして
    // 定義する。プロトタイプは通常のオブジェクトのまま残すため、スプレッド、
    // Object.keys、JSON 化は今までどおり使える
    if (field.name === "__proto__") {
      Object.defineProperty(row, field.name, {
        value,
        writable: true,
        enumerable: true,
        configurable: true,
      });
    } else {
      row[field.name] = value;
    }
  }
  return row;
}

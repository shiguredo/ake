// 画面に表示するクエリの結果。
//
// Ake SQL の列指向の結果と DuckDB-Wasm の行指向の結果を、同じ形にそろえる。

import type { QueryColumn, QueryResult } from "@shiguredo/ake";

/** 画面に表示するクエリの結果。値は表示用の文字列にしてある */
export interface DisplayQueryResult {
  readonly columns: readonly string[];
  readonly rows: readonly (readonly string[])[];
  /** 実際に実行した SQL */
  readonly sql: string;
}

/** 欠けている値を例外にする */
function required<Value>(value: Value | undefined, column: string, row: number): Value {
  if (value === undefined) {
    throw new Error(`query result value is missing: column=${column}, row=${row}`);
  }
  return value;
}

/** バイト列を 16 進数で表示する */
function formatBinary(bytes: Uint8Array): string {
  return `0x${Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("")}`;
}

/** bigint の配列かどうか */
function isBigIntArray(values: readonly unknown[]): values is readonly bigint[] {
  return values.every((value) => typeof value === "bigint");
}

/** 文字列の配列かどうか */
function isStringArray(values: readonly unknown[]): values is readonly string[] {
  return values.every((value) => typeof value === "string");
}

/** バイト列の配列かどうか */
function isBinaryArray(values: readonly unknown[]): values is readonly Uint8Array[] {
  return values.every((value) => value instanceof Uint8Array);
}

/** 列の値の型が、列の型と一致しないことを知らせる */
function valuesMismatch(column: QueryColumn): Error {
  return new Error(
    `query column values do not match the type: column=${column.name}, type=${column.type}`,
  );
}

/** bigint の配列を取り出す。列の型と一致しない場合は例外を投げる */
function bigIntArrayOf(column: QueryColumn): readonly bigint[] {
  if (!Array.isArray(column.values)) {
    throw valuesMismatch(column);
  }
  const values: readonly unknown[] = column.values;
  if (!isBigIntArray(values)) {
    throw valuesMismatch(column);
  }
  return values;
}

/** 文字列の配列を取り出す。列の型と一致しない場合は例外を投げる */
function stringArrayOf(column: QueryColumn): readonly string[] {
  if (!Array.isArray(column.values)) {
    throw valuesMismatch(column);
  }
  const values: readonly unknown[] = column.values;
  if (!isStringArray(values)) {
    throw valuesMismatch(column);
  }
  return values;
}

/** バイト列の配列を取り出す。列の型と一致しない場合は例外を投げる */
function binaryArrayOf(column: QueryColumn): readonly Uint8Array[] {
  if (!Array.isArray(column.values)) {
    throw valuesMismatch(column);
  }
  const values: readonly unknown[] = column.values;
  if (!isBinaryArray(values)) {
    throw valuesMismatch(column);
  }
  return values;
}

/** 1 つの値を表示用の文字列にする */
function displayCell(column: QueryColumn, row: number): string {
  if (column.validity !== undefined && column.validity[row] === 0) {
    return "NULL";
  }
  switch (column.type) {
    case "boolean": {
      if (!(column.values instanceof Uint8Array)) {
        throw valuesMismatch(column);
      }
      return required(column.values[row], column.name, row) === 0 ? "false" : "true";
    }
    case "int32": {
      if (!(column.values instanceof Int32Array)) {
        throw valuesMismatch(column);
      }
      return String(required(column.values[row], column.name, row));
    }
    case "int64": {
      if (!(column.values instanceof BigInt64Array)) {
        throw valuesMismatch(column);
      }
      return String(required(column.values[row], column.name, row));
    }
    case "timestamp": {
      if (!(column.values instanceof BigInt64Array)) {
        throw valuesMismatch(column);
      }
      // naive な日時。エポックからのマイクロ秒をそのまま表示する
      return String(required(column.values[row], column.name, row));
    }
    case "timestamptz": {
      if (!(column.values instanceof BigInt64Array)) {
        throw valuesMismatch(column);
      }
      // UTC の instant。エポックからのマイクロ秒をそのまま表示する
      return String(required(column.values[row], column.name, row));
    }
    case "date": {
      if (!(column.values instanceof Int32Array)) {
        throw valuesMismatch(column);
      }
      // 1970-01-01 からの日数をそのまま表示する
      return String(required(column.values[row], column.name, row));
    }
    case "time": {
      if (!(column.values instanceof BigInt64Array)) {
        throw valuesMismatch(column);
      }
      // 真夜中からのマイクロ秒をそのまま表示する
      return String(required(column.values[row], column.name, row));
    }
    case "interval": {
      const values = stringArrayOf(column);
      // INTERVAL は DuckDB の文字列表記で返る
      return required(values[row], column.name, row);
    }
    case "decimal": {
      const values = stringArrayOf(column);
      // DECIMAL はスケールを保った 10 進の文字列で返る
      return required(values[row], column.name, row);
    }
    case "list": {
      const values = stringArrayOf(column);
      // LIST は JSON の配列の文字列で返る
      return required(values[row], column.name, row);
    }
    case "int128": {
      const values = bigIntArrayOf(column);
      return String(required(values[row], column.name, row));
    }
    case "float32": {
      if (!(column.values instanceof Float32Array)) {
        throw valuesMismatch(column);
      }
      return String(required(column.values[row], column.name, row));
    }
    case "float64": {
      if (!(column.values instanceof Float64Array)) {
        throw valuesMismatch(column);
      }
      return String(required(column.values[row], column.name, row));
    }
    case "string": {
      const values = stringArrayOf(column);
      return required(values[row], column.name, row);
    }
    case "binary": {
      const values = binaryArrayOf(column);
      return formatBinary(required(values[row], column.name, row));
    }
    case "null": {
      return "NULL";
    }
  }
}

/** Ake SQL の結果を、画面に表示する形へ変換する */
export function displayQueryResultOf(result: QueryResult, sql: string): DisplayQueryResult {
  const columns = result.columns.map((column) => column.name);
  const rows: string[][] = [];
  for (let row = 0; row < result.rowCount; row += 1) {
    rows.push(result.columns.map((column) => displayCell(column, row)));
  }
  return { columns, rows, sql };
}

// SQL の実行専用の Worker。
//
// SQL の Wasm はこの Worker の中でだけ読み込み、クエリのたびに取得する。
// ファイルのバイト列はメインスレッドから受け取り、Wasm へ渡す。

import { messageOf } from "../strings.ts";
import init, {
  MultiTableQuery,
  SqlQuery,
  queryHasCte,
  queryHasJoin,
  queryHasSubquery,
  queryTableNames,
} from "../wasm-sql/ake_sql_wasm.js";
import type { SqlResult } from "../wasm-sql/ake_sql_wasm.js";
import type {
  SqlMainMessage,
  SqlTableInfo,
  SqlWorkerMessage,
  SqlWorkerRequestPayload,
} from "./protocol.ts";
import type { QueryColumn, QueryColumnType, QueryColumnValues, QueryResult } from "./types.ts";

/** Worker のグローバルスコープで使う API */
interface SqlWorkerScope {
  /** メインスレッドへメッセージを送る */
  postMessage: (message: SqlWorkerMessage, transfer?: Transferable[]) => void;
  /** メインスレッドからのメッセージを受け取る */
  addEventListener: (
    type: "message",
    listener: (event: MessageEvent<SqlMainMessage>) => void,
  ) => void;
}

/** Worker のグローバルスコープ */
// oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Worker のグローバルスコープは DOM の型と異なる
const scope = globalThis as unknown as SqlWorkerScope;

/** Wasm を初期化済みかどうか */
let initialized = false;

/** リクエストへの応答 */
type PendingResult =
  | { readonly kind: "table"; readonly table: SqlTableInfo }
  | { readonly kind: "file"; readonly bytes: ArrayBuffer };

/** 応答待ちのリクエスト */
const pending = new Map<
  number,
  {
    readonly resolve: (value: PendingResult) => void;
    readonly reject: (error: Error) => void;
  }
>();

/** 次に送るリクエストの ID */
let nextRequestId = 0;

/** Wasm を取得して初期化する */
async function ensureWasm(wasmUrl: string): Promise<void> {
  if (initialized) {
    return;
  }
  const response = await fetch(wasmUrl);
  if (!response.ok) {
    throw new Error(`sql wasm could not be fetched: url=${wasmUrl}, status=${response.status}`);
  }
  await init({ module_or_path: await response.arrayBuffer() });
  initialized = true;
}

/** メインスレッドへリクエストを送り、応答を待つ */
function request(payload: SqlWorkerRequestPayload): Promise<PendingResult> {
  const id = nextRequestId;
  nextRequestId += 1;
  // oxlint-disable-next-line promise/avoid-new -- メインスレッドからの応答を待つため
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    scope.postMessage({ ...payload, id });
  });
}

/** テーブルの情報をメインスレッドへ求める */
async function requestTable(table: string): Promise<SqlTableInfo> {
  const result = await request({ type: "needTable", table });
  if (result.kind !== "table") {
    throw new Error("unexpected response for table request");
  }
  return result.table;
}

/** ファイルのバイト列をメインスレッドへ求める */
async function requestFile(
  table: string,
  kind: "data" | "puffin",
  path: string,
): Promise<Uint8Array> {
  const result = await request({ type: "needFile", table, kind, path });
  if (result.kind !== "file") {
    throw new Error("unexpected response for file request");
  }
  return new Uint8Array(result.bytes);
}

/** データファイルを読み、LIMIT に達したら残りを読まない */
async function addDataFiles(query: SqlQuery, table: SqlTableInfo): Promise<void> {
  for (const path of query.pendingDataFiles()) {
    const bytes = await requestFile(table.table, "data", path);
    query.addDataFile(path, bytes);
    if (query.isDone()) {
      break;
    }
  }
}

/** カラムの型が対応しているかどうかを返す */
function isQueryColumnType(value: string): value is QueryColumnType {
  switch (value) {
    case "boolean":
    case "int32":
    case "int64":
    case "int128":
    case "decimal":
    case "list":
    case "float32":
    case "float64":
    case "string":
    case "binary":
    case "timestamp":
    case "timestamptz":
    case "date":
    case "time":
    case "interval":
    case "null": {
      return true;
    }
    default: {
      return false;
    }
  }
}

/** 実行結果を、メインスレッドへ送れる列指向の形にする */
function serializeResult(result: SqlResult): QueryResult {
  const rowCount = result.rowCount();
  const columns: QueryColumn[] = [];
  for (let index = 0; index < result.columnCount(); index += 1) {
    const name = result.columnName(index);
    const typeText = result.columnType(index);
    if (!isQueryColumnType(typeText)) {
      throw new Error(`unsupported query column type: type=${typeText}`);
    }
    const type = typeText;
    const validity = result.takeColumnValidity(index);
    let values: QueryColumnValues;
    switch (type) {
      case "boolean": {
        values = result.takeColumnBoolean(index);
        break;
      }
      case "int32": {
        values = result.takeColumnInt32(index);
        break;
      }
      case "int64": {
        values = result.takeColumnInt64(index);
        break;
      }
      case "timestamp": {
        // naive な日時。値はエポックからのマイクロ秒で、UTC の instant ではない
        values = result.takeColumnTimestamp(index);
        break;
      }
      case "timestamptz": {
        // UTC の instant。値はエポックからのマイクロ秒
        values = result.takeColumnTimestamptz(index);
        break;
      }
      case "date": {
        // 1970-01-01 からの日数
        values = result.takeColumnDate(index);
        break;
      }
      case "time": {
        // 真夜中からのマイクロ秒
        values = result.takeColumnTime(index);
        break;
      }
      case "interval": {
        // DuckDB の INTERVAL 表記の文字列
        values = result.takeColumnInterval(index);
        break;
      }
      case "decimal": {
        // スケールを保った 10 進の文字列
        values = result.takeColumnDecimal(index);
        break;
      }
      case "list": {
        // JSON の配列の文字列
        values = result.takeColumnList(index);
        break;
      }
      case "int128": {
        values = result.takeColumnInt128(index).map(BigInt);
        break;
      }
      case "float32": {
        values = result.takeColumnFloat32(index);
        break;
      }
      case "float64": {
        values = result.takeColumnFloat64(index);
        break;
      }
      case "string": {
        values = result.takeColumnString(index);
        break;
      }
      case "binary": {
        const bytes = result.takeColumnBinary(index);
        const lengths = result.takeColumnBinaryLengths(index);
        const parts: Uint8Array[] = [];
        let offset = 0;
        for (const length of lengths) {
          parts.push(bytes.slice(offset, offset + length));
          offset += length;
        }
        values = parts;
        break;
      }
      case "null": {
        values = new Uint8Array(rowCount);
        break;
      }
    }
    columns.push(
      validity === undefined ? { name, type, values } : { name, type, values, validity },
    );
  }
  return { rowCount, columns };
}

/** クエリを実行する */
async function runQuery(message: Extract<SqlMainMessage, { type: "query" }>): Promise<void> {
  try {
    await ensureWasm(message.wasmUrl);
    const tableNames = queryTableNames(message.sql);
    const [onlyTable] = tableNames;
    if (onlyTable === undefined) {
      throw new Error("the query has no table");
    }
    if (
      tableNames.length === 1 &&
      !queryHasJoin(message.sql) &&
      !queryHasSubquery(message.sql) &&
      !queryHasCte(message.sql)
    ) {
      const table = await requestTable(onlyTable);
      const requestJson = JSON.stringify({
        sql: message.sql,
        schema: { table: table.table, columns: table.columns },
        dataFiles: table.dataFiles,
        deleteFiles: table.deleteFiles,
        limits: message.limits,
        nowMs: message.nowMs,
      });
      const query = new SqlQuery(requestJson);
      try {
        for (const path of query.pendingPuffinFiles()) {
          const bytes = await requestFile(table.table, "puffin", path);
          query.addPuffin(path, bytes);
        }
        await addDataFiles(query, table);
        const result = query.execute();
        try {
          scope.postMessage({ type: "result", result: serializeResult(result) });
        } finally {
          result.free();
        }
      } finally {
        query.free();
      }
      return;
    }
    const tables = await Promise.all(tableNames.map((name) => requestTable(name)));
    const requestJson = JSON.stringify({
      sql: message.sql,
      tables: tables.map((table) => ({
        table: table.table,
        columns: table.columns,
        dataFiles: table.dataFiles,
        deleteFiles: table.deleteFiles,
      })),
      limits: message.limits,
      nowMs: message.nowMs,
    });
    const query = new MultiTableQuery(requestJson);
    try {
      for (const table of tables) {
        for (const path of query.pendingPuffinFiles(table.table)) {
          const bytes = await requestFile(table.table, "puffin", path);
          query.addPuffin(table.table, path, bytes);
        }
        for (const path of query.pendingDataFiles(table.table)) {
          const bytes = await requestFile(table.table, "data", path);
          query.addDataFile(table.table, path, bytes);
        }
      }
      const result = query.execute();
      try {
        scope.postMessage({ type: "result", result: serializeResult(result) });
      } finally {
        result.free();
      }
    } finally {
      query.free();
    }
  } catch (error) {
    scope.postMessage({ type: "error", message: messageOf(error) });
  }
}

scope.addEventListener("message", (event) => {
  const message = event.data;
  if (message.type === "query") {
    void runQuery(message);
    return;
  }
  const pendingRequest = pending.get(message.id);
  if (pendingRequest === undefined) {
    return;
  }
  pending.delete(message.id);
  if (message.type === "requestError") {
    pendingRequest.reject(new Error(message.message));
  } else if (message.type === "table") {
    pendingRequest.resolve({ kind: "table", table: message.table });
  } else {
    pendingRequest.resolve({ kind: "file", bytes: message.bytes });
  }
});

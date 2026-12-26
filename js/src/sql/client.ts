// `Store.query()` から SQL の Worker を起動し、ファイルの読み取りを仲介する。

import type {
  CatalogDeleteFile,
  CatalogRecord,
  IcebergCatalogDataFile,
} from "../iceberg/catalog.ts";
import { catalogFieldsOf, tableKindOfMetadata } from "../iceberg/catalog_schema.ts";
import type { CatalogSnapshot } from "../iceberg/store.ts";
import { messageOf } from "../strings.ts";
import sqlWasmUrl from "../wasm-sql/ake_sql_wasm_bg.wasm?url";
import type { SqlLimits, SqlTableInfo, SqlWorkerMessage } from "./protocol.ts";
import type { QueryOptions, QueryResult } from "./types.ts";
import sqlWorkerUrl from "./worker.ts?worker&url";

/** 読み出す行数の既定の上限 */
const DEFAULT_MAX_ROWS = 1_000_000;

/** 読み出した値が占める推定バイト数の既定の上限 */
const DEFAULT_MAX_BYTES = 256 * 1024 * 1024;

/** 1 ページの展開後のバイト数の既定の上限 */
const DEFAULT_MAX_PAGE_BYTES = 16 * 1024 * 1024;

/** 1 つのファイルのバイト数の既定の上限 */
const DEFAULT_MAX_FILE_BYTES = 128 * 1024 * 1024;

/** 解決したテーブル */
interface ResolvedTable {
  /** Worker へ渡すテーブルの情報 */
  readonly info: SqlTableInfo;
  /** カタログの記録。削除ファイルの参照に使う */
  readonly record: CatalogRecord;
}

/** `querySql` の入力 */
export interface QuerySqlInput {
  /** 開いているスナップショット */
  readonly snapshot: CatalogSnapshot;
  /** 実行する SQL */
  readonly sql: string;
  /** 実行のオプション */
  readonly options: QueryOptions;
  /** クエリで使う現在時刻。エポックからのミリ秒 */
  readonly nowMs: number;
  /** テーブルが登録済みかどうかを返す */
  readonly isRegisteredTable: (table: string) => boolean;
}

/** 非負の安全な整数の上限を読む */
function normalizeLimit(value: number | undefined, fallback: number, name: string): number {
  if (value === undefined) {
    return fallback;
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(
      `invalid ${name}: expected a non-negative safe integer, actual=${String(value)}`,
    );
  }
  return value;
}

/** 中止の理由を作る */
function abortError(signal: AbortSignal | undefined): Error {
  const reason: unknown = signal?.reason;
  if (reason instanceof Error) {
    return reason;
  }
  const error = new Error(reason === undefined ? "The operation was aborted." : messageOf(reason));
  error.name = "AbortError";
  return error;
}

/** `FROM` のテーブル名からテーブルを解決する */
function resolveTable(
  snapshot: CatalogSnapshot,
  table: string,
  isRegisteredTable: (table: string) => boolean,
): ResolvedTable {
  const record = snapshot.records.get(table);
  if (record === undefined) {
    throw new Error(`table is not found in the snapshot: table=${table}`);
  }
  if (!isRegisteredTable(record.table)) {
    throw new Error(`table is not registered: table=${record.table}`);
  }
  const kind = tableKindOfMetadata(record.metadataBytes);
  if (kind !== "scalar") {
    throw new Error(`SQL is not supported for this table: table=${record.table}`);
  }
  const fields = catalogFieldsOf(record);
  const info: SqlTableInfo = {
    table: record.table,
    columns: fields.map((field) => ({
      name: field.name,
      type: field.type,
      nullable: field.nullable,
      fieldId: field.id,
    })),
    dataFiles: record.dataFiles.map((file: IcebergCatalogDataFile) => ({
      relativePath: file.relativePath,
      recordCount: file.recordCount,
      statistics: file.statistics,
    })),
    deleteFiles: (record.deleteFiles ?? []).map((file: CatalogDeleteFile) => ({
      puffinRelativePath: file.puffinRelativePath,
      contentOffset: file.contentOffset,
      contentSizeInBytes: file.contentSizeInBytes,
      referencedDataFile: file.referencedDataFile,
      cardinality: file.cardinality,
    })),
  };
  return { info, record };
}

/** データファイルのバイト列を読む */
async function readDataFile(
  snapshot: CatalogSnapshot,
  table: ResolvedTable,
  path: string,
  maxFileBytes: number,
): Promise<ArrayBuffer> {
  const segment = snapshot.segments.find(
    (candidate) => candidate.table === table.info.table && candidate.path === path,
  );
  if (segment === undefined) {
    throw new Error(`data file is missing from the snapshot: path=${path}`);
  }
  const file = await snapshot.getFile(segment);
  if (file.size > maxFileBytes) {
    throw new RangeError(
      `file size limit exceeded: path=${path}, size=${file.size}, limit=${maxFileBytes}`,
    );
  }
  return file.arrayBuffer();
}

/** 削除ベクターの Puffin ファイルのバイト列を読む */
async function readPuffinFile(
  snapshot: CatalogSnapshot,
  table: ResolvedTable,
  path: string,
  maxFileBytes: number,
): Promise<ArrayBuffer> {
  const deleteFile = (table.record.deleteFiles ?? []).find(
    (candidate) => candidate.puffinRelativePath === path,
  );
  if (deleteFile === undefined) {
    throw new Error(`deletion vector is missing from the snapshot: path=${path}`);
  }
  const file = await snapshot.getDeleteFile(deleteFile);
  if (file.size > maxFileBytes) {
    throw new RangeError(
      `file size limit exceeded: path=${path}, size=${file.size}, limit=${maxFileBytes}`,
    );
  }
  return file.arrayBuffer();
}

/** SQL を実行する */
export async function querySql(input: QuerySqlInput): Promise<QueryResult> {
  const { snapshot, sql, options, nowMs, isRegisteredTable } = input;
  const { signal } = options;
  if (signal !== undefined && !(signal instanceof AbortSignal)) {
    throw new TypeError(`Store.query.signal must be an AbortSignal: actual=${typeof signal}`);
  }
  if (typeof nowMs !== "number" || !Number.isFinite(nowMs)) {
    throw new TypeError(`Store.query nowMs must be a finite number: actual=${String(nowMs)}`);
  }
  if (signal?.aborted === true) {
    throw abortError(signal);
  }
  const limits: SqlLimits = {
    maxRows: normalizeLimit(options.maxRows, DEFAULT_MAX_ROWS, "maxRows"),
    maxBytes: normalizeLimit(options.maxBytes, DEFAULT_MAX_BYTES, "maxBytes"),
    maxPageBytes: normalizeLimit(options.maxPageBytes, DEFAULT_MAX_PAGE_BYTES, "maxPageBytes"),
  };
  const maxFileBytes = normalizeLimit(options.maxFileBytes, DEFAULT_MAX_FILE_BYTES, "maxFileBytes");
  const worker = new Worker(sqlWorkerUrl, { type: "module", name: "ake-sql" });
  try {
    // oxlint-disable-next-line promise/avoid-new -- Worker からの応答を待つため
    return await new Promise<QueryResult>((resolve, reject) => {
      let settled = false;
      const tables = new Map<string, ResolvedTable>();

      function cleanup(): void {
        signal?.removeEventListener("abort", onAbort);
        worker.removeEventListener("message", onMessage);
        worker.removeEventListener("error", onError);
        worker.removeEventListener("messageerror", onMessageError);
      }

      function finish(result: QueryResult): void {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        resolve(result);
      }

      function fail(error: unknown): void {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        reject(error instanceof Error ? error : new Error(messageOf(error)));
      }

      function onAbort(): void {
        fail(abortError(signal));
      }

      function onError(event: ErrorEvent): void {
        fail(new Error(`SQL worker failed: ${event.message}`));
      }

      function onMessageError(): void {
        fail(new Error("SQL worker message could not be deserialized"));
      }

      async function handleMessage(event: MessageEvent<SqlWorkerMessage>): Promise<void> {
        if (settled) {
          return;
        }
        const message = event.data;
        if (message.type === "needTable") {
          try {
            const resolved = resolveTable(snapshot, message.table, isRegisteredTable);
            tables.set(message.table, resolved);
            tables.set(resolved.info.table, resolved);
            worker.postMessage({
              type: "table",
              id: message.id,
              table: resolved.info,
            });
          } catch (error) {
            worker.postMessage({
              type: "requestError",
              id: message.id,
              message: messageOf(error),
            });
          }
          return;
        }
        if (message.type === "needFile") {
          try {
            const table = tables.get(message.table);
            if (table === undefined) {
              throw new Error(`table was not resolved: table=${message.table}`);
            }
            const bytes =
              message.kind === "data"
                ? await readDataFile(snapshot, table, message.path, maxFileBytes)
                : await readPuffinFile(snapshot, table, message.path, maxFileBytes);
            if (settled) {
              return;
            }
            worker.postMessage({ type: "file", id: message.id, bytes }, [bytes]);
          } catch (error) {
            if (settled) {
              return;
            }
            worker.postMessage({
              type: "requestError",
              id: message.id,
              message: messageOf(error),
            });
          }
          return;
        }
        if (message.type === "result") {
          finish(message.result);
          return;
        }
        if (message.type === "error") {
          fail(new Error(message.message));
        }
      }

      function onMessage(event: MessageEvent<SqlWorkerMessage>): void {
        void handleMessage(event);
      }

      signal?.addEventListener("abort", onAbort, { once: true });
      worker.addEventListener("message", onMessage);
      worker.addEventListener("error", onError);
      worker.addEventListener("messageerror", onMessageError);
      worker.postMessage({
        type: "query",
        wasmUrl: sqlWasmUrl,
        sql,
        limits,
        nowMs,
      });
    });
  } finally {
    worker.terminate();
  }
}

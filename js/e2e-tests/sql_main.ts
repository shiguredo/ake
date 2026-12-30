// SQL の差分テスト用のページ。
//
// 同じ問い合わせを Ake の Store.query() と DuckDB-Wasm の iceberg_scan に実行し、
// 結果が一致することを確かめる。Ake は FROM テーブル名、DuckDB は FROM iceberg_scan(...) を使う。

import type {
  CatalogRecord,
  CatalogSnapshot,
  QueryColumn,
  QueryColumnType,
  QueryResult,
} from "@shiguredo/ake";
import { Store } from "@shiguredo/ake";

import { DuckDbIceberg } from "./iceberg/duckdb.ts";

/** SQL のシナリオ 1 つ分の結果 */
export interface SqlScenarioResult {
  /** シナリオの名前 */
  readonly name: string;
  /** 成功したかどうか */
  readonly ok: boolean;
  /** 成功したときの詳細 */
  readonly details: Readonly<Record<string, unknown>>;
  /** 失敗したときのエラー */
  readonly error: string | undefined;
}

/** エラーを短い文字列にする */
function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** エラーメッセージに載せる値の短い表現 */
function describeValue(value: unknown): string {
  if (value === undefined) {
    return "undefined";
  }
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean") {
    return String(value);
  }
  if (value instanceof Uint8Array) {
    return `Uint8Array(${value.byteLength})`;
  }
  if (typeof value === "object" && value !== null) {
    const constructor: unknown = Reflect.get(value, "constructor");
    const name: unknown =
      typeof constructor === "function" ? Reflect.get(constructor, "name") : undefined;
    const keys = Reflect.ownKeys(value)
      .map((key) => (typeof key === "string" ? key : "symbol"))
      .join(",");
    return `${typeof name === "string" ? name : "object"}(${keys})`;
  }
  return typeof value;
}

/** 独自の toString を持つオブジェクトを文字列にする */
function bigNumText(value: unknown): string | undefined {
  if (typeof value !== "object" || value === null) {
    return undefined;
  }
  const method: unknown = Reflect.get(value, "toString");
  if (typeof method !== "function" || method === Object.prototype.toString) {
    return undefined;
  }
  const text: unknown = Reflect.apply(method, value, []);
  return typeof text === "string" ? text : undefined;
}

/** シナリオを実行し、例外を結果にまとめる */
async function runScenario(
  name: string,
  body: () => Promise<Readonly<Record<string, unknown>>>,
): Promise<SqlScenarioResult> {
  try {
    return { name, ok: true, details: await body(), error: undefined };
  } catch (error) {
    return { name, ok: false, details: {}, error: errorMessage(error) };
  }
}

/** カタログレコードのデータファイルを、スナップショットのセグメントから File にする */
async function filesOfRecord(
  snapshot: CatalogSnapshot,
  table: string,
  record: CatalogRecord,
): Promise<readonly File[]> {
  const segments = new Map(
    snapshot.segments
      .filter((segment) => segment.table === table)
      .map((segment) => [segment.path, segment]),
  );
  const files: File[] = [];
  for (const dataFile of record.dataFiles) {
    const segment = segments.get(dataFile.relativePath);
    if (segment === undefined) {
      throw new Error(`data file is missing: path=${dataFile.relativePath}`);
    }
    files.push(await snapshot.getFile(segment));
  }
  return files;
}

/** カタログレコードの削除ファイルを、DuckDB へ登録する形にする */
async function deleteFilesOfRecord(
  snapshot: CatalogSnapshot,
  record: CatalogRecord,
): Promise<readonly { readonly path: string; readonly file: File }[]> {
  const files: { readonly path: string; readonly file: File }[] = [];
  for (const deleteFile of record.deleteFiles ?? []) {
    files.push({
      path: deleteFile.puffinPath,
      file: await snapshot.getDeleteFile(deleteFile),
    });
  }
  return files;
}

/** Arrow の行から、指定したカラムの値を読む */
function readValue(row: unknown, column: string): unknown {
  if (typeof row !== "object" || row === null) {
    throw new Error(`unexpected row: column=${column}, rowType=${typeof row}`);
  }
  return Reflect.get(row, column);
}

/** Ake の結果の、指定した行の値を取り出す */
function akeValueAt(column: QueryColumn, index: number): unknown {
  if (column.validity !== undefined && column.validity[index] === 0) {
    return undefined;
  }
  const { values } = column;
  switch (column.type) {
    case "boolean": {
      if (!(values instanceof Uint8Array)) {
        throw new TypeError(`unexpected boolean column values: column=${column.name}`);
      }
      return (values[index] ?? 0) !== 0;
    }
    case "int32": {
      if (!(values instanceof Int32Array)) {
        throw new TypeError(`unexpected int32 column values: column=${column.name}`);
      }
      return String(values[index] ?? 0);
    }
    case "int64": {
      if (!(values instanceof BigInt64Array)) {
        throw new TypeError(`unexpected int64 column values: column=${column.name}`);
      }
      return (values[index] ?? 0n).toString();
    }
    case "timestamp":
    case "timestamptz": {
      if (!(values instanceof BigInt64Array)) {
        throw new TypeError(`unexpected ${column.type} column values: column=${column.name}`);
      }
      // SQL の timestamp は naive な日時、timestamptz は UTC の instant であり、
      // どちらもエポックからのマイクロ秒を bigint で返す
      return (values[index] ?? 0n).toString();
    }
    case "date": {
      if (!(values instanceof Int32Array)) {
        throw new TypeError(`unexpected date column values: column=${column.name}`);
      }
      // 1970-01-01 からの日数
      return String(values[index] ?? 0);
    }
    case "time": {
      if (!(values instanceof BigInt64Array)) {
        throw new TypeError(`unexpected time column values: column=${column.name}`);
      }
      // 真夜中からのマイクロ秒
      return (values[index] ?? 0n).toString();
    }
    case "interval": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected interval column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (typeof value !== "string") {
        throw new TypeError(`unexpected interval value: column=${column.name}`);
      }
      return value;
    }
    case "decimal": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected decimal column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (typeof value !== "string") {
        throw new TypeError(`unexpected decimal value: column=${column.name}`);
      }
      // スケールを保った 10 進の文字列
      return value;
    }
    case "list": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected list column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (typeof value !== "string") {
        throw new TypeError(`unexpected list value: column=${column.name}`);
      }
      // JSON の配列の文字列
      return value;
    }
    case "int128": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected int128 column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (typeof value !== "bigint") {
        throw new TypeError(`unexpected int128 value: column=${column.name}`);
      }
      return value.toString();
    }
    case "float32": {
      if (!(values instanceof Float32Array)) {
        throw new TypeError(`unexpected float32 column values: column=${column.name}`);
      }
      return values[index] ?? 0;
    }
    case "float64": {
      if (!(values instanceof Float64Array)) {
        throw new TypeError(`unexpected float64 column values: column=${column.name}`);
      }
      return values[index] ?? 0;
    }
    case "string": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected string column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (typeof value !== "string") {
        throw new TypeError(`unexpected string value: column=${column.name}`);
      }
      return value;
    }
    case "binary": {
      if (!Array.isArray(values)) {
        throw new TypeError(`unexpected binary column values: column=${column.name}`);
      }
      const value: unknown = values[index];
      if (!(value instanceof Uint8Array)) {
        throw new TypeError(`unexpected binary value: column=${column.name}`);
      }
      return value;
    }
    case "null": {
      return undefined;
    }
  }
}

/** DuckDB の値を、Ake の結果と同じ形にする */
function duckValueOf(type: QueryColumnType, column: string, value: unknown): unknown {
  if (value === null || value === undefined) {
    return undefined;
  }
  switch (type) {
    case "boolean": {
      if (typeof value === "boolean") {
        return value;
      }
      throw new Error(
        `unexpected DuckDB boolean value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "int32":
    case "int64":
    case "int128": {
      if (type === "int128") {
        // DuckDB-Wasm は HUGEINT を Arrow の DecimalBigNum で返す
        const text = bigNumText(value);
        if (text !== undefined && /^-?[0-9]+$/u.test(text)) {
          return text;
        }
      }
      if (typeof value === "bigint") {
        return value.toString();
      }
      if (typeof value === "number") {
        return String(value);
      }
      if (typeof value === "string") {
        return value;
      }
      throw new Error(
        `unexpected DuckDB integer value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "float32":
    case "float64": {
      if (typeof value === "number") {
        return value;
      }
      if (typeof value === "bigint") {
        return Number(value);
      }
      throw new Error(
        `unexpected DuckDB float value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "timestamp":
    case "timestamptz": {
      // DuckDB-Wasm の Arrow は timestamp をミリ秒の数値で返す。Ake の結果はマイクロ秒を
      // 文字列にしたものなので、同じ単位へ戻して比べる
      if (typeof value === "bigint") {
        return value.toString();
      }
      if (typeof value === "number") {
        return Math.round(value * 1000).toString();
      }
      if (value instanceof Date) {
        return (BigInt(value.getTime()) * 1000n).toString();
      }
      throw new Error(
        `unexpected DuckDB ${type} value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "date": {
      if (typeof value === "number") {
        // Arrow JS の DateDay は、エポックからのミリ秒数を数値で返す
        return Math.floor(value / 86_400_000).toString();
      }
      if (typeof value === "bigint") {
        return value.toString();
      }
      if (value instanceof Date) {
        return Math.floor(value.getTime() / 86_400_000).toString();
      }
      throw new Error(
        `unexpected DuckDB date value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "time": {
      if (typeof value === "bigint") {
        return value.toString();
      }
      if (typeof value === "number") {
        return Math.round(value).toString();
      }
      if (value instanceof Date) {
        const micros =
          ((value.getUTCHours() * 60 + value.getUTCMinutes()) * 60 + value.getUTCSeconds()) *
            1_000_000 +
          value.getUTCMilliseconds() * 1000;
        return micros.toString();
      }
      throw new Error(
        `unexpected DuckDB time value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "interval": {
      // DuckDB-Wasm の Arrow の interval は Arrow JS が解釈できず、日数や
      // マイクロ秒が失われる。比較するときは CAST(interval AS VARCHAR) を使う。
      throw new Error(
        `DuckDB-Wasm の interval は直接比較できないため CAST(... AS VARCHAR) を使う: column=${column}`,
      );
    }
    case "decimal": {
      // DuckDB-Wasm の Arrow の decimal はスケールを失う場合がある。
      // 比較するときは CAST(... AS VARCHAR) を使う。
      throw new Error(
        `DuckDB-Wasm の decimal は直接比較できないため CAST(... AS VARCHAR) を使う: column=${column}`,
      );
    }
    case "list": {
      // DuckDB-Wasm の LIST は Arrow の list として返り、Ake の JSON 文字列と
      // 表現が異なる。比較するときは UNNEST するか CAST(... AS VARCHAR) を使う。
      throw new Error(
        `DuckDB-Wasm の list は直接比較できないため UNNEST するか CAST(... AS VARCHAR) を使う: column=${column}`,
      );
    }
    case "string": {
      if (typeof value === "string") {
        return value;
      }
      throw new Error(
        `unexpected DuckDB string value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "binary": {
      if (value instanceof Uint8Array) {
        return value;
      }
      throw new Error(
        `unexpected DuckDB binary value: column=${column}, value=${describeValue(value)}, type=${typeof value}`,
      );
    }
    case "null": {
      return undefined;
    }
  }
}

/** 浮動小数点数の値を比べる */
function floatsEqual(left: number, right: number): boolean {
  if (Number.isNaN(left) || Number.isNaN(right)) {
    return Number.isNaN(left) && Number.isNaN(right);
  }
  const scale = Math.max(1, Math.abs(left), Math.abs(right));
  return Math.abs(left - right) <= 1e-6 * scale;
}

/** 2 つの値を比べる */
function valuesEqual(type: QueryColumnType, left: unknown, right: unknown): boolean {
  if (left === undefined || right === undefined) {
    return left === undefined && right === undefined;
  }
  if (type === "float32" || type === "float64") {
    if (typeof left !== "number" || typeof right !== "number") {
      return false;
    }
    return floatsEqual(left, right);
  }
  if (type === "binary") {
    if (!(left instanceof Uint8Array) || !(right instanceof Uint8Array)) {
      return false;
    }
    if (left.byteLength !== right.byteLength) {
      return false;
    }
    return left.every((byte, index) => byte === right[index]);
  }
  return left === right;
}

/** Ake の結果と DuckDB の行が一致することを確かめる */
function assertQueryResult(sql: string, ake: QueryResult, duckRows: readonly unknown[]): void {
  if (duckRows.length !== ake.rowCount) {
    throw new Error(
      `row count mismatch: sql=${sql}, ake=${ake.rowCount}, duckdb=${duckRows.length}`,
    );
  }
  for (const column of ake.columns) {
    for (let index = 0; index < ake.rowCount; index += 1) {
      const row = duckRows[index];
      const left = akeValueAt(column, index);
      const right = duckValueOf(column.type, column.name, readValue(row, column.name));
      if (!valuesEqual(column.type, left, right)) {
        throw new Error(
          `value mismatch: sql=${sql}, column=${column.name}, row=${index}, ake=${describeValue(left)}, duckdb=${describeValue(right)}`,
        );
      }
    }
  }
}

/** Ake の SQL と、その FROM だけを DuckDB 向けに置き換えた SQL */
interface QueryPair {
  /** Ake で実行する SQL */
  readonly ake: string;
  /** DuckDB で実行する SQL */
  readonly duckdb: string;
}

/** 同じ問い合わせを Ake と DuckDB で実行し、結果を比べる */
async function compareQueries(
  store: Store,
  duckdb: DuckDbIceberg,
  queries: readonly QueryPair[],
): Promise<number> {
  let compared = 0;
  for (const query of queries) {
    try {
      const ake = await store.query(query.ake);
      const duckRows = await duckdb.query(query.duckdb);
      assertQueryResult(query.ake, ake, duckRows);
    } catch (error) {
      throw new Error(`query comparison failed: sql=${query.ake}, error=${errorMessage(error)}`, {
        cause: error,
      });
    }
    compared += 1;
  }
  return compared;
}

/** 基本のテーブルのスキーマ */
const SQL_SCHEMA = {
  id: "int64",
  kind: "string",
  value: "int32?",
  score: "float32?",
  flag: "boolean?",
  payload: "binary?",
} as const;

/** 基本のシナリオ */
async function basicScenario(): Promise<Readonly<Record<string, unknown>>> {
  const directory = `sql-basic-${crypto.randomUUID()}`;
  const tableName = "events";
  const store = await Store.open({
    directory,
    compaction: { automatic: false },
  });
  let snapshot: CatalogSnapshot | undefined;
  const duckdb = new DuckDbIceberg();
  try {
    const table = await store.openTable(tableName, SQL_SCHEMA);
    table.append({
      id: 1n,
      kind: "audio",
      value: 10,
      score: 0.5,
      flag: true,
      payload: new Uint8Array([1, 2, 3]),
    });
    table.append({
      id: 2n,
      kind: "video",
      value: 20,
      score: 1.5,
      flag: false,
      payload: new Uint8Array([4, 5]),
    });
    table.append({
      id: 3n,
      kind: "audio",
    });
    await store.commit();
    table.append({
      id: 4n,
      kind: "video",
      value: 40,
      score: 2.5,
      flag: true,
      payload: new Uint8Array([6]),
    });
    table.append({
      id: 5n,
      kind: "audio",
      value: 50,
      score: 3.5,
      flag: false,
      payload: new Uint8Array(),
    });
    await store.commit();
    // 削除ベクターを適用する
    await store.deleteWhere(tableName, (row) => {
      const id = Number(row["id"]);
      return id === 1 || id === 2;
    });
    await store.commit();

    const labels = await store.openTable("labels", { id: "int64", label: "string?" });
    labels.append({ id: 3n, label: "three" });
    labels.append({ id: 4n, label: "four" });
    labels.append({ id: 6n, label: "six" });
    await store.commit();

    snapshot = await store.snapshot();
    const record = snapshot.records.get(tableName);
    if (record === undefined) {
      throw new Error("catalog record is missing");
    }
    const labelsRecord = snapshot.records.get("labels");
    if (labelsRecord === undefined) {
      throw new Error("labels catalog record is missing");
    }
    await duckdb.open();
    await duckdb.register(
      record,
      await filesOfRecord(snapshot, tableName, record),
      await deleteFilesOfRecord(snapshot, record),
    );
    await duckdb.register(labelsRecord, await filesOfRecord(snapshot, "labels", labelsRecord));

    const scan = `iceberg_scan('${record.tablePath}', version = '${record.version}')`;
    const labelsScan = `iceberg_scan('${labelsRecord.tablePath}', version = '${labelsRecord.version}')`;
    const singleTemplates = [
      "SELECT count(*) AS n FROM {from}",
      "SELECT kind, count(*) AS n, sum(score) AS total FROM {from} GROUP BY kind ORDER BY kind",
      "SELECT id, kind, value, score, flag, payload FROM {from} ORDER BY id",
      "SELECT id, value FROM {from} WHERE value IS NULL ORDER BY id",
      "SELECT DISTINCT kind FROM {from} ORDER BY kind",
      "SELECT id, value FROM {from} WHERE id IN (1, 3, 5) ORDER BY id",
      "SELECT id, value FROM {from} WHERE value BETWEEN 10 AND 40 ORDER BY id",
      "SELECT id, value FROM {from} ORDER BY value DESC NULLS LAST, id LIMIT 4 OFFSET 1",
      "SELECT avg(score) AS avg_score, min(value) AS min_value, max(value) AS max_value FROM {from}",
      "SELECT count(*) AS n FROM {from} WHERE id > 100",
      "SELECT id FROM {from} WHERE id > 100",
      "SELECT NULL AS nothing FROM {from} LIMIT 1",
    ];
    const singleQueries = singleTemplates.map((sql) => ({
      ake: sql.replace("{from}", "events"),
      duckdb: sql.replace("{from}", scan),
    }));
    const expressionTemplates = [
      "SELECT id, CASE WHEN value IS NULL THEN 'missing' WHEN value > 30 THEN 'high' ELSE 'low' END AS label FROM {from} ORDER BY id",
      "SELECT id, CASE kind WHEN 'audio' THEN 1 WHEN 'video' THEN 2 ELSE 0 END AS k FROM {from} ORDER BY id",
      "SELECT id, CASE WHEN value > 30 THEN 'big' END AS label FROM {from} ORDER BY id",
      "SELECT id, COALESCE(value, -1) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(value AS BIGINT) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(score AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(flag AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(id AS VARCHAR) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST('123' AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(1.5 AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(2.5 AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id, CAST(-1.5 AS INTEGER) AS v FROM {from} ORDER BY id",
      "SELECT id FROM {from} WHERE kind LIKE 'a%' ORDER BY id",
      "SELECT id FROM {from} WHERE kind LIKE 'a___o' ORDER BY id",
      "SELECT id FROM {from} WHERE kind ILIKE 'A%' ORDER BY id",
      "SELECT id FROM {from} WHERE kind NOT LIKE 'a%' ORDER BY id",
      "SELECT id, kind LIKE 'a%' AS m FROM {from} ORDER BY id",
      "SELECT count(DISTINCT kind) AS n FROM {from}",
      "SELECT count(DISTINCT value) AS n FROM {from}",
      "SELECT sum(DISTINCT value) AS s FROM {from}",
      "SELECT count(*) FILTER (WHERE kind = 'audio') AS n FROM {from}",
      "SELECT count(*) FILTER (WHERE value IS NOT NULL) AS n FROM {from}",
      "SELECT sum(value) FILTER (WHERE kind = 'audio') AS s FROM {from}",
      "SELECT count(DISTINCT kind) FILTER (WHERE value > 45) AS n FROM {from}",
      "SELECT kind, count(*) FILTER (WHERE value IS NOT NULL) AS n FROM {from} GROUP BY kind ORDER BY kind",
      "SELECT kind, count(*) FILTER (WHERE value > 45) AS n FROM {from} GROUP BY kind HAVING count(*) FILTER (WHERE value > 45) > 0 ORDER BY kind",
    ];
    const expressionQueries = expressionTemplates.map((sql) => ({
      ake: sql.replace("{from}", "events"),
      duckdb: sql.replace("{from}", scan),
    }));
    const joinTemplates = [
      "SELECT events.id AS event_id, labels.label AS label FROM {events} JOIN {labels} ON events.id = labels.id ORDER BY events.id",
      "SELECT events.id AS event_id, labels.label AS label FROM {events} LEFT JOIN {labels} ON events.id = labels.id ORDER BY events.id",
      "SELECT events.id AS event_id, labels.label AS label FROM {events} RIGHT JOIN {labels} ON events.id = labels.id ORDER BY labels.id",
      "SELECT events.id AS event_id, labels.label AS label FROM {events} FULL JOIN {labels} ON events.id = labels.id ORDER BY events.id NULLS LAST, labels.id",
      "SELECT count(*) AS n FROM {events} CROSS JOIN {labels}",
      "SELECT events.id AS event_id, labels.id AS label_id FROM {events} JOIN {labels} ON events.id < labels.id ORDER BY events.id, labels.id",
      "SELECT labels.id AS label_id, events.kind AS kind FROM {labels} JOIN {events} ON labels.id = events.id WHERE labels.id < 5 ORDER BY labels.id",
    ];
    const joinQueries = joinTemplates.map((sql) => ({
      ake: sql.replace("{events}", "events").replace("{labels}", "labels"),
      duckdb: sql
        .replace("{events}", `${scan} AS events`)
        .replace("{labels}", `${labelsScan} AS labels`),
    }));
    const selfJoin = {
      ake: "SELECT count(*) AS n FROM events AS a JOIN events AS b ON a.id = b.id",
      duckdb: `SELECT count(*) AS n FROM ${scan} AS a JOIN ${scan} AS b ON a.id = b.id`,
    };
    const setTemplates = [
      "SELECT id FROM {events} WHERE id = 3 UNION SELECT id FROM {events} WHERE id = 4 ORDER BY id",
      "SELECT id FROM {events} UNION SELECT id FROM {labels} ORDER BY id",
      "SELECT id FROM {events} UNION ALL SELECT id FROM {labels} ORDER BY id",
      "SELECT id FROM {events} INTERSECT SELECT id FROM {labels} ORDER BY id",
      "SELECT id FROM {events} EXCEPT SELECT id FROM {labels} ORDER BY id",
      "SELECT id FROM {events} UNION SELECT id FROM {labels} EXCEPT SELECT id FROM {labels} ORDER BY id",
      "SELECT value FROM {events} UNION SELECT id FROM {labels} ORDER BY value",
      "SELECT events.id FROM {events} JOIN {labels} ON events.id = labels.id UNION SELECT id FROM {labels} ORDER BY id",
      "SELECT id FROM {events} UNION SELECT id FROM {labels} ORDER BY 1 DESC LIMIT 2 OFFSET 1",
    ];
    const setQueries = setTemplates.map((sql) => ({
      ake: sql.replaceAll("{events}", "events").replaceAll("{labels}", "labels"),
      duckdb: sql
        .replaceAll("{events}", `${scan} AS events`)
        .replaceAll("{labels}", `${labelsScan} AS labels`),
    }));
    const subqueryTemplates = [
      "SELECT t.id FROM (SELECT id FROM {events} WHERE id > 3) AS t ORDER BY t.id",
      "SELECT count(*) AS n FROM (SELECT id FROM {events} UNION SELECT id FROM {labels}) AS t",
      "SELECT id, (SELECT max(id) FROM {labels}) AS max_label FROM {events} ORDER BY id",
      "SELECT (SELECT id FROM {labels} WHERE id = 100) AS missing FROM {events} LIMIT 1",
      "SELECT id, (SELECT count(*) FROM {labels}) AS label_count FROM {events} ORDER BY id",
      "SELECT id FROM {events} WHERE id IN (SELECT id FROM {labels}) ORDER BY id",
      "SELECT id FROM {events} WHERE id NOT IN (SELECT id FROM {labels}) ORDER BY id",
      "SELECT id FROM {events} WHERE value NOT IN (SELECT value FROM {events}) ORDER BY id",
      "SELECT id FROM {events} WHERE EXISTS (SELECT 1 FROM {labels} WHERE id = 4) ORDER BY id",
      "SELECT id FROM {events} WHERE NOT EXISTS (SELECT 1 FROM {labels} WHERE id = 100) ORDER BY id",
      "SELECT id FROM {events} WHERE id IN (SELECT id FROM {labels} WHERE id IN (SELECT id FROM {events})) ORDER BY id",
      "SELECT events.id FROM {events} JOIN (SELECT id FROM {labels}) AS t ON events.id = t.id ORDER BY events.id",
      "SELECT id FROM {events} WHERE id IN (SELECT id FROM {labels}) UNION SELECT id FROM {events} WHERE id > 4 ORDER BY id",
      "SELECT id FROM {events} WHERE EXISTS (SELECT 1 FROM {labels} JOIN {events2} ON labels.id = e2.id) ORDER BY id",
      "SELECT id FROM {events} WHERE EXISTS (SELECT 1 FROM {labels} WHERE labels.id = events.id) ORDER BY id",
      "SELECT id FROM {events} WHERE NOT EXISTS (SELECT 1 FROM {labels} WHERE labels.id = events.id) ORDER BY id",
      "SELECT id, (SELECT count(*) FROM {labels} WHERE labels.id = events.id) AS n FROM {events} ORDER BY id",
      "SELECT id FROM {events} WHERE id IN (SELECT labels.id FROM {labels} WHERE labels.id = events.id) ORDER BY id",
      "SELECT id FROM {events} WHERE id NOT IN (SELECT labels.id FROM {labels} WHERE labels.id = events.id) ORDER BY id",
      "SELECT e2.id FROM {events2} WHERE EXISTS (SELECT 1 FROM {labels} WHERE labels.id = e2.id) ORDER BY e2.id",
      "SELECT id FROM {events} WHERE EXISTS (SELECT 1 FROM {labels} WHERE labels.id = events.id AND EXISTS (SELECT 1 FROM {events2} WHERE e2.id = labels.id AND e2.id = events.id)) ORDER BY id",
      "SELECT kind, count(*) AS n FROM {events} WHERE EXISTS (SELECT 1 FROM {labels} WHERE labels.id = events.id) GROUP BY kind ORDER BY kind",
      "SELECT sum((SELECT count(*) FROM {labels} WHERE labels.id = events.id)) AS total FROM {events}",
      "SELECT id FROM {events} ORDER BY (SELECT count(*) FROM {labels} WHERE labels.id = events.id), id",
      "SELECT events.id, labels.label FROM {events} JOIN {labels} ON events.id = labels.id AND EXISTS (SELECT 1 FROM {labels} WHERE labels.id = events.id) ORDER BY events.id, labels.label",
    ];
    const subqueryQueries = subqueryTemplates.map((sql) => ({
      ake: sql
        .replaceAll("{events2}", "events AS e2")
        .replaceAll("{events}", "events")
        .replaceAll("{labels}", "labels"),
      duckdb: sql
        .replaceAll("{events2}", `${scan} AS e2`)
        .replaceAll("{events}", `${scan} AS events`)
        .replaceAll("{labels}", `${labelsScan} AS labels`),
    }));
    const cteTemplates = [
      "WITH recent AS (SELECT id, kind FROM {events} WHERE id > 3) SELECT id, kind FROM recent ORDER BY id",
      "WITH recent(x) AS (SELECT id FROM {events} WHERE id > 3) SELECT x FROM recent ORDER BY x",
      "WITH a AS (SELECT id FROM {events} WHERE id > 3), b AS (SELECT id FROM a WHERE id < 5) SELECT id FROM b ORDER BY id",
      "WITH e AS (SELECT id FROM {events}) SELECT a.id FROM e AS a JOIN e AS b ON a.id = b.id ORDER BY a.id",
      "WITH ids AS (SELECT id FROM {labels}) SELECT id FROM {events} WHERE id IN (SELECT id FROM ids) ORDER BY id",
      "WITH ids AS (SELECT id FROM {labels}) SELECT id FROM {events} UNION SELECT id FROM ids ORDER BY id",
      "WITH labels AS (SELECT id FROM {events} WHERE id = 3) SELECT id FROM labels ORDER BY id",
      "WITH l AS (SELECT id FROM {labels} ORDER BY id LIMIT 2) SELECT events.id FROM {events} JOIN l ON events.id = l.id ORDER BY events.id",
      "WITH unused AS (SELECT id FROM {labels}) SELECT id FROM {events} WHERE id = 3",
      "WITH joined AS (SELECT events.id FROM {events} JOIN {labels} ON events.id = labels.id) SELECT id FROM joined ORDER BY id",
      "WITH ids AS (SELECT id FROM {labels} WHERE id IN (SELECT id FROM {events})) SELECT id FROM ids ORDER BY id",
    ];
    const cteQueries = cteTemplates.map((sql) => ({
      ake: sql.replaceAll("{events}", "events").replaceAll("{labels}", "labels"),
      duckdb: sql
        .replaceAll("{events}", `${scan} AS events`)
        .replaceAll("{labels}", `${labelsScan} AS labels`),
    }));
    const windowTemplates = [
      "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM {events} ORDER BY id",
      "SELECT id, rank() OVER (ORDER BY kind) AS r, dense_rank() OVER (ORDER BY kind) AS d FROM {events} ORDER BY id",
      "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS rn FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS running FROM {events} ORDER BY id",
      "SELECT id, avg(value) OVER (ORDER BY id) AS running_avg FROM {events} ORDER BY id",
      "SELECT id, count(*) OVER () AS n FROM {events} ORDER BY id",
      "SELECT id, count(value) OVER (PARTITION BY kind) AS n FROM {events} ORDER BY id",
      "SELECT id, lag(id) OVER (ORDER BY id) AS prev FROM {events} ORDER BY id",
      "SELECT id, lead(id, 2, 0) OVER (ORDER BY id) AS next FROM {events} ORDER BY id",
      "SELECT id, first_value(id) OVER (PARTITION BY kind ORDER BY id) AS first, last_value(id) OVER (PARTITION BY kind ORDER BY id) AS last FROM {events} ORDER BY id",
      "SELECT id, row_number() OVER (ORDER BY id) + 10 AS rn FROM {events} ORDER BY id",
      "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM {events} ORDER BY id LIMIT 2 OFFSET 1",
      "WITH ranked AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM {events}) SELECT id FROM ranked WHERE rn <= 2 ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY id) AS running FROM {events} WHERE kind = 'audio' ORDER BY id",
      "SELECT DISTINCT kind, count(*) OVER (PARTITION BY kind) AS n FROM {events} ORDER BY kind",
      "SELECT id, last_value(id) OVER (PARTITION BY kind) AS last FROM {events} ORDER BY id",
      "SELECT events.id, row_number() OVER (ORDER BY events.id) AS rn FROM {events} JOIN {labels} ON events.id = labels.id ORDER BY events.id",
      "SELECT kind, count(*) AS n, row_number() OVER (ORDER BY kind) AS rn FROM {events} GROUP BY kind ORDER BY kind",
      "SELECT kind, count(*) AS n, sum(count(*)) OVER () AS total FROM {events} GROUP BY kind ORDER BY kind",
      "SELECT kind, count(*) AS n, sum(count(*)) OVER (PARTITION BY kind) AS total FROM {events} GROUP BY kind ORDER BY kind",
      "SELECT kind, count(*) FILTER (WHERE value > 45) AS n, sum(count(*) FILTER (WHERE value > 45)) OVER () AS total FROM {events} GROUP BY kind ORDER BY kind",
      "SELECT kind, count(DISTINCT value) AS n, sum(count(DISTINCT value)) OVER () AS total FROM {events} GROUP BY kind ORDER BY kind",
      "SELECT row_number() OVER (ORDER BY sum(value)) AS rn FROM {events}",
      "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS s FROM {events} ORDER BY id",
      "SELECT id, count(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS n FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY value RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY value DESC RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY value RANGE BETWEEN 15 PRECEDING AND 15 FOLLOWING) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY kind GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM {events} ORDER BY id",
      "SELECT id, sum(value) OVER (ORDER BY kind GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s FROM {events} ORDER BY id",
      "SELECT id, first_value(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS f, last_value(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS l FROM {events} ORDER BY id",
      "SELECT kind, count(*) AS n, sum(count(*)) OVER (ORDER BY kind ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS running FROM {events} GROUP BY kind ORDER BY kind",
    ];
    const windowQueries = windowTemplates.map((sql) => ({
      ake: sql.replaceAll("{events}", "events").replaceAll("{labels}", "labels"),
      duckdb: sql
        .replaceAll("{events}", `${scan} AS events`)
        .replaceAll("{labels}", `${labelsScan} AS labels`),
    }));
    const queries = [
      ...singleQueries,
      ...expressionQueries,
      ...joinQueries,
      selfJoin,
      ...setQueries,
      ...subqueryQueries,
      ...cteQueries,
      ...windowQueries,
    ];
    const compared = await compareQueries(store, duckdb, queries);

    // 上限を超えるクエリと、中止したクエリは失敗する
    let limitError: string | undefined;
    try {
      await store.query("SELECT count(*) AS n FROM events", { maxRows: 1 });
    } catch (error) {
      limitError = errorMessage(error);
    }
    let abortError: string | undefined;
    const controller = new AbortController();
    controller.abort();
    try {
      await store.query("SELECT count(*) AS n FROM events", {
        signal: controller.signal,
      });
    } catch (error) {
      abortError = errorMessage(error);
    }
    let unsupportedError: string | undefined;
    try {
      await store.query("SELECT id FROM events WHERE id LIKE '1'");
    } catch (error) {
      unsupportedError = errorMessage(error);
    }
    return {
      compared,
      deleteFiles: record.deleteFiles?.length ?? 0,
      limitError,
      abortError,
      unsupportedError,
    };
  } finally {
    await duckdb.close().catch(() => {});
    await snapshot?.close().catch(() => {});
    await store.close().catch(() => {});
    await Store.destroy(directory).catch(() => {});
  }
}

/**
 * timestamp カラムを持つテーブルを登録し、SQL で往復できることを確かめる
 *
 * JS の timestamp は UTC の instant を表すため、Iceberg では timestamptz、SQL の結果型では
 * timestamptz として返る。naive な TIMESTAMP への CAST も結果型 timestamp として返る。
 */
async function timestampScenario(): Promise<Readonly<Record<string, unknown>>> {
  const directory = `sql-timestamp-${crypto.randomUUID()}`;
  const store = await Store.open({
    directory,
    compaction: { automatic: false },
  });
  const duckdb = new DuckDbIceberg();
  let snapshot: CatalogSnapshot | undefined;
  try {
    const table = await store.openTable("events", {
      recorded_at: "timestamp",
      label: "string?",
    });
    table.append({ recorded_at: 1_700_000_000_123_456n, label: "first" });
    table.append({ recorded_at: -1500n });
    await store.commit();

    snapshot = await store.snapshot();
    const record = snapshot.records.get("events");
    if (record === undefined) {
      throw new Error("catalog record is missing");
    }
    await duckdb.open();
    await duckdb.register(record, await filesOfRecord(snapshot, "events", record));
    const scan = `iceberg_scan('${record.tablePath}', version = '${record.version}')`;
    const compared = await compareQueries(store, duckdb, [
      {
        ake: "SELECT recorded_at, label FROM events ORDER BY recorded_at",
        duckdb: `SELECT recorded_at, label FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT CAST(recorded_at AS TIMESTAMP) AS naive_at FROM events ORDER BY recorded_at",
        duckdb: `SELECT CAST(recorded_at AS TIMESTAMP) AS naive_at FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT date_part('year', recorded_at) AS year FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_part('year', recorded_at) AS year FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT date_part('epoch', recorded_at) AS seconds FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_part('epoch', recorded_at) AS seconds FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT EXTRACT(year FROM recorded_at) AS y, EXTRACT(month FROM recorded_at) AS m FROM events ORDER BY recorded_at",
        duckdb: `SELECT EXTRACT(year FROM recorded_at) AS y, EXTRACT(month FROM recorded_at) AS m FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT year(recorded_at) AS y, month(recorded_at) AS m, day(recorded_at) AS d, hour(recorded_at) AS h, minute(recorded_at) AS mi, second(recorded_at) AS s FROM events ORDER BY recorded_at",
        duckdb: `SELECT year(recorded_at) AS y, month(recorded_at) AS m, day(recorded_at) AS d, hour(recorded_at) AS h, minute(recorded_at) AS mi, second(recorded_at) AS s FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT dayofweek(recorded_at) AS dow, isodow(recorded_at) AS isodow, dayofyear(recorded_at) AS doy, yearweek(recorded_at) AS yw, dayname(recorded_at) AS dayname, monthname(recorded_at) AS monthname FROM events ORDER BY recorded_at",
        duckdb: `SELECT dayofweek(recorded_at) AS dow, isodow(recorded_at) AS isodow, dayofyear(recorded_at) AS doy, yearweek(recorded_at) AS yw, dayname(recorded_at) AS dayname, monthname(recorded_at) AS monthname FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT epoch_us(recorded_at) AS us, epoch_ns(recorded_at) AS ns, nanosecond(recorded_at) AS nano, timezone_hour(recorded_at) AS tzh FROM events ORDER BY recorded_at",
        duckdb: `SELECT epoch_us(recorded_at) AS us, epoch_ns(recorded_at) AS ns, nanosecond(recorded_at) AS nano, timezone_hour(recorded_at) AS tzh FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT isfinite(recorded_at) AS finite, julian(recorded_at) AS julian FROM events ORDER BY recorded_at",
        duckdb: `SELECT isfinite(recorded_at) AS finite, julian(recorded_at) AS julian FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT date_diff('day', recorded_at, TIMESTAMPTZ '2024-01-01 00:00:00+00') AS days, datediff('hour', recorded_at, TIMESTAMPTZ '2024-01-01 00:00:00+00') AS hours FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_diff('day', recorded_at, TIMESTAMPTZ '2024-01-01 00:00:00+00') AS days, datediff('hour', recorded_at, TIMESTAMPTZ '2024-01-01 00:00:00+00') AS hours FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT date_sub('week', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS weeks, date_diff('week', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_weeks, datesub('month', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS months, date_diff('month', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_months, date_sub('day', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS sub_days, date_diff('day', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_days, date_diff('isoyear', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS iso_years, date_sub('isoyear', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS sub_iso_years FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_sub('week', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS weeks, date_diff('week', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_weeks, datesub('month', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS months, date_diff('month', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_months, date_sub('day', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS sub_days, date_diff('day', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS diff_days, date_diff('isoyear', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS iso_years, date_sub('isoyear', CAST(recorded_at AS TIMESTAMP), TIMESTAMP '2024-01-01 00:00:00') AS sub_iso_years FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT date_diff('microsecond', TIMESTAMP '1970-01-01 00:00:00', CAST(recorded_at AS TIMESTAMP)) AS us FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_diff('microsecond', TIMESTAMP '1970-01-01 00:00:00', CAST(recorded_at AS TIMESTAMP)) AS us FROM ${scan} ORDER BY recorded_at`,
      },
      // DuckDB-Wasm は TIMESTAMP の %n と %Z が DuckDB 2.0.1 と異なるため、
      // その 2 つは TIMESTAMPTZ の比較と Rust のテストで確認する。
      {
        ake: "SELECT strftime(recorded_at, '%Y-%m-%d %H:%M:%S.%f %a %A %b %B %I %p %j %V %G %U %W %u %w %z %Z %g %n') AS formatted FROM events ORDER BY recorded_at",
        duckdb: `SELECT strftime(recorded_at, '%Y-%m-%d %H:%M:%S.%f %a %A %b %B %I %p %j %V %G %U %W %u %w %z %Z %g %n') AS formatted FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT strftime('%Y-%m-%d', CAST(recorded_at AS TIMESTAMP)) AS reversed_date, strftime(CAST(recorded_at AS TIMESTAMP), '%c %x %X %T %-d %-H %-I %-j %-m %-M %-S %-y %Y %G %V %U %W %f %g %z') AS naive FROM events ORDER BY recorded_at",
        duckdb: `SELECT strftime('%Y-%m-%d', CAST(recorded_at AS TIMESTAMP)) AS reversed_date, strftime(CAST(recorded_at AS TIMESTAMP), '%c %x %X %T %-d %-H %-I %-j %-m %-M %-S %-y %Y %G %V %U %W %f %g %z') AS naive FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT strftime(recorded_at, lower('%Y')) AS lower_format, strftime(recorded_at, '%Y' || '-%m') AS concat_format FROM events ORDER BY recorded_at",
        duckdb: `SELECT strftime(recorded_at, lower('%Y')) AS lower_format, strftime(recorded_at, '%Y' || '-%m') AS concat_format FROM ${scan} ORDER BY recorded_at`,
      },
      // strptime は文字列リテラルの書式から TIMESTAMP と TIMESTAMPTZ を作る。
      {
        ake: "SELECT strptime('2024-05-19 12:34:56.789123', '%Y-%m-%d %H:%M:%S.%f') AS parsed, strptime('2024 20', '%G %V') AS iso_week, strptime('2024 20', '%Y %U') AS sunday_week, strptime('2024 20', '%Y %W') AS monday_week FROM events ORDER BY recorded_at",
        duckdb: `SELECT strptime('2024-05-19 12:34:56.789123', '%Y-%m-%d %H:%M:%S.%f') AS parsed, strptime('2024 20', '%G %V') AS iso_week, strptime('2024 20', '%Y %U') AS sunday_week, strptime('2024 20', '%Y %W') AS monday_week FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT strptime('2024-05-19 12:34:56+02:00', '%Y-%m-%d %H:%M:%S%z') AS parsed_tz, strptime('2024-01-01 00:30:00+02:00', '%Y-%m-%d %H:%M:%S%z') AS rolled FROM events ORDER BY recorded_at",
        duckdb: `SELECT strptime('2024-05-19 12:34:56+02:00', '%Y-%m-%d %H:%M:%S%z') AS parsed_tz, strptime('2024-01-01 00:30:00+02:00', '%Y-%m-%d %H:%M:%S%z') AS rolled FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT try_strptime('not a timestamp', '%Y-%m-%d') AS failed, try_strptime('2024-05-19', '%Y-%m-%d') AS parsed, try_strptime('2024-02-30', '%Y-%m-%d') AS out_of_range FROM events ORDER BY recorded_at",
        duckdb: `SELECT try_strptime('not a timestamp', '%Y-%m-%d') AS failed, try_strptime('2024-05-19', '%Y-%m-%d') AS parsed, try_strptime('2024-02-30', '%Y-%m-%d') AS out_of_range FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT strptime('epoch', '%Y') AS epoch, strptime(NULL, '%z') AS null_tz, strptime('2024', NULL) AS null_ts FROM events ORDER BY recorded_at",
        duckdb: `SELECT strptime('epoch', '%Y') AS epoch, strptime(NULL, '%z') AS null_tz, strptime('2024', NULL) AS null_ts FROM ${scan} ORDER BY recorded_at`,
      },
      // make_timestamp は日時の成分とエポックからのマイクロ秒から TIMESTAMP を作る。
      {
        ake: "SELECT make_timestamp(2024, 5, 19, 12, 34, 56.789123) AS parts, make_timestamp(2024, 1, 1, 24, 0, 0) AS next_day, make_timestamp(2024, 1, 1, 0, 0, 60.5) AS leap_second FROM events ORDER BY recorded_at",
        duckdb: `SELECT make_timestamp(2024, 5, 19, 12, 34, 56.789123) AS parts, make_timestamp(2024, 1, 1, 24, 0, 0) AS next_day, make_timestamp(2024, 1, 1, 0, 0, 60.5) AS leap_second FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT make_timestamp(1000000) AS micros, make_timestamp('1000000.9') AS from_text, make_timestamp('2024.5', 1, 1, 0, 0, 0) AS rounded_year FROM events ORDER BY recorded_at",
        duckdb: `SELECT make_timestamp(1000000) AS micros, make_timestamp('1000000.9') AS from_text, make_timestamp('2024.5', 1, 1, 0, 0, 0) AS rounded_year FROM ${scan} ORDER BY recorded_at`,
      },
      // DATE と TIME はリテラル、文字列とのキャスト、時間型とのキャストを比較する。
      {
        ake: "SELECT DATE '2024-05-19' AS d, DATE '0001-01-01 (BC)' AS bc, DATE '10000-01-01' AS large, TIME '12:34:56.789123' AS t, TIME '24:00:00' AS end_time FROM events ORDER BY recorded_at",
        duckdb: `SELECT DATE '2024-05-19' AS d, DATE '0001-01-01 (BC)' AS bc, DATE '10000-01-01' AS large, TIME '12:34:56.789123' AS t, TIME '24:00:00' AS end_time FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT CAST(DATE '2024-05-19' AS VARCHAR) AS date_text, CAST(TIME '12:34:56.789123' AS VARCHAR) AS time_text, CAST('2024-05-19' AS DATE) AS from_text, CAST('12:34:56.789123' AS TIME) AS time_from_text, CAST(DATE '2024-05-19' AS TIMESTAMP) AS ts, CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS DATE) AS d, CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS TIME) AS t FROM events ORDER BY recorded_at",
        duckdb: `SELECT CAST(DATE '2024-05-19' AS VARCHAR) AS date_text, CAST(TIME '12:34:56.789123' AS VARCHAR) AS time_text, CAST('2024-05-19' AS DATE) AS from_text, CAST('12:34:56.789123' AS TIME) AS time_from_text, CAST(DATE '2024-05-19' AS TIMESTAMP) AS ts, CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS DATE) AS d, CAST(TIMESTAMP '2024-05-19 12:34:56.789123' AS TIME) AS t FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT DATE '2024-05-19' = TIMESTAMP '2024-05-19 00:00:00' AS date_eq_ts, DATE '2024-05-19' = TIMESTAMPTZ '2024-05-19 00:00:00+00' AS date_eq_tstz, DATE '2024-05-19' < DATE '2024-05-20' AS date_lt, TIME '12:00:00' < TIME '13:00:00' AS time_lt, TIME '24:00:00' > TIME '23:59:59.999999' AS time_max FROM events ORDER BY recorded_at",
        duckdb: `SELECT DATE '2024-05-19' = TIMESTAMP '2024-05-19 00:00:00' AS date_eq_ts, DATE '2024-05-19' = TIMESTAMPTZ '2024-05-19 00:00:00+00' AS date_eq_tstz, DATE '2024-05-19' < DATE '2024-05-20' AS date_lt, TIME '12:00:00' < TIME '13:00:00' AS time_lt, TIME '24:00:00' > TIME '23:59:59.999999' AS time_max FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT min(DATE '2024-05-19') AS min_date, max(DATE '2024-05-20') AS max_date, arg_max(1, DATE '2024-05-19') AS arg, min(TIME '12:34:56') AS min_time, max(TIME '24:00:00') AS max_time FROM events",
        duckdb: `SELECT min(DATE '2024-05-19') AS min_date, max(DATE '2024-05-20') AS max_date, arg_max(1, DATE '2024-05-19') AS arg, min(TIME '12:34:56') AS min_time, max(TIME '24:00:00') AS max_time FROM ${scan}`,
      },
      // make_date と make_time は数値文字列と秒の繰り上げも含めて比較する。
      {
        ake: "SELECT make_date(2024, 5, 19) AS d, make_date(-1, 1, 1) AS bc, make_time(12, 34, 56.789123) AS t, make_time(24, 0, 0) AS end_time, make_time(0, 0, 60.5) AS carry FROM events ORDER BY recorded_at",
        duckdb: `SELECT make_date(2024, 5, 19) AS d, make_date(-1, 1, 1) AS bc, make_time(12, 34, 56.789123) AS t, make_time(24, 0, 0) AS end_time, make_time(0, 0, 60.5) AS carry FROM ${scan} ORDER BY recorded_at`,
      },
      {
        // DuckDB-Wasm は 60 秒の端数を 61 秒へ丸める make_time を拒否するため、
        // 繰り上がりは両方が受け付ける 60.5 秒で比較する。
        ake: "SELECT CAST(make_date('2024.5', '5.9', '19.4') AS VARCHAR) AS d, CAST(make_time('12.6', '34', '56.5') AS VARCHAR) AS t FROM events ORDER BY recorded_at",
        duckdb: `SELECT CAST(make_date('2024.5', '5.9', '19.4') AS VARCHAR) AS d, CAST(make_time('12.6', '34', '56.5') AS VARCHAR) AS t FROM ${scan} ORDER BY recorded_at`,
      },
      // last_day は DATE、TIMESTAMP、TIMESTAMPTZ から月末の DATE を返す。
      {
        ake: "SELECT last_day(DATE '2024-02-15') AS d, last_day(TIMESTAMP '2024-02-15 12:34:56') AS ts, last_day(TIMESTAMPTZ '2024-02-15 12:34:56+00') AS tstz, last_day(DATE '0001-01-01 (BC)') AS bc FROM events ORDER BY recorded_at",
        duckdb: `SELECT last_day(DATE '2024-02-15') AS d, last_day(TIMESTAMP '2024-02-15 12:34:56') AS ts, last_day(TIMESTAMPTZ '2024-02-15 12:34:56+00') AS tstz, last_day(DATE '0001-01-01 (BC)') AS bc FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT make_date(NULL, NULL, NULL) AS d, make_time(NULL, NULL, NULL) AS t, last_day(NULL) AS l FROM events ORDER BY recorded_at",
        duckdb: `SELECT make_date(NULL, NULL, NULL) AS d, make_time(NULL, NULL, NULL) AS t, last_day(NULL) AS l FROM ${scan} ORDER BY recorded_at`,
      },
      // INTERVAL の表記、演算、時間型との算術を比較する。
      // DuckDB-Wasm の INTERVAL は直接取り出せないため文字列へ変換する。
      {
        ake: "SELECT CAST(INTERVAL '1 month 2 days 3 hours' AS VARCHAR) AS iv, CAST(INTERVAL '1 month' + INTERVAL '2 days' AS VARCHAR) AS sum_iv, CAST(INTERVAL '1 hour' * 2.5 AS VARCHAR) AS mul_iv, CAST(TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '1 month' AS VARCHAR) AS month_end, CAST(DATE '2024-01-01' + INTERVAL '1 day' AS VARCHAR) AS date_add, CAST(DATE '2024-01-02' - DATE '2024-01-01' AS VARCHAR) AS date_diff, CAST(TIME '23:00:00' + INTERVAL '2 hours' AS VARCHAR) AS time_wrap, CAST(TIMESTAMPTZ '2024-01-02 00:00:00+00' - TIMESTAMPTZ '2024-01-01 00:00:00+00' AS VARCHAR) AS tstz_diff FROM events ORDER BY recorded_at",
        duckdb: `SELECT CAST(INTERVAL '1 month 2 days 3 hours' AS VARCHAR) AS iv, CAST(INTERVAL '1 month' + INTERVAL '2 days' AS VARCHAR) AS sum_iv, CAST(INTERVAL '1 hour' * 2.5 AS VARCHAR) AS mul_iv, CAST(TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '1 month' AS VARCHAR) AS month_end, CAST(DATE '2024-01-01' + INTERVAL '1 day' AS VARCHAR) AS date_add, CAST(DATE '2024-01-02' - DATE '2024-01-01' AS VARCHAR) AS date_diff, CAST(TIME '23:00:00' + INTERVAL '2 hours' AS VARCHAR) AS time_wrap, CAST(TIMESTAMPTZ '2024-01-02 00:00:00+00' - TIMESTAMPTZ '2024-01-01 00:00:00+00' AS VARCHAR) AS tstz_diff FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT INTERVAL '1 month' = INTERVAL '30 days' AS eq_month, INTERVAL '1 day' = INTERVAL '24 hours' AS eq_day, INTERVAL '1 month' < INTERVAL '31 days' AS lt_month FROM events ORDER BY recorded_at",
        duckdb: `SELECT INTERVAL '1 month' = INTERVAL '30 days' AS eq_month, INTERVAL '1 day' = INTERVAL '24 hours' AS eq_day, INTERVAL '1 month' < INTERVAL '31 days' AS lt_month FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT CAST(avg(x) AS VARCHAR) AS avg_iv FROM (SELECT INTERVAL '1 month' AS x FROM events UNION ALL SELECT INTERVAL '2 days' AS x FROM events) AS t",
        duckdb: `SELECT CAST(avg(x) AS VARCHAR) AS avg_iv FROM (SELECT INTERVAL '1 month' AS x FROM ${scan} UNION ALL SELECT INTERVAL '2 days' AS x FROM ${scan}) AS t`,
      },
      // AT TIME ZONE と timezone 関数を、夏時間の境界も含めて比較する。
      {
        ake: "SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS gap, CAST(TIMESTAMPTZ '2024-11-03 01:30:00+00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS fold, CAST(TIMESTAMPTZ '2024-07-01 00:00:00+00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS summer, CAST(timezone('Asia/Tokyo', TIMESTAMP '2024-01-01 00:00:00') AS VARCHAR) AS tokyo FROM events ORDER BY recorded_at",
        duckdb: `SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS gap, CAST(TIMESTAMPTZ '2024-11-03 01:30:00+00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS fold, CAST(TIMESTAMPTZ '2024-07-01 00:00:00+00' AT TIME ZONE 'America/New_York' AS VARCHAR) AS summer, CAST(timezone('Asia/Tokyo', TIMESTAMP '2024-01-01 00:00:00') AS VARCHAR) AS tokyo FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT timezone(TIMESTAMP '2024-01-01 00:00:00') AS tz_offset, timezone(TIMESTAMPTZ '2024-01-01 00:00:00+00') AS offset_tz FROM events ORDER BY recorded_at",
        duckdb: `SELECT timezone(TIMESTAMP '2024-01-01 00:00:00') AS tz_offset, timezone(TIMESTAMPTZ '2024-01-01 00:00:00+00') AS offset_tz FROM ${scan} ORDER BY recorded_at`,
      },
      // time_bucket を入力の型、offset、origin、タイムゾーン、文字列幅で比較する。
      // DuckDB-Wasm は time_bucket の TIME オーバーロードを持たないため、TIME は
      // Rust のテストで確かめる。
      {
        ake: "SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56') AS ts_day, time_bucket(INTERVAL '1 month', TIMESTAMP '2024-03-15 12:34:56') AS ts_month, time_bucket(INTERVAL '1 day', recorded_at) AS recorded_day, time_bucket(INTERVAL '1 day', recorded_at, 'Asia/Tokyo') AS recorded_tokyo FROM events ORDER BY recorded_at",
        duckdb: `SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56') AS ts_day, time_bucket(INTERVAL '1 month', TIMESTAMP '2024-03-15 12:34:56') AS ts_month, time_bucket(INTERVAL '1 day', recorded_at) AS recorded_day, time_bucket(INTERVAL '1 day', recorded_at, 'Asia/Tokyo') AS recorded_tokyo FROM ${scan} ORDER BY recorded_at`,
      },
      {
        ake: "SELECT time_bucket('1 day', TIMESTAMP '2024-01-15 12:34:56') AS text_width, time_bucket(INTERVAL '1 day', DATE '2024-01-15') AS date_bucket FROM events ORDER BY recorded_at",
        duckdb: `SELECT time_bucket('1 day', TIMESTAMP '2024-01-15 12:34:56') AS text_width, time_bucket(INTERVAL '1 day', DATE '2024-01-15') AS date_bucket FROM ${scan} ORDER BY recorded_at`,
      },
      // date_part と EXTRACT を DATE、TIME、INTERVAL に対して比較する。
      {
        ake: "SELECT date_part('year', INTERVAL '14 months') AS iv_year, date_part('quarter', INTERVAL '-14 months') AS iv_quarter, date_part('hour', INTERVAL '25 hours') AS iv_hour, date_part('epoch', INTERVAL '1 month') AS iv_epoch, date_part('day', DATE '2024-03-15') AS date_day, date_part('hour', TIME '12:34:56') AS time_hour, EXTRACT(month FROM DATE '2024-03-15') AS date_month FROM events ORDER BY recorded_at",
        duckdb: `SELECT date_part('year', INTERVAL '14 months') AS iv_year, date_part('quarter', INTERVAL '-14 months') AS iv_quarter, date_part('hour', INTERVAL '25 hours') AS iv_hour, date_part('epoch', INTERVAL '1 month') AS iv_epoch, date_part('day', DATE '2024-03-15') AS date_day, date_part('hour', TIME '12:34:56') AS time_hour, EXTRACT(month FROM DATE '2024-03-15') AS date_month FROM ${scan} ORDER BY recorded_at`,
      },
    ]);

    const result = await store.query("SELECT recorded_at FROM events ORDER BY recorded_at");
    const [column] = result.columns;
    if (column === undefined) {
      throw new Error("timestamp column is missing");
    }
    if (column.type !== "timestamptz") {
      throw new Error(`unexpected timestamp column type: type=${column.type}`);
    }
    const values = Array.from({ length: result.rowCount }, (_, index) => akeValueAt(column, index));
    return { compared, type: column.type, values };
  } finally {
    await duckdb.close().catch(() => {});
    await snapshot?.close().catch(() => {});
    await store.close().catch(() => {});
    await Store.destroy(directory).catch(() => {});
  }
}

/**
 * 現在時刻の式を確かめる
 *
 * DuckDB と比較できないため、同じクエリの中の一貫性と、実行時の実時刻との近さを
 * 確かめる。現在時刻は Store の論理壁時計からクエリごとに 1 度だけ読み取られる。
 */
async function currentTimeScenario(): Promise<Readonly<Record<string, unknown>>> {
  const directory = `sql-current-time-${crypto.randomUUID()}`;
  const store = await Store.open({
    directory,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable("events", { id: "int64" });
    table.append({ id: 1n });
    await store.commit();

    const before = Date.now();
    const result = await store.query(
      "SELECT now() AS now_ts, current_timestamp AS current_ts, transaction_timestamp() AS transaction_ts, get_current_timestamp() AS get_ts, localtimestamp AS local_ts, current_localtimestamp() AS local_ts2, current_date AS current_date_bare, current_date() AS current_date_call, today() AS today_call, localtime AS local_time, current_localtime() AS local_time2 FROM events LIMIT 1",
    );
    const after = Date.now();

    const expectedTypes: Readonly<Record<string, QueryColumnType>> = {
      now_ts: "timestamptz",
      current_ts: "timestamptz",
      transaction_ts: "timestamptz",
      get_ts: "timestamptz",
      local_ts: "timestamp",
      local_ts2: "timestamp",
      current_date_bare: "date",
      current_date_call: "date",
      today_call: "date",
      local_time: "time",
      local_time2: "time",
    };
    if (result.rowCount !== 1) {
      throw new Error(`現在時刻の結果が 1 行でない: actual=${result.rowCount}`);
    }
    const columns = new Map(result.columns.map((column) => [column.name, column]));
    for (const [name, expectedType] of Object.entries(expectedTypes)) {
      const column = columns.get(name);
      if (column === undefined) {
        throw new Error(`現在時刻のカラムが足りない: name=${name}`);
      }
      if (column.type !== expectedType) {
        throw new Error(
          `現在時刻の型が違う: name=${name}, expected=${expectedType}, actual=${column.type}`,
        );
      }
    }
    const valueOf = (name: string): string => {
      const column = columns.get(name);
      if (column === undefined) {
        throw new Error(`現在時刻のカラムが足りない: name=${name}`);
      }
      const value = akeValueAt(column, 0);
      if (typeof value !== "string") {
        throw new TypeError(`現在時刻の値が文字列でない: name=${name}, type=${typeof value}`);
      }
      return value;
    };

    const nowText = valueOf("now_ts");
    const nowMicros = BigInt(nowText);
    // 同じクエリの中の現在時刻は、どの書き方でも同じ instant になる。
    for (const name of ["current_ts", "transaction_ts", "get_ts", "local_ts", "local_ts2"]) {
      if (valueOf(name) !== nowText) {
        throw new Error(`同じクエリの現在時刻が一致しない: name=${name}, now=${nowText}`);
      }
    }
    const microsPerDay = 86_400_000_000n;
    const currentDate = valueOf("current_date_bare");
    const expectedDate = (nowMicros / microsPerDay).toString();
    for (const name of ["current_date_call", "today_call"]) {
      if (valueOf(name) !== currentDate || currentDate !== expectedDate) {
        throw new Error(
          `現在日付が一致しない: name=${name}, expected=${expectedDate}, actual=${valueOf(name)}`,
        );
      }
    }
    const localTime = valueOf("local_time");
    const expectedTime = (nowMicros % microsPerDay).toString();
    if (localTime !== expectedTime || valueOf("local_time2") !== expectedTime) {
      throw new Error(
        `現在時刻の時刻成分が一致しない: expected=${expectedTime}, localtime=${localTime}, current_localtime=${valueOf("local_time2")}`,
      );
    }
    // 現在時刻はエンジンの論理壁時計から取る。クエリの実行前後で挟んだ実時刻と
    // 比べ、分単位でずれていないことを確かめる。
    const tolerance = 60_000;
    if (
      nowMicros < BigInt(before - tolerance) * 1000n ||
      nowMicros > BigInt(after + tolerance) * 1000n
    ) {
      throw new Error(
        `現在時刻が実行時の実時刻から離れている: now=${nowText}, before=${before}, after=${after}`,
      );
    }
    // 別のクエリでは時刻が戻らない。
    const second = await store.query("SELECT now() AS now_ts FROM events LIMIT 1");
    const [secondColumn] = second.columns;
    if (secondColumn === undefined) {
      throw new Error("2 回目の現在時刻のカラムがない");
    }
    const secondValue = akeValueAt(secondColumn, 0);
    if (typeof secondValue !== "string") {
      throw new TypeError(`2 回目の現在時刻が文字列でない: type=${typeof secondValue}`);
    }
    const secondMicros = BigInt(secondValue);
    if (secondMicros < nowMicros) {
      throw new Error(`2 回目の現在時刻が戻っている: first=${nowText}, second=${secondValue}`);
    }
    return {
      now: nowText,
      currentDate,
      localTime,
      types: expectedTypes,
      second: secondValue,
    };
  } finally {
    await store.close().catch(() => {});
    await Store.destroy(directory).catch(() => {});
  }
}

/** FROM のない SELECT と VALUES のシナリオ */
async function fromlessScenario(): Promise<Readonly<Record<string, unknown>>> {
  const directory = `sql-fromless-${crypto.randomUUID()}`;
  const store = await Store.open({
    directory,
    compaction: { automatic: false },
  });
  const duckdb = new DuckDbIceberg();
  try {
    await duckdb.open();
    const queries: readonly QueryPair[] = [
      { ake: "SELECT 1 AS one", duckdb: "SELECT 1 AS one" },
      {
        ake: "SELECT 1 + 1 AS two, lower('ABC') AS low",
        duckdb: "SELECT 1 + 1 AS two, lower('ABC') AS low",
      },
      { ake: "SELECT 1 AS x WHERE false", duckdb: "SELECT 1 AS x WHERE false" },
      { ake: "SELECT count(*) AS n", duckdb: "SELECT count(*) AS n" },
      {
        ake: "SELECT count(*) AS n WHERE false",
        duckdb: "SELECT count(*) AS n WHERE false",
      },
      {
        ake: "SELECT row_number() OVER () AS rn, sum(1) OVER () AS s",
        duckdb: "SELECT row_number() OVER () AS rn, sum(1) OVER () AS s",
      },
      { ake: "VALUES (1, 'a'), (2, 'b')", duckdb: "VALUES (1, 'a'), (2, 'b')" },
      {
        ake: "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y) ORDER BY x",
        duckdb: "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y) ORDER BY x",
      },
      {
        ake: "WITH v AS (VALUES (1), (2)) SELECT * FROM v ORDER BY col0",
        duckdb: "WITH v AS (VALUES (1), (2)) SELECT * FROM v ORDER BY col0",
      },
      {
        ake: "SELECT * FROM (VALUES (1)) AS t(x) JOIN (VALUES (1)) AS u(y) ON t.x = u.y",
        duckdb: "SELECT * FROM (VALUES (1)) AS t(x) JOIN (VALUES (1)) AS u(y) ON t.x = u.y",
      },
    ];
    const compared = await compareQueries(store, duckdb, queries);
    return { compared };
  } finally {
    await duckdb.close().catch(() => {});
    await store.close().catch(() => {});
    await Store.destroy(directory).catch(() => {});
  }
}

/** すべてのシナリオを実行する */
async function runAll(): Promise<readonly SqlScenarioResult[]> {
  return [
    await runScenario("basic", basicScenario),
    await runScenario("timestamp", timestampScenario),
    await runScenario("currentTime", currentTimeScenario),
    await runScenario("fromless", fromlessScenario),
  ];
}

declare global {
  interface Window {
    sqlExperiment: {
      runAll: () => Promise<readonly SqlScenarioResult[]>;
    };
  }
}

window.sqlExperiment = { runAll };

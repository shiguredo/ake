// ake で書いた Parquet から Iceberg のメタデータを組み立て、IndexedDB に置いた
// メタデータと OPFS の File を DuckDB-Wasm の仮想ファイルシステムへ登録して読む。
//
// 検証したいこと:
// - OPFS を DuckDB に直接開かせず、registerFileBuffer() と registerFileHandle() だけで読める
// - メタデータを IndexedDB に置き、トランザクションで公開できる
// - 複数セグメント、全データ型、NULL、複数テーブル、空のテーブルを扱える
// - コンパクションで OPFS のファイルを消すと、登録済みの File は失効する
// - 読み取り中は Web Locks の共有ロックで守り、コンパクションは排他ロックを取る
// - 2 つのタブから同じテーブルを同時に読める

// 複数のシナリオを 1 つのページで動かすため、依存が多くなる
// oxlint-disable import/max-dependencies

import type {
  CompactionResult,
  JsonSchema,
  PartitionDefinition,
  PartitionSpec,
  Schema,
  Table,
} from "@shiguredo/ake";
import {
  PartitionSpecMismatchError,
  SchemaMismatchError,
  SnapshotOpenError,
  Store as PublicStore,
  TableKindMismatchError,
  UnsupportedFormatError,
} from "@shiguredo/ake";
import {
  buildIcebergJsonTable,
  buildIcebergTable,
  readParquetFooter,
  writeIcebergTable,
} from "@shiguredo/ake/api";
import type { IcebergTableData } from "@shiguredo/ake/api";

import {
  CATALOG_VERSION,
  lastUpdatedMsOf,
  openCatalog,
  toIcebergCatalogRecord,
} from "../src/iceberg/catalog.ts";
import type { CatalogRecord, IcebergCatalog } from "../src/iceberg/catalog.ts";
import {
  fieldIdsOfMetadata,
  partitionSpecsOfMetadata,
  userFieldsOfMetadata,
} from "../src/iceberg/catalog_schema.ts";
import {
  buildDeleteSnapshot,
  buildIcebergFromFields,
  resolvedSchemaOf,
} from "../src/iceberg/export.ts";
import { destroyIcebergStorage } from "../src/iceberg/gc.ts";
import {
  IcebergStore,
  SnapshotAtNotFoundError,
  SnapshotVersionNotFoundError,
  openIcebergStoreInternal,
  snapshotHistoryOf,
} from "../src/iceberg/store.ts";
import type {
  CatalogSnapshot,
  IcebergStoreInternalOptions,
  IcebergStoreOptions,
} from "../src/iceberg/store.ts";
import { storeLockName } from "../src/lock.ts";
import { IndexedDbPushStateStore } from "../src/remote/push_state.ts";
import { fieldsOf } from "../src/schema.ts";
import {
  Store,
  isStoreTableKindMismatchError,
  openConfiguredStore,
  storeInternalOperations,
} from "../src/store.ts";
import { CAPACITY_BOUNDARY_MARGIN_MS } from "./capacity.ts";
import { DuckDbIceberg } from "./iceberg/duckdb.ts";
import {
  deleteOpfsFile,
  gcOrphans,
  listOpfsFiles,
  readOpfsFile,
  writeOpfsFile,
} from "./iceberg/opfs.ts";

/** E2E テストで、公開設定と内部設定をまとめて渡すための型 */
type TestStoreOptions = IcebergStoreOptions & IcebergStoreInternalOptions;

/** E2E テストで、公開設定と内部設定を分けて Iceberg Store を開く */
function openTestStore(options: TestStoreOptions): Promise<IcebergStore> {
  const {
    catalogName,
    autoCommit,
    snapshotRetention,
    batchIntervalMs,
    initialWallOffsetMs,
    tickIntervalMs,
    beforeSchemaRewrite,
    ...publicOptions
  } = options;
  return openIcebergStoreInternal(publicOptions, {
    ...(catalogName === undefined ? {} : { catalogName }),
    ...(autoCommit === undefined ? {} : { autoCommit }),
    ...(snapshotRetention === undefined ? {} : { snapshotRetention }),
    ...(batchIntervalMs === undefined ? {} : { batchIntervalMs }),
    ...(initialWallOffsetMs === undefined ? {} : { initialWallOffsetMs }),
    ...(tickIntervalMs === undefined ? {} : { tickIntervalMs }),
    ...(beforeSchemaRewrite === undefined ? {} : { beforeSchemaRewrite }),
  });
}

/** 容量の上限の試験で共通に使うストアの設定 */
function capacityTestOptionsOf(directory: string, catalogName: string) {
  return {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    unsupportedOptions: { backgroundTaskIntervalMs: 3_600_000 },
  };
}

/** 実験のシナリオ 1 つ分の結果 */
export interface ScenarioResult {
  /** シナリオの名前 */
  readonly name: string;
  /** 成功したかどうか */
  readonly ok: boolean;
  /** 成功したときの詳細 */
  readonly details: Readonly<Record<string, unknown>>;
  /** 失敗したときのエラー */
  readonly error: string | undefined;
}

/** 基本のテーブルの名前 */
const BASIC_TABLE = "events";

/** JSON テーブルの名前 */
const JSON_TABLE = "json_logs";

/** JSON テーブルのスキーマ */
const JSON_SCHEMA = {
  columns: {
    event_time: { key: "time", type: "timestampRfc3339" },
    sampled_at: { key: "ts", type: "timestampUnixMilliseconds?" },
    status: { key: "status", type: "int64?" },
  },
  payload: "payload",
} as const satisfies JsonSchema;

/**
 * 共有しているエンジンの JSON テーブルの登録とスキーマが違う定義
 *
 * 型付きカラムの型を変え、カラム定義の不一致を作る。partition spec は JSON_SCHEMA と
 * 同じ hour であり、不一致の原因がスキーマだけであることを分かるようにしてある。
 */
const JSON_MISMATCH_SCHEMA = {
  columns: {
    ...JSON_SCHEMA.columns,
    status: { key: "status", type: "string?" },
  },
  payload: JSON_SCHEMA.payload,
} as const satisfies JsonSchema;

/**
 * 共有しているエンジンの JSON テーブルの登録と、payload のカラム名だけが違う定義
 *
 * スキーマの照合は payload のカラム名も含む。payload だけを変えた登録も、partition spec
 * ではなくスキーマの不一致として拒否されることを確かめる。
 */
const JSON_PAYLOAD_MISMATCH_SCHEMA = {
  columns: JSON_SCHEMA.columns,
  payload: "body",
} as const satisfies JsonSchema;

/**
 * 共有しているエンジンの JSON テーブルの登録と、Shredding するキーだけが違う定義
 *
 * status は NULL を許容する int64 であるため、Shredding に指定できる。Shredding の構成も
 * スキーマの照合に含まれるため、構成だけを変えた登録もスキーマの不一致として拒否される。
 */
const JSON_SHREDDED_MISMATCH_SCHEMA = {
  columns: JSON_SCHEMA.columns,
  payload: JSON_SCHEMA.payload,
  shredded: ["status"],
} as const satisfies JsonSchema;

/** 基本のテーブルのスキーマ */
const BASIC_SCHEMA = {
  id: "int32",
  value: "float64",
  name: "string",
} as const;

/** __proto__ と同名のカラムを持つテーブルの名前 */
const PROTOTYPE_TABLE = "prototype_events";

/**
 * Object.prototype と同名のカラムを持つスキーマ
 *
 * `__proto__` はオブジェクトリテラルの通常のキーでは自身のプロパティにならないため、
 * 計算したキーで指定する。`toString` と `constructor` は代入で自身のプロパティになるが、
 * 行の組み立てが通常のオブジェクトのままであることを確かめるために加えてある。
 */
const PROTOTYPE_COLUMN_SCHEMA = {
  id: "int32",
  ["__proto__"]: "string",
  toString: "string?",
  constructor: "string?",
} as const;

/** PROTOTYPE_COLUMN_SCHEMA の行。__proto__ も計算したキーで指定する */
const PROTOTYPE_COLUMN_ROWS = [
  { id: 1, ["__proto__"]: "first", toString: "t1", constructor: "c1" },
  { id: 2, ["__proto__"]: "second", toString: "t2", constructor: "c2" },
] as const;

/** 種別の衝突を確かめる、先にスカラーカラムのテーブルとして登録する名前 */
const KIND_MISMATCH_SCALAR_TABLE = "kind_mismatch_scalar";

/** 種別の衝突を確かめる、先に JSON テーブルとして登録する名前 */
const KIND_MISMATCH_JSON_TABLE = "kind_mismatch_json";

/** 末尾へカラムを追加したスキーマ。別のタブがカラムを追加した状況を作るために使う */
const EXTENDED_SCHEMA = {
  ...BASIC_SCHEMA,
  note: "string?",
} as const;

/** EXTENDED_SCHEMA に、さらに NULL を許容するカラムを追加したスキーマ */
const FURTHER_EXTENDED_SCHEMA = {
  ...EXTENDED_SCHEMA,
  extra: "int32?",
} as const;

/**
 * NULL を許容しないカラムを追加したスキーマ
 *
 * 追加したカラムは、それ以前の行を既定値で埋めなければならない。複数タブの初回登録と、
 * 初回 commit 前の再登録で、既定値が失われないことを確かめるために使う。
 */
const REQUIRED_EXTENDED_SCHEMA = {
  ...BASIC_SCHEMA,
  note: "string",
  level: "int32",
} as const;

/** REQUIRED_EXTENDED_SCHEMA で追加したカラムの既定値 */
const REQUIRED_EXTENDED_DEFAULTS = { note: "backfilled", level: 42 } as const;

/**
 * Object.prototype と同名の必須カラムを追加したスキーマ
 *
 * 既定値の有無を継承したプロパティで判定すると、`toString` では
 * `Object.prototype.toString` が既定値として見えてしまい、既定値が無いのに登録が通る。
 * ワーカーと高レベル API が自身のプロパティだけを見ることを確かめるために使う。
 */
const PROTOTYPE_EXTENDED_SCHEMA = {
  ...BASIC_SCHEMA,
  toString: "string",
} as const;

/** PROTOTYPE_EXTENDED_SCHEMA で追加したカラムの正しい既定値 */
const PROTOTYPE_EXTENDED_DEFAULTS = { toString: "backfilled" } as const;

/**
 * Object.prototype と同名の、NULL を許容するカラムを追加したスキーマ
 *
 * NULL を許容するため既定値は要らない。commit 時の書き直しで wasm へ既定値を渡す経路が、
 * 継承した Object.prototype.toString を既定値と取り違えないことを確かめるために使う。
 */
const PROTOTYPE_NULLABLE_SCHEMA = {
  ...BASIC_SCHEMA,
  toString: "string?",
  ["__proto__"]: "string?",
} as const;

/**
 * 共有しているエンジンの登録と末尾への追加でない関係にあるスキーマ
 *
 * 初回の登録で互換でないスキーマを渡した場合の契約を確かめるために使う。
 */
const INCOMPATIBLE_SCHEMA = {
  id: "int64",
  value: "float64",
  name: "string",
} as const;

/** 全データ型のテーブルの名前 */
const TYPES_TABLE = "types";

/** 全データ型のテーブルのスキーマ */
const TYPES_SCHEMA = {
  flag: "boolean",
  i32: "int32",
  i64: "int64",
  f32: "float32",
  f64: "float64",
  data: "binary",
  text: "string",
  maybe: "int32?",
} as const;

/** 2 つ目のテーブルの名前 */
const METRICS_TABLE = "metrics";

/** 2 つ目のテーブルのスキーマ */
const METRICS_SCHEMA = {
  label: "string",
  amount: "int64",
} as const;

/** metadata から読み取った、スキーマの ID の概要 */
interface SchemaSummary {
  readonly schemaCount: number;
  readonly currentSchemaId: number;
  readonly schemaIds: readonly number[];
  readonly historySchemaIds: readonly number[];
}

/** metadata から、スキーマの ID と、履歴のスナップショットが使ったスキーマ ID を読む */
function schemasOfMetadata(metadataBytes: Uint8Array): SchemaSummary {
  const schemaIds: number[] = [];
  const historySchemaIds: number[] = [];
  let schemaCount = -1;
  let currentSchemaId = -1;
  const metadata: unknown = JSON.parse(new TextDecoder().decode(metadataBytes));
  if (typeof metadata !== "object" || metadata === null) {
    return { schemaCount, currentSchemaId, schemaIds, historySchemaIds };
  }
  const schemas: unknown = Reflect.get(metadata, "schemas");
  if (Array.isArray(schemas)) {
    schemaCount = schemas.length;
    for (const schema of schemas) {
      if (typeof schema === "object" && schema !== null) {
        const id: unknown = Reflect.get(schema, "schema-id");
        if (typeof id === "number") {
          schemaIds.push(id);
        }
      }
    }
  }
  const current: unknown = Reflect.get(metadata, "current-schema-id");
  if (typeof current === "number") {
    currentSchemaId = current;
  }
  const snapshots: unknown = Reflect.get(metadata, "snapshots");
  if (Array.isArray(snapshots)) {
    for (const entry of snapshots) {
      if (typeof entry === "object" && entry !== null) {
        const id: unknown = Reflect.get(entry, "schema-id");
        if (typeof id === "number") {
          historySchemaIds.push(id);
        }
      }
    }
  }
  return { schemaCount, currentSchemaId, schemaIds, historySchemaIds };
}

/** カタログに記録されている、テーブルの現在のバージョンを返す */
async function currentVersionOf(store: IcebergStore, table: string): Promise<number> {
  const snapshot = await store.snapshot();
  try {
    return snapshot.records.get(table)?.version ?? -1;
  } finally {
    await snapshot.close();
  }
}

/** 実験ごとに一意なストアのディレクトリ名を作る */
function newDirectory(prefix: string): string {
  return `iceberg-${prefix}-${crypto.randomUUID()}`;
}

/** ストアのディレクトリに対応するカタログの名前を作る */
function catalogNameOf(directory: string): string {
  return `ake-iceberg-${directory}`;
}

/** 容量の判定に使う、カタログの現行版の状態 */
interface CapacityCatalogState {
  /** データファイルの合計サイズ */
  readonly dataBytes: bigint;
  /** パーティションの開始時刻ごとのデータファイルの合計 */
  readonly windows: Map<number, bigint>;
  /** データファイルの数 */
  readonly dataFileCount: number;
  /** 一意な Puffin ファイルの合計サイズ */
  readonly puffinBytes: bigint;
  /** 一意な Puffin ファイルのパス */
  readonly puffinPaths: readonly string[];
}

/** カタログの現行版から、時間ウィンドウごとのデータ量と Puffin の情報を読む */
async function capacityCatalogStateOf(
  directory: string,
  table: string,
): Promise<CapacityCatalogState> {
  const catalog = await openCatalog(catalogNameOf(directory));
  try {
    const current = await catalog.load(table);
    if (current === undefined) {
      throw new Error("容量の判定前にカタログのレコードがない");
    }
    let dataBytes = 0n;
    const windows = new Map<number, bigint>();
    for (const file of current.dataFiles) {
      dataBytes += BigInt(file.sizeInBytes);
      if (file.partitionStartMs !== undefined) {
        windows.set(
          file.partitionStartMs,
          (windows.get(file.partitionStartMs) ?? 0n) + BigInt(file.sizeInBytes),
        );
      }
    }
    // Puffin は複数の削除ベクターを 1 ファイルに持つため、パスごとに 1 回だけ数える
    const puffins = new Map<string, bigint>();
    for (const file of current.deleteFiles ?? []) {
      puffins.set(file.puffinRelativePath, BigInt(file.puffinSizeInBytes));
    }
    let puffinBytes = 0n;
    for (const size of puffins.values()) {
      puffinBytes += size;
    }
    return {
      dataBytes,
      windows,
      dataFileCount: current.dataFiles.length,
      puffinBytes,
      puffinPaths: [...puffins.keys()],
    };
  } finally {
    catalog.close();
  }
}

/** カタログに保存されている、容量で落とした時間ウィンドウの記録を返す */
async function retiredCapacityWindowsOf(directory: string) {
  const catalog = await openCatalog(catalogNameOf(directory));
  try {
    return await catalog.loadRetiredCapacityWindows();
  } finally {
    catalog.close();
  }
}

/** 時間ウィンドウの開始時刻を昇順で返す */
function windowStartsOf(state: CapacityCatalogState): readonly number[] {
  return [...state.windows.keys()].toSorted((left, right) => left - right);
}

/**
 * カタログのレコードの metadata.json から、現在の spec ID と spec の履歴の数を読む
 *
 * commit が公開した default-spec-id と、エンジンが新しい行の書き込みに使っている spec が
 * 一致するかを確かめるために使う。
 */
function partitionMetadataStateOf(record: CatalogRecord): {
  readonly defaultSpecId: number | undefined;
  readonly specCount: number;
} {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(record.metadataBytes));
  } catch {
    parsed = undefined;
  }
  const value: unknown =
    typeof parsed === "object" && parsed !== null
      ? Reflect.get(parsed, "default-spec-id")
      : undefined;
  const specs = partitionSpecsOfMetadata(record.metadataBytes);
  return {
    defaultSpecId: typeof value === "number" ? value : undefined,
    specCount: specs === undefined ? -1 : specs.length,
  };
}

/** Arrow の行から、指定したカラムの値を読む */
function readValue(row: unknown, column: string): unknown {
  if (typeof row !== "object" || row === null) {
    throw new Error(`unexpected row: column=${column}, row=${String(row)}`);
  }
  return Reflect.get(row, column);
}

/** Parquet の物理行に書かれたパーティション開始時刻を、カタログの記録と照合する */
function assertPhysicalPartitionStart(
  file: CatalogRecord["dataFiles"][number],
  row: unknown,
): void {
  const physicalStart = readNumber(row, "physical_partition_start_ms");
  if (file.partitionStartMs !== undefined && physicalStart !== file.partitionStartMs) {
    throw new Error(
      `物理パーティション開始時刻が一致しない: パス=${file.relativePath}, 期待=${file.partitionStartMs}, 実際=${physicalStart}`,
    );
  }
}

/** Arrow の行から、数値のカラムを読む */
function readNumber(row: unknown, column: string): number {
  const value = readValue(row, column);
  if (typeof value === "number") {
    return value;
  }
  if (typeof value === "bigint") {
    return Number(value);
  }
  throw new Error(`unexpected numeric value: column=${column}, value=${String(value)}`);
}

/** 読み取った行から、ID を昇順に取り出す */
function idsOf(rows: readonly Readonly<Record<string, unknown>>[]): number[] {
  return rows.map((row) => Number(row["id"])).toSorted((left, right) => left - right);
}

/**
 * 読み取った行から、ID と、スキーマの拡張で追加した 2 つのカラムを ID の昇順で取り出す
 *
 * スキーマを広げた後の行が、追加したカラムの既定値で埋まっているかを確かめるために使う。
 * 行の順序はカタログのデータファイルの順序で決まるため、ID で並べ直す。
 */
function summarizedRowsOf(
  rows: readonly Readonly<Record<string, unknown>>[],
): readonly { readonly id: number; readonly note: string; readonly level: number }[] {
  return rows
    .map((row) => ({
      id: Number(row["id"]),
      note: String(row["note"]),
      level: Number(row["level"]),
    }))
    .toSorted((left, right) => left.id - right.id);
}

/**
 * 読み取った行から、ID と Object.prototype と同名のカラムを ID の昇順で取り出す
 *
 * `toString` や `__proto__` と同名のカラムが、継承したプロパティではなく保存した値として読めるかを
 * 確かめるために使う。
 */
function prototypeSummarizedRowsOf(
  rows: readonly Readonly<Record<string, unknown>>[],
): readonly { readonly id: number; readonly toString: string; readonly prototype?: string }[] {
  return rows
    .map((row) => {
      // 継承した Object.prototype.toString を読まないよう、自身のプロパティだけを見る
      const value = Object.hasOwn(row, "toString") ? row["toString"] : undefined;
      const prototype: unknown = Object.hasOwn(row, "__proto__") ? row["__proto__"] : undefined;
      return {
        id: Number(row["id"]),
        // NULL の行は、空文字列の値と区別できるよう "<null>" にする
        toString: typeof value === "string" ? value : "<null>",
        // __proto__ を持つスキーマでは、NULL とカラム自体の欠落も区別する。
        ...(Object.hasOwn(row, "__proto__")
          ? { prototype: typeof prototype === "string" ? prototype : "<null>" }
          : {}),
      };
    })
    .toSorted((left, right) => left.id - right.id);
}

/** Arrow の行から、整数のカラムを文字列として読む */
function readIntegerString(row: unknown, column: string): string {
  const value = readValue(row, column);
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "number") {
    return String(value);
  }
  if (typeof value === "string") {
    return value;
  }
  throw new Error(`unexpected integer value: column=${column}, value=${String(value)}`);
}

/** 値を、JSON にできる文字列にする。null と undefined は undefined にする */
function textOf(value: unknown): string | undefined {
  if (value === null || value === undefined) {
    return;
  }
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "bigint") {
    return String(value);
  }
  return JSON.stringify(value);
}

/** エラーを短い文字列にする */
function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}

/** エラーの名前を返す。名前を持たない場合は種類を表す文字列を返す */
function errorNameOf(error: unknown): string {
  return error instanceof Error ? error.name : typeof error;
}

/** オブジェクトから、キーで値を unknown として読む */
function propertyOf(value: unknown, key: string): unknown {
  if (typeof value !== "object" || value === null) {
    return undefined;
  }
  const property: unknown = Reflect.get(value, key);
  return property;
}

/** ストアを閉じて、ディレクトリを削除する */
async function closeStore(store: Store, directory: string): Promise<void> {
  await store.close();
  try {
    await Store.destroy(directory);
  } catch {
    // 後始末の失敗は、シナリオの結果を変えない
  }
}

/**
 * 自動コミットがスナップショットを開いている間は、閉じるまで待ってからコミットする。
 */
async function commitWhenIdle(store: IcebergStore): Promise<void> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    try {
      await store.commit();
      return;
    } catch (error) {
      if (!(error instanceof SnapshotOpenError)) {
        throw error;
      }
      await sleep(50);
    }
  }
  throw new Error("timed out waiting for automatic commit to close its snapshot");
}

/**
 * 自動コミットがスナップショットを開いている間は、閉じるまで待ってからコンパクションする。
 */
async function compactWhenIdle(store: IcebergStore): Promise<CompactionResult> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    try {
      return await store.compact();
    } catch (error) {
      if (!(error instanceof SnapshotOpenError)) {
        throw error;
      }
      await sleep(50);
    }
  }
  throw new Error("timed out waiting for automatic commit to close its snapshot");
}

/** 組み立てた Iceberg テーブルを IndexedDB に公開し、読み戻す */
async function publishAndLoad(directory: string, built: IcebergTableData): Promise<CatalogRecord> {
  const catalog = await openCatalog(catalogNameOf(directory));
  try {
    await catalog.publish(toIcebergCatalogRecord(built));
    const record = await catalog.load(built.tablePath.split("/").at(-1) ?? "");
    if (record === undefined) {
      throw new Error(`catalog record is missing: table=${built.tablePath}`);
    }
    return record;
  } finally {
    catalog.close();
  }
}

/** Iceberg のテーブルを仮想 FS に登録して、集計を 1 つ実行する */
async function queryRecord(
  record: CatalogRecord,
  files: readonly File[],
  select: string,
  deleteFiles: readonly { readonly path: string; readonly file: File }[] = [],
): Promise<readonly unknown[]> {
  const duckdb = new DuckDbIceberg();
  await duckdb.open();
  try {
    await duckdb.register(record, files, deleteFiles);
    return await duckdb.scan(record.tablePath, record.version, select);
  } finally {
    await duckdb.close();
  }
}

/** 基本のシナリオ */
async function basicScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("basic");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();

    const snapshot = await store.snapshot();
    const built = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const record = await publishAndLoad(directory, built);
    const rows = await queryRecord(
      record,
      built.dataFiles.map((file) => file.file),
      "count(*) AS count, sum(value) AS total",
    );
    const [row] = rows;
    return {
      count: readNumber(row, "count"),
      total: readNumber(row, "total"),
      dataFiles: record.dataFiles.length,
      metadataBytes: record.metadataBytes.length,
      metadataMatches: record.metadataBytes.length === built.metadataBytes.length,
      manifestMatches: record.manifestBytes.length === built.manifestBytes.length,
    };
  } finally {
    await closeStore(store, directory);
  }
}

/** 複数セグメントのシナリオ */
async function multiSegmentScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("segments");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();
    table.append({ id: 4, value: 5.5, name: "delta" });
    table.append({ id: 5, value: 6.5, name: "epsilon" });
    table.append({ id: 6, value: 8, name: "zeta" });
    await store.commit();

    const snapshot = await store.snapshot();
    const built = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const record = await publishAndLoad(directory, built);
    const rows = await queryRecord(
      record,
      built.dataFiles.map((file) => file.file),
      "count(*) AS count, count(DISTINCT id) AS ids, sum(value) AS total",
    );
    const [row] = rows;
    return {
      count: readNumber(row, "count"),
      ids: readNumber(row, "ids"),
      total: readNumber(row, "total"),
      dataFiles: record.dataFiles.length,
    };
  } finally {
    await closeStore(store, directory);
  }
}

/** 全データ型と NULL のシナリオ */
async function allTypesScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("types");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(TYPES_TABLE, TYPES_SCHEMA);
    table.append({
      flag: true,
      i32: -1,
      i64: 9_007_199_254_740_993n,
      f32: 1.5,
      f64: 2.25,
      data: new Uint8Array([1, 2, 3]),
      text: "あ",
      maybe: 7,
    });
    table.append({
      flag: false,
      i32: 2,
      i64: -2n,
      f32: -0.5,
      f64: 4.5,
      data: new Uint8Array([4, 5]),
      text: "い",
    });
    await store.commit();

    const snapshot = await store.snapshot();
    const built = await buildIcebergFromFields({
      directory,
      table: TYPES_TABLE,
      ...resolvedSchemaOf(fieldsOf(TYPES_SCHEMA), store.fieldIdsOf(TYPES_TABLE)),
      snapshot,
      version: 1,
    });
    const record = await publishAndLoad(directory, built);
    const rows = await queryRecord(
      record,
      built.dataFiles.map((file) => file.file),
      `count(*) AS count,
       count(maybe) AS non_null,
       CAST(sum(CASE WHEN flag THEN 1 ELSE 0 END) AS BIGINT) AS true_count,
       CAST(sum(i32) AS BIGINT) AS i32_sum,
       CAST(sum(i64) AS BIGINT) AS i64_sum,
       sum(f32) AS f32_sum,
       sum(f64) AS f64_sum,
       CAST(sum(octet_length(data)) AS BIGINT) AS data_bytes,
       CAST(sum(length(text)) AS BIGINT) AS text_length`,
    );
    const [row] = rows;
    return {
      count: readNumber(row, "count"),
      nonNull: readNumber(row, "non_null"),
      trueCount: readNumber(row, "true_count"),
      i32Sum: readIntegerString(row, "i32_sum"),
      i64Sum: readIntegerString(row, "i64_sum"),
      f32Sum: readNumber(row, "f32_sum"),
      f64Sum: readNumber(row, "f64_sum"),
      dataBytes: readIntegerString(row, "data_bytes"),
      textLength: readIntegerString(row, "text_length"),
    };
  } finally {
    await closeStore(store, directory);
  }
}

/** 空のテーブルのシナリオ */
async function emptyTableScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("empty");
  const store = await Store.open({ directory });
  try {
    await store.table(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();

    const snapshot = await store.snapshot();
    const built = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const record = await publishAndLoad(directory, built);
    const rows = await queryRecord(record, [], "count(*) AS count");
    const [row] = rows;
    return {
      count: readNumber(row, "count"),
      dataFiles: record.dataFiles.length,
    };
  } finally {
    await closeStore(store, directory);
  }
}

/** 複数テーブルのシナリオ */
async function multiTableScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("tables");
  const store = await Store.open({ directory });
  try {
    const events = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    events.append({ id: 1, value: 1.5, name: "alpha" });
    events.append({ id: 2, value: 2.5, name: "beta" });
    events.append({ id: 3, value: 4, name: "gamma" });
    const metrics = await store.table(METRICS_TABLE, METRICS_SCHEMA);
    metrics.append({ label: "a", amount: 10n });
    metrics.append({ label: "b", amount: 20n });
    await store.commit();

    const snapshot = await store.snapshot();
    const builtEvents = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const builtMetrics = await buildIcebergFromFields({
      directory,
      table: METRICS_TABLE,
      ...resolvedSchemaOf(fieldsOf(METRICS_SCHEMA), store.fieldIdsOf(METRICS_TABLE)),
      snapshot,
      version: 1,
    });
    const records = await (async () => {
      const catalog = await openCatalog(catalogNameOf(directory));
      try {
        await catalog.publishMany([
          toIcebergCatalogRecord(builtEvents),
          toIcebergCatalogRecord(builtMetrics),
        ]);
        const eventsRecord = await catalog.load(BASIC_TABLE);
        const metricsRecord = await catalog.load(METRICS_TABLE);
        if (eventsRecord === undefined || metricsRecord === undefined) {
          throw new Error("catalog records are missing");
        }
        return { eventsRecord, metricsRecord };
      } finally {
        catalog.close();
      }
    })();

    const duckdb = new DuckDbIceberg();
    await duckdb.open();
    try {
      await duckdb.register(
        records.eventsRecord,
        builtEvents.dataFiles.map((file) => file.file),
      );
      await duckdb.register(
        records.metricsRecord,
        builtMetrics.dataFiles.map((file) => file.file),
      );
      const eventRows = await duckdb.scan(
        records.eventsRecord.tablePath,
        records.eventsRecord.version,
        "count(*) AS count, sum(value) AS total",
      );
      const metricRows = await duckdb.scan(
        records.metricsRecord.tablePath,
        records.metricsRecord.version,
        "CAST(sum(amount) AS BIGINT) AS total",
      );
      const [eventRow] = eventRows;
      const [metricRow] = metricRows;
      return {
        eventsCount: readNumber(eventRow, "count"),
        eventsTotal: readNumber(eventRow, "total"),
        metricsTotal: readIntegerString(metricRow, "total"),
      };
    } finally {
      await duckdb.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/** 指定した時間だけ待つ */
function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(() => {
    resolve();
  }, ms);
  return promise;
}

/** 指定したファイルが削除されるまで待つ */
async function waitForInputsDeleted(directory: string, paths: readonly string[]): Promise<boolean> {
  for (let attempt = 0; attempt < 30; attempt += 1) {
    const files = await listOpfsFiles(directory);
    const existing = new Set(files.map((file) => file.path));
    if (paths.every((path) => !existing.has(path))) {
      return true;
    }
    await sleep(100);
  }
  return false;
}

/**
 * 一覧を閉じてからコンパクションした場合のシナリオ
 *
 * 登録済みの File は、元の OPFS のファイルが削除されると読めなくなる。一覧を閉じると
 * 読み取りロックが解放され、コンパクションが削除を行えるようになる。
 */
async function compactionWithoutLeaseScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("compaction-no-lease");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();
    table.append({ id: 4, value: 5.5, name: "delta" });
    table.append({ id: 5, value: 6.5, name: "epsilon" });
    table.append({ id: 6, value: 8, name: "zeta" });
    await store.commit();

    const snapshotBefore = await store.snapshot();
    const builtV1 = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot: snapshotBefore,
      version: 1,
    });
    const catalog = await openCatalog(catalogNameOf(directory));
    const duckdb = new DuckDbIceberg();
    try {
      await catalog.publish(toIcebergCatalogRecord(builtV1));
      const recordV1 = await catalog.load(BASIC_TABLE);
      if (recordV1 === undefined) {
        throw new Error("catalog record v1 is missing");
      }
      await duckdb.open();
      await duckdb.register(
        recordV1,
        builtV1.dataFiles.map((file) => file.file),
      );
      const beforeRows = await duckdb.scan(
        recordV1.tablePath,
        recordV1.version,
        "count(*) AS count, sum(value) AS total",
      );
      const [beforeRow] = beforeRows;

      // 一覧を閉じて読み取りロックを解放してからコンパクションする
      await snapshotBefore.close();
      await store.compact();
      const inputsDeleted = await waitForInputsDeleted(
        directory,
        builtV1.dataFiles.map((file) => file.relativePath),
      );
      const snapshotAfter = await store.snapshot();
      const afterSegments = snapshotAfter.segments.filter(
        (segment) => segment.table === BASIC_TABLE,
      ).length;

      // リースを取らずに削除したため、古いスナップショットの File は読めない見込みである
      let v1Error: string | undefined;
      try {
        await duckdb.scan(
          recordV1.tablePath,
          recordV1.version,
          "count(*) AS count, sum(value) AS total",
        );
      } catch (error) {
        v1Error = errorMessage(error);
      }

      const builtV2 = await buildIcebergFromFields({
        directory,
        table: BASIC_TABLE,
        ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
        snapshot: snapshotAfter,
        version: 2,
      });
      await catalog.publish(toIcebergCatalogRecord(builtV2));
      const recordV2 = await catalog.load(BASIC_TABLE);
      if (recordV2 === undefined) {
        throw new Error("catalog record v2 is missing");
      }
      await duckdb.dropRegistered();
      await duckdb.register(
        recordV2,
        builtV2.dataFiles.map((file) => file.file),
      );
      const v2Rows = await duckdb.scan(
        recordV2.tablePath,
        recordV2.version,
        "count(*) AS count, sum(value) AS total",
      );
      const [v2Row] = v2Rows;
      const v1InCatalog = await catalog.loadVersion(BASIC_TABLE, 1);
      const currentRecord = await catalog.load(BASIC_TABLE);

      return {
        beforeSegments: snapshotBefore.segments.filter((segment) => segment.table === BASIC_TABLE)
          .length,
        afterSegments,
        beforeCount: readNumber(beforeRow, "count"),
        v1Invalidated: v1Error !== undefined,
        v1Error: v1Error ?? "",
        inputsDeleted,
        v2Count: readNumber(v2Row, "count"),
        v2Total: readNumber(v2Row, "total"),
        v2DataFiles: recordV2.dataFiles.length,
        v1InCatalog: v1InCatalog !== undefined,
        v1CatalogBytes: v1InCatalog?.metadataBytes.length ?? 0,
        v2Version: currentRecord?.version ?? 0,
      };
    } finally {
      await duckdb.close();
      catalog.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/**
 * 読み取りリースを取ってコンパクションした場合のシナリオ
 *
 * 読み取り中は共有ロックを保持し、コンパクションは排他ロックを取得してから行う。
 * 排他ロックは共有ロックが解放されるまで待つため、読み取り中にファイルが消えない。
 */
async function compactionWithLeaseScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("compaction-lease");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();
    table.append({ id: 4, value: 5.5, name: "delta" });
    table.append({ id: 5, value: 6.5, name: "epsilon" });
    table.append({ id: 6, value: 8, name: "zeta" });
    await store.commit();

    const snapshotBefore = await store.snapshot();
    const builtV1 = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot: snapshotBefore,
      version: 1,
    });
    const catalog = await openCatalog(catalogNameOf(directory));
    const duckdb = new DuckDbIceberg();
    try {
      await catalog.publish(toIcebergCatalogRecord(builtV1));
      const recordV1 = await catalog.load(BASIC_TABLE);
      if (recordV1 === undefined) {
        throw new Error("catalog record v1 is missing");
      }
      await duckdb.open();
      await duckdb.register(
        recordV1,
        builtV1.dataFiles.map((file) => file.file),
      );

      // snapshotBefore の読み取りロックが、コンパクションの削除を待たせる
      let compacted = false;
      const compaction = (async () => {
        await store.compact();
        compacted = true;
      })();

      // コンパクションが完了しても、読み取り中は入力ファイルの削除が待たされる
      await sleep(1200);
      // 削除は待たされても、コンパクション自体は完了しているかを確かめる
      const resolvedWhileLeased = compacted;
      const inputPaths = builtV1.dataFiles.map((file) => file.relativePath);
      const filesWhileLeased = await listOpfsFiles(directory);
      const existingWhileLeased = new Set(filesWhileLeased.map((file) => file.path));
      const inputsSurvivedWhileLeased = inputPaths.every((path) => existingWhileLeased.has(path));

      // 削除が読み取りのリースを待っている間でも、追記とコミットは進む
      table.append({ id: 7, value: 9.5, name: "eta" });
      let committedWhileLeased = false;
      const commitWhileLeased = (async () => {
        await store.commit();
        committedWhileLeased = true;
      })();
      let commitResolvedWhileLeased = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        if (committedWhileLeased) {
          commitResolvedWhileLeased = true;
          break;
        }
        await sleep(50);
      }

      const leasedRows = await duckdb.scan(
        recordV1.tablePath,
        recordV1.version,
        "count(*) AS count, sum(value) AS total",
      );
      const [leasedRow] = leasedRows;

      await snapshotBefore.close();
      await compaction;
      await commitWhileLeased;
      const inputsDeletedAfterRelease = await waitForInputsDeleted(directory, inputPaths);

      const snapshotAfter = await store.snapshot();
      const afterSegments = snapshotAfter.segments.filter(
        (segment) => segment.table === BASIC_TABLE,
      ).length;
      const builtV2 = await buildIcebergFromFields({
        directory,
        table: BASIC_TABLE,
        ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
        snapshot: snapshotAfter,
        version: 2,
      });
      await catalog.publish(toIcebergCatalogRecord(builtV2));
      const recordV2 = await catalog.load(BASIC_TABLE);
      if (recordV2 === undefined) {
        throw new Error("catalog record v2 is missing");
      }
      await duckdb.dropRegistered();
      await duckdb.register(
        recordV2,
        builtV2.dataFiles.map((file) => file.file),
      );
      const v2Rows = await duckdb.scan(
        recordV2.tablePath,
        recordV2.version,
        "count(*) AS count, sum(value) AS total",
      );
      const [v2Row] = v2Rows;
      const v1InCatalog = await catalog.loadVersion(BASIC_TABLE, 1);
      const currentRecord = await catalog.load(BASIC_TABLE);

      return {
        inputsSurvivedWhileLeased,
        resolvedWhileLeased,
        commitResolvedWhileLeased,
        inputsDeletedAfterRelease,
        leasedCount: readNumber(leasedRow, "count"),
        leasedTotal: readNumber(leasedRow, "total"),
        compactedAfterRelease: compacted,
        afterSegments,
        v2Count: readNumber(v2Row, "count"),
        v2Total: readNumber(v2Row, "total"),
        v1InCatalog: v1InCatalog !== undefined,
        v1CatalogBytes: v1InCatalog?.metadataBytes.length ?? 0,
        v2Version: currentRecord?.version ?? 0,
      };
    } finally {
      await duckdb.close();
      catalog.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/**
 * OPFS に書いたが IndexedDB に公開していないファイルを、GC で回収するシナリオ
 *
 * OPFS への書き込みが先に確定し、IndexedDB の公開が後から行われるモデルでは、
 * 公開されなかったファイルが孤立する。カタログが参照するファイルだけを残し、
 * それ以外の Parquet を削除できるかを確かめる。
 */
async function crashAndGcScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("gc");
  let record: CatalogRecord | undefined;
  let segmentsBeforeGc = 0;
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();
    const snapshot1 = await store.snapshot();
    const built1 = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot: snapshot1,
      version: 1,
    });
    record = await publishAndLoad(directory, built1);

    // ここで追加した行は OPFS にはコミットするが、IndexedDB には公開しない
    table.append({ id: 4, value: 5.5, name: "delta" });
    table.append({ id: 5, value: 6.5, name: "epsilon" });
    table.append({ id: 6, value: 8, name: "zeta" });
    await store.commit();
    const snapshot2 = await store.snapshot();
    segmentsBeforeGc = snapshot2.segments.filter((segment) => segment.table === BASIC_TABLE).length;
  } finally {
    await store.close();
  }
  if (record === undefined) {
    throw new Error("catalog record is missing");
  }

  const referenced = record.dataFiles.map((file) => file.relativePath);
  const gc = await gcOrphans(directory, referenced);

  const reopened = await Store.open({ directory });
  try {
    const snapshot = await reopened.snapshot();
    const segmentsAfterGc = snapshot.segments.filter(
      (segment) => segment.table === BASIC_TABLE,
    ).length;
    const built = await buildIcebergTable({
      directory,
      table: BASIC_TABLE,
      schema: BASIC_SCHEMA,
      snapshot: { ...snapshot, records: new Map([[BASIC_TABLE, record]]) },
      version: 1,
    });
    const filesByPath = new Map(built.dataFiles.map((file) => [file.path, file.file]));
    const files: File[] = [];
    for (const dataFile of record.dataFiles) {
      const file = filesByPath.get(dataFile.path);
      if (file === undefined) {
        throw new Error(`data file is missing after gc: path=${dataFile.path}`);
      }
      files.push(file);
    }
    const rows = await queryRecord(record, files, "count(*) AS count, sum(value) AS total");
    const [row] = rows;
    return {
      segmentsBeforeGc,
      catalogDataFiles: record.dataFiles.length,
      deletedOrphans: gc.deleted.length,
      keptFiles: gc.kept.length,
      segmentsAfterGc,
      count: readNumber(row, "count"),
      total: readNumber(row, "total"),
    };
  } finally {
    await closeStore(reopened, directory);
  }
}

/**
 * 実 OPFS のファイルと、同じ opfs:// 名で登録した仮想ファイルのどちらが優先されるかを確かめる
 *
 * 仮想 FS が優先されない場合、メタデータとデータのパスを OPFS と別の体系にする必要がある。
 */
async function virtualFsPrecedenceScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("precedence");
  const otherTable = "other";
  const store = await Store.open({ directory });
  try {
    const events = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    events.append({ id: 1, value: 1.5, name: "alpha" });
    events.append({ id: 2, value: 2.5, name: "beta" });
    events.append({ id: 3, value: 4, name: "gamma" });
    const other = await store.table(otherTable, BASIC_SCHEMA);
    other.append({ id: 7, value: 7, name: "x" });
    other.append({ id: 8, value: 8, name: "y" });
    await store.commit();

    const snapshot = await store.snapshot();
    const builtEvents = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const builtOther = await buildIcebergFromFields({
      directory,
      table: otherTable,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(otherTable)),
      snapshot,
      version: 1,
    });
    const [eventsFile] = builtEvents.dataFiles;
    const [otherFile] = builtOther.dataFiles;
    if (eventsFile === undefined || otherFile === undefined) {
      throw new Error("data files are missing");
    }

    const duckdb = new DuckDbIceberg();
    await duckdb.open();
    try {
      await duckdb.registerFile(eventsFile.path, otherFile.file);
      const rows = await duckdb.query(
        `SELECT count(*) AS count FROM read_parquet(['${eventsFile.path}'])`,
      );
      const [row] = rows;
      const count = readNumber(row, "count");
      return {
        registeredRows: 2,
        realRows: 3,
        count,
        virtualFsWins: count === 2,
      };
    } finally {
      await duckdb.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/** 大量のイベントを保存するテーブルの名前 */
const LARGE_TABLE = "large_events";

/** 大量のイベントを保存するテーブルのスキーマ */
const LARGE_SCHEMA = {
  ts: "int64",
  metric: "string",
  value: "float64",
} as const;

/** 大量のイベントの合計行数 */
const LARGE_TOTAL_ROWS = 1_000_000;

/** 1 コミットあたりの行数 */
const LARGE_ROWS_PER_COMMIT = 100_000;

/** メトリクスの種類の数 */
const LARGE_METRIC_KINDS = 100;

/** 非圧縮に近いデータのテーブルの名前 */
const RANDOM_TABLE = "random_events";

/** 非圧縮に近いデータのスキーマ */
const RANDOM_SCHEMA = {
  ts: "int64",
  metric: "string",
  value: "float64",
} as const;

/** 非圧縮に近いデータの合計行数 */
const RANDOM_TOTAL_ROWS = 100_000;

/** 非圧縮に近いデータの 1 コミットあたりの行数 */
const RANDOM_ROWS_PER_COMMIT = 10_000;

/** メトリクスの名前。辞書圧縮が効きすぎないよう、ある程度の種類を用意する */
const LARGE_METRICS = Array.from({ length: LARGE_METRIC_KINDS }, (_, index) => `metric_${index}`);

/**
 * 大量のイベントを Parquet に保存し、Parquet と Iceberg の両方で取得するシナリオ
 *
 * 保存と取得の時間、ファイル数、合計サイズも記録する。時間はこの環境での目安であり、
 * 厳密なベンチマークではない。
 */
async function largeEventsScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("large");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(LARGE_TABLE, LARGE_SCHEMA);
    const ingestStart = performance.now();
    for (let batch = 0; batch < LARGE_TOTAL_ROWS / LARGE_ROWS_PER_COMMIT; batch += 1) {
      const ts = new BigInt64Array(LARGE_ROWS_PER_COMMIT);
      const value = new Float64Array(LARGE_ROWS_PER_COMMIT);
      const metric: string[] = [];
      for (let index = 0; index < LARGE_ROWS_PER_COMMIT; index += 1) {
        const row = batch * LARGE_ROWS_PER_COMMIT + index;
        ts[index] = BigInt(row);
        value[index] = row % 1000;
        metric.push(LARGE_METRICS[row % LARGE_METRICS.length] ?? "cpu");
      }
      table.appendBatch({ ts, metric, value });
      await store.commit();
    }
    const ingestMs = performance.now() - ingestStart;

    const snapshot = await store.snapshot();
    const segments = snapshot.segments.filter((segment) => segment.table === LARGE_TABLE).length;
    const buildStart = performance.now();
    const built = await buildIcebergFromFields({
      directory,
      table: LARGE_TABLE,
      ...resolvedSchemaOf(fieldsOf(LARGE_SCHEMA), store.fieldIdsOf(LARGE_TABLE)),
      snapshot,
      version: 1,
    });
    const buildMs = performance.now() - buildStart;

    const publishStart = performance.now();
    const record = await publishAndLoad(directory, built);
    const publishMs = performance.now() - publishStart;

    const duckdb = new DuckDbIceberg();
    await duckdb.open();
    try {
      const registerStart = performance.now();
      await duckdb.register(
        record,
        built.dataFiles.map((file) => file.file),
      );
      const registerMs = performance.now() - registerStart;

      const icebergStart = performance.now();
      const icebergRows = await duckdb.scan(
        record.tablePath,
        record.version,
        "count(*) AS count, sum(value) AS total",
      );
      const icebergQueryMs = performance.now() - icebergStart;

      const paths = built.dataFiles.map((file) => `'${file.path}'`).join(", ");
      const parquetStart = performance.now();
      const parquetRows = await duckdb.query(
        `SELECT count(*) AS count, sum(value) AS total FROM read_parquet([${paths}])`,
      );
      const parquetQueryMs = performance.now() - parquetStart;

      const [icebergRow] = icebergRows;
      const [parquetRow] = parquetRows;
      const parquetBytes = built.dataFiles.reduce((total, file) => total + file.sizeInBytes, 0n);
      return {
        rows: LARGE_TOTAL_ROWS,
        segments,
        dataFiles: record.dataFiles.length,
        metadataBytes: record.metadataBytes.length,
        parquetBytes: parquetBytes.toString(),
        ingestMs,
        buildMs,
        publishMs,
        registerMs,
        icebergQueryMs,
        parquetQueryMs,
        icebergCount: readNumber(icebergRow, "count"),
        icebergTotal: readNumber(icebergRow, "total"),
        parquetCount: readNumber(parquetRow, "count"),
        parquetTotal: readNumber(parquetRow, "total"),
      };
    } finally {
      await duckdb.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/** metadata.json の partition spec から読み取った内容 */
interface PartitionSpecSummary {
  /** パーティションのフィールド数 */
  readonly fields: number;
  /** パーティションの名前 */
  readonly name: unknown;
  /** 変換の種類 */
  readonly transform: unknown;
  /** パーティションの元になるカラムの field ID */
  readonly sourceId: unknown;
  /** パーティション自体の field ID */
  readonly fieldId: unknown;
  /** すべてのフィールドの名前。並び順は partition spec の並び順である */
  readonly names: readonly string[];
  /** すべてのフィールドの変換の種類 */
  readonly transforms: readonly string[];
  /** すべてのフィールドの field ID */
  readonly fieldIds: readonly number[];
}

/** metadata.json の partition spec を読み取る */
function parsePartitionSpec(metadata: unknown): PartitionSpecSummary {
  const summary: {
    fields: number;
    name: unknown;
    transform: unknown;
    sourceId: unknown;
    fieldId: unknown;
    names: readonly string[];
    transforms: readonly string[];
    fieldIds: readonly number[];
  } = {
    fields: -1,
    name: "",
    transform: "",
    sourceId: "",
    fieldId: -1,
    names: [],
    transforms: [],
    fieldIds: [],
  };
  if (typeof metadata !== "object" || metadata === null) {
    return summary;
  }
  const specs: unknown = Reflect.get(metadata, "partition-specs");
  if (!Array.isArray(specs)) {
    return summary;
  }
  const firstSpec: unknown = Reflect.get(specs, 0);
  if (typeof firstSpec !== "object" || firstSpec === null) {
    return summary;
  }
  const fields: unknown = Reflect.get(firstSpec, "fields");
  if (!Array.isArray(fields)) {
    return summary;
  }
  summary.fields = fields.length;
  summary.names = fields.map((field) => String(Reflect.get(field, "name")));
  summary.transforms = fields.map((field) => String(Reflect.get(field, "transform")));
  summary.fieldIds = fields.map((field) => Number(Reflect.get(field, "field-id")));
  const firstField: unknown = Reflect.get(fields, 0);
  if (typeof firstField !== "object" || firstField === null) {
    return summary;
  }
  summary.name = Reflect.get(firstField, "name");
  summary.transform = Reflect.get(firstField, "transform");
  summary.sourceId = Reflect.get(firstField, "source-id");
  summary.fieldId = Reflect.get(firstField, "field-id");
  return summary;
}

/**
 * Iceberg の形式面で残っている制約を確認するシナリオ
 *
 * パーティションの列、Parquet の field ID、VARIANT の対応を確認する。
 */
async function formatGapsScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("format");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    await store.commit();
    const snapshot = await store.snapshot();
    const built = await buildIcebergFromFields({
      directory,
      table: BASIC_TABLE,
      ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
      snapshot,
      version: 1,
    });
    const parsed: unknown = JSON.parse(new TextDecoder().decode(built.metadataBytes));
    if (typeof parsed !== "object" || parsed === null) {
      throw new Error("metadata is not an object");
    }

    const partitionSpec = parsePartitionSpec(parsed);

    let hasNameMapping = false;
    const properties: unknown = Reflect.get(parsed, "properties");
    if (typeof properties === "object" && properties !== null) {
      const mapping: unknown = Reflect.get(properties, "schema.name-mapping.default");
      hasNameMapping = typeof mapping === "string";
    }

    let variantError = "";
    try {
      // VARIANT は公開の ColumnType に含まれない。未対応であることを確かめるため、
      // 実験に限って型を偽装する
      // eslint-disable-next-line typescript/no-unsafe-type-assertion -- VARIANT は公開の型に無い
      fieldsOf({ payload: "variant" } as unknown as Schema);
    } catch (error) {
      variantError = errorMessage(error);
    }

    // version-hint.text は改行を含めない。DuckDB は中身をトリムせずに使うため、
    // 改行があると metadata のファイル名が壊れる
    await writeIcebergTable(directory, built);
    // version-hint.text は metadata のディレクトリに置く
    const hintFile = await readOpfsFile(directory, "tables/events/metadata/version-hint.text");
    const versionHint = await hintFile.text();

    const [dataFile] = built.dataFiles;
    if (dataFile === undefined) {
      throw new Error("data file is missing");
    }
    const record = toIcebergCatalogRecord(built);
    const duckdb = new DuckDbIceberg();
    await duckdb.open();
    try {
      await duckdb.register(
        record,
        built.dataFiles.map((file) => file.file),
      );
      const rows = await duckdb.query(
        `SELECT name, field_id FROM parquet_schema('${dataFile.path}') WHERE field_id IS NOT NULL ORDER BY field_id`,
      );
      const fieldIds = rows.map((row) => readNumber(row, "field_id"));
      const fieldNames = rows.map((row) => readValue(row, "name"));

      // manifest の partition 値が、列として読めるかを確かめる
      let partitionValue: unknown;
      let partitionCount: unknown;
      let partitionQueryError = "";
      try {
        const partitionRows = await duckdb.query(
          `SELECT epoch_ms(_ake_partition_start) AS partition_start_ms, count(*) AS count
           FROM iceberg_scan('${record.tablePath}', version = '${record.version}')
           GROUP BY 1`,
        );
        const [partitionRow] = partitionRows;
        partitionValue = readValue(partitionRow, "partition_start_ms");
        partitionCount = readNumber(partitionRow, "count");
      } catch (error) {
        partitionQueryError = errorMessage(error);
      }

      return {
        partitionFields: partitionSpec.fields,
        partitionFieldName: partitionSpec.name,
        partitionTransform: partitionSpec.transform,
        partitionSourceId: partitionSpec.sourceId,
        partitionFieldId: partitionSpec.fieldId,
        hasNameMapping,
        versionHint,
        variantError,
        fieldIds,
        fieldNames,
        partitionValue: String(partitionValue),
        partitionCount,
        partitionQueryError,
      };
    } finally {
      await duckdb.close();
    }
  } finally {
    await closeStore(store, directory);
  }
}

/**
 * クラッシュ復旧と起動時の GC を確かめるシナリオ
 *
 * カタログに公開した 1 セグメントと、公開せずにコミットした 1 セグメントを作る。
 * ストアを閉じた後に IcebergStore を開くと、起動前の GC が未公開のファイルを削除し、
 * エンジンは公開済みのセグメントだけを復旧する。
 */
async function crashGcOpenScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("crash-gc");
  const catalogName = catalogNameOf(directory);
  const catalog = await openCatalog(catalogName);
  try {
    const store = await Store.open({ directory });
    try {
      const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
      table.append({ id: 1, value: 1.5, name: "alpha" });
      table.append({ id: 2, value: 2.5, name: "beta" });
      table.append({ id: 3, value: 4, name: "gamma" });
      await store.commit();
      const snapshot = await store.snapshot();
      const built = await buildIcebergFromFields({
        directory,
        table: BASIC_TABLE,
        ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), store.fieldIdsOf(BASIC_TABLE)),
        snapshot,
        version: 1,
      });
      await catalog.publish(toIcebergCatalogRecord(built));
      await snapshot.close();

      // このコミットは OPFS にだけ書き、カタログには公開しない
      table.append({ id: 4, value: 5.5, name: "delta" });
      table.append({ id: 5, value: 6.5, name: "epsilon" });
      await store.commit();
    } finally {
      await store.close();
    }
  } finally {
    catalog.close();
  }

  const beforeOpenFiles = await listOpfsFiles(directory);
  const filesBeforeOpen = beforeOpenFiles.filter((file) => file.path.endsWith(".parquet")).length;

  const icebergStore = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    await icebergStore.openTable(BASIC_TABLE, BASIC_SCHEMA);
    const snapshot = await icebergStore.snapshot();
    const segments = snapshot.segments.length;
    const afterOpenFiles = await listOpfsFiles(directory);
    const filesAfterOpen = afterOpenFiles.filter((file) => file.path.endsWith(".parquet")).length;

    const queryCatalog = await openCatalog(catalogName);
    try {
      const record = await queryCatalog.load(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
      );
      const [row] = rows;
      await snapshot.close();
      return {
        filesBeforeOpen,
        filesAfterOpen,
        segments,
        count: readNumber(row, "count"),
        total: readNumber(row, "total"),
      };
    } finally {
      queryCatalog.close();
    }
  } finally {
    await icebergStore.close();
  }
}

/**
 * JSON テーブルの VARIANT を Iceberg v3 で書けるかを確かめるシナリオ
 *
 * 型付きのカラムと VARIANT のカラムを Iceberg のスキーマに写し、Parquet の
 * variant グループをそのまま参照する。DuckDB の iceberg_scan で、型付きのカラムと
 * VARIANT の中の値を読む。
 */
async function jsonVariantScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-variant");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    const table = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    table.appendJson('{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a"}');
    table.appendJson('{"time":"2026-12-01T00:00:01Z","ts":1796083201000,"status":null}');
    await store.commit();

    // JSON テーブルも、型付きのカラムを使った述語で削除できる
    const deleted = await store.deleteWhere(JSON_TABLE, (row) => Number(row["status"]) === 200);
    // 同じ述語をもう一度適用しても、新しく削除する行はない
    const repeated = await store.deleteWhere(JSON_TABLE, (row) => Number(row["status"]) === 200);

    const snapshot = await store.snapshot();
    const segments = snapshot.segments.length;
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(JSON_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      const built = await buildIcebergJsonTable({
        directory,
        table: JSON_TABLE,
        jsonSchema: JSON_SCHEMA,
        snapshot,
        version: record.version,
        ...(record.deleteFiles === undefined ? {} : { deleteFiles: record.deleteFiles }),
      });
      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        const deleteFiles = [];
        for (const file of record.deleteFiles ?? []) {
          deleteFiles.push({
            path: file.puffinPath,
            file: await snapshot.getDeleteFile(file),
          });
        }
        await duckdb.register(
          record,
          built.dataFiles.map((file) => file.file),
          deleteFiles,
        );
        const rows = await duckdb.scan(
          record.tablePath,
          record.version,
          `count(*) AS count,
           count(*) FILTER (WHERE CAST(payload.status AS BIGINT) = 200) AS status_count,
           min(CAST(payload.path AS VARCHAR)) AS path,
           min(CAST(event_time AS VARCHAR)) AS first_time`,
        );
        const [row] = rows;
        await snapshot.close();
        return {
          segments,
          deleted,
          repeated,
          count: readNumber(row, "count"),
          statusCount: readNumber(row, "status_count"),
          path: readValue(row, "path") ?? undefined,
          firstTime: readValue(row, "first_time"),
        };
      } finally {
        await duckdb.close();
      }
    } finally {
      catalog.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 圧縮が効きにくい大量データで、保存と取得の時間とサイズを測るシナリオ
 *
 * metric は行ごとに一意な文字列にし、value は乱数にする。IcebergStore を使うため、
 * 各コミットで Iceberg のメタデータも公開される。時間はこの環境での目安である。
 */
async function largeRandomScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("large-random");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    const table = await store.openTable(RANDOM_TABLE, RANDOM_SCHEMA);
    const ingestStart = performance.now();
    for (let batch = 0; batch < RANDOM_TOTAL_ROWS / RANDOM_ROWS_PER_COMMIT; batch += 1) {
      const ts = new BigInt64Array(RANDOM_ROWS_PER_COMMIT);
      const value = new Float64Array(RANDOM_ROWS_PER_COMMIT);
      const metric: string[] = [];
      for (let index = 0; index < RANDOM_ROWS_PER_COMMIT; index += 1) {
        const row = batch * RANDOM_ROWS_PER_COMMIT + index;
        ts[index] = BigInt(row);
        value[index] = Math.random() * 1000;
        metric.push(`metric-${row}-${crypto.randomUUID()}`);
      }
      table.appendBatch({ ts, metric, value });
      await store.commit();
    }
    const ingestMs = performance.now() - ingestStart;

    const snapshot = await store.snapshot();
    const segments = snapshot.segments.length;
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(RANDOM_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      const buildStart = performance.now();
      const built = await buildIcebergTable({
        directory,
        table: RANDOM_TABLE,
        schema: RANDOM_SCHEMA,
        snapshot,
        version: record.version,
      });
      const buildMs = performance.now() - buildStart;

      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        const registerStart = performance.now();
        const deleteFiles = [];
        for (const file of record.deleteFiles ?? []) {
          deleteFiles.push({
            path: file.puffinPath,
            file: await snapshot.getDeleteFile(file),
          });
        }
        await duckdb.register(
          record,
          built.dataFiles.map((file) => file.file),
          deleteFiles,
        );
        const registerMs = performance.now() - registerStart;

        const icebergStart = performance.now();
        const icebergRows = await duckdb.scan(
          record.tablePath,
          record.version,
          "count(*) AS count, sum(value) AS total",
        );
        const icebergQueryMs = performance.now() - icebergStart;

        const paths = built.dataFiles.map((file) => `'${file.path}'`).join(", ");
        const parquetStart = performance.now();
        const parquetRows = await duckdb.query(
          `SELECT count(*) AS count, sum(value) AS total FROM read_parquet([${paths}])`,
        );
        const parquetQueryMs = performance.now() - parquetStart;

        const [icebergRow] = icebergRows;
        const [parquetRow] = parquetRows;
        const parquetBytes = built.dataFiles.reduce((total, file) => total + file.sizeInBytes, 0n);
        await snapshot.close();
        return {
          rows: RANDOM_TOTAL_ROWS,
          segments,
          dataFiles: record.dataFiles.length,
          metadataBytes: record.metadataBytes.length,
          parquetBytes: parquetBytes.toString(),
          ingestMs,
          buildMs,
          registerMs,
          icebergQueryMs,
          parquetQueryMs,
          icebergCount: readNumber(icebergRow, "count"),
          icebergTotal: readNumber(icebergRow, "total"),
          parquetCount: readNumber(parquetRow, "count"),
          parquetTotal: readNumber(parquetRow, "total"),
        };
      } finally {
        await duckdb.close();
      }
    } finally {
      catalog.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 削除ベクターを持つテーブルを再起動し、そのままコンパクションできるかを確かめる
 *
 * 再起動の復旧で読み込んだセグメントは行数を持たない。行数を 0 として扱うと、
 * 削除位置がずれてコンパクションが失敗する。Footer から行数を読む経路を確かめる。
 */
async function deletionRestartCompactionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("dv-restart-compact");
  const catalogName = catalogNameOf(directory);
  const options = { directory, catalogName, autoCommit: false };
  const store = await openTestStore(options);
  let deleted: number;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    // セグメントを分けて作る。コンパクションの対象になる
    for (let index = 1; index <= 5; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    deleted = await store.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 2 || Number(row["id"]) === 4,
    );
    await store.commit();
  } finally {
    await store.close();
  }

  const reopened = await openTestStore(options);
  try {
    // 開き直したストアでは、テーブルを登録してからコンパクションする
    await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
    const compacted = await reopened.compact();
    const ids = idsOf(await reopened.read(BASIC_TABLE));
    const streamedIds: number[] = [];
    for await (const row of reopened.readStream(BASIC_TABLE)) {
      streamedIds.push(Number(row["id"]));
    }

    const snapshot = await reopened.snapshot();
    let duckCount: number;
    let deleteFiles: number;
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      deleteFiles = record.deleteFiles?.length ?? 0;
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const duckDeleteFiles = [];
      for (const file of record.deleteFiles ?? []) {
        duckDeleteFiles.push({
          path: file.puffinPath,
          file: await snapshot.getDeleteFile(file),
        });
      }
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
        duckDeleteFiles,
      );
      duckCount = readNumber(rows[0], "count");
    } finally {
      await snapshot.close();
    }

    return {
      deleted,
      // 出力のパスは環境で変わるため、数だけを結果に含める
      compacted: { compacted: compacted.compacted, replaced: compacted.replaced },
      ids,
      streamedIds,
      deleteFiles,
      duckCount,
    };
  } finally {
    await reopened.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** 暗号化したテーブルの保存形式と、後で回収を確かめるファイルのパスを取得する */
async function encryptedTableFiles(snapshot: CatalogSnapshot) {
  const record = snapshot.records.get(BASIC_TABLE);
  if (record === undefined) {
    throw new Error("catalog record is missing");
  }
  const files = await filesOfIcebergCatalogRecord(snapshot, record);
  const headers = await Promise.all(files.map((file) => file.slice(0, 4).text()));
  // カタログのサイズは復号後ではなく、暗号化して OPFS に保存したファイルの長さである。
  const sizesMatch = files.every(
    (file, index) => record.dataFiles[index]?.sizeInBytes === String(file.size),
  );
  const vectors = record.deleteFiles ?? [];
  return {
    headers,
    sizesMatch,
    vectorCount: vectors.length,
    paths: [
      ...record.dataFiles.map((file) => file.relativePath),
      ...vectors.map((file) => file.puffinRelativePath),
    ],
  };
}

/** 暗号化したファイルを書き直し、復旧後も削除位置とパーティションの保持期限が保たれるかを確かめる */
async function encryptedMaintenance() {
  const directory = newDirectory("encrypted-maint");
  const hourMs = 3_600_000;
  const encryption = crypto.getRandomValues(new Uint8Array(32));
  const options = {
    directory,
    encryption,
    autoCommit: false,
    compaction: { automatic: false },
    retention: { maxAgeMs: hourMs },
    // 同じパーティションに入れる 2 回の書き込みが正時をまたがないよう、時計を正時に合わせる。
    initialWallOffsetMs: -(Date.now() % hourMs),
  };
  // 3 時間前のパーティションに書き込み、統合後に現在の時計で開き直す。
  const oldOptions = { ...options, initialWallOffsetMs: options.initialWallOffsetMs - 3 * hourMs };
  let store: IcebergStore | undefined;
  try {
    store = await openTestStore(oldOptions);
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "one" });
    table.append({ id: 2, value: 2, name: "two" });
    await store.commit();

    // 追加したカラムを既定値で埋めて既存のファイルを書き直し、新旧のファイルから 1 行ずつ削除する。
    const extended = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    extended.append({ id: 3, value: 3, name: "three", note: "removed", level: 3 });
    extended.append({ id: 4, value: 4, name: "four", note: "kept", level: 4 });
    await store.commit();
    const deleted = await store.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 2 || Number(row["id"]) === 3,
    );
    const inputs = await store.withSnapshot(encryptedTableFiles);
    await store.close();

    // 復旧したセグメントを統合すると、削除位置を出力の行位置に合わせて移す必要がある。
    store = await openTestStore(oldOptions);
    await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA);
    const { compacted, replaced } = await store.compact();
    await store.close();

    // 統合したパーティションは起動時に期限切れに見えるが、猶予が過ぎるまでは読み取れる。
    store = await openTestStore(options);
    const current = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA);
    const output = await store.withSnapshot(encryptedTableFiles);
    const recovered = summarizedRowsOf(await store.read(BASIC_TABLE));
    const inputsRemoved = await waitForInputsDeleted(directory, inputs.paths);
    current.append({ id: 5, value: 5, name: "five", note: "new", level: 5 });
    await store.commit();
    await storeInternalOperations(store).advanceClock(hourMs);
    await store.commit();
    return {
      deleted,
      compacted,
      replaced,
      recovered,
      headers: [inputs.headers, output.headers],
      sizesMatch: inputs.sizesMatch && output.sizesMatch,
      vectorCounts: [inputs.vectorCount, output.vectorCount],
      inputsRemoved,
      expiryCandidates: store.startupExpiryCandidates.segments,
      expiredRemoved: await waitForInputsDeleted(directory, output.paths),
      remaining: idsOf(await store.read(BASIC_TABLE)),
    };
  } finally {
    encryption.fill(0);
    await store?.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * 別のカタログ名を指定した破棄が、その名前のカタログを作らず、記録も書かず、
 * データも消さないことを確かめる
 */
async function destroyWithUnknownCatalog() {
  const directory = newDirectory("destroy-unknown");
  const another = `ake-${directory}-another`;
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();
  } finally {
    await store.close();
  }
  try {
    // 存在しない名前で破棄しようとしても、カタログは作られない
    const missingError = await errorOfOperation(() => destroyIcebergStorage(directory, another));
    const created = await catalogVersionOf(another);
    // 自分のデータは残り、開き直して読める
    const reopened = await openTestStore({
      directory,
      autoCommit: false,
      compaction: { automatic: false },
    });
    let ids: number[];
    try {
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      ids = idsOf(await reopened.read(BASIC_TABLE));
    } finally {
      await reopened.close();
    }
    // 別の名前のカタログが既にある場合も、そのカタログにこのディレクトリの記録を書かない
    const other = await openCatalog(another);
    other.close();
    const existingError = await errorOfOperation(() => destroyIcebergStorage(directory, another));
    const check = await openCatalog(another);
    let bound = true;
    try {
      await check.verifyComplete(directory);
    } catch {
      bound = false;
    } finally {
      check.close();
    }
    return { missingError, created, ids, existingError, bound };
  } finally {
    // 退行して別名のカタログが作られた場合も、テストの後始末で残さない
    await replaceCatalog(another, 0);
    await IcebergStore.destroy(directory);
  }
}

/** 移行元のストアを 1 つ作って閉じる。カタログ名も返す */
async function prepareCopySource(name: string) {
  const source = {
    directory: newDirectory(name),
    encryption: crypto.getRandomValues(new Uint8Array(32)),
  };
  const destination = {
    directory: newDirectory(`${name}-dst`),
    encryption: crypto.getRandomValues(new Uint8Array(32)),
  };
  const store = await openTestStore({
    ...source,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();
  } finally {
    await store.close();
  }
  return { source, destination, catalogName: `ake-${source.directory}` };
}

/** ディレクトリがあるかを返す */
async function directoryExists(name: string): Promise<boolean> {
  const root = await navigator.storage.getDirectory();
  try {
    await root.getDirectoryHandle(name, { create: false });
    return true;
  } catch (error) {
    // 無い場合だけ false にする。確認できなかった場合は、確かめられていないことを表す
    if (error instanceof DOMException && error.name === "NotFoundError") {
      return false;
    }
    throw error;
  }
}

/** OPFS のディレクトリを消す。無い場合は何もしない */
async function removeDirectory(name: string): Promise<void> {
  const root = await navigator.storage.getDirectory();
  try {
    await root.removeEntry(name, { recursive: true });
  } catch (error) {
    if (!(error instanceof DOMException && error.name === "NotFoundError")) {
      throw error;
    }
  }
}

/** カタログの版を返す。無ければ undefined */
async function catalogVersionOf(name: string): Promise<number | undefined> {
  const databases = await indexedDB.databases();
  return databases.find((database) => database.name === name)?.version;
}

/** カタログを削除し、指定した版で作り直す。0 なら作らない */
function replaceCatalog(catalogName: string, version: number): Promise<void> {
  const deleted = Promise.withResolvers<void>();
  const remove = indexedDB.deleteDatabase(catalogName);
  remove.addEventListener("success", () => {
    deleted.resolve();
  });
  remove.addEventListener("error", () => {
    deleted.reject(remove.error ?? new Error("indexedDB delete failed"));
  });
  return deleted.promise.then(() => {
    if (version === 0) {
      return;
    }
    const created = Promise.withResolvers<void>();
    const request = indexedDB.open(catalogName, version);
    request.addEventListener("success", () => {
      request.result.close();
      created.resolve();
    });
    request.addEventListener("error", () => {
      created.reject(request.error ?? new Error("indexedDB open failed"));
    });
    return created.promise;
  });
}

/**
 * 移行元のカタログが無い場合と、古い版・新しい版で作られていた場合に、理由の分かるエラーで止まり、
 * 移行先を作らず、移行元の版も変えないことを確かめる
 */
async function encryptedCopyCatalogErrors() {
  const cases = [
    { key: "missing", name: "copy-missing", version: 0 },
    { key: "older", name: "copy-old", version: CATALOG_VERSION - 1 },
    { key: "newer", name: "copy-new", version: CATALOG_VERSION + 1 },
  ] as const;
  const observed = new Map<
    string,
    { error: string; created: boolean; catalog: number | undefined; version: number | undefined }
  >();
  for (const item of cases) {
    const prepared = await prepareCopySource(item.name);
    try {
      await replaceCatalog(prepared.catalogName, item.version);
      const error = await errorOfOperation(() =>
        IcebergStore.copyEncrypted(prepared.source, prepared.destination),
      );
      observed.set(item.key, {
        error,
        created: await directoryExists(prepared.destination.directory),
        catalog: await catalogVersionOf(`ake-${prepared.destination.directory}`),
        version: await catalogVersionOf(prepared.catalogName),
      });
    } finally {
      prepared.source.encryption.fill(0);
      prepared.destination.encryption.fill(0);
      // カタログの版は場合によって異なるため、版に依存しない方法で消す
      await replaceCatalog(prepared.catalogName, 0);
      await removeDirectory(prepared.source.directory);
      await removeDirectory(prepared.destination.directory);
    }
  }
  /** 確認した結果を取り出す。取り出せない場合はテストの前提が崩れている */
  const resultOf = (key: string) => {
    const value = observed.get(key);
    if (value === undefined) {
      throw new Error(`catalog error case is missing: key=${key}`);
    }
    return value;
  };
  const missing = resultOf("missing");
  const older = resultOf("older");
  const newer = resultOf("newer");
  return {
    missingError: missing.error,
    olderError: older.error,
    newerError: newer.error,
    // どの場合も、移行先にはディレクトリもカタログも作られない
    destinationCreated: missing.created || older.created || newer.created,
    destinationCatalog: missing.catalog ?? older.catalog ?? newer.catalog,
    // 中断した更新で、移行元のカタログの版は上がらない
    olderVersion: older.version,
  };
}

/** 使用中の移行元と既存の移行先を保護し、移行の中断後は破棄してからやり直せるかを確かめる */
async function encryptedCopyFailure() {
  const source = {
    directory: newDirectory("copy-source"),
    encryption: crypto.getRandomValues(new Uint8Array(32)),
  };
  const destination = {
    directory: newDirectory("copy-destination"),
    encryption: crypto.getRandomValues(new Uint8Array(32)),
  };
  const copy = () => IcebergStore.copyEncrypted(source, destination);
  const readDestination = async () => {
    const store = await IcebergStore.open(destination);
    try {
      await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
      return idsOf(await store.read(BASIC_TABLE));
    } finally {
      await store.close();
    }
  };
  let store: IcebergStore | undefined;
  try {
    store = await openTestStore({ ...source, autoCommit: false, compaction: { automatic: false } });
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (const id of [1, 2]) {
      table.append({ id, value: id, name: `row${id}` });
      await store.commit();
    }
    // 1 つのファイルに複数のローグループを含むセグメントも移行できることを確かめる。
    // 目標サイズ (既定は 256 KiB) を超える行を先にワーカーへ送ると、エンジンはその行を
    // 1 つ目のローグループとして書き出す。続く行が 2 つ目のローグループになる。
    table.append({ id: 3, value: 3, name: "x".repeat(300 * 1024) });
    table.flush();
    table.append({ id: 4, value: 4, name: "row4" });
    await store.commit();
    const files = await store.withSnapshot(({ records }) => records.get(BASIC_TABLE)?.dataFiles);
    const second = files?.[1];
    const third = files?.[2];
    if (files?.length !== 3 || second === undefined || third === undefined) {
      throw new Error(`expected 3 source files, got ${files?.length ?? 0}`);
    }
    // 3 つ目のファイルが、実際に複数のローグループを持つことを確かめる
    const rowGroups = await store.withSnapshot(
      async ({ segments, getFile }) => {
        const segment = segments.find(({ path }) => path === third.relativePath);
        if (segment === undefined) {
          throw new Error(`source segment is missing: path=${third.relativePath}`);
        }
        const footer = await readParquetFooter(await getFile(segment));
        return footer.rowGroupOffsets.length;
      },
      { decrypt: true },
    );
    const inUseError = await errorOfOperation(copy);
    await store.close();

    // 移行先に別の行を保存して閉じる。鍵が一致しても既存のストアは上書きできない。
    store = await IcebergStore.open(destination);
    const existing = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    existing.append({ id: 99, value: 99, name: "existing" });
    await store.commit();
    await store.close();
    const overwriteError = await errorOfOperation(copy);
    const preserved = await readDestination();
    await IcebergStore.destroy(destination.directory);

    // 長さと末尾の 8 バイトを保ったまま、2 番目の Parquet の Footer の認証タグを壊す。
    const file = await readOpfsFile(source.directory, second.relativePath);
    const original = new Uint8Array(await file.arrayBuffer());
    const damaged = new Uint8Array(original);
    const view = new DataView(damaged.buffer);
    const offset = view.byteLength - 9;
    view.setUint8(offset, view.getUint8(offset) ^ 1);
    await writeOpfsFile(source.directory, second.relativePath, damaged);
    // Web Crypto の認証エラーはブラウザによってメッセージが空になる。
    let rejected = false;
    try {
      await copy();
    } catch {
      rejected = true;
    }
    const incompleteError = await errorOfOperation(async () => {
      const incomplete = await IcebergStore.open(destination);
      await incomplete.close();
    });

    // 部分的な移行先を破棄し、元の暗号文を戻せば、同じディレクトリへ移行し直せる。
    await IcebergStore.destroy(destination.directory);
    await writeOpfsFile(source.directory, second.relativePath, original);
    await copy();
    const retried = await readDestination();
    return { inUseError, overwriteError, preserved, rejected, incompleteError, rowGroups, retried };
  } finally {
    source.encryption.fill(0);
    destination.encryption.fill(0);
    await store?.close();
    await IcebergStore.destroy(source.directory);
    await IcebergStore.destroy(destination.directory);
  }
}

/** 既存カタログの format-version が未対応なら、種別の判定やスキーマ照合とは区別して拒否する */
async function unsupportedFormatScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("unsupported-format");
  const catalogName = catalogNameOf(directory);
  const options = { directory, catalogName, autoCommit: false };
  const store = await openTestStore(options);
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    const json = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    table.append({ id: 1, value: 1, name: "one" });
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    await store.commit();
  } finally {
    await store.close();
  }
  const catalog = await openCatalog(catalogName);
  try {
    for (const name of [BASIC_TABLE, JSON_TABLE]) {
      const record = await catalog.load(name);
      if (record === undefined) {
        throw new Error(`カタログに ${name} のレコードがない`);
      }
      // 実際に公開したカタログの版だけを v2 に変え、種別や ID には手を加えない。
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      if (typeof metadata !== "object" || metadata === null) {
        throw new Error(`テーブル ${name} のメタデータがオブジェクトではない`);
      }
      const metadataBytes = new TextEncoder().encode(
        JSON.stringify({ ...metadata, "format-version": 2 }),
      );
      await catalog.publish({ ...record, metadataBytes });
    }
  } finally {
    catalog.close();
  }
  const reopened = await openTestStore(options);
  try {
    const scalar: unknown = await reopened
      .openTable(BASIC_TABLE, BASIC_SCHEMA)
      .catch((error: unknown) => error);
    const json: unknown = await reopened
      .openJsonTable(JSON_TABLE, JSON_SCHEMA)
      .catch((error: unknown) => error);
    return {
      scalar: scalar instanceof UnsupportedFormatError ? scalar.name : undefined,
      json: json instanceof UnsupportedFormatError ? json.name : undefined,
    };
  } finally {
    await reopened.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * カラム追加のコミット前に、追加前のファイルを読めるかを確かめる
 *
 * 登録済みのスキーマで読むと、まだ書き直していないファイルに無いカラムを要求して
 * 失敗する。読み取りはカタログに保存しているスキーマを使う必要がある。
 */
async function pendingSchemaReadScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("pending-schema");
  const store = await openTestStore({ directory, autoCommit: false });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "one" });
    table.append({ id: 2, value: 2.5, name: "two" });
    await store.commit();

    // コミットせずにカラムを追加する。既存ファイルはまだ古いスキーマである
    await store.openTable(BASIC_TABLE, { ...BASIC_SCHEMA, label: "string?" });
    await store.alterPartition(BASIC_TABLE, { column: "label", transform: "identity" });
    const publishedSpec = () =>
      store.withSnapshot(({ records }) => {
        const record = records.get(BASIC_TABLE);
        return record === undefined ? undefined : partitionMetadataStateOf(record);
      });
    const beforeCommit = await store.read(BASIC_TABLE);
    const streamedIds: number[] = [];
    for await (const row of store.readStream(BASIC_TABLE)) {
      streamedIds.push(Number(row["id"]));
    }
    // 述語の走査も、追加前のファイルにあるカラムだけで行える
    const deleted = await store.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) === 1);
    // 削除の版には追加前のスキーマしかない。新カラムを参照する spec は次の commit まで保留する。
    const deletionSpec = await publishedSpec();

    await store.commit();
    const afterCommit = await store.read(BASIC_TABLE);
    return {
      beforeCount: beforeCommit.length,
      beforeIds: beforeCommit.map((row) => Number(row["id"])),
      beforeLabel: beforeCommit[0]?.["label"],
      streamedIds,
      deleted,
      deletionSpec,
      committedSpec: await publishedSpec(),
      afterIds: afterCommit.map((row) => Number(row["id"])),
    };
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** スキーマ変更と同じ commit で期限切れを処理する版にも、まだ無いカラムの spec を混ぜない */
async function pendingSchemaExpiryScenario(): Promise<Record<string, unknown>> {
  // ディレクトリ名は 64 文字まで。UUID を加えても収まる長さにする
  const directory = newDirectory("schema-expiry");
  const hourMs = 3_600_000;
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: -(Date.now() % hourMs),
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "expired" });
    await store.commit();
    const extended = await store.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    await store.alterPartition(BASIC_TABLE, { column: "note", transform: "identity" });
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    extended.append({ id: 2, value: 2, name: "current", note: "retained" });
    await store.commit();
    const rows = await store.read(BASIC_TABLE);
    return await store.withSnapshot(({ records }) => {
      const record = records.get(BASIC_TABLE);
      return {
        notes: rows.map((row) => row["note"]),
        spec: record === undefined ? undefined : partitionMetadataStateOf(record),
      };
    });
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * 述語で行を削除し、DuckDB の Iceberg 拡張が削除ベクターを適用するかを確かめる。
 *
 * 削除後に追記しても削除ベクターが引き継がれることと、コンパクション後も
 * 出力の行位置へ削除が引き継がれることを確認する。
 */
async function deletionVectorScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("deletion-vector");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    // 追記後も、削除直後の版を時刻で指定して読む
    snapshotRetention: { minCount: 2 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 5; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    const readBeforeDelete = idsOf(await store.read(BASIC_TABLE));
    const deleted = await store.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 2 || Number(row["id"]) === 4,
    );
    const repeated = await store.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 2 || Number(row["id"]) === 4,
    );

    const query = async (): Promise<{ count: number; total: number; deleteFiles: number }> => {
      const snapshot = await store.snapshot();
      try {
        const record = snapshot.records.get(BASIC_TABLE);
        if (record === undefined) {
          throw new Error("catalog record is missing");
        }
        const built = await buildIcebergTable({
          directory,
          table: BASIC_TABLE,
          schema: BASIC_SCHEMA,
          snapshot,
          version: record.version,
        });
        const deleteFiles = [];
        for (const file of record.deleteFiles ?? []) {
          deleteFiles.push({
            path: file.puffinPath,
            file: await snapshot.getDeleteFile(file),
          });
        }
        const rows = await queryRecord(
          record,
          built.dataFiles.map((file) => file.file),
          "count(*) AS count, sum(value) AS total",
          deleteFiles,
        );
        const [row] = rows;
        return {
          count: readNumber(row, "count"),
          total: readNumber(row, "total"),
          deleteFiles: record.deleteFiles?.length ?? 0,
        };
      } finally {
        await snapshot.close();
      }
    };

    const afterDelete = await query();
    const readAfterDelete = idsOf(await store.read(BASIC_TABLE));

    // 削除の後の時刻を控え、その後に追記して版を進める
    await sleep(30);
    const timeAfterDelete = Date.now();
    await sleep(30);
    table.append({ id: 6, value: 6, name: "row6" });
    await store.commit();
    const afterAppend = await query();
    const readAfterAppend = idsOf(await store.read(BASIC_TABLE));
    const streamedIds: number[] = [];
    for await (const row of store.readStream(BASIC_TABLE)) {
      streamedIds.push(Number(row["id"]));
    }

    // 削除の後の時刻を指定すると、その時点の削除ベクター付きの版を DuckDB で読める
    const oldSnapshot = await snapshotHistoryOf(store).atTime(timeAfterDelete);
    let oldSnapshotCount: number;
    let oldSnapshotDeleteFiles: number;
    try {
      const record = oldSnapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing at the old snapshot");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot: oldSnapshot,
        version: record.version,
      });
      const deleteFiles = [];
      for (const file of record.deleteFiles ?? []) {
        deleteFiles.push({
          path: file.puffinPath,
          file: await oldSnapshot.getDeleteFile(file),
        });
      }
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count",
        deleteFiles,
      );
      const [row] = rows;
      oldSnapshotCount = readNumber(row, "count");
      oldSnapshotDeleteFiles = record.deleteFiles?.length ?? 0;
    } finally {
      await oldSnapshot.close();
    }
    // 削除ベクターを出力の行位置へ引き継いでコンパクションする
    const compacted = await store.compact();
    const afterCompact = await query();
    const readAfterCompact = idsOf(await store.read(BASIC_TABLE));
    // 削除ベクターがカタログに残っていれば、開き直しても削除済みの行は読めない
    await store.close();
    const reopened = await openTestStore({
      directory,
      catalogName,
      autoCommit: false,
    });
    let readAfterReopen: number[];
    try {
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      readAfterReopen = idsOf(await reopened.read(BASIC_TABLE));
    } finally {
      await reopened.close();
    }
    return {
      deleted,
      repeated,
      readBeforeDelete,
      afterDelete,
      readAfterDelete,
      afterAppend,
      readAfterAppend,
      streamedIds,
      // 出力のパスは環境で変わるため、数だけを結果に含める
      compacted: { compacted: compacted.compacted, replaced: compacted.replaced },
      afterCompact,
      readAfterCompact,
      readAfterReopen,
      oldSnapshotCount,
      oldSnapshotDeleteFiles,
    };
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** 末尾にカラムを追加できるかを確かめるシナリオ */
async function schemaEvolutionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("schema-evolution");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    snapshotRetention: { minCount: 5 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "one" });
    table.append({ id: 2, value: 2, name: "two" });
    await store.commit();
    const initialVersion = await currentVersionOf(store, BASIC_TABLE);

    // 末尾に NULL を許容するカラムを足す
    const extended = await store.openTable(BASIC_TABLE, { ...BASIC_SCHEMA, region: "string?" });
    extended.append({ id: 3, value: 3, name: "three", region: "tyo" });
    extended.append({ id: 4, value: 4, name: "four", region: "osa" });
    await store.commit();
    // スキーマの書き換えと追記は、1 つの版にまとまる
    const regionVersion = await currentVersionOf(store, BASIC_TABLE);

    // NULL を許容しないカラムも、既定値があれば追加できる
    const withLevel = await store.openTable(
      BASIC_TABLE,
      { ...BASIC_SCHEMA, region: "string?", level: "int32" },
      { defaults: { level: 7 } },
    );
    withLevel.append({ id: 5, value: 5, name: "five", region: "nag", level: 9 });
    withLevel.append({ id: 6, value: 6, name: "six", level: 7 });
    await store.commit();
    const levelVersion = await currentVersionOf(store, BASIC_TABLE);

    // 統計で絞り込んだ読み取り
    const filtered = await store.read(BASIC_TABLE, {
      where: { column: "level", op: "eq", value: 7 },
    });
    const streamedIds: number[] = [];
    for await (const row of store.readStream(BASIC_TABLE, {
      where: { column: "level", op: "gt", value: 7 },
    })) {
      streamedIds.push(Number(row["id"]));
    }

    const rows = await store.read(BASIC_TABLE);
    const valueOf = (id: number, column: string): unknown =>
      rows.find((row) => Number(row["id"]) === id)?.[column];

    const snapshot = await store.snapshot();
    let count: number;
    let regions: number;
    let levels: number;
    let levelSum: number;
    let schemaSummary: SchemaSummary = {
      schemaCount: -1,
      currentSchemaId: -1,
      schemaIds: [],
      historySchemaIds: [],
    };
    let manifestCount = -1;
    let fieldIds;
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      // カラムを追加した版の metadata は、前の版のスキーマも残す
      schemaSummary = schemasOfMetadata(record.metadataBytes);
      fieldIds = fieldIdsOfMetadata(record.metadataBytes);
      const manifestEntries: unknown = JSON.parse(record.manifestsJson ?? "[]");
      if (!Array.isArray(manifestEntries)) {
        throw new TypeError("manifest entries are not an array");
      }
      manifestCount = manifestEntries.length;
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: { ...BASIC_SCHEMA, region: "string?", level: "int32" },
        snapshot,
        version: record.version,
      });
      const result = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, count(region) AS regions, count(level) AS levels, CAST(sum(level) AS DOUBLE) AS level_sum",
      );
      const [row] = result;
      count = readNumber(row, "count");
      regions = readNumber(row, "regions");
      levels = readNumber(row, "levels");
      levelSum = readNumber(row, "level_sum");
    } finally {
      await snapshot.close();
    }

    return {
      count,
      regions,
      levels,
      levelSum,
      oldRegion: valueOf(1, "region"),
      newRegion: valueOf(3, "region"),
      oldLevel: valueOf(1, "level"),
      newLevel: valueOf(5, "level"),
      filteredCount: filtered.length,
      streamedIds,
      versions: [initialVersion, regionVersion, levelVersion],
      manifestCount,
      fieldIds,
      ...schemaSummary,
    };
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/**
 * Shredding の構成を変えて開き直すと、拒否されるかを確かめる
 *
 * 構成が変わると、既存ファイルの `typed_value` の持ち方が新しく書くファイルと食い違う。
 * metadata.json に記録した構成と照合する。
 */
async function jsonShreddedRestartScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-shred-restart");
  const columns = {
    event_time: { key: "time", type: "timestampRfc3339" },
    status: { key: "status", type: "int64?" },
    path: { key: "path", type: "string?" },
  } as const;
  // 旧形式では ["a", "b"] と ["a,b"] を区別できない。型を変える場合も列の定義は変えず、
  // キーの割り当てだけを入れ替え、切り出しの構成を照合しなければ区別できないようにする。
  const ordered = {
    columns: {
      count: { key: "a", type: "int64" },
      label: { key: "b", type: "string" },
      combined: { key: "a,b", type: "int64?" },
    },
    payload: "payload",
    shredded: ["a", "b"],
  } as const satisfies JsonSchema;
  const options = { directory, autoCommit: false };
  const store = await openTestStore(options);
  let deleted: number;
  let orderedDeleted: number;
  try {
    const table = await store.openJsonTable(JSON_TABLE, {
      columns,
      payload: "payload",
      shredded: ["status"],
    });
    table.appendJson('{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a"}');
    const orderedTable = await store.openJsonTable("ordered", ordered);
    orderedTable.appendJson('{"a":1,"b":"s","a,b":2}');
    await store.commit();
    // 追記を伴わない削除の版にも、元の Shredding の構成を記録する必要がある。
    deleted = await store.deleteWhere(JSON_TABLE, () => true);
    orderedDeleted = await store.deleteWhere("ordered", () => true);
  } finally {
    await store.close();
  }

  const reopened = await openTestStore(options);
  let mismatch = "";
  try {
    try {
      await reopened.openJsonTable(JSON_TABLE, {
        columns,
        payload: "payload",
        shredded: ["path"],
      });
    } catch (error) {
      mismatch = error instanceof Error ? error.name : String(error);
    }
    // 同じ構成なら開ける
    await reopened.openJsonTable(JSON_TABLE, {
      columns,
      payload: "payload",
      shredded: ["status"],
    });
    const mismatchOf = async (schema: JsonSchema): Promise<string> => {
      try {
        await reopened.openJsonTable("ordered", schema);
        return "none";
      } catch (error) {
        return registrationErrorNameOf(error);
      }
    };
    const orderMismatch = await mismatchOf({ ...ordered, shredded: ["b", "a"] });
    const boundaryMismatch = await mismatchOf({ ...ordered, shredded: ["a,b"] });
    const typeMismatch = await mismatchOf({
      ...ordered,
      columns: {
        ...ordered.columns,
        count: { ...ordered.columns.count, key: "b" },
        label: { ...ordered.columns.label, key: "a" },
      },
    });
    await reopened.openJsonTable("ordered", ordered);
    return { mismatch, deleted, orderedDeleted, orderMismatch, boundaryMismatch, typeMismatch };
  } finally {
    await reopened.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** 追記だけのコミットで manifest が増えるかを確かめるシナリオ */
async function manifestAppendScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("manifest-append");
  const store = await openTestStore({ directory, autoCommit: false });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }

    const rows = await store.read(BASIC_TABLE);
    const snapshot = await store.snapshot();
    let manifestCount = -1;
    let count = -1;
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      const entries: unknown = JSON.parse(record.manifestsJson ?? "[]");
      if (!Array.isArray(entries)) {
        throw new TypeError("manifest entries are not an array");
      }
      manifestCount = entries.length;
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const result = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count",
      );
      count = readNumber(result[0], "count");
    } finally {
      await snapshot.close();
    }

    return { manifestCount, count, readCount: rows.length };
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/**
 * VARIANT を Shredding した JSON テーブルを、read() と DuckDB の両方から読めるかを確かめる
 * シナリオ
 *
 * 宣言した型付きのカラムのキーを Shredding する。Shredding したフィールドと、`value` に
 * 残したフィールドの両方が、どちらの読み手からも元の値として読めることを確かめる。
 */
async function jsonShreddedScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-shredded");
  const catalogName = catalogNameOf(directory);
  const schema = {
    columns: {
      event_time: { key: "time", type: "timestampRfc3339" },
      status: { key: "status", type: "int64?" },
      path: { key: "path", type: "string?" },
      ok: { key: "ok", type: "boolean?" },
      value: { key: "value", type: "float64?" },
    },
    payload: "payload",
    // 時刻のカラムは VARIANT の値として時刻を持たないため、Shredding しない
    shredded: ["status", "path", "ok", "value"],
  } as const satisfies JsonSchema;
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    const table = await store.openJsonTable(JSON_TABLE, schema);
    table.appendJson(
      '{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a","ok":true,"value":1.5,"items":[1,"x",null],"nested":{"ok":false,"n":2}}',
    );
    await store.commit();
    // Shredding したフィールドの一部だけを持ち、残りは `value` にだけ入る行
    table.appendJson('{"time":"2026-12-01T00:00:01Z","status":5,"extra":"kept"}');
    // Shredding したフィールドが null の行
    table.appendJson('{"time":"2026-12-01T00:00:02Z","status":null}');
    await store.commit();

    // コンパクションは、Shredding したファイルを読み、同じ定義で書き直す
    const beforeCompaction = await store.snapshot();
    const segments = beforeCompaction.segments.length;
    await beforeCompaction.close();
    const compactResult = await store.compact();

    // Ake の read() は、Shredding したフィールドと `value` に残したフィールドを合わせて返す
    const rows = await store.read(JSON_TABLE);

    const snapshot = await store.snapshot();
    try {
      const catalog = await openCatalog(catalogName);
      try {
        const record = await catalog.load(JSON_TABLE);
        if (record === undefined) {
          throw new Error("catalog record is missing");
        }
        const built = await buildIcebergJsonTable({
          directory,
          table: JSON_TABLE,
          jsonSchema: schema,
          snapshot,
          version: record.version,
          ...(record.deleteFiles === undefined ? {} : { deleteFiles: record.deleteFiles }),
        });
        const duckdb = new DuckDbIceberg();
        await duckdb.open();
        try {
          await duckdb.register(
            record,
            built.dataFiles.map((file) => file.file),
            [],
          );
          const scanned = await duckdb.scan(
            record.tablePath,
            record.version,
            `count(*) AS count,
             count(*) FILTER (WHERE CAST(payload.status AS BIGINT) = 200) AS status_count,
             min(CAST(payload.path AS VARCHAR)) AS path,
             min(CAST(payload.ok AS BOOLEAN)) AS ok,
             sum(CAST(payload.value AS DOUBLE)) AS total,
             min(CAST(payload.extra AS VARCHAR)) AS extra`,
          );
          const [row] = scanned;
          return {
            segments,
            compacted: compactResult.compacted,
            count: readNumber(row, "count"),
            statusCount: readNumber(row, "status_count"),
            path: readValue(row, "path") ?? undefined,
            ok: readValue(row, "ok") ?? undefined,
            total: readValue(row, "total") ?? undefined,
            extra: readValue(row, "extra") ?? undefined,
            readCount: rows.length,
            first: rows[0],
            second: rows[1],
            third: rows[2],
          };
        } finally {
          await duckdb.close();
        }
      } finally {
        catalog.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** JSON テーブルの payload を読み戻せるかを確かめるシナリオ */
async function jsonReadScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-read");
  const store = await openTestStore({ directory, autoCommit: false });
  try {
    const table = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    table.appendJson(
      '{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a","ok":true,"value":1.5,"items":[1,"x",null],"nested":{"ok":false,"n":2}}',
    );
    table.appendJson('{"time":"2026-12-01T00:00:01Z","ts":1796083201000,"status":null}');
    // 2^53 を超える整数は、JSON.parse により IEEE-754 の倍精度へ丸まる
    table.appendJson('{"time":"2026-12-01T00:00:02Z","big":9007199254740993}');
    await store.commit();

    const rows = await store.read(JSON_TABLE);
    // readStream も read と同じ payload を返す
    const streamed: Readonly<Record<string, unknown>>[] = [];
    for await (const row of store.readStream(JSON_TABLE)) {
      streamed.push(row);
    }

    // where は JSON テーブルでは受け付けない。read は Promise の拒否、readStream は
    // 反復を始めたときにエラーになる
    let readWhereError: unknown;
    try {
      await store.read(JSON_TABLE, { where: { column: "status", op: "eq", value: 200 } });
    } catch (error) {
      readWhereError = error;
    }
    let streamWhereError: unknown;
    const whereRows: unknown[] = [];
    try {
      for await (const row of store.readStream(JSON_TABLE, {
        where: { column: "status", op: "eq", value: 200 },
      })) {
        whereRows.push(row);
      }
    } catch (error) {
      streamWhereError = error;
    }

    // 削除ベクターを適用した readStream も確かめる
    // int64 の型付きカラムは bigint で渡る
    const deleted = await store.deleteWhere(JSON_TABLE, (row) => row["status"] === 200n);
    const streamedAfterDelete: Readonly<Record<string, unknown>>[] = [];
    for await (const row of store.readStream(JSON_TABLE)) {
      streamedAfterDelete.push(row);
    }
    return {
      count: rows.length,
      first: rows[0],
      second: rows[1],
      big: rows[2]?.["big"],
      streamCount: streamed.length,
      streamFirst: streamed[0],
      readWhereErrorName:
        readWhereError instanceof Error ? readWhereError.name : String(readWhereError),
      streamWhereErrorName:
        streamWhereError instanceof Error ? streamWhereError.name : String(streamWhereError),
      deleted,
      streamCountAfterDelete: streamedAfterDelete.length,
    };
  } finally {
    await store.close();
    try {
      await Store.destroy(directory);
    } catch {
      // 後始末の失敗は、シナリオの結果を変えない
    }
  }
}

/** コンパクションで参照を外した Puffin を回収できるかを確かめる */
async function deletionGcScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("deletion-gc");
  const store = await openTestStore({
    directory,
    autoCommit: false,
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 4; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    await store.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 2 || Number(row["id"]) === 4,
    );
    await store.compact();
    const rows = await store.read(BASIC_TABLE);
    const snapshot = await store.snapshot();
    let catalogDeleteFiles: number;
    try {
      catalogDeleteFiles = snapshot.records.get(BASIC_TABLE)?.deleteFiles?.length ?? 0;
    } finally {
      await snapshot.close();
    }
    await store.close();
    const files = await listOpfsFiles(directory);
    const currentPuffin = files.find((file) => file.path.endsWith(".puffin"));
    if (currentPuffin === undefined) {
      throw new Error("current Puffin file is missing");
    }
    // 起動時の孤立ファイル回収が Puffin も削除することを確かめる
    const currentFile = await readOpfsFile(directory, currentPuffin.path);
    const currentBytes: Uint8Array<ArrayBuffer> = new Uint8Array(await currentFile.arrayBuffer());
    const orphanPath = "tables/events/metadata/orphan.puffin";
    await writeOpfsFile(directory, orphanPath, currentBytes);
    const reopened = await openTestStore({
      directory,
      autoCommit: false,
    });
    try {
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
    } finally {
      await reopened.close();
    }
    const afterGc = await listOpfsFiles(directory);
    return {
      ids: idsOf(rows),
      catalogDeleteFiles,
      puffinFileCount: afterGc.filter((file) => file.path.endsWith(".puffin")).length,
      orphanRemoved: !afterGc.some((file) => file.path === orphanPath),
    };
  } finally {
    try {
      await store.close();
    } finally {
      await Store.destroy(directory);
    }
  }
}

/**
 * IcebergStore のコンパクションがカタログと整合するかを確かめるシナリオ
 *
 * 公開済みのセグメントだけをコンパクションし、終わった後にカタログを新しい
 * セグメントへ切り替える。未公開のセグメントがある間はコンパクションを拒否する。
 */
async function catalogCompactionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("catalog-compaction");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    // コンパクションの直前と直後の版を比較する
    snapshotRetention: { minCount: 2 },
  });
  let rawStore: Store | undefined;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }

    const before = await store.snapshot();
    const beforeSegments = before.segments.length;
    await before.close();

    const result = await store.compact();
    // 2 回目の compact は、包含されている入力を書き直さず、何もしない
    const repeated = await store.compact();
    const after = await store.snapshot();
    const afterSegments = after.segments.length;
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot: after,
        version: record.version,
      });
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
      );
      const [row] = rows;
      await after.close();

      // 旧スナップショットのファイルが残っていることを確かめる
      const oldRecord = await catalog.loadVersion(BASIC_TABLE, 3);
      if (oldRecord === undefined) {
        throw new Error("旧バージョンのカタログレコードがない");
      }
      rawStore = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
      const rawSnapshot = await rawStore.snapshot();
      let oldCount: number;
      let oldTotal: number;
      try {
        const oldFiles = await filesOfIcebergCatalogRecord(rawSnapshot, oldRecord);
        const oldRows = await queryRecord(
          oldRecord,
          oldFiles,
          "count(*) AS count, sum(value) AS total",
        );
        const [oldRow] = oldRows;
        oldCount = readNumber(oldRow, "count");
        oldTotal = readNumber(oldRow, "total");
      } finally {
        await rawSnapshot.close();
      }
      const files = await listOpfsFiles(directory);
      const afterFiles = files.filter((file) => file.path.endsWith(".parquet")).length;

      // 通常の Store から未公開のセグメントを追加すると、コンパクションを拒否する
      const rawTable = await rawStore.table(BASIC_TABLE, BASIC_SCHEMA);
      rawTable.append({ id: 99, value: 99, name: "raw" });
      await rawStore.commit();
      let hiddenCompactionError = "";
      try {
        await store.compact();
      } catch (error) {
        hiddenCompactionError = errorMessage(error);
      }

      // 行リネージのフィールドを確かめる
      const parsedMetadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      if (!isRecord(parsedMetadata)) {
        throw new Error("metadata is not an object");
      }
      const currentMetadataSnapshot = lastElementOf(parsedMetadata["snapshots"]);
      const nextRowId = parsedMetadata["next-row-id"];
      const firstRowId = isRecord(currentMetadataSnapshot)
        ? currentMetadataSnapshot["first-row-id"]
        : undefined;
      const addedRows = isRecord(currentMetadataSnapshot)
        ? currentMetadataSnapshot["added-rows"]
        : undefined;
      const summary = isRecord(currentMetadataSnapshot)
        ? currentMetadataSnapshot["summary"]
        : undefined;
      const summaryOperation = isRecord(summary) ? summary["operation"] : undefined;
      const deletedDataFiles = isRecord(summary) ? summary["deleted-data-files"] : undefined;
      const deletedRecords = isRecord(summary) ? summary["deleted-records"] : undefined;

      return {
        beforeSegments,
        afterSegments,
        compacted: result.compacted,
        replaced: result.replaced,
        repeatedCompacted: repeated.compacted,
        repeatedReplaced: repeated.replaced,
        nextRowId,
        firstRowId,
        addedRows,
        summaryOperation,
        deletedDataFiles,
        deletedRecords,
        count: readNumber(row, "count"),
        total: readNumber(row, "total"),
        dataFiles: record.dataFiles.length,
        catalogVersion: record.version,
        oldCatalogVersion: oldRecord.version,
        oldDataFiles: oldRecord.dataFiles.length,
        oldCount,
        oldTotal,
        afterFiles,
        hiddenCompactionError,
      };
    } finally {
      catalog.close();
    }
  } finally {
    if (rawStore !== undefined) {
      await rawStore.close();
    }
    await store.close();
  }
}

/** 自動処理を妨げないよう、スナップショットを開かずにカタログのファイル数を確認する */
async function waitForDataFileCount(catalog: IcebergCatalog, expected: number): Promise<number> {
  const deadline = Date.now() + 4000;
  while (Date.now() < deadline) {
    const record = await catalog.load(BASIC_TABLE);
    if (record?.dataFiles.length === expected) {
      return record.dataFiles.length;
    }
    await sleep(50);
  }
  throw new Error(`自動処理で ${BASIC_TABLE} のファイル数が ${expected} 件にならなかった`);
}

/** 自動コミットを無効にしても、自動コンパクションと保守が動くことを確かめる */
async function maintenanceWithoutAutoCommitScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("maintenance");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { minFileCount: 3 },
    unsupportedOptions: { backgroundTaskIntervalMs: 100 },
    // 時間の境界をまたいでファイルが別のパーティションに分かれないようにする
    initialWallOffsetMs: -(Date.now() % 3_600_000),
  });
  const errors: string[] = [];
  store.onCommitError = (error) => {
    errors.push(error.message);
  };
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    const metrics = await store.openTable(METRICS_TABLE, METRICS_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      // 同じ周期で、一方のテーブルだけが下限を満たすようにする
      if (index <= 2) {
        metrics.append({ label: `row${index}`, amount: BigInt(index) });
      }
      await commitWhenIdle(store);
    }
    const catalog = await openCatalog(catalogName);
    let dataFiles: number;
    let belowThreshold: number | undefined;
    try {
      dataFiles = await waitForDataFileCount(catalog, 1);
      const below = await catalog.load(METRICS_TABLE);
      belowThreshold = below?.dataFiles.length;
    } finally {
      catalog.close();
    }
    const { compacted, replaced } = await compactWhenIdle(store);
    return {
      dataFiles,
      belowThreshold,
      manual: { compacted, replaced },
      errors,
      ids: idsOf(await store.read(BASIC_TABLE)),
    };
  } finally {
    await store.close();
    await Store.destroy(directory);
  }
}

/** 行リネージを持たない古いカタログでは、コンパクションを安全に諦める */
async function oldLineageCompactionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("old-lineage");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 2; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      await catalog.publish({
        ...record,
        dataFiles: record.dataFiles.map((file) => {
          const { firstRowId: _firstRowId, dataSequenceNumber: _sequence, ...rest } = file;
          return rest;
        }),
      });
    } finally {
      catalog.close();
    }
    const compacted = await store.compact();
    return {
      compacted: { compacted: compacted.compacted, replaced: compacted.replaced },
      ids: idsOf(await store.read(BASIC_TABLE)),
    };
  } finally {
    await store.close();
    await Store.destroy(directory);
  }
}

/** IcebergStore と同じ内部設定で raw Store を開くための設定 */
const RAW_STORE_OPTIONS = {
  compactionMinSegments: 0,
  // IcebergStore の既定のコンパクション後のファイルサイズに合わせる
  segmentMaxBytes: 64 * 1024 * 1024,
  // IcebergStore が起動したエンジンと同じ設定にする
  keepSupersededSegments: true,
} as const;

/**
 * 既定の設定で自動コンパクションが動き、同じ入力を書き直さないことを確かめるシナリオ
 *
 * まとめられるファイルが既定の 12 個以上になると、保守周期でコンパクションが
 * 動く。2 回目以降の周期で同じ入力を選び直すと、出力の作成に失敗するか、行が重複する。
 */
async function catalogAutoCompactionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("auto-compact");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    initialWallOffsetMs: -(Date.now() % 3_600_000),
    unsupportedOptions: { backgroundTaskIntervalMs: 100 },
  });
  const commitErrors: string[] = [];
  store.onCommitError = (error) => {
    commitErrors.push(error.message);
  };
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 13; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await commitWhenIdle(store);
    }
    // 自動コンパクションが動くまで待つ。13 個目のコミットが 12 個目のマージに
    // 間に合わず、2 つのファイルが残ることがあるため、動いたことを確かめてから
    // 残りを明示的にまとめて安定させる
    await sleep(1500);
    const autoCatalog = await openCatalog(catalogName);
    let dataFilesAfterAuto: number;
    try {
      const deadline = Date.now() + 10_000;
      let record = await autoCatalog.load(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record after auto compaction is missing");
      }
      dataFilesAfterAuto = record.dataFiles.length;
      while (dataFilesAfterAuto >= 13 && Date.now() < deadline) {
        await sleep(200);
        record = await autoCatalog.load(BASIC_TABLE);
        if (record === undefined) {
          throw new Error("catalog record after auto compaction is missing");
        }
        dataFilesAfterAuto = record.dataFiles.length;
      }
      if (dataFilesAfterAuto >= 13) {
        throw new Error("automatic compaction did not merge any segment");
      }
    } finally {
      autoCatalog.close();
    }
    // 自動コンパクションがまとめきれなかったセグメントを、明示的にまとめる
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const result = await compactWhenIdle(store);
      if (result.compacted === 0) {
        break;
      }
    }

    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      // アイドル状態で周期が回っても、同じ入力を書き直して新しい版を公開しない
      const versionAfterCompaction = record.version;
      const dataFilesAfterCompaction = record.dataFiles.length;
      await sleep(700);
      const idle = await catalog.load(BASIC_TABLE);
      if (idle === undefined) {
        throw new Error("catalog record after idle is missing");
      }
      const versionAfterIdle = idle.version;
      const dataFilesAfterIdle = idle.dataFiles.length;

      const after = await store.snapshot();
      let count: number;
      let total: number;
      try {
        const built = await buildIcebergTable({
          directory,
          table: BASIC_TABLE,
          schema: BASIC_SCHEMA,
          snapshot: after,
          version: idle.version,
        });
        const rows = await queryRecord(
          idle,
          built.dataFiles.map((file) => file.file),
          "count(*) AS count, sum(value) AS total",
        );
        const [row] = rows;
        count = readNumber(row, "count");
        total = readNumber(row, "total");
      } finally {
        await after.close();
      }
      // まとめられるセグメントが残っていないため、明示的なコンパクションも何もしない
      const compacted = await store.compact();
      return {
        commitErrors,
        dataFilesAfterAuto,
        versionAfterCompaction,
        dataFilesAfterCompaction,
        versionAfterIdle,
        dataFilesAfterIdle,
        count,
        total,
        compacted: compacted.compacted,
        replaced: compacted.replaced,
      };
    } finally {
      catalog.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * commit を呼ばなくても、追記したデータが自動で Iceberg に公開されるかを確かめるシナリオ
 */
async function autoCommitScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("auto-commit");
  const store = await PublicStore.open({
    directory,
    unsupportedOptions: { backgroundTaskIntervalMs: 100 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "auto" });
    table.append({ id: 2, value: 2.5, name: "commit" });

    // commit を呼ばずに、自動公開を待つ
    let visibleSegments = 0;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const snapshot = await store.snapshot();
      visibleSegments = snapshot.segments.filter((segment) => segment.table === BASIC_TABLE).length;
      await snapshot.close();
      if (visibleSegments > 0) {
        break;
      }
      await sleep(50);
    }

    // 自動コンパクションが 1 回で収束しないブラウザもあるため、明示的に収束させる
    await compactWhenIdle(store);

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
      );
      const [row] = rows;
      return {
        visibleSegments,
        count: readNumber(row, "count"),
        total: readNumber(row, "total"),
        catalogVersion: record.version,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 開き直しても、コンパクションの前のスナップショットを読めるかを確かめるシナリオ
 *
 * コンパクションは、書き換えた出力を新しいスナップショットとして公開した後も、保持している
 * 過去の版のために入力のファイルを残す。起動時の復旧が入力を削除すると、過去の版が参照する
 * ファイルが消えるため、カタログが参照するファイルは復旧でも残す。
 */
async function restartTimeTravelScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("restart-time-travel");
  const catalogName = catalogNameOf(directory);
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  };
  const store = await openTestStore(options);
  let currentVersion: number;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    // 3 つのセグメントを 1 つにまとめる。書き換える前のファイルは、過去の版が参照する
    await store.compact();
    const current = await store.snapshot();
    try {
      const record = current.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      if (record.dataFiles.length !== 1) {
        throw new Error(
          `コンパクション後のデータファイル数が想定と違う: actual=${record.dataFiles.length}`,
        );
      }
      currentVersion = record.version;
    } finally {
      await current.close();
    }
  } finally {
    await store.close();
  }

  // 開き直す。復旧で、過去の版が参照するファイルが削除されていてはならない
  const reopened = await openTestStore(options);
  try {
    await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);

    // 現在のスナップショットは、コンパクションで 1 つになったファイルを参照する
    const current = await reopened.snapshot();
    let currentCount: number;
    let currentRows: number;
    try {
      const record = current.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("現在のスナップショットにレコードがない");
      }
      currentCount = record.dataFiles.length;
      const files = await Promise.all(current.segments.map((segment) => current.getFile(segment)));
      const rows = await queryRecord(record, files, "count(*) AS count");
      currentRows = readNumber(rows[0], "count");
    } finally {
      await current.close();
    }

    // 過去の版は、コンパクションの前のファイルを参照する。読めなければ、復旧で消えている
    const older = await snapshotHistoryOf(reopened).atVersion(2);
    let olderCount: number;
    let olderRows: number;
    try {
      const record = older.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("過去のスナップショットにレコードがない");
      }
      olderCount = record.dataFiles.length;
      const files = await Promise.all(older.segments.map((segment) => older.getFile(segment)));
      const rows = await queryRecord(record, files, "count(*) AS count");
      olderRows = readNumber(rows[0], "count");
    } finally {
      await older.close();
    }

    return { currentVersion, currentCount, currentRows, olderCount, olderRows };
  } finally {
    await reopened.close();
  }
}

/**
 * snapshot を開いたまま commit すると、待たずにエラーになるかを確かめるシナリオ
 *
 * カタログの排他ロックは、同じタブが保持している共有ロックも待つ。待つと自分では
 * 閉じられないまま止まるため、commit はすぐにエラーを返す。
 */
async function snapshotCommitConflictScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("snapshot-commit");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();

    const snapshot = await store.snapshot();
    let commitError: string | undefined;
    try {
      await store.commit();
    } catch (error) {
      // 専用のエラーで、開いている snapshot を閉じれば再試行できることが分かる
      commitError = error instanceof SnapshotOpenError ? "SnapshotOpenError" : errorMessage(error);
    } finally {
      await snapshot.close();
    }

    // snapshot を閉じた後は、commit できる
    table.append({ id: 2, value: 2, name: "row2" });
    await store.commit();
    const after = await store.snapshot();
    try {
      const record = after.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      return {
        rejected: commitError !== undefined,
        error: commitError ?? "",
        dataFiles: record.dataFiles.length,
      };
    } finally {
      await after.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * カタログに保存しているスキーマと違うスキーマで、同じテーブルを開けないことを確かめる
 *
 * Iceberg のスキーマは field ID でカラムを識別するため、違うスキーマを受け入れると、
 * 過去のデータを誤って読むことになる。
 */
async function schemaMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("schema-mismatch");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();
  } finally {
    await store.close();
  }

  const reopened = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    // 同じスキーマなら開ける
    await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
    let mismatchError = "none";
    try {
      // 型を変えたスキーマは拒否される
      await reopened.openTable(BASIC_TABLE, { id: "int64", value: "float64", name: "string" });
    } catch (error) {
      mismatchError = error instanceof SchemaMismatchError ? "SchemaMismatchError" : "unknown";
    }
    return { mismatchError };
  } finally {
    await reopened.close();
  }
}

/**
 * パーティションをまたいで追記しても、前のパーティションのデータが消えないかを確かめる
 *
 * 連番はテーブルとパーティションの組で数える。書き換えの出力かどうかの判定に
 * パーティションを含めないと、新しいパーティションの小さな連番が前のパーティションの
 * 範囲に含まれて、新しいデータを削除してしまう。
 */
async function crossPartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cross-partition");
  // テーブルの時間 transform は hour であり、ウィンドウの幅は 1 時間である
  const hourMs = 3_600_000;
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();
    // 時計を 2 時間進めると、次のウィンドウへ移る
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    table.append({ id: 2, value: 2, name: "row2" });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      const segments = snapshot.segments.filter((segment) => segment.table === BASIC_TABLE);
      const files = await Promise.all(segments.map((segment) => snapshot.getFile(segment)));
      const rows = await queryRecord(record, files, "count(*) AS count, sum(value) AS total");
      return {
        dataFiles: record.dataFiles.length,
        segments: segments.length,
        partitions: new Set(segments.map((segment) => segment.partitionStartMs)).size,
        count: readNumber(rows[0], "count"),
        total: readNumber(rows[0], "total"),
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 自動コンパクションを止めても、自動コミットと手動の compact は使える
 */
async function manualCompactionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("manual-compaction");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    initialWallOffsetMs: -(Date.now() % 3_600_000),
    compaction: { automatic: false, minFileCount: 2, targetFileSizeBytes: 1024 * 1024 },
    unsupportedOptions: { backgroundTaskIntervalMs: 100 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 12; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await commitWhenIdle(store);
    }

    // 自動コミットを 2 回待つ。1 回目の公開直後に自動統合が走っても見逃さない
    const catalog = await openCatalog(catalogName);
    try {
      for (const id of [13, 14]) {
        table.append({ id, value: id, name: `row${id}` });
        await waitForDataFileCount(catalog, id);
      }
    } finally {
      catalog.close();
    }
    const manual = await compactWhenIdle(store);
    if (manual.replaced !== 14) {
      throw new Error(`手動でまとめたファイル数が違う: ${manual.replaced}`);
    }

    const snapshot = await store.snapshot();
    try {
      const segments = snapshot.segments.filter((segment) => segment.table === BASIC_TABLE).length;
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
      );
      const [row] = rows;
      return {
        segments,
        count: readNumber(row, "count"),
        total: readNumber(row, "total"),
        catalogVersion: record.version,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }
}

/** スナップショットから、カタログレコードが参照するデータファイルを取得する */
async function filesOfIcebergCatalogRecord(
  snapshot: Awaited<ReturnType<Store["snapshot"]>>,
  record: CatalogRecord,
): Promise<File[]> {
  const segmentsByPath = new Map(snapshot.segments.map((segment) => [segment.path, segment]));
  const files: File[] = [];
  for (const file of record.dataFiles) {
    const segment = segmentsByPath.get(file.relativePath);
    if (segment === undefined) {
      throw new Error("カタログレコードのデータファイルがスナップショットにない");
    }
    files.push(await snapshot.getFile(segment));
  }
  return files;
}

/**
 * rewrite が元のセグメントを残したまま、出力を追加するかを確かめるシナリオ
 */
async function rewriteScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("rewrite");
  const store = await Store.open({ directory });
  try {
    const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }

    const before = await store.snapshot();
    const beforeSegments = before.segments.length;
    const [firstSegment] = before.segments;
    if (firstSegment === undefined) {
      throw new Error("first segment is missing");
    }
    const firstFile = await before.getFile(firstSegment);
    const filesBeforeAll = await listOpfsFiles(directory);
    const filesBefore = filesBeforeAll.filter((file) => file.path.endsWith(".parquet")).length;

    const result = await store.rewrite();
    const after = await store.snapshot();
    const afterSegments = after.segments.length;
    const filesAfterAll = await listOpfsFiles(directory);
    const filesAfter = filesAfterAll.filter((file) => file.path.endsWith(".parquet")).length;
    const oldBytes = await firstFile.arrayBuffer();
    const oldFileReadable = oldBytes.byteLength > 0;

    await after.close();
    await before.close();
    return {
      beforeSegments,
      afterSegments,
      filesBefore,
      filesAfter,
      compacted: result.compacted,
      replaced: result.replaced,
      oldFileReadable,
    };
  } finally {
    await closeStore(store, directory);
  }
}

/**
 * rewrite 後、カタログを公開する前に落ちた場合の復旧を確かめるシナリオ
 *
 * 公開前の出力はカタログから参照されていないため、起動時の GC が削除する。
 * 元のセグメントとカタログは残り、データは失われない。
 */
async function crashRewriteScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("crash-rewrite");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    const before = await store.snapshot();
    const beforeSegments = before.segments.length;
    const beforeRecord = before.records.get(BASIC_TABLE);
    const beforeVersion = beforeRecord?.version;
    await before.close();

    // カタログを更新する前に、raw Store で rewrite だけを行う
    await store.close();
    const rawStore = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
    try {
      const result = await rawStore.rewrite();
      if (result.compacted !== 1) {
        throw new Error("rewrite が実行されていない");
      }
      const after = await rawStore.snapshot();
      const rewriteSegments = after.segments.length;
      await after.close();
      const files = await listOpfsFiles(directory);
      const filesAfterRewrite = files.filter((file) => file.path.endsWith(".parquet")).length;
      // rewrite 直後は入力と出力の両方がある
      if (rewriteSegments !== 4 || filesAfterRewrite !== 4) {
        throw new Error(
          `rewrite 直後の状態が想定と違う: segments=${rewriteSegments}, files=${filesAfterRewrite}`,
        );
      }
    } finally {
      await rawStore.close();
    }

    // カタログは rewrite 前のまま。開き直すと GC が未公開の出力を削除する
    const reopened = await openTestStore({
      directory,
      catalogName,
      autoCommit: false,
    });
    try {
      // snapshot の records は登録済みのテーブルだけを含むため、テーブルを登録する
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      const snapshot = await reopened.snapshot();
      const afterSegments = snapshot.segments.length;
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: BASIC_SCHEMA,
        snapshot,
        version: record.version,
      });
      const rows = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count, sum(value) AS total",
      );
      const [row] = rows;
      const files = await listOpfsFiles(directory);
      const filesAfterReopen = files.filter((file) => file.path.endsWith(".parquet")).length;
      await snapshot.close();
      return {
        beforeSegments,
        beforeVersion,
        afterSegments,
        filesAfterReopen,
        count: readNumber(row, "count"),
        total: readNumber(row, "total"),
        catalogVersion: record.version,
      };
    } finally {
      await reopened.close();
    }
  } finally {
    await store.close();
  }
}

/**
 * 保持数を超えた Iceberg のスナップショットが期限切れになるかを確かめるシナリオ
 */
async function snapshotExpiryScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("snapshot-expiry");
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    snapshotRetention: { minCount: 2 },
  });
  let rawStore: Store | undefined;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }
    await store.compact();
    table.append({ id: 4, value: 4, name: "row4" });
    await store.commit();
    await store.compact();

    const catalog = await openCatalog(catalogName);
    let currentVersion: number;
    let expired3: boolean;
    let expired4: boolean;
    let retained5: number;
    let currentCount: number;
    let currentTotal: number;
    let oldCount: number;
    let oldTotal: number;
    try {
      const current = await catalog.load(BASIC_TABLE);
      if (current === undefined) {
        throw new Error("カタログの現在のレコードがない");
      }
      const oldRecord = await catalog.loadVersion(BASIC_TABLE, 5);
      if (oldRecord === undefined) {
        throw new Error("保持されるべき v5 がない");
      }
      currentVersion = current.version;
      expired3 = (await catalog.loadVersion(BASIC_TABLE, 3)) === undefined;
      expired4 = (await catalog.loadVersion(BASIC_TABLE, 4)) === undefined;
      retained5 = oldRecord.version;

      rawStore = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
      const rawSnapshot = await rawStore.snapshot();
      try {
        const currentFiles = await filesOfIcebergCatalogRecord(rawSnapshot, current);
        const currentRows = await queryRecord(
          current,
          currentFiles,
          "count(*) AS count, sum(value) AS total",
        );
        const [currentRow] = currentRows;
        currentCount = readNumber(currentRow, "count");
        currentTotal = readNumber(currentRow, "total");

        const oldFiles = await filesOfIcebergCatalogRecord(rawSnapshot, oldRecord);
        const oldRows = await queryRecord(
          oldRecord,
          oldFiles,
          "count(*) AS count, sum(value) AS total",
        );
        const [oldRow] = oldRows;
        oldCount = readNumber(oldRow, "count");
        oldTotal = readNumber(oldRow, "total");
      } finally {
        await rawSnapshot.close();
      }
    } finally {
      catalog.close();
    }

    // 過去版からも参照されなくなったコンパクション入力は、ストアを開いたまま削除する。
    const liveFiles = await listOpfsFiles(directory);
    const filesWhileOpen = liveFiles.filter((file) => file.path.endsWith(".parquet")).length;
    if (rawStore !== undefined) {
      await rawStore.close();
      rawStore = undefined;
    }
    await store.close();
    const files = await listOpfsFiles(directory);
    const parquetFiles = files.filter((file) => file.path.endsWith(".parquet")).length;

    return {
      currentVersion,
      expired3,
      expired4,
      retained5,
      parquetFiles,
      filesWhileOpen,
      currentCount,
      currentTotal,
      oldCount,
      oldTotal,
    };
  } finally {
    if (rawStore !== undefined) {
      await rawStore.close();
    }
    await store.close();
  }
}

/** 高レベルのスナップショットを開いたまま期限を過ぎ、元のファイルが読めることを確かめる */
async function captureRetentionSnapshot(
  store: PublicStore,
  directory: string,
  maxAgeMs: number,
  waitMs: number,
): Promise<{
  oldPath: string;
  retainedPath: string;
  version: number;
  bytes: number;
  readable: boolean;
}> {
  const snapshot = await store.snapshot();
  try {
    const record = snapshot.records.get(BASIC_TABLE);
    const oldPath = record?.dataFiles[0]?.relativePath;
    const retainedPath = snapshot.records.get(METRICS_TABLE)?.dataFiles[0]?.relativePath;
    if (record === undefined || oldPath === undefined || retainedPath === undefined) {
      throw new Error("期限切れ検証のファイルが公開されていない");
    }
    const files = await listOpfsFiles(directory);
    // 両方の読み取りを開始してから起動時の猶予を過ぎさせ、保守周期との競合を避ける
    await storeInternalOperations(store).advanceClock(maxAgeMs);
    await sleep(waitMs);
    const [file] = await filesOfIcebergCatalogRecord(snapshot, record);
    const data = await file?.arrayBuffer();
    return {
      oldPath,
      retainedPath,
      version: record.version,
      bytes: files.reduce((total, entry) => total + entry.size, 0),
      readable: data !== undefined && data.byteLength > 0,
    };
  } finally {
    await snapshot.close();
  }
}

/** 保守周期で古い版がカタログから外れるまで待つ */
async function waitForVersionExpiry(store: PublicStore, version: number): Promise<void> {
  for (let attempt = 0; attempt < 30; attempt += 1) {
    const versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    if (!versions.includes(version)) {
      return;
    }
    await sleep(100);
  }
  throw new Error("期限切れの過去版がカタログに残っている");
}

/** 行を追記しなくても、保守周期で期限切れの Parquet を実際に回収する */
async function dataRetentionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("data-retention");
  // テーブルの時間 transform は hour であり、保持期間はそのウィンドウの幅以上にする
  const hourMs = 3_600_000;
  const maxAgeMs = hourMs;
  const options = {
    directory,
    // 直前の版を残す設定でも、期限切れのデータを含む版は外れる
    snapshotRetention: { minCount: 2 },
    unsupportedOptions: { backgroundTaskIntervalMs: 50 },
    compaction: { automatic: false },
  };
  // 3 時間前のデータを書き、再起動後も片方のテーブルだけ 1 時間の猶予で期限切れにする
  const seed = await openIcebergStoreInternal(
    { directory, compaction: options.compaction },
    {
      autoCommit: false,
      initialWallOffsetMs: -3 * hourMs,
    },
  );
  try {
    const expired = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: { maxAgeMs } });
    const retained = await seed.openTable(METRICS_TABLE, METRICS_SCHEMA);
    expired.append({ id: 1, value: 10, name: "expired" });
    retained.append({ label: "retained", amount: 20n });
  } finally {
    await seed.close();
  }
  const store = await openTestStore(options);
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.openTable(METRICS_TABLE, METRICS_SCHEMA);
    const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
    let before: Awaited<ReturnType<typeof captureRetentionSnapshot>>;
    let keptByFileLease: boolean;
    try {
      // 低レベルの読み取りはカタログ更新を妨げず、物理削除だけを待たせる。raw.close() で解放する。
      await raw.snapshot();
      before = await captureRetentionSnapshot(store, directory, maxAgeMs, 500);
      await waitForVersionExpiry(store, before.version);
      // 別のコミットでも、まだ物理的に存在するファイルを公開し直さない。
      await store.commit();
      const leasedFiles = await listOpfsFiles(directory);
      keptByFileLease = leasedFiles.some((file) => file.path === before.oldPath);
    } finally {
      await raw.close();
    }

    // 次の保守で実ファイルが消える。新しい書き込みやストアの閉鎖は行わない。
    const removedWhileOpen = await waitForInputsDeleted(directory, [before.oldPath]);
    const after = await listOpfsFiles(directory);
    const bytesAfter = after.reduce((total, file) => total + file.size, 0);
    const current = await store.snapshot();
    let emptyCount: number;
    let currentVersion: number;
    try {
      const record = current.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("すべてのデータが期限切れになったテーブルが消えた");
      }
      currentVersion = record.version;
      const [row] = await queryRecord(record, [], "count(*) AS count");
      emptyCount = readNumber(row, "count");
    } finally {
      await current.close();
    }
    const versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);

    await store.close();
    // 保持期間を既定の 30 日に戻しても、既に削除した行は復活しない。
    const reopened = await openTestStore(options);
    try {
      const table = await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: {} });
      table.append({ id: 2, value: 42, name: "new" });
      await reopened.commit();
      const afterRestart = await reopened.snapshot();
      try {
        const record = afterRestart.records.get(BASIC_TABLE);
        if (record === undefined) {
          throw new Error("開き直した後にテーブルが公開されていない");
        }
        const files = await filesOfIcebergCatalogRecord(afterRestart, record);
        const [row] = await queryRecord(record, files, "count(*) AS count, sum(value) AS total");
        return {
          expiryCandidates: store.startupExpiryCandidates.segments,
          removedWhileOpen,
          readableWhileHeld: before.readable,
          keptByFileLease,
          bytesFreed: before.bytes - bytesAfter,
          retainedFileExists: after.some((file) => file.path === before.retainedPath),
          emptyCount,
          currentVersion,
          versions,
          countAfterRestart: readNumber(row, "count"),
          totalAfterRestart: readNumber(row, "total"),
        };
      } finally {
        await afterRestart.close();
      }
    } finally {
      await reopened.close();
    }
  } finally {
    await store.close();
    await PublicStore.destroy(directory);
  }
}

/** 全保持版は snapshots に、最後の欠番より後の版だけが snapshot-log に載る */
async function checkRetentionHistory(store: IcebergStore, logStart: number): Promise<void> {
  const ids: number[] = [];
  const logIds: number[] = [];
  const paths: string[] = [];
  for (const version of await snapshotHistoryOf(store).versions(BASIC_TABLE)) {
    const snapshot = await snapshotHistoryOf(store).atVersion(version);
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record?.version !== version) {
        throw new Error(`指定した版が開けない: v${version}`);
      }
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      if (!isRecord(metadata) || typeof metadata["current-snapshot-id"] !== "number") {
        throw new Error("現在のスナップショット ID がない");
      }
      ids.push(metadata["current-snapshot-id"]);
      if (version >= logStart) {
        logIds.push(metadata["current-snapshot-id"]);
      } else if (record.dataFiles.length > 0) {
        throw new Error("最初に保存した空の版にデータが含まれている");
      }
      paths.push(record.metadataPath);
    } finally {
      await snapshot.close();
    }
  }
  const snapshot = await store.snapshot();
  try {
    const record = snapshot.records.get(BASIC_TABLE);
    if (record === undefined || record.metadataPath !== paths.at(-1)) {
      throw new Error("最新の版と現在のテーブルが一致しない");
    }
    const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
    if (
      !isRecord(metadata) ||
      !isRecord(metadata["refs"]) ||
      !isRecord(metadata["refs"]["main"]) ||
      metadata["refs"]["main"]["snapshot-id"] !== ids.at(-1)
    ) {
      throw new Error("main が現在のスナップショットを指していない");
    }
    const check = (key: string, field: string, expected: readonly (number | string)[]): void => {
      const entries: unknown = metadata[key];
      if (
        !Array.isArray(entries) ||
        entries.length !== expected.length ||
        entries.some(
          (entry: unknown, index) => !isRecord(entry) || entry[field] !== expected[index],
        )
      ) {
        throw new Error(`カタログと ${key} が一致しない: ${JSON.stringify(entries)}`);
      }
    };
    check("snapshots", "snapshot-id", ids);
    check("snapshot-log", "snapshot-id", logIds);
    check("metadata-log", "metadata-file", paths.slice(0, -1));
  } finally {
    await snapshot.close();
  }
}

/** 失効版は、版番号と公開時刻のどちらからも新たに開けない */
async function checkExpiredSnapshots(
  store: IcebergStore,
  expired: readonly CatalogRecord[],
): Promise<void> {
  for (const record of expired) {
    try {
      const snapshot = await snapshotHistoryOf(store).atVersion(record.version);
      await snapshot.close();
      throw new Error(`失効した v${record.version} を開けた`);
    } catch (error) {
      if (!(error instanceof SnapshotVersionNotFoundError)) {
        throw error;
      }
    }
  }
  const [oldest] = expired;
  if (oldest === undefined) {
    throw new Error("失効するはずの版がない");
  }
  // 古い空の版を保持した場合でも、その版を欠番の時刻の代わりとして返してはならない。
  try {
    const snapshot = await snapshotHistoryOf(store).atTime(lastUpdatedMsOf(oldest));
    await snapshot.close();
    throw new Error("失効した最初の版を公開時刻から開けた");
  } catch (error) {
    if (!(error instanceof SnapshotAtNotFoundError)) {
      throw error;
    }
  }
}

/** 過去版のコンパクション入力と削除ベクターも回収し、新しいパーティションの削除は維持する */
async function retentionHistoryScenario(historyOnly: boolean): Promise<Record<string, unknown>> {
  const directory = newDirectory("retention-history");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    // 履歴を無期限に保持しても、データの期限が優先される。手動の公開と保守を競合させない。
    snapshotRetention: false,
    unsupportedOptions: { backgroundTaskIntervalMs: 2_147_483_647 },
  } as const;
  const store = await openTestStore({
    ...options,
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: -(Date.now() % hourMs),
  });
  const catalog = await openCatalog(catalogName);
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    if (historyOnly) {
      // 先に 1 回すべてを期限切れにして、後から失効する版より前に、残せる空の版を作る。
      table.append({ id: 0, value: 0, name: "seed" });
      await store.commit();
      await storeInternalOperations(store).advanceClock(2 * hourMs);
      await store.commit();
    }
    for (const id of [1, 2]) {
      table.append({ id, value: id, name: `old${id}` });
      await store.commit();
    }
    await store.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) === 1);
    const compacted = await store.compact();
    const compactedVersions = await catalog.listVersions(BASIC_TABLE);
    const oldData = new Set(
      compactedVersions.flatMap((record) => record.dataFiles.map((file) => file.relativePath)),
    );
    const oldDeletes = new Set(
      compactedVersions.flatMap((record) =>
        (record.deleteFiles ?? []).map((file) => file.puffinRelativePath),
      ),
    );
    const oldPaths = [...oldData, ...oldDeletes];
    const opfsFiles = await listOpfsFiles(directory);
    const existing = new Set(opfsFiles.map((file) => file.path));
    if (!oldPaths.every((path) => existing.has(path))) {
      throw new Error("過去版が参照するファイルが期限前に消えた");
    }

    // 次の時間帯にも削除ベクターを作る。古い Puffin だけを回収できなくてはならない。
    await storeInternalOperations(store).advanceClock(hourMs);
    for (const id of [3, 4]) {
      table.append({ id, value: id, name: `new${id}` });
    }
    await store.commit();
    await store.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) === 3);
    // deleteWhere は、コンパクションの入力を過去版から現行版に戻してはならない。
    const beforeExpiry = idsOf(await store.read(BASIC_TABLE));
    const previous = await catalog.listVersions(BASIC_TABLE);
    const expired = previous.filter((record) => record.dataFiles.length > 0);
    const current = previous.at(-1);
    if (current === undefined) {
      throw new Error("期限切れの直前に現行版がない");
    }
    if (historyOnly) {
      // 旧実装のように現行版だけから古いデータを除き、全過去版をカタログに残す。
      const removed = new Set(
        current.dataFiles.map((file) => file.relativePath).filter((path) => oldData.has(path)),
      );
      await catalog.publish(await buildDeleteSnapshot(current, removed, previous));
    }
    await storeInternalOperations(store).advanceClock(hourMs);
    await store.commit();
    const versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    await store.commit();
    await checkRetentionHistory(store, current.version + 1);
    await checkExpiredSnapshots(store, expired);
    const deleted = await waitForInputsDeleted(directory, oldPaths);
    const snapshot = await store.snapshot();
    let total: number;
    let count: number;
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (
        record === undefined ||
        record.dataFiles.length !== 1 ||
        record.deleteFiles?.length !== 1
      ) {
        throw new Error("期限切れ後のデータファイルまたは削除ベクターの数が違う");
      }
      const files = await filesOfIcebergCatalogRecord(snapshot, record);
      const deletes = [];
      for (const file of record.deleteFiles) {
        deletes.push({ path: file.puffinPath, file: await snapshot.getDeleteFile(file) });
      }
      const [row] = await queryRecord(
        record,
        files,
        "count(*) AS count, sum(value) AS total",
        deletes,
      );
      total = readNumber(row, "total");
      count = readNumber(row, "count");
    } finally {
      await snapshot.close();
    }
    const repeated = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    await store.close();
    const reopened = await openTestStore(options);
    try {
      const next = await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      next.append({ id: 5, value: 5, name: "after-restart" });
      await reopened.commit();
      await checkRetentionHistory(reopened, current.version + 1);
      await checkExpiredSnapshots(reopened, expired);
      return {
        compacted: compacted.compacted,
        oldData: oldData.size,
        oldDeletes: oldDeletes.size,
        beforeExpiry,
        deleted,
        lastExpired: current.version,
        versions,
        repeated,
        total,
        count,
        afterRestart: await snapshotHistoryOf(reopened).versions(BASIC_TABLE),
        ids: idsOf(await reopened.read(BASIC_TABLE)),
      };
    } finally {
      await reopened.close();
    }
  } finally {
    catalog.close();
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/** 公開設定の既定値と、指定した値がそのまま見えることを確かめる */
async function configDefaultsScenario(): Promise<Record<string, unknown>> {
  const defaultDirectory = newDirectory("config-defaults");
  const defaultStore = await PublicStore.open({ directory: defaultDirectory });
  let defaultExpiration: { readonly maxAgeMs: number };
  let defaultCompaction: typeof defaultStore.compaction;
  try {
    defaultExpiration = defaultStore.retention;
    defaultCompaction = defaultStore.compaction;
    if ("snapshotRetention" in defaultStore.unsupportedOptions) {
      throw new Error("履歴の保持設定が公開されている");
    }
    // JavaScript から版を指定した場合も、黙って最新版を返してはならない
    // @ts-expect-error 公開 API では版を指定できない
    const outcome = await outcomeOf(() => defaultStore.snapshot(1));
    if (outcome.kind !== "error" || !(outcome.error instanceof TypeError)) {
      throw new Error("公開 API での版指定が拒否されなかった");
    }
  } finally {
    await defaultStore.close();
    await PublicStore.destroy(defaultDirectory);
  }

  const customDirectory = newDirectory("config-custom");
  const customStore = await PublicStore.open({
    directory: customDirectory,
    retention: { maxAgeMs: 86_400_000 },
    // Wasm に渡せる最大のファイル数を指定しても、ほかの既定値は変わらない
    compaction: { minFileCount: 4_294_967_295 },
  });
  let customExpiration: unknown;
  let customCompaction: typeof customStore.compaction;
  try {
    await customStore.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: { maxAgeMs: 7_200_000 } });
    customExpiration = customStore.retention;
    customCompaction = customStore.compaction;
  } finally {
    await customStore.close();
    await PublicStore.destroy(customDirectory);
  }
  return { defaultExpiration, customExpiration, defaultCompaction, customCompaction };
}

/** 物理削除が終わらずに閉じても、書き換えたファイルが再公開されないことを確かめる */
async function restartPendingReclaimScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("reclaim-restart");
  const options = {
    directory,
    autoCommit: false,
  };
  const store = await openTestStore(options);
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: "original" });
      await store.commit();
    }
    // 同じファイルを参照する追記だけでも、カタログに過去版を残さない
    const versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    if (versions.length !== 1 || versions[0] !== 3) {
      throw new Error(`追記後のカタログに最新版だけが残っていない: ${JSON.stringify(versions)}`);
    }
    const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
    let expectedPaths: string[];
    try {
      // 物理削除を妨げる。先に高レベルのストアを閉じても、ワーカーの排他は raw が保持する。
      await raw.snapshot();
      await store.compact();
      const published = await store.snapshot();
      try {
        expectedPaths =
          published.records.get(BASIC_TABLE)?.dataFiles.map((file) => file.relativePath) ?? [];
      } finally {
        await published.close();
      }
      await store.close();
    } finally {
      await raw.close();
    }
    const before = await listOpfsFiles(directory);
    const unexpected = await openTestStore({
      ...options,
      catalogName: `${directory}-wrong`,
    }).catch((error: unknown) => errorMessage(error));
    if (typeof unexpected !== "string") {
      await unexpected.close();
      throw new Error("別名のカタログで同じディレクトリを開けてしまった");
    }
    const reopened = await openTestStore(options);
    try {
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      await reopened.commit();
      const snapshot = await reopened.snapshot();
      try {
        const files = await listOpfsFiles(directory);
        return {
          wrongCatalogRejected: unexpected.includes("different iceberg catalog"),
          filesBeforeReopen: before.filter((file) => file.path.endsWith(".parquet")).length,
          expectedPaths,
          reopenedPaths: snapshot.records
            .get(BASIC_TABLE)
            ?.dataFiles.map((file) => file.relativePath),
          remainingPaths: files
            .filter((file) => file.path.endsWith(".parquet"))
            .map((file) => file.path),
        };
      } finally {
        await snapshot.close();
      }
    } finally {
      await reopened.close();
    }
  } finally {
    await store.close();
    await PublicStore.destroy(directory);
  }
}

/** 保持している過去のカタログバージョンを指定して、スナップショットを読むシナリオ */
async function snapshotTimeTravelScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("time-travel");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let index = 1; index <= 3; index += 1) {
      table.append({ id: index, value: index, name: `row${index}` });
      await store.commit();
    }

    // 現在のスナップショット
    const current = await store.snapshot();
    let currentCount = 0;
    let historyLength = 0;
    let metadataLogLength = 0;
    try {
      const record = current.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      const parsed: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      const metadata = isRecord(parsed) ? parsed : {};
      const { snapshots } = metadata;
      const metadataLog = metadata["metadata-log"];
      historyLength = Array.isArray(snapshots) ? snapshots.length : 0;
      metadataLogLength = Array.isArray(metadataLog) ? metadataLog.length : 0;
      currentCount = record.dataFiles.length;
    } finally {
      await current.close();
    }

    // 保持している過去のバージョン
    const older = await snapshotHistoryOf(store).atVersion(1);
    let olderCount = 0;
    try {
      const record = older.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("過去のバージョンにテーブルのレコードがない");
      }
      olderCount = record.dataFiles.length;
    } finally {
      await older.close();
    }

    // カタログの一覧と、保持していない版の指定
    const tables = await store.tables();
    const versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    let missingVersionError: string;
    try {
      const missing = await snapshotHistoryOf(store).atVersion(99);
      await missing.close();
      missingVersionError = "none";
    } catch (error) {
      missingVersionError =
        error instanceof SnapshotVersionNotFoundError ? "SnapshotVersionNotFoundError" : "unknown";
    }

    return {
      currentCount,
      olderCount,
      historyLength,
      metadataLogLength,
      tables: [...tables],
      versions: [...versions],
      missingVersionError,
    };
  } finally {
    await store.close();
  }
}

/**
 * 時刻を指定して、その時点のスナップショットを読めるかを確かめるシナリオ
 *
 * 2 回に分けてコミットし、1 回目のコミットの後の時刻と、2 回目のコミットの後の時刻を
 * 指定する。指定した時刻によって、参照するデータファイルの数が変わることを確かめる。
 * 保持しているどのスナップショットよりも前の時刻を指定した場合は、エラーになる。
 */
async function snapshotAtScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("snapshot-at");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);

    // 1 回目のコミットの後に時刻を控え、2 回目のコミットの時刻と区別できるようにする
    table.append({ id: 1, value: 1, name: "row1" });
    await store.commit();
    await sleep(30);
    const firstTime = Date.now();
    await sleep(30);

    table.append({ id: 2, value: 2, name: "row2" });
    await store.commit();
    await sleep(30);
    const secondTime = Date.now();

    const first = await snapshotHistoryOf(store).atTime(firstTime);
    let firstCount: number;
    try {
      const record = first.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("指定した時刻のスナップショットにレコードがない");
      }
      firstCount = record.dataFiles.length;
    } finally {
      await first.close();
    }

    const second = await snapshotHistoryOf(store).atTime(secondTime);
    let secondCount: number;
    try {
      const record = second.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("指定した時刻のスナップショットにレコードがない");
      }
      secondCount = record.dataFiles.length;
    } finally {
      await second.close();
    }

    // 保持しているどのスナップショットよりも前の時刻
    let missingTimeError: string;
    try {
      const missing = await snapshotHistoryOf(store).atTime(0);
      await missing.close();
      missingTimeError = "none";
    } catch (error) {
      missingTimeError =
        error instanceof SnapshotAtNotFoundError ? "SnapshotAtNotFoundError" : "unknown";
    }

    // 不正な時刻は、同期の throw ではなく Promise の reject になる
    const invalidTimeErrors: string[] = [];
    for (const timestampMs of [-1, Number.NaN, Number.POSITIVE_INFINITY, 1.5]) {
      const outcome = await outcomeOf(() => snapshotHistoryOf(store).atTime(timestampMs));
      if (outcome.kind === "synchronous") {
        invalidTimeErrors.push("synchronous");
      } else if (outcome.kind === "error" && outcome.error instanceof RangeError) {
        invalidTimeErrors.push("RangeError");
      } else if (outcome.kind === "value") {
        invalidTimeErrors.push("resolved");
      } else {
        invalidTimeErrors.push("unknown");
      }
    }

    // 指定した時刻より後に作ったテーブルは、その時刻のスナップショットに含まれない
    const laterTable = await store.openTable("later_table", BASIC_SCHEMA);
    laterTable.append({ id: 1, value: 1, name: "later" });
    await store.commit();
    const partial = await snapshotHistoryOf(store).atTime(firstTime);
    let partialTables: string[];
    try {
      partialTables = [...partial.records.keys()].toSorted();
    } finally {
      await partial.close();
    }

    return { firstCount, secondCount, missingTimeError, invalidTimeErrors, partialTables };
  } finally {
    await store.close();
  }
}

/** 非同期処理の結果。同期の throw と Promise の reject を区別する */
type AsyncOutcome =
  | { readonly kind: "synchronous" }
  | { readonly kind: "value" }
  | { readonly kind: "error"; readonly error: unknown };

/** 非同期処理を呼び、同期の throw と Promise の reject を区別して返す */
async function outcomeOf(operation: () => Promise<unknown>): Promise<AsyncOutcome> {
  let promise: Promise<unknown>;
  try {
    promise = operation();
  } catch {
    return { kind: "synchronous" };
  }
  try {
    await promise;
    return { kind: "value" };
  } catch (error) {
    return { kind: "error", error };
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

/**
 * version-hint.text で、版を指定せずに最新版を読めることを確かめるシナリオ
 *
 * 1 回目のコミットの後に hint を登録して版なしで読み、2 回目のコミットの後に
 * hint を差し替える。同じ DuckDB の接続で、同じ SQL が新しい版を読むことを確かめる。
 */
async function versionHintScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("version-hint");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  const duckdb = new DuckDbIceberg();
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "alpha" });
    table.append({ id: 2, value: 2.5, name: "beta" });
    await store.commit();

    const first = await store.snapshot();
    let firstCount: number;
    let firstVersion: number;
    let firstHintPath: string;
    try {
      const record = first.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      await duckdb.open();
      await duckdb.register(record, await filesOfRecord(first, BASIC_TABLE, record));
      const rows = await duckdb.scan(record.tablePath, undefined, "count(*) AS count");
      firstCount = readNumber(rows[0], "count");
      firstVersion = record.version;
      firstHintPath = record.versionHintPath;
    } finally {
      await first.close();
    }

    table.append({ id: 3, value: 4, name: "gamma" });
    await store.commit();

    const second = await store.snapshot();
    let secondCount: number;
    let secondVersion: number;
    let hint: string;
    try {
      const record = second.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      await duckdb.register(record, await filesOfRecord(second, BASIC_TABLE, record));
      const rows = await duckdb.scan(record.tablePath, undefined, "count(*) AS count");
      secondCount = readNumber(rows[0], "count");
      secondVersion = record.version;
      hint = record.versionHint;
    } finally {
      await second.close();
    }

    return {
      firstCount,
      firstVersion,
      firstHintPath,
      secondCount,
      secondVersion,
      hint,
    };
  } finally {
    await duckdb.close();
    await store.close();
  }
}

/**
 * identity transform のパーティションを、DuckDB から読めることを確かめるシナリオ
 *
 * Int64 のカラムの値ごとにデータファイルを作り、DuckDB が manifest の partition 値を
 * long として読み、`kind` ごとの行数を数えられることを確かめる。metadata.json の
 * partition spec、開き直したときの照合も確かめる。
 */
async function identityPartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("identity");
  const tableName = "identity_events";
  const schema = { id: "int32", kind: "int64" } as const;
  const partition = { column: "kind", transform: "identity" } as const;

  let dataFiles = 0;
  let paths: string[] = [];
  let specSummary: unknown;
  let duckKinds: unknown;
  let duckCount = 0;
  let partitionStats: unknown = [];
  let partitionStatsError = "";

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(tableName, schema, { partition });
    table.append({ id: 1, kind: 1n });
    table.append({ id: 2, kind: 2n });
    table.append({ id: 3, kind: -1n });
    table.append({ id: 4, kind: 1n });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      dataFiles = record.dataFiles.length;
      paths = record.dataFiles.map((file) => file.relativePath).toSorted();
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      specSummary = parsePartitionSpec(metadata);

      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        await duckdb.register(record, await filesOfRecord(snapshot, tableName, record));
        const rows = await duckdb.query(
          `SELECT kind, count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}') GROUP BY kind`,
        );
        const counts = rows.map(
          (row) => [readIntegerString(row, "kind"), readNumber(row, "count")] as const,
        );
        duckKinds = counts
          .map(([kind, count]) => [kind, count] as const)
          .toSorted((left, right) => (BigInt(left[0]) < BigInt(right[0]) ? -1 : 1));
        duckCount = counts.reduce((total, [, count]) => total + count, 0);

        // iceberg_partition_stats() が、transform とソースのカラムを返すことを確かめる
        try {
          const statsRows = await duckdb.query(
            `SELECT partition_field_name, partition_field_transform, partition_source_columns, lower_bound, upper_bound FROM iceberg_partition_stats('${record.tablePath}')`,
          );
          partitionStats = statsRows.map((row) => ({
            name: textOf(readValue(row, "partition_field_name")),
            transform: textOf(readValue(row, "partition_field_transform")),
            source: textOf(readValue(row, "partition_source_columns")),
            lower: textOf(readValue(row, "lower_bound")),
            upper: textOf(readValue(row, "upper_bound")),
          }));
        } catch (error) {
          partitionStatsError = errorMessage(error);
        }
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // 値だけで分けたパーティションは期限切れにならないため、保持期間を 1 時間に短くしても開き直せる
  let retentionOpenError = "";
  try {
    const withRetention = await openTestStore({
      directory,
      retention: { maxAgeMs: 3_600_000 },
      autoCommit: false,
    });
    await withRetention.close();
    retentionOpenError = "none";
  } catch (error) {
    retentionOpenError = errorMessage(error);
  }

  // 保持期間が 1 時間でも、identity transform のテーブルは作れる
  const retentionDirectory = newDirectory("identity-retention");
  let retentionTableError = "";
  const retentionStore = await openTestStore({
    directory: retentionDirectory,
    retention: { maxAgeMs: 3_600_000 },
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await retentionStore.openTable(tableName, schema, { partition });
    retentionTableError = "none";
  } catch (error) {
    retentionTableError = errorMessage(error);
  } finally {
    await retentionStore.close();
    await IcebergStore.destroy(retentionDirectory);
  }

  // 同じ directory を開き直し、同じパーティションの指定なら使える。変えたら拒否する
  let reopenedCount = 0;
  let mismatchError = "";
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await reopened.openTable(tableName, schema, { partition });
    const reopenedRows = await reopened.read(tableName);
    reopenedCount = reopenedRows.length;
    try {
      await reopened.openTable(tableName, schema);
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }

  return {
    dataFiles,
    paths,
    spec: specSummary,
    duckKinds,
    duckCount,
    partitionStats,
    partitionStatsError,
    reopenedCount,
    mismatchError,
    retentionOpenError,
    retentionTableError,
  };
}

/**
 * String の identity transform のパーティションを、DuckDB から読めることを確かめるシナリオ
 *
 * String のカラムの値ごとにデータファイルを作り、DuckDB が manifest の partition 値を
 * string として読み、`kind` ごとの行数を数えられることを確かめる。空文字列と Unicode の
 * 値も含める。metadata.json の partition spec、開き直したときの照合も確かめる。
 */
async function stringIdentityPartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("string-identity");
  const tableName = "string_identity_events";
  const schema = { id: "int32", kind: "string" } as const;
  const partition = { column: "kind", transform: "identity" } as const;

  let dataFiles = 0;
  let paths: string[] = [];
  let specSummary: unknown;
  let duckKinds: unknown;
  let duckCount = 0;
  let partitionStats: unknown = [];
  let partitionStatsError = "";

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(tableName, schema, { partition });
    table.append({ id: 1, kind: "abc" });
    table.append({ id: 2, kind: "" });
    table.append({ id: 3, kind: "あ" });
    table.append({ id: 4, kind: "abc" });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      dataFiles = record.dataFiles.length;
      paths = record.dataFiles.map((file) => file.relativePath).toSorted();
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      specSummary = parsePartitionSpec(metadata);

      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        await duckdb.register(record, await filesOfRecord(snapshot, tableName, record));
        const rows = await duckdb.query(
          `SELECT kind, count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}') GROUP BY kind`,
        );
        const counts = rows.map(
          (row) => [textOf(readValue(row, "kind")), readNumber(row, "count")] as const,
        );
        duckKinds = counts
          .map(([kind, count]) => [kind, count] as const)
          .toSorted((left, right) => String(left[0]).localeCompare(String(right[0])));
        duckCount = counts.reduce((total, [, count]) => total + count, 0);

        // iceberg_partition_stats() が、transform とソースのカラムを返すことを確かめる
        try {
          const statsRows = await duckdb.query(
            `SELECT partition_field_name, partition_field_transform, partition_source_columns, lower_bound, upper_bound FROM iceberg_partition_stats('${record.tablePath}')`,
          );
          partitionStats = statsRows.map((row) => ({
            name: textOf(readValue(row, "partition_field_name")),
            transform: textOf(readValue(row, "partition_field_transform")),
            source: textOf(readValue(row, "partition_source_columns")),
            lower: textOf(readValue(row, "lower_bound")),
            upper: textOf(readValue(row, "upper_bound")),
          }));
        } catch (error) {
          partitionStatsError = errorMessage(error);
        }
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // String の identity transform のテーブルも、保持期間を 1 時間に短くして開き直せる
  let retentionOpenError = "";
  try {
    const withRetention = await openTestStore({
      directory,
      retention: { maxAgeMs: 3_600_000 },
      autoCommit: false,
    });
    await withRetention.close();
    retentionOpenError = "none";
  } catch (error) {
    retentionOpenError = errorMessage(error);
  }

  // 同じ directory を開き直し、同じパーティションの指定なら使える。変えたら拒否する
  let reopenedCount = 0;
  let mismatchError = "";
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await reopened.openTable(tableName, schema, { partition });
    const reopenedRows = await reopened.read(tableName);
    reopenedCount = reopenedRows.length;
    try {
      await reopened.openTable(tableName, schema);
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }

  return {
    dataFiles,
    paths,
    spec: specSummary,
    duckKinds,
    duckCount,
    partitionStats,
    partitionStatsError,
    reopenedCount,
    mismatchError,
    retentionOpenError,
  };
}

/** 値 transform のシナリオで扱うテーブルの定義 */
interface ValueTableDefinition {
  readonly table: string;
  readonly partition: PartitionDefinition;
  readonly kinds: readonly bigint[];
}

/** 値 transform のシナリオで集める DuckDB とカタログの観測結果 */
interface ValueTableObserved {
  readonly dataFiles: Record<string, number>;
  readonly paths: Record<string, string[]>;
  readonly specs: Record<string, unknown>;
  readonly duckKinds: Record<string, unknown>;
  readonly duckCounts: Record<string, number>;
  readonly partitionStats: Record<string, unknown>;
  readonly partitionStatsErrors: Record<string, string>;
}

/** 値 transform のテーブル 1 つを DuckDB で読み、カタログと突き合わせる */
async function observeValueTable(
  snapshot: CatalogSnapshot,
  duckdb: DuckDbIceberg,
  definition: ValueTableDefinition,
  observed: ValueTableObserved,
): Promise<void> {
  const record = snapshot.records.get(definition.table);
  if (record === undefined) {
    throw new Error(`カタログにテーブルのレコードがない: table=${definition.table}`);
  }
  observed.dataFiles[definition.table] = record.dataFiles.length;
  observed.paths[definition.table] = record.dataFiles.map((file) => file.relativePath).toSorted();
  const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
  observed.specs[definition.table] = parsePartitionSpec(metadata);

  await duckdb.register(record, await filesOfRecord(snapshot, definition.table, record));
  const rows = await duckdb.query(
    `SELECT kind, count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}') GROUP BY kind`,
  );
  const counts = rows.map(
    (row) => [readIntegerString(row, "kind"), readNumber(row, "count")] as const,
  );
  observed.duckKinds[definition.table] = counts
    .map(([kind, count]) => [kind, count] as const)
    .toSorted((left, right) => (BigInt(left[0]) < BigInt(right[0]) ? -1 : 1));
  observed.duckCounts[definition.table] = counts.reduce((total, [, count]) => total + count, 0);

  // iceberg_partition_stats() が、transform とソースのカラムを返すことを確かめる
  observed.partitionStatsErrors[definition.table] = "";
  try {
    const statsRows = await duckdb.query(
      `SELECT partition_field_name, partition_field_transform, partition_source_columns, lower_bound, upper_bound FROM iceberg_partition_stats('${record.tablePath}')`,
    );
    observed.partitionStats[definition.table] = statsRows.map((row) => ({
      name: textOf(readValue(row, "partition_field_name")),
      transform: textOf(readValue(row, "partition_field_transform")),
      source: textOf(readValue(row, "partition_source_columns")),
      lower: textOf(readValue(row, "lower_bound")),
      upper: textOf(readValue(row, "upper_bound")),
    }));
  } catch (error) {
    observed.partitionStatsErrors[definition.table] = errorMessage(error);
  }
}

/**
 * Int64 の identity / bucket / void transform のパーティションを、DuckDB から読めることを
 * 確かめるシナリオ
 *
 * Int64 のカラムに transform を適用した結果ごとにデータファイルを作り、DuckDB が
 * manifest の partition 値を int / long / null として読み、行数を数えられることを確かめる。
 * metadata.json の partition spec、開き直したときの照合、保持期間を短くした場合の動作も確かめる。
 */
async function valueTransformsScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("value-transforms");
  const schema = { id: "int32", kind: "int64" } as const;
  const definitions = [
    {
      table: "bucket_events",
      partition: { column: "kind", transform: "bucket[16]" },
      kinds: [34n, 0n, 34n, -1n, 100n],
    },
    {
      table: "identity_events",
      partition: { column: "kind", transform: "identity" },
      kinds: [1n, -1n, 1n],
    },
    {
      table: "void_events",
      partition: { column: "kind", transform: "void" },
      kinds: [-5n, 0n, 7n],
    },
  ] as const;

  const observed: ValueTableObserved = {
    dataFiles: {},
    paths: {},
    specs: {},
    duckKinds: {},
    duckCounts: {},
    partitionStats: {},
    partitionStatsErrors: {},
  };

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    for (const definition of definitions) {
      const table = await store.openTable(definition.table, schema, {
        partition: definition.partition,
      });
      definition.kinds.forEach((kind, index) => {
        table.append({ id: index + 1, kind });
      });
    }
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        for (const definition of definitions) {
          await observeValueTable(snapshot, duckdb, definition, observed);
        }
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // 同じ directory を開き直し、同じパーティションの指定なら使える。変えたら拒否する
  let reopenedCount = 0;
  let mismatchError = "";
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    for (const definition of definitions) {
      await reopened.openTable(definition.table, schema, {
        partition: definition.partition,
      });
      const rows = await reopened.read(definition.table);
      reopenedCount += rows.length;
    }
    try {
      await reopened.openTable("bucket_events", schema, {
        partition: { column: "kind", transform: "bucket[8]" },
      });
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
  }

  // 値 transform のテーブルも、保持期間を 1 時間に短くして開き直せる
  let retentionOpenError = "";
  try {
    const withRetention = await openTestStore({
      directory,
      retention: { maxAgeMs: 3_600_000 },
      autoCommit: false,
    });
    await withRetention.close();
    retentionOpenError = "none";
  } catch (error) {
    retentionOpenError = errorMessage(error);
  }

  // 保持期間が 1 時間でも、値 transform のテーブルは作れる
  const retentionDirectory = newDirectory("value-retention");
  const retentionErrors: string[] = [];
  const retentionStore = await openTestStore({
    directory: retentionDirectory,
    retention: { maxAgeMs: 3_600_000 },
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    for (const definition of definitions) {
      try {
        await retentionStore.openTable(definition.table, schema, {
          partition: definition.partition,
        });
        retentionErrors.push("none");
      } catch (error) {
        retentionErrors.push(errorMessage(error));
      }
    }
  } finally {
    await retentionStore.close();
    await IcebergStore.destroy(retentionDirectory);
    await IcebergStore.destroy(directory);
  }

  return {
    ...observed,
    reopenedCount,
    mismatchError,
    retentionOpenError,
    retentionErrors,
  };
}

/**
 * NULL を含む値 transform のシナリオで扱うテーブルの定義
 *
 * ソースのカラムは NULL を許容する。`kinds` の undefined は、その行を NULL として
 * 追加することを表す。
 */
interface NullValueTableDefinition {
  readonly table: string;
  readonly schema: Schema;
  readonly partition: PartitionDefinition;
  readonly kinds: readonly (bigint | string | undefined)[];
}

/** NULL を含む値 transform のテーブル 1 つを DuckDB で読み、カタログと突き合わせる */
async function observeNullValueTable(
  snapshot: CatalogSnapshot,
  duckdb: DuckDbIceberg,
  definition: NullValueTableDefinition,
  observed: ValueTableObserved,
): Promise<void> {
  const record = snapshot.records.get(definition.table);
  if (record === undefined) {
    throw new Error(`カタログにテーブルのレコードがない: table=${definition.table}`);
  }
  observed.dataFiles[definition.table] = record.dataFiles.length;
  observed.paths[definition.table] = record.dataFiles.map((file) => file.relativePath).toSorted();
  const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
  observed.specs[definition.table] = parsePartitionSpec(metadata);

  await duckdb.register(record, await filesOfRecord(snapshot, definition.table, record));
  // NULL の行は、DuckDB では kind が NULL のまとまりになる
  const rows = await duckdb.query(
    `SELECT kind, count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}') GROUP BY kind`,
  );
  const counts = rows.map(
    (row) => [textOf(readValue(row, "kind")) ?? "null", readNumber(row, "count")] as const,
  );
  observed.duckKinds[definition.table] = counts
    .map(([kind, count]) => [kind, count] as const)
    .toSorted((left, right) => left[0].localeCompare(right[0]));
  observed.duckCounts[definition.table] = counts.reduce((total, [, count]) => total + count, 0);

  // iceberg_partition_stats() が、NULL を含む manifest でも失敗しないことを確かめる
  observed.partitionStatsErrors[definition.table] = "";
  try {
    const statsRows = await duckdb.query(
      `SELECT partition_field_name, partition_field_transform, partition_source_columns, lower_bound, upper_bound FROM iceberg_partition_stats('${record.tablePath}')`,
    );
    observed.partitionStats[definition.table] = statsRows.map((row) => ({
      name: textOf(readValue(row, "partition_field_name")),
      transform: textOf(readValue(row, "partition_field_transform")),
      source: textOf(readValue(row, "partition_source_columns")),
      lower: textOf(readValue(row, "lower_bound")),
      upper: textOf(readValue(row, "upper_bound")),
    }));
  } catch (error) {
    observed.partitionStatsErrors[definition.table] = errorMessage(error);
  }
}

/**
 * 複数フィールドのパーティションを、DuckDB から読めることを確かめるシナリオ
 *
 * 時間 transform と String の identity transform の複合キーで行を書き、保存パスが型付きの
 * コンポーネントを `.` で結合した名前になることを確かめる。DuckDB が manifest の partition
 * のタプルを 2 フィールドとして読み、`kind` ごとの行数を数えられること、
 * `iceberg_partition_stats()` がフィールドごとの transform を返すことを確かめる。
 * metadata.json の partition spec、開き直したときの照合も確かめる。
 */
async function compositePartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("composite");
  const tableName = "composite_events";
  const schema = { id: "int32", kind: "string" } as const;
  const partition = [{ transform: "hour" }, { column: "kind", transform: "identity" }] as const;

  let dataFiles = 0;
  let paths: string[] = [];
  let specSummary: unknown;
  let duckKinds: unknown;
  let duckCount = 0;
  let partitionStats: unknown = [];
  let partitionStatsError = "";

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(tableName, schema, { partition });
    table.append({ id: 1, kind: "a" });
    table.append({ id: 2, kind: "b" });
    table.append({ id: 3, kind: "a" });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      dataFiles = record.dataFiles.length;
      paths = record.dataFiles.map((file) => file.relativePath).toSorted();
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      specSummary = parsePartitionSpec(metadata);

      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        await duckdb.register(record, await filesOfRecord(snapshot, tableName, record));
        const rows = await duckdb.query(
          `SELECT kind, count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}') GROUP BY kind`,
        );
        const counts = rows.map(
          (row) => [textOf(readValue(row, "kind")), readNumber(row, "count")] as const,
        );
        duckKinds = counts.toSorted((left, right) => ((left[0] ?? "") < (right[0] ?? "") ? -1 : 1));
        duckCount = counts.reduce((total, pair) => total + (pair[1] ?? 0), 0);

        // iceberg_partition_stats() が、フィールドごとの transform を返すことを確かめる
        try {
          const statsRows = await duckdb.query(
            `SELECT partition_field_name, partition_field_transform, partition_source_columns, lower_bound, upper_bound FROM iceberg_partition_stats('${record.tablePath}')`,
          );
          partitionStats = statsRows.map((row) => ({
            name: textOf(readValue(row, "partition_field_name")),
            transform: textOf(readValue(row, "partition_field_transform")),
            source: textOf(readValue(row, "partition_source_columns")),
            lower: textOf(readValue(row, "lower_bound")),
            upper: textOf(readValue(row, "upper_bound")),
          }));
        } catch (error) {
          partitionStatsError = errorMessage(error);
        }
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // 同じ directory を開き直し、同じパーティションの指定なら使える。変えたら拒否する
  let reopenedCount = 0;
  let mismatchError = "";
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await reopened.openTable(tableName, schema, { partition });
    const reopenedRows = await reopened.read(tableName);
    reopenedCount = reopenedRows.length;
    try {
      await reopened.openTable(tableName, schema);
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }

  return {
    dataFiles,
    paths,
    spec: specSummary,
    duckKinds,
    duckCount,
    partitionStats,
    partitionStatsError,
    reopenedCount,
    mismatchError,
  };
}

/** 実際に読める行と、カタログ上でその行を公開している取り込みウィンドウを返す。 */
async function publishedWindowRowsOf(store: IcebergStore, directory: string) {
  const state = await capacityCatalogStateOf(directory, BASIC_TABLE);
  return {
    rows: await store.read(BASIC_TABLE),
    fileCount: state.dataFileCount,
    windows: windowStartsOf(state),
  };
}

/** カタログにまだ版がないテーブルでも、初回の公開時から保持期限を適用する。 */
async function expiryBeforeFirstCommitScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("expiry-first");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const store = await openTestStore({
    ...capacityTestOptionsOf(directory, catalogName),
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: 10 * hourMs + hourMs / 2 - Date.now(),
  });
  try {
    const table = await store.openTable(BASIC_TABLE, { id: "int32" });
    // 10:30 の行をワーカーへ送り、公開せずに 12:30 まで進める。10 時台の保持期限は 12:00。
    table.append({ id: 1 });
    table.flush();
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    table.append({ id: 2 });
    await store.commit();
    const state = await capacityCatalogStateOf(directory, BASIC_TABLE);
    const catalog = await openCatalog(catalogNameOf(directory));
    try {
      const current = await catalog.load(BASIC_TABLE);
      return {
        rows: await store.read(BASIC_TABLE),
        fileCount: state.dataFileCount,
        windows: windowStartsOf(state),
        version: current?.version,
        droppedRows: store.droppedRows,
      };
    } finally {
      catalog.close();
    }
  } finally {
    try {
      await store.close();
    } finally {
      await destroyIcebergStorage(directory, catalogName);
    }
  }
}

/** 初回の公開時に全件が期限切れでも、空のテーブルを公開する。 */
async function expiryBeforeFirstCommitAllScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("expiry-first-all");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const store = await openTestStore({
    ...capacityTestOptionsOf(directory, catalogName),
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: 10 * hourMs + hourMs / 2 - Date.now(),
  });
  try {
    const table = await store.openTable(BASIC_TABLE, { id: "int32" });
    // 10:30 の行だけを公開せずに 12:30 まで進める。10 時台の保持期限は 12:00。
    table.append({ id: 1 });
    table.flush();
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    await store.commit();
    const state = await capacityCatalogStateOf(directory, BASIC_TABLE);
    const catalog = await openCatalog(catalogNameOf(directory));
    try {
      const current = await catalog.load(BASIC_TABLE);
      return {
        tables: await store.tables(),
        rows: await store.read(BASIC_TABLE),
        fileCount: state.dataFileCount,
        version: current?.version,
        droppedRows: store.droppedRows,
      };
    } finally {
      catalog.close();
    }
  } finally {
    try {
      await store.close();
    } finally {
      await destroyIcebergStorage(directory, catalogName);
    }
  }
}

/** 配置履歴を証明できないテーブルは、確認するまで自動回収しない。 */
async function unverifiedPartitionHistoryScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("unverified");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const openAt = (offsetMs: number) =>
    openTestStore({
      ...capacityTestOptionsOf(directory, catalogName),
      retention: { maxAgeMs: hourMs },
      initialWallOffsetMs: offsetMs - Date.now(),
    });
  let store = await openAt(10 * hourMs + hourMs / 2);
  try {
    const table = await store.openTable(BASIC_TABLE, { id: "int32" });
    table.append({ id: 1 });
    await store.commit();
    const before = await publishedWindowRowsOf(store, directory);
    await store.close();
    // 以前の版が確定した未公開ファイルを再現するため、保存した履歴を未確認にする。
    const catalog = await openCatalog(catalogName);
    try {
      await catalog.setPartitionHistoryUnverified(BASIC_TABLE, true);
    } finally {
      catalog.close();
    }
    store = await openAt(12 * hourMs + hourMs / 2);
    await store.openTable(BASIC_TABLE, { id: "int32" });
    const startupSegments = store.startupExpiryCandidates.segments;
    // 再起動後の猶予を過ぎても、未確認のテーブルは自動回収しない。
    await storeInternalOperations(store).advanceClock(hourMs);
    await store.commit();
    const whileUnverified = await publishedWindowRowsOf(store, directory);
    // 利用者が配置履歴を確認した後は、通常の保持判定に戻す。
    await store.confirmPartitionHistory(BASIC_TABLE);
    await store.commit();
    return {
      before,
      whileUnverified,
      afterConfirm: await publishedWindowRowsOf(store, directory),
      startupSegments,
    };
  } finally {
    try {
      await store.close();
    } finally {
      await destroyIcebergStorage(directory, catalogName);
    }
  }
}

/** 初回の公開前でも、保存した spec 履歴と異なる指定の再登録を拒否する。 */
async function partitionHistoryMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("part-history");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const options = {
    ...capacityTestOptionsOf(directory, catalogName),
    retention: { maxAgeMs: 24 * hourMs },
  };
  let store = await openTestStore(options);
  try {
    await store.openTable(BASIC_TABLE, { id: "int32" }, { partition: "hour" });
  } finally {
    await store.close();
  }
  store = await openTestStore(options);
  try {
    let errorName = "none";
    try {
      await store.openTable(BASIC_TABLE, { id: "int32" }, { partition: "day" });
    } catch (error) {
      errorName = registrationErrorNameOf(error);
    }
    return { errorName };
  } finally {
    try {
      await store.close();
    } finally {
      await destroyIcebergStorage(directory, catalogName);
    }
  }
}

/** 暗号化コピーでも、未検証の配置履歴の記録を引き継ぐ。 */
async function copyUnverifiedPartitionHistoryScenario(): Promise<Record<string, unknown>> {
  const sourceDirectory = newDirectory("copy-marker-src");
  const destinationDirectory = newDirectory("copy-marker-dst");
  const sourceCatalogName = catalogNameOf(sourceDirectory);
  const destinationCatalogName = catalogNameOf(destinationDirectory);
  const key = crypto.getRandomValues(new Uint8Array(32));
  let source: IcebergStore | undefined;
  try {
    source = await openTestStore({
      directory: sourceDirectory,
      catalogName: sourceCatalogName,
      autoCommit: false,
      compaction: { automatic: false },
    });
    const table = await source.openTable(BASIC_TABLE, { id: "int32" });
    table.append({ id: 1 });
    await source.commit();
    await source.close();
    source = undefined;
    const catalog = await openCatalog(sourceCatalogName);
    try {
      await catalog.setPartitionHistoryUnverified(BASIC_TABLE, true);
    } finally {
      catalog.close();
    }
    await IcebergStore.copyEncrypted(
      { directory: sourceDirectory },
      { directory: destinationDirectory, encryption: key },
    );
    const destinationCatalog = await openCatalog(destinationCatalogName);
    try {
      return {
        unverified: await destinationCatalog.loadUnverifiedPartitionHistories(),
      };
    } finally {
      destinationCatalog.close();
    }
  } finally {
    key.fill(0);
    try {
      await source?.close();
    } finally {
      try {
        await destroyIcebergStorage(sourceDirectory, sourceCatalogName);
      } finally {
        await destroyIcebergStorage(destinationDirectory, destinationCatalogName);
      }
    }
  }
}

/** 容量削除時の退役記録で、時計が戻った後の新しい行を除外しないことを確かめる。 */
async function capacityRestartClockRollbackScenario(
  commitAt: "sameWindow" | "nextWindow",
): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-rollback");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const openAtTenThirty = () =>
    openTestStore({
      ...capacityTestOptionsOf(directory, catalogName),
      retention: { maxBytes: 1 },
      initialWallOffsetMs: 10 * hourMs + hourMs / 2 - Date.now(),
    });
  const schema = { id: "int32", region: "string" } as const;
  const partition = [{ transform: "hour" }, { column: "region", transform: "identity" }] as const;
  const removeAndStop = async () => {
    const store = await openAtTenThirty();
    try {
      const table = await store.openTable(BASIC_TABLE, schema, { partition });
      table.append({ id: 1, region: "east" });
      await store.commit();
      const beforeCompact = await publishedWindowRowsOf(store, directory);
      // 11:30 になると、容量上限を超えた 10 時台のファイルを compact() が取り除く。
      await storeInternalOperations(store).advanceClock(hourMs);
      await store.compact();
      const afterCompact = await publishedWindowRowsOf(store, directory);
      return {
        beforeCompact,
        afterCompact,
        retiredAfterCompact: await retiredCapacityWindowsOf(directory),
      };
    } finally {
      // 通常の close() は追加の commit で退役記録を整理する。代わりに最後の接続を切り、
      // ワーカーがエンジンを停止してディレクトリの排他ロックを解放するまで待つ。
      storeInternalOperations(store).terminate();
      await navigator.locks.request(storeLockName(directory), () => {
        // 排他ロックを取得できれば停止済みなので、すぐに解放する。
      });
    }
  };
  try {
    const { beforeCompact, afterCompact, retiredAfterCompact } = await removeAndStop();
    const reopened = await openAtTenThirty();
    try {
      // 再起動後に一度も commit せず、同じ spec と取り込みウィンドウの別の配置に追記する。
      const table = await reopened.openTable(BASIC_TABLE, schema, { partition });
      const retiredAfterReopen = await retiredCapacityWindowsOf(directory);
      table.append({ id: 2, region: "west" });
      if (commitAt === "nextWindow") {
        // 10 時台に書き込み、公開だけを 11:30 に遅らせる。容量判定時の公開済みファイルは
        // まだ 0 件なので、現在のウィンドウでなくなっても新しい行は削除の対象にならない。
        table.flush();
        await storeInternalOperations(reopened).advanceClock(hourMs);
      }
      await reopened.commit();
      const afterRestart = await publishedWindowRowsOf(reopened, directory);
      // 公開直後は容量削除を追加しない。次の保守では、完了済みのウィンドウだけを選ぶ。
      await reopened.compact();
      return {
        beforeCompact,
        afterCompact,
        retiredAfterCompact,
        retiredAfterReopen,
        afterRestart,
        afterRestartCompact: await publishedWindowRowsOf(reopened, directory),
        droppedRows: reopened.droppedRows,
      };
    } finally {
      await reopened.close();
    }
  } finally {
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * 発生日と地域でファイルを分けても、保持期限は取り込んだ時間帯で決まることを確かめる。
 * 発生日はアプリケーション側で UTC の日数に変換し、identity で配置に使う。
 */
async function lateEventRetentionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("late-events");
  const hourMs = 3_600_000;
  const dayMs = 24 * hourMs;
  const dayUs = 86_400_000_000n;
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    unsupportedOptions: { backgroundTaskIntervalMs: hourMs },
    retention: { maxAgeMs: dayMs },
    // 1970-01-02 10:30 UTC に起動し、実行時間のぶれで正時をまたがないようにする。
    initialWallOffsetMs: dayMs + 10 * hourMs + hourMs / 2 - Date.now(),
  });
  const duckdb = new DuckDbIceberg();
  try {
    const table = await store.openTable(
      BASIC_TABLE,
      { id: "int32", event_at: "timestamp?", event_day: "int64?", region: "string" },
      {
        partition: [
          { transform: "hour" },
          { column: "event_day", transform: "identity" },
          { column: "region", transform: "identity" },
        ],
      },
    );
    // このシナリオの発生時刻はすべてエポック以降なので、整数除算で日数を求められる。
    const append = (id: number, eventAt: bigint | undefined, region: string) => {
      table.append({
        id,
        event_at: eventAt,
        event_day: eventAt === undefined ? undefined : eventAt / dayUs,
        region,
      });
    };
    append(1, 1n, "east");
    append(3, 1n, "west");
    append(4, dayUs, "east");
    append(5, 2n * dayUs, "east");
    append(6, undefined, "east");
    await store.commit();
    // id 2 を 2 番目のファイルの先頭に置く。統合後は id 1 の後ろに移るので、
    // 削除ベクターの行位置を 0 から 1 に移さないと id 1 が消え、id 2 が復活する。
    append(2, 2n, "east");
    append(7, 3n, "east");
    await store.commit();
    // 次の時間帯に届く同じ発生日、地域の行は統合せずに残す。
    await storeInternalOperations(store).advanceClock(hourMs);
    append(8, 1n, "east");
    await store.commit();

    // 読み取りごとに異なる行順だけをそろえ、キーの欠落や値の型の違いは残す。
    const byId = (left: unknown, right: unknown) =>
      readNumber(left, "id") - readNumber(right, "id");
    await duckdb.open();
    const capture = async (inspectFiles = false) => {
      // read() と query() はそれぞれスナップショットを開く。比較中に公開版が変わっていないことも確かめる。
      const version = await currentVersionOf(store, BASIC_TABLE);
      const rows = await store.read(BASIC_TABLE);
      const read = rows.toSorted(byId);
      const result = await store.query("SELECT id, event_at, event_day, region FROM events");
      const sqlColumns = result.columns.map(({ name, type }) => [name, type]);
      const sql = Array.from({ length: result.rowCount }, (_, index) => {
        const row: Record<string, unknown> = {};
        for (const column of result.columns) {
          // NULL は有効フラグから復元する。値の配列にある 0 と区別する。
          // oxlint-disable-next-line unicorn/no-null -- DuckDB の NULL と比較するため
          row[column.name] = column.validity?.[index] === 0 ? null : column.values[index];
        }
        return row;
      }).toSorted(byId);
      return store.withSnapshot(async (snapshot) => {
        const record = snapshot.records.get(BASIC_TABLE);
        if (record === undefined || record.version !== version) {
          throw new Error(
            `読み取り中に公開済みテーブルの版が変わった: 期待=${version}, 実際=${record?.version}`,
          );
        }
        const deleteFiles = [];
        for (const file of record.deleteFiles ?? []) {
          deleteFiles.push({ path: file.puffinPath, file: await snapshot.getDeleteFile(file) });
        }
        try {
          await duckdb.register(
            record,
            await filesOfRecord(snapshot, BASIC_TABLE, record),
            deleteFiles,
          );
          // epoch_us はタイムゾーンの有無を区別しないので、変換前の型も一緒に読む。
          const scanned = await duckdb.scan(
            record.tablePath,
            record.version,
            "id, typeof(event_at) AS event_type, epoch_us(event_at) AS event_at, event_day, region",
          );
          const duck = [];
          for (const row of scanned) {
            if (typeof row !== "object" || row === null) {
              throw new Error(`DuckDB の行がオブジェクトではない: 実際=${String(row)}`);
            }
            // Arrow の行を自身のキーだけを持つオブジェクトにしてブラウザから返す。
            duck.push({ ...row });
          }
          duck.sort(byId);
          const files = [];
          const lineage = [];
          if (inspectFiles) {
            // Iceberg を経由せず、削除ベクターの適用前の行を Parquet の物理位置順に読む。
            for (const file of record.dataFiles) {
              const { firstRowId, dataSequenceNumber } = file;
              if (firstRowId === undefined || dataSequenceNumber === undefined) {
                throw new Error(
                  `行来歴が欠けている: パス=${file.relativePath}, firstRowId=${firstRowId}, dataSequenceNumber=${dataSequenceNumber}`,
                );
              }
              // 削除と統合の版で新しく加わるのは統合出力だけ。元のファイルでは先頭の
              // 行 ID と物理位置から来歴を復元し、統合出力では保存された行ごとの値を読む。
              // 書き換え出力は行来歴の列を持つ。追記しただけのファイルは、版番号と
              // dataSequenceNumber が同じでも行来歴を保存しないため、実際の列で区別する。
              const segment = snapshot.segments.find(
                (candidate) =>
                  candidate.table === BASIC_TABLE && candidate.path === file.relativePath,
              );
              if (segment === undefined) {
                throw new Error(`行来歴を調べるセグメントが無い: パス=${file.relativePath}`);
              }
              const footer = await readParquetFooter(await snapshot.getFile(segment));
              const rewritten = footer.columns.some((column) => column.name === "_row_id");
              const projection = rewritten
                ? "id, _row_id, _last_updated_sequence_number, epoch_ms(_ake_partition_start) AS physical_partition_start_ms"
                : "id, epoch_ms(_ake_partition_start) AS physical_partition_start_ms";
              const physicalRows = await duckdb.query(
                `SELECT ${projection} FROM read_parquet('${file.path}', file_row_number = true) ORDER BY file_row_number`,
              );
              const ids = [];
              for (const [index, row] of physicalRows.entries()) {
                const id = readNumber(row, "id");
                assertPhysicalPartitionStart(file, row);
                ids.push(id);
                lineage.push({
                  id,
                  rowId: rewritten ? readValue(row, "_row_id") : BigInt(firstRowId) + BigInt(index),
                  sequence: rewritten
                    ? readValue(row, "_last_updated_sequence_number")
                    : BigInt(dataSequenceNumber),
                });
              }
              files.push({
                start: file.partitionStartMs,
                dataSequenceNumber,
                ids,
              });
            }
            files.sort((left, right) => (left.ids[0] ?? 0) - (right.ids[0] ?? 0));
            lineage.sort(byId);
          }
          const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
          const nextRowId = readValue(metadata, "next-row-id");
          return {
            read,
            sqlColumns,
            sql,
            duck,
            fileCount: record.dataFiles.length,
            files,
            lineage,
            nextRowId,
          };
        } finally {
          await duckdb.dropRegistered();
        }
      });
    };
    const beforeDelete = await capture(true);
    const deleted = await store.deleteWhere(BASIC_TABLE, (row) => row["id"] === 2);
    const afterDelete = await capture(true);
    const { compacted, replaced } = await store.compact();
    const afterCompact = await capture(true);
    // 翌日の 10:30、11:30、12:30 に保守を行う。起動後の猶予は最初の時点で過ぎている。
    const advance = async (hours: number) => {
      await storeInternalOperations(store).advanceClock(hours * hourMs);
      await store.commit();
      return capture();
    };
    const beforeExpiry = await advance(23);
    const firstExpired = await advance(1);
    const allExpired = await advance(1);
    return {
      beforeDelete,
      deleted,
      afterDelete,
      compacted: { compacted, replaced },
      afterCompact,
      beforeExpiry,
      firstExpired,
      allExpired,
    };
  } finally {
    try {
      await duckdb.close();
    } finally {
      try {
        await store.close();
      } finally {
        await IcebergStore.destroy(directory);
      }
    }
  }
}

/**
 * NULL を含む値 transform のパーティションを、DuckDB から読めることを確かめるシナリオ
 *
 * identity / bucket のソースに NULL の行を混ぜ、NULL の行だけのパーティションが `p/null` の
 * データファイルになり、DuckDB が manifest の null の partition 値を読めることを確かめる。
 * String の identity transform も含める。行数は NULL の行も含めて数えられる。
 */
async function nullPartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("null-partition");
  const definitions: readonly NullValueTableDefinition[] = [
    {
      table: "null_identity_events",
      schema: { id: "int32", kind: "int64?" },
      partition: { column: "kind", transform: "identity" },
      kinds: [1n, undefined, -2n, 1n, undefined],
    },
    {
      table: "null_bucket_events",
      schema: { id: "int32", kind: "int64?" },
      partition: { column: "kind", transform: "bucket[16]" },
      // 34 の bucket は 3 である
      kinds: [34n, undefined, 34n, undefined],
    },
    {
      table: "null_string_events",
      schema: { id: "int32", kind: "string?" },
      partition: { column: "kind", transform: "identity" },
      // 空文字列は NULL ではないため、`s_` のパーティションに入る
      kinds: ["a", undefined, "", undefined],
    },
  ];

  const observed: ValueTableObserved = {
    dataFiles: {},
    paths: {},
    specs: {},
    duckKinds: {},
    duckCounts: {},
    partitionStats: {},
    partitionStatsErrors: {},
  };

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    for (const definition of definitions) {
      const table = await store.openTable(definition.table, definition.schema, {
        partition: definition.partition,
      });
      definition.kinds.forEach((kind, index) => {
        // NULL の行は、ソースのカラムの値を省略して追加する
        if (kind === undefined) {
          table.append({ id: index + 1 });
        } else {
          table.append({ id: index + 1, kind });
        }
      });
    }
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        for (const definition of definitions) {
          await observeNullValueTable(snapshot, duckdb, definition, observed);
        }
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // 同じ directory を開き直し、NULL を含む値 transform のテーブルをそのまま読める
  let reopenedCount = 0;
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    for (const definition of definitions) {
      await reopened.openTable(definition.table, definition.schema, {
        partition: definition.partition,
      });
      const rows = await reopened.read(definition.table);
      reopenedCount += rows.length;
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }

  return {
    ...observed,
    reopenedCount,
  };
}

/**
 * 実行中に partition spec を変えても、古い spec と新しい spec の行を両方読めることを確かめる
 *
 * 受け付けた時刻の 1 時間ごとの spec で書いた行と、kind の identity transform に変えた後の
 * 行を同じテーブルに入れる。metadata.json には spec の履歴が残り、manifest は spec ごとに
 * 分かれる。DuckDB は両方の spec のデータファイルを 1 つのテーブルとして読む。
 */
async function partitionEvolutionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("partition-evolution");
  const tableName = "evolved_events";
  const schema = { id: "int32", kind: "string" } as const;

  let dataFiles = 0;
  let paths: readonly string[] = [];
  let specCount = -1;
  let defaultSpecId = -1;
  let specTransforms: readonly string[] = [];
  let manifestSpecIds: readonly number[] = [];
  let duckCount = 0;
  let duckTotal = 0;
  let duckIds = 0;
  let metadataOnlyDefaultSpecId = -1;
  let metadataOnlyDataFiles = 0;
  let metadataOnlyDuckCount = 0;

  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 3 },
  });
  try {
    const table = await store.openTable(tableName, schema, { partition: { transform: "hour" } });
    table.append({ id: 1, kind: "a" });
    table.append({ id: 2, kind: "b" });
    await store.commit();

    // 同じテーブルの spec を identity に変える。開いていたセグメントは確定し、以降の行は
    // 新しい spec で書かれる
    const specId = await store.alterPartition(tableName, { column: "kind", transform: "identity" });
    if (specId !== 1) {
      throw new Error(`partition spec id is not 1: specId=${specId}`);
    }

    // 行を追加せずにコミットしても、metadata.json の spec の履歴だけを新しい版として公開する
    await store.commit();
    const metadataOnly = await store.snapshot();
    try {
      const record = metadataOnly.records.get(tableName);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      metadataOnlyDataFiles = record.dataFiles.length;
      const metadata = JSON.parse(new TextDecoder().decode(record.metadataBytes)) as unknown;
      if (typeof metadata === "object" && metadata !== null) {
        const defaultId: unknown = Reflect.get(metadata, "default-spec-id");
        metadataOnlyDefaultSpecId = typeof defaultId === "number" ? defaultId : -1;
      }
      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        await duckdb.register(record, await filesOfRecord(metadataOnly, tableName, record));
        const rows = await duckdb.query(
          `SELECT count(*) AS count FROM iceberg_scan('${record.tablePath}', version = '${record.version}')`,
        );
        metadataOnlyDuckCount = readNumber(rows[0], "count");
      } finally {
        await duckdb.close();
      }
    } finally {
      await metadataOnly.close();
    }

    table.append({ id: 3, kind: "a" });
    table.append({ id: 4, kind: "c" });
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("カタログにテーブルのレコードがない");
      }
      dataFiles = record.dataFiles.length;
      paths = record.dataFiles.map((file) => file.relativePath).toSorted();

      // metadata.json の partition-specs は履歴全体であり、default-spec-id が現在の spec
      const metadata: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      if (typeof metadata === "object" && metadata !== null) {
        const specs: unknown = Reflect.get(metadata, "partition-specs");
        if (Array.isArray(specs)) {
          specCount = specs.length;
          specTransforms = specs.flatMap((spec) => {
            if (typeof spec !== "object" || spec === null) {
              return [];
            }
            const fields: unknown = Reflect.get(spec, "fields");
            return Array.isArray(fields)
              ? fields.map((field) =>
                  typeof field === "object" && field !== null
                    ? String(Reflect.get(field, "transform"))
                    : "",
                )
              : [];
          });
        }
        const defaultId: unknown = Reflect.get(metadata, "default-spec-id");
        defaultSpecId = typeof defaultId === "number" ? defaultId : -1;
      }
      // manifest list のエントリーは、spec ID ごとに分かれている
      const manifests: unknown = JSON.parse(record.manifestsJson ?? "[]");
      if (Array.isArray(manifests)) {
        manifestSpecIds = manifests
          .map((entry): unknown =>
            typeof entry === "object" && entry !== null
              ? Reflect.get(entry, "partitionSpecId")
              : undefined,
          )
          .filter((value): value is number => typeof value === "number")
          .toSorted((left, right) => left - right);
      }

      const duckdb = new DuckDbIceberg();
      await duckdb.open();
      try {
        await duckdb.register(record, await filesOfRecord(snapshot, tableName, record));
        const rows = await duckdb.query(
          `SELECT count(*) AS count, count(DISTINCT id) AS ids, CAST(sum(id) AS BIGINT) AS total FROM iceberg_scan('${record.tablePath}', version = '${record.version}')`,
        );
        const [row] = rows;
        duckCount = readNumber(row, "count");
        duckIds = readNumber(row, "ids");
        duckTotal = Number(readIntegerString(row, "total"));
      } finally {
        await duckdb.close();
      }
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
  }

  // 同じディレクトリを開き直しても、履歴を復元して現在の spec で登録できる
  let reopenedCount = 0;
  let mismatchError = "";
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await reopened.openTable(tableName, schema, {
      partition: { column: "kind", transform: "identity" },
    });
    const reopenedRows = await reopened.read(tableName);
    reopenedCount = reopenedRows.length;
    try {
      // 現在の spec と違う指定での登録は拒否する。変更は alterPartition でだけ行える
      await reopened.openTable(tableName, schema, { partition: { transform: "hour" } });
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }

  return {
    dataFiles,
    paths,
    specCount,
    defaultSpecId,
    specTransforms,
    manifestSpecIds,
    duckCount,
    duckIds,
    duckTotal,
    metadataOnlyDefaultSpecId,
    metadataOnlyDataFiles,
    metadataOnlyDuckCount,
    reopenedCount,
    mismatchError,
  };
}

/**
 * データファイルが 0 件のままスキーマを広げても、commit できることを確かめる
 *
 * 置き換えるファイルが 0 件でも、operation を replace にしなければ、Iceberg のスキーマと
 * 前の版の metadata が食い違って commit が永久に失敗する。0 件のデータファイルを持つ版は、
 * 保持期間でデータをすべて期限切れにすると作れる。
 */
async function emptySchemaEvolutionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("empty-schema");
  const hourMs = 3_600_000;
  // 3 時間前のデータを作り、開き直すときに保持期間を 1 時間に短くして期限切れにする
  const seed = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    initialWallOffsetMs: -3 * hourMs,
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "old" });
  } finally {
    await seed.close();
  }
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: false,
  });
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: { maxAgeMs: hourMs } });
    // 起動後の猶予を過ぎさせ、コミットで期限切れのデータを最新の版から外す
    await storeInternalOperations(store).advanceClock(hourMs);
    await store.commit();
    const initialVersion = await currentVersionOf(store, BASIC_TABLE);
    const beforeRowsOfTable = await store.read(BASIC_TABLE);
    const beforeRows = beforeRowsOfTable.length;

    // 履歴の自動削除を無効にしていても、期限切れのデータを含む版は新たに開けない
    let previousExpired = false;
    try {
      const previous = await snapshotHistoryOf(store).atVersion(initialVersion - 1);
      await previous.close();
    } catch (error) {
      if (!(error instanceof SnapshotVersionNotFoundError)) {
        throw error;
      }
      previousExpired = true;
    }

    // データファイルが 0 件のまま、NULL を許容するカラムを末尾に足して公開する
    await store.openTable(BASIC_TABLE, { ...BASIC_SCHEMA, region: "string?" });
    const commitError = await errorOfOperation(() => store.commit());
    const extendedVersion = await currentVersionOf(store, BASIC_TABLE);

    // 広げたスキーマのまま行を追加でき、読める
    const table = await store.openTable(BASIC_TABLE, { ...BASIC_SCHEMA, region: "string?" });
    table.append({ id: 2, value: 2, name: "one", region: "tyo" });
    table.append({ id: 3, value: 3, name: "two", region: "osa" });
    await store.commit();
    const rows = await store.read(BASIC_TABLE);
    const finalVersion = await currentVersionOf(store, BASIC_TABLE);
    const snapshot = await store.snapshot();
    let schemaCount = -1;
    let dataFiles = -1;
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record !== undefined) {
        const { schemaCount: recordedSchemaCount } = schemasOfMetadata(record.metadataBytes);
        schemaCount = recordedSchemaCount;
        dataFiles = record.dataFiles.length;
      }
    } finally {
      await snapshot.close();
    }
    return {
      initialVersion,
      beforeRows,
      previousExpired,
      commitError,
      extendedVersion,
      count: rows.length,
      regions: rows.map((row) => String(row["region"])).toSorted(),
      finalVersion,
      extendedAfterInitial: extendedVersion - initialVersion,
      finalAfterExtended: finalVersion - extendedVersion,
      schemaCount,
      dataFiles,
    };
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * 未公開のセグメントがあるテーブルでスキーマを広げても、古いスキーマのファイルを
 * 公開せずに読めることを確かめる
 *
 * データファイルが 0 件の版に追記しただけでは、セグメントは確定済みだが、まだカタログには
 * 公開されていない。その状態でスキーマを広げると、確定済みのセグメントは旧スキーマの
 * Parquet のまま残る。commit の前に新しいスキーマで書き直さないと、新しいスキーマの
 * metadata.json に旧スキーマのファイルが載り、read() がカラムを見つけられずに失敗する。
 */
async function unpublishedSchemaEvolutionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("unpublished-schema");
  const hourMs = 3_600_000;
  // 3 時間前のデータを作り、開き直すときに保持期間を 1 時間に短くして、データファイルが 0 件の版を作る
  const seed = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    initialWallOffsetMs: -3 * hourMs,
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "old" });
  } finally {
    await seed.close();
  }
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: { maxAgeMs: hourMs } });
    // 起動後の猶予を過ぎさせ、コミットで期限切れのデータを最新の版から外す
    await storeInternalOperations(store).advanceClock(hourMs);
    await store.commit();
    const emptyVersion = await currentVersionOf(store, BASIC_TABLE);
    const emptyRowsOfTable = await store.read(BASIC_TABLE);
    const emptyRows = emptyRowsOfTable.length;

    // commit せずに追記し、行をワーカーへ送る。スキーマを広げると、開いているセグメントが
    // 旧スキーマのまま確定する
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 2, value: 2, name: "one" });
    table.append({ id: 3, value: 3, name: "two" });
    table.flush();
    await store.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    const commitError = await errorOfOperation(() => store.commit());
    const extendedVersion = await currentVersionOf(store, BASIC_TABLE);

    // 書き直したファイルは新しいスキーマを持ち、Ake からも DuckDB からも読める
    const rows = await store.read(BASIC_TABLE);
    const ids = [...new Set(rows.map((row) => Number(row["id"])))].toSorted(
      (left, right) => left - right,
    );
    let duckCount = -1;
    let dataFiles = -1;
    let schemaCount = -1;
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      dataFiles = record.dataFiles.length;
      const { schemaCount: recordedSchemaCount } = schemasOfMetadata(record.metadataBytes);
      schemaCount = recordedSchemaCount;
      const built = await buildIcebergTable({
        directory,
        table: BASIC_TABLE,
        schema: EXTENDED_SCHEMA,
        snapshot,
        version: record.version,
      });
      const [row] = await queryRecord(
        record,
        built.dataFiles.map((file) => file.file),
        "count(*) AS count",
      );
      duckCount = readNumber(row, "count");
    } finally {
      await snapshot.close();
    }
    return {
      emptyVersion,
      emptyRows,
      commitError,
      extendedAfterEmpty: extendedVersion - emptyVersion,
      count: rows.length,
      ids,
      notes: rows.map((row) => row["note"]),
      dataFiles,
      schemaCount,
      duckCount,
    };
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * JSON テーブルのパーティションを、エンジンと metadata の両方へ渡すことを確かめる
 *
 * 省略時は hour であり、day を指定した場合はエンジンも day のウィンドウで書き、
 * metadata.json の partition spec も day になる。
 */
async function jsonPartitionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-partition");
  let valuePartitionError = "";
  let mismatchError = "";
  let reopenedCount = 0;
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  let transform = "";
  let partitionStartMs: number | undefined;
  let dayAligned = false;
  try {
    const table = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "day" });
    table.appendJson('{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a"}');
    table.appendJson('{"time":"2026-12-01T00:00:01Z","status":201,"path":"/b"}');
    await store.commit();

    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(JSON_TABLE);
      if (record === undefined) {
        throw new Error("JSON テーブルのカタログレコードが無い");
      }
      const specs = partitionSpecsOfMetadata(record.metadataBytes);
      transform = specs?.[0]?.[0]?.transform ?? "";
      const segment = snapshot.segments.find((entry) => entry.table === JSON_TABLE);
      partitionStartMs = segment?.partitionStartMs;
      dayAligned = partitionStartMs !== undefined && partitionStartMs % 86_400_000 === 0;
    } finally {
      await snapshot.close();
    }
    // 値 transform は JSON テーブルでは受け付けない
    try {
      await store.openJsonTable("json_value_events", JSON_SCHEMA, {
        partition: { column: "status", transform: "identity" },
      });
      valuePartitionError = "none";
    } catch (error) {
      valuePartitionError = errorMessage(error);
    }
  } finally {
    await store.close();
  }
  // 同じ day の指定なら開き直せる。hour へ変えた指定は拒否する
  const reopened = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    await reopened.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "day" });
    const reopenedRows = await reopened.read(JSON_TABLE);
    reopenedCount = reopenedRows.length;
    try {
      await reopened.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "hour" });
      mismatchError = "none";
    } catch (error) {
      mismatchError =
        error instanceof PartitionSpecMismatchError
          ? "PartitionSpecMismatchError"
          : errorMessage(error);
    }
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }
  return {
    transform,
    partitionStartMs,
    dayAligned,
    valuePartitionError,
    reopenedCount,
    mismatchError,
  };
}

/**
 * commit する前に、同じタブで JSON テーブルのスキーマと partition spec を変えると、
 * partition spec の不一致より先にスキーマの不一致になることを確かめる
 *
 * このタブの低レベル Store の登録は、スキーマと partition spec を合わせた定義で照合する。
 * 修正前は、スキーマだけを変えると汎用の Error になり、partition spec も変えると
 * PartitionSpecMismatchError が先に返っていた。いまはどちらも SchemaMismatchError にし、
 * 拒否の後も正しい定義で登録し直せば commit と read ができることを確かめる。
 * payload のカラム名と Shredding の構成だけを変えた登録も、スキーマの不一致にする。
 */
async function jsonRegistrationMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("json-mismatch");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  let schemaMismatch = "";
  let schemaAndPartitionMismatch = "";
  let payloadMismatch = "";
  let shreddedMismatch = "";
  let count = 0;
  try {
    // commit せずに JSON テーブルを登録し、行を 1 つ追加する
    const table = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "hour" });
    table.appendJson('{"time":"2026-12-01T00:00:00Z","status":200,"path":"/a"}');
    // スキーマだけを変えた登録は、partition spec が同じでもスキーマの不一致にする
    try {
      await store.openJsonTable(JSON_TABLE, JSON_MISMATCH_SCHEMA, { partition: "hour" });
      schemaMismatch = "none";
    } catch (error) {
      schemaMismatch = registrationErrorNameOf(error);
    }
    // スキーマと partition spec を同時に変えた登録も、partition spec の不一致より先に
    // スキーマの不一致にする
    try {
      await store.openJsonTable(JSON_TABLE, JSON_MISMATCH_SCHEMA, { partition: "day" });
      schemaAndPartitionMismatch = "none";
    } catch (error) {
      schemaAndPartitionMismatch = registrationErrorNameOf(error);
    }
    // payload のカラム名だけを変えた登録も、スキーマの不一致にする
    try {
      await store.openJsonTable(JSON_TABLE, JSON_PAYLOAD_MISMATCH_SCHEMA, { partition: "hour" });
      payloadMismatch = "none";
    } catch (error) {
      payloadMismatch = registrationErrorNameOf(error);
    }
    // Shredding するキーだけを変えた登録も、スキーマの不一致にする
    try {
      await store.openJsonTable(JSON_TABLE, JSON_SHREDDED_MISMATCH_SCHEMA, { partition: "hour" });
      shreddedMismatch = "none";
    } catch (error) {
      shreddedMismatch = registrationErrorNameOf(error);
    }
    // 拒否の後も、正しいスキーマと partition spec で登録し直して追記できる
    const retried = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "hour" });
    retried.appendJson('{"time":"2026-12-01T00:00:01Z","status":201,"path":"/b"}');
    await store.commit();
    const rows = await store.read(JSON_TABLE);
    count = rows.length;
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
  return { schemaMismatch, schemaAndPartitionMismatch, payloadMismatch, shreddedMismatch, count };
}

/**
 * __proto__ と同名のカラムを持つテーブルに書き込み、行を読み戻せることを確かめる
 *
 * 行は通常のオブジェクトとして組み立てる。`__proto__` への代入は Object.prototype の
 * セッターに吸収され、自身のプロパティにならないため、そのカラムの値が読めなくなる。
 * 読み戻した行が `__proto__` を自身のプロパティとして持ち、スプレッド、Object.keys、
 * JSON 化が今までどおり使えることを確かめる。
 */
async function prototypeColumnScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("prototype-column");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(PROTOTYPE_TABLE, PROTOTYPE_COLUMN_SCHEMA);
    for (const row of PROTOTYPE_COLUMN_ROWS) {
      table.append(row);
    }
    await store.commit();
    const rows = await store.read(PROTOTYPE_TABLE);
    return {
      count: rows.length,
      // 行の組み立てが、プロトタイプを差し替えたオブジェクトになっていない
      normalPrototype: rows.every((row) => Object.getPrototypeOf(row) === Object.prototype),
      // __proto__ が自身のプロパティとして読める
      ownProtos: rows.map((row) => Object.hasOwn(row, "__proto__")),
      protoValues: rows.map((row) => row["__proto__"]),
      // 既存の利用者 (プロパティの列挙、スプレッド、JSON 化) がそのまま使える
      keys: rows.map((row) => Object.keys(row)),
      spreadProtos: rows.map((row) => ({ ...row })["__proto__"]),
      // JSON 化でカラムが失われないことを確かめる。JSON の往復は、値の型を unknown で
      // 受け取ってから読む
      // oxlint-disable-next-line unicorn/prefer-structured-clone -- JSON 化の往復を確かめる
      jsonProtos: rows.map((row) => propertyOf(JSON.parse(JSON.stringify(row)), "__proto__")),
      stringValues: rows.map((row) => row["toString"]),
      constructorValues: rows.map((row) => row["constructor"]),
    };
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * 同じ名前をスカラーカラムのテーブルと JSON テーブルで登録しようとしたときに、
 * 高レベル API が TableKindMismatchError を返し、エンジンの登録を変えないことを確かめる
 *
 * スカラーカラムのテーブルを先に登録した場合と、JSON テーブルを先に登録した場合の両方を
 * 確かめる。拒否の後も元の種別のまま commit と read ができることで、エンジンの登録が
 * 変わっていないことを確かめる。
 */
async function tableKindMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("kind-mismatch");
  const store = await openTestStore({
    directory,
    autoCommit: false,
    compaction: { automatic: false },
  });
  let scalarThenJson = "";
  let jsonThenScalar = "";
  let scalarCount = 0;
  let jsonCount = 0;
  try {
    // スカラーカラムのテーブルを登録し、同じ名前を JSON テーブルとして登録しようとする
    const scalar = await store.openTable(KIND_MISMATCH_SCALAR_TABLE, BASIC_SCHEMA);
    scalar.append({ id: 1, value: 1, name: "scalar" });
    try {
      await store.openJsonTable(KIND_MISMATCH_SCALAR_TABLE, JSON_SCHEMA);
      scalarThenJson = "none";
    } catch (error) {
      scalarThenJson = registrationErrorNameOf(error);
    }
    // 逆向きも確かめる。JSON テーブルを登録し、同じ名前をスカラーカラムのテーブルとして
    // 登録しようとする
    const json = await store.openJsonTable(KIND_MISMATCH_JSON_TABLE, JSON_SCHEMA);
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    try {
      await store.openTable(KIND_MISMATCH_JSON_TABLE, BASIC_SCHEMA);
      jsonThenScalar = "none";
    } catch (error) {
      jsonThenScalar = registrationErrorNameOf(error);
    }
    // 拒否の後も、元の種別のまま commit と read ができる
    await store.commit();
    const scalarRows = await store.read(KIND_MISMATCH_SCALAR_TABLE);
    const jsonRows = await store.read(KIND_MISMATCH_JSON_TABLE);
    scalarCount = scalarRows.length;
    jsonCount = jsonRows.length;
  } finally {
    await store.close();
    await IcebergStore.destroy(directory);
  }
  return { scalarThenJson, jsonThenScalar, scalarCount, jsonCount };
}

/**
 * commit 済みのテーブルと別の種別で登録しようとすると、カタログの metadata.json の
 * 種別との比較で TableKindMismatchError になることを確かめる
 *
 * エンジンは最後のタブを閉じると破棄される。開き直した直後は、カタログにだけ
 * スカラーカラムのテーブルと JSON テーブルがあり、共有しているエンジンにもこのタブの
 * 登録にも種別が無い。この状態の種別は metadata.json からしか分からないため、
 * スキーマの照合より先に種別の不一致を返さなければならない。両方向について、拒否の後も
 * 元の種別で登録し直して commit 済みの行を読めることと、カタログの版が増えていない
 * ことを確かめる。
 */
async function committedTableKindMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("committed-kind");
  const options = {
    directory,
    autoCommit: false,
    // 誤って版が増えた場合に、登録の前後で保持数の違いを検出できるようにする
    snapshotRetention: { minCount: 2 },
    compaction: { automatic: false },
  } as const;
  // スカラーカラムのテーブルと JSON テーブルを commit してから、エンジンを破棄する
  const store = await openTestStore(options);
  try {
    const scalar = await store.openTable(KIND_MISMATCH_SCALAR_TABLE, BASIC_SCHEMA);
    scalar.append({ id: 1, value: 1, name: "scalar" });
    const json = await store.openJsonTable(KIND_MISMATCH_JSON_TABLE, JSON_SCHEMA);
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    await store.commit();
  } finally {
    await store.close();
  }

  // 開き直した直後は、エンジンにもこのタブの登録にも種別が無い
  const reopened = await openTestStore(options);
  let scalarThenJson = "";
  let jsonThenScalar = "";
  let scalarVersionsBefore = 0;
  let scalarVersionsAfter = 0;
  let jsonVersionsBefore = 0;
  let jsonVersionsAfter = 0;
  let scalarCount = 0;
  let jsonCount = 0;
  try {
    const scalarVersions = await snapshotHistoryOf(reopened).versions(KIND_MISMATCH_SCALAR_TABLE);
    const jsonVersions = await snapshotHistoryOf(reopened).versions(KIND_MISMATCH_JSON_TABLE);
    scalarVersionsBefore = scalarVersions.length;
    jsonVersionsBefore = jsonVersions.length;
    // スカラーカラムのテーブルとして commit 済みの名前を、JSON テーブルとして登録する
    try {
      await reopened.openJsonTable(KIND_MISMATCH_SCALAR_TABLE, JSON_SCHEMA);
      scalarThenJson = "none";
    } catch (error) {
      scalarThenJson = registrationErrorNameOf(error);
    }
    // JSON テーブルとして commit 済みの名前を、スカラーカラムのテーブルとして登録する
    try {
      await reopened.openTable(KIND_MISMATCH_JSON_TABLE, BASIC_SCHEMA);
      jsonThenScalar = "none";
    } catch (error) {
      jsonThenScalar = registrationErrorNameOf(error);
    }
    // 拒否の後も元の種別で登録でき、commit 済みの行を読める
    await reopened.openTable(KIND_MISMATCH_SCALAR_TABLE, BASIC_SCHEMA);
    await reopened.openJsonTable(KIND_MISMATCH_JSON_TABLE, JSON_SCHEMA);
    const scalarRows = await reopened.read(KIND_MISMATCH_SCALAR_TABLE);
    const jsonRows = await reopened.read(KIND_MISMATCH_JSON_TABLE);
    scalarCount = scalarRows.length;
    jsonCount = jsonRows.length;
    // 拒否と登録し直しで、カタログの版は増えない
    const scalarVersionsAfterRegistration = await snapshotHistoryOf(reopened).versions(
      KIND_MISMATCH_SCALAR_TABLE,
    );
    const jsonVersionsAfterRegistration =
      await snapshotHistoryOf(reopened).versions(KIND_MISMATCH_JSON_TABLE);
    scalarVersionsAfter = scalarVersionsAfterRegistration.length;
    jsonVersionsAfter = jsonVersionsAfterRegistration.length;
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }
  return {
    scalarThenJson,
    jsonThenScalar,
    scalarCount,
    jsonCount,
    scalarVersionsBefore,
    scalarVersionsAfter,
    jsonVersionsBefore,
    jsonVersionsAfter,
  };
}

/**
 * 低レベル Store が、同じタブで同じ名前を別の種別で登録しようとしたことを、
 * StoreTableKindMismatchError として返すことを確かめる
 *
 * 高レベル API の TableKindMismatchError は、このエラーを変換したものである。拒否の後も
 * 同じ種別の登録と commit ができることで、エンジンの登録が変わっていないことを確かめる。
 */
async function storeTableKindMismatchScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("kind-mismatch-store");
  const store = await Store.open({ directory });
  let errorName = "";
  let typed = false;
  let committed = false;
  try {
    await store.table(KIND_MISMATCH_SCALAR_TABLE, BASIC_SCHEMA);
    try {
      await store.jsonTable(KIND_MISMATCH_SCALAR_TABLE, JSON_SCHEMA);
      errorName = "none";
    } catch (error) {
      errorName = errorNameOf(error);
      typed = isStoreTableKindMismatchError(error);
    }
    // エンジンの登録が変わっていないことを、同じ種別の登録と commit で確かめる
    const table = await store.table(KIND_MISMATCH_SCALAR_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "scalar" });
    await store.commit();
    committed = true;
  } finally {
    await closeStore(store, directory);
  }
  return { errorName, typed, committed };
}

/**
 * 保持期間がパーティションの時間単位より短いテーブルを、公開 API が拒否することを確かめる
 *
 * IcebergStore はエンジンを retention: false で起動するため、この比較はストアが行う。
 */
async function retentionPartitionUnitScenario(): Promise<Record<string, unknown>> {
  const shortDirectory = newDirectory("retention-short");
  const errors: Record<string, string> = {};
  const shortStore = await openTestStore({
    directory: shortDirectory,
    retention: { maxAgeMs: 10 * 60_000 },
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    // 既定の hour は 1 時間であるため、10 分の保持期間では短すぎる
    errors["default"] = await errorOfOperation(() =>
      shortStore.openTable(BASIC_TABLE, BASIC_SCHEMA),
    );
    errors["hour"] = await errorOfOperation(() =>
      shortStore.openTable(METRICS_TABLE, METRICS_SCHEMA, { partition: "hour" }),
    );
    errors["day"] = await errorOfOperation(() =>
      shortStore.openTable("day_events", BASIC_SCHEMA, { partition: "day" }),
    );
    errors["json"] = await errorOfOperation(() =>
      shortStore.openJsonTable(JSON_TABLE, JSON_SCHEMA),
    );
  } finally {
    await shortStore.close();
    await IcebergStore.destroy(shortDirectory);
  }

  // テーブルの保持期間が時間単位と同じなら登録できる
  const boundaryDirectory = newDirectory("retention-boundary");
  let boundaryError = "";
  let alterError = "";
  const boundaryStore = await openTestStore({
    directory: boundaryDirectory,
    retention: { maxAgeMs: 86_400_000 },
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    boundaryError = await errorOfOperation(async () => {
      const table = await boundaryStore.openTable(BASIC_TABLE, BASIC_SCHEMA, {
        retention: { maxAgeMs: 3_600_000 },
      });
      // パーティションの変更を検証するため、保持期間の境界で開いたテーブルに 1 行入れて公開する
      table.append({ id: 1, value: 1, name: "row" });
      await boundaryStore.commit();
    });
    errors["jsonTable"] = await errorOfOperation(() =>
      boundaryStore.openJsonTable(JSON_TABLE, JSON_SCHEMA, { retention: { maxAgeMs: 3_599_999 } }),
    );
    errors["limit"] = await errorOfOperation(() =>
      boundaryStore.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: { maxAgeMs: 86_400_001 } }),
    );
    // 上限を超えた再指定が失敗しても、保存済みの 1 時間でパーティションの変更を検証する
    alterError = await errorOfOperation(() => boundaryStore.alterPartition(BASIC_TABLE, "day"));
    // 読み取り中は保存済みの設定で開けるが、変更では自分のロックを待たずに失敗する
    await boundaryStore.withSnapshot(async () => {
      await boundaryStore.openTable(BASIC_TABLE, BASIC_SCHEMA);
      errors["snapshot"] = await errorOfOperation(() =>
        boundaryStore.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: {} }),
      );
    });
  } finally {
    await boundaryStore.close();
    await IcebergStore.destroy(boundaryDirectory);
  }
  return { errors, boundaryError, alterError };
}

/** テーブルを開き直さなくても、保存した保持期間で起動時の候補と期限切れを判定する */
async function tableRetentionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("table-retention");
  const hour = 3_600_000;
  const options = { directory, autoCommit: false, compaction: { automatic: false } };
  const seed = await openTestStore({ ...options, initialWallOffsetMs: -4 * hour });
  let schemaError: string;
  let tableMaxBytesError: string;
  try {
    const events = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, {
      retention: { maxAgeMs: hour },
    });
    const logs = await seed.openJsonTable(JSON_TABLE, JSON_SCHEMA, {
      retention: { maxAgeMs: 24 * hour },
    });
    events.append({ id: 1, value: 10, name: "retained" });
    logs.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    await seed.commit();
    // 追記せずに片方は解除、もう片方は 2 時間に変更する
    await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, { retention: {} });
    await seed.openJsonTable(JSON_TABLE, JSON_SCHEMA, { retention: { maxAgeMs: 2 * hour } });
    // 登録に失敗しても、直前の設定を消さない
    schemaError = await errorOfOperation(() =>
      seed.openJsonTable(JSON_TABLE, JSON_MISMATCH_SCHEMA, { retention: {} }),
    );
    // 容量の上限はテーブルごとに指定できない。指定しても登録を変えない
    tableMaxBytesError = await errorOfOperation(() =>
      seed.openTable(BASIC_TABLE, BASIC_SCHEMA, {
        // @ts-expect-error 容量の上限はストア全体だけで指定する
        retention: { maxBytes: 1024 },
      }),
    );
  } finally {
    await seed.close();
  }
  // 保存済みの期間を、新しい上限に合わせて勝手に短縮しない
  const limitError = await errorOfOperation(async () => {
    const store = await openTestStore({ ...options, retention: { maxAgeMs: hour } });
    await store.close();
  });
  const reopened = await openTestStore({ ...options, retention: { maxAgeMs: 24 * hour } });
  try {
    await storeInternalOperations(reopened).advanceClock(2 * hour);
    await reopened.commit();
    await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await reopened.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    return await reopened.withSnapshot(({ records }) => ({
      schemaError,
      tableMaxBytesError,
      limitError,
      candidates: reopened.startupExpiryCandidates.segments,
      events: records.get(BASIC_TABLE)?.dataFiles.length,
      logs: records.get(JSON_TABLE)?.dataFiles.length,
    }));
  } finally {
    await reopened.close();
    await IcebergStore.destroy(directory);
  }
}

/**
 * 容量の上限を超えたときに、古い時間ウィンドウを 1 つずつ落とす
 *
 * 未来のウィンドウと、上限を指定せずに開き直した後は何も落とさないことを確かめる。
 * テーブルを開いてエンジンの確定済みセグメントも登録した状態で、カタログから落とした
 * データが次の commit で再公開されないことも確かめる。
 */
async function capacityRetentionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-retention");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 3 時間前から 1 時間ごとに 3 つのウィンドウを作り、最後に未来のウィンドウを作る。
  // 未来のウィンドウは、現在のウィンドウと同じく容量による削除の対象にしない
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - Date.now() - 3 * hourMs,
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let window = 0; window < 3; window += 1) {
      const rows = 20 + window * 10;
      for (let row = 0; row < rows; row += 1) {
        table.append({ id: window * 100 + row, value: row, name: `window-${window}-${row}` });
      }
      await seed.commit();
      await storeInternalOperations(seed).advanceClock(hourMs);
    }
    // 2 時間進めて、未来のウィンドウを作る
    await storeInternalOperations(seed).advanceClock(2 * hourMs);
    table.append({ id: 999, value: 999, name: "future" });
    await seed.commit();
    // 古いウィンドウと残すウィンドウの行を削除し、1 つの Puffin に削除ベクターを共有させる
    await seed.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 0 || Number(row["id"]) === 200,
    );
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const initialWindows = windowStartsOf(initial);
  const [oldest, second, third, future] = initialWindows;
  if (oldest === undefined || second === undefined || third === undefined || future === undefined) {
    throw new Error(`容量の判定に使うウィンドウの数が違う: actual=${initialWindows.length}`);
  }
  // 古い 2 ウィンドウを落とすと、3 番目に古いウィンドウと未来のウィンドウと Puffin の合計になる上限
  const maxBytes = Number(
    (initial.windows.get(third) ?? 0n) + (initial.windows.get(future) ?? 0n) + initial.puffinBytes,
  );
  if (initial.puffinPaths.length !== 1) {
    throw new Error(`削除ベクターの Puffin が 1 つでない: actual=${initial.puffinPaths.length}`);
  }
  const initialPuffin = initial.puffinPaths[0] ?? "";

  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterFirst: readonly number[];
  let afterSecond: readonly number[];
  let afterThird: readonly number[];
  let afterFourth: readonly number[];
  let puffinAfterSecond: boolean;
  try {
    // テーブルを開いて、エンジンの確定済みセグメントも登録する
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();
    afterFirst = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    await store.commit();
    const secondState = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterSecond = windowStartsOf(secondState);
    puffinAfterSecond = secondState.puffinPaths.includes(initialPuffin);
    await store.commit();
    afterThird = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    await store.commit();
    afterFourth = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
  } finally {
    await store.close();
  }
  // 上限を指定せずに開き直しても、残っているウィンドウは落とさない
  const reopened = await openTestStore(options);
  let afterReopen: readonly number[];
  let remainingRows: number;
  try {
    await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await reopened.commit();
    afterReopen = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    const rows = await reopened.read(BASIC_TABLE);
    remainingRows = rows.length;
  } finally {
    await reopened.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    oldest,
    second,
    third,
    future,
    maxBytes,
    afterFirst,
    afterSecond,
    afterThird,
    afterFourth,
    puffinAfterSecond,
    afterReopen,
    remainingRows,
  };
}

/**
 * アクティブなウィンドウと未来のウィンドウは、容量の上限を超えても落とさない
 *
 * 上限を 1 バイトにしても、完了済みのウィンドウだけが落ち、書き込みは拒否されない。
 */
async function capacityRetentionActiveScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-active");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - Date.now() - 3 * hourMs,
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let window = 0; window < 3; window += 1) {
      for (let row = 0; row < 10; row += 1) {
        table.append({ id: window * 100 + row, value: row, name: `window-${window}-${row}` });
      }
      await seed.commit();
      await storeInternalOperations(seed).advanceClock(hourMs);
    }
  } finally {
    await seed.close();
  }
  const initialStarts = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
  const [oldest, active, future] = initialStarts;
  if (oldest === undefined || active === undefined || future === undefined) {
    throw new Error(`容量の判定に使うウィンドウの数が違う: actual=${initialStarts.length}`);
  }
  // ロジカルウォールを 2 時間前にして開く。-2 時間のウィンドウがアクティブになり、
  // -1 時間のウィンドウは未来になる
  const store = await openTestStore({
    ...options,
    retention: { maxBytes: 1 },
    initialWallOffsetMs: hourStart - Date.now() - 2 * hourMs,
  });
  let afterFirst: readonly number[];
  let afterSecond: readonly number[];
  let afterAppend: readonly number[];
  let rowCount: number;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();
    afterFirst = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    await store.commit();
    afterSecond = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    // 上限を超えていても、アクティブなウィンドウへの書き込みは受け付ける
    table.append({ id: 999, value: 999, name: "active" });
    await store.commit();
    afterAppend = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { oldest, active, future, afterFirst, afterSecond, afterAppend, rowCount };
}

/**
 * 容量による削除は全テーブルをまたいで古い順に行い、まだ開いていないテーブルも対象にする
 *
 * テーブルごとの保持期間が長くても、容量の順序には使わない。
 */
async function capacityRetentionTablesScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-tables");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - Date.now() - 3 * hourMs,
  });
  try {
    const events = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, {
      retention: { maxAgeMs: 2 * 24 * hourMs },
    });
    const metrics = await seed.openTable(METRICS_TABLE, METRICS_SCHEMA, {
      retention: { maxAgeMs: 60 * 24 * hourMs },
    });
    for (let row = 0; row < 10; row += 1) {
      metrics.append({ label: `old-${row}`, amount: BigInt(row) });
    }
    await seed.commit();
    await storeInternalOperations(seed).advanceClock(hourMs);
    for (let row = 0; row < 15; row += 1) {
      events.append({ id: row, value: row, name: `event-${row}` });
    }
    await seed.commit();
    await storeInternalOperations(seed).advanceClock(hourMs);
    for (let row = 0; row < 20; row += 1) {
      metrics.append({ label: `new-${row}`, amount: BigInt(row) });
    }
    for (let row = 0; row < 25; row += 1) {
      events.append({ id: 100 + row, value: row, name: `event-new-${row}` });
    }
    await seed.commit();
  } finally {
    await seed.close();
  }
  const eventsInitial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const metricsInitial = await capacityCatalogStateOf(directory, METRICS_TABLE);
  const eventsStarts = windowStartsOf(eventsInitial);
  const metricsStarts = windowStartsOf(metricsInitial);
  const [oldestEvents, newestEvents] = eventsStarts;
  const [oldestMetrics, newestMetrics] = metricsStarts;
  if (
    oldestEvents === undefined ||
    newestEvents === undefined ||
    oldestMetrics === undefined ||
    newestMetrics === undefined
  ) {
    throw new Error("容量の判定に使うテーブルのウィンドウが足りない");
  }
  const total =
    eventsInitial.dataBytes +
    metricsInitial.dataBytes +
    eventsInitial.puffinBytes +
    metricsInitial.puffinBytes;
  // 2 番目に古いウィンドウまで落とすと、残りが上限ちょうどになるようにする
  const maxBytes = Number(
    total -
      (metricsInitial.windows.get(oldestMetrics) ?? 0n) -
      (eventsInitial.windows.get(oldestEvents) ?? 0n),
  );
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterFirstEvents: readonly number[];
  let afterFirstMetrics: readonly number[];
  let afterSecondEvents: readonly number[];
  let afterSecondMetrics: readonly number[];
  let remainingRows: number;
  try {
    // どちらのテーブルも開かない。カタログにあるテーブルはすべて対象になる
    await store.commit();
    afterFirstEvents = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    afterFirstMetrics = windowStartsOf(await capacityCatalogStateOf(directory, METRICS_TABLE));
    await store.commit();
    afterSecondEvents = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    afterSecondMetrics = windowStartsOf(await capacityCatalogStateOf(directory, METRICS_TABLE));
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.openTable(METRICS_TABLE, METRICS_SCHEMA);
    const eventRows = await store.read(BASIC_TABLE);
    const metricRows = await store.read(METRICS_TABLE);
    remainingRows = eventRows.length + metricRows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    oldestEvents,
    newestEvents,
    oldestMetrics,
    newestMetrics,
    afterFirstEvents,
    afterFirstMetrics,
    afterSecondEvents,
    afterSecondMetrics,
    remainingRows,
  };
}

/**
 * 値 transform だけのパーティションは、容量の上限を超えても落とさない
 *
 * 落とせるウィンドウがない場合は上限を超えたまま残し、書き込みも拒否しない。
 */
async function capacityRetentionValueScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-value");
  const catalogName = catalogNameOf(directory);
  const partition: PartitionSpec = [{ column: "name", transform: "identity" }];
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore(options);
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition });
    for (let row = 0; row < 3; row += 1) {
      table.append({ id: row, value: row, name: "a" });
    }
    for (let row = 0; row < 2; row += 1) {
      table.append({ id: 10 + row, value: row, name: "b" });
    }
    await seed.commit();
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const store = await openTestStore({ ...options, retention: { maxBytes: 1 } });
  let afterCommitFiles: number;
  let overLimit: boolean;
  let afterAppendFiles: number;
  let rowCount: number;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition });
    await store.commit();
    const afterCommit = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCommitFiles = afterCommit.dataFileCount;
    overLimit = afterCommit.dataBytes > 1n;
    table.append({ id: 99, value: 99, name: "a" });
    await store.commit();
    const afterAppend = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterAppendFiles = afterAppend.dataFileCount;
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    initialFiles: initial.dataFileCount,
    afterCommitFiles,
    overLimit,
    afterAppendFiles,
    rowCount,
  };
}

/**
 * 複合パーティションでは、同じ時間ウィンドウの値パーティションをまとめて落とす
 */
async function capacityRetentionCompositeScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-composite");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const partition: PartitionSpec = [
    { transform: "hour" },
    { column: "name", transform: "identity" },
  ];
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const offset = hourStart - Date.now() - 2 * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({ ...options, initialWallOffsetMs: offset });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition });
    for (let window = 0; window < 2; window += 1) {
      for (const name of ["a", "b"]) {
        for (let row = 0; row < 5; row += 1) {
          table.append({ id: window * 100 + (name === "a" ? 0 : 50) + row, value: row, name });
        }
      }
      await seed.commit();
      await storeInternalOperations(seed).advanceClock(hourMs);
    }
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const starts = windowStartsOf(initial);
  const [oldest, newest] = starts;
  if (oldest === undefined || newest === undefined) {
    throw new Error(`複合パーティションのウィンドウが足りない: actual=${starts.length}`);
  }
  // 新しいウィンドウだけが収まる上限にする。古いウィンドウの値パーティションは
  // まとめて落ちなければならない
  const maxBytes = Number(initial.windows.get(newest) ?? 0n);
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterWindows: readonly number[];
  let afterFiles: number;
  let rowCount: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition });
    await store.commit();
    const after = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterWindows = windowStartsOf(after);
    afterFiles = after.dataFileCount;
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    oldest,
    newest,
    initialFiles: initial.dataFileCount,
    afterWindows,
    afterFiles,
    rowCount,
  };
}

/**
 * 時間による期限切れと容量による削除は同じ commit で適用される
 *
 * 時間の猶予を過ぎた後は、時間で落とすウィンドウと、容量で落とす 1 ウィンドウが同じ commit で消える。
 */
async function capacityRetentionTimeScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-time");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const offset = hourStart - Date.now() - 3 * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({ ...options, initialWallOffsetMs: offset });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let window = 0; window < 4; window += 1) {
      for (let row = 0; row < 10; row += 1) {
        table.append({ id: window * 100 + row, value: row, name: `window-${window}-${row}` });
      }
      await seed.commit();
      if (window < 3) {
        await storeInternalOperations(seed).advanceClock(hourMs);
      }
    }
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const starts = windowStartsOf(initial);
  const [oldest, second, third, active] = starts;
  if (
    oldest === undefined ||
    second === undefined ||
    third === undefined ||
    active === undefined ||
    starts.length !== 4
  ) {
    throw new Error(`時間と容量の判定に使うウィンドウの数が違う: actual=${starts.length}`);
  }
  // アクティブなウィンドウだけが収まる上限にする。時間で 2 つ、容量で 1 つ落ちる
  const maxBytes = Number(initial.windows.get(active) ?? 0n);
  const store = await openTestStore({
    ...options,
    retention: { maxAgeMs: hourMs, maxBytes },
    initialWallOffsetMs: offset,
  });
  let afterCommit: readonly number[];
  let afterSecondCommit: readonly number[];
  let rowCount: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    // 起動直後の猶予を過ぎるまで進める。ロジカルウォールは現在の時間帯の先頭になる
    await storeInternalOperations(store).advanceClock(3 * hourMs);
    await store.commit();
    afterCommit = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    await store.commit();
    afterSecondCommit = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { oldest, second, third, active, maxBytes, afterCommit, afterSecondCommit, rowCount };
}

/**
 * 時間で落とすウィンドウだけを参照する Puffin は、容量の合計から差し引く
 *
 * Puffin の参照するデータファイルがすべて時間で期限切れになるとき、その Puffin を
 * 合計に含めないことで、余分なウィンドウを容量で落とさないことを確かめる。
 */
async function capacityRetentionPuffinScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-puffin");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const offset = hourStart - Date.now() - 3 * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({ ...options, initialWallOffsetMs: offset });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let window = 0; window < 4; window += 1) {
      for (let row = 0; row < 10; row += 1) {
        table.append({ id: window * 100 + row, value: row, name: `window-${window}-${row}` });
      }
      await seed.commit();
      if (window === 0) {
        // 最初のウィンドウだけを参照する Puffin を作る
        await seed.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) === 0);
      }
      if (window < 3) {
        await storeInternalOperations(seed).advanceClock(hourMs);
      }
    }
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const starts = windowStartsOf(initial);
  const [oldest, second, third, active] = starts;
  if (
    oldest === undefined ||
    second === undefined ||
    third === undefined ||
    active === undefined ||
    starts.length !== 4
  ) {
    throw new Error(`Puffin の判定に使うウィンドウの数が違う: actual=${starts.length}`);
  }
  if (initial.puffinPaths.length !== 1) {
    throw new Error(`削除ベクターの Puffin が 1 つでない: actual=${initial.puffinPaths.length}`);
  }
  // 時間で落ちる 2 ウィンドウと Puffin を除いたデータ量を上限にする。Puffin を
  // 合計から差し引かなければ、残すべき 3 番目のウィンドウまで容量で落ちてしまう
  const maxBytes = Number((initial.windows.get(third) ?? 0n) + (initial.windows.get(active) ?? 0n));
  const store = await openTestStore({
    ...options,
    retention: { maxAgeMs: hourMs, maxBytes },
    initialWallOffsetMs: offset,
  });
  let afterWindows: readonly number[];
  let afterPuffinPaths: readonly string[];
  let rowCount: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await storeInternalOperations(store).advanceClock(3 * hourMs);
    await store.commit();
    const after = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterWindows = windowStartsOf(after);
    afterPuffinPaths = after.puffinPaths;
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { oldest, second, third, active, maxBytes, afterWindows, afterPuffinPaths, rowCount };
}

/**
 * 容量で落とすウィンドウだけを参照する Puffin は、容量の判定で解放する
 *
 * 時間による期限切れを使わず、容量で古いウィンドウを落としたときに Puffin のサイズが
 * 合計から外れることと、Puffin が参照を失うことを確かめる。
 */
async function capacityRetentionPuffinCapacityScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-puffin-cap");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const offset = hourStart - Date.now() - 2 * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({ ...options, initialWallOffsetMs: offset });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let window = 0; window < 3; window += 1) {
      for (let row = 0; row < 10; row += 1) {
        table.append({ id: window * 100 + row, value: row, name: `window-${window}-${row}` });
      }
      await seed.commit();
      if (window === 0) {
        // 最初のウィンドウだけを参照する Puffin を作る
        await seed.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) === 0);
      }
      if (window < 2) {
        await storeInternalOperations(seed).advanceClock(hourMs);
      }
    }
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const starts = windowStartsOf(initial);
  const [oldest, second, active] = starts;
  if (oldest === undefined || second === undefined || active === undefined || starts.length !== 3) {
    throw new Error(`Puffin の容量判定に使うウィンドウの数が違う: actual=${starts.length}`);
  }
  if (initial.puffinPaths.length !== 1) {
    throw new Error(`削除ベクターの Puffin が 1 つでない: actual=${initial.puffinPaths.length}`);
  }
  // 古いウィンドウだけを参照する Puffin を除いたデータ量を上限にする。Puffin を
  // 合計から外さなければ、次のウィンドウまで容量で落ちてしまう
  const maxBytes = Number(
    (initial.windows.get(second) ?? 0n) + (initial.windows.get(active) ?? 0n),
  );
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterFirst: readonly number[];
  let afterSecond: readonly number[];
  let afterPuffinPaths: readonly string[];
  let rowCount: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();
    afterFirst = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    await store.commit();
    const secondState = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterSecond = windowStartsOf(secondState);
    afterPuffinPaths = secondState.puffinPaths;
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { oldest, second, active, maxBytes, afterFirst, afterSecond, afterPuffinPaths, rowCount };
}

/**
 * 複数のウィンドウが共有する Puffin を、パスごとに 1 回だけ数える
 *
 * 古い 2 つのウィンドウの行を削除して 1 つの Puffin に共有させる。上限をデータファイルと
 * Puffin の合計 (Puffin を 1 回だけ数えた値) にすると、容量の判定でどのウィンドウも
 * 落とさない。Puffin を削除ベクターごとに二重に数えると上限を超え、古いウィンドウが
 * 落ちるため、重複排除の回帰を検出できる。
 */
async function capacityRetentionPuffinSharedScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-puffin-shared");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - 2 * hourMs - Date.now(),
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `old-${row}` });
    }
    await seed.commit();
    await storeInternalOperations(seed).advanceClock(hourMs);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 100 + row, value: row, name: `next-${row}` });
    }
    await seed.commit();
    // 2 つのウィンドウの行を削除し、1 つの Puffin に削除ベクターを共有させる
    await seed.deleteWhere(
      BASIC_TABLE,
      (row) => Number(row["id"]) === 0 || Number(row["id"]) === 100,
    );
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  if (initial.puffinPaths.length !== 1 || initial.puffinBytes === 0n) {
    throw new Error(
      `共有する Puffin が 1 つでない: actual=${initial.puffinPaths.length}, bytes=${initial.puffinBytes}`,
    );
  }
  // Puffin を 1 回だけ数えた合計を上限にする。二重に数えると上限を超えて古いウィンドウが落ちる
  const maxBytes = Number(initial.dataBytes + initial.puffinBytes);
  const initialWindows = windowStartsOf(initial);
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterWindows: readonly number[];
  let rowCount: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();
    afterWindows = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    const rows = await store.read(BASIC_TABLE);
    rowCount = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { initialWindows, afterWindows, maxBytes, rowCount };
}

/**
 * 容量で落としたウィンドウを参照する過去版も失効させる
 *
 * コンパクションで置き換えた古いファイルを過去版が参照している状態で、容量でその
 * ウィンドウを落とす。最新版だけでなく、古いファイルを参照する過去版もカタログから
 * 外れ、ファイルが回収されることを確かめる。
 */
async function capacityRetentionHistoryScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-history");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. W に 2 つのファイルを作り、コンパクションで置き換える。過去版は古いファイルを参照する
  const seed = await openTestStore({
    ...options,
    snapshotRetention: { minCount: 2 },
    initialWallOffsetMs: hourStart - 2 * hourMs - Date.now(),
  });
  let compactedCount: number;
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `first-${row}` });
    }
    await seed.commit();
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 100 + row, value: row, name: `second-${row}` });
    }
    await seed.commit();
    const { compacted } = await seed.compact();
    compactedCount = compacted;
  } finally {
    await seed.close();
  }
  // 2. 容量で W を落とす。過去版が参照する古いファイルも期限切れにする
  const store = await openTestStore({
    ...options,
    snapshotRetention: { minCount: 2 },
    retention: { maxBytes: 1 },
  });
  let versions: readonly number[];
  let retainedDataFiles: number;
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    await store.commit();
    versions = await snapshotHistoryOf(store).versions(BASIC_TABLE);
    retainedDataFiles = 0;
    for (const version of versions) {
      const snapshot = await snapshotHistoryOf(store).atVersion(version);
      try {
        retainedDataFiles += snapshot.records.get(BASIC_TABLE)?.dataFiles.length ?? 0;
      } finally {
        await snapshot.close();
      }
    }
  } finally {
    await store.close();
  }
  const listed = await listOpfsFiles(directory);
  const files = listed.filter((file) => file.path.endsWith(".parquet"));
  await destroyIcebergStorage(directory, catalogName);
  return { compacted: compactedCount, versions, retainedDataFiles, parquetFiles: files.length };
}

/**
 * 行リネージを持たないテーブルを容量の候補から外す
 *
 * 古いカタログのテーブルと通常のテーブルを同じストアに置き、容量の上限を超えたときに
 * 行リネージを持たないテーブルは残し、通常のテーブルの古いウィンドウだけを落とす。
 * 落とせないウィンドウで容量の選択が止まらないことを確かめる。
 */
async function capacityRetentionLegacyScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-legacy");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const legacyTable = "legacy_events";
  const normalTable = "normal_events";
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. 両方のテーブルに W1 と W2 のデータを作り、古いテーブルから行リネージを外す
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - 2 * hourMs - Date.now(),
  });
  try {
    const legacy = await seed.openTable(legacyTable, BASIC_SCHEMA);
    const normal = await seed.openTable(normalTable, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      legacy.append({ id: row, value: row, name: `legacy-first-${row}` });
      normal.append({ id: row, value: row, name: `normal-first-${row}` });
    }
    await seed.commit();
    await storeInternalOperations(seed).advanceClock(hourMs);
    for (let row = 0; row < 5; row += 1) {
      legacy.append({ id: 100 + row, value: row, name: `legacy-second-${row}` });
      normal.append({ id: 100 + row, value: row, name: `normal-second-${row}` });
    }
    await seed.commit();
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(legacyTable);
      if (record === undefined) {
        throw new Error("legacy catalog record is missing");
      }
      await catalog.publish({
        ...record,
        dataFiles: record.dataFiles.map(({ firstRowId: _firstRowId, ...file }) => file),
      });
    } finally {
      catalog.close();
    }
  } finally {
    await seed.close();
  }
  // 2. 容量の上限を超えさせ、行リネージを持たないテーブルを残したまま通常のテーブルを落とす
  const store = await openTestStore({ ...options, retention: { maxBytes: 1 } });
  let commitError = "";
  let legacyRowCount: number;
  let normalRowCount: number;
  let legacyWindows: readonly number[];
  let normalWindows: readonly number[];
  try {
    await store.openTable(legacyTable, BASIC_SCHEMA);
    await store.openTable(normalTable, BASIC_SCHEMA);
    try {
      await store.commit();
    } catch (error) {
      commitError = errorMessage(error);
    }
    const legacyRows = await store.read(legacyTable);
    legacyRowCount = legacyRows.length;
    const normalRows = await store.read(normalTable);
    normalRowCount = normalRows.length;
    legacyWindows = windowStartsOf(await capacityCatalogStateOf(directory, legacyTable));
    normalWindows = windowStartsOf(await capacityCatalogStateOf(directory, normalTable));
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    commitError,
    legacyRowCount,
    normalRowCount,
    legacyWindows,
    normalWindows,
    secondWindow: hourStart - hourMs,
  };
}

/**
 * JSON テーブルの容量削除
 *
 * 2 つの時間ウィンドウにデータを作り、上限を新しいウィンドウのサイズにして古いウィンドウだけを
 * 落とす。JSON テーブルも容量削除の対象になることを確かめる。
 */
async function capacityRetentionJsonScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-json");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - 2 * hourMs - Date.now(),
  });
  try {
    const table = await seed.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    table.appendJson('{"time":"2026-12-01T00:00:00Z","status":1}');
    table.appendJson('{"time":"2026-12-01T00:00:01Z","status":1}');
    await seed.commit();
    await storeInternalOperations(seed).advanceClock(hourMs);
    table.appendJson('{"time":"2026-12-01T01:00:00Z","status":2}');
    table.appendJson('{"time":"2026-12-01T01:00:01Z","status":2}');
    await seed.commit();
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, JSON_TABLE);
  const initialWindows = windowStartsOf(initial);
  const [oldest, newest] = initialWindows;
  if (oldest === undefined || newest === undefined || initialWindows.length !== 2) {
    throw new Error(`容量の判定に使うウィンドウの数が違う: actual=${initialWindows.length}`);
  }
  const maxBytes = Number((initial.windows.get(newest) ?? 0n) + initial.puffinBytes);
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterWindows: readonly number[];
  let statuses: number[];
  try {
    await store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
    await store.commit();
    afterWindows = windowStartsOf(await capacityCatalogStateOf(directory, JSON_TABLE));
    const rows = await store.read(JSON_TABLE);
    statuses = rows.map((row) => Number(row["status"])).toSorted((left, right) => left - right);
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { oldest, newest, initialWindows, afterWindows, statuses, maxBytes };
}

/**
 * パーティション spec を変えたテーブルの容量削除
 *
 * hour の spec 0 と day の spec 1 に、それぞれ過去のウィンドウのデータを作る。容量の
 * 上限を day のウィンドウのサイズにして、終了時刻がより早い hour のウィンドウだけを落とす。
 * spec をまたいでも古い完了済みのウィンドウから落とすことを確かめる。
 */
async function capacityRetentionSpecEvolutionScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-spec");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const dayMs = 24 * hourMs;
  const dayStart = Math.floor(Date.now() / dayMs) * dayMs;
  const hourWindowStart = dayStart - 2 * dayMs + 2 * hourMs;
  const dayWindowStart = dayStart - 2 * dayMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. hour の spec 0 と day の spec 1 に、それぞれ過去のウィンドウのデータを作る
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourWindowStart - Date.now(),
  });
  let specId: number;
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `hour-${row}` });
    }
    await seed.commit();
    specId = await seed.alterPartition(BASIC_TABLE, { transform: "day" });
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 100 + row, value: row, name: `day-${row}` });
    }
    await seed.commit();
  } finally {
    await seed.close();
  }
  const initial = await capacityCatalogStateOf(directory, BASIC_TABLE);
  const initialWindows = windowStartsOf(initial);
  if (
    !initial.windows.has(hourWindowStart) ||
    !initial.windows.has(dayWindowStart) ||
    initialWindows.length !== 2
  ) {
    throw new Error(`容量の判定に使うウィンドウの数が違う: actual=${initialWindows.length}`);
  }
  const maxBytes = Number((initial.windows.get(dayWindowStart) ?? 0n) + initial.puffinBytes);
  const store = await openTestStore({ ...options, retention: { maxBytes } });
  let afterWindows: readonly number[];
  let rowIds: number[];
  try {
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition: [{ transform: "day" }] });
    await store.commit();
    afterWindows = windowStartsOf(await capacityCatalogStateOf(directory, BASIC_TABLE));
    const rows = await store.read(BASIC_TABLE);
    rowIds = rows.map((row) => Number(row["id"])).toSorted((left, right) => left - right);
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return {
    specId,
    hourWindowStart,
    dayWindowStart,
    initialWindows,
    afterWindows,
    rowIds,
    maxBytes,
  };
}

/**
 * 容量で落とすウィンドウに未確定のセグメントがあっても、次の commit で再公開しない
 *
 * エンジンのティックを止めたまま、テスト専用操作で保守用の時計だけを境界の先へ進め、
 * 保守を実行する。境界の直前までに確定したファイルと、まだ開いているセグメントが同じ
 * ウィンドウにある状態を作る。`maintenance` が `compact` の場合は、compact() の後に
 * commit() して、落としたウィンドウのセグメントが再公開されないことを確かめる。
 */
async function capacityRetentionBoundaryScenario(
  maintenance: "commit" | "compact",
): Promise<Record<string, unknown>> {
  const directory = newDirectory(maintenance === "compact" ? "capacity-compact" : "capacity-open");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const nextBoundary = hourStart + hourMs;
  // ウィンドウの終了前に起動し、境界を越えてから保守を実行する
  const initialWallOffsetMs = nextBoundary - CAPACITY_BOUNDARY_MARGIN_MS - Date.now();
  const options = capacityTestOptionsOf(directory, catalogName);
  const store = await openTestStore({
    ...options,
    retention: { maxBytes: 1 },
    initialWallOffsetMs,
    tickIntervalMs: 3_600_000,
    batchIntervalMs: 10,
  });
  let beforeBoundaryFiles: number;
  let afterCompactFiles: number;
  let afterCommitFiles: number;
  let remainingRows: number;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `committed-${row}` });
    }
    await store.commit();
    // 確定済みのファイルと同じウィンドウに、まだ開いているセグメントを作る
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 100 + row, value: row, name: `open-${row}` });
    }
    // 保守用の時計を進める前に、行をワーカーへ送る
    table.flush();
    await storeInternalOperations(store).advanceMaintenanceClock(CAPACITY_BOUNDARY_MARGIN_MS + 500);
    const beforeBoundary = await capacityCatalogStateOf(directory, BASIC_TABLE);
    beforeBoundaryFiles = beforeBoundary.dataFileCount;
    if (maintenance === "compact") {
      await store.compact();
      const afterCompact = await capacityCatalogStateOf(directory, BASIC_TABLE);
      afterCompactFiles = afterCompact.dataFileCount;
    } else {
      afterCompactFiles = beforeBoundaryFiles;
    }
    await store.commit();
    const afterCommit = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCommitFiles = afterCommit.dataFileCount;
    const rows = await store.read(BASIC_TABLE);
    remainingRows = rows.length;
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { beforeBoundaryFiles, afterCompactFiles, afterCommitFiles, remainingRows };
}

/**
 * 容量で落としたウィンドウと、未公開のセグメントのスキーマ書き換えを同じ保守で扱う
 *
 * 未来のウィンドウにカタログへ公開しない確定済みセグメントを作り、古いウィンドウを容量で
 * 落とした後にスキーマを広げて compact() する。未公開のセグメントがスキーマ変更で書き換えられ、
 * 容量で落としたウィンドウのデータが再公開されないことを確かめる。
 */
async function capacityRetentionSchemaCompactScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-schema");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. 古いウィンドウ W に、カタログへ公開済みのデータを作る
  const seedOld = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - Date.now() - hourMs,
  });
  try {
    const table = await seedOld.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `old-${row}` });
    }
    await seedOld.commit();
  } finally {
    await seedOld.close();
  }
  // 2. 未来のウィンドウ X で開き、カタログへ公開しない確定済みのセグメントを作る
  const maintenance = await openTestStore({
    ...options,
    retention: { maxBytes: 1 },
    initialWallOffsetMs: hourStart + 2 * hourMs - Date.now(),
    tickIntervalMs: 3_600_000,
    batchIntervalMs: 10,
  });
  let afterCompactFiles: number;
  let afterCommitFiles: number;
  let rowIds: number[];
  try {
    const table = await maintenance.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 200 + row, value: row, name: `future-${row}` });
    }
    table.flush();
    // 開いているセグメントを確定させてからスキーマを広げる。スキーマ拡張でも確定は
    // 開始されるが、openTable は書き込みの完了を待たないため、compact() の前に
    // 確定済みの一覧へ載せる
    await storeInternalOperations(maintenance).advanceClock(6000);
    // スキーマ変更を保留させ、compact() の書き換え経路を通す
    await maintenance.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    await maintenance.compact();
    const afterCompact = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCompactFiles = afterCompact.dataFileCount;
    await maintenance.commit();
    const afterCommit = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCommitFiles = afterCommit.dataFileCount;
    const rows = await maintenance.read(BASIC_TABLE);
    rowIds = rows.map((row) => Number(row["id"])).toSorted((left, right) => left - right);
  } finally {
    await maintenance.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { afterCompactFiles, afterCommitFiles, rowIds };
}

/**
 * 容量で落とすウィンドウに開いているセグメントがある状態で、スキーマ変更と compact を行う
 *
 * 古いウィンドウ W に、スキーマ拡張で確定するセグメントと、未来のウィンドウ X の
 * カタログファイルの書き換えで確定するセグメントの両方を置く。前者は容量の判定で
 * 削除待ちになり、後者は compact の未公開検査に現れる。どちらの W のセグメントも
 * 未公開として公開されず、compact が成功して W の行が残らないことを確かめる。
 */
async function capacityRetentionSchemaRetiredScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-schema-ret");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. W と X に、カタログへ公開済みのデータを作る
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: hourStart - Date.now() - hourMs,
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `old-${row}` });
    }
    await seed.commit();
    // W から X へロジカルウォールを進め、X のデータファイルを公開する
    await storeInternalOperations(seed).advanceClock(3 * hourMs);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 200 + row, value: row, name: `future-${row}` });
    }
    await seed.commit();
  } finally {
    await seed.close();
  }
  // 2. W の終了直前に開き、W の開いているセグメントとスキーマ変更を用意する
  const maintenance = await openTestStore({
    ...options,
    retention: { maxBytes: 1 },
    initialWallOffsetMs: hourStart - CAPACITY_BOUNDARY_MARGIN_MS - Date.now(),
    tickIntervalMs: 3_600_000,
    batchIntervalMs: 10,
  });
  let afterCompactFiles: number;
  let afterCommitFiles: number;
  let rowIds: number[];
  try {
    // W に BASIC スキーマの開いているセグメントを作る。スキーマ拡張がこれを確定させる
    const basicTable = await maintenance.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      basicTable.append({ id: 100 + row, value: row, name: `basic-${row}` });
    }
    basicTable.flush();
    // スキーマを広げ、カタログの旧スキーマのファイルを書き換える準備をする
    const table = await maintenance.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 105 + row, value: row, name: `open-${row}` });
    }
    table.flush();
    await storeInternalOperations(maintenance).advanceMaintenanceClock(
      CAPACITY_BOUNDARY_MARGIN_MS + 500,
    );
    await maintenance.compact();
    const afterCompact = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCompactFiles = afterCompact.dataFileCount;
    await maintenance.commit();
    const afterCommit = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCommitFiles = afterCommit.dataFileCount;
    const rows = await maintenance.read(BASIC_TABLE);
    rowIds = rows.map((row) => Number(row["id"])).toSorted((left, right) => left - right);
  } finally {
    await maintenance.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { afterCompactFiles, afterCommitFiles, rowIds };
}

/**
 * 容量で落としたウィンドウの開いているセグメントを、スキーマ書き換えの対象にしない
 *
 * スキーマを先に広げてから古いウィンドウ W に行を追加し、W を容量で落とす。スキーマの
 * 書き換えの直前にエンジンをティックさせ、W の開いているセグメントを確定させる。
 * `#rewriteUnpublishedSegments` は確定した W のセグメントを退役ウィンドウとして扱い、
 * 書き換えて公開しない。compact() の直後にカタログのデータファイルが増えないことを確かめる。
 */
async function capacityRetentionSchemaRewriteScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("cap-schema-rewrite");
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  const windowStart = hourStart - 2 * hourMs;
  const nextBoundary = windowStart + hourMs;
  const options = capacityTestOptionsOf(directory, catalogName);
  // 1. W にカタログへ公開済みのデータを作る
  const seed = await openTestStore({
    ...options,
    initialWallOffsetMs: windowStart - Date.now(),
  });
  try {
    const table = await seed.openTable(BASIC_TABLE, BASIC_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: row, value: row, name: `old-${row}` });
    }
    await seed.commit();
  } finally {
    await seed.close();
  }
  // 2. W の終了直前に開き、スキーマを広げて W の開いているセグメントを作る
  const holder: { store?: IcebergStore } = {};
  const maintenance = await openTestStore({
    ...options,
    retention: { maxBytes: 1 },
    initialWallOffsetMs: nextBoundary - CAPACITY_BOUNDARY_MARGIN_MS - Date.now(),
    tickIntervalMs: 3_600_000,
    batchIntervalMs: 10,
    beforeSchemaRewrite: async () => {
      // 書き換えの対象を取る直前にエンジンを 1 回ティックさせ、W の開いているセグメントを確定させる
      if (holder.store !== undefined) {
        await storeInternalOperations(holder.store).advanceClock(6000);
      }
    },
  });
  holder.store = maintenance;
  let afterCompactFiles: number;
  let remainingRows: number;
  try {
    // カタログのファイルは BASIC スキーマなので、EXTENDED を開くとスキーマ変更が保留される
    const table = await maintenance.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    for (let row = 0; row < 5; row += 1) {
      table.append({ id: 100 + row, value: row, name: `open-${row}` });
    }
    table.flush();
    // 保守用の時計だけを境界の先へ進める。エンジンのティックはまだ起こさない
    await storeInternalOperations(maintenance).advanceMaintenanceClock(
      CAPACITY_BOUNDARY_MARGIN_MS + 500,
    );
    await maintenance.compact();
    const afterCompact = await capacityCatalogStateOf(directory, BASIC_TABLE);
    afterCompactFiles = afterCompact.dataFileCount;
    await maintenance.commit();
    const rows = await maintenance.read(BASIC_TABLE);
    remainingRows = rows.length;
  } finally {
    await maintenance.close();
    await destroyIcebergStorage(directory, catalogName);
  }
  return { afterCompactFiles, remainingRows };
}

/**
 * 容量の上限の設定を検証する
 *
 * 不正な値はストアを開く前に拒否する。
 */
async function capacityRetentionConfigScenario(): Promise<Record<string, unknown>> {
  const directory = newDirectory("capacity-config");
  const invalid: string[] = [];
  for (const maxBytes of [
    0,
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
  ]) {
    invalid.push(
      await errorOfOperation(async () => {
        const store = await PublicStore.open({ directory, retention: { maxBytes } });
        await store.close();
      }),
    );
  }
  const stringError = await errorOfOperation(async () => {
    const store = await PublicStore.open({
      directory,
      // @ts-expect-error maxBytes は数値だけを受け付ける
      retention: { maxBytes: "1024" },
    });
    await store.close();
  });
  const unknownError = await errorOfOperation(async () => {
    const store = await PublicStore.open({
      directory,
      // @ts-expect-error 設定名の間違い
      retention: { maxBytes: 1024, maxAge: 1 },
    });
    await store.close();
  });
  let valid: { readonly maxAgeMs: number; readonly maxBytes?: number };
  let defaultHasMaxBytes: boolean;
  try {
    {
      const store = await PublicStore.open({ directory, retention: { maxBytes: 1024 } });
      try {
        valid = store.retention;
      } finally {
        await store.close();
      }
    }
    {
      const store = await PublicStore.open({ directory });
      try {
        defaultHasMaxBytes = "maxBytes" in store.retention;
      } finally {
        await store.close();
      }
    }
  } finally {
    await PublicStore.destroy(directory);
  }
  return {
    invalid,
    stringError,
    unknownError,
    valid,
    defaultHasMaxBytes,
  };
}

/** 処理を実行し、失敗した場合はエラーメッセージを返す。成功した場合は空文字列 */
async function errorOfOperation(operation: () => Promise<unknown>): Promise<string> {
  try {
    await operation();
    return "";
  } catch (error) {
    return errorMessage(error);
  }
}

/** シナリオの一覧 */
const SCENARIOS: readonly {
  readonly name: string;
  readonly run: () => Promise<Record<string, unknown>>;
}[] = [
  { name: "basic", run: basicScenario },
  { name: "version_hint", run: versionHintScenario },
  { name: "snapshot_time_travel", run: snapshotTimeTravelScenario },
  { name: "snapshot_at", run: snapshotAtScenario },
  { name: "restart_time_travel", run: restartTimeTravelScenario },
  { name: "snapshot_commit_conflict", run: snapshotCommitConflictScenario },
  { name: "schema_mismatch", run: schemaMismatchScenario },
  { name: "cross_partition", run: crossPartitionScenario },
  { name: "multi_segment", run: multiSegmentScenario },
  { name: "all_types", run: allTypesScenario },
  { name: "empty_table", run: emptyTableScenario },
  { name: "multi_table", run: multiTableScenario },
  { name: "compaction_without_lease", run: compactionWithoutLeaseScenario },
  { name: "compaction_with_lease", run: compactionWithLeaseScenario },
  { name: "crash_and_gc", run: crashAndGcScenario },
  { name: "catalog_compaction", run: catalogCompactionScenario },
  { name: "maintenance_without_auto_commit", run: maintenanceWithoutAutoCommitScenario },
  { name: "old_lineage_compaction", run: oldLineageCompactionScenario },
  { name: "deletion_vector", run: deletionVectorScenario },
  { name: "deletion_restart_compaction", run: deletionRestartCompactionScenario },
  { name: "unsupported_format", run: unsupportedFormatScenario },
  { name: "pending_schema_read", run: pendingSchemaReadScenario },
  { name: "pending_schema_expiry", run: pendingSchemaExpiryScenario },
  { name: "schema_evolution", run: schemaEvolutionScenario },
  { name: "catalog_auto_compaction", run: catalogAutoCompactionScenario },
  { name: "auto_commit", run: autoCommitScenario },
  { name: "rewrite", run: rewriteScenario },
  { name: "crash_rewrite", run: crashRewriteScenario },
  { name: "snapshot_expiry", run: snapshotExpiryScenario },
  { name: "data_retention", run: dataRetentionScenario },
  { name: "retention_history", run: () => retentionHistoryScenario(false) },
  { name: "retention_history_only", run: () => retentionHistoryScenario(true) },
  { name: "config_defaults", run: configDefaultsScenario },
  { name: "restart_pending_reclaim", run: restartPendingReclaimScenario },
  { name: "manual_compaction", run: manualCompactionScenario },
  { name: "crash_gc_open", run: crashGcOpenScenario },
  { name: "json_variant", run: jsonVariantScenario },
  { name: "json_read", run: jsonReadScenario },
  { name: "json_shredded", run: jsonShreddedScenario },
  { name: "json_shredded_restart", run: jsonShreddedRestartScenario },
  { name: "manifest_append", run: manifestAppendScenario },
  { name: "deletion_gc", run: deletionGcScenario },
  { name: "virtual_fs_precedence", run: virtualFsPrecedenceScenario },
  { name: "format_gaps", run: formatGapsScenario },
  { name: "identity_partition", run: identityPartitionScenario },
  { name: "string_identity_partition", run: stringIdentityPartitionScenario },
  { name: "value_transforms", run: valueTransformsScenario },
  { name: "composite_partition", run: compositePartitionScenario },
  { name: "expiry_before_first_commit", run: expiryBeforeFirstCommitScenario },
  { name: "expiry_before_first_commit_all", run: expiryBeforeFirstCommitAllScenario },
  { name: "unverified_partition_history", run: unverifiedPartitionHistoryScenario },
  { name: "partition_history_mismatch", run: partitionHistoryMismatchScenario },
  { name: "copy_unverified_history", run: copyUnverifiedPartitionHistoryScenario },
  {
    name: "capacity_restart_clock_rollback",
    run: () => capacityRestartClockRollbackScenario("sameWindow"),
  },
  {
    name: "capacity_restart_clock_rollback_delayed",
    run: () => capacityRestartClockRollbackScenario("nextWindow"),
  },
  { name: "late_event_retention", run: lateEventRetentionScenario },
  { name: "null_partition", run: nullPartitionScenario },
  { name: "partition_evolution", run: partitionEvolutionScenario },
  { name: "empty_schema_evolution", run: emptySchemaEvolutionScenario },
  { name: "unpublished_schema_evolution", run: unpublishedSchemaEvolutionScenario },
  { name: "json_partition", run: jsonPartitionScenario },
  { name: "json_registration_mismatch", run: jsonRegistrationMismatchScenario },
  { name: "prototype_column", run: prototypeColumnScenario },
  { name: "table_kind_mismatch", run: tableKindMismatchScenario },
  { name: "committed_table_kind_mismatch", run: committedTableKindMismatchScenario },
  { name: "store_table_kind_mismatch", run: storeTableKindMismatchScenario },
  { name: "retention_partition_unit", run: retentionPartitionUnitScenario },
  { name: "table_retention", run: tableRetentionScenario },
  { name: "capacity_retention", run: capacityRetentionScenario },
  { name: "capacity_retention_active", run: capacityRetentionActiveScenario },
  { name: "capacity_retention_tables", run: capacityRetentionTablesScenario },
  { name: "capacity_retention_value", run: capacityRetentionValueScenario },
  { name: "capacity_retention_composite", run: capacityRetentionCompositeScenario },
  { name: "capacity_retention_time", run: capacityRetentionTimeScenario },
  { name: "capacity_retention_puffin", run: capacityRetentionPuffinScenario },
  {
    name: "capacity_retention_puffin_capacity",
    run: capacityRetentionPuffinCapacityScenario,
  },
  {
    name: "capacity_retention_puffin_shared",
    run: capacityRetentionPuffinSharedScenario,
  },
  {
    name: "capacity_retention_history",
    run: capacityRetentionHistoryScenario,
  },
  {
    name: "capacity_retention_legacy",
    run: capacityRetentionLegacyScenario,
  },
  {
    name: "capacity_retention_json",
    run: capacityRetentionJsonScenario,
  },
  {
    name: "capacity_retention_spec_evolution",
    run: capacityRetentionSpecEvolutionScenario,
  },
  {
    name: "capacity_retention_open_segment",
    run: () => capacityRetentionBoundaryScenario("commit"),
  },
  { name: "capacity_retention_compact", run: () => capacityRetentionBoundaryScenario("compact") },
  {
    name: "capacity_retention_schema_compact",
    run: capacityRetentionSchemaCompactScenario,
  },
  {
    name: "capacity_retention_schema_retired",
    run: capacityRetentionSchemaRetiredScenario,
  },
  {
    name: "capacity_retention_schema_rewrite",
    run: capacityRetentionSchemaRewriteScenario,
  },
  { name: "capacity_retention_config", run: capacityRetentionConfigScenario },
  { name: "large_events", run: largeEventsScenario },
  { name: "large_random", run: largeRandomScenario },
];

/** runAll の設定 */
export interface RunAllOptions {
  /** 性能を測る大きなシナリオを含めるかどうか。省略した場合は含める */
  readonly includePerformance?: boolean;
  /** 実行するシナリオの名前。省略した場合はすべて実行する */
  readonly names?: readonly string[];
}

/** 性能を測るシナリオの名前 */
const PERFORMANCE_SCENARIO_NAMES: ReadonlySet<string> = new Set(["large_events", "large_random"]);

async function runAll(options: RunAllOptions = {}): Promise<readonly ScenarioResult[]> {
  const requested = options.names;
  if (requested !== undefined) {
    const known = new Set(SCENARIOS.map((scenario) => scenario.name));
    const unknown = requested.filter((name) => !known.has(name));
    if (unknown.length > 0) {
      throw new Error(`unknown scenario: names=${unknown.join(",")}`);
    }
  }
  const scenarios = SCENARIOS.filter(
    (scenario) =>
      (requested === undefined || requested.includes(scenario.name)) &&
      (options.includePerformance !== false || !PERFORMANCE_SCENARIO_NAMES.has(scenario.name)),
  );
  const results: ScenarioResult[] = [];
  for (const scenario of scenarios) {
    // eslint-disable-next-line no-console
    console.log(`シナリオ開始: ${scenario.name}`);
    try {
      const details = await scenario.run();
      results.push({ name: scenario.name, ok: true, details, error: undefined });
      // eslint-disable-next-line no-console
      console.log(`シナリオ完了: ${scenario.name}`);
    } catch (error) {
      // eslint-disable-next-line no-console
      console.log(`シナリオ失敗: ${scenario.name}: ${errorMessage(error)}`);
      results.push({
        name: scenario.name,
        ok: false,
        details: {},
        error: errorMessage(error),
      });
    }
  }
  return results;
}

/** 2 つのタブで共有する実験の状態 */
interface SharedState {
  readonly directory: string;
  readonly catalogName: string;
  readonly store: Store;
  readonly table: Table<typeof BASIC_SCHEMA>;
}

/** 2 つのタブで共有する実験の状態 */
let shared: SharedState | undefined;

/** 共有の実験を開く。2 つ目のタブは、1 つ目のタブがコミットした後に開く */
async function openShared(directory: string): Promise<void> {
  if (shared !== undefined) {
    throw new Error("shared experiment is already open");
  }
  const store = await Store.open({ directory });
  const table = await store.table(BASIC_TABLE, BASIC_SCHEMA);
  shared = { directory, catalogName: catalogNameOf(directory), store, table };
}

/** 共有の実験に行を追加する */
function appendShared(): void {
  if (shared === undefined) {
    throw new Error("shared experiment is not open");
  }
  shared.table.append({ id: 1, value: 1.5, name: "alpha" });
  shared.table.append({ id: 2, value: 2.5, name: "beta" });
  shared.table.append({ id: 3, value: 4, name: "gamma" });
}

/** 共有の実験をコミットする */
async function commitShared(): Promise<void> {
  if (shared === undefined) {
    throw new Error("shared experiment is not open");
  }
  await shared.store.commit();
}

/** 共有の実験のスナップショットを IndexedDB に公開する */
async function publishShared(): Promise<Record<string, unknown>> {
  if (shared === undefined) {
    throw new Error("shared experiment is not open");
  }
  const snapshot = await shared.store.snapshot();
  const built = await buildIcebergFromFields({
    directory: shared.directory,
    table: BASIC_TABLE,
    ...resolvedSchemaOf(fieldsOf(BASIC_SCHEMA), shared.store.fieldIdsOf(BASIC_TABLE)),
    snapshot,
    version: 1,
  });
  const catalog = await openCatalog(shared.catalogName);
  try {
    await catalog.publish(toIcebergCatalogRecord(built));
  } finally {
    catalog.close();
  }
  return {
    version: built.version,
    tablePath: built.tablePath,
    dataFiles: built.dataFiles.length,
  };
}

/** 共有の実験の Iceberg テーブルを読む */
async function queryShared(): Promise<Record<string, unknown>> {
  if (shared === undefined) {
    throw new Error("shared experiment is not open");
  }
  const catalog = await openCatalog(shared.catalogName);
  try {
    const record = await catalog.load(BASIC_TABLE);
    if (record === undefined) {
      throw new Error("catalog record is missing");
    }
    const snapshot = await shared.store.snapshot();
    const built = await buildIcebergTable({
      directory: shared.directory,
      table: BASIC_TABLE,
      schema: BASIC_SCHEMA,
      snapshot: { ...snapshot, records: new Map([[BASIC_TABLE, record]]) },
      version: record.version,
    });
    const filesByPath = new Map(built.dataFiles.map((file) => [file.path, file.file]));
    const files: File[] = [];
    for (const dataFile of record.dataFiles) {
      const file = filesByPath.get(dataFile.path);
      if (file === undefined) {
        throw new Error(`data file is not in the current snapshot: path=${dataFile.path}`);
      }
      files.push(file);
    }
    const rows = await queryRecord(record, files, "count(*) AS count, sum(value) AS total");
    const [row] = rows;
    return {
      count: readNumber(row, "count"),
      total: readNumber(row, "total"),
      dataFiles: record.dataFiles.length,
    };
  } finally {
    catalog.close();
  }
}

/** 共有の実験を閉じる */
async function closeShared(): Promise<void> {
  const state = shared;
  if (state === undefined) {
    return;
  }
  shared = undefined;
  await state.store.close();
}

/** 2 つのタブで共有する Iceberg ストアの状態 */
interface SharedIcebergState {
  readonly directory: string;
  readonly catalogName: string;
  readonly store: IcebergStore;
  /** 共有のテーブル。spec を変えた後に登録し直すと置き換わる */
  table: Table<typeof BASIC_SCHEMA>;
  /** カラムを追加したスキーマで登録し直したテーブル */
  extendedTable?: Table<typeof EXTENDED_SCHEMA>;
  count: number;
}

/** 2 つのタブで共有する Iceberg ストア */
let sharedIceberg: SharedIcebergState | undefined;

/** 容量の上限の試験で開いた Iceberg ストア */
const retentionStores: IcebergStore[] = [];

/** 容量の上限を指定して Iceberg ストアを開く。開けなければエラーメッセージを返す */
async function openIcebergWithRetention(directory: string, maxBytes?: number): Promise<string> {
  try {
    const store = await openTestStore({
      ...capacityTestOptionsOf(directory, catalogNameOf(directory)),
      ...(maxBytes === undefined ? {} : { retention: { maxBytes } }),
    });
    retentionStores.push(store);
    return "none";
  } catch (error) {
    return errorMessage(error);
  }
}

/** 容量の上限の試験で開いた Iceberg ストアをすべて閉じる */
async function closeIcebergWithRetention(): Promise<void> {
  for (const store of retentionStores.splice(0)) {
    await store.close();
  }
}

/** 容量の上限の試験で使ったストアを破棄する */
function destroyIcebergWithRetention(directory: string): Promise<void> {
  return destroyIcebergStorage(directory, catalogNameOf(directory));
}

/** 2 つのタブで共有する容量の上限の試験の状態 */
interface CapacitySharedState {
  readonly store: IcebergStore;
  readonly table: Table<typeof BASIC_SCHEMA>;
}

/** 現在開いている容量の上限の試験の状態 */
let capacityShared: CapacitySharedState | undefined;

/** 容量の上限の試験用に、ウィンドウの終了前に Iceberg ストアを開く */
async function openCapacityShared(directory: string): Promise<void> {
  if (capacityShared !== undefined) {
    throw new Error("capacity shared experiment is already open");
  }
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const hourStart = Math.floor(Date.now() / hourMs) * hourMs;
  // 2 つ目以降のタブは、起動済みのエンジンの時計を引き継ぐため、この値は使われない
  const initialWallOffsetMs = hourStart + hourMs - CAPACITY_BOUNDARY_MARGIN_MS - Date.now();
  const store = await openTestStore({
    ...capacityTestOptionsOf(directory, catalogName),
    retention: { maxBytes: 1 },
    initialWallOffsetMs,
    tickIntervalMs: 3_600_000,
    batchIntervalMs: 10,
  });
  let table: Table<typeof BASIC_SCHEMA>;
  try {
    table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
  } catch (error) {
    await store.close();
    throw error;
  }
  capacityShared = { store, table };
}

/** 容量の上限の試験で、確定済みの行を追加して commit する */
async function appendCapacitySharedCommitted(): Promise<void> {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  for (let row = 0; row < 5; row += 1) {
    capacityShared.table.append({ id: row, value: row, name: `committed-${row}` });
  }
  await capacityShared.store.commit();
}

/** 容量の上限の試験で、まだ確定しない行を追加する */
function appendCapacitySharedOpen(): void {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  for (let row = 0; row < 5; row += 1) {
    capacityShared.table.append({ id: 100 + row, value: row, name: `open-${row}` });
  }
  // 保守用の時計を進める前に、行をワーカーへ送る
  capacityShared.table.flush();
}

/** 容量の上限の試験で compact() を実行する */
async function compactCapacityShared(): Promise<void> {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  await capacityShared.store.compact();
}

/** 容量の上限の試験で、保守用の時計だけを進める */
async function advanceCapacitySharedClock(ms: number): Promise<void> {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  await storeInternalOperations(capacityShared.store).advanceMaintenanceClock(ms);
}

/** 容量の上限の試験で commit() を実行する */
async function commitCapacityShared(): Promise<void> {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  await capacityShared.store.commit();
}

/** 容量の上限の試験で残っている行数を返す */
async function readCapacityShared(): Promise<number> {
  if (capacityShared === undefined) {
    throw new Error("capacity shared experiment is not open");
  }
  const rows = await capacityShared.store.read(BASIC_TABLE);
  return rows.length;
}

/** 容量の上限の試験で、カタログが参照するデータファイルの数を返す */
async function capacityFilesShared(directory: string): Promise<number> {
  const state = await capacityCatalogStateOf(directory, BASIC_TABLE);
  return state.dataFileCount;
}

/** 容量の上限の試験のストアを閉じる */
async function closeCapacityShared(): Promise<void> {
  const state = capacityShared;
  if (state === undefined) {
    return;
  }
  capacityShared = undefined;
  await state.store.close();
}

/** 容量の上限の試験のストアを破棄する */
function destroyCapacityShared(directory: string): Promise<void> {
  return destroyIcebergStorage(directory, catalogNameOf(directory));
}

/**
 * 共有の Iceberg ストアを開く
 *
 * タブごとに IcebergStore を開くが、エンジンは同じディレクトリを開いているタブで共有される。
 */
async function openIcebergShared(directory: string, encryption?: readonly number[]): Promise<void> {
  if (sharedIceberg !== undefined) {
    throw new Error("shared iceberg experiment is already open");
  }
  const catalogName = catalogNameOf(directory);
  // ウィンドウの先頭に合わせ、2 つのタブが同じ時間パーティションへ書けるようにする
  const store = await openTestStore({
    directory,
    catalogName,
    ...(encryption === undefined ? {} : { encryption: new Uint8Array(encryption) }),
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
    initialWallOffsetMs: -(Date.now() % 3_600_000),
  });
  const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
  sharedIceberg = { directory, catalogName, store, table, count: 0 };
}

/** 共有の Iceberg ストアに行を 1 つ追加する */
function appendIcebergShared(): void {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const state = sharedIceberg;
  state.count += 1;
  state.table.append({ id: state.count, value: state.count, name: "shared" });
  // 行をワーカーへすぐに送る。別のタブがスキーマを広げると、このタブの開いている
  // セグメントがその時点のスキーマで確定するため、追記を確実にエンジンへ届けておく
  state.table.flush();
}

/**
 * 共有の Iceberg ストアのテーブルを、指定した現在の spec で登録し直す
 *
 * 別のタブが spec を変えて公開した後、このタブの低レベル Store の登録が古いままだと、
 * 同じ定義で openTable() を呼び直したときに tableDefinitionConflict になる。履歴を取り込んだ
 * 後に登録し直せることを確かめるために使う。
 */
async function registerIcebergShared(partition: PartitionSpec): Promise<void> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const state = sharedIceberg;
  state.table = await state.store.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition });
}

/** 共有の Iceberg ストアをコミットし、テーブルの新しい版を返す */
async function commitIcebergShared(): Promise<number> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  await sharedIceberg.store.commit();
  return currentVersionOf(sharedIceberg.store, BASIC_TABLE);
}

/** 共有の Iceberg ストアの partition spec を変え、新しい spec ID を返す */
function alterIcebergShared(partition: PartitionSpec): Promise<number> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  return sharedIceberg.store.alterPartition(BASIC_TABLE, partition);
}

/** 共有の Iceberg ストアから読める行数を返す */
async function readIcebergShared(): Promise<number> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const rows = await sharedIceberg.store.read(BASIC_TABLE);
  return rows.length;
}

/**
 * 共有の Iceberg ストアのテーブルのスキーマを、末尾へカラムを追加して広げる
 *
 * 既定値なしで同じスキーマを登録した別のタブが書き直せるか確かめるため、必須カラムの
 * 既定値はここでだけ渡す。
 * スキーマの変更は、次の commit で既存のファイルを書き直して公開する。
 */
async function extendIcebergSharedSchema(required = false): Promise<void> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  if (required) {
    sharedIceberg.extendedTable = await sharedIceberg.store.openTable(
      BASIC_TABLE,
      REQUIRED_EXTENDED_SCHEMA,
      {
        defaults: REQUIRED_EXTENDED_DEFAULTS,
      },
    );
    return;
  }
  sharedIceberg.extendedTable = await sharedIceberg.store.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
}

/** 共有の Iceberg ストアのテーブルを、EXTENDED_SCHEMA からもう一段広げる */
async function extendIcebergSharedSchemaFurther(): Promise<void> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  await sharedIceberg.store.openTable(BASIC_TABLE, FURTHER_EXTENDED_SCHEMA);
}

/**
 * 共有の Iceberg ストアのテーブルを、カラムを追加したスキーマで登録し直す
 *
 * 別のタブが広げたスキーマを commit で取り込んだ後に、同じスキーマで `openTable()` を
 * 呼び直せることと、返された `Table` を使う必要があることを確かめるために使う。
 */
async function registerExtendedIcebergShared(): Promise<void> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const state = sharedIceberg;
  state.extendedTable = await state.store.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
}

/**
 * 共有エンジンで別のタブがスキーマを広げた後に、このタブが旧スキーマで取得し直す
 *
 * このタブのローカル定義が変わっていなくても、共有エンジンの登録と食い違う場合は
 * 拒否されなければならない。結果のエラー種別を文字列で返す。
 */
async function reopenIcebergSharedBasic(): Promise<string> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  try {
    await sharedIceberg.store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    return "ok";
  } catch (error) {
    if (error instanceof SchemaMismatchError) {
      return "SchemaMismatchError";
    }
    if (error instanceof PartitionSpecMismatchError) {
      return "PartitionSpecMismatchError";
    }
    throw error;
  }
}

/** 共有エンジンでさらにスキーマが広がった後に、このタブが EXTENDED_SCHEMA で取得し直す */
async function reopenIcebergSharedExtended(): Promise<string> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  try {
    await sharedIceberg.store.openTable(BASIC_TABLE, EXTENDED_SCHEMA);
    return "ok";
  } catch (error) {
    if (error instanceof SchemaMismatchError) {
      return "SchemaMismatchError";
    }
    if (error instanceof PartitionSpecMismatchError) {
      return "PartitionSpecMismatchError";
    }
    throw error;
  }
}

/** スキーマがさらに広がった状態で、partition を変えた登録し直しを試す */
async function reopenIcebergSharedExtendedWithPartition(): Promise<string> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  try {
    await sharedIceberg.store.openTable(BASIC_TABLE, EXTENDED_SCHEMA, { partition: "day" });
    return "ok";
  } catch (error) {
    if (error instanceof SchemaMismatchError) {
      return "SchemaMismatchError";
    }
    if (error instanceof PartitionSpecMismatchError) {
      return "PartitionSpecMismatchError";
    }
    throw error;
  }
}

/** 登録し直した共有のテーブルへ、追加したカラムを含む行を 1 つ追加する */
function appendExtendedIcebergShared(): void {
  const state = sharedIceberg;
  if (state?.extendedTable === undefined) {
    throw new Error("shared extended iceberg table is not registered");
  }
  state.count += 1;
  // ほかのタブが追加した行と ID が重ならないようにする
  state.extendedTable.append({
    id: 1000 + state.count,
    value: state.count,
    name: "extended",
    note: "adopted",
  });
  // 別のタブが先に commit した時点で、追加したカラムのある行を共有エンジンへ届けておく。
  state.extendedTable.flush();
}

/** 書き直したファイルの列挙順に依存しないよう、追加カラムの値を昇順で返す。値が無ければ空文字列 */
async function readIcebergSharedNotes(): Promise<string[]> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const rows = await sharedIceberg.store.read(BASIC_TABLE);
  return rows
    .map((row) => {
      const { note } = row;
      return typeof note === "string" ? note : "";
    })
    .toSorted();
}

/** 共有の Iceberg ストアの行の要約と、捨てた行数を返す */
async function readIcebergSharedSummary(): Promise<{
  readonly rows: ReturnType<typeof summarizedRowsOf>;
  readonly droppedRows: number;
}> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const rows = summarizedRowsOf(await sharedIceberg.store.read(BASIC_TABLE));
  return { rows, droppedRows: sharedIceberg.store.droppedRows };
}

/** 共有の Iceberg ストアの行の、Object.prototype と同名のカラムの値を返す */
async function readIcebergSharedPrototype(): Promise<{
  readonly rows: ReturnType<typeof prototypeSummarizedRowsOf>;
  readonly droppedRows: number;
}> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const rows = prototypeSummarizedRowsOf(await sharedIceberg.store.read(BASIC_TABLE));
  return { rows, droppedRows: sharedIceberg.store.droppedRows };
}

/** テーブルを登録せずに開いた共有の Iceberg ストア */
interface UnregisteredIcebergState {
  readonly store: IcebergStore;
  /** NULL を許容しないカラムを追加したスキーマで初回登録した Table。登録するまでは undefined */
  table?: Table<typeof REQUIRED_EXTENDED_SCHEMA>;
  /** Object.prototype と同名の必須カラムを追加したスキーマで初回登録した Table。登録するまでは undefined */
  prototypeTable?: Table<typeof PROTOTYPE_EXTENDED_SCHEMA>;
  /** Object.prototype と同名の NULL を許容するカラムを追加したスキーマで初回登録した Table */
  prototypeNullableTable?: Table<typeof PROTOTYPE_NULLABLE_SCHEMA>;
}

let unregisteredIceberg: UnregisteredIcebergState | undefined;

/**
 * テーブルを登録せずに共有の Iceberg ストアを開く
 *
 * 別のタブだけがテーブルを登録している状態を作るために使う。このタブの低レベル Store に
 * は登録が無く、カタログにもレコードが無い。その状態から拡張したスキーマで openTable() を
 * 初めて呼ぶと、ワーカーは共有しているエンジンの既存の登録を広げ、旧スキーマの未公開
 * セグメントを確定させる。そのセグメントを commit 時に書き直せるかを確かめる。
 */
async function openIcebergUnregistered(directory: string): Promise<void> {
  if (unregisteredIceberg !== undefined) {
    throw new Error("unregistered iceberg experiment is already open");
  }
  const catalogName = catalogNameOf(directory);
  // カタログなどの設定をもう一方のタブとそろえる。エンジンはもう一方のタブが起動して
  // いるため、起動時の時計のずらし幅は実際には使われない
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
    initialWallOffsetMs: -(Date.now() % 3_600_000),
  });
  unregisteredIceberg = { store };
}

/** もう一方のタブが広げた定義を既定値なしで初めて登録し、追記せずに公開して値を読む */
async function publishExistingIcebergExtension(required: boolean): Promise<{
  readonly version: number;
  readonly rows: readonly Readonly<Record<string, unknown>>[];
}> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  const { store } = unregisteredIceberg;
  await store.openTable(BASIC_TABLE, required ? REQUIRED_EXTENDED_SCHEMA : EXTENDED_SCHEMA);
  const version = await commitIcebergUnregistered();
  return { version, rows: await store.read(BASIC_TABLE) };
}

/**
 * テーブルを登録したことのないタブで、NULL を許容しないカラムを追加したスキーマの
 * openTable() を初めて呼ぶ
 *
 * この openTable() を呼ぶ時点では、このタブの低レベル Store の登録もカタログのレコードも無い。
 * それでも、もう一方のタブが旧スキーマで確定させた未公開のセグメントを、commit 時に
 * 新しいスキーマで書き直さなければならない。
 */
async function registerExtendedIcebergUnregistered(): Promise<void> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  unregisteredIceberg.table = await unregisteredIceberg.store.openTable(
    BASIC_TABLE,
    REQUIRED_EXTENDED_SCHEMA,
    { defaults: REQUIRED_EXTENDED_DEFAULTS },
  );
}

/** テーブルの登録が拒否された理由を、呼び出し側が判別できるエラー名で返す */
function registrationErrorNameOf(error: unknown): string {
  if (error instanceof SchemaMismatchError) {
    return "SchemaMismatchError";
  }
  if (error instanceof PartitionSpecMismatchError) {
    return "PartitionSpecMismatchError";
  }
  if (error instanceof TableKindMismatchError) {
    return "TableKindMismatchError";
  }
  return `unknown: ${String(error)}`;
}

/**
 * テーブルを登録したことのないタブで、NULL を許容しないカラムを追加したスキーマの
 * openTable() を既定値なしで呼び、拒否された理由を返す
 *
 * このタブの低レベル Store の登録もカタログのレコードも無いため、スキーマの比較だけでは
 * 共有しているエンジンの既存の登録を広げると分からない。ワーカーが alterTable の前に
 * 既定値の不足を見つけ、エンジンを変更しないことを確かめる。
 */
async function registerExtendedIcebergUnregisteredWithoutDefaults(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、NULL を許容しないカラムを追加したスキーマと、
 * 共有しているエンジンと違う partition spec を同時に渡し、拒否された理由を返す
 *
 * スキーマの不一致と partition spec の不一致が同時にある場合は、スキーマの不一致を先に
 * 判定する。追加カラムの既定値の不足もスキーマの不一致であり、partition spec の不一致
 * より先に返ることを確かめる。
 */
async function registerExtendedDayPartitionIcebergUnregisteredWithoutDefaults(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      partition: "day",
    });
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、旧スキーマの openTable() を呼び、結果を返す
 *
 * 既定値の不足で初回の拡張登録を拒否した後も、共有しているエンジンのスキーマが旧スキーマの
 * ままであることを確かめる。エンジンのスキーマが広がっていれば、旧スキーマの登録は定義の
 * 衝突になり、openTable() は失敗する。
 */
async function registerBasicIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, BASIC_SCHEMA);
  } catch (error) {
    return `rejected: ${String(error)}`;
  }
  return "registered";
}

/**
 * テーブルを登録したことのないタブで、末尾への追加になっていないスキーマの openTable() を
 * 呼び、拒否された理由を返す
 *
 * 共有しているエンジンの既存の登録を、末尾へのカラム追加でないスキーマで置き換えようと
 * しても、エンジンを変更せずに SchemaMismatchError になることを確かめる。
 */
async function registerIncompatibleIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, INCOMPATIBLE_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、共有しているエンジンの登録と違う partition spec の
 * openTable() を呼び、拒否された理由を返す
 *
 * スキーマの不一致とは区別され、PartitionSpecMismatchError になることを確かめる。
 */
async function registerDayPartitionIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, BASIC_SCHEMA, { partition: "day" });
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、末尾への追加でないスキーマと違う partition spec を
 * 同時に渡し、拒否された理由を返す
 *
 * スキーマの不一致と partition spec の不一致が同時にある場合は、スキーマの不一致を先に
 * 判定する。エンジンを変更せずに SchemaMismatchError になることを確かめる。
 */
async function registerIncompatibleDayPartitionIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, INCOMPATIBLE_SCHEMA, {
      partition: "day",
    });
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、Object.prototype と同名の必須カラムを追加した
 * スキーマの openTable() を既定値なしで呼び、拒否された理由を返す
 *
 * 既定値の有無を継承したプロパティで判定すると、`toString` では
 * `Object.prototype.toString` が既定値として見えてしまい、登録が通る。ワーカーが自身の
 * プロパティだけを見て、エンジンを変更せずに拒否することを確かめる。
 */
async function registerPrototypeExtendedIcebergUnregisteredWithoutDefaults(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(BASIC_TABLE, PROTOTYPE_EXTENDED_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、Object.prototype と同名の必須カラムを追加した
 * スキーマの openTable() を既定値付きで呼ぶ
 */
async function registerPrototypeExtendedIcebergUnregistered(): Promise<void> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  unregisteredIceberg.prototypeTable = await unregisteredIceberg.store.openTable(
    BASIC_TABLE,
    PROTOTYPE_EXTENDED_SCHEMA,
    { defaults: PROTOTYPE_EXTENDED_DEFAULTS },
  );
}

/**
 * テーブルを登録したことのないタブで、Object.prototype と同名の NULL を許容するカラムを
 * 追加したスキーマの openTable() を呼ぶ
 *
 * NULL を許容するため既定値は要らない。共有しているエンジンのスキーマを広げた後の
 * commit で、未公開のセグメントを新しいスキーマで書き直すときに、既定値の無いカラムへ
 * 継承した Object.prototype.toString を渡さないことを確かめる。
 */
async function registerPrototypeNullableIcebergUnregistered(): Promise<void> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  unregisteredIceberg.prototypeNullableTable = await unregisteredIceberg.store.openTable(
    BASIC_TABLE,
    PROTOTYPE_NULLABLE_SCHEMA,
  );
}

/** NULL を許容する toString と __proto__ に値を入れた行を 1 つ追加する */
function appendPrototypeNullableIcebergUnregistered(): void {
  const table = unregisteredIceberg?.prototypeNullableTable;
  if (table === undefined) {
    throw new Error("prototype nullable iceberg table is not registered");
  }
  table.append({ id: 2, value: 2, name: "initial", toString: "explicit", ["__proto__"]: "own" });
}

/** 初回登録した共有のテーブルへ、Object.prototype と同名のカラムを含む行を 1 つ追加する */
function appendPrototypeExtendedIcebergUnregistered(): void {
  const table = unregisteredIceberg?.prototypeTable;
  if (table === undefined) {
    throw new Error("prototype extended iceberg table is not registered");
  }
  table.append({ id: 2, value: 2, name: "initial", toString: "explicit" });
}

/** 初回登録した共有のストアから、Object.prototype と同名のカラムを含む行の要約を返す */
async function readPrototypeIcebergUnregistered(): Promise<{
  readonly rows: ReturnType<typeof prototypeSummarizedRowsOf>;
  readonly droppedRows: number;
}> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  const rows = prototypeSummarizedRowsOf(await unregisteredIceberg.store.read(BASIC_TABLE));
  return { rows, droppedRows: unregisteredIceberg.store.droppedRows };
}

/** 初回登録した共有のテーブルへ、追加したカラムを含む行を 1 つ追加する */
function appendExtendedIcebergUnregistered(): void {
  const table = unregisteredIceberg?.table;
  if (table === undefined) {
    throw new Error("unregistered iceberg table is not registered");
  }
  table.append({ id: 2, value: 2, name: "initial", note: "explicit", level: 7 });
}

/** 初回登録した共有のストアを commit し、テーブルの新しい版を返す */
async function commitIcebergUnregistered(): Promise<number> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  await unregisteredIceberg.store.commit();
  return currentVersionOf(unregisteredIceberg.store, BASIC_TABLE);
}

/** 初回登録した共有のストアから読んだ行の要約と、捨てた行数を返す */
async function readIcebergUnregistered(): Promise<{
  readonly rows: ReturnType<typeof summarizedRowsOf>;
  readonly droppedRows: number;
}> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  const rows = summarizedRowsOf(await unregisteredIceberg.store.read(BASIC_TABLE));
  return { rows, droppedRows: unregisteredIceberg.store.droppedRows };
}

/** 初回登録した共有のストアを閉じる */
async function closeIcebergUnregistered(): Promise<void> {
  const state = unregisteredIceberg;
  if (state === undefined) {
    return;
  }
  unregisteredIceberg = undefined;
  await state.store.close();
}

/**
 * テーブルを登録したことのないタブで、共有しているエンジンと違うスキーマの JSON
 * テーブルを登録しようとし、拒否された理由を返す
 *
 * このタブの低レベル Store の登録もカタログのレコードも無いため、共有しているエンジンに
 * だけ JSON テーブルの登録がある。ワーカーがエンジンを変更せずに拒否し、高レベル API が
 * その拒否を SchemaMismatchError として伝えることを確かめる。
 */
async function registerJsonMismatchIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openJsonTable(JSON_TABLE, JSON_MISMATCH_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "none";
}

/**
 * テーブルを登録したことのないタブで、共有しているエンジンと同じスキーマの JSON
 * テーブルを登録し、結果を返す
 *
 * 違うスキーマの登録を拒否した後も、エンジンの登録が同じスキーマのまま残っていることを
 * 確かめる。
 */
async function registerJsonIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
  } catch (error) {
    return `rejected: ${String(error)}`;
  }
  return "registered";
}

/**
 * テーブルを登録したことのないタブで、共有しているエンジンに JSON テーブルとして
 * 登録されている名前を、スカラーカラムのテーブルとして登録しようとし、拒否された理由を返す
 *
 * このタブの低レベル Store の登録もカタログのレコードも無いため、ワーカーがエンジンの
 * 登録の種別と比べる。高レベル API は、拒否を TableKindMismatchError として伝える。
 */
async function registerScalarJsonTableIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openTable(JSON_TABLE, BASIC_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "registered";
}

/**
 * テーブルを登録したことのないタブで、共有しているエンジンにスカラーカラムのテーブル
 * として登録されている名前を、JSON テーブルとして登録しようとし、拒否された理由を返す
 */
async function registerJsonBasicTableIcebergUnregistered(): Promise<string> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  try {
    await unregisteredIceberg.store.openJsonTable(BASIC_TABLE, JSON_SCHEMA);
  } catch (error) {
    return registrationErrorNameOf(error);
  }
  return "registered";
}

/** 初回登録した共有の JSON テーブルへ、JSON のテキストを 1 件追加する */
async function appendJsonIcebergUnregistered(text: string): Promise<void> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  const table = await unregisteredIceberg.store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
  table.appendJson(text);
}

/** 初回登録した共有の JSON テーブルを commit し、テーブルの新しい版を返す */
async function commitJsonIcebergUnregistered(): Promise<number> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  await unregisteredIceberg.store.commit();
  return currentVersionOf(unregisteredIceberg.store, JSON_TABLE);
}

/** 初回登録した共有の JSON テーブルから読んだ行を返す */
function readJsonIcebergUnregistered(): Promise<readonly Readonly<Record<string, unknown>>[]> {
  if (unregisteredIceberg === undefined) {
    throw new Error("unregistered iceberg experiment is not open");
  }
  return unregisteredIceberg.store.read(JSON_TABLE);
}

/** 共有の Iceberg ストアで、指定した id 以下の行を削除する */
function deleteIcebergShared(maxId: number): Promise<number> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  return sharedIceberg.store.deleteWhere(BASIC_TABLE, (row) => Number(row["id"]) <= maxId);
}

/** 共有の Iceberg ストアでコンパクションを 1 回実行する */
function compactIcebergShared(): Promise<CompactionResult> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  return sharedIceberg.store.compact();
}

/**
 * 共有の Iceberg ストアのカタログから、spec の状態とデータファイルのパスを読む
 *
 * 別のタブが公開した spec が、このタブの commit に取り込まれたかを確かめるために使う。
 */
async function icebergSpecState(): Promise<Record<string, unknown>> {
  if (sharedIceberg === undefined) {
    throw new Error("shared iceberg experiment is not open");
  }
  const catalog = await openCatalog(sharedIceberg.catalogName);
  try {
    const record = await catalog.load(BASIC_TABLE);
    if (record === undefined) {
      throw new Error("catalog record is missing");
    }
    return {
      ...partitionMetadataStateOf(record),
      fieldIds: fieldIdsOfMetadata(record.metadataBytes),
      dataPaths: record.dataFiles.map((file) => file.relativePath),
    };
  } finally {
    catalog.close();
  }
}

/** 共有の Iceberg ストアを閉じる */
async function closeIcebergShared(): Promise<void> {
  const state = sharedIceberg;
  if (state === undefined) {
    return;
  }
  sharedIceberg = undefined;
  await state.store.close();
}

/** 2 つのタブで共有する、JSON テーブルを登録した Iceberg ストアの状態 */
interface JsonSharedIcebergState {
  readonly store: IcebergStore;
}

let jsonSharedIceberg: JsonSharedIcebergState | undefined;

/**
 * JSON テーブルを登録した共有の Iceberg ストアを開く
 *
 * 別のタブが、カタログのレコードを作らずにエンジンへ JSON テーブルを登録した状態を作る。
 * そのエンジンへ、違うスキーマの JSON テーブルを登録しようとしたときの契約を確かめる。
 */
async function openIcebergJsonShared(directory: string): Promise<void> {
  if (jsonSharedIceberg !== undefined) {
    throw new Error("json iceberg experiment is already open");
  }
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
    initialWallOffsetMs: -(Date.now() % 3_600_000),
  });
  // 登録だけを行い、commit しない。カタログにはレコードが無く、共有しているエンジンに
  // だけ登録がある状態にする
  await store.openJsonTable(JSON_TABLE, JSON_SCHEMA);
  jsonSharedIceberg = { store };
}

/** 共有の JSON テーブルから読んだ行を返す */
function readJsonIcebergShared(): Promise<readonly Readonly<Record<string, unknown>>[]> {
  if (jsonSharedIceberg === undefined) {
    throw new Error("json iceberg experiment is not open");
  }
  return jsonSharedIceberg.store.read(JSON_TABLE);
}

/** 共有の JSON テーブルを登録した Iceberg ストアを閉じる */
async function closeIcebergJsonShared(): Promise<void> {
  const state = jsonSharedIceberg;
  if (state === undefined) {
    return;
  }
  jsonSharedIceberg = undefined;
  await state.store.close();
}

/**
 * A→B→A と spec を戻したときに、現在の spec の変更が commit で公開されるかを確かめる
 *
 * 履歴の長さが同じまま現在の spec だけが戻るため、カタログの現在の spec を優先すると、
 * メモリ上の現在の spec が commit で公開されず、metadata.json の default-spec-id と、
 * エンジンが新しい行に使う spec が食い違う。
 */
async function partitionSwitchRoundTrip(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "switch_events";
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
  } as const;
  const store = await openTestStore(options);
  let published: Record<string, unknown>;
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    // A (hour) → B (identity) へ変えて公開し、履歴の長さを 2 にする
    await store.alterPartition(tableName, { column: "name", transform: "identity" });
    table.append({ id: 2, value: 2, name: "b" });
    await store.commit();
    // B → A へ戻す。履歴の長さは変わらず、現在の spec だけが変わる
    const specId = await store.alterPartition(tableName, { transform: "hour" });
    table.append({ id: 3, value: 3, name: "c" });
    await store.commit();
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(tableName);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      published = {
        returnedSpecId: specId,
        ...partitionMetadataStateOf(record),
        dataPaths: record.dataFiles.map((file) => file.relativePath),
      };
    } finally {
      catalog.close();
    }
  } finally {
    await store.close();
  }

  // 開き直しても、公開した現在の spec のまま読める
  const reopened = await openTestStore(options);
  try {
    await reopened.openTable(tableName, BASIC_SCHEMA);
    const rows = await reopened.read(tableName);
    const snapshot = await reopened.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        ...published,
        reopened: partitionMetadataStateOf(record),
        count: rows.length,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await reopened.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * 複数パーティションのうち 1 つだけを書き換えたときに、コンパクションが公開できるかを
 * 確かめる
 *
 * カタログの新しい版には、書き換えた出力と、書き換えていない before のセグメントが
 * 混ざる。before と after の両方のセグメントを取得できるようにしないと、書き換えて
 * いないセグメントを公開するときに unknown segment で失敗する。
 */
async function multiPartitionCompact(directory: string): Promise<Record<string, unknown>> {
  const hourMs = 3_600_000;
  const tableName = "compact_events";
  // ウィンドウの先頭に合わせ、時間パーティションがテストの途中で切り替わらないようにする
  const store = await openTestStore({
    directory,
    catalogName: catalogNameOf(directory),
    autoCommit: false,
    compaction: { automatic: false },
    initialWallOffsetMs: -(Date.now() % hourMs),
  });
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    // 1 つ目の時間パーティションに、commit を挟んで 2 つのセグメントを作る
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    table.append({ id: 2, value: 2, name: "b" });
    await store.commit();
    // 時計を 1 時間進め、2 つ目の時間パーティションに 1 つのセグメントを作る
    await storeInternalOperations(store).advanceClock(hourMs);
    table.append({ id: 3, value: 3, name: "c" });
    await store.commit();

    const before = await store.snapshot();
    let beforeSegments: number;
    let beforePartitions: number;
    try {
      const segments = before.segments.filter((segment) => segment.table === tableName);
      beforeSegments = segments.length;
      beforePartitions = new Set(segments.map((segment) => segment.partitionStartMs)).size;
    } finally {
      await before.close();
    }
    const result = await store.compact();
    const rows = await store.read(tableName);
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      return {
        beforeSegments,
        beforePartitions,
        compacted: result.compacted,
        replaced: result.replaced,
        count: rows.length,
        dataFiles: record?.dataFiles.length ?? -1,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogNameOf(directory));
  }
}

/**
 * 0 ファイルのテーブルでスキーマを広げ、コンパクションを挟んでも、次の commit が
 * スキーマの変更を公開できるかを確かめる
 *
 * 0 ファイルのテーブルは、コンパクションでは公開する版を作らない。そこでスキーマの
 * 変更を完了してしまうと、次の commit が古いスキーマの metadata.json に対して新しい
 * スキーマを append しようとして、恒久的に失敗する。
 */
async function schemaExtensionAfterCompact(directory: string): Promise<Record<string, unknown>> {
  const hourMs = 3_600_000;
  const catalogName = catalogNameOf(directory);
  const tableName = "schema_after_compact";
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: -(Date.now() % hourMs),
  });
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    // 実時間を待たず、期限切れにしてデータファイルを 0 にする
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    await store.commit();
    const expired = await store.snapshot();
    let filesAfterExpiry: number;
    try {
      filesAfterExpiry = expired.records.get(tableName)?.dataFiles.length ?? -1;
    } finally {
      await expired.close();
    }
    // 0 ファイルのテーブルのスキーマを広げる。まだ公開しない
    const extended = await store.openTable(tableName, { ...BASIC_SCHEMA, note: "string?" });
    // 公開する版を作らないコンパクションで、スキーマの変更を完了してはならない
    const compacted = await store.compact();
    extended.append({ id: 2, value: 2, name: "b", note: "x" });
    let commitError = "none";
    try {
      await store.commit();
    } catch (error) {
      commitError = errorMessage(error);
    }
    const rows = await store.read(tableName);
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        filesAfterExpiry,
        compacted: compacted.compacted,
        commitError,
        count: rows.length,
        ...partitionMetadataStateOf(record),
        userFields: userFieldsOfMetadata(record.metadataBytes)?.map((field) => field.name) ?? [],
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * スキーマを広げた commit の直後にコンパクションする
 *
 * commit の書き換えは、カタログの過去の版が参照するファイルを読めるように、元のセグメントを
 * エンジンの確定済みの一覧に残す。その入力をコンパクションの候補に残すと、行リネージを
 * 持たない入力を書き直そうとして、コンパクションが中断する。
 */
async function schemaExtensionThenCompaction(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "schema_compact_events";
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    // カラムを足して commit する。既存のファイルは新しいスキーマで書き直して公開する
    const extended = await store.openTable(tableName, EXTENDED_SCHEMA);
    extended.append({ id: 2, value: 2, name: "b", note: "x" });
    let commitError = "none";
    try {
      await store.commit();
    } catch (error) {
      commitError = errorMessage(error);
    }
    // 書き換えの入力を候補に残したままコンパクションすると、中断して reject する
    let compactError = "none";
    let compacted = -1;
    let replaced = -1;
    try {
      const result = await store.compact();
      ({ compacted, replaced } = result);
    } catch (error) {
      compactError = errorMessage(error);
    }
    let readError = "none";
    let count = -1;
    try {
      const rows = await store.read(tableName);
      count = rows.length;
    } catch (error) {
      readError = errorMessage(error);
    }
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        commitError,
        compactError,
        compacted,
        replaced,
        readError,
        count,
        ...partitionMetadataStateOf(record),
        dataFiles: record.dataFiles.length,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * コンパクションの公開に失敗しても、先に公開したスキーマの書き換えの出力を削除しない
 *
 * カタログの記録を壊すと、コンパクションの版を組み立てる途中で失敗する。スキーマを広げた
 * テーブルの書き換えはコンパクションの前に公開済みである。その出力まで退役させると、現行の
 * metadata.json が参照する Parquet が確定済みの一覧から外れ、行が読めなくなる。
 */
async function compactionPublishFailure(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "failure_events";
  const otherTable = "failure_other_events";
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  // カタログの記録を壊すために、ストアとは別の接続を使う
  const catalog = await openCatalog(catalogName);
  let otherRecord: CatalogRecord | undefined;
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    // 同じ時間パーティションに、コンパクションの対象になるセグメントを 2 つ作る
    const other = await store.openTable(otherTable, BASIC_SCHEMA);
    other.append({ id: 1, value: 1, name: "x" });
    await store.commit();
    other.append({ id: 2, value: 2, name: "y" });
    await store.commit();
    // まだ公開しないスキーマの変更を積む。コンパクションが先に書き換えを公開する
    await store.openTable(tableName, EXTENDED_SCHEMA);
    // 別のテーブルのカタログの記録を壊し、コンパクションの公開だけを失敗させる
    otherRecord = await catalog.load(otherTable);
    if (otherRecord === undefined) {
      throw new Error("catalog record is missing");
    }
    await catalog.publishMaintenance(
      [{ ...otherRecord, manifestsJson: "{not a manifest list" }],
      new Map(),
      new Set(),
    );
    let compactError = "none";
    try {
      await store.compact();
    } catch (error) {
      compactError = errorMessage(error);
    }
    // スキーマを広げたテーブルの行は、公開済みの書き換えの出力から読めなければならない
    let readError = "none";
    let count = -1;
    try {
      const rows = await store.read(tableName);
      count = rows.length;
    } catch (error) {
      readError = errorMessage(error);
    }
    const snapshot = await store.snapshot();
    let currentPaths: string[] = [];
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      currentPaths = record.dataFiles.map((file) => file.relativePath);
    } finally {
      await snapshot.close();
    }
    // 現行の metadata.json が参照する Parquet を、削除待ちに載せていない
    const retired = new Set(await catalog.retiredFiles());
    const retiredCurrentFiles = currentPaths.filter((path) => retired.has(path));
    // 壊した記録を戻し、どちらのテーブルも読み続けられることを確かめる
    await catalog.publishMaintenance([otherRecord], new Map(), new Set());
    await store.commit();
    const restoredRows = await store.read(tableName);
    const restoredOtherRows = await store.read(otherTable);
    return {
      compactError,
      readError,
      count,
      currentPaths,
      retiredCurrentFiles,
      afterRestoreCount: restoredRows.length,
      afterRestoreOtherCount: restoredOtherRows.length,
    };
  } finally {
    catalog.close();
    await store.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * コンパクションの公開に失敗しても、その間に別のタブが確定させたセグメントを退役させない
 *
 * コンパクションの出力を before と after の差分で求めると、書き換えの最中に別のタブが
 * 追記して確定させたセグメントも出力に含まれる。公開に失敗したときの退役がその
 * セグメントまで一覧から外して削除待ちに載せると、その行が公開できなくなる。
 */
async function compactionConcurrentAppendFailure(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "compact_race_events";
  const otherTable = "compact_race_other_events";
  // 1 回のコンパクションで書き直す量を多くし、書き換えの書き込み中に別のタブの追記を
  // 確定できるだけの時間を稼ぐ。パーティションは値 transform にして、実時刻が時間の
  // 境界をまたいでも全セグメントが 1 つのパーティションに集まるようにする
  const rowsPerCommit = 100_000;
  // 別のタブの追記の確定 (書き込みと同期) より書き換えが十分に長く続く量にする。
  // 少なすぎると書き換えが先に終わり、確定したセグメントが after の一覧に入らない
  const commitCount = 24;
  const partition = { column: "name", transform: "identity" } as const;
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  // コンパクションの公開を失敗させるために、ストアとは別の接続でカタログを壊す
  const catalog = await openCatalog(catalogName);
  // 別のタブとして、共有エンジンへ直接つなぐ raw Store を開く
  const other = await openConfiguredStore(
    { directory },
    {
      compactionMinSegments: 0,
      keepSupersededSegments: true,
      batchIntervalMs: 60_000,
      // IcebergStore が起動したエンジンと同じセグメントサイズにする
      segmentMaxBytes: 64 * 1024 * 1024,
    },
  );
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA, { partition });
    for (let commit = 0; commit < commitCount; commit += 1) {
      const ids = new Int32Array(rowsPerCommit);
      const values = new Float64Array(rowsPerCommit);
      const names: string[] = [];
      for (let row = 0; row < rowsPerCommit; row += 1) {
        const id = commit * rowsPerCommit + row;
        ids[row] = id;
        values[row] = id;
        names.push("large");
      }
      table.appendBatch({ id: ids, value: values, name: names });
      await store.commit();
    }
    // 別のタブが追記するテーブルをこのストアにも登録する。コンパクションの公開は
    // このストアが登録しているテーブルだけを対象にするためである
    await store.openTable(otherTable, BASIC_SCHEMA);
    const otherRaw = await other.table(otherTable, BASIC_SCHEMA, {
      partitions: [hourPartition()],
      defaultSpecId: 0,
    });
    // コンパクションの公開だけを失敗させるため、コンパクション対象のテーブルの
    // カタログの記録を壊す。データファイルの一覧と来歴は残すため、書き換えは進む
    const tableRecord = await catalog.load(tableName);
    if (tableRecord === undefined) {
      throw new Error("catalog record is missing");
    }
    await catalog.publishMaintenance(
      [{ ...tableRecord, manifestsJson: "{not a manifest list" }],
      new Map(),
      new Set(),
    );

    const startedAt = performance.now();
    let compactError = "none";
    // コンパクションを開始し、書き換えが進んでいる間に別のタブの追記を確定させる。
    // コンパクションの結果は、追記の確定後に待つ
    const compacting = (async () => {
      try {
        await store.compact();
      } catch (error) {
        compactError = errorMessage(error);
      }
    })();
    // 書き換えの出力は、書き込み中は .tmp として現れ、確定する直前に改名される。
    // .tmp が見えるのは書き換えが始まった後なので、この時点で before の一覧は取れている。
    // 実時間を待つのではなく、ファイルの存在で書き換えの開始を待つ
    let rewriteStartedAtMs = -1;
    for (let attempt = 0; attempt < 5000; attempt += 1) {
      const files = await listOpfsFiles(directory);
      const writing = files.some(
        (file) => file.path.startsWith(`tables/${tableName}/`) && file.path.endsWith(".tmp"),
      );
      if (writing) {
        rewriteStartedAtMs = performance.now() - startedAt;
        break;
      }
      await sleep(2);
    }
    if (rewriteStartedAtMs < 0) {
      throw new Error("the compaction did not start writing an output in time");
    }
    // 書き換えが終わる前に、別のタブが行を追記してセグメントを確定させる
    otherRaw.append({ id: 1, value: 1, name: "concurrent" });
    await other.commit();
    const appendedAtMs = performance.now() - startedAt;
    // 追記を確定した時点で書き換えの一時ファイルが残っていれば、書き換えはまだ
    // 終わっておらず、確定したセグメントはコンパクションの after の一覧に含まれる
    const filesAfterAppend = await listOpfsFiles(directory);
    const rewriteInProgressAfterAppend = filesAfterAppend.some(
      (file) => file.path.startsWith(`tables/${tableName}/`) && file.path.endsWith(".tmp"),
    );
    await compacting;
    const compactFinishedAtMs = performance.now() - startedAt;

    // コンパクションの失敗後も、別のタブが確定させたセグメントは一覧に残っている
    const otherSnapshot = await other.snapshot();
    let otherSegments = 0;
    let otherSegmentPaths: readonly string[] = [];
    try {
      const segments = otherSnapshot.segments.filter((segment) => segment.table === otherTable);
      otherSegments = segments.length;
      otherSegmentPaths = segments.map((segment) => segment.path);
    } finally {
      await otherSnapshot.close();
    }
    const filesAfterFailureList = await listOpfsFiles(directory);
    const filesAfterFailure = new Set(filesAfterFailureList.map((file) => file.path));
    const otherFilesExist = otherSegmentPaths.every((path) => filesAfterFailure.has(path));

    // 壊した記録を戻し、残ったセグメントをこのストアの次のコミットで公開する
    await catalog.publishMaintenance([tableRecord], new Map(), new Set());
    let publishError = "none";
    try {
      await store.commit();
    } catch (error) {
      publishError = errorMessage(error);
    }
    let readError = "none";
    let otherRows = -1;
    try {
      const rows = await store.read(otherTable);
      otherRows = rows.length;
    } catch (error) {
      readError = errorMessage(error);
    }
    return {
      compactError,
      rewriteStartedAtMs,
      appendedAtMs,
      compactFinishedAtMs,
      rewriteInProgressAfterAppend,
      otherSegments,
      otherFilesExist,
      publishError,
      readError,
      otherRows,
    };
  } finally {
    catalog.close();
    await other.close();
    await store.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * スキーマを広げた commit の後にストアを開き直し、コンパクションできるかを確かめる
 *
 * 開き直すと、エンジンは保存されているファイルから入力と出力の両方を一覧へ戻す。
 * カタログの現在の版が持つ来歴だけで書き直すと、来歴の無い入力を候補にしてしまい、
 * 開き直すたびにコンパクションが中断する。
 */
async function schemaExtensionReopenCompaction(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "reopen_compact_events";
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  } as const;
  const store = await openTestStore(options);
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "a" });
    await store.commit();
    const extended = await store.openTable(tableName, EXTENDED_SCHEMA);
    extended.append({ id: 2, value: 2, name: "b", note: "x" });
    await store.commit();
  } finally {
    await store.close();
  }
  const reopened = await openTestStore(options);
  try {
    await reopened.openTable(tableName, EXTENDED_SCHEMA);
    let firstError = "none";
    let first = -1;
    try {
      const result = await reopened.compact();
      first = result.compacted;
    } catch (error) {
      firstError = errorMessage(error);
    }
    let secondError = "none";
    let second = -1;
    try {
      const result = await reopened.compact();
      second = result.compacted;
    } catch (error) {
      secondError = errorMessage(error);
    }
    const rows = await reopened.read(tableName);
    return { firstError, first, secondError, second, count: rows.length };
  } finally {
    await reopened.close();
    await destroyIcebergStorage(directory, catalogName);
  }
}

/**
 * 別のタブの spec やスキーマを取り込んでも、未送信の行を黙って失わないことを確かめる
 *
 * 低レベル Store の `synchronizeTable` は、カタログから取り込んだ定義をワーカーへ
 * 依頼せずに、このタブの登録だけを合わせ直す。spec の履歴だけが伸びた場合は Table を
 * 作り直さず、スキーマが広がった場合は作り直す前に旧 Table の未送信の行を flush する。
 *
 * 2 つの Store は同じディレクトリを開き、SharedWorker のエンジンを共有する。行の
 * 自動送信がテストの途中で走らないよう、送信の間隔を長くしておく。
 */
async function registrationSyncScenario(directory: string): Promise<Record<string, unknown>> {
  const internal = {
    compactionMinSegments: 0,
    batchIntervalMs: 60_000,
  } as const;
  const first = await openConfiguredStore({ directory }, internal);
  const second = await openConfiguredStore({ directory }, internal);
  const hour = [{ transform: "hour" }] as const;
  const identity = [{ column: "name", transform: "identity" }] as const;
  try {
    // 1. spec の履歴だけが伸びた場合
    const table = await first.table(BASIC_TABLE, BASIC_SCHEMA, {
      partitions: [hour],
      defaultSpecId: 0,
    });
    table.append({ id: 1, value: 1, name: "published" });
    await first.commit();
    const synced = await second.table(BASIC_TABLE, BASIC_SCHEMA, {
      partitions: [hour],
      defaultSpecId: 0,
    });
    // commit も flush もせずに、行をメインスレッドへ溜める
    synced.append({ id: 2, value: 2, name: "buffered" });
    // 別のタブが spec の履歴だけを増やして公開した状態にする。現在の spec は hour のまま
    second.synchronizeTable(
      BASIC_TABLE,
      fieldsOf(BASIC_SCHEMA),
      [hour, identity],
      0,
      first.fieldIdsOf(BASIC_TABLE),
    );
    // 履歴を取り込んだ後に登録し直しても、Table は作り直されない
    const reregistered = await second.table(BASIC_TABLE, BASIC_SCHEMA, {
      partitions: [hour, identity],
      defaultSpecId: 0,
    });
    const reusedTable = reregistered === synced;
    await second.commit();
    const snapshot = await second.snapshot();
    let publishedRows = 0;
    try {
      for (const segment of snapshot.segments) {
        if (segment.table === BASIC_TABLE) {
          publishedRows += Number(segment.rows ?? 0n);
        }
      }
    } finally {
      await snapshot.close();
    }

    // 2. スキーマが広がった場合
    const evolving = await second.table("evolving", BASIC_SCHEMA, {
      partitions: [hour],
      defaultSpecId: 0,
    });
    // flush せずに、旧スキーマの行を 1 つ溜める
    evolving.append({ id: 3, value: 3, name: "old" });
    // 別のタブが末尾へカラムを追加した。共有しているエンジンのスキーマも広がる
    await first.table("evolving", EXTENDED_SCHEMA, {
      partitions: [hour],
      defaultSpecId: 0,
    });
    const ids = first.fieldIdsOf("evolving");
    second.synchronizeTable("evolving", fieldsOf(EXTENDED_SCHEMA), [hour], 0, ids);
    // 再登録が同期直後の状態を上書きしても、各時点の ID を独立して照合できるようにする。
    const synchronizedIds = structuredClone(second.fieldIdsOf("evolving"));
    const extended = await second.table("evolving", EXTENDED_SCHEMA, {
      partitions: [hour],
      defaultSpecId: 0,
    });
    // 置き換えた Table は新しいスキーマで作り直されている
    const replacedTable = extended !== evolving;
    // 旧 Table の行は置き換える前に送られ、新しいスキーマと食い違うため捨てられる
    await second.commit();
    const { droppedRows } = second;
    return {
      reusedTable,
      publishedRows,
      replacedTable,
      droppedRows,
      synchronizedIds,
      reregisteredIds: second.fieldIdsOf("evolving"),
    };
  } finally {
    await second.close();
    await first.close();
  }
}

/**
 * 未送信の行を残したままスキーマを広げても、行を既定値で埋めて保持することを確かめる
 *
 * `openTable()` は末尾へのカラム追加のために、ワーカーのエンジンのスキーマを先に広げる。
 * 旧スキーマの行をメインスレッドに溜めたままスキーマを広げると、その行を後から送っても
 * カラム数が合わずに捨てられる。docs/API.md のとおりカラム追加前の行は既定値で埋める
 * ため、スキーマを広げる前に旧スキーマのセグメントとして確定させる必要がある。
 *
 * 行の自動送信がテストの途中で走らないよう、送信の間隔を長くしておく。呼び出し側が
 * 明示的に flush してからスキーマを広げる経路も、同じ結果になることを同時に確かめる。
 */
async function schemaExtensionBeforeFlushScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const tableName = "buffered_events";
  const flushedName = "flushed_events";
  // 追加するカラムは、既存の行を既定値で埋められることを確かめるため NULL を許容しない
  const extendedSchema = { ...BASIC_SCHEMA, note: "string", level: "int32" } as const;
  const defaults = { note: "backfilled", level: 42 } as const;
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
    // 既定の送信の間隔は 250 ミリ秒であり、スキーマを広げるまでの間に自動で送られる
    // ことがある。未送信のままスキーマを広げる経路を確かめるため、長くする
    batchIntervalMs: 60_000,
  });
  try {
    // 1. 未送信の行を残したままスキーマを広げる
    const table = await store.openTable(tableName, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "published" });
    await store.commit();
    // commit も flush もせずに、旧スキーマの行をメインスレッドへ溜める
    table.append({ id: 2, value: 2, name: "buffered" });
    // スキーマを広げる。この行はまだワーカーへ送られていない
    const extended = await store.openTable(tableName, extendedSchema, { defaults });
    extended.append({ id: 3, value: 3, name: "appended", note: "explicit", level: 7 });
    await store.commit();
    const bufferedRows = summarizedRowsOf(await store.read(tableName));
    const bufferedDropped = store.droppedRows;

    // 2. 呼び出し側が先に flush してからスキーマを広げる経路
    const flushed = await store.openTable(flushedName, BASIC_SCHEMA);
    flushed.append({ id: 10, value: 10, name: "published" });
    await store.commit();
    flushed.append({ id: 11, value: 11, name: "flushed" });
    flushed.flush();
    const flushedExtended = await store.openTable(flushedName, extendedSchema, { defaults });
    flushedExtended.append({ id: 12, value: 12, name: "appended", note: "explicit", level: 7 });
    await store.commit();
    const flushedRows = summarizedRowsOf(await store.read(flushedName));
    const flushedDropped = store.droppedRows - bufferedDropped;

    return { bufferedRows, bufferedDropped, flushedRows, flushedDropped };
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 初回 commit の前にスキーマを広げても、拡張前の行を既定値で埋めて保持することを確かめる
 *
 * カタログにレコードが無い (一度も commit していない) テーブルでも、`openTable()` は
 * スキーマを広げる前に旧スキーマのセグメントを確定させる。commit 時にそのセグメントを
 * 書き直さないと、旧スキーマの Parquet が新しい metadata.json に載り、`read()` が
 * 追加したカラムを見つけられずに失敗する。
 *
 * 既存の `schemaExtensionBeforeFlushScenario` は初回の commit を挟むため、この経路を
 * 通らない。初回 commit の前だけを確かめる。
 */
async function schemaExtensionBeforeFirstCommitScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  // 追加するカラムは、既存の行を既定値で埋められることを確かめるため NULL を許容しない
  const extendedSchema = { ...BASIC_SCHEMA, note: "string", level: "int32" } as const;
  const defaults = { note: "backfilled", level: 42 } as const;
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    // 一度も commit しないまま、旧スキーマの行を確定させる
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "before" });
    // openTable() はスキーマを広げる前に、旧スキーマのセグメントを確定させる
    const extended = await store.openTable(BASIC_TABLE, extendedSchema, { defaults });
    extended.append({ id: 2, value: 2, name: "after", note: "explicit", level: 7 });
    await store.commit();
    const rows = summarizedRowsOf(await store.read(BASIC_TABLE));
    const { droppedRows } = store;
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        rows,
        droppedRows,
        // 公開した metadata.json のスキーマが、追加したカラムまで含んでいることを確かめる
        userFields: userFieldsOfMetadata(record.metadataBytes)?.map((field) => field.name) ?? [],
        dataFiles: record.dataFiles.length,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 初回 commit の前に 2 回スキーマを広げ、2 回目の登録で既定値を省略しても保持することを
 * 確かめる
 *
 * 未公開のスキーマ変更がある間に同じテーブルを登録し直すと、登録の既定値が空になる。
 * そのまま commit すると、未公開セグメントの書き直しで NULL を許容しない追加カラムを
 * 埋められず、UnexpectedNull で失敗し続ける。以前に指定した既定値を引き継ぎ、2 回目の
 * 登録に含まれない既定値も保持しなければならない。
 */
async function schemaExtensionRepeatedBeforeFirstCommitScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  // 1 回目の拡張で追加するカラムだけを持つスキーマ
  const noteSchema = { ...BASIC_SCHEMA, note: "string" } as const;
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    // 一度も commit しないまま、基本スキーマの行を確定させる
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "before" });
    // 1 回目の拡張。note の既定値だけを指定する
    const noted = await store.openTable(BASIC_TABLE, noteSchema, {
      defaults: { note: "backfilled" },
    });
    noted.append({ id: 2, value: 2, name: "noted", note: "first" });
    // 2 回目の拡張。level の既定値だけを指定し、1 回目に指定した note の既定値を含めない
    const leveled = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: { level: 42 },
    });
    leveled.append({ id: 3, value: 3, name: "leveled", note: "explicit", level: 7 });
    // 同じスキーマを既定値なしで登録し直しても、必要な既定値を保持しなければならない
    await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA);
    await store.commit();
    const rows = summarizedRowsOf(await store.read(BASIC_TABLE));
    const { droppedRows } = store;
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        rows,
        droppedRows,
        // 公開した metadata.json のスキーマが、2 回の拡張をすべて含んでいることを確かめる
        fieldIds: fieldIdsOfMetadata(record.metadataBytes),
        dataFiles: record.dataFiles.length,
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 初回 commit の前にスキーマを広げた後に再起動しても、field ID を保って公開できるかを確かめる
 *
 * IcebergStore の close() は残っているデータを必ず公開するため、カタログにレコードが
 * 無いまま再起動した状態は、低レベル Store で同じ未公開のセグメントを書いてエンジンを
 * 止めることで作る。再起動後の IcebergStore は、カタログのレコードが無いテーブルの
 * 復旧セグメントの Footer から field ID を読み取り、エンジンがカラムの順番で ID を
 * 振り直さないようにする。初回の公開より前に追加したカラムの ID と、旧スキーマの行を
 * 既定値で埋めた書き直しの両方を確かめる。
 */
async function schemaExtensionRestartBeforeFirstCommitScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
  try {
    const table = await raw.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "before" });
    // 拡張スキーマで 2 つ目のセグメントを書く。旧スキーマのセグメントも未公開のまま残る
    const extended = await raw.table(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    extended.append({ id: 2, value: 2, name: "after", note: "explicit", level: 7 });
    // カタログには公開せずに、エンジンが書いたセグメントだけを確定させる
    await raw.commit();
  } finally {
    await raw.close();
  }

  // セグメントを書いた時点では、カタログにレコードが無いことを確かめる
  const check = await openCatalog(catalogName);
  let hadCatalogRecord: boolean;
  try {
    hadCatalogRecord = (await check.load(BASIC_TABLE)) !== undefined;
  } finally {
    check.close();
  }
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    // 復旧したセグメントの方が長いため、広げる前のスキーマでの再登録は拒否される
    let narrowError = "none";
    try {
      await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    } catch (error) {
      narrowError = registrationErrorNameOf(error);
    }
    // 拡張スキーマと既定値で登録し直すと、旧セグメントも新しいスキーマで書き直して公開できる
    const extended = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    extended.append({ id: 3, value: 3, name: "reopened", note: "reopened", level: 8 });
    await store.commit();
    const rows = summarizedRowsOf(await store.read(BASIC_TABLE));
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(BASIC_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        hadCatalogRecord,
        narrowError,
        rows,
        droppedRows: store.droppedRows,
        // 公開した metadata.json の field ID が、再起動前の拡張で決まった ID のままである
        fieldIds: fieldIdsOfMetadata(record.metadataBytes),
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 暗号化したストアでも、初回の公開前に再起動して field ID と Shredding を保てるか
 *
 * 復旧ではセグメントを復号して Parquet の Footer を読む。スカラーのスキーマ拡張と、
 * Shredding した JSON テーブルの両方について、暗号化したまま書き、再起動後に
 * 公開できることを確かめる。
 */
async function encryptedRestartBeforeFirstCommitScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const encryption = crypto.getRandomValues(new Uint8Array(32));
  const raw = await openConfiguredStore({ directory }, { ...RAW_STORE_OPTIONS, encryption });
  try {
    const table = await raw.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "before" });
    const extended = await raw.table(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    extended.append({ id: 2, value: 2, name: "after", note: "explicit", level: 7 });
    const json = await raw.jsonTable(JSON_TABLE, JSON_SHREDDED_MISMATCH_SCHEMA, {
      partition: "hour",
    });
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    await raw.commit();
  } finally {
    await raw.close();
  }
  const check = await openCatalog(catalogName);
  let hadCatalogRecord: boolean;
  try {
    hadCatalogRecord = (await check.load(BASIC_TABLE)) !== undefined;
  } finally {
    check.close();
  }
  const store = await openTestStore({
    directory,
    catalogName,
    encryption,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    const scalar = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    scalar.append({ id: 3, value: 3, name: "reopened", note: "reopened", level: 8 });
    const json = await store.openJsonTable(JSON_TABLE, JSON_SHREDDED_MISMATCH_SCHEMA, {
      partition: "hour",
    });
    json.appendJson('{"time":"2026-12-01T00:00:01Z","status":201}');
    await store.commit();
    const scalarValues = await store.read(BASIC_TABLE);
    const scalarRows = scalarValues
      .map((row) => ({
        id: Number(row["id"]),
        note: String(row["note"]),
        level: Number(row["level"]),
      }))
      .toSorted((left, right) => left.id - right.id);
    const jsonValues = await store.read(JSON_TABLE);
    const jsonStatuses = jsonValues
      .map((row) => Number(row["status"]))
      .toSorted((left, right) => left - right);
    const snapshot = await store.snapshot();
    try {
      const scalarRecord = snapshot.records.get(BASIC_TABLE);
      const jsonRecord = snapshot.records.get(JSON_TABLE);
      if (scalarRecord === undefined || jsonRecord === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        hadCatalogRecord,
        scalarRows,
        scalarFieldIds: fieldIdsOfMetadata(scalarRecord.metadataBytes),
        jsonStatuses,
        jsonFieldIds: fieldIdsOfMetadata(jsonRecord.metadataBytes),
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 旧版が書いた合成カラム ID 1,000,000 の未公開セグメントを、再起動後も公開できるか
 *
 * 旧版はユーザーカラムを 1 から順に、合成カラム `_ake_partition_start` を 1,000,000 に
 * 固定していた。カタログにレコードが無い状態で再起動すると、新しい既定の採番 (合成カラムは
 * ユーザーカラムの次の ID) では Footer の ID と一致しない。Footer から読み取った ID を
 * 登録へ渡すことで、スカラーカラムのテーブルと JSON テーブルのどちらも公開できることを
 * 確かめる。
 */
async function legacyPartitionColumnIdRestartScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const legacyPartitionColumnId = 1_000_000;
  const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
  try {
    const scalar = await raw.table(BASIC_TABLE, BASIC_SCHEMA, {
      fieldIds: {
        fields: [
          { name: "id", id: 1 },
          { name: "value", id: 2 },
          { name: "name", id: 3 },
        ],
        partitionColumnId: legacyPartitionColumnId,
      },
    });
    scalar.append({ id: 1, value: 1, name: "legacy" });
    // JSON テーブルも同じ旧採番で書く。型付きカラムの後ろに payload が並ぶ
    const json = await raw.jsonTable(JSON_TABLE, JSON_SCHEMA, {
      partition: "hour",
      fieldIds: {
        fields: [
          { name: "event_time", id: 1 },
          { name: "sampled_at", id: 2 },
          { name: "status", id: 3 },
          { name: "payload", id: 4 },
        ],
        partitionColumnId: legacyPartitionColumnId,
      },
    });
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    // カタログには公開せずに、エンジンが書いたセグメントだけを確定させる
    await raw.commit();
  } finally {
    await raw.close();
  }

  const check = await openCatalog(catalogName);
  let hadCatalogRecord: boolean;
  try {
    hadCatalogRecord = (await check.load(BASIC_TABLE)) !== undefined;
  } finally {
    check.close();
  }
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    const scalar = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    scalar.append({ id: 2, value: 2, name: "new" });
    const json = await store.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "hour" });
    json.appendJson('{"time":"2026-12-01T00:00:01Z","status":201}');
    await store.commit();
    const scalarValues = await store.read(BASIC_TABLE);
    const scalarRows = scalarValues
      .map((row) => ({ id: Number(row["id"]), name: String(row["name"]) }))
      .toSorted((left, right) => left.id - right.id);
    const jsonRows = await store.read(JSON_TABLE);
    const jsonStatuses = jsonRows
      .map((row) => Number(row["status"]))
      .toSorted((left, right) => left - right);
    const snapshot = await store.snapshot();
    try {
      const scalarRecord = snapshot.records.get(BASIC_TABLE);
      const jsonRecord = snapshot.records.get(JSON_TABLE);
      if (scalarRecord === undefined || jsonRecord === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        hadCatalogRecord,
        scalarRows,
        scalarFieldIds: fieldIdsOfMetadata(scalarRecord.metadataBytes),
        jsonCount: jsonRows.length,
        jsonStatuses,
        jsonFieldIds: fieldIdsOfMetadata(jsonRecord.metadataBytes),
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * 初回の公開前に再起動したテーブルで、Shredding と既定値の不足を登録時に拒否できるか
 *
 * カタログにレコードが無いテーブルは、未公開セグメントの Footer から field ID を
 * 復元する。このとき JSON の Shredding が登録しようとしている定義と合わない場合と、
 * NULL を許容しない追加カラムに既定値がない場合は、登録の時点で SchemaMismatchError に
 * する。拒否した後に正しい定義で登録し直せば、未公開セグメントを公開できる。
 */
async function restartBeforeFirstCommitRejectsMismatchScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
  try {
    const scalar = await raw.table(BASIC_TABLE, BASIC_SCHEMA);
    scalar.append({ id: 1, value: 1, name: "before" });
    const json = await raw.jsonTable(JSON_TABLE, JSON_SHREDDED_MISMATCH_SCHEMA, {
      partition: "hour",
    });
    json.appendJson('{"time":"2026-12-01T00:00:00Z","status":200}');
    // カタログには公開せずに、エンジンが書いたセグメントだけを確定させる
    await raw.commit();
  } finally {
    await raw.close();
  }
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  try {
    let shreddedError = "none";
    try {
      await store.openJsonTable(JSON_TABLE, JSON_SCHEMA, { partition: "hour" });
    } catch (error) {
      shreddedError = registrationErrorNameOf(error);
    }
    let defaultsError = "none";
    try {
      await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA);
    } catch (error) {
      defaultsError = registrationErrorNameOf(error);
    }
    const scalar = await store.openTable(BASIC_TABLE, REQUIRED_EXTENDED_SCHEMA, {
      defaults: REQUIRED_EXTENDED_DEFAULTS,
    });
    scalar.append({ id: 2, value: 2, name: "after", note: "explicit", level: 7 });
    const json = await store.openJsonTable(JSON_TABLE, JSON_SHREDDED_MISMATCH_SCHEMA, {
      partition: "hour",
    });
    json.appendJson('{"time":"2026-12-01T00:00:01Z","status":201}');
    await store.commit();
    const scalarValues = await store.read(BASIC_TABLE);
    const scalarRows = scalarValues
      .map((row) => ({
        id: Number(row["id"]),
        note: String(row["note"]),
        level: Number(row["level"]),
      }))
      .toSorted((left, right) => left.id - right.id);
    const jsonValues = await store.read(JSON_TABLE);
    const jsonStatuses = jsonValues
      .map((row) => Number(row["status"]))
      .toSorted((left, right) => left - right);
    const snapshot = await store.snapshot();
    try {
      const record = snapshot.records.get(JSON_TABLE);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      return {
        shreddedError,
        defaultsError,
        scalarRows,
        jsonStatuses,
        jsonFieldIds: fieldIdsOfMetadata(record.metadataBytes),
      };
    } finally {
      await snapshot.close();
    }
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/**
 * スキーマの書き換えに失敗しても、書き換えの間に別のタブが確定させたセグメントを
 * 退役させないことを確かめる
 *
 * 書き換えの catch が before の後に現れたセグメントをすべて退役させると、書き換えの
 * 最中に別のタブが確定させたセグメントまで一覧から外れ、その行が公開できなくなる。
 */
async function schemaRewriteFailureScenario(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const tableName = "rewrite_events";
  const otherTable = "rewrite_other_events";
  // 最初のパーティションを大きなファイルにし、最後に消すのは小さなパーティションにする。
  // 書き換えの途中で別のタブが確定させたセグメントを失わないことを確かめるため、
  // 書き換えるパーティションは十分に多くする。行数は既定のタイムアウトに余裕を
  // 持たせるために抑えてある
  const largeRows = 200_000;
  // 最後のパーティションは消す対象である。消すまでに書き換えが終わらないよう、
  // 書き換えるパーティションを十分に用意する
  const tailPartitions = 150;
  const tailRows = 1000;
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  });
  const catalog = await openCatalog(catalogName);
  const other = await openConfiguredStore(
    { directory },
    {
      compactionMinSegments: 0,
      keepSupersededSegments: true,
      batchIntervalMs: 60_000,
      // IcebergStore が起動したエンジンと同じセグメントサイズにする
      segmentMaxBytes: 64 * 1024 * 1024,
    },
  );
  try {
    const table = await store.openTable(tableName, BASIC_SCHEMA, {
      partition: { column: "name", transform: "identity" },
    });
    const ids = new Int32Array(largeRows);
    const values = new Float64Array(largeRows);
    const names: string[] = [];
    for (let index = 0; index < largeRows; index += 1) {
      ids[index] = index;
      values[index] = index;
      names.push("large");
    }
    table.appendBatch({ id: ids, value: values, name: names });
    for (let index = 0; index < tailPartitions; index += 1) {
      const tailIds = new Int32Array(tailRows);
      const tailValues = new Float64Array(tailRows);
      const tailNames: string[] = [];
      for (let row = 0; row < tailRows; row += 1) {
        tailIds[row] = row;
        tailValues[row] = row;
        tailNames.push(`tail-${index}`);
      }
      table.appendBatch({ id: tailIds, value: tailValues, name: tailNames });
    }
    await store.commit();

    // 失敗した書き換えが作った出力を、失敗の後に特定できるように、書き換えの前の
    // ファイルを控えておく。データファイルはテーブルのディレクトリの下だけに増える
    const filesOfTable = async (): Promise<ReadonlySet<string>> => {
      const files = await listOpfsFiles(directory);
      return new Set(
        files.map((file) => file.path).filter((path) => path.startsWith(`tables/${tableName}/`)),
      );
    };
    const beforeRewriteFiles = await filesOfTable();
    // 書き換えが始まったことを確かめるために、書き換えの前のセグメントも控えておく
    const beforeRewriteSegments = new Set<string>();
    {
      const beforeSnapshot = await other.snapshot();
      try {
        for (const segment of beforeSnapshot.segments) {
          if (segment.table === tableName) {
            beforeRewriteSegments.add(segment.path);
          }
        }
      } finally {
        await beforeSnapshot.close();
      }
    }

    // 別のタブが確定させるセグメントを置くテーブルも、このストアに登録しておく。
    // 失敗したときの退役は、登録しているテーブルのセグメントだけを対象にするためである
    await store.openTable(otherTable, BASIC_SCHEMA);
    const otherRaw = await other.table(otherTable, BASIC_SCHEMA, {
      partitions: [hourPartition()],
      defaultSpecId: 0,
    });

    const record = await catalog.load(tableName);
    if (record === undefined) {
      throw new Error("catalog record is missing");
    }
    const lastFile = record.dataFiles.at(-1)?.relativePath;
    if (lastFile === undefined) {
      throw new Error("catalog record has no data file");
    }

    // スキーマを広げる。次の commit がカタログのデータファイルをすべて書き換える
    await store.openTable(tableName, EXTENDED_SCHEMA, {
      partition: { column: "name", transform: "identity" },
    });
    const startedAt = performance.now();
    const rewriting = store.commit();

    // 書き換えは、対象の一覧を取ってから始まる。最初の出力が確定済みの一覧に現れた
    // 時点で、その一覧は取れている。実時間を待つのではなく、この出力を待つことで、
    // 書き換えの速さによらずに、別のタブの行を書き換えの途中で確定させられる
    const waitForRewriteOutput = async (): Promise<void> => {
      for (let attempt = 0; attempt < 5000; attempt += 1) {
        const listing = await other.snapshot();
        try {
          const output = listing.segments.find(
            (segment) => segment.table === tableName && !beforeRewriteSegments.has(segment.path),
          );
          if (output !== undefined) {
            return;
          }
        } finally {
          await listing.close();
        }
        await sleep(2);
      }
      throw new Error("the schema rewrite did not produce an output in time");
    };
    await waitForRewriteOutput();
    otherRaw.append({ id: 1, value: 1, name: "other" });
    const otherCommit = other.commit();
    // 行の書き込みが終わり、セグメントが確定済みの一覧に入るまで待つ。書き換えは
    // パーティションごとに進むため、先にセグメントが確定したことを確かめてから、
    // 最後のパーティションのファイルを消す
    let sealedSegments = 0;
    for (let attempt = 0; attempt < 1500 && sealedSegments === 0; attempt += 1) {
      const sealedSnapshot = await other.snapshot();
      try {
        sealedSegments = sealedSnapshot.segments.filter(
          (segment) => segment.table === otherTable,
        ).length;
      } finally {
        await sealedSnapshot.close();
      }
      if (sealedSegments === 0) {
        await sleep(2);
      }
    }
    const sealedAtMs = performance.now() - startedAt;
    // 最後に書き換えるパーティションのファイルを消し、書き換えを失敗させる
    await deleteOpfsFile(directory, lastFile);
    const deletedAtMs = performance.now() - startedAt;

    const commitError = await errorOfOperation(() => rewriting);
    const commitMs = performance.now() - startedAt;
    await otherCommit;
    const otherSnapshot = await other.snapshot();
    let otherSegments = 0;
    let otherSegmentPaths: readonly string[] = [];
    let tableSegmentPaths: readonly string[] = [];
    try {
      const segments = otherSnapshot.segments.filter((segment) => segment.table === otherTable);
      otherSegments = segments.length;
      otherSegmentPaths = segments.map((segment) => segment.path);
      tableSegmentPaths = otherSnapshot.segments
        .filter((segment) => segment.table === tableName)
        .map((segment) => segment.path);
    } finally {
      await otherSnapshot.close();
    }
    // セグメントのファイルも OPFS に残っている
    const files = await listOpfsFiles(directory);
    const remainingFiles = new Set(files.map((file) => file.path));
    const otherFilesExist = otherSegmentPaths.every((path) => remainingFiles.has(path));
    // 失敗した書き換えが、失敗するまでに作った出力を特定する。書き換えの前に無かった
    // ファイルが、この書き換えの出力である
    const rewriteOutputs = [...remainingFiles].filter(
      (path) => path.startsWith(`tables/${tableName}/`) && !beforeRewriteFiles.has(path),
    );
    // 退役した出力は、確定済みの一覧から外れて削除待ちに載る。物理的な削除は、次の
    // 保守の周期で行う
    const retiredFiles = new Set(await catalog.retiredFiles());
    const retiredOutputs = rewriteOutputs.filter((path) => retiredFiles.has(path));
    const sealedOutputs = rewriteOutputs.filter((path) => tableSegmentPaths.includes(path));

    // ストアを閉じてから、確定させたセグメントの行が別のストアから公開できることを確かめる。
    // 同じタブでは、同じカタログのストアを同時に 2 つ開けない
    await store.close().catch(() => {});
    let otherRows = -1;
    let publishError = "none";
    const reader = await openTestStore({
      directory,
      catalogName,
      autoCommit: false,
      compaction: { automatic: false },
      snapshotRetention: { minCount: 5 },
    });
    try {
      await reader.openTable(otherTable, BASIC_SCHEMA);
      publishError = await errorOfOperation(() => reader.commit());
      const publishedRows = await reader.read(otherTable);
      otherRows = publishedRows.length;
    } finally {
      await reader.close();
    }
    // 削除待ちに載った出力は、次にストアを開いたときの保守で物理的に削除される
    const reclaimedFiles = await listOpfsFiles(directory);
    const afterReclaimFiles = new Set(reclaimedFiles.map((file) => file.path));
    const remainingOutputs = rewriteOutputs.filter((path) => afterReclaimFiles.has(path));
    return {
      commitError,
      sealedAtMs,
      sealedSegments,
      deletedAtMs,
      commitMs,
      otherSegments,
      otherFilesExist,
      otherRows,
      publishError,
      rewriteOutputs: rewriteOutputs.length,
      retiredOutputs: retiredOutputs.length,
      sealedOutputs: sealedOutputs.length,
      remainingOutputs: remainingOutputs.length,
    };
  } finally {
    catalog.close();
    await other.close();
    await store.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName);
  }
}

/** テストで使う hour の partition spec を作る */
function hourPartition(): readonly PartitionDefinition[] {
  return [{ transform: "hour" }];
}

/** 初回の commit 前に partition spec を変更できないことを確かめる */
async function partitionEvolutionBeforeFirstCommitScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
  });
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "before" });
    let beforeError = "none";
    try {
      await store.alterPartition(BASIC_TABLE, { column: "name", transform: "identity" });
    } catch (error) {
      beforeError = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    }
    await store.commit();
    const rows = await store.read(BASIC_TABLE);
    let afterError = "none";
    let specId: number | undefined;
    try {
      specId = await store.alterPartition(BASIC_TABLE, { column: "name", transform: "identity" });
    } catch (error) {
      afterError = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    }
    return { beforeError, afterError, specId, rows: rows.length };
  } finally {
    await store.close();
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
}

/** ディレクトリの下にある最初の Parquet ファイルを切り詰める */
async function truncateFirstParquetFile(directory: string): Promise<boolean> {
  const root = await navigator.storage.getDirectory();
  const base = await root.getDirectoryHandle(directory);
  let truncated = false;
  const walk = async (handle: FileSystemDirectoryHandle): Promise<void> => {
    for await (const [name, entry] of handle.entries()) {
      if (truncated) {
        return;
      }
      if (entry.kind === "directory") {
        await walk(entry);
      } else if (name.endsWith(".parquet")) {
        const writable = await entry.createWritable();
        await writable.truncate(12);
        await writable.close();
        truncated = true;
        return;
      }
    }
  };
  await walk(base);
  return truncated;
}

/** 未公開セグメントの Footer を壊したとき、位置採番の登録をせずに失敗することを確かめる */
async function corruptUnpublishedSegmentScenario(
  directory: string,
): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const raw = await openConfiguredStore({ directory }, RAW_STORE_OPTIONS);
  try {
    const table = await raw.table(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1.5, name: "broken" });
    await raw.commit();
  } finally {
    await raw.close();
  }
  const truncated = await truncateFirstParquetFile(directory);
  let error = "none";
  let store: Awaited<ReturnType<typeof openTestStore>> | undefined;
  try {
    store = await openTestStore({
      directory,
      catalogName,
      autoCommit: false,
      compaction: { automatic: false },
    });
    await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
  } catch (error_) {
    error = error_ instanceof Error ? `${error_.name}: ${error_.message}` : String(error_);
  } finally {
    await store?.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
  return { truncated, error };
}

/**
 * IcebergStore を二重に閉じても後処理が重複せず、閉じた後に開き直せることを確かめる
 *
 * 1 回目の close の完了を待たずに 2 回目を呼び、2 回目が解決した時点でカタログの排他が
 * 解放されているかを確かめる。2 回目が 1 回目の完了を待たずに解決すると、同じタブで
 * 開き直すときにストアがまだ開いているとして失敗する。
 */
async function closeTwiceScenario(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  } as const;
  const store = await openTestStore(options);
  let firstError = "none";
  let secondError = "none";
  let reopenError = "none";
  let rows = -1;
  let reopened: Awaited<ReturnType<typeof openTestStore>> | undefined;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "close" });
    await store.commit();
    const first = (async () => {
      try {
        await store.close();
      } catch (error) {
        firstError = errorMessage(error);
      }
    })();
    const second = (async () => {
      try {
        await store.close();
      } catch (error) {
        secondError = errorMessage(error);
      }
    })();
    // 2 回目の close が解決した時点で、1 回目の後処理がすべて終わっていなければならない
    await second;
    try {
      reopened = await openTestStore(options);
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      const readRows = await reopened.read(BASIC_TABLE);
      rows = readRows.length;
    } catch (error) {
      reopenError = errorMessage(error);
    } finally {
      await reopened?.close().catch(() => {});
      reopened = undefined;
    }
    await first;
    // すでに閉じたストアへの close も、例外にせず解決する
    try {
      await store.close();
    } catch (error) {
      secondError = errorMessage(error);
    }
  } finally {
    await reopened?.close().catch(() => {});
    await store.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
  return { firstError, secondError, reopenError, rows };
}

/**
 * 行リネージを持たない古いカタログのテーブルは期限切れの対象から外し、ほかのテーブルの
 * 期限切れを止めないことを確かめる
 *
 * 古い記録のデータファイルから先頭の行 ID を外し、保持期間を過ぎた後に commit して
 * 期限切れの処理を走らせる。行リネージの無いテーブルはデータを残し、行リネージのある
 * テーブルは期限切れにする。
 */
async function oldLineageExpiryScenario(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const hourMs = 3_600_000;
  const legacyTable = "legacy_events";
  const normalTable = "normal_events";
  const oldDeleteTable = "old_delete_events";
  const store = await openTestStore({
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    retention: { maxAgeMs: hourMs },
    initialWallOffsetMs: -(Date.now() % hourMs),
  });
  let commitError = "none";
  let legacyCount = -1;
  let normalCount = -1;
  let oldDeleteCount = -1;
  try {
    const legacy = await store.openTable(legacyTable, BASIC_SCHEMA);
    legacy.append({ id: 1, value: 1, name: "legacy" });
    const normal = await store.openTable(normalTable, BASIC_SCHEMA);
    normal.append({ id: 2, value: 2, name: "normal" });
    const oldDelete = await store.openTable(oldDeleteTable, BASIC_SCHEMA);
    oldDelete.append({ id: 3, value: 3, name: "delete" });
    oldDelete.append({ id: 4, value: 4, name: "keep" });
    await store.commit();
    // 削除ベクターの来歴だけが欠けているテーブルを作る。データファイルの来歴は残す
    await store.deleteWhere(oldDeleteTable, (row) => Number(row["id"]) === 3);
    // 古いカタログの記録を再現する。データファイルから先頭の行 ID を外す
    const catalog = await openCatalog(catalogName);
    try {
      const record = await catalog.load(legacyTable);
      if (record === undefined) {
        throw new Error("catalog record is missing");
      }
      await catalog.publish({
        ...record,
        dataFiles: record.dataFiles.map(({ firstRowId: _firstRowId, ...file }) => file),
      });
      const oldDeleteRecord = await catalog.load(oldDeleteTable);
      if (oldDeleteRecord === undefined) {
        throw new Error("old deletion vector catalog record is missing");
      }
      if ((oldDeleteRecord.deleteFiles ?? []).length === 0) {
        throw new Error("old deletion vector catalog record has no delete files");
      }
      await catalog.publish({
        ...oldDeleteRecord,
        deleteFiles: (oldDeleteRecord.deleteFiles ?? []).map(
          ({ addedSnapshotId: _snapshot, dataSequenceNumber: _sequence, ...file }) => file,
        ),
      });
    } finally {
      catalog.close();
    }
    // 保持期間を過ぎた後に commit し、期限切れの処理を走らせる
    await storeInternalOperations(store).advanceClock(2 * hourMs);
    try {
      await store.commit();
    } catch (error) {
      commitError = errorMessage(error);
    }
    const legacyRows = await store.read(legacyTable);
    legacyCount = legacyRows.length;
    const normalRows = await store.read(normalTable);
    normalCount = normalRows.length;
    const oldDeleteRows = await store.read(oldDeleteTable);
    oldDeleteCount = oldDeleteRows.length;
  } finally {
    await store.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
  return { commitError, legacyCount, normalCount, oldDeleteCount };
}

/** テストで IndexedDB を指定した版で開き、状態のオブジェクトストアを作る */
function openPushStateDatabaseForTest(name: string, version: number): Promise<IDBDatabase> {
  const { promise, resolve, reject } = Promise.withResolvers<IDBDatabase>();
  const request = indexedDB.open(name, version);
  request.addEventListener("upgradeneeded", () => {
    request.result.createObjectStore("states", { keyPath: "id" });
  });
  request.addEventListener(
    "success",
    () => {
      resolve(request.result);
    },
    { once: true },
  );
  request.addEventListener(
    "error",
    () => {
      reject(request.error ?? new Error("indexeddb open failed"));
    },
    { once: true },
  );
  return promise;
}

/** テストで IndexedDB を削除する */
function deletePushStateDatabaseForTest(name: string): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const request = indexedDB.deleteDatabase(name);
  request.addEventListener(
    "success",
    () => {
      resolve();
    },
    { once: true },
  );
  request.addEventListener(
    "error",
    () => {
      reject(request.error ?? new Error("indexeddb delete failed"));
    },
    { once: true },
  );
  request.addEventListener(
    "blocked",
    () => {
      reject(new Error("indexeddb delete is blocked by another connection"));
    },
    { once: true },
  );
  return promise;
}

/**
 * 送信状態のデータベースを開けなかった後、同じインスタンスで開き直せることを確かめる
 *
 * 先に高い版でデータベースを作り、版 1 で開く要求を失敗させる。その後で障害を除き、
 * 同じ IndexedDbPushStateStore から開き直す。拒否された Promise を残していると、
 * 2 回目の要求も同じ失敗を返し続ける。
 */
async function pushStateRetryScenario(): Promise<Record<string, unknown>> {
  const databaseName = "ake:remote-push";
  const blocker = await openPushStateDatabaseForTest(databaseName, 2);
  const store = new IndexedDbPushStateStore();
  let firstError = "";
  try {
    await store.listKeys();
  } catch (error) {
    firstError = errorMessage(error);
  }
  // 障害の原因を除き、データベースを削除してから同じインスタンスで開き直す
  blocker.close();
  await deletePushStateDatabaseForTest(databaseName);
  let retryError = "";
  let keys: readonly string[] = [];
  try {
    keys = await store.listKeys();
  } catch (error) {
    retryError = errorMessage(error);
  }
  return { firstError, retryError, keys };
}

/**
 * ワーカーとの接続が失われたとき、開いているスナップショットのカタログの読み取りロックを
 * 解放し、同じタブでストアを開き直せることを確かめる
 *
 * スナップショットを開いたまま、テスト専用の入口でワーカー終了時の後始末を呼ぶ。カタログの
 * 読み取りロックが残っていれば、開き直しの排他取得が待ち続ける。
 */
async function icebergTerminateScenario(directory: string): Promise<Record<string, unknown>> {
  const catalogName = catalogNameOf(directory);
  const options = {
    directory,
    catalogName,
    autoCommit: false,
    compaction: { automatic: false },
    snapshotRetention: { minCount: 5 },
  } as const;
  const store = await openTestStore(options);
  let reopenError = "none";
  let rows = -1;
  let reopened: Awaited<ReturnType<typeof openTestStore>> | undefined;
  let snapshot: Awaited<ReturnType<typeof store.snapshot>> | undefined;
  try {
    const table = await store.openTable(BASIC_TABLE, BASIC_SCHEMA);
    table.append({ id: 1, value: 1, name: "terminate" });
    await store.commit();
    // スナップショットを開いたまま、ワーカーとの接続が失われた場合を再現する
    snapshot = await store.snapshot();
    storeInternalOperations(store).terminate();
    // カタログの読み取りロックとストア名が解放されていなければ、開き直しは待ち続けるか失敗する
    try {
      reopened = await openTestStore(options);
      await reopened.openTable(BASIC_TABLE, BASIC_SCHEMA);
      const readRows = await reopened.read(BASIC_TABLE);
      rows = readRows.length;
    } catch (error) {
      reopenError = errorMessage(error);
    }
  } finally {
    await snapshot?.close().catch(() => {});
    await reopened?.close().catch(() => {});
    await store.close().catch(() => {});
    await destroyIcebergStorage(directory, catalogName).catch(() => {});
  }
  return { reopenError, rows };
}

declare global {
  interface Window {
    icebergExperiment: {
      runAll: (options?: RunAllOptions) => Promise<readonly ScenarioResult[]>;
      openShared: (directory: string) => Promise<void>;
      appendShared: () => void;
      commitShared: () => Promise<void>;
      publishShared: () => Promise<Record<string, unknown>>;
      queryShared: () => Promise<Record<string, unknown>>;
      closeShared: () => Promise<void>;
      openIcebergShared: typeof openIcebergShared;
      openIcebergWithRetention: typeof openIcebergWithRetention;
      closeIcebergWithRetention: typeof closeIcebergWithRetention;
      destroyIcebergWithRetention: typeof destroyIcebergWithRetention;
      openCapacityShared: typeof openCapacityShared;
      appendCapacitySharedCommitted: typeof appendCapacitySharedCommitted;
      appendCapacitySharedOpen: typeof appendCapacitySharedOpen;
      compactCapacityShared: typeof compactCapacityShared;
      advanceCapacitySharedClock: typeof advanceCapacitySharedClock;
      commitCapacityShared: typeof commitCapacityShared;
      readCapacityShared: typeof readCapacityShared;
      capacityFilesShared: typeof capacityFilesShared;
      closeCapacityShared: typeof closeCapacityShared;
      destroyCapacityShared: typeof destroyCapacityShared;
      appendIcebergShared: () => void;
      commitIcebergShared: () => Promise<number>;
      alterIcebergShared: (partition: PartitionSpec) => Promise<number>;
      registerIcebergShared: (partition: PartitionSpec) => Promise<void>;
      readIcebergShared: () => Promise<number>;
      extendIcebergSharedSchema: typeof extendIcebergSharedSchema;
      extendIcebergSharedSchemaFurther: () => Promise<void>;
      reopenIcebergSharedBasic: () => Promise<string>;
      reopenIcebergSharedExtended: () => Promise<string>;
      reopenIcebergSharedExtendedWithPartition: () => Promise<string>;
      registerExtendedIcebergShared: () => Promise<void>;
      appendExtendedIcebergShared: () => void;
      readIcebergSharedNotes: () => Promise<string[]>;
      readIcebergSharedSummary: () => Promise<{
        readonly rows: ReturnType<typeof summarizedRowsOf>;
        readonly droppedRows: number;
      }>;
      readIcebergSharedPrototype: () => Promise<{
        readonly rows: ReturnType<typeof prototypeSummarizedRowsOf>;
        readonly droppedRows: number;
      }>;
      openIcebergUnregistered: (directory: string) => Promise<void>;
      publishExistingIcebergExtension: typeof publishExistingIcebergExtension;
      registerExtendedIcebergUnregisteredWithoutDefaults: () => Promise<string>;
      registerExtendedDayPartitionIcebergUnregisteredWithoutDefaults: () => Promise<string>;
      registerBasicIcebergUnregistered: () => Promise<string>;
      registerIncompatibleIcebergUnregistered: () => Promise<string>;
      registerIncompatibleDayPartitionIcebergUnregistered: () => Promise<string>;
      registerDayPartitionIcebergUnregistered: () => Promise<string>;
      registerPrototypeExtendedIcebergUnregisteredWithoutDefaults: () => Promise<string>;
      registerPrototypeExtendedIcebergUnregistered: () => Promise<void>;
      registerPrototypeNullableIcebergUnregistered: () => Promise<void>;
      appendPrototypeNullableIcebergUnregistered: () => void;
      appendPrototypeExtendedIcebergUnregistered: () => void;
      readPrototypeIcebergUnregistered: () => Promise<{
        readonly rows: ReturnType<typeof prototypeSummarizedRowsOf>;
        readonly droppedRows: number;
      }>;
      registerExtendedIcebergUnregistered: () => Promise<void>;
      appendExtendedIcebergUnregistered: () => void;
      commitIcebergUnregistered: () => Promise<number>;
      readIcebergUnregistered: () => Promise<{
        readonly rows: ReturnType<typeof summarizedRowsOf>;
        readonly droppedRows: number;
      }>;
      closeIcebergUnregistered: () => Promise<void>;
      openIcebergJsonShared: (directory: string) => Promise<void>;
      readJsonIcebergShared: () => Promise<readonly Readonly<Record<string, unknown>>[]>;
      closeIcebergJsonShared: () => Promise<void>;
      registerJsonMismatchIcebergUnregistered: () => Promise<string>;
      registerJsonIcebergUnregistered: () => Promise<string>;
      registerScalarJsonTableIcebergUnregistered: () => Promise<string>;
      registerJsonBasicTableIcebergUnregistered: () => Promise<string>;
      appendJsonIcebergUnregistered: (text: string) => Promise<void>;
      commitJsonIcebergUnregistered: () => Promise<number>;
      readJsonIcebergUnregistered: () => Promise<readonly Readonly<Record<string, unknown>>[]>;
      deleteIcebergShared: (maxId: number) => Promise<number>;
      compactIcebergShared: () => Promise<CompactionResult>;
      icebergSpecState: () => Promise<Record<string, unknown>>;
      closeIcebergShared: () => Promise<void>;
      partitionSwitchRoundTrip: (directory: string) => Promise<Record<string, unknown>>;
      multiPartitionCompact: (directory: string) => Promise<Record<string, unknown>>;
      encryptedMaintenance: typeof encryptedMaintenance;
      destroyWithUnknownCatalog: typeof destroyWithUnknownCatalog;
      encryptedCopyCatalogErrors: typeof encryptedCopyCatalogErrors;
      encryptedCopyFailure: typeof encryptedCopyFailure;
      schemaExtensionAfterCompact: (directory: string) => Promise<Record<string, unknown>>;
      schemaExtensionThenCompaction: (directory: string) => Promise<Record<string, unknown>>;
      compactionPublishFailure: (directory: string) => Promise<Record<string, unknown>>;
      compactionConcurrentAppendFailure: (directory: string) => Promise<Record<string, unknown>>;
      schemaExtensionReopenCompaction: (directory: string) => Promise<Record<string, unknown>>;
      registrationSync: (directory: string) => Promise<Record<string, unknown>>;
      schemaExtensionBeforeFlush: (directory: string) => Promise<Record<string, unknown>>;
      schemaExtensionBeforeFirstCommit: (directory: string) => Promise<Record<string, unknown>>;
      schemaExtensionRepeatedBeforeFirstCommit: (
        directory: string,
      ) => Promise<Record<string, unknown>>;
      schemaExtensionRestartBeforeFirstCommit: (
        directory: string,
      ) => Promise<Record<string, unknown>>;
      encryptedRestartBeforeFirstCommit: (directory: string) => Promise<Record<string, unknown>>;
      legacyPartitionColumnIdRestart: (directory: string) => Promise<Record<string, unknown>>;
      restartBeforeFirstCommitRejectsMismatch: (
        directory: string,
      ) => Promise<Record<string, unknown>>;
      partitionEvolutionBeforeFirstCommit: (directory: string) => Promise<Record<string, unknown>>;
      corruptUnpublishedSegment: (directory: string) => Promise<Record<string, unknown>>;
      schemaRewriteFailure: (directory: string) => Promise<Record<string, unknown>>;
      closeTwice: (directory: string) => Promise<Record<string, unknown>>;
      oldLineageExpiry: (directory: string) => Promise<Record<string, unknown>>;
      pushStateRetry: () => Promise<Record<string, unknown>>;
      icebergTerminate: (directory: string) => Promise<Record<string, unknown>>;
    };
  }
}

window.icebergExperiment = {
  runAll,
  openShared,
  appendShared,
  commitShared,
  publishShared,
  queryShared,
  closeShared,
  openIcebergShared,
  openIcebergWithRetention,
  closeIcebergWithRetention,
  destroyIcebergWithRetention,
  openCapacityShared,
  appendCapacitySharedCommitted,
  appendCapacitySharedOpen,
  compactCapacityShared,
  advanceCapacitySharedClock,
  commitCapacityShared,
  readCapacityShared,
  capacityFilesShared,
  closeCapacityShared,
  destroyCapacityShared,
  appendIcebergShared,
  commitIcebergShared,
  alterIcebergShared,
  registerIcebergShared,
  readIcebergShared,
  extendIcebergSharedSchema,
  extendIcebergSharedSchemaFurther,
  reopenIcebergSharedBasic,
  reopenIcebergSharedExtended,
  reopenIcebergSharedExtendedWithPartition,
  registerExtendedIcebergShared,
  appendExtendedIcebergShared,
  readIcebergSharedNotes,
  readIcebergSharedSummary,
  readIcebergSharedPrototype,
  openIcebergUnregistered,
  publishExistingIcebergExtension,
  registerExtendedIcebergUnregisteredWithoutDefaults,
  registerExtendedDayPartitionIcebergUnregisteredWithoutDefaults,
  registerBasicIcebergUnregistered,
  registerIncompatibleIcebergUnregistered,
  registerIncompatibleDayPartitionIcebergUnregistered,
  registerDayPartitionIcebergUnregistered,
  registerPrototypeExtendedIcebergUnregisteredWithoutDefaults,
  registerPrototypeExtendedIcebergUnregistered,
  registerPrototypeNullableIcebergUnregistered,
  appendPrototypeNullableIcebergUnregistered,
  appendPrototypeExtendedIcebergUnregistered,
  readPrototypeIcebergUnregistered,
  registerExtendedIcebergUnregistered,
  appendExtendedIcebergUnregistered,
  commitIcebergUnregistered,
  readIcebergUnregistered,
  closeIcebergUnregistered,
  openIcebergJsonShared,
  readJsonIcebergShared,
  closeIcebergJsonShared,
  registerJsonMismatchIcebergUnregistered,
  registerJsonIcebergUnregistered,
  registerScalarJsonTableIcebergUnregistered,
  registerJsonBasicTableIcebergUnregistered,
  appendJsonIcebergUnregistered,
  commitJsonIcebergUnregistered,
  readJsonIcebergUnregistered,
  deleteIcebergShared,
  compactIcebergShared,
  icebergSpecState,
  closeIcebergShared,
  partitionSwitchRoundTrip,
  multiPartitionCompact,
  encryptedMaintenance,
  destroyWithUnknownCatalog,
  encryptedCopyCatalogErrors,
  encryptedCopyFailure,
  schemaExtensionAfterCompact,
  schemaExtensionThenCompaction,
  compactionPublishFailure,
  compactionConcurrentAppendFailure,
  schemaExtensionReopenCompaction,
  registrationSync: registrationSyncScenario,
  schemaExtensionBeforeFlush: schemaExtensionBeforeFlushScenario,
  schemaExtensionBeforeFirstCommit: schemaExtensionBeforeFirstCommitScenario,
  schemaExtensionRepeatedBeforeFirstCommit: schemaExtensionRepeatedBeforeFirstCommitScenario,
  schemaExtensionRestartBeforeFirstCommit: schemaExtensionRestartBeforeFirstCommitScenario,
  encryptedRestartBeforeFirstCommit: encryptedRestartBeforeFirstCommitScenario,
  legacyPartitionColumnIdRestart: legacyPartitionColumnIdRestartScenario,
  restartBeforeFirstCommitRejectsMismatch: restartBeforeFirstCommitRejectsMismatchScenario,
  partitionEvolutionBeforeFirstCommit: partitionEvolutionBeforeFirstCommitScenario,
  corruptUnpublishedSegment: corruptUnpublishedSegmentScenario,
  schemaRewriteFailure: schemaRewriteFailureScenario,
  closeTwice: closeTwiceScenario,
  oldLineageExpiry: oldLineageExpiryScenario,
  pushStateRetry: pushStateRetryScenario,
  icebergTerminate: icebergTerminateScenario,
};

/** 値がオブジェクトかどうかを返す */
/** 配列の最後の要素を返す。配列でない場合や空の場合は undefined を返す */
function lastElementOf(value: unknown): unknown {
  if (!Array.isArray(value) || value.length === 0) {
    return undefined;
  }
  const element: unknown = Reflect.get(value, value.length - 1);
  return element;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

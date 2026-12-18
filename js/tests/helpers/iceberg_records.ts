// テストで使う、実際のエンジンが書いた Parquet から組み立てたカタログレコードと、
// metadata.json を読み取るための関数をまとめる。
//
// モックを使わず、エンジンに 2 つのパーティションへ書き込ませ、そのセグメントから
// エンジンの登録結果から本物のカタログレコードを組み立てる。削除スナップショットの
// テストは、このレコードだけを入力にする。

import { readFile } from "node:fs/promises";

import { assert } from "vite-plus/test";

import { EngineRunner } from "../../src/engine.ts";
import { toIcebergCatalogRecord } from "../../src/iceberg/catalog.ts";
import type { IcebergCatalogDataFile, CatalogRecord } from "../../src/iceberg/catalog.ts";
import { buildIcebergFromFields, resolvedSchemaOf } from "../../src/iceberg/export.ts";
import { fieldsOf } from "../../src/schema.ts";
import type { Schema } from "../../src/schema.ts";
import { MemoryStorage } from "../../src/storage/memory.ts";
import type { SegmentInfo, Snapshot } from "../../src/store.ts";
import type { EngineOptions, SegmentInfo as WasmSegmentInfo } from "../../src/wasm.ts";

/** テストで使うテーブルのスキーマ */
export const SCHEMA: Schema = { id: "int32", label: "string" };

/** テストで使うストアのディレクトリ名 */
export const DIRECTORY = "ake";

/** テストで使うテーブルの名前 */
export const TABLE = "events";

/** テーブルの時間 transform (hour) のウィンドウの幅 (ミリ秒) */
export const HOUR_MS = 3_600_000;

/** テストで使う 2 つのパーティションの行数 */
export const PARTITION_ROWS: readonly number[] = [2, 3];

/** エンジンの設定を作る。実時刻の起点は 0 に固定する */
function options(): EngineOptions {
  return {
    initialClock: { wallMs: 0, monotonicMs: 0 },
    rowGroupTargetBytes: 256 * 1024,
    rowGroupIntervalMs: 5000,
    segmentMaxBytes: 32 * 1024 * 1024,
    segmentIntervalMs: 300_000,
    maxPendingIoBytes: 16 * 1024 * 1024,
    compactionMinSegments: 0,
    compression: "zstd",
    statistics: true,
  };
}

/** ビルド済みの Wasm を読み込む */
async function loadWasm(): Promise<Uint8Array<ArrayBuffer>> {
  const bytes = await readFile(new URL("../../src/wasm/ake_wasm_bg.wasm", import.meta.url));
  return new Uint8Array(bytes);
}

/** 行の値を、テーブルのスキーマに合わせて作る */
function columnsOf(ids: readonly number[]) {
  return [
    { type: "int32" as const, values: Int32Array.from(ids) },
    { type: "string" as const, values: ids.map((id) => `row-${id}`) },
  ];
}

/** カタログの組み立てに使うエンジンを起動する。同じストレージを渡せば、確定済みのセグメントを復旧する */
export async function startTestEngine(storage: MemoryStorage): Promise<EngineRunner> {
  const { runner } = await EngineRunner.start(await loadWasm(), storage, options(), {
    onSegmentFailed: (path) => {
      assert.fail(`セグメントが破棄された: ${path}`);
    },
  });
  return runner;
}

/** 合成カラムの後で label を追加し、列順と ID が異なるスナップショットを作る */
export async function snapshotWithAddedColumn() {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  const schema = { id: "int32", label: "string?" } as const;
  try {
    runner.createTable(TABLE, fieldsOf({ id: "int32" }));
    runner.alterTable(TABLE, fieldsOf(schema));
    assert.equal(runner.append(TABLE, columnsOf([11]), 0), "ok");
    await runner.commit();
    const snapshot = snapshotOf(runner.segments(), storage);
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot,
      ...resolvedSchemaOf(fieldsOf(schema), runner.fieldIdsOf(TABLE)),
    });
    return {
      directory: DIRECTORY,
      table: TABLE,
      schema,
      snapshot: { ...snapshot, records: new Map([[TABLE, toIcebergCatalogRecord(built)]]) },
    };
  } finally {
    await runner.close();
  }
}

/** 2 つのパーティションに 1 ファイルずつ書いた、実際のカタログレコードを作る */
export async function buildTwoPartitionRecord(
  nextRowId = 0n,
  storePath?: string,
): Promise<CatalogRecord> {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  try {
    const fields = fieldsOf(SCHEMA);
    runner.createTable(TABLE, fields);
    // パーティション 0 に 2 行、パーティション 3600000 に 3 行を、別々のコミットで書く
    const [firstRows, secondRows] = PARTITION_ROWS;
    if (firstRows === undefined || secondRows === undefined) {
      assert.fail("パーティションごとの行数が足りない");
    }
    const first = Array.from({ length: firstRows }, (_, index) => index + 1);
    assert.equal(runner.append(TABLE, columnsOf(first), 0), "ok");
    await runner.commit();
    const second = Array.from({ length: secondRows }, (_, index) => firstRows + index + 1);
    assert.equal(runner.append(TABLE, columnsOf(second), HOUR_MS), "ok");
    await runner.commit();
    const written = runner.segments().filter((segment) => segment.table === TABLE);
    assert.equal(written.length, 2, "2 つのパーティションに 1 ファイルずつできる");
    const built = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      ...resolvedSchemaOf(fields, runner.fieldIdsOf(TABLE)),
      snapshot: snapshotOf(written, storage),
      version: 1,
      nextRowId,
      ...(storePath === undefined ? {} : { storePath }),
    });
    return toIcebergCatalogRecord(built);
  } finally {
    await runner.close();
  }
}

/** エンジンが確定したファイルだけを読めるメモリ上のスナップショットを作る */
export function snapshotOf(written: readonly WasmSegmentInfo[], storage: MemoryStorage): Snapshot {
  // ストアの snapshot() が返す形に合わせる。ID の作り方は src/store.ts と同じである
  const paths = new Map<SegmentInfo, string>();
  const segments: SegmentInfo[] = written.map((segment) => {
    const info: SegmentInfo = {
      id: `${segment.table}/${segment.partitionStartMs}/${segment.sequence}-${segment.lastSequence}`,
      path: segment.path,
      table: segment.table,
      partitionStartMs: segment.partitionStartMs,
      partitionIsTime: segment.partitionIsTime,
      partitionName: segment.path.split("/").at(-2) ?? "",
      partitionSpecId: segment.partitionSpecId,
      sequence: segment.sequence,
      lastSequence: segment.lastSequence,
      bytes: segment.bytes,
      rows: segment.rows,
    };
    paths.set(info, segment.path);
    return info;
  });
  return {
    segments,
    getFile: (segment) => {
      const path = paths.get(segment);
      const bytes = path === undefined ? undefined : storage.files.get(path);
      if (path === undefined || bytes === undefined) {
        return Promise.reject(new Error(`セグメントのファイルが無い: id=${segment.id}`));
      }
      return Promise.resolve(new File([new Uint8Array(bytes)], path));
    },
    close: () => {
      paths.clear();
      return Promise.resolve();
    },
  };
}

/** カタログレコードのデータファイルを、相対パスの昇順で返す */
export function dataFilesOf(record: CatalogRecord): readonly IcebergCatalogDataFile[] {
  return record.dataFiles.toSorted((left, right) =>
    left.relativePath < right.relativePath ? -1 : 1,
  );
}

/** 配列から指定した位置の要素を取り出す。範囲外ならテストを失敗させる */
export function at<Value>(items: readonly Value[], index: number): Value {
  const item = items.at(index);
  if (item === undefined) {
    assert.fail(`要素が無い: index=${index}`);
  }
  return item;
}

/** 値がオブジェクトかどうかを判定する */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** metadata.json のバイト列を読み、v3 のテーブルであることを確かめる */
export function readMetadata(bytes: Uint8Array): Record<string, unknown> {
  const parsed: unknown = JSON.parse(new TextDecoder().decode(bytes));
  if (!isRecord(parsed)) {
    assert.fail("metadata.json がオブジェクトではない");
  }
  assert.equal(parsed["format-version"], 3, "format-version は 3 である");
  return parsed;
}

/** カタログのデータファイルから、必須の数値を取り出す */
export function numberFieldOf(
  file: IcebergCatalogDataFile,
  key: "addedSnapshotId" | "dataSequenceNumber",
): number {
  const value = file[key];
  if (typeof value !== "number") {
    assert.fail(`数値ではない: key=${key}, relativePath=${file.relativePath}`);
  }
  return value;
}

/** カタログのデータファイルから、必須の文字列を取り出す */
export function firstRowIdOf(file: IcebergCatalogDataFile): string {
  const value = file.firstRowId;
  if (value === undefined) {
    assert.fail(`firstRowId が無い: relativePath=${file.relativePath}`);
  }
  return value;
}

/** オブジェクトのキーから、unknown の値を取り出す */
export function fieldOf(value: Record<string, unknown>, key: string): unknown {
  return value[key];
}

/** オブジェクトのキーから、数値の値を取り出す */
export function numberOf(value: Record<string, unknown>, key: string): number {
  const field = value[key];
  if (typeof field !== "number") {
    assert.fail(`数値ではない: key=${key}, actual=${String(field)}`);
  }
  return field;
}

/** オブジェクトのキーから、文字列の対応表を取り出す */
export function stringRecordOf(
  value: Record<string, unknown>,
  key: string,
): Record<string, string> {
  const field = value[key];
  if (typeof field !== "object" || field === null || Array.isArray(field)) {
    assert.fail(`オブジェクトではない: key=${key}`);
  }
  const result: Record<string, string> = {};
  for (const [name, item] of Object.entries(field)) {
    if (typeof item === "string") {
      result[name] = item;
    }
  }
  return result;
}

/** 値が配列であれば、要素を unknown として返す */
function unknownArrayOf(value: unknown): readonly unknown[] | undefined {
  if (!Array.isArray(value)) {
    return undefined;
  }
  const entries: readonly unknown[] = value;
  return entries;
}

/** metadata.json の配列から、各要素の snapshot-id を取り出す */
export function snapshotIdsOf(
  metadata: Record<string, unknown>,
  key: "snapshots" | "snapshot-log",
): readonly unknown[] {
  const entries = unknownArrayOf(metadata[key]);
  if (entries === undefined) {
    assert.fail(`配列ではない: key=${key}`);
  }
  return entries.map((entry) => (isRecord(entry) ? entry["snapshot-id"] : undefined));
}

/** metadata.json の snapshots の最後の要素を返す */
export function currentSnapshotOf(metadata: Record<string, unknown>): Record<string, unknown> {
  const entries = unknownArrayOf(metadata["snapshots"]);
  if (entries === undefined || entries.length === 0) {
    assert.fail("snapshots が空である");
  }
  const snapshot = entries.at(-1);
  if (!isRecord(snapshot)) {
    assert.fail("最後の snapshots がオブジェクトではない");
  }
  return snapshot;
}

/** 現在のスナップショットの summary を、文字列の対応表として取り出す */
export function currentSummaryOf(metadata: Record<string, unknown>): Record<string, string> {
  return stringRecordOf(currentSnapshotOf(metadata), "summary");
}

/** metadata.json の snapshots から、指定した位置の要素を取り出す */
export function snapshotAt(
  metadata: Record<string, unknown>,
  index: number,
): Record<string, unknown> {
  const entries = unknownArrayOf(metadata["snapshots"]);
  if (entries === undefined) {
    assert.fail("snapshots が配列ではない");
  }
  const entry = entries.at(index);
  if (!isRecord(entry)) {
    assert.fail(`snapshots の要素がオブジェクトではない: index=${index}`);
  }
  return entry;
}

/** 失敗として受け取った値から、エラーメッセージを取り出す */
export function errorMessageOf(error: unknown): string {
  if (!(error instanceof Error)) {
    assert.fail(`Error ではない: actual=${String(error)}`);
  }
  return error.message;
}

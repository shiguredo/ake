// engine モジュール (エンジンの実行部) の Property-Based Testing。
//
// 任意のスキーマ、行、設定、操作の順序を生成し、追加した行が Parquet ファイルから
// そのまま読み戻せることを確かめる。JavaScript の値を Wasm のメモリへ書き込む処理と、
// エンジンが生成する Parquet の両方を通して検証する。読み戻しには、このリポジトリとは
// 独立に実装された Parquet の Reader (hyparquet) を使う。
//
// ファイルの配置、起動時の復旧、エラーパスは engine.test.ts で確かめる。

import { readFile } from "node:fs/promises";

import { fc, test } from "@fast-check/vitest";
import { parquetReadObjects } from "hyparquet";
import { assert } from "vite-plus/test";

import { EngineRunner } from "../src/engine.ts";
import { RowBuffer, columnsFromBatch } from "../src/schema.ts";
import type { ColumnData, FieldDefinition } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import type { Compression, EngineOptions } from "../src/wasm.ts";
import {
  batchOf,
  cellOf,
  describeCell,
  fieldsArbitrary,
  isAscii,
  rowObjectOf,
  rowsArbitrary,
  sameCell,
} from "./helpers/rows.ts";
import type { Cell, GeneratedRow, RowsConstraints } from "./helpers/rows.ts";
import { decompressZstd } from "./helpers/zstd.ts";

/** 行を追加するテーブルの名前 */
const TABLE = "data";

/** 1 回の追加で生成する行数の上限 */
const MAX_ROWS = 20;

/** 1 ケースで生成する操作の数の上限 */
const MAX_STEPS = 12;

/** ローグループを出力する間隔 (ミリ秒)。時刻の経過による出力が起きるよう、短くしている */
const ROW_GROUP_INTERVAL_MS = 100;

/** セグメントをローテーションする間隔 (ミリ秒) */
const SEGMENT_INTERVAL_MS = 1000;

/** 1 ケースの実行時間の上限 (ミリ秒)。ケースごとにエンジンを起動するため、長めにしている */
const TIMEOUT_MS = 60_000;

/** 操作の重み (行の追加・コミット・時刻の経過) */
const STEP_WEIGHTS = { append: 5, commit: 2, tick: 2 };

/** エンジンに対する操作 */
type Step =
  | {
      readonly kind: "append";
      readonly rows: GeneratedRow[];
      /** カラム単位のバッチとして追加するかどうか。false の場合は行単位で追加する */
      readonly byBatch: boolean;
      /** NULL のない数値のカラムを、型付き配列で渡すかどうか */
      readonly preferTyped: boolean;
    }
  | { readonly kind: "commit" }
  | { readonly kind: "tick"; readonly elapsedMs: number };

/** 生成した 1 ケース分の入力 */
interface EngineCase {
  readonly fields: FieldDefinition[];
  readonly compression: Compression;
  readonly statistics: boolean;
  readonly rowGroupTargetBytes: number;
  readonly segmentMaxBytes: number;
  readonly steps: Step[];
}

/** 検証できた領域の計数。最後のテストで、どの領域にも到達していることを確かめる */
const reached = {
  /** Zstandard で圧縮したケース */
  zstdCases: 0,
  /** 圧縮しないケース */
  uncompressedCases: 0,
  /** 複数のセグメントに分かれたケース */
  multiSegmentCases: 0,
  /** 行を読み戻して突き合わせたケース */
  verifiedCases: 0,
  /** 読み戻した NULL */
  nulls: 0,
  /** ASCII の文字だけの文字列のカラムを持つ追加 */
  asciiStringAppends: 0,
  /** ASCII 以外の文字を含む文字列のカラムを持つ追加 */
  nonAsciiStringAppends: 0,
  /** 対になっていないサロゲートを含む文字列 */
  illFormedStrings: 0,
};

/** ビルド済みの Wasm。ケースごとに読み直さないよう、1 度だけ読み込む */
const wasm = readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));

/** 操作を生成する */
function stepArbitrary(
  fields: readonly FieldDefinition[],
  constraints: RowsConstraints,
): fc.Arbitrary<Step> {
  return fc.oneof(
    {
      weight: STEP_WEIGHTS.append,
      arbitrary: fc.record({
        kind: fc.constant("append" as const),
        rows: rowsArbitrary(fields, constraints),
        byBatch: fc.boolean(),
        preferTyped: fc.boolean(),
      }),
    },
    { weight: STEP_WEIGHTS.commit, arbitrary: fc.constant<Step>({ kind: "commit" }) },
    {
      weight: STEP_WEIGHTS.tick,
      arbitrary: fc.record({
        kind: fc.constant("tick" as const),
        // ローグループの出力とセグメントのローテーションの、両方の間隔をまたげる幅にする。
        // 0 も許し、単調時計が同じ値のままの通知も生成する (時計は非減少であり、増加を強制しない)
        elapsedMs: fc.integer({ min: 0, max: 600 }),
      }),
    },
  );
}

/**
 * 1 ケース分の入力を生成する
 *
 * ローグループとセグメントが細かく切り替わる設定と、まとまる設定の両方を試す。
 * 文字列を ASCII の文字だけにするかどうかと、NULL を生成するかどうかは、ケース単位で決める。
 * 文字列のカラムのすべての値が ASCII である場合と、そうでない場合とで、Wasm のメモリへの
 * 書き込み方が分かれるためである。
 */
const engineCaseArbitrary: fc.Arbitrary<EngineCase> = fc
  .tuple(fieldsArbitrary, fc.boolean(), fc.boolean())
  .chain(([fields, asciiOnly, allowNull]) =>
    fc.record({
      fields: fc.constant(fields),
      compression: fc.constantFrom<Compression>("zstd", "uncompressed"),
      statistics: fc.boolean(),
      rowGroupTargetBytes: fc.constantFrom(0, 1, 256, 256 * 1024),
      segmentMaxBytes: fc.constantFrom(1, 4096, 32 * 1024 * 1024),
      steps: fc.array(stepArbitrary(fields, { asciiOnly, allowNull, maxRows: MAX_ROWS }), {
        maxLength: MAX_STEPS,
      }),
    }),
  );

/** エンジンの設定を作る */
function optionsOf(engineCase: EngineCase): EngineOptions {
  return {
    // 実時刻の起点を固定し、テストが渡す単調時計は 0 から始める
    initialClock: { wallMs: 0, monotonicMs: 0 },
    rowGroupTargetBytes: engineCase.rowGroupTargetBytes,
    rowGroupIntervalMs: ROW_GROUP_INTERVAL_MS,
    segmentMaxBytes: engineCase.segmentMaxBytes,
    segmentIntervalMs: SEGMENT_INTERVAL_MS,
    maxPendingIoBytes: 16 * 1024 * 1024,
    compactionMinSegments: 0,
    compression: engineCase.compression,
    statistics: engineCase.statistics,
  };
}

/** 生成した行の並びを、エンジンへ渡すカラム単位のデータにする */
function columnsOf(
  fields: readonly FieldDefinition[],
  step: Extract<Step, { kind: "append" }>,
): ColumnData[] {
  if (step.byBatch) {
    return columnsFromBatch(fields, batchOf(fields, step.rows, step.preferTyped)).columns;
  }
  const buffer = new RowBuffer(fields);
  for (const row of step.rows) {
    buffer.append(rowObjectOf(fields, row));
  }
  return buffer.take();
}

/**
 * 追加した値が、保存された後に読み戻される値を求める
 *
 * 文字列は UTF-8 で保存するため、対になっていないサロゲートは U+FFFD に置き換わる。
 * それ以外の値は、追加した値のまま読み戻される。
 */
function storedCellOf(cell: Cell): Cell {
  return typeof cell === "string" ? cell.toWellFormed() : cell;
}

/** Reader が返した値を、突き合わせ用の値にする。NULL は undefined にする */
function readCellOf(field: FieldDefinition, value: unknown): Cell {
  if (value === null || value === undefined) {
    return undefined;
  }
  if (
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string" ||
    value instanceof Uint8Array
  ) {
    return value;
  }
  throw new TypeError(
    `Reader が想定していない値を返した: カラム ${field.name}、値の種類 ${typeof value}`,
  );
}

/** 確定済みのセグメントを Reader で読み、行ごとの値の並びにする */
async function readSegment(
  fields: readonly FieldDefinition[],
  bytes: Uint8Array,
): Promise<Cell[][]> {
  const rows: Record<string, unknown>[] = await parquetReadObjects({
    // Reader は ArrayBuffer を受け取るため、ファイルの内容をコピーして渡す
    file: new Uint8Array(bytes).buffer,
    compressors: {
      ZSTD: decompressZstd,
    },
    // 論理型のないバイト列を、文字列として解釈させない
    utf8: false,
    // timestamp はマイクロ秒の bigint のまま受け取り、桁を落とさずに突き合わせる
    parsers: {
      timestampFromMicroseconds: (micros) => micros,
      // date は日数の number のまま受け取り、生成した値と突き合わせる
      dateFromDays: (days) => days,
    },
  });
  return rows.map((row) => fields.map((field) => readCellOf(field, row[field.name])));
}

/** 追加した内容について、検証できた領域を数える */
function countAppend(
  fields: readonly FieldDefinition[],
  step: Extract<Step, { kind: "append" }>,
): void {
  for (const [index, field] of fields.entries()) {
    if (field.type === "string") {
      const strings = step.rows
        .map((row) => row[index])
        .map((generated) => (generated === undefined ? undefined : cellOf(generated)))
        .filter((value) => typeof value === "string");
      if (strings.some((value) => value !== "")) {
        if (strings.every((value) => isAscii(value))) {
          reached.asciiStringAppends += 1;
        } else {
          reached.nonAsciiStringAppends += 1;
        }
      }
      reached.illFormedStrings += strings.filter((value) => !value.isWellFormed()).length;
    }
  }
}

test.prop([engineCaseArbitrary])(
  "追加した行は、コミットした後の Parquet ファイルからそのまま読み戻せる",
  async (engineCase) => {
    const { fields, steps } = engineCase;
    const storage = new MemoryStorage();
    const { runner } = await EngineRunner.start(
      new Uint8Array(await wasm),
      storage,
      optionsOf(engineCase),
      {
        onSegmentFailed: (path) => {
          assert.fail(`セグメントが破棄された: ${path}`);
        },
      },
    );
    runner.createTable(TABLE, fields);

    const expected: Cell[][] = [];
    let nowMs = 0;
    for (const step of steps) {
      switch (step.kind) {
        case "append": {
          assert.equal(runner.append(TABLE, columnsOf(fields, step), nowMs), "ok");
          for (const row of step.rows) {
            expected.push(row.map((generated) => storedCellOf(cellOf(generated))));
          }
          countAppend(fields, step);
          break;
        }
        case "commit": {
          await runner.commit();
          break;
        }
        case "tick": {
          nowMs += step.elapsedMs;
          runner.tick(nowMs);
          await runner.pump();
          break;
        }
      }
    }
    await runner.commit();

    // コミットした後は、確定済みの名前を持つファイルだけが残る
    const paths = [...storage.files.keys()].toSorted();
    for (const path of paths) {
      assert.isTrue(path.endsWith(".parquet"), `書き込み途中のファイルが残っている: ${path}`);
    }
    // セグメントの一覧は、残っているファイルと一致し、行数の合計は追加した行数と一致する
    const segments = runner.segments();
    assert.deepEqual(
      segments.map((segment) => segment.path),
      paths,
    );
    const sealedRows = segments.reduce((sum, segment) => sum + (segment.rows ?? 0n), 0n);
    assert.equal(sealedRows, BigInt(expected.length));

    // セグメントを連番の順に読み、追加した順の行と突き合わせる
    const actual: Cell[][] = [];
    for (const path of paths) {
      const bytes = storage.files.get(path);
      assert.isDefined(bytes);
      actual.push(...(await readSegment(fields, bytes)));
    }
    assert.equal(actual.length, expected.length, "読み戻した行数が一致しない");
    for (const [rowIndex, row] of expected.entries()) {
      for (const [index, field] of fields.entries()) {
        const cell = actual[rowIndex]?.[index];
        assert.isTrue(
          sameCell(cell, row[index]),
          `${rowIndex} 行目のカラム ${field.name} (${field.type}) が一致しない: 期待値 ${describeCell(row[index])}、実際の値 ${describeCell(cell)}`,
        );
        reached.nulls += Number(cell === undefined);
      }
    }
    await runner.close();

    reached.verifiedCases += Number(expected.length > 0);
    reached.multiSegmentCases += Number(paths.length >= 2);
    reached.zstdCases += Number(engineCase.compression === "zstd");
    reached.uncompressedCases += Number(engineCase.compression === "uncompressed");
  },
  TIMEOUT_MS,
);

// 見逃す確率の見積もり (100 ケース):
// 10 回の実行で計測したところ、最も少ない領域 (ASCII の文字だけの文字列のカラムを持つ追加) でも
// 100 ケースあたり 14 回以上現れた。それ以外は、圧縮の有無がそれぞれ 46 ケース以上、複数の
// セグメントに分かれたケースが 26 ケース以上、対になっていないサロゲートを含む文字列が
// 18 個以上である。どの領域も、100 ケースで 1 度も現れない確率は無視できる
test("読み戻しの検証が、対象の領域に到達している", () => {
  for (const [name, count] of Object.entries(reached)) {
    assert.isAbove(count, 0, `${name} に一度も到達していない`);
  }
});

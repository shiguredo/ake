// schema モジュールの Property-Based Testing。
//
// 任意のスキーマと行を生成し、行単位の追加 (RowBuffer) とカラム単位の追加
// (columnsFromBatch) の結果から、追加した行をそのまま復元できることを確かめる。
// field ID の互換性は、カラムを末尾に追加する前後のスキーマで確かめる。
// エラーパスと境界値は schema.test.ts で確かめる。

import { fc, test } from "@fast-check/vitest";
import { assert } from "vite-plus/test";

import { RowBuffer, columnsFromBatch, compatibleFieldIds, fieldsOf } from "../src/schema.ts";
import type { ColumnData, FieldDefinition } from "../src/schema.ts";
import {
  batchOf,
  cellOf,
  cellsOf,
  describeCell,
  fieldsArbitrary,
  isAscii,
  rowObjectOf,
  rowsArbitrary,
  sameCell,
  schemaOf,
} from "./helpers/rows.ts";
import type { Cell, GeneratedRow } from "./helpers/rows.ts";

/** 1 ケースで生成する行数の上限 */
const MAX_ROWS = 30;

/** 生成した 1 ケース分の入力 */
interface TableCase {
  readonly fields: FieldDefinition[];
  readonly rows: GeneratedRow[];
  /** NULL のない数値のカラムを、型付き配列で渡すかどうか */
  readonly preferTyped: boolean;
}

/** 検証できた領域の計数。最後のテストで、どの領域にも到達していることを確かめる */
const reached = {
  /** 行が 1 つもないケース */
  emptyTables: 0,
  /** null と書いた NULL */
  nullLiterals: 0,
  /** undefined と書いた NULL */
  undefinedLiterals: 0,
  /** プロパティごと省略した NULL */
  omittedProperties: 0,
  /** NULL を許容するカラムを、型付き配列で渡したバッチ */
  typedNullableColumns: 0,
  /** ASCII 以外の文字を含む文字列 */
  nonAsciiStrings: 0,
};

const tableArbitrary: fc.Arbitrary<TableCase> = fc
  .tuple(fieldsArbitrary, fc.boolean())
  .chain(([fields, allowNull]) =>
    fc.record({
      fields: fc.constant(fields),
      rows: rowsArbitrary(fields, { asciiOnly: false, allowNull, maxRows: MAX_ROWS }),
      preferTyped: fc.boolean(),
    }),
  );

/** カラム単位のデータが、追加した行をそのまま表していることを確かめる */
function assertColumnsMatchRows(
  columns: readonly ColumnData[],
  fields: readonly FieldDefinition[],
  rows: readonly GeneratedRow[],
  source: string,
): void {
  assert.equal(columns.length, fields.length, `${source}: カラム数が一致しない`);
  for (const [index, field] of fields.entries()) {
    const column = columns[index];
    assert.isDefined(column, `${source}: カラム ${field.name} がない`);
    assert.equal(column.type, field.type, `${source}: カラム ${field.name} のデータ型が一致しない`);
    const actual = cellsOf(column);
    const expected = rows.map((row): Cell => {
      const generated = row[index];
      return generated === undefined ? undefined : cellOf(generated);
    });
    assert.equal(
      actual.length,
      expected.length,
      `${source}: カラム ${field.name} の行数が一致しない`,
    );
    for (const [rowIndex, cell] of expected.entries()) {
      assert.isTrue(
        sameCell(actual[rowIndex], cell),
        `${source}: カラム ${field.name} の ${rowIndex} 行目が一致しない: 期待値 ${describeCell(cell)}、実際の値 ${describeCell(actual[rowIndex])}`,
      );
    }
  }
}

/** 入力として渡した配列の中身を、別の値で上書きする */
function overwriteInputs(
  batch: Readonly<Record<string, unknown>>,
  rows: readonly GeneratedRow[],
): void {
  for (const values of Object.values(batch)) {
    if (
      values instanceof Int32Array ||
      values instanceof Float32Array ||
      values instanceof Float64Array
    ) {
      values.fill(1);
    } else if (values instanceof BigInt64Array) {
      values.fill(1n);
    }
  }
  for (const row of rows) {
    for (const generated of row) {
      if (generated.kind === "value" && generated.value instanceof Uint8Array) {
        generated.value.fill(1);
      }
    }
  }
}

/** 検証できた領域を数える */
function countReached(tableCase: TableCase, batch: Readonly<Record<string, unknown>>): void {
  const { fields, rows } = tableCase;
  if (rows.length === 0) {
    reached.emptyTables += 1;
  }
  for (const generated of rows.flat()) {
    if (generated.kind === "null") {
      reached.nullLiterals += Number(generated.style === "null");
      reached.undefinedLiterals += Number(generated.style === "undefined");
      reached.omittedProperties += Number(generated.style === "omitted");
    } else if (typeof generated.value === "string" && !isAscii(generated.value)) {
      reached.nonAsciiStrings += 1;
    }
  }
  for (const field of fields) {
    if (field.nullable && ArrayBuffer.isView(batch[field.name]) && rows.length > 0) {
      reached.typedNullableColumns += 1;
    }
  }
}

// 合成カラム、変更用、既存カラムの順に、重複しない ID を生成する。末尾追加用に上限まで余裕を残す。
const fieldIdsArbitrary = fc.uniqueArray(fc.integer({ min: 1, max: 1_000_000 }), {
  minLength: 3,
  maxLength: 12,
});

test.prop([fieldIdsArbitrary, fc.integer({ min: 1, max: 6 })])(
  "field ID の互換性は末尾追加の前後で対称であり、共通カラムの名前か ID の変更を許さない",
  (ids, addedCount) => {
    const [partitionColumnId, replacement, ...columnIds] = ids;
    assert.isDefined(partitionColumnId);
    assert.isDefined(replacement);
    const fields = columnIds.map((id, index) => ({ name: `column_${index}`, id }));
    const before = { fields, partitionColumnId };
    const maximum = Math.max(...ids);
    const added = Array.from({ length: addedCount }, (_, index) => ({
      name: `added_${index}`,
      id: maximum + index + 1,
    }));
    const after = { fields: [...fields, ...added], partitionColumnId };
    assert.isTrue(compatibleFieldIds(before, after));
    assert.isTrue(compatibleFieldIds(after, before));

    // 他の条件は変えず、合成カラムの ID または共通部分の 1 か所だけを変える。
    const changedPartition = { ...before, partitionColumnId: replacement };
    assert.isFalse(compatibleFieldIds(changedPartition, after));
    assert.isFalse(compatibleFieldIds(after, changedPartition));
    for (const [index, field] of fields.entries()) {
      for (const changed of [
        { ...field, name: "renamed" },
        { ...field, id: replacement },
      ]) {
        const incompatible = { ...before, fields: fields.with(index, changed) };
        assert.isFalse(compatibleFieldIds(incompatible, after));
        assert.isFalse(compatibleFieldIds(after, incompatible));
      }
    }
  },
);

test.prop([tableArbitrary])(
  "行単位とカラム単位のどちらで追加しても、追加した行をそのまま復元できる",
  (tableCase) => {
    const { fields, rows, preferTyped } = tableCase;

    // スキーマの表記は、キーを列挙した順のカラムの並びへ戻る
    assert.deepEqual(fieldsOf(schemaOf(fields)), fields);

    // 行単位の追加
    const buffer = new RowBuffer(fields);
    for (const row of rows) {
      buffer.append(rowObjectOf(fields, row));
    }
    assert.equal(buffer.rowCount, rows.length);

    // カラム単位の追加
    const batch = batchOf(fields, rows, preferTyped);
    const fromBatch = columnsFromBatch(fields, batch);
    assert.equal(fromBatch.rowCount, rows.length);
    countReached(tableCase, batch);

    // 期待値を控えてから入力を書き換え、追加した内容が影響を受けないことを確かめる
    const snapshot: GeneratedRow[] = structuredClone(rows);
    overwriteInputs(batch, rows);

    const fromRows = buffer.take();
    assert.equal(buffer.rowCount, 0, "取り出した後もバッファに行が残っている");
    assertColumnsMatchRows(fromRows, fields, snapshot, "行単位");
    assertColumnsMatchRows(fromBatch.columns, fields, snapshot, "カラム単位");

    // 行単位の追加では、NULL の行があるカラムにだけ有効フラグが付く。省略は全行有効を
    // 意味するため、NULL の行がないカラムでは省略されているはずである
    for (const [index, field] of fields.entries()) {
      const column = fromRows[index];
      assert.isDefined(column, `カラム ${field.name} がない`);
      const hasNull = snapshot.some((row) => row[index]?.kind !== "value");
      assert.equal(
        column.validity !== undefined,
        hasNull,
        `カラム ${field.name} の有効フラグの有無が、NULL の行があるかどうかと一致しない`,
      );
    }
  },
);

// 見逃す確率の見積もり (100 ケース):
// - 行が 1 つもないケース: 1/10 以上で生成する。見逃しは (9/10)^100 ≈ 3e-5 以下
// - NULL を許容するカラムを型付き配列で渡したバッチ: NULL を生成しないケース (1/2) で、
//   型付き配列を選び (1/2)、NULL を許容する数値のカラムがある場合に現れる。10 回の実行で
//   計測したところ、100 ケースあたり 14 個以上のカラムで現れた
// - それ以外は 100 ケースあたり 18 個以上の値で現れた
test("行単位とカラム単位の追加の検証が、対象の領域に到達している", () => {
  for (const [name, count] of Object.entries(reached)) {
    assert.isAbove(count, 0, `${name} に一度も到達していない`);
  }
});

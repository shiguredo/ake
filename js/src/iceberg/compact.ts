// コンパクション後のデータファイルへ、削除ベクターを引き継ぐ。
//
// エンジンは、まとめた入力を連番の昇順に連結して 1 つの出力にする。そのため、入力の
// 行位置に、それより前の入力の行数を足せば、出力の行位置になる。行を削除したまま
// Parquet を書き直すのではなく、出力に対する削除ベクターを作り直す。

import type { SegmentInfo } from "../store.ts";
import type { CatalogDeleteFile, CatalogRecord } from "./catalog.ts";
import { writeDeletionVectors } from "./delete.ts";
import { readRecordCountOf } from "./export.ts";
import { readDeletionPositions } from "./positions.ts";
import { isInputOf, isSamePartition } from "./segments.ts";

/** コンパクション後の削除ベクターを作る入力 */
export interface CompactionDeleteInput {
  /** 復旧したセグメントの Footer を読むための鍵 */
  readonly encryption?: CryptoKey | undefined;
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** 新しいカタログのバージョン */
  readonly version: number;
  /** コンパクション前のカタログ */
  readonly previous: CatalogRecord | undefined;
  /** コンパクションで作った出力 */
  readonly outputs: readonly SegmentInfo[];
  /** コンパクションで置き換えた入力 */
  readonly replaced: readonly SegmentInfo[];
}

/** 出力の行範囲に含まれる入力を、連番の昇順で返す */
function inputsOf(output: SegmentInfo, replaced: readonly SegmentInfo[]): SegmentInfo[] {
  const inRange = replaced.filter((input) => isInputOf(output, input));
  if (inRange.length > 0) {
    return inRange.toSorted((left, right) => (left.sequence < right.sequence ? -1 : 1));
  }
  // スキーマを変える書き直しでは、入力が 1 つのときに出力へ新しい連番を割り当てる。
  // 連番の範囲では対応できないため、同じパーティションの入力を対応させる
  return replaced
    .filter((input) => isSamePartition(output, input))
    .toSorted((left, right) => (left.sequence < right.sequence ? -1 : 1));
}

/** 入出力の行位置を対応させ、出力ごとの削除位置を返す */
async function mapDeletedPositions(
  directory: string,
  previous: CatalogRecord,
  outputs: readonly SegmentInfo[],
  replaced: readonly SegmentInfo[],
  encryption?: CryptoKey,
): Promise<Map<string, Set<string>>> {
  const deleted = await readDeletionPositions(directory, previous.deleteFiles ?? []);
  const counts = new Map(
    previous.dataFiles.map((file) => [file.relativePath, BigInt(file.recordCount)]),
  );
  const affected = new Map<string, Set<string>>();
  for (const output of outputs) {
    const inputs = inputsOf(output, replaced);
    if (inputs.length === 0) {
      throw new Error(`compaction input is missing: output=${output.path}`);
    }
    // 復旧したセグメントの行数はカタログから取る。記録がないときだけ Footer を読む。
    const inputCounts: bigint[] = [];
    for (const input of inputs) {
      inputCounts.push(
        input.rows ??
          counts.get(input.path) ??
          (await readRecordCountOf(directory, input, encryption)),
      );
    }
    const inputRows = inputCounts.reduce((total, rows) => total + rows, 0n);
    if (inputRows !== (output.rows ?? 0n)) {
      throw new Error(`compaction row count mismatch: output=${output.path}`);
    }
    let offset = 0n;
    const positions = new Set<string>();
    for (const [inputIndex, input] of inputs.entries()) {
      const rows = inputCounts[inputIndex] ?? 0n;
      const inputPath = input.path;
      const deletedPositions = [...(deleted.get(inputPath) ?? [])];
      for (const position of deletedPositions) {
        const index = BigInt(position);
        if (index < 0n || index >= rows) {
          throw new Error(`deletion vector position is out of range: path=${inputPath}`);
        }
        positions.add((offset + index).toString());
      }
      offset += rows;
    }
    if (positions.size > 0) {
      affected.set(output.path, positions);
    }
  }
  return affected;
}

/** コンパクションで置き換えた入力の削除ベクターを、出力向けに作り直す */
export async function buildCompactionDeletionVectors(
  input: CompactionDeleteInput,
): Promise<readonly CatalogDeleteFile[]> {
  if (input.previous === undefined || (input.previous.deleteFiles?.length ?? 0) === 0) {
    return [];
  }
  const affected = await mapDeletedPositions(
    input.directory,
    input.previous,
    input.outputs,
    input.replaced,
    input.encryption,
  );
  if (affected.size === 0) {
    return [];
  }
  const { deleteFiles } = await writeDeletionVectors({
    directory: input.directory,
    table: input.table,
    version: input.version,
    affected,
    dataFiles: input.outputs.map((output) => ({
      relativePath: output.path,
    })),
  });
  return deleteFiles;
}

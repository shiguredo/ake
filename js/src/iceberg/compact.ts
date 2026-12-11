// コンパクション後のデータファイルへ、削除ベクターを引き継ぐ。
//
// エンジンは、まとめた入力を連番の昇順に連結して 1 つの出力にする。そのため、入力の
// 行位置に、それより前の入力の行数を足せば、出力の行位置になる。行を削除したまま
// Parquet を書き直すのではなく、出力に対する削除ベクターを作り直す。

import type { SegmentInfo } from "../store.ts";
import type { IcebergCatalogDeleteFile, IcebergCatalogRecord } from "./catalog.ts";
import { writeDeletionVectors } from "./delete.ts";
import { segmentRelativePathOf } from "./export.ts";
import { readDeletionPositions } from "./positions.ts";

/** コンパクション後の削除ベクターを作る入力 */
export interface CompactionDeleteInput {
  /** ストアの OPFS 上のディレクトリ名 */
  readonly directory: string;
  /** テーブルの名前 */
  readonly table: string;
  /** 新しいカタログのバージョン */
  readonly version: number;
  /** コンパクション前のカタログ */
  readonly previous: IcebergCatalogRecord | undefined;
  /** コンパクションで作った出力 */
  readonly outputs: readonly SegmentInfo[];
  /** コンパクションで置き換えた入力 */
  readonly replaced: readonly SegmentInfo[];
}

/** 出力の行範囲に含まれる入力を、連番の昇順で返す */
function inputsOf(output: SegmentInfo, replaced: readonly SegmentInfo[]): SegmentInfo[] {
  return replaced
    .filter(
      (input) =>
        input.partitionMs === output.partitionMs &&
        input.partitionStartMs === output.partitionStartMs &&
        input.sequence >= output.sequence &&
        input.lastSequence <= output.lastSequence,
    )
    .toSorted((left, right) => (left.sequence < right.sequence ? -1 : 1));
}

/** 入出力の行位置を対応させ、出力ごとの削除位置を返す */
async function mapDeletedPositions(
  directory: string,
  previous: IcebergCatalogRecord,
  outputs: readonly SegmentInfo[],
  replaced: readonly SegmentInfo[],
): Promise<Map<string, Set<string>>> {
  const deleted = await readDeletionPositions(directory, previous.deleteFiles ?? []);
  const affected = new Map<string, Set<string>>();
  for (const output of outputs) {
    const inputs = inputsOf(output, replaced);
    if (inputs.length === 0) {
      throw new Error(`compaction input is missing: output=${segmentRelativePathOf(output)}`);
    }
    const inputRows = inputs.reduce((total, input) => total + (input.rows ?? 0n), 0n);
    if (inputRows !== (output.rows ?? 0n)) {
      throw new Error(`compaction row count mismatch: output=${segmentRelativePathOf(output)}`);
    }
    let offset = 0n;
    const positions = new Set<string>();
    for (const input of inputs) {
      const rows = input.rows ?? 0n;
      const inputPath = segmentRelativePathOf(input);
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
      affected.set(segmentRelativePathOf(output), positions);
    }
  }
  return affected;
}

/** コンパクションで置き換えた入力の削除ベクターを、出力向けに作り直す */
export async function buildCompactionDeletionVectors(
  input: CompactionDeleteInput,
): Promise<readonly IcebergCatalogDeleteFile[]> {
  if (input.previous === undefined || (input.previous.deleteFiles?.length ?? 0) === 0) {
    return [];
  }
  const affected = await mapDeletedPositions(
    input.directory,
    input.previous,
    input.outputs,
    input.replaced,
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
      relativePath: segmentRelativePathOf(output),
    })),
  });
  return deleteFiles;
}

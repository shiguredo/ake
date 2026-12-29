// 容量の上限を超えたときに落とす、データファイルの時間ウィンドウを選ぶ。
//
// カタログの現行版が参照するデータファイルと削除ベクターのサイズから、容量の上限を
// 超えているかを判定する。時間で期限切れになるファイルは、容量の判定の前に差し引く。

import type { PartitionDefinition } from "../schema.ts";
import type { CatalogDeleteFile, CatalogRecord, IcebergCatalogDataFile } from "./catalog.ts";
import { currentSnapshotTotalFilesSizeOfMetadata } from "./catalog_schema.ts";
import { isTimeExpired, oldestCapacityWindowOf, partitionWindowOf } from "./retention.ts";
import type { CapacityWindow, PartitionWindowResolver } from "./retention.ts";

/**
 * 期限切れや容量による削除で、カタログの版を組み直せるかどうかを返す
 *
 * 行リネージを持たない古いカタログのテーブルは、保守用のスナップショットを組み立てられない。
 * 削除ベクターの来歴が欠けている場合も同じである。コンパクションと同じく対象から外し、
 * ほかのテーブルの保守を止めない。根拠: docs/iceberg/row_lineage.md の「既存カタログとの
 * 互換性」節。この方針は将来変更される可能性がある
 */
export function canMaintainRecord(record: CatalogRecord): boolean {
  return (
    record.dataFiles.every(
      (file) =>
        file.firstRowId !== undefined &&
        file.addedSnapshotId !== undefined &&
        file.dataSequenceNumber !== undefined,
    ) &&
    !(record.deleteFiles ?? []).some(
      (file) => file.addedSnapshotId === undefined || file.dataSequenceNumber === undefined,
    )
  );
}

/** カタログのデータファイルのバイト数の合計を返す。要約が使えないときの予備である */
function dataBytesOf(record: CatalogRecord): bigint {
  let bytes = 0n;
  for (const file of record.dataFiles) {
    bytes += BigInt(file.sizeInBytes);
  }
  return bytes;
}

/** 時間で期限切れにするデータファイルのパスを集め、そのバイト数の合計を返す */
function collectTimeExpiredFiles(
  current: CatalogRecord,
  deadline: bigint,
  specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
  paths: Set<string>,
  windowOf: PartitionWindowResolver = partitionWindowOf,
): bigint {
  let bytes = 0n;
  for (const file of current.dataFiles) {
    if (isTimeExpired(file, specOf, deadline, current.table, windowOf)) {
      paths.add(file.relativePath);
      bytes += BigInt(file.sizeInBytes);
    }
  }
  return bytes;
}

/** 容量の判定で使う、Puffin ファイル 1 つ分の情報 */
interface PuffinReferences {
  readonly size: bigint;
  readonly references: Set<string>;
}

/** 時間で落とすデータファイルの分だけを除いた、残る Puffin の合計バイト数を返す */
function remainingPuffinBytesOf(
  puffins: ReadonlyMap<string, PuffinReferences>,
  timeExpiredPaths: ReadonlySet<string>,
): bigint {
  let bytes = 0n;
  for (const puffin of puffins.values()) {
    let remains = false;
    for (const path of puffin.references) {
      if (!timeExpiredPaths.has(path)) {
        remains = true;
        break;
      }
    }
    if (remains) {
      bytes += puffin.size;
    }
  }
  return bytes;
}

/** 容量の候補にできるテーブルの、現行版のデータファイルを返す */
function maintainableCapacityTables(
  currents: ReadonlyMap<string, CatalogRecord | undefined>,
): { table: string; files: readonly IcebergCatalogDataFile[] }[] {
  const tables: { table: string; files: readonly IcebergCatalogDataFile[] }[] = [];
  for (const [table, current] of currents) {
    if (current !== undefined && canMaintainRecord(current)) {
      tables.push({ table, files: current.dataFiles });
    }
  }
  return tables;
}

/** Puffin ファイルのサイズと、削除ベクターが参照するデータファイルを記録する */
function addPuffinReferences(
  puffins: Map<string, PuffinReferences>,
  file: CatalogDeleteFile,
): void {
  let puffin = puffins.get(file.puffinRelativePath);
  if (puffin === undefined) {
    puffin = { size: BigInt(file.puffinSizeInBytes), references: new Set() };
    puffins.set(file.puffinRelativePath, puffin);
  }
  puffin.references.add(file.referencedDataFile);
}

/**
 * 容量の上限を超えていれば、落とす最も古い完了済みの時間ウィンドウを選ぶ
 *
 * 時間による期限切れで落とすファイルも同時に集める。上限以下ならファイルを走査しない。
 */
export function selectCapacityWindow(
  currents: ReadonlyMap<string, CatalogRecord | undefined>,
  deadlines: ReadonlyMap<string, bigint>,
  specOf: (table: string, specId: number) => readonly PartitionDefinition[] | undefined,
  maxBytes: number | undefined,
  allowCapacity: boolean,
  logicalWallMs: bigint,
  windowOf: PartitionWindowResolver,
  excludedTables: ReadonlySet<string>,
): CapacityWindow<IcebergCatalogDataFile> | undefined {
  if (maxBytes === undefined || !allowCapacity) {
    return;
  }
  let dataBytes = 0n;
  // Puffin は複数の削除ベクターを 1 ファイルに持つため、パスごとに 1 回だけ数える。
  // 参照するデータファイルの集合も持ち、時間で落とす分だけで解放されるかを判定する
  const puffins = new Map<string, PuffinReferences>();
  for (const current of currents.values()) {
    if (current !== undefined) {
      // 現行版のデータファイルの合計は、スナップショットの summary から取る。古い記録や
      // 読めない記録だけ、ファイルを 1 件ずつ集計する
      dataBytes +=
        currentSnapshotTotalFilesSizeOfMetadata(current.metadataBytes) ?? dataBytesOf(current);
      for (const file of current.deleteFiles ?? []) {
        addPuffinReferences(puffins, file);
      }
    }
  }
  // 上限を超えていない場合は、時間で落とす分を差し引く前の時点で既に上限以下である。
  // データファイルを 1 件ずつ走査せずに、ここで容量の判定を終える
  let grossPuffinBytes = 0n;
  for (const puffin of puffins.values()) {
    grossPuffinBytes += puffin.size;
  }
  if (dataBytes + grossPuffinBytes <= BigInt(maxBytes)) {
    return;
  }
  // 時間で期限切れにするデータファイルを先に集める。容量の判定では、この分を差し引いた
  // 総量と、この分を除いた候補を使う。行リネージを持たないテーブルは実際には落とせない
  // ため、差し引く対象にしない
  const timeExpiredPaths = new Set<string>();
  let timeExpiredDataBytes = 0n;
  for (const [table, current] of currents) {
    const deadline = deadlines.get(table);
    if (current !== undefined && deadline !== undefined && canMaintainRecord(current)) {
      timeExpiredDataBytes += collectTimeExpiredFiles(
        current,
        deadline,
        (specId) => specOf(table, specId),
        timeExpiredPaths,
        windowOf,
      );
    }
  }
  const remainingDataBytes = dataBytes - timeExpiredDataBytes;
  const remainingPuffinBytes = remainingPuffinBytesOf(puffins, timeExpiredPaths);
  if (remainingDataBytes + remainingPuffinBytes > BigInt(maxBytes)) {
    // 行リネージを持たないテーブルは保守用のスナップショットを組み立てられないため、
    // 容量の候補から外す。候補に残すと、落とせないウィンドウで古い順の選択が止まる
    const tables = maintainableCapacityTables(currents).filter(
      ({ table }) => !excludedTables.has(table),
    );
    return oldestCapacityWindowOf(tables, specOf, logicalWallMs, timeExpiredPaths, windowOf);
  }
  return undefined;
}

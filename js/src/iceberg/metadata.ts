// Iceberg のテーブルメタデータ (metadata.json) を組み立てる。
//
// 根拠: Apache Iceberg Table Spec の "Table Metadata" 節。バージョン 3 のテーブルとして、
// 現在のスナップショットと、保持している過去のスナップショットの履歴を持つ。
// 仕様はバージョン付きだが、将来変更される可能性はある。

import type { ManifestDataFile } from "./manifest.ts";
import type { IcebergSchema } from "./schema.ts";

/** Iceberg のスナップショット 1 つ分の履歴 */
export interface SnapshotHistoryEntry {
  /** スナップショットの ID */
  readonly snapshotId: number;
  /** スナップショットの sequence number */
  readonly sequenceNumber: number;
  /** スナップショットを作った時刻 (エポックミリ秒) */
  readonly timestampMs: number;
  /** manifest list の場所 */
  readonly manifestListPath: string;
  /** このスナップショットの先頭の row ID。古い記録にはない */
  readonly firstRowId?: number;
  /** このスナップショットで割り当てた row ID の数の上限。古い記録にはない */
  readonly addedRows?: number;
  /** スナップショットの summary */
  readonly summary: Record<string, string>;
}

/** metadata.json の履歴 1 つ分 */
export interface MetadataLogEntry {
  /** メタデータを作った時刻 (エポックミリ秒) */
  readonly timestampMs: number;
  /** メタデータの場所 */
  readonly metadataPath: string;
}

/** Iceberg のパーティション 1 つ分の定義 */
export interface PartitionField {
  /** パーティションの元になるカラムの field ID */
  readonly sourceId: number;
  /** パーティション自体の field ID */
  readonly fieldId: number;
  /** パーティションの名前 */
  readonly name: string;
}

/** metadata.json を組み立てるときに渡す内容 */
export interface TableMetadataInput {
  /** テーブルの UUID */
  readonly tableUuid: string;
  /** テーブルの場所。Iceberg の location に書く */
  readonly location: string;
  /** テーブルのスキーマ */
  readonly schema: IcebergSchema;
  /** カラム名と field ID の対応表を JSON にしたもの */
  readonly nameMapping: string;
  /** スナップショットの ID */
  readonly snapshotId: number;
  /** スナップショットの sequence number */
  readonly sequenceNumber: number;
  /** このスナップショットの先頭の row ID */
  readonly firstRowId: bigint;
  /** このスナップショットで割り当てた row ID の数の上限 */
  readonly addedRows: bigint;
  /** このスナップショットの後の next-row-id */
  readonly nextRowId: bigint;
  /** スナップショットを作った時刻 (エポックミリ秒) */
  readonly timestampMs: number;
  /** manifest list の場所 */
  readonly manifestListPath: string;
  /** スナップショットに含まれるデータファイル */
  readonly files: readonly ManifestDataFile[];
  /** スナップショットに含まれる行数の合計 */
  readonly rowCount: bigint;
  /** このスナップショットで追加されたデータファイルの数 */
  readonly addedFileCount: number;
  /** このスナップショットで追加された行数の合計 */
  readonly addedRowCount: bigint;
  /** このスナップショットで追加されたデータファイルの合計バイト数 */
  readonly addedFileSize: bigint;
  /** このスナップショットの操作 */
  readonly operation: "append" | "replace";
  /** 置き換えで削除したデータファイルの数 */
  readonly deletedFileCount?: number;
  /** 置き換えで削除した行数の合計 */
  readonly deletedRowCount?: bigint;
  /** 置き換えで削除したデータファイルの合計バイト数 */
  readonly deletedFileSize?: bigint;
  /** identity partition の定義 */
  readonly partitionField: PartitionField;
  /** 保持している過去のスナップショットの履歴。古い順に並べる */
  readonly history?: readonly SnapshotHistoryEntry[];
  /** 過去の metadata.json の履歴。古い順に並べる */
  readonly metadataLog?: readonly MetadataLogEntry[];
}

/** 対応していない Iceberg の format version の metadata.json を読んだ */
export class UnsupportedIcebergFormatError extends Error {
  constructor(actual: unknown) {
    super(`unsupported iceberg format version: expected=3, actual=${String(actual)}`);
    this.name = "UnsupportedIcebergFormatError";
  }
}

/**
 * metadata.json の format version が 3 であることを確かめる
 *
 * Ake は Iceberg v3 のテーブルだけを書く。v2 以前のテーブルを v3 として解釈すると、
 * 存在しないフィールドを読んだり、意味の違う値を読んだりするため、読み込んだ時点で拒否する。
 */
export function assertIcebergFormatVersion(metadata: Record<string, unknown>): void {
  const version = metadata["format-version"];
  if (version !== 3) {
    throw new UnsupportedIcebergFormatError(version);
  }
}

/**
 * スナップショットの履歴を、重複を除いて指定した件数まで切り詰める
 *
 * 同じ snapshot-id が複数回現れた場合は、最初に現れたものだけを残す。履歴は古い順に
 * 並んでいるものとし、末尾の keep 件を返す。現在のスナップショットはこの履歴に含めず、
 * 呼び出し側が別に加える。
 */
export function trimSnapshotHistory(
  history: readonly SnapshotHistoryEntry[],
  keep: number,
): SnapshotHistoryEntry[] {
  const seen = new Set<number>();
  const unique: SnapshotHistoryEntry[] = [];
  for (const entry of history) {
    if (!seen.has(entry.snapshotId)) {
      seen.add(entry.snapshotId);
      unique.push(entry);
    }
  }
  if (keep <= 0) {
    return [];
  }
  return unique.slice(-keep);
}

/** metadata.json の値を作る */
export function buildTableMetadata(input: TableMetadataInput): Record<string, unknown> {
  const totalFilesSize = input.files.reduce((total, file) => total + file.sizeInBytes, 0n);
  const fileCount = String(input.files.length);

  // summary の値は、Iceberg の仕様ではすべて文字列である
  const summary: Record<string, string> = {
    operation: input.operation,
    "added-data-files": String(input.addedFileCount),
    "added-records": input.addedRowCount.toString(),
    "added-files-size": input.addedFileSize.toString(),
    ...(input.operation === "replace"
      ? {
          "deleted-data-files": String(input.deletedFileCount ?? 0),
          "deleted-records": (input.deletedRowCount ?? 0n).toString(),
          "removed-files-size": (input.deletedFileSize ?? 0n).toString(),
        }
      : {}),
    "total-data-files": fileCount,
    "total-records": input.rowCount.toString(),
    "total-files-size": totalFilesSize.toString(),
    "total-delete-files": "0",
    "total-position-deletes": "0",
    "total-equality-deletes": "0",
  };

  const history = input.history ?? [];
  const currentSnapshot = {
    "sequence-number": input.sequenceNumber,
    "snapshot-id": input.snapshotId,
    "timestamp-ms": input.timestampMs,
    "first-row-id": Number(input.firstRowId),
    "added-rows": Number(input.addedRows),
    summary,
    "manifest-list": input.manifestListPath,
    "schema-id": 0,
  };
  const currentSnapshotLog = {
    "timestamp-ms": input.timestampMs,
    "snapshot-id": input.snapshotId,
  };

  return {
    // Ake は Iceberg v3 のテーブルだけを書く
    "format-version": 3,
    "table-uuid": input.tableUuid,
    location: input.location,
    "last-sequence-number": input.sequenceNumber,
    "last-updated-ms": input.timestampMs,
    "last-column-id": input.schema.fields.length,
    "next-row-id": Number(input.nextRowId),
    schemas: [input.schema],
    "current-schema-id": 0,
    "partition-specs": [
      {
        "spec-id": 0,
        fields: [
          {
            "source-id": input.partitionField.sourceId,
            "field-id": input.partitionField.fieldId,
            name: input.partitionField.name,
            transform: "identity",
          },
        ],
      },
    ],
    "default-spec-id": 0,
    "last-partition-id": input.partitionField.fieldId,
    properties: {
      // 古いファイルには field ID が無い場合があるため、名前でも対応付ける
      "schema.name-mapping.default": input.nameMapping,
    },
    "current-snapshot-id": input.snapshotId,
    snapshots: [
      ...history.map((entry) => ({
        "sequence-number": entry.sequenceNumber,
        "snapshot-id": entry.snapshotId,
        "timestamp-ms": entry.timestampMs,
        "first-row-id": entry.firstRowId ?? 0,
        "added-rows": entry.addedRows ?? 0,
        summary: entry.summary,
        "manifest-list": entry.manifestListPath,
        "schema-id": 0,
      })),
      currentSnapshot,
    ],
    "snapshot-log": [
      ...history.map((entry) => ({
        "timestamp-ms": entry.timestampMs,
        "snapshot-id": entry.snapshotId,
      })),
      currentSnapshotLog,
    ],
    "metadata-log": (input.metadataLog ?? []).map((entry) => ({
      "timestamp-ms": entry.timestampMs,
      "metadata-file": entry.metadataPath,
    })),
    "sort-orders": [{ "order-id": 0, fields: [] }],
    "default-sort-order-id": 0,
    refs: {
      main: {
        "snapshot-id": input.snapshotId,
        type: "branch",
      },
    },
  };
}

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
  /** スナップショットを作った時刻 (エポックミリ秒) */
  readonly timestampMs: number;
  /** manifest list の場所 */
  readonly manifestListPath: string;
  /** スナップショットに含まれるデータファイル */
  readonly files: readonly ManifestDataFile[];
  /** スナップショットに含まれる行数の合計 */
  readonly rowCount: bigint;
  /** identity partition の定義 */
  readonly partitionField: PartitionField;
  /** 保持している過去のスナップショットの履歴。古い順に並べる */
  readonly history?: readonly SnapshotHistoryEntry[];
  /** 過去の metadata.json の履歴。古い順に並べる */
  readonly metadataLog?: readonly MetadataLogEntry[];
  /** Iceberg の format version。3 のみ対応する */
  readonly formatVersion?: 3;
}

/** metadata.json の値を作る */
export function buildTableMetadata(input: TableMetadataInput): Record<string, unknown> {
  const totalFilesSize = input.files.reduce((total, file) => total + file.sizeInBytes, 0n);
  const fileCount = String(input.files.length);

  // summary の値は、Iceberg の仕様ではすべて文字列である
  const summary: Record<string, string> = {
    operation: "append",
    "added-data-files": fileCount,
    "added-records": input.rowCount.toString(),
    "added-files-size": totalFilesSize.toString(),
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
    summary,
    "manifest-list": input.manifestListPath,
    "schema-id": 0,
  };
  const currentSnapshotLog = {
    "timestamp-ms": input.timestampMs,
    "snapshot-id": input.snapshotId,
  };

  return {
    "format-version": input.formatVersion ?? 3,
    "table-uuid": input.tableUuid,
    location: input.location,
    "last-sequence-number": input.sequenceNumber,
    "last-updated-ms": input.timestampMs,
    "last-column-id": input.schema.fields.length,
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
      // ake の Parquet には field ID がまだ無いため、名前で対応付ける
      "schema.name-mapping.default": input.nameMapping,
    },
    "current-snapshot-id": input.snapshotId,
    snapshots: [
      ...history.map((entry) => ({
        "sequence-number": entry.sequenceNumber,
        "snapshot-id": entry.snapshotId,
        "timestamp-ms": entry.timestampMs,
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

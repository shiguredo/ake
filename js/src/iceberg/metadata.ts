// Iceberg のテーブルメタデータ (metadata.json) を組み立てる。
//
// 根拠: Apache Iceberg Table Spec の "Table Metadata" 節。バージョン 2 のテーブルとして、
// スナップショットを 1 つだけ持つ。履歴は持たないため、ake の一覧から作り直せる。
// 仕様はバージョン付きだが、将来変更される可能性はある。

import type { ManifestDataFile } from "./manifest.ts";
import type { IcebergSchema } from "./schema.ts";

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
  /** Iceberg の format version。省略した場合は 2 にする */
  readonly formatVersion?: 2 | 3;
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

  return {
    "format-version": input.formatVersion ?? 2,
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
      {
        "sequence-number": input.sequenceNumber,
        "snapshot-id": input.snapshotId,
        "timestamp-ms": input.timestampMs,
        summary,
        "manifest-list": input.manifestListPath,
        "schema-id": 0,
      },
    ],
    "snapshot-log": [
      {
        "timestamp-ms": input.timestampMs,
        "snapshot-id": input.snapshotId,
      },
    ],
    "metadata-log": [],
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

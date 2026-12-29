// Iceberg を前提にしたストア。
//
// ake の通常の Store は OPFS にあるセグメントをそのまま見せる。このストアは、
// IndexedDB の Iceberg カタログを、公開済みデータの一覧として扱う。
//
// - 一定間隔または commit のたびに、エンジンが確定したセグメントを Iceberg の
//   データファイルとしてカタログへ公開する
// - snapshot は、カタログが参照しているデータファイルだけを返す
// - カタログを更新できなかった場合、そのデータは次に公開するまで snapshot に出てこない
// - コンパクションは、カタログが参照しているファイルだけで行い、終わった後に
//   カタログを新しいセグメントへ切り替える
// - スキーマを広げて公開するときは、まだ公開していないセグメントも新しいスキーマで
//   書き直してから公開する。古いスキーマの Parquet を新しいスキーマの metadata.json に
//   載せると、読み取りがカラムを見つけられずに失敗するためである
//
// すべての書き込みをこのクラス経由で行うこと。

// カタログ、削除、読み取り、保持を 1 か所で調停するため、依存が多くなる
// oxlint-disable import/max-dependencies

import { readParquetFooter } from "../api/parquet.ts";
import type {
  ParquetColumnType,
  ParquetFooter,
  ParquetVariantShreddedField,
} from "../api/parquet.ts";
import { importEncryptionKey } from "../encryption/aes_gcm.ts";
import { decryptParquet } from "../encryption/parquet.ts";
import { jsonColumnsOf, jsonShreddedKeysOf } from "../json.ts";
import type { JsonSchema, JsonTable } from "../json.ts";
import { acquireReadLock, acquireWriteLock, catalogLockName } from "../lock.ts";
import { fieldsExtend, jsonTableSchemaDefinitionOf, missingDefaultsOf } from "../messages.ts";
import type { MaintenanceClock } from "../messages.ts";
import {
  currentPartitionOf,
  isSamePartitionDefinition,
  isSingleTimePartition,
  normalizePartition,
  partitionHistoryOf,
  validatePartition,
} from "../partition.ts";
import type { PartitionHistory } from "../partition.ts";
import {
  IcebergRestCatalogClient,
  icebergRestCatalogBaseUri,
} from "../remote/iceberg_rest_catalog.ts";
import type { IcebergRestCatalogClientOptions } from "../remote/iceberg_rest_catalog.ts";
import {
  clearPushState,
  normalizePushStorageEndpoint,
  normalizePushStorePath,
  pushTable,
} from "../remote/push.ts";
import type { ConflictRetryOptions, PushTableResult } from "../remote/push.ts";
import { S3ObjectClient } from "../remote/s3.ts";
import type { S3ObjectClientOptions } from "../remote/s3.ts";
import {
  compatibleFieldIds,
  defaultsOf,
  fieldsOf,
  hasDefaultValue,
  isValidFieldId,
  mergeDefaults,
  PARTITION_COLUMN_NAME,
  validateName,
} from "../schema.ts";
import type {
  ColumnDefaults,
  ColumnType,
  FieldDefinition,
  PartitionDefinition,
  PartitionSpec,
  Schema,
  TableFieldIds,
} from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import { querySql } from "../sql/client.ts";
import type { QueryOptions, QueryResult } from "../sql/types.ts";
import {
  Store,
  isStorePartitionSpecMismatchError,
  isStoreSchemaMismatchError,
  isStoreTableKindMismatchError,
  isTimePartitionSegment,
  openConfiguredStore,
  registerStoreInternalOperations,
  storeInternalOperations,
} from "../store.ts";
import type { DroppedRows, SegmentInfo, Snapshot, StorageFailure, StoreOptions } from "../store.ts";
import type { CompactionResult, StartupExpiryCandidates } from "../wasm.ts";
import { IcebergCatalog, lastUpdatedMsOf, toIcebergCatalogRecord } from "./catalog.ts";
import type {
  CatalogDeleteFile,
  CatalogRecord,
  IcebergCatalogDataFile,
  RetiredCapacityWindow,
} from "./catalog.ts";
import {
  catalogFieldsOf,
  currentSnapshotTotalFilesSizeOfMetadata,
  deletedFilesOf,
  ensureShreddingMatches,
  expectedPartitionSpecs,
  fieldIdsOfMetadata,
  partitionHistoryOfMetadata,
  partitionSpecsOfMetadata,
  shreddingPropertiesOf,
  resolvedSchemaOfMetadata,
  tableKindOfMetadata,
  userFieldsOfMetadata,
} from "./catalog_schema.ts";
import type { RegisteredTable, TableKind } from "./catalog_schema.ts";
import { buildCompactionDeletionVectors } from "./compact.ts";
import { scanForDeletions, writeDeletionVectors } from "./delete.ts";
import { resolvedSchemaOf } from "./encode.ts";
import {
  PartitionSpecMismatchError,
  SchemaMismatchError,
  SnapshotAtNotFoundError,
  SnapshotOpenError,
  SnapshotVersionNotFoundError,
  TableKindMismatchError,
  UnpublishedSegmentsError,
} from "./errors.ts";
import {
  buildDeleteSnapshot,
  buildHistorySnapshot,
  buildIcebergFromFields,
  fieldsForJson,
  matchesIcebergSchema,
  readIcebergFile,
  registerEncryptedSnapshot,
} from "./export.ts";
import type { IcebergFieldDefinition } from "./export.ts";
import { validateFilter } from "./filter.ts";
import type { ReadFilter } from "./filter.ts";
import { destroyIcebergStorage, gcOrphanFiles } from "./gc.ts";
import { copyEncryptedStore } from "./migration.ts";
import { isDeletionVectorPath } from "./paths.ts";
import { readDeletionPositions } from "./positions.ts";
import {
  iterateJsonTableRows,
  iterateTableRows,
  readJsonTableRows,
  readTableRows,
} from "./read.ts";
import {
  capacityWindowKeyOf,
  ensureRetentionCovers,
  expiryCutoffOf,
  isTimeExpired,
  isWindowExpired,
  normalizeIcebergRetention,
  oldestCapacityWindowOf,
  partitionPreviousSnapshots,
  partitionSnapshotsByData,
  partitionWindowOf,
  snapshotAtTime,
  specPartitionEndOf,
  tableMaxAgeMsOf,
} from "./retention.ts";
import type {
  CapacityWindow,
  NormalizedRetentionOptions,
  PartitionFile,
  PartitionWindowResolver,
  RetentionOptions,
  SnapshotHistory,
  TableRetentionOptions,
} from "./retention.ts";
import { hasSamePartitionRange, isInputOf, rangesOverlap } from "./segments.ts";

/**
 * IcebergStore を開くときの設定
 *
 * `retention` は、受け付け時刻で区切ったパーティションの保持期間。期限切れの
 * データを含む版を公開対象から外し、参照がなくなったファイルを稼働中に回収する。
 *
 * `compaction` は、自動実行の有無、ファイル数の下限、目標サイズを決める。
 */
export interface IcebergStoreOptions extends Omit<StoreOptions, "retention"> {
  /**
   * Parquet の全カラムと Footer に使う AES-GCM 鍵 (32 バイト)。試験的な機能。
   *
   * 鍵は保存しない。安全な乱数で作り、開くたびに同じ鍵を渡す。既存の平文の Parquet に
   * 暗号化を後付けすることはできない。テーブル名、スキーマ、パーティション値、削除ベクター
   * などは暗号化しない。
   */
  readonly encryption?: Uint8Array;
  /**
   * データの保持期間
   *
   * 時間 transform のパーティションの終了時刻から `maxAgeMs` が経過したデータを、
   * 最新版から外し、そのデータを含む過去版も失効させる。既定は 30 日。
   * 明示した場合はテーブルごとの保持期間の上限になる。`maxBytes` はストア全体で保持する
   * データの合計サイズの上限であり、省略した場合は容量による削除をしない。容量の上限は
   * テーブルごとには指定できない。
   */
  readonly retention?: RetentionOptions;
  /**
   * 小さなデータファイルの統合。既定では 12 個以上で自動実行し、目標サイズは 64 MiB。
   */
  readonly compaction?: CompactionOptions;
  /**
   * Ake の内部設定の既定値を上書きします。通常は指定しないでください。
   *
   * 変更はサポート対象外で、変更後の動作や性能は保証しません。
   * 問題が起きた場合は、このオプションを外して再現するか確認してください。
   */
  readonly unsupportedOptions?: UnsupportedOptions;
}

/** ローカルのテーブルをリモートへ送信する設定 */
export interface StorePushOptions {
  /** ローカルのテーブル名 */
  readonly table: string;
  /** 書き込み先の名前空間 */
  readonly namespace: readonly string[];
  /** 書き込み先のテーブル名。ローカルの table と同じ名前を指定する */
  readonly remoteTable: string;
  /** 新規テーブルの保存先を組み立てるルート。省略した場合はカタログが保存先を決める */
  readonly storePath?: string;
  /** Iceberg REST Catalog の接続設定 */
  readonly catalog: IcebergRestCatalogClientOptions;
  /** アップロード先 S3 の接続設定 */
  readonly storage: S3ObjectClientOptions;
  /** カタログ競合時の再試行設定 */
  readonly conflictRetry?: ConflictRetryOptions;
}

/** 宛先の送信状態をリセットする設定 */
export interface StorePushStateOptions {
  /** ローカルのテーブル名 */
  readonly table: string;
  /** 書き込み先の名前空間 */
  readonly namespace: readonly string[];
  /** 書き込み先のテーブル名。ローカルの table と同じ名前を指定する */
  readonly remoteTable: string;
  /** 送信のときと同じ保存先のルート */
  readonly storePath?: string;
  /** 接続先を識別する値だけを使う。認証と通信は行わない */
  readonly catalog: Pick<IcebergRestCatalogClientOptions, "uri" | "warehouse">;
  /** 接続先を識別する値だけを使う。認証と通信は行わない */
  readonly storage: Pick<S3ObjectClientOptions, "endpoint" | "region">;
}

/** 過去版の保持を検証するための内部設定 */
interface SnapshotRetentionOptions {
  /** 最新版を含めて残す版の最小数。既定は 1 */
  readonly minCount?: number;
  /** 公開からこの期間内の版も残す (ミリ秒)。既定の 0 では件数だけで決める */
  readonly maxAgeMs?: number;
}

/** サポート対象外の内部設定。変更後の動作と性能は保証しない。 */
export interface UnsupportedOptions {
  /** 自動コミット、期限切れ処理、ファイル回収、自動コンパクションの共通周期 (ミリ秒)。既定は 5000。変更はサポート対象外 */
  readonly backgroundTaskIntervalMs?: number;
}

/** コンパクションの設定 */
export interface CompactionOptions {
  /** 自動コンパクションを行うか。既定は true。false にしても手動の compact() は使える */
  readonly automatic?: boolean;
  /**
   * 同じパーティションで自動的にまとめるファイル数の下限
   *
   * 2 以上 4,294,967,295 以下の整数。既定は 12。手動の compact() は常に 2 個からまとめる。
   */
  readonly minFileCount?: number;
  /**
   * コンパクション後のファイルサイズの目安 (バイト)
   *
   * 追記時のファイルサイズの上限にも使う。1 MiB 以上 128 MiB 以下の整数。既定は 64 MiB。
   */
  readonly targetFileSizeBytes?: number;
}

/**
 * IcebergStore の内部経路だけで使う設定
 *
 * 公開 API には出さない。E2E テストが、自動コミットを止めたり、過去に書いたデータを
 * 作ったりするためにだけ使う。配布エントリには含めない。
 */
export interface IcebergStoreInternalOptions {
  /** IndexedDB の Iceberg カタログの名前 */
  readonly catalogName?: string;
  /** テストで、保守を続けながら自動コミットだけを止めるために使う */
  readonly autoCommit?: boolean;
  /** 省略時は最新版だけを残す。false では期限切れのデータを含む版以外をすべて残す */
  readonly snapshotRetention?: SnapshotRetentionOptions | false;
  /**
   * テスト専用: エンジンを起動する実時刻をずらすミリ秒
   *
   * 過去に書いたデータを作るために、E2E テストだけが使う。ストアを起動するときにだけ
   * 効く。
   */
  readonly initialWallOffsetMs?: number;
  /**
   * テスト専用: メインスレッドに溜めた行をワーカーへ送る間隔のミリ秒
   *
   * 行が未送信のままスキーマを広げる経路を、実時間に依存せずに確かめるために E2E
   * テストだけが使う。間隔を既定より長くすると、スキーマを広げるまでの間に、まだ
   * ワーカーへ送っていない行を残すタイミングを作れる。省略した場合は、低レベル
   * Store の既定値になる。
   */
  readonly batchIntervalMs?: number;
  /**
   * テスト専用: エンジンのティック間隔のミリ秒
   *
   * エンジンの論理時計を進めずに、保守用の時計だけを進める競合を作るために E2E テストで
   * 使う。省略した場合は低レベル Store の既定値になる。
   */
  readonly tickIntervalMs?: number;
  /**
   * テスト専用: スキーマを書き換える直前に呼ぶフック
   *
   * 書き換えの対象を取る前にエンジンのティックを進め、開いているセグメントを確定させた
   * 状態を作るために E2E テストで使う。省略した場合は何もしない。
   */
  readonly beforeSchemaRewrite?: () => Promise<void>;
}

/** metadata.json の partition spec の 2 つが、フィールドの並びまで同じかどうかを返す */
function isSameMetadataPartitionSpec(
  left: readonly {
    readonly sourceId: number;
    readonly fieldId: number;
    readonly name: string;
    readonly transform: string;
  }[],
  right: readonly {
    readonly sourceId: number;
    readonly fieldId: number;
    readonly name: string;
    readonly transform: string;
  }[],
): boolean {
  // フィールドの数と並び順も spec の一部である。field ID と名前の対応が変わると、
  // 古いデータファイルのパーティションを誤って読む
  return (
    left.length === right.length &&
    left.every(
      (field, index) =>
        field.sourceId === right[index]?.sourceId &&
        field.fieldId === right[index]?.fieldId &&
        field.name === right[index]?.name &&
        field.transform === right[index]?.transform,
    )
  );
}

/** 2 つのカラム定義の並びが、名前・型・NULL の許容まで同じかどうかを返す */
function isSameFieldDefinitions(
  left: readonly FieldDefinition[],
  right: readonly FieldDefinition[],
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (field, index) =>
        field.name === right[index]?.name &&
        field.type === right[index]?.type &&
        field.nullable === right[index]?.nullable,
    )
  );
}

/**
 * 共有エンジンのスキーマが、要求したスキーマの先頭と一致しないかを返す
 *
 * カラムの数と名前だけを比較し、型、NULL の許容、field ID は後段のワーカーが照合する。
 */
function sharedSchemaDiffersFromRequest(
  shared: TableFieldIds,
  fields: readonly FieldDefinition[],
): boolean {
  return (
    shared.fields.length > fields.length ||
    shared.fields.some((field, index) => fields[index]?.name !== field.name)
  );
}

/**
 * 現在のカラム定義に対して、登録しようとしているスキーマがどう違うかを返す
 *
 * 同じなら `same`、末尾へのカラムの追加なら `extend`、それ以外の変更は `mismatch`
 * である。追加するカラムが NULL を許容しない場合は、既存の行を埋める既定値が要る。
 */
function schemaChangeAgainst(
  current: readonly FieldDefinition[],
  fields: readonly FieldDefinition[],
  defaults: ColumnDefaults,
): "same" | "extend" | "mismatch" {
  if (isSameFieldDefinitions(current, fields)) {
    return "same";
  }
  if (!fieldsExtend(current, fields)) {
    return "mismatch";
  }
  // 追加するカラムに既定値が必要かどうかの判定は、ワーカーや低レベル API と同じ
  // `missingDefaultsOf` に任せ、既定値の有無の判定を 1 箇所にまとめる
  return missingDefaultsOf(current, fields, (name) => hasDefaultValue(defaults, name)).length === 0
    ? "extend"
    : "mismatch";
}

/**
 * 低レベル Store が共有しているエンジンの登録と合わないとして返したエラーを、
 * 高レベル API のエラーに変換する
 *
 * スキーマの不一致、partition spec の不一致、テーブル種別の不一致は、呼び出し側が
 * 判別できるようそれぞれ別のクラスにする。それ以外のエラーはそのまま伝える。
 */
function registrationErrorOf(name: string, error: unknown): never {
  if (isStoreSchemaMismatchError(error)) {
    throw new SchemaMismatchError(name);
  }
  if (isStorePartitionSpecMismatchError(error)) {
    throw new PartitionSpecMismatchError(name);
  }
  if (isStoreTableKindMismatchError(error)) {
    throw new TableKindMismatchError(name);
  }
  throw error;
}

/** 既存テーブルの ID を復元できない場合は、新規テーブルとして登録しない */
function catalogFieldIds(name: string, record: CatalogRecord): TableFieldIds {
  const ids = fieldIdsOfMetadata(record.metadataBytes);
  if (ids === undefined) {
    throw new SchemaMismatchError(name);
  }
  return ids;
}

// Apache Iceberg Table Spec v3 の "Reserved Field IDs" 節で行リネージ用に予約された ID。
// 将来の仕様変更時には、Rust 側の行リネージ列の定義と合わせて見直す。
const ROW_ID_FIELD_ID = 2_147_483_540;
const LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2_147_483_539;

/** Parquet の Footer から読み取った、ユーザーカラム 1 つ分の field ID と定義 */
interface ParquetColumnField {
  readonly name: string;
  readonly id: number;
  readonly type: ParquetColumnType;
  readonly nullable: boolean;
  readonly shredding: readonly ParquetVariantShreddedField[] | undefined;
}

/** Parquet の Footer から読み取った、ユーザーカラムとパーティション用カラムの情報 */
interface ParquetColumnFields {
  readonly fields: readonly ParquetColumnField[];
  readonly partitionColumnId: number;
}

/**
 * Parquet の Footer から、そのファイルに書かれたカラムの field ID と定義を読み取る
 *
 * 行リネージの予約カラムはテーブルのスキーマに含まれないため取り除く。field ID の
 * 欠けたファイル、パーティション用カラムの無いファイル、ID や名前が重複するファイルからは
 * 正しい対応を復元できないため undefined を返す。推測で ID を補わない。
 */
function parquetColumnFieldsOf(footer: ParquetFooter): ParquetColumnFields | undefined {
  let partitionColumnId: number | undefined;
  const fields: ParquetColumnField[] = [];
  for (const column of footer.columns) {
    // 行リネージの予約カラムは、コンパクションの出力にだけ加わる
    const lineage =
      (column.name === "_row_id" && column.fieldId === ROW_ID_FIELD_ID) ||
      (column.name === "_last_updated_sequence_number" &&
        column.fieldId === LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID);
    if (!lineage) {
      if (column.fieldId === undefined || !isValidFieldId(column.fieldId)) {
        return undefined;
      }
      if (column.name === PARTITION_COLUMN_NAME) {
        // 同じ合成カラムが 2 つあるファイルは、どちらの ID を使うか決められない
        if (partitionColumnId !== undefined) {
          return undefined;
        }
        partitionColumnId = column.fieldId;
      } else {
        fields.push({
          name: column.name,
          id: column.fieldId,
          type: column.type,
          nullable: column.nullable,
          shredding: column.shredding,
        });
      }
    }
  }
  if (partitionColumnId === undefined) {
    return undefined;
  }
  // field ID とカラム名は、Iceberg のスキーマと Parquet のスキーマのどちらでも一意である
  const usedIds = new Set<number>([partitionColumnId]);
  const usedNames = new Set<string>();
  for (const field of fields) {
    if (usedIds.has(field.id) || usedNames.has(field.name)) {
      return undefined;
    }
    usedIds.add(field.id);
    usedNames.add(field.name);
  }
  return { fields, partitionColumnId };
}

/**
 * JSON テーブルの schema から、payload の VARIANT に書かれる Shredding の定義を作る
 *
 * Parquet の Footer に記録された定義と、キー、型、並びを照合するために使う。キーは
 * schema.shredded の順に並び、型は対応する型付きカラムの型になる。jsonShreddedKeysOf が
 * キーと型の対応を検証済みである。
 */
function jsonShreddingOf(schema: JsonSchema): readonly ParquetVariantShreddedField[] {
  const columns = jsonColumnsOf(schema);
  return jsonShreddedKeysOf(schema, columns).map((key) => {
    const column = columns.find((candidate) => candidate.key === key);
    if (column === undefined) {
      throw new RangeError(`invalid shredded key: key has no typed column, key=${key}`);
    }
    const { type } = column;
    if (type === "boolean" || type === "int64" || type === "float64" || type === "string") {
      return { name: key, type };
    }
    throw new RangeError(`invalid shredded key: timestamp columns cannot be shredded, key=${key}`);
  });
}

/** VARIANT の Shredding の定義が、キー、型、並びまで一致するかを返す */
function shreddingMatches(
  actual: readonly ParquetVariantShreddedField[],
  expected: readonly ParquetVariantShreddedField[],
): boolean {
  return (
    actual.length === expected.length &&
    actual.every(
      (shredded, index) =>
        shredded.name === expected[index]?.name && shredded.type === expected[index]?.type,
    )
  );
}

/** 復旧したカラムが、登録しようとしているスキーマのカラムと一致するかを返す */
function recoveredFieldMatches(
  field: ParquetColumnField,
  target: IcebergFieldDefinition | undefined,
  expectedShredding: readonly ParquetVariantShreddedField[] | undefined,
): boolean {
  if (
    target === undefined ||
    field.name !== target.name ||
    field.type !== target.type ||
    field.nullable !== target.nullable
  ) {
    return false;
  }
  if (target.type !== "variant") {
    return true;
  }
  return shreddingMatches(field.shredding ?? [], expectedShredding ?? []);
}

/**
 * Parquet の Footer から、そのファイルに書かれたカラムの field ID を読み取る
 *
 * 復旧したセグメントから登録に使う ID を復元するために使う。
 */
export function parquetFieldIdsOf(footer: ParquetFooter): TableFieldIds | undefined {
  const parsed = parquetColumnFieldsOf(footer);
  if (parsed === undefined) {
    return undefined;
  }
  return {
    fields: parsed.fields.map(({ name, id }) => ({ name, id })),
    partitionColumnId: parsed.partitionColumnId,
  };
}

/**
 * 復旧した複数のセグメントの field ID から、テーブルの登録に使う一組を選ぶ
 *
 * 初回の公開の前にスキーマを広げていると、セグメントごとにカラムの数が違う。最も
 * ユーザーカラムの多いセグメントの並びを基準にし、ほかのセグメントのユーザーカラムが
 * その先頭部分と名前も ID も一致すること、パーティション用カラムの ID がすべて同じ
 * ことを確かめる。一致しない場合は undefined を返し、ID を推測で補わない。
 */
export function recoveredFieldIdsOf(
  recovered: readonly TableFieldIds[],
): TableFieldIds | undefined {
  let longest: TableFieldIds | undefined;
  for (const ids of recovered) {
    if (longest === undefined || ids.fields.length > longest.fields.length) {
      longest = ids;
    }
  }
  if (longest === undefined) {
    return undefined;
  }
  for (const ids of recovered) {
    if (ids.partitionColumnId !== longest.partitionColumnId) {
      return undefined;
    }
    const matchesPrefix = ids.fields.every((field, index) => {
      const expected = longest.fields[index];
      return expected !== undefined && expected.name === field.name && expected.id === field.id;
    });
    if (!matchesPrefix) {
      return undefined;
    }
  }
  return { fields: longest.fields, partitionColumnId: longest.partitionColumnId };
}

/** 初回の公開前にカラムが増えた場合も、Parquet に書いた ID をそのまま使う */
function registeredSchemaOf(registered: RegisteredTable) {
  const fields =
    registered.kind === "scalar" ? fieldsOf(registered.schema) : fieldsForJson(registered.schema);
  return resolvedSchemaOf(fields, registered.fieldIds);
}

/** カラム定義の並びから、テーブルのスキーマを組み立てる */
function schemaOfFieldDefinitions(fields: readonly FieldDefinition[]): Schema {
  // 代入では __proto__ が継承したセッターに渡り、対応するカラムだけが失われる。
  // カタログの並びどおり、すべてのカラムを自身のプロパティとして作る。
  return Object.fromEntries<ColumnType>(
    fields.map(({ name, nullable, type }) => [name, nullable ? `${type}?` : type]),
  );
}

/**
 * before と after の両方のセグメントを取得できる関数を作る
 *
 * 一覧の getFile は、その一覧から得たセグメントのオブジェクトだけを受け付ける。カタログの
 * 新しい版には before のセグメントと after のセグメントが混ざるため、セグメントの ID から
 * 元の一覧を引き直して渡す。
 */
function combinedGetFile(
  before: Snapshot,
  after: Snapshot,
): (segment: SegmentInfo) => Promise<File> {
  const afterById = new Map(after.segments.map((segment) => [segment.id, segment]));
  const beforeById = new Map(before.segments.map((segment) => [segment.id, segment]));
  return (segment: SegmentInfo): Promise<File> => {
    const fromAfter = afterById.get(segment.id);
    if (fromAfter !== undefined) {
      return after.getFile(fromAfter);
    }
    const fromBefore = beforeById.get(segment.id);
    if (fromBefore !== undefined) {
      return before.getFile(fromBefore);
    }
    throw new Error(`unknown segment: id=${JSON.stringify(segment.id)}`);
  };
}

/** ディレクトリから既定のカタログ名を作る */
function defaultCatalogName(directory: string): string {
  return `ake-${directory}`;
}

/** 1 MiB */
const MEBIBYTE = 1024 * 1024;

/** コンパクション後のファイルサイズの既定値 (バイト) */
const DEFAULT_COMPACTION_TARGET_BYTES = 64 * MEBIBYTE;

/** コンパクション後のファイルサイズの下限 (バイト) */
const MIN_COMPACTION_TARGET_BYTES = MEBIBYTE;

/** コンパクション後のファイルサイズの上限 (バイト) */
const MAX_COMPACTION_TARGET_BYTES = 128 * MEBIBYTE;

/** バックグラウンド処理の周期の既定値 (ミリ秒) */
const DEFAULT_BACKGROUND_TASK_INTERVAL_MS = 5000;

/** 自動コンパクションを始めるファイル数の既定値 */
const DEFAULT_AUTO_COMPACTION_MIN_FILE_COUNT = 12;

/** ファイルをまとめるには、手動でも自動でも少なくとも 2 つ必要になる */
const COMPACTION_MIN_FILE_COUNT = 2;

/** 型検査を通さずに使う場合も、指定を無視して既定値で動かないようにする */
function validateOptions(name: string, options: object, keys: readonly string[]): void {
  if (typeof options !== "object" || options === null || Array.isArray(options)) {
    throw new TypeError(`${name} must be an object`);
  }
  for (const key of Object.keys(options)) {
    if (!keys.includes(key)) {
      throw new TypeError(`unknown option: ${name}.${key}`);
    }
  }
}

/**
 * 送信と状態のリセットで共有する対象の指定
 *
 * @internal 状態キーの生成を単体テストから確かめるために公開する
 */
export interface PushTargetOptions {
  readonly table: string;
  readonly namespace: readonly string[];
  readonly remoteTable: string;
  readonly storePath?: string;
  readonly catalog: { readonly uri: string; readonly warehouse?: string };
  readonly storage: { readonly endpoint: string; readonly region: string };
}

/**
 * push の対象を検証し、状態のキーに使う接続先の指定と保存先をまとめる
 *
 * @internal 状態キーの生成を単体テストから確かめるために公開する
 */
export function pushTargetOf(
  method: string,
  options: PushTargetOptions,
): {
  readonly table: string;
  readonly namespace: readonly string[];
  readonly storePath?: string;
  readonly stateScope: string;
} {
  if (typeof options.table !== "string" || options.table === "") {
    throw new TypeError(`${method}.table must be a non-empty string`);
  }
  if (
    !Array.isArray(options.namespace) ||
    options.namespace.length === 0 ||
    options.namespace.some((part) => typeof part !== "string" || part === "")
  ) {
    throw new TypeError(`${method}.namespace must be a non-empty array of non-empty strings`);
  }
  if (typeof options.remoteTable !== "string" || options.remoteTable === "") {
    throw new TypeError(`${method}.remoteTable must be a non-empty string`);
  }
  if (options.remoteTable !== options.table) {
    throw new TypeError(
      `${method}.remoteTable must match ${method}.table: expected=${options.table}, actual=${options.remoteTable}`,
    );
  }
  if (
    typeof options.catalog !== "object" ||
    options.catalog === null ||
    Array.isArray(options.catalog)
  ) {
    throw new TypeError(`${method}.catalog must be an object`);
  }
  if (typeof options.catalog.uri !== "string" || options.catalog.uri === "") {
    throw new TypeError(`${method}.catalog.uri must be a non-empty string`);
  }
  if (options.catalog.warehouse !== undefined && typeof options.catalog.warehouse !== "string") {
    throw new TypeError(`${method}.catalog.warehouse must be a string`);
  }
  if (
    typeof options.storage !== "object" ||
    options.storage === null ||
    Array.isArray(options.storage)
  ) {
    throw new TypeError(`${method}.storage must be an object`);
  }
  if (typeof options.storage.endpoint !== "string" || options.storage.endpoint === "") {
    throw new TypeError(`${method}.storage.endpoint must be a non-empty string`);
  }
  if (typeof options.storage.region !== "string" || options.storage.region === "") {
    throw new TypeError(`${method}.storage.region must be a non-empty string`);
  }
  const storePath = normalizePushStorePath(options.storePath, method);
  const catalogBase = icebergRestCatalogBaseUri(options.catalog.uri);
  const storageBase = normalizePushStorageEndpoint(options.storage.endpoint);
  const warehouse = options.catalog.warehouse ?? "";
  const normalizedScope = JSON.stringify([
    catalogBase,
    warehouse,
    storageBase,
    options.storage.region,
  ]);
  return {
    table: options.table,
    namespace: options.namespace,
    ...(storePath === undefined ? {} : { storePath }),
    stateScope: normalizedScope,
  };
}

/** データの保持期間とは別に、通常はテーブルごとに最新版だけを残す */
export function normalizeSnapshotRetention(
  retention: SnapshotRetentionOptions | false = {},
): Required<SnapshotRetentionOptions> | false {
  if (retention === false) {
    return false;
  }
  const { minCount = 1, maxAgeMs = 0 } = retention;
  if (!Number.isSafeInteger(minCount) || minCount < 1) {
    throw new RangeError(
      `invalid snapshotRetention.minCount: expected a positive safe integer, actual=${minCount}`,
    );
  }
  if (!Number.isSafeInteger(maxAgeMs) || maxAgeMs < 0) {
    throw new RangeError(
      `invalid snapshotRetention.maxAgeMs: expected a non-negative safe integer, actual=${maxAgeMs}`,
    );
  }
  return { minCount, maxAgeMs };
}

/** サポート対象外の設定でも、タイマーに渡す値の範囲は検証する */
export function normalizeUnsupportedOptions(
  options: UnsupportedOptions = {},
): Required<UnsupportedOptions> {
  validateOptions("unsupportedOptions", options, ["backgroundTaskIntervalMs"]);
  const { backgroundTaskIntervalMs = DEFAULT_BACKGROUND_TASK_INTERVAL_MS } = options;
  // setInterval の遅延は符号付き 32 bit である
  if (
    !Number.isInteger(backgroundTaskIntervalMs) ||
    backgroundTaskIntervalMs < 1 ||
    backgroundTaskIntervalMs > 2_147_483_647
  ) {
    throw new RangeError(
      "unsupportedOptions.backgroundTaskIntervalMs must be an integer between 1 and 2147483647",
    );
  }
  return { backgroundTaskIntervalMs };
}

/** 自動実行の条件と、手動と自動で共通の目標サイズを検証する */
function normalizeCompaction(compaction: CompactionOptions = {}): Required<CompactionOptions> {
  validateOptions("compaction", compaction, ["automatic", "minFileCount", "targetFileSizeBytes"]);
  const {
    automatic = true,
    minFileCount = DEFAULT_AUTO_COMPACTION_MIN_FILE_COUNT,
    targetFileSizeBytes = DEFAULT_COMPACTION_TARGET_BYTES,
  } = compaction;
  if (typeof automatic !== "boolean") {
    throw new TypeError("compaction.automatic must be a boolean");
  }
  // Wasm に渡すファイル数は符号なし 32 bit である
  if (
    !Number.isInteger(minFileCount) ||
    minFileCount < COMPACTION_MIN_FILE_COUNT ||
    minFileCount > 4_294_967_295
  ) {
    throw new RangeError(
      `invalid compaction.minFileCount: expected an integer between ${COMPACTION_MIN_FILE_COUNT} and 4294967295, actual=${minFileCount}`,
    );
  }
  if (
    !Number.isSafeInteger(targetFileSizeBytes) ||
    targetFileSizeBytes < MIN_COMPACTION_TARGET_BYTES ||
    targetFileSizeBytes > MAX_COMPACTION_TARGET_BYTES
  ) {
    throw new RangeError(
      `compaction.targetFileSizeBytes must be between ${MIN_COMPACTION_TARGET_BYTES} and ${MAX_COMPACTION_TARGET_BYTES}`,
    );
  }
  return { automatic, minFileCount, targetFileSizeBytes };
}

/**
 * この実行環境で開いている、カタログの読み取りロックの数
 *
 * ロックの名前ごとに数える。Web Locks は、同じエージェントからの要求でも、先に
 * 保持しているロックの解放を待つ。同じタブで snapshot を開いたまま commit すると、
 * 自分が保持している共有ロックを待ち続けるため、排他ロックを取る前にここで確かめる。
 */
const openCatalogReadLocks = new Map<string, number>();

/** このタブで開いている IcebergStore のカタログ名 */
const openCatalogNames = new Set<string>();

/**
 * カタログの読み取りロックを取得する
 *
 * 取得した共有ロックの数を数え、解放する関数を返す。
 */
async function acquireCatalogReadLock(name: string): Promise<() => Promise<void>> {
  const release = await acquireReadLock(name);
  openCatalogReadLocks.set(name, (openCatalogReadLocks.get(name) ?? 0) + 1);
  let released = false;
  return async () => {
    if (!released) {
      released = true;
      const count = (openCatalogReadLocks.get(name) ?? 1) - 1;
      if (count <= 0) {
        openCatalogReadLocks.delete(name);
      } else {
        openCatalogReadLocks.set(name, count);
      }
    }
    await release();
  };
}

/** この実行環境で、指定したカタログの読み取りロックを保持しているかどうか */
function hasOpenCatalogReadLock(name: string): boolean {
  return (openCatalogReadLocks.get(name) ?? 0) > 0;
}

/** Iceberg のカタログとデータファイルを、同じ時点で見せるスナップショット */
export interface CatalogSnapshot extends Snapshot {
  /** テーブル名ごとのカタログレコード */
  readonly records: ReadonlyMap<string, CatalogRecord>;
  /**
   * 削除ベクターの Puffin ファイルを取得する
   *
   * カタログレコードの `deleteFiles` の要素をそのまま渡す。DuckDB などの仮想ファイル
   * システムへ登録する場合に使う。登録先の名前には `puffinPath` を使う。
   */
  readonly getDeleteFile: (file: CatalogDeleteFile) => Promise<File>;
}

/** 新しい版と、そのメタデータを組み立てた時点の過去版の保持判定 */
interface CatalogPublication extends SnapshotHistory<CatalogRecord> {
  readonly record: CatalogRecord;
}

/** カタログのデータファイルが削除の対象かを判定する関数 */
type ExpiredFilePredicate = (file: PartitionFile) => boolean;

/** カタログのレコードが参照する削除ベクターのパスを返す */
function deletionVectorPathsOf(record: CatalogRecord | undefined): string[] {
  return (record?.deleteFiles ?? []).map((file) => file.puffinRelativePath);
}

/** 10 進の非負整数文字列を bigint にする。不正な場合は undefined を返す */
function parseNonNegativeBigInt(value: string): bigint | undefined {
  if (!/^[0-9]+$/u.test(value)) {
    return undefined;
  }
  return BigInt(value);
}

/** 削除ベクターの検証に使う、データファイル 1 つ分の行数 */
export interface DeletionVectorDataFile {
  readonly relativePath: string;
  readonly rows: bigint | undefined;
}

/**
 * 削除ベクターの参照先と範囲を確かめる
 *
 * 参照するデータファイルが現在の版のデータファイルに存在すること、cardinality が
 * 参照先の行数を超えないこと、offset と size が Puffin ファイル内に収まることを
 * 確かめる。JS 側で明らかな不整合を拒否し、壊れた削除ベクターを Iceberg のカタログへ
 * 公開しない。Rust 側の検証とは独立に、カタログへ渡す前の値を検査する。
 */
export function validateDeletionVectors(
  table: string,
  deleteFiles: readonly CatalogDeleteFile[],
  dataFiles: readonly DeletionVectorDataFile[],
): void {
  if (deleteFiles.length === 0) {
    return;
  }
  const rowsByPath = new Map<string, bigint>();
  for (const file of dataFiles) {
    if (file.rows !== undefined) {
      rowsByPath.set(file.relativePath, file.rows);
    }
  }
  for (const file of deleteFiles) {
    const rows = rowsByPath.get(file.referencedDataFile);
    if (rows === undefined) {
      throw new Error(
        `deletion vector references an unknown data file: table=${table}, dataFile=${file.referencedDataFile}, puffin=${file.puffinRelativePath}`,
      );
    }
    const cardinality = parseNonNegativeBigInt(file.cardinality);
    if (cardinality === undefined) {
      throw new Error(
        `invalid deletion vector cardinality: table=${table}, puffin=${file.puffinRelativePath}, actual=${JSON.stringify(file.cardinality)}`,
      );
    }
    if (cardinality > rows) {
      throw new Error(
        `deletion vector cardinality exceeds the data file rows: table=${table}, dataFile=${file.referencedDataFile}, expected<=${rows}, actual=${cardinality}`,
      );
    }
    const contentOffset = parseNonNegativeBigInt(file.contentOffset);
    const contentSize = parseNonNegativeBigInt(file.contentSizeInBytes);
    const puffinSize = parseNonNegativeBigInt(file.puffinSizeInBytes);
    if (contentOffset === undefined || contentSize === undefined || puffinSize === undefined) {
      throw new Error(
        `invalid deletion vector range: table=${table}, puffin=${file.puffinRelativePath}, offset=${JSON.stringify(file.contentOffset)}, size=${JSON.stringify(file.contentSizeInBytes)}, puffinSize=${JSON.stringify(file.puffinSizeInBytes)}`,
      );
    }
    if (contentOffset + contentSize > puffinSize) {
      throw new Error(
        `deletion vector range exceeds the puffin file: table=${table}, puffin=${file.puffinRelativePath}, offset=${contentOffset}, size=${contentSize}, puffinSize=${puffinSize}`,
      );
    }
  }
}

/**
 * 削除ベクターの検証に使う、データファイルの行数を集める
 *
 * カタログの記録にある行数を先に取り、新しい出力のセグメントが持つ行数で上書きする。
 * どちらにも無いファイルは検証できないため、含めない。
 */
function deletionVectorDataFilesOf(
  segments: readonly SegmentInfo[],
  catalogFiles: readonly IcebergCatalogDataFile[] | undefined,
): DeletionVectorDataFile[] {
  const rowsByPath = new Map<string, bigint>();
  for (const file of catalogFiles ?? []) {
    const rows = parseNonNegativeBigInt(file.recordCount);
    if (rows !== undefined) {
      rowsByPath.set(file.relativePath, rows);
    }
  }
  for (const segment of segments) {
    if (segment.rows !== undefined) {
      rowsByPath.set(segment.path, segment.rows);
    }
  }
  return [...rowsByPath].map(([relativePath, rows]) => ({ relativePath, rows }));
}

/** カタログのレコードが参照する相対パスの集合を返す */
function pathsOf(record: CatalogRecord | undefined): Set<string> {
  const paths = new Set<string>();
  if (record !== undefined) {
    for (const file of record.dataFiles) {
      paths.add(file.relativePath);
    }
    if (record.deleteManifestPath !== undefined) {
      paths.add(record.deleteManifestPath);
    }
    for (const path of Object.keys(record.manifestBytesByPath ?? {})) {
      paths.add(path);
    }
    for (const file of record.deleteFiles ?? []) {
      paths.add(file.puffinRelativePath);
    }
  }
  return paths;
}

/** カタログが参照するデータファイルの相対パスを返す */
function dataPathsOf(record: CatalogRecord | undefined): Set<string> {
  const paths = new Set<string>();
  for (const file of record?.dataFiles ?? []) {
    paths.add(file.relativePath);
  }
  return paths;
}

/**
 * 期限切れや容量による削除で、カタログの版を組み直せるかどうかを返す
 *
 * 行リネージを持たない古いカタログのテーブルは、保守用のスナップショットを組み立てられない。
 * 削除ベクターの来歴が欠けている場合も同じである。コンパクションと同じく対象から外し、
 * ほかのテーブルの保守を止めない。根拠: docs/iceberg/row_lineage.md の「既存カタログとの
 * 互換性」節。この方針は将来変更される可能性がある
 */
function canMaintainRecord(record: CatalogRecord): boolean {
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

/** 容量で落としたウィンドウを判定する集合または対応表 */
type RetiredCapacityWindowLookup = ReadonlySet<string> | ReadonlyMap<string, RetiredCapacityWindow>;

/**
 * 容量で落としたウィンドウを、完了済みのものと、時計が戻って再び追記できるものに分ける
 *
 * 起動済みのワーカーに別のタブが合流する場合、起動時刻ではなく経過時間を加えた時計で
 * 判定する。同じワーカーの時計は戻らないため、未確定のセグメントに必要な記録は残る。
 */
export function partitionRetiredCapacityWindows(
  windows: readonly RetiredCapacityWindow[],
  histories: ReadonlyMap<string, PartitionHistory>,
  clock: MaintenanceClock,
): { readonly completed: RetiredCapacityWindow[]; readonly reopened: Set<string> } {
  const now = BigInt(clock.wallMs) + BigInt(clock.elapsedMs);
  const completed: RetiredCapacityWindow[] = [];
  const reopened = new Set<string>();
  for (const window of windows) {
    const spec = histories.get(window.table)?.specs[window.specId];
    const end = spec === undefined ? undefined : specPartitionEndOf(spec, BigInt(window.startMs));
    // 記録を残せば新しい行を消し、解除すれば古い行を再公開するおそれがある。
    if (end === undefined) {
      throw new PartitionSpecMismatchError(window.table);
    }
    if (end <= now) {
      completed.push(window);
    } else {
      reopened.add(capacityWindowKeyOf(window));
    }
  }
  return { completed, reopened };
}

/** 未公開セグメントのスキーマ書き換えで使うパスと集合 */
interface UnpublishedRewritePaths {
  readonly retained: ReadonlySet<string>;
  readonly currentData: ReadonlySet<string>;
  readonly rewritten: Set<string>;
  readonly output: Set<string>;
  readonly preRetired: Set<string>;
  readonly retired: ReadonlySet<string>;
}

/** 容量で落としたウィンドウに属するエンジンのセグメントかを返す */
export function isRetiredCapacitySegment(
  segment: SegmentInfo,
  retiredCapacityWindows: RetiredCapacityWindowLookup,
): boolean {
  if (!isTimePartitionSegment(segment)) {
    return false;
  }
  return retiredCapacityWindows.has(
    capacityWindowKeyOf({
      table: segment.table,
      specId: segment.partitionSpecId,
      startMs: segment.partitionStartMs,
    }),
  );
}

/** 通常の保守と再起動時の復旧で、確定済みの一覧から外すセグメントを選ぶ */
export function expiredSegmentPathsOf(
  segments: readonly SegmentInfo[],
  histories: ReadonlyMap<string, PartitionHistory | undefined>,
  deadlines: ReadonlyMap<string, bigint>,
  capacityWindows: RetiredCapacityWindowLookup,
  windowOf: PartitionWindowResolver = partitionWindowOf,
): Set<string> {
  const paths = new Set<string>();
  for (const segment of segments) {
    const deadline = isTimePartitionSegment(segment) ? deadlines.get(segment.table) : undefined;
    const retired = capacityWindows.size > 0 && isRetiredCapacitySegment(segment, capacityWindows);
    if (deadline !== undefined || retired) {
      // 公開済みのファイルと同じ規則で、書き込み時の spec とパスの各フィールドを照合する。
      const window = windowOf(
        {
          relativePath: segment.path,
          partitionSpecId: segment.partitionSpecId,
          partitionStartMs: segment.partitionStartMs,
        },
        (specId) => histories.get(segment.table)?.specs[specId],
        segment.table,
      );
      // 対象のパスを確定できないまま容量削除の記録だけを解除すると、次の commit で
      // 古い行を再公開しかねない。削除待ちへの登録と記録の解除をどちらも中止する。
      if (retired && window === undefined) {
        throw new PartitionSpecMismatchError(segment.table);
      }
      if (retired || isWindowExpired(window, deadline)) {
        paths.add(segment.path);
      }
    }
  }
  return paths;
}

/**
 * 未公開のセグメントとして扱うかを返す
 *
 * カタログのどの版も参照せず、容量で落としたウィンドウと削除待ちのファイルに含まれず、
 * 現在の版のファイルと範囲が重ならないセグメントだけを対象にする。
 */
export function isUnpublishedSegment(
  segment: SegmentInfo,
  options: {
    readonly tables: ReadonlySet<string>;
    readonly retainedPaths: ReadonlySet<string>;
    readonly supersededPaths: ReadonlySet<string>;
    readonly retiredCapacityWindows: RetiredCapacityWindowLookup;
    readonly retiredFiles: ReadonlySet<string>;
    readonly currentSegments?: readonly SegmentInfo[];
  },
): boolean {
  return (
    options.tables.has(segment.table) &&
    !options.retainedPaths.has(segment.path) &&
    !options.supersededPaths.has(segment.path) &&
    !isRetiredCapacitySegment(segment, options.retiredCapacityWindows) &&
    !options.retiredFiles.has(segment.path) &&
    !(options.currentSegments ?? []).some((current) => rangesOverlap(current, segment))
  );
}

/**
 * 別のタブがコンパクション中で、確定済みの一覧を変更できなかったかを返す
 *
 * Wasm から届くエラーは `Error` に変換されるため、メッセージで判別する。
 */
function isCompactionInProgress(error: unknown): boolean {
  return error instanceof Error && error.message.includes("compaction is in progress");
}

/**
 * 公開できなかった書き換えの出力を、確定済みの一覧から外して削除待ちに載せる
 *
 * 一覧から外すだけでは、再起動の復旧で完全なファイルとして拾い直され、次のコミットで
 * 追記ファイルとして公開されて行が二重になる。別のタブがコンパクション中で一覧を
 * 外せない場合も、削除待ちには載せて次の保守で回収できるようにする。
 */
async function retireFailedRewriteOutputs(
  catalog: IcebergCatalog,
  store: Store,
  paths: readonly string[],
): Promise<void> {
  if (paths.length === 0) {
    return;
  }
  try {
    await store.removeSealed(paths);
  } catch (error) {
    // 一覧を外せなくても、公開は失敗しているため削除待ちには載せる
    if (!isCompactionInProgress(error)) {
      throw error;
    }
  }
  await catalog.publishMaintenance([], new Map(), new Set(paths));
}

/**
 * コンパクションの書き換えが確定させた出力セグメントだけを返す
 *
 * 書き換えの前後の一覧の差分で求めると、書き換えの間に別のタブの追記やエンジンの
 * tick で確定したセグメントも出力に含まれる。それらを出力と誤認すると、公開に
 * 失敗したときに退役させて行を失う。書き換えが返した出力パスに一致するものだけを
 * 選ぶ。
 */
function compactionOutputsOf(
  segments: readonly SegmentInfo[],
  outputPath: string | undefined,
): readonly SegmentInfo[] {
  if (outputPath === undefined) {
    return [];
  }
  return segments.filter((segment) => segment.path === outputPath);
}

/** バックグラウンド処理で使う、既定値を補った設定 */
interface BackgroundTaskSettings extends Required<UnsupportedOptions> {
  readonly autoCommit: boolean;
  readonly autoCompaction: boolean;
  readonly autoCompactionMinFileCount: number;
}

/** 非公開の生成処理を、モジュール内の試験用入口から呼ぶ */
let openIcebergStoreWithOptions: (
  options: IcebergStoreOptions,
  internal: IcebergStoreInternalOptions,
) => Promise<IcebergStore>;

/** 過去版の検証に使う操作。公開ストアには最新版の読み取りだけを置く */
interface SnapshotHistoryReader {
  readonly versions: (table: string) => Promise<readonly number[]>;
  readonly atVersion: (version: number) => Promise<CatalogSnapshot>;
  readonly atTime: (timestampMs: number) => Promise<CatalogSnapshot>;
}

let readSnapshotHistory: (store: IcebergStore) => SnapshotHistoryReader;

/** 過去版の読み取りと対応する例外は、この内部モジュールからのみ提供する */
export function snapshotHistoryOf(store: IcebergStore): SnapshotHistoryReader {
  return readSnapshotHistory(store);
}

export { SnapshotAtNotFoundError, SnapshotVersionNotFoundError } from "./errors.ts";

/**
 * 内部経路だけで使う IcebergStore の生成
 *
 * 公開 API には出さない。E2E テストが、公開の設定にない値を渡すためにだけ使う。
 * 配布エントリには含めない。
 */
export function openIcebergStoreInternal(
  options: IcebergStoreOptions,
  internal: IcebergStoreInternalOptions = {},
): Promise<IcebergStore> {
  return openIcebergStoreWithOptions(options, internal);
}

/** スキーマを広げる書き直し 1 回分の結果 */
interface SchemaRewriteResult {
  /** 書き直す前のカタログのレコード */
  readonly previousRecords: ReadonlyMap<string, CatalogRecord>;
  /** 書き直す前の確定済みの一覧 */
  readonly before: Snapshot;
  /** 書き直した後の確定済みの一覧 */
  readonly after: Snapshot;
  /** カタログのデータファイルを書き直した出力。置き換えたファイルの来歴を引き継ぐ */
  readonly outputs: readonly SegmentInfo[];
  /** カタログのデータファイルのうち、書き直して置き換えたもの */
  readonly replaced: readonly SegmentInfo[];
  /** 未公開のセグメントを書き直した出力。新しいファイルとして公開する */
  readonly unpublishedOutputs: readonly SegmentInfo[];
  /** 未公開のセグメントのうち、書き直して置き換えたもの */
  readonly replacedUnpublished: readonly SegmentInfo[];
  /**
   * 書き直しの出力のうち、削除待ちへ登録したパス
   *
   * 公開できたときに削除待ちから外すために使う。
   */
  readonly preRetiredPaths: ReadonlySet<string>;
}

/** カタログが参照するファイルだけを見せるストア */
/** 公開する保持設定。内部の明示フラグは含めない */
type PublicRetentionOptions = Omit<NormalizedRetentionOptions, "explicit">;

export class IcebergStore {
  static {
    openIcebergStoreWithOptions = (options, internal) => IcebergStore.#open(options, internal);
    readSnapshotHistory = (store) => ({
      versions: (table) => store.#snapshotVersions(table),
      atVersion: (version) => store.#openSnapshot(version),
      atTime: (timestampMs) => store.#openSnapshotAt(timestampMs),
    });
  }

  readonly #store: Store;
  readonly #catalog: IcebergCatalog;
  readonly #directory: string;
  readonly #catalogName: string;
  readonly #encryption: CryptoKey | undefined;
  readonly #catalogLock: string;
  readonly #unsupportedOptions: Required<UnsupportedOptions>;
  readonly #compaction: Required<CompactionOptions>;
  readonly #snapshotRetention: Required<SnapshotRetentionOptions> | false;
  readonly #retention: NormalizedRetentionOptions;
  readonly #beforeSchemaRewrite: (() => Promise<void>) | undefined;
  /**
   * 容量で落としたが、まだエンジンにセグメントが残っている時間ウィンドウ
   *
   * 容量で落としたウィンドウに属する未確定のセグメントは、次の commit で確定して
   * 再公開されることがある。落としたウィンドウを覚えておき、次の保守で同じウィンドウの
   * セグメントを確定済みの一覧から外す。
   */
  readonly #retiredCapacityWindows = new Map<string, RetiredCapacityWindow>();
  /** 期限切れに見えるが、エンジンの起動時はまだ削除しないデータ */
  readonly startupExpiryCandidates: StartupExpiryCandidates;
  /** 既定値を補ったストア全体の保持設定 */
  get retention(): PublicRetentionOptions {
    return this.#retention.maxBytes === undefined
      ? { maxAgeMs: this.#retention.maxAgeMs }
      : { maxAgeMs: this.#retention.maxAgeMs, maxBytes: this.#retention.maxBytes };
  }
  /** 既定値を補ったコンパクションの設定 */
  get compaction(): Required<CompactionOptions> {
    return structuredClone(this.#compaction);
  }
  /** 既定値を補ったサポート対象外の設定 */
  get unsupportedOptions(): Required<UnsupportedOptions> {
    return structuredClone(this.#unsupportedOptions);
  }
  /** このストアで登録したテーブル */
  readonly #tables = new Map<string, RegisteredTable>();
  /**
   * 初回の公開前に復旧したが、書き込み時の spec を証明できないテーブル
   *
   * 以前の版が確定した未公開セグメントには spec の履歴が残っていない。登録時の spec を
   * 当て直して期限を判定すると、データを早く削除するおそれがあるため、明示的に解決する
   * まで自動の回収対象から外す。
   */
  readonly #unverifiedPartitionHistories = new Set<string>();
  /** 初回の公開前に、期限切れで除いた未公開セグメントを持つテーブル */
  readonly #expiredBeforeFirstPublication = new Set<string>();
  /** スキーマを広げたが、まだカタログを新しいスキーマにしていないテーブル */
  readonly #pendingSchemaChanges = new Set<string>();
  /** 別のタブが公開したスキーマを取り込んだが、未公開セグメントをまだ書き直していないテーブル */
  readonly #pendingSchemaAdoptions = new Set<string>();
  /** partition spec を変えたが、まだカタログを新しい spec にしていないテーブル */
  readonly #pendingPartitionChanges = new Set<string>();
  /**
   * 公開したファイルに置き換えたが、まだエンジンの一覧から外せていない未公開セグメントのパス
   *
   * 一覧に残したままにすると、どの版も参照していないファイルとして次の commit で再び
   * 公開され、行が二重になる。一覧から外せるまで、公開の対象から外し続ける。
   */
  readonly #supersededSegmentPaths = new Set<string>();
  /** 閉じていない snapshot が保持しているカタログの読み取りロックの解放関数 */
  readonly #snapshotReleases = new Set<() => Promise<void>>();
  /** 自動コミット、期限切れ、ファイル回収、自動コンパクションに共通のタイマー */
  #backgroundTaskTimer: ReturnType<typeof setInterval> | undefined;
  /** 実行中のバックグラウンド処理。閉じるときはこれが終わるまで待つ */
  #backgroundTask: Promise<void> | undefined;
  /** 閉じる処理を始めたかどうか */
  #closed = false;
  /** 進行中の close の結果。二重に呼ばれた場合は同じ完了を待つ */
  #closing: Promise<void> | undefined;
  /** このタブ内で、カタログのロック取得を直列化する待ち行列 */
  #catalogQueue: Promise<void> = Promise.resolve();

  /**
   * 自動コミットや自動コンパクションなどのバックグラウンド処理に失敗したときに呼ばれる関数
   *
   * 失敗しても次の周期で再試行するため、失敗はこの関数で知らせる。
   * 省略した場合は何もしない。
   */
  onCommitError: ((error: Error) => void) | undefined;

  /** 直近のバックグラウンド処理の失敗。次に成功すると undefined に戻る */
  #lastCommitError: Error | undefined;

  /** 直近のバックグラウンド処理の失敗。まだ失敗していない場合や次に成功した場合は undefined */
  get lastCommitError(): Error | undefined {
    return this.#lastCommitError;
  }

  private constructor(
    store: Store,
    catalog: IcebergCatalog,
    directory: string,
    catalogName: string,
    encryption: CryptoKey | undefined,
    unsupportedOptions: Required<UnsupportedOptions>,
    compaction: Required<CompactionOptions>,
    snapshotRetention: Required<SnapshotRetentionOptions> | false,
    retention: NormalizedRetentionOptions,
    startupExpiryCandidates: StartupExpiryCandidates,
    beforeSchemaRewrite: (() => Promise<void>) | undefined,
  ) {
    this.#store = store;
    this.#catalog = catalog;
    this.#directory = directory;
    this.#catalogName = catalogName;
    this.#encryption = encryption;
    this.#catalogLock = catalogLockName(catalogName);
    this.#unsupportedOptions = unsupportedOptions;
    this.#compaction = compaction;
    this.#snapshotRetention = snapshotRetention;
    this.#retention = retention;
    this.#beforeSchemaRewrite = beforeSchemaRewrite;
    this.startupExpiryCandidates = Object.freeze(startupExpiryCandidates);
  }

  /**
   * ストアとカタログを開く
   *
   * エンジンを起動する前に、カタログが参照していない Parquet を回収する。前回の
   * 公開に失敗したデータが対象である。開いた後は、一定間隔で自動的にカタログを更新する。
   */
  static open(options: IcebergStoreOptions): Promise<IcebergStore> {
    return IcebergStore.#open(options, {});
  }

  /**
   * ストアとカタログを開く本体
   *
   * private なコンストラクタを呼べるように、実装はクラスの中に置く。内部設定は
   * openIcebergStoreInternal からだけ渡ってくる。
   */
  static async #open(
    options: IcebergStoreOptions,
    internal: IcebergStoreInternalOptions,
  ): Promise<IcebergStore> {
    validateOptions("Store.open", options, [
      "directory",
      "encryption",
      "retention",
      "compaction",
      "unsupportedOptions",
    ]);
    const encryption =
      options.encryption === undefined ? undefined : await importEncryptionKey(options.encryption);
    const retention = normalizeIcebergRetention(options.retention);
    const compaction = normalizeCompaction(options.compaction);
    const unsupportedOptions = normalizeUnsupportedOptions(options.unsupportedOptions);
    const snapshotRetention = normalizeSnapshotRetention(internal.snapshotRetention);
    const backgroundTasks: BackgroundTaskSettings = {
      ...unsupportedOptions,
      autoCompactionMinFileCount: compaction.minFileCount,
      autoCommit: internal.autoCommit ?? true,
      autoCompaction: compaction.automatic,
    };
    const catalogName = internal.catalogName ?? defaultCatalogName(options.directory);
    if (openCatalogNames.has(catalogName)) {
      throw new Error(`store is already open in this tab: catalog=${catalogName}`);
    }
    const lock = catalogLockName(catalogName);
    if (hasOpenCatalogReadLock(lock)) {
      throw new SnapshotOpenError("open");
    }
    openCatalogNames.add(catalogName);
    let release: (() => Promise<void>) | undefined;
    try {
      release = await acquireWriteLock(lock);
    } catch (error) {
      openCatalogNames.delete(catalogName);
      throw error;
    }
    let catalog: IcebergCatalog | undefined;
    let store: Store | undefined;
    try {
      catalog = await IcebergCatalog.open(catalogName);
      await catalog.bindDirectory(options.directory);
      // 保存済みの期間を上限に合わせて短縮すると、意図せずデータを消してしまう
      const tableAges = await catalog.loadTableRetention();
      for (const [table, age] of tableAges) {
        tableMaxAgeMsOf(retention, table, age);
      }
      await gcOrphanFiles(options.directory, catalog, catalogName, encryption);
      // エンジン自身の自動コンパクションは行わない。カタログを更新しない書き換えは、
      // カタログが参照するファイルを消すためである。Iceberg のカタログは、自動コミットの
      // 周期で呼ぶ #maybeCompact が更新する
      // 復旧で置き換え済みのセグメントを削除すると、保持している過去のスナップショットが
      // 参照するファイルが消える。カタログが参照しなくなった後に、こちらで削除する
      // ワーカーとの接続が失われたときの後始末で、このストアのスナップショットが
      // 保持しているカタログの読み取りロックを解放するために使う
      const termination: { store: IcebergStore | undefined } = { store: undefined };
      store = await openConfiguredStore(
        // 省略すると起動済みのワーカーの設定を引き継ぐため、無効を明示する
        { directory: options.directory, retention: false },
        {
          compactionMinSegments: 0,
          keepSupersededSegments: true,
          segmentMaxBytes: compaction.targetFileSizeBytes,
          icebergCatalogName: catalogName,
          // ワーカーは鍵を自分で取り込む。WebKit は CryptoKey を共有ワーカーへ複製できない
          ...(options.encryption === undefined ? {} : { encryption: options.encryption }),
          icebergSettings: JSON.stringify({
            catalogName,
            retention,
            snapshotRetention,
            targetFileSizeBytes: compaction.targetFileSizeBytes,
            backgroundTasks,
          }),
          ...(internal.batchIntervalMs === undefined
            ? {}
            : { batchIntervalMs: internal.batchIntervalMs }),
          ...(internal.initialWallOffsetMs === undefined
            ? {}
            : { initialWallOffsetMs: internal.initialWallOffsetMs }),
          ...(internal.tickIntervalMs === undefined
            ? {}
            : { tickIntervalMs: internal.tickIntervalMs }),
          onTerminate: () => {
            const current = termination.store;
            if (current !== undefined) {
              current.#onWorkerTerminated();
            }
          },
        },
      );
      const unverifiedPartitionHistories = await catalog.loadUnverifiedPartitionHistories();
      const expiredBeforeFirstPublication: string[] = [];
      for (const table of await catalog.loadExpiredBeforeFirstPublication()) {
        if ((await catalog.load(table)) === undefined) {
          expiredBeforeFirstPublication.push(table);
        } else {
          await catalog.setExpiredBeforeFirstPublication(table, false);
        }
      }
      const icebergStore = new IcebergStore(
        store,
        catalog,
        options.directory,
        catalogName,
        encryption,
        unsupportedOptions,
        compaction,
        snapshotRetention,
        retention,
        await startupExpiryCandidatesOf(
          catalog,
          store,
          retention.maxAgeMs,
          tableAges,
          new Set(unverifiedPartitionHistories),
        ),
        internal.beforeSchemaRewrite,
      );
      termination.store = icebergStore;
      for (const table of unverifiedPartitionHistories) {
        icebergStore.#unverifiedPartitionHistories.add(table);
      }
      for (const table of expiredBeforeFirstPublication) {
        icebergStore.#expiredBeforeFirstPublication.add(table);
      }
      // テスト専用の時計の操作を、包んでいるストアのものとして使えるようにする。配布
      // エントリには含めない
      const runningStore = store;
      registerStoreInternalOperations(icebergStore, {
        advanceClock: (ms) => storeInternalOperations(runningStore).advanceClock(ms),
        advanceMaintenanceClock: (ms) =>
          storeInternalOperations(runningStore).advanceMaintenanceClock(ms),
        // テスト専用: ワーカーとの接続が失われた場合を再現する。包んでいるストアを止めると、
        // onTerminate からこのストアのスナップショットの読み取りロックも解放される
        terminate: () => {
          storeInternalOperations(runningStore).terminate();
        },
      });
      await icebergStore.#recoverRetiredCapacityWindows();
      // すでに参照を外したファイルだけを起動時に回収する。保持数の変更は次の公開と同時に適用する。
      await icebergStore.#reclaimFiles();
      icebergStore.#startBackgroundTasks(backgroundTasks);
      return icebergStore;
    } catch (error) {
      openCatalogNames.delete(catalogName);
      try {
        await store?.close();
      } finally {
        catalog?.close();
      }
      throw error;
    } finally {
      await release?.();
    }
  }

  /**
   * テーブルを開く。スキーマは commit 時のメタデータの組み立てに使う
   *
   * 同じ名前を JSON テーブルとして登録済みの場合は、スキーマの照合より先に
   * [`TableKindMismatchError`] にする。このタブの登録、カタログの metadata.json から
   * 判定した種別、共有しているエンジンの登録のどれかが別の種別であれば拒否する。
   * エンジンとカタログの登録は変更しない。
   *
   * 未公開のスキーマ変更がある間は、前の登録で指定した既定値を引き継ぐ。既定値を省略して
   * 登録し直しても、commit 時に未公開のセグメントを新しいスキーマで書き直すための既定値は
   * 失われない。
   */
  openTable<SchemaType extends Schema>(
    name: string,
    schema: SchemaType,
    options: {
      readonly defaults?: ColumnDefaults;
      /** 保持期間をカタログに保存する。省略で維持し、空の設定でストア全体の期間に戻す */
      readonly retention?: TableRetentionOptions;
      /**
       * パーティションの指定。省略した場合は受け付けた時刻の 1 時間ごとになる
       *
       * 時間 transform (`hour`、`day`、`month`) ではカラムを指定しない。値 transform の
       * ソースにはユーザーのカラムを指定する。identity transform は Int64 と String を
       * 受け付け、bucket / void は Int64 だけを受け付ける。ソースのカラムは NULL を
       * 許容してよく、NULL の行は NULL のパーティションへ入る (void はすべての行を
       * 1 つのパーティションへ送る)。
       */
      readonly partition?: PartitionSpec;
    } = {},
  ) {
    return this.#withTableRetention(name, options.retention, (age) =>
      this.#openTable(name, schema, age, options.partition, options.defaults),
    );
  }

  async #openTable<SchemaType extends Schema>(
    name: string,
    schema: SchemaType,
    age: number,
    partitionSpec?: PartitionSpec,
    columnDefaults?: ColumnDefaults,
  ) {
    const fields = fieldsOf(schema);
    const partition = normalizePartition(partitionSpec);
    validatePartition(partition, fields);
    // 未公開のスキーマ変更がある間は、前に登録した既定値を引き継ぐ。省略した既定値で
    // 登録し直すと、commit 時の未公開セグメントの書き直しで NULL を許容しないカラムを
    // 埋められなくなる
    const defaults = this.#defaultsWithPendingChange(name, defaultsOf(fields, columnDefaults));
    // 同じ名前を別の種別のテーブルとして登録しようとしている場合は、カタログとの
    // スキーマの照合より先に、種別の不一致として拒否する。このタブの登録とカタログの
    // metadata.json のどちらが別の種別でも、スキーマを比べる前に分かる
    const registered = this.#tables.get(name);
    if (registered !== undefined && registered.kind !== "scalar") {
      throw new TableKindMismatchError(name);
    }
    // スキーマの不一致は partition spec の不一致より先に返す。共有エンジンが要求より
    // 先にスキーマを広げている場合は、このタブやカタログの partition spec を照合する
    // 前に SchemaMismatchError にする
    const shared = await this.#store.inspectTableRegistration(name);
    if (shared.tableType === "createJsonTable") {
      throw new TableKindMismatchError(name);
    }
    if (
      shared.tableType === "createTable" &&
      shared.fieldIds !== undefined &&
      sharedSchemaDiffersFromRequest(shared.fieldIds, fields)
    ) {
      throw new SchemaMismatchError(name, "shared engine registration differs");
    }
    const record = await this.#catalog.load(name);
    this.#ensureCatalogKind(name, record, "scalar");
    const change = await this.#schemaChangeOf(registered, record, fields, defaults);
    if (change === "mismatch") {
      throw new SchemaMismatchError(name);
    }
    // このタブにもカタログにも登録が無い初回の登録では、共有エンジンの登録種別と、
    // 別のタブがスキーマを広げたときの既定値を先に読む。種別の不一致は復旧の
    // スキーマ照合より先に返し、拡張済みの共有エンジンではその既定値で復旧できる
    let sharedExtensionDefaults: ColumnDefaults | undefined;
    if (record === undefined && registered === undefined) {
      sharedExtensionDefaults = shared.extensionDefaults;
    }
    // カタログにレコードが無く、このタブでも登録していないテーブルは、再起動で復旧した
    // 未公開セグメントの Footer から field ID を読み取る。初回の公開より前にスキーマを
    // 広げると古いスキーマのセグメントが残ったままになり、ID を渡さないとエンジンが
    // カラムの順番で ID を振り直して commit の照合に失敗する
    const recovered =
      record === undefined && registered === undefined
        ? await this.#recoveredSegmentStateOf(name, fields, "scalar")
        : undefined;
    if (recovered !== undefined) {
      // 復旧したセグメントより狭いスキーマで登録する場合、追加する NULL を許容しない
      // カラムには、既存の行を埋める既定値が必要である。ここで拒否しないと、初回の
      // commit で書き直しに失敗し続ける
      const recoveryDefaults = mergeDefaults(sharedExtensionDefaults ?? {}, defaults);
      const missing = missingDefaultsOf(
        fields.slice(0, recovered.shortestFields),
        fields,
        (column) => hasDefaultValue(recoveryDefaults, column),
      );
      if (missing.length > 0) {
        throw new SchemaMismatchError(name);
      }
    }
    // カタログに履歴があれば、それをエンジンへ渡して、古い spec のデータファイルも
    // 作成時の spec のまま読めるようにする
    const partitionRegistration = this.#registrationFor(
      name,
      record,
      partition,
      fields,
      recovered?.fieldIds,
    );
    const { fieldIds } = partitionRegistration;
    // 共有エンジンに既存の登録がある場合は、スキーマの不一致を partition spec の
    // 不一致より先に返すため、エンジンの登録が済んでから履歴を照合する。
    const deferPartitionHistory = shared.tableType === "createTable";
    const partitions = deferPartitionHistory
      ? partitionRegistration.partitions
      : await this.#ensurePartitionHistoryForRegistration(
          name,
          record,
          registered,
          recovered,
          partitionRegistration.partitions,
        );
    ensureRetentionCovers(name, partitions.specs, age);
    // 共有しているエンジンの既存の登録とスキーマが合わない場合、ワーカーはエンジンを
    // 変更せずに拒否する。末尾への追加でない場合と、NULL を許容しない追加カラムに既定値が
    // 無い場合である。このタブの登録もカタログのレコードも無い初回の登録でも起きるため、
    // カタログのスキーマとの不一致と同じ SchemaMismatchError として伝える。partition spec
    // だけが違う場合は、カタログとの不一致と同じ PartitionSpecMismatchError として伝える
    const registration = await this.#store
      .tableWithRegistration(name, schema, {
        defaults,
        partition,
        partitions: partitions.specs,
        defaultSpecId: partitions.currentSpecId,
        ...(fieldIds === undefined ? {} : { fieldIds }),
      })
      .catch((error: unknown) => registrationErrorOf(name, error));
    if (deferPartitionHistory) {
      await this.#ensurePartitionHistoryForRegistration(
        name,
        record,
        registered,
        recovered,
        partitions,
      );
    }
    // 初回公開より先に別のタブが広げた場合、今回の登録自体はスキーマを変更しない。
    // それでも旧セグメントを書き直すため、共有エンジンの追加時の既定値を引き継ぐ。
    // カタログがあるテーブルは公開済みの定義を基準にし、過去の拡張を再適用しない。
    const inherited = record === undefined ? registration.extensionDefaults : undefined;
    this.#tables.set(name, {
      kind: "scalar",
      schema,
      fieldIds: this.#store.fieldIdsOf(name),
      defaults: inherited === undefined ? defaults : mergeDefaults(inherited, defaults),
      partitions,
    });
    // 共有しているエンジンの既存の登録を広げた場合も、未公開のセグメントを新しい
    // スキーマで書き直す必要がある。このタブの登録もカタログのレコードも無い初回の
    // 登録では、#schemaChangeOf は "same" を返すため、ワーカーの応答と、復旧した
    // セグメントが現在のスキーマより短いかどうかで補う
    if (
      change === "extend" ||
      registration.extended ||
      inherited !== undefined ||
      recovered?.needsRewrite === true
    ) {
      this.#pendingSchemaChanges.add(name);
    }
    return registration.table;
  }

  /**
   * JSON テーブルを開く。VARIANT は Iceberg v3 の variant として書き出す
   *
   * 同じ名前をスカラーカラムのテーブルとして登録済みの場合は、スキーマの照合より先に
   * [`TableKindMismatchError`] にする。このタブの登録、カタログの metadata.json から
   * 判定した種別、共有しているエンジンの登録のどれかが別の種別であれば拒否する。
   * エンジンとカタログの登録は変更しない。
   *
   * `partition` には時間 transform だけを指定できる。省略した場合は既定の `hour` になる。
   * 値 transform は、VARIANT の payload や型付きのカラムをパーティションのソースに
   * できないため受け付けない。
   *
   * 保持期間がパーティションの時間幅より短い場合は [`RetentionShorterThanPartitionUnitError`] にする。
   */
  openJsonTable(
    name: string,
    schema: JsonSchema,
    options: {
      readonly partition?: PartitionSpec;
      /** 保持期間をカタログに保存する。省略で維持し、空の設定でストア全体の期間に戻す */
      readonly retention?: TableRetentionOptions;
    } = {},
  ): Promise<JsonTable> {
    return this.#withTableRetention(name, options.retention, (age) =>
      this.#openJsonTable(name, schema, age, options.partition),
    );
  }

  async #openJsonTable(
    name: string,
    schema: JsonSchema,
    age: number,
    partitionSpec?: PartitionSpec,
  ): Promise<JsonTable> {
    // 同じ名前を別の種別のテーブルとして登録しようとしている場合は、カタログとの
    // スキーマの照合より先に、種別の不一致として拒否する。このタブの登録とカタログの
    // metadata.json のどちらが別の種別でも、スキーマを比べる前に分かる
    const registered = this.#tables.get(name);
    if (registered !== undefined && registered.kind !== "json") {
      throw new TableKindMismatchError(name);
    }
    const partition = normalizePartition(partitionSpec);
    if (!isSingleTimePartition(partition)) {
      throw new RangeError(
        `value partition is not supported for json tables: partition=${JSON.stringify(partition)}`,
      );
    }
    const record = await this.#catalog.load(name);
    this.#ensureCatalogKind(name, record, "json");
    await this.#ensureJsonSchemaMatches(name, record, schema);
    // このタブが commit せずに登録している JSON テーブルとスキーマが違う場合は、
    // partition spec の不一致より先にスキーマの不一致として返す。低レベル Store の
    // 登録はスキーマと partition spec を合わせた定義で照合するため、先に partition
    // spec を比べると、スキーマの変更が汎用の Error や PartitionSpecMismatchError に
    // なってしまう
    if (
      registered !== undefined &&
      jsonTableSchemaDefinitionOf(registered.schema) !== jsonTableSchemaDefinitionOf(schema)
    ) {
      throw new SchemaMismatchError(name);
    }
    // このタブにもカタログにも登録が無い初回の登録では、共有エンジンの登録種別を先に
    // 読み、別種別の登録があれば復旧のスキーマ照合より先に拒否する
    const shared =
      record === undefined && registered === undefined
        ? await this.#store.inspectTableRegistration(name)
        : undefined;
    if (shared?.tableType === "createTable") {
      throw new TableKindMismatchError(name);
    }
    // カタログにレコードが無く、このタブでも登録していないテーブルは、再起動で復旧した
    // 未公開セグメントの Footer から field ID を読み取る
    const recovered =
      record === undefined && registered === undefined
        ? await this.#recoveredSegmentStateOf(
            name,
            fieldsForJson(schema),
            "json",
            jsonShreddingOf(schema),
          )
        : undefined;
    // JSON テーブルのパーティションは時間 transform だけであり、カラムを使わないため、
    // spec の検証にフィールドの型は要らない
    const partitionRegistration = this.#registrationFor(
      name,
      record,
      partition,
      [],
      recovered?.fieldIds,
    );
    const { fieldIds } = partitionRegistration;
    // 共有エンジンに既存の登録がある場合は、スキーマの不一致を partition spec の
    // 不一致より先に返すため、エンジンの登録が済んでから履歴を照合する。
    const deferPartitionHistory = shared?.tableType === "createJsonTable";
    const partitions = deferPartitionHistory
      ? partitionRegistration.partitions
      : await this.#ensurePartitionHistoryForRegistration(
          name,
          record,
          registered,
          recovered,
          partitionRegistration.partitions,
        );
    // JSON テーブルのエンジンは 1 つの spec で作るため、カタログの履歴も 1 つでなければ
    // ならない。2 つ以上あると、古い spec のパスをエンジンが復旧できない
    if (partitions.specs.length !== 1) {
      throw new PartitionSpecMismatchError(name);
    }
    ensureRetentionCovers(name, partitions.specs, age);
    // 共有しているエンジンの既存の登録と JSON テーブルの定義が合わない場合も、
    // スキーマの不一致として伝える
    const table = await this.#store
      .jsonTable(name, schema, { partition, ...(fieldIds === undefined ? {} : { fieldIds }) })
      .catch((error: unknown) => registrationErrorOf(name, error));
    if (deferPartitionHistory) {
      await this.#ensurePartitionHistoryForRegistration(
        name,
        record,
        registered,
        recovered,
        partitions,
      );
    }
    this.#tables.set(name, {
      kind: "json",
      schema,
      partitions,
      fieldIds: this.#store.fieldIdsOf(name),
    });
    return table;
  }

  /**
   * テーブルの partition spec を変更する
   *
   * 履歴に同じ spec が無ければ末尾へ追加し、あればその spec へ切り替えて、現在の
   * spec の ID を返す。以降の行の追加は現在の spec で行う。開いているセグメントは先に
   * 確定する。既存のデータファイルは作成時の spec ID のまま読めるため、変更後の
   * スナップショットでも古い spec の行を読める。
   *
   * カタログの metadata.json は、次の commit で新しい spec の履歴に更新する。変更だけを
   * 行った場合は、データファイルが変わらなくても新しい版を公開する。
   *
   * エンジンはタブ間で共有される。別のタブが spec を変更してまだ公開していない場合、
   * このメソッドはエンジンを変更せずに [`PartitionSpecMismatchError`] にする。変更を
   * 重ねると、このタブが公開しない spec がエンジンに残り、以後の commit が spec ID と
   * パスの食い違いで失敗するためである。
   *
   * このストアの `snapshot()` を開いたまま呼ぶと、書き込みロックを待たずに
   * [`SnapshotOpenError`] になる。スナップショットを閉じてから呼ぶこと。
   *
   * 値 transform だけのパーティションは、時間では期限切れにならない。
   * JSON テーブルではパーティションを変更できない。
   */
  async alterPartition(name: string, partition: PartitionSpec): Promise<number> {
    const initial = this.#tables.get(name);
    if (initial === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    const current = normalizePartition(partition);
    if (initial.kind !== "scalar") {
      // JSON テーブルのパーティションは変更できない。指定の内容を検証するより先に、
      // 変更できないことを伝える。値 transform を渡すと、カラムの型が無いことによる
      // 別のエラーになってしまうためである
      throw new RangeError(`json tables do not support partition evolution: table=${name}`);
    }
    // エンジンはタブ間で共有される。履歴の読み直しからエンジンの変更までを書き込みロックの
    // 下で行い、別のタブの変更が間に挟まらないようにする。照合の後でエンジンが変わると、
    // 孤立した spec を残す経路ができるためである
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("alter partition");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      // 別のタブが公開した spec 履歴と、カタログの現在のスキーマを、変更の前に読み直す。
      // 古い履歴のままエンジンへ渡すと spec ID がずれ、古いスキーマで検証すると、別のタブが
      // カラムを追加した後にそのカラムで作った spec を恒久的に拒否してしまう
      await this.#refreshPartitionHistory(name);
      const registered = this.#tables.get(name);
      if (registered === undefined || registered.kind !== "scalar") {
        throw new PartitionSpecMismatchError(name);
      }
      // カタログにレコードが無い初回公開前は、spec 履歴を永続化する場所がない。
      // ここで変更を許すと、再起動後に古い spec ID のセグメントを説明できず、
      // 復旧したテーブルを登録できなくなる。
      if ((await this.#catalog.load(name)) === undefined) {
        throw new Error(`partition evolution requires a published table: table=${name}`);
      }
      validatePartition(current, fieldsOf(registered.schema));
      // 新しい spec の時間 transform でも、保持期間の幅を検証する
      const tableAges = await this.#catalog.loadTableRetention();
      ensureRetentionCovers(name, [current], tableAges.get(name) ?? this.#retention.maxAgeMs);
      // 変更の前に履歴を照合し、別のタブがまだ公開していない spec がある場合は、
      // エンジンを変更せずに失敗させる
      await this.#ensureEnginePartitionHistory(name, registered.partitions);
      const previousSpecId = registered.partitions.currentSpecId;
      const specId = await this.#store.alterPartition(name, current);
      // エンジンが実際に使っている spec の履歴を取得する。ID の決め方 (現在の spec を
      // そのまま返す、履歴の spec へ切り替える、末尾へ追加する) はエンジンが持つため、
      // ここで同じ規則を書き直さず、返ってきた履歴をこのストアの履歴として採用する
      const history = await this.#store.partitionSpecs(name);
      const previousSpecs = registered.partitions.specs;
      const appended = history.specs.length === previousSpecs.length + 1;
      const unexpected =
        history.currentSpecId !== specId ||
        history.specs.length > previousSpecs.length + 1 ||
        !previousSpecs.every((spec, index) =>
          isSamePartitionDefinition(spec, history.specs[index] ?? []),
        ) ||
        (appended && !isSamePartitionDefinition(history.specs.at(-1) ?? [], current));
      if (unexpected) {
        // 照合の後でエンジンの履歴が変わった場合だけである。エンジンを変更した後の
        // 照合を通常の拒否として扱うと、エンジンへだけ残った spec を片付けられない。
        // カタログと食い違ったまま公開しないよう、公開の対象にしない
        throw new Error(
          `engine changed the partition spec history unexpectedly: table=${name} specId=${specId} specs=${JSON.stringify(history.specs)}`,
        );
      }
      this.#tables.set(name, {
        ...registered,
        partitions: history,
      });
      // 現在の spec が変わったら、データファイルが変わらなくても metadata.json を更新する
      if (specId !== previousSpecId) {
        this.#pendingPartitionChanges.add(name);
      }
      return specId;
    } finally {
      await release();
    }
  }

  /**
   * 配置履歴を証明できないとして自動回収から除外したテーブルを、確認済みにする
   *
   * 以前の版が確定した未公開ファイルには、書き込み時の partition spec が残っていない。
   * 利用者が登録時の spec を確認した後に呼ぶと、そのテーブルを通常の保持判定の対象に戻す。
   */
  async confirmPartitionHistory(name: string): Promise<void> {
    if (!this.#tables.has(name)) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    await this.#catalog.setPartitionHistoryUnverified(name, false);
    this.#unverifiedPartitionHistories.delete(name);
  }

  /**
   * 共有しているエンジンの partition spec の履歴が、カタログから読み直した履歴と
   * 一致することを、エンジンを変更する前に確かめる
   *
   * エンジンはタブ間で共有される。別のタブが spec を変更してまだ公開していない場合、
   * エンジンの履歴はこのタブが記録している履歴より長い。その状態でこのタブが変更を
   * 重ねると、エンジンへ追加した spec がこのタブからは公開されず、孤立した spec が
   * 残る。以後はどのタブの commit も、セグメントのパスの spec ID を metadata.json の
   * 履歴で説明できずに失敗する。変更の前に拒否し、孤立した spec を残さない。
   *
   * 履歴の長さと定義だけでなく、現在の spec ID も比べる。別のタブが、まだ公開して
   * いないまま履歴にある spec へ切り替えている場合 (A→B→A)、履歴の長さは変わらない。
   * それを見落とすと、このタブは現在の spec を変えたつもりでエンジンに残った別の spec の
   * まま commit し、metadata.json の default-spec-id が新しい行の spec と食い違う。
   */
  async #ensureEnginePartitionHistory(name: string, expected: PartitionHistory): Promise<void> {
    const engine = await this.#store.partitionSpecs(name);
    if (engine.specs.length !== expected.specs.length) {
      throw new PartitionSpecMismatchError(name);
    }
    if (engine.currentSpecId !== expected.currentSpecId) {
      throw new PartitionSpecMismatchError(name);
    }
    for (const [index, actual] of engine.specs.entries()) {
      const wanted = expected.specs[index];
      if (wanted === undefined || !isSamePartitionDefinition(actual, wanted)) {
        throw new PartitionSpecMismatchError(name);
      }
    }
  }

  /**
   * カタログのロックの取得を、このタブ内で直列化する
   *
   * 読み取りと書き込みの要求が同じタブから交差すると、Web Locks の待ち行列で自分自身の
   * 共有ロックを待ち続けることがある。取得の手順だけを直列化して防ぐ。
   */
  async #withCatalogLockStep<ResultType>(step: () => Promise<ResultType>): Promise<ResultType> {
    const previous = this.#catalogQueue;
    const { promise, resolve } = Promise.withResolvers<void>();
    // 待ち行列の末尾を、前の処理と今の処理が終わったら解決する Promise につなぐ
    this.#catalogQueue = (async () => {
      await previous;
      await promise;
    })();
    await previous;
    try {
      return await step();
    } finally {
      resolve();
    }
  }

  /** カタログに登録されているテーブルの名前を返す */
  async tables(): Promise<readonly string[]> {
    const release = await this.#withCatalogLockStep(() =>
      acquireCatalogReadLock(this.#catalogLock),
    );
    try {
      return await this.#catalog.listTables();
    } finally {
      await release();
    }
  }

  /** カタログに保持している、指定したテーブルのバージョンを古い順に返す */
  async #snapshotVersions(table: string): Promise<readonly number[]> {
    const release = await this.#withCatalogLockStep(() =>
      acquireCatalogReadLock(this.#catalogLock),
    );
    try {
      const records = await this.#catalog.listVersions(table);
      return records.map((record) => record.version);
    } finally {
      await release();
    }
  }

  /** 行を保存できずに捨てたときに呼ばれる関数 */
  get onDropped(): ((dropped: DroppedRows) => void) | undefined {
    return this.#store.onDropped;
  }

  set onDropped(handler: ((dropped: DroppedRows) => void) | undefined) {
    this.#store.onDropped = handler;
  }

  /** ストレージの I/O に失敗したときに呼ばれる関数 */
  get onStorageError(): ((failure: StorageFailure) => void) | undefined {
    return this.#store.onStorageError;
  }

  set onStorageError(handler: ((failure: StorageFailure) => void) | undefined) {
    this.#store.onStorageError = handler;
  }

  /** 保存できずに捨てた行数の合計 */
  get droppedRows(): number {
    return this.#store.droppedRows;
  }

  /** ストレージが永続化されているかどうかと、容量の見積もりを取得する */
  static storageStatus() {
    return Store.storageStatus();
  }

  /**
   * 全テーブルの公開済みの最新版を、新しいディレクトリへ暗号化して複製する。
   *
   * 全タブでストアを閉じてから実行する。移行元は変更も削除もしない。
   * 途中で失敗した場合は、別の未使用の名前でやり直す。破棄してよいのは、この呼び出しが
   * 新しく作った移行先だけであり、既存の移行先を無条件に破棄してはならない。
   */
  static async copyEncrypted(
    source: { readonly directory: string; readonly encryption?: Uint8Array },
    destination: { readonly directory: string; readonly encryption: Uint8Array },
  ): Promise<void> {
    validateOptions("Store.copyEncrypted.source", source, ["directory", "encryption"]);
    validateOptions("Store.copyEncrypted.destination", destination, ["directory", "encryption"]);
    const from = source.directory;
    const to = destination.directory;
    validateName("directory", from);
    validateName("directory", to);
    if (from === to) {
      throw new RangeError("source and destination directories must differ");
    }
    const [key, previousKey] = await Promise.all([
      importEncryptionKey(destination.encryption),
      source.encryption === undefined ? undefined : importEncryptionKey(source.encryption),
    ]);
    await copyEncryptedStore(
      { directory: from, catalogName: defaultCatalogName(from), key: previousKey },
      { directory: to, catalogName: defaultCatalogName(to), key },
    );
  }

  /** ストアとカタログ、このディレクトリの送信状態を破棄する */
  static destroy(directory: string): Promise<void> {
    return destroyIcebergStorage(directory, defaultCatalogName(directory));
  }

  /** 前の周期が終わっていない場合やスナップショットを読んでいる間は、次の周期に回す */
  #startBackgroundTasks(settings: BackgroundTaskSettings): void {
    this.#backgroundTaskTimer = setInterval(() => {
      if (
        !this.#closed &&
        this.#backgroundTask === undefined &&
        !hasOpenCatalogReadLock(this.#catalogLock)
      ) {
        this.#backgroundTask = this.#runBackgroundTasks(settings);
      }
    }, settings.backgroundTaskIntervalMs);
  }

  /** 公開と回収を済ませてから、公開済みのファイルをまとめる */
  async #runBackgroundTasks(settings: BackgroundTaskSettings): Promise<void> {
    try {
      // commit() 自体が期限切れの判定と回収を行う。テストで自動コミットを止めたときだけ別に実行する
      await (settings.autoCommit ? this.commit() : this.#runRetention());
      if (settings.autoCompaction && !this.#closed) {
        await this.#maybeCompact(settings.autoCompactionMinFileCount);
      }
      this.#lastCommitError = undefined;
    } catch (error) {
      // 読み取り中のスナップショットと重なった場合は、次の周期に回す。失敗ではない
      if (error instanceof SnapshotOpenError) {
        return;
      }
      this.#reportCommitError(error);
    } finally {
      this.#backgroundTask = undefined;
    }
  }

  /** バックグラウンド処理の失敗を利用者へ知らせる */
  #reportCommitError(error: unknown): void {
    const failure = error instanceof Error ? error : new Error(String(error));
    // ハンドラが未設定でも、最後の失敗として公開 API から参照できるようにする
    this.#lastCommitError = failure;
    const handler = this.onCommitError;
    if (handler === undefined) {
      return;
    }
    try {
      handler(failure);
    } catch {
      // 通知の失敗で、次の周期の再試行を止めない
    }
  }

  /** 現行のカタログに十分なファイルがあるテーブルがあれば、コンパクションを試す */
  async #maybeCompact(minFileCount: number): Promise<void> {
    // ここでは公開済みの数だけを見て、不要な書き込みロックの取得を避ける。
    // ロック取得後にカタログを読み直し、同一パーティションでまとめられる組ごとに下限を判定する。
    for (const table of this.#tables.keys()) {
      const record = await this.#catalog.load(table);
      if (this.#closed) {
        return;
      }
      if (record !== undefined && record.dataFiles.length >= minFileCount) {
        await this.#runCompaction(false, minFileCount);
        return;
      }
    }
  }

  /**
   * 登録したテーブルのカタログレコードを読み込む
   *
   * バージョンを指定した場合は、保持しているそのバージョンのスナップショットを読む。
   */
  async #loadRecords(version?: number): Promise<Map<string, CatalogRecord>> {
    const records = new Map<string, CatalogRecord>();
    if (version === undefined) {
      for (const table of this.#tables.keys()) {
        const record = await this.#catalog.load(table);
        if (record !== undefined) {
          records.set(table, record);
        }
      }
      return records;
    }

    const versionsByTable = new Map<string, readonly CatalogRecord[]>();
    let newestVersion = 0;
    for (const table of this.#tables.keys()) {
      const versions = await this.#catalog.listVersions(table);
      versionsByTable.set(table, versions);
      const newest = versions.at(-1);
      if (newest !== undefined) {
        newestVersion = Math.max(newestVersion, newest.version);
      }
    }
    // まだ存在しない版を要求された
    if (version > newestVersion) {
      throw new SnapshotVersionNotFoundError(version);
    }
    for (const [table, versions] of versionsByTable) {
      const record = recordAtVersion(versions, version);
      if (record !== undefined) {
        records.set(table, record);
      }
    }
    return records;
  }

  /**
   * 指定した時刻以前の最新のカタログレコードを読み込む
   *
   * テーブルごとに snapshot-log の範囲で、指定した時刻以前の最も新しい版を選ぶ。
   * その時刻より後に作られたテーブルや、該当する履歴が失効したテーブルは含まれない。
   */
  async #loadRecordsAt(timestampMs: number): Promise<Map<string, CatalogRecord>> {
    const records = new Map<string, CatalogRecord>();
    for (const table of this.#tables.keys()) {
      const versions = await this.#catalog.listVersions(table);
      const found = snapshotAtTime(versions, lastUpdatedMsOf, timestampMs);
      if (found !== undefined) {
        records.set(table, found);
      }
    }
    return records;
  }

  /** カタログが参照するすべての相対パスを返す */
  #visiblePathsOf(records: ReadonlyMap<string, CatalogRecord>): Set<string> {
    const paths = new Set<string>();
    for (const record of records.values()) {
      for (const path of pathsOf(record)) {
        paths.add(path);
      }
    }
    return paths;
  }

  /**
   * カタログの metadata.json から判定した種別が、登録しようとしている種別と
   * 違う場合に [`TableKindMismatchError`] にする
   *
   * 新規登録と区別し、既存のスキーマを読めなければ登録を拒否する。
   */
  #ensureCatalogKind(name: string, record: CatalogRecord | undefined, kind: TableKind): void {
    if (record === undefined) {
      return;
    }
    const catalogKind = tableKindOfMetadata(record.metadataBytes);
    if (catalogKind === undefined) {
      throw new SchemaMismatchError(name);
    }
    if (catalogKind !== kind) {
      throw new TableKindMismatchError(name);
    }
  }

  /**
   * カタログとこのタブの登録に対して、登録しようとしているスキーマがどう違うかを返す
   *
   * 同じなら `same`、末尾へのカラムの追加なら `extend`、それ以外の変更は `mismatch`
   * である。
   *
   * カタログにレコードが無い (一度も commit していない) テーブルでも、このタブが
   * 登録しているスキーマから広げる場合は `extend` にする。`openTable()` はスキーマを
   * 広げる前に旧スキーマのセグメントを確定させるため、`extend` にしないと、旧スキーマの
   * データファイルが新しい metadata.json に載り、`read()` が追加したカラムを
   * 見つけられなくなる。
   */
  async #schemaChangeOf(
    registered: Extract<RegisteredTable, { readonly kind: "scalar" }> | undefined,
    record: CatalogRecord | undefined,
    fields: readonly FieldDefinition[],
    defaults: ColumnDefaults,
  ): Promise<"same" | "extend" | "mismatch"> {
    // このタブの登録は、カタログのレコードより新しいことがある (このタブがまだ公開して
    // いないカラム追加を持っている場合)。登録済みのスキーマを狭める要求や、型を変える
    // 要求は、カタログの状態にかかわらずここで拒否する
    const registeredChange =
      registered === undefined
        ? "same"
        : schemaChangeAgainst(fieldsOf(registered.schema), fields, defaults);
    if (registeredChange === "mismatch") {
      return "mismatch";
    }
    if (record === undefined) {
      // 一度も commit していないテーブルは、このタブの登録だけが現在のスキーマである
      return registeredChange;
    }
    // カタログのスキーマと一致すれば、このタブの登録が古くてもファイルの書き直しは
    // 要らない。別のタブが広げたスキーマを、このタブが同じ定義で登録し直した場合が
    // これに当たる
    if (await matchesIcebergSchema(record, fields)) {
      return "same";
    }
    // ここに来る時点では、カタログのスキーマとは一致していない。カタログのスキーマからの
    // 末尾への追加だけを、既定値の有無も含めて同じ判定に任せる
    const current = userFieldsOfMetadata(record.metadataBytes);
    if (current === undefined) {
      return "mismatch";
    }
    const catalogChange = schemaChangeAgainst(current, fields, defaults);
    // カタログのカラム定義と同じなのに一致しない場合は、field ID などの定義が食い違って
    // いる。書き直しても読めないファイルになるため受け付けない
    return catalogChange === "same" ? "mismatch" : catalogChange;
  }

  /**
   * 未公開のスキーマ変更がある間は、前に登録した既定値を引き継ぐ
   *
   * 同じスキーマで既定値を省略して登録し直すと、このタブの登録の既定値が空になり、
   * commit 時に未公開のセグメントを新しいスキーマで書き直すとき、NULL を許容しない
   * 追加カラムを埋められずに `UnexpectedNull` で失敗し続ける。書き直しが済むまでは、
   * 前に登録した既定値で補う。
   *
   * 今回の登録で明示した既定値を優先する。以前の既定値は、新しい既定値が無いカラムだけを
   * 埋める。
   */
  #defaultsWithPendingChange(name: string, defaults: ColumnDefaults): ColumnDefaults {
    if (!this.#pendingSchemaChanges.has(name) && !this.#pendingSchemaAdoptions.has(name)) {
      return defaults;
    }
    const registered = this.#tables.get(name);
    if (registered === undefined || registered.kind !== "scalar") {
      return defaults;
    }
    // プロトタイプと同名のカラムの既定値も失わないよう、プロトタイプを持たない対応に
    // まとめる
    return mergeDefaults(registered.defaults, defaults);
  }

  /** Iceberg のスキーマに加え、VARIANT の内部で型付きのカラムに切り出す構成も照合する */
  async #ensureJsonSchemaMatches(
    name: string,
    record: CatalogRecord | undefined,
    schema: JsonSchema,
  ): Promise<void> {
    const fields = fieldsForJson(schema);
    if (record === undefined) {
      return;
    }
    if (!(await matchesIcebergSchema(record, fields))) {
      throw new SchemaMismatchError(name);
    }
    ensureShreddingMatches(record, schema);
  }

  /**
   * カタログの metadata.json の partition spec の履歴を、指定したカラム定義と突き合わせて読む
   *
   * 履歴のすべての spec がカラム定義と整合し、記録した field ID と名前が、履歴全体で
   * 組み立て直した spec と一致することを確かめる。一致しないと、field ID と名前の対応が
   * 変わって古いデータファイルを誤って読むため、[`PartitionSpecMismatchError`] にする。
   */
  #catalogPartitionHistoryOf(
    name: string,
    record: CatalogRecord,
    fields: readonly FieldDefinition[],
    ids: TableFieldIds,
  ): PartitionHistory {
    const history = partitionHistoryOfMetadata(record.metadataBytes, ids);
    if (history === undefined) {
      throw new PartitionSpecMismatchError(name);
    }
    try {
      for (const spec of history.specs) {
        validatePartition(spec, fields);
      }
    } catch {
      throw new PartitionSpecMismatchError(name);
    }
    const recorded = partitionSpecsOfMetadata(record.metadataBytes);
    if (recorded === undefined || recorded.length !== history.specs.length) {
      throw new PartitionSpecMismatchError(name);
    }
    // field ID は履歴全体で共有するため、spec 1 つずつではなく履歴全体で組み立て直す
    const expected = expectedPartitionSpecs(history.specs, ids);
    for (const [index, actual] of recorded.entries()) {
      const expectedSpec = expected[index];
      if (expectedSpec === undefined || !isSameMetadataPartitionSpec(actual, expectedSpec)) {
        throw new PartitionSpecMismatchError(name);
      }
    }
    return history;
  }

  /**
   * カタログにレコードの無いテーブルについて、復旧した未公開セグメントから field ID を読み取る
   *
   * 初回の公開の前にスキーマを広げると、古いスキーマのセグメントが未公開のまま残る。
   * 再起動するとエンジンの登録が消えているため、Footer に書かれた field ID を登録へ
   * 渡さないと、エンジンがカラムの順番で ID を振り直し、古いセグメントの ID と食い違って
   * commit が恒久的に失敗する。ID は最も長いセグメントから採り、ほかのセグメントの
   * ユーザーカラムがその先頭部分と一致することと、パーティション用カラムの ID が同じ
   * ことを確かめる。
   *
   * 各セグメントのユーザーカラムは、現在のスキーマの先頭部分と名前・型・NULL の許容まで
   * 一致しなければならない。現在のスキーマより長いセグメントや、末尾への追加にならない
   * セグメントは、狭いスキーマや別のスキーマでの再登録を許さずに [`SchemaMismatchError`]
   * にする。スカラーカラムのテーブルでは、現在のスキーマより短い古いスキーマのセグメントを
   * `needsRewrite` で知らせ、commit 時の書き直しの対象にする。JSON テーブルはスキーマを
   * 広げられないため、列数が違うセグメントも [`SchemaMismatchError`] にする。ID を
   * セグメントが無い場合だけ undefined を返す。Footer の読み取り・復号に失敗した場合や、
   * ID が不正な場合、セグメントの間で ID が食い違う場合は、位置で採番した登録を残さない
   * よう、登録の前にエラーにする。
   */
  async #recoveredSegmentStateOf(
    name: string,
    targetFields: readonly IcebergFieldDefinition[],
    kind: "scalar" | "json",
    expectedShredding?: readonly ParquetVariantShreddedField[],
  ): Promise<
    | {
        readonly fieldIds: TableFieldIds;
        readonly needsRewrite: boolean;
        readonly shortestFields: number;
      }
    | undefined
  > {
    // 復旧の走査中に他のタブが古いファイルを回収しても読めるよう、読み取りリースを取る
    const snapshot = await this.#store.snapshot();
    try {
      const parsedSegments: ParquetColumnFields[] = [];
      const segments = snapshot.segments.filter((segment) => segment.table === name);
      for (const segment of segments) {
        const file = await snapshot.getFile(segment);
        const source =
          this.#encryption === undefined ? file : await decryptParquet(file, this.#encryption);
        const parsed = parquetColumnFieldsOf(await readParquetFooter(source));
        if (parsed === undefined) {
          throw new SchemaMismatchError(name);
        }
        parsedSegments.push(parsed);
      }
      if (parsedSegments.length === 0) {
        return undefined;
      }
      // 各セグメントのユーザーカラムは、現在のスキーマの先頭部分と名前・型・NULL の
      // 許容まで一致しなければならない。一致しないセグメントは末尾への追加で書き直せ
      // ないため、ID を渡して登録しない
      for (const parsed of parsedSegments) {
        for (const [index, field] of parsed.fields.entries()) {
          const target = targetFields[index];
          // Parquet の VARIANT は、Shredding したキーと型を typed_value の下に持つ。
          // 登録しようとしている JSON テーブルの定義と合わなければ、古いファイルを
          // 新しい定義で公開してしまうため拒否する
          if (!recoveredFieldMatches(field, target, expectedShredding)) {
            throw new SchemaMismatchError(name);
          }
        }
      }
      // JSON テーブルはスキーマを広げられず、旧スキーマのセグメントを書き直せない
      if (
        kind === "json" &&
        parsedSegments.some((parsed) => parsed.fields.length !== targetFields.length)
      ) {
        throw new SchemaMismatchError(name);
      }
      const fieldIds = recoveredFieldIdsOf(
        parsedSegments.map((parsed) => ({
          fields: parsed.fields.map(({ name: fieldName, id }) => ({ name: fieldName, id })),
          partitionColumnId: parsed.partitionColumnId,
        })),
      );
      if (fieldIds === undefined) {
        // セグメントの間で ID やカラムの並びが食い違う。位置で採番して登録しない
        throw new SchemaMismatchError(name);
      }
      // 現在のスキーマより短い古いセグメントは、commit で新しいスキーマに書き直す
      const needsRewrite = parsedSegments.some(
        (parsed) => parsed.fields.length !== targetFields.length,
      );
      let shortestFields = Number.POSITIVE_INFINITY;
      for (const parsed of parsedSegments) {
        shortestFields = Math.min(shortestFields, parsed.fields.length);
      }
      return { fieldIds, needsRewrite, shortestFields };
    } finally {
      await snapshot.close();
    }
  }

  /**
   * スキーマの照合に使ったレコードから、ID と partition spec の履歴を一緒に復元する
   *
   * 登録済みのテーブルは、このストアが保持している履歴を使う。まだ登録していない場合は
   * カタログの metadata.json から履歴を読む。どちらの場合も、登録しようとしている現在の
   * spec が履歴の現在の spec と同じでなければ、[`PartitionSpecMismatchError`] にする。
   * spec を変えるときは `alterPartition` を使う。
   */
  #registrationFor(
    name: string,
    record: CatalogRecord | undefined,
    partition: readonly PartitionDefinition[],
    fields: readonly FieldDefinition[],
    recoveredFieldIds?: TableFieldIds,
  ): { readonly partitions: PartitionHistory; readonly fieldIds?: TableFieldIds } {
    const registered = this.#tables.get(name);
    // このタブで登録済みなら、そちらが保持する ID を優先する。カタログのレコードが
    // 無い初回の登録では、復旧した未公開セグメントの Footer から読み取った ID を使う
    let fieldIds = registered?.fieldIds ?? recoveredFieldIds;
    let partitions = registered?.partitions;
    if (record !== undefined) {
      const catalogIds = catalogFieldIds(name, record);
      if (fieldIds !== undefined && !compatibleFieldIds(fieldIds, catalogIds)) {
        throw new SchemaMismatchError(name);
      }
      if (fieldIds === undefined || fieldIds.fields.length < catalogIds.fields.length) {
        fieldIds = catalogIds;
      }
      partitions ??= this.#catalogPartitionHistoryOf(name, record, fields, catalogIds);
    }
    partitions ??= partitionHistoryOf(partition);
    if (!isSamePartitionDefinition(currentPartitionOf(partitions), partition)) {
      throw new PartitionSpecMismatchError(name);
    }
    return { partitions, ...(fieldIds === undefined ? {} : { fieldIds }) };
  }

  /**
   * 初回登録時の spec 履歴を永続化し、再登録時には保存した履歴と照合する
   *
   * カタログに版が無い間は metadata.json の履歴が使えない。最初の登録で履歴を保存し、
   * 確定したファイルの書き込み時の spec を再起動後も特定できるようにする。
   */
  async #ensurePartitionHistoryForRegistration(
    name: string,
    record: CatalogRecord | undefined,
    registered: RegisteredTable | undefined,
    recovered: unknown,
    partitions: PartitionHistory,
  ): Promise<PartitionHistory> {
    if (record !== undefined || registered !== undefined) {
      return partitions;
    }
    let stored: PartitionHistory | undefined;
    if (recovered === undefined) {
      const ensured = await this.#catalog.ensurePartitionHistory(name, partitions);
      stored = ensured.history;
    } else {
      stored = await this.#catalog.loadPartitionHistory(name);
    }
    if (stored === undefined) {
      // 以前の版が確定したファイルの spec は Footer から復元できない。登録時の spec を
      // 当て直すと誤った期限で回収するおそれがあるため、自動の回収対象から外す。
      this.#unverifiedPartitionHistories.add(name);
      await this.#catalog.setPartitionHistoryUnverified(name, true);
      return partitions;
    }
    if (
      stored.currentSpecId !== partitions.currentSpecId ||
      stored.specs.length !== partitions.specs.length ||
      !stored.specs.every((spec, index) =>
        isSamePartitionDefinition(spec, partitions.specs[index] ?? []),
      )
    ) {
      throw new PartitionSpecMismatchError(name);
    }
    return stored;
  }

  /**
   * 登録しているすべてのテーブルの spec 履歴を、カタログの最新の metadata から読み直す
   *
   * 同じストアを別のタブが開き、partition spec を変更して公開している場合、このタブの
   * メモリ上の履歴は古い。古い履歴のまま commit すると、新しい spec のパスを説明できず、
   * commit が恒久的に失敗する。公開の直前にカタログと突き合わせる。
   */
  async #refreshPartitionHistories(): Promise<void> {
    // 履歴の更新は既存のキーの値だけを置き換えるため、反復中に Map の形は変わらない
    for (const table of this.#tables.keys()) {
      await this.#refreshPartitionHistory(table);
    }
  }

  /**
   * テーブル 1 つ分の spec 履歴を、カタログの最新の metadata から読み直す
   *
   * メモリ上の履歴とカタログの履歴は、先頭から一致しなければならない。どちらかが長い場合は、
   * 長いほうを使う。カタログが長ければ別のタブが公開した spec であり、メモリが長ければこの
   * タブがまだ公開していない変更である。同じ長さの場合、このタブにまだ公開していない spec の
   * 変更があればメモリ上の現在の spec を、無ければカタログの現在の spec を優先する。先頭が
   * 食い違う場合と、カタログの spec を組み立て直した結果が記録と違う場合は、
   * [`PartitionSpecMismatchError`] にする。
   */
  async #refreshPartitionHistory(name: string): Promise<void> {
    const registered = this.#tables.get(name);
    if (registered === undefined) {
      return;
    }
    const record = await this.#catalog.load(name);
    if (record === undefined) {
      return;
    }
    // カタログの metadata.json の現在のスキーマを、spec の検証に使うカラム定義として選ぶ。
    // 別のタブがカラムを追加して公開している場合、このタブが登録しているスキーマは古い。
    // 古いスキーマで検証すると、追加したカラムで作られた spec を恒久的に拒否してしまう。
    // JSON テーブルの spec は時間 transform だけであり、ソースのカラムを持たない
    const catalogIds = catalogFieldIds(name, record);
    if (!compatibleFieldIds(registered.fieldIds, catalogIds)) {
      throw new SchemaMismatchError(name);
    }
    let fields: readonly FieldDefinition[];
    let adoptedSchema: Schema | undefined;
    let schemaPublished = false;
    if (registered.kind === "scalar") {
      const memoryFields = fieldsOf(registered.schema);
      const catalogFields = userFieldsOfMetadata(record.metadataBytes);
      if (catalogFields === undefined) {
        throw new SchemaMismatchError(name);
      }
      if (isSameFieldDefinitions(memoryFields, catalogFields)) {
        fields = memoryFields;
        schemaPublished = true;
      } else if (fieldsExtend(memoryFields, catalogFields)) {
        // 別のタブがカラムを追加して公開している。カタログの現在のスキーマに合わせる
        adoptedSchema = schemaOfFieldDefinitions(catalogFields);
        fields = fieldsOf(adoptedSchema);
        schemaPublished = true;
      } else if (fieldsExtend(catalogFields, memoryFields)) {
        // このタブが、まだ公開していないカラム追加を持っている
        fields = memoryFields;
      } else {
        throw new PartitionSpecMismatchError(name);
      }
    } else {
      // 登録後に別のタブが先に公開した場合も、異なる構成で上書きしてはならない。
      await this.#ensureJsonSchemaMatches(name, record, registered.schema);
      fields = [];
    }
    const catalogHistory = this.#catalogPartitionHistoryOf(name, record, fields, catalogIds);
    // このストアが持つ履歴とカタログの履歴は、共通の先頭部分が一致しなければならない
    const memory = registered.partitions;
    const common = Math.min(memory.specs.length, catalogHistory.specs.length);
    for (let index = 0; index < common; index += 1) {
      const left = memory.specs[index];
      const right = catalogHistory.specs[index];
      if (left === undefined || right === undefined || !isSamePartitionDefinition(left, right)) {
        throw new PartitionSpecMismatchError(name);
      }
    }
    // 履歴の長いほうを使う。同じ長さの場合は、このタブがまだ公開していない変更があれば
    // メモリ上の現在の spec を優先する。カタログの現在の spec を優先すると、A→B→A の
    // ように現在の spec だけを戻した変更が commit で公開されず、エンジンの現在の spec と
    // metadata.json の default-spec-id が食い違う
    const pending = this.#pendingPartitionChanges.has(name);
    const specs =
      catalogHistory.specs.length > memory.specs.length ? catalogHistory.specs : memory.specs;
    const currentSpecId =
      pending || memory.specs.length > catalogHistory.specs.length
        ? memory.currentSpecId
        : catalogHistory.currentSpecId;
    if (
      specs !== memory.specs ||
      currentSpecId !== memory.currentSpecId ||
      adoptedSchema !== undefined
    ) {
      // 低レベル Store での照合に失敗したときも再試行できるよう、登録と書き直しの
      // 保留状態は、スキーマと spec の履歴を同期できた後にだけ更新する。
      if (registered.kind === "scalar") {
        this.#store.synchronizeTable(
          name,
          fields,
          specs,
          currentSpecId,
          adoptedSchema === undefined ? registered.fieldIds : catalogIds,
        );
      }
      if (registered.kind === "scalar" && adoptedSchema !== undefined) {
        this.#tables.set(name, {
          kind: "scalar",
          schema: adoptedSchema,
          fieldIds: catalogIds,
          defaults: registered.defaults,
          partitions: { specs, currentSpecId },
        });
        // 別のタブが広げたスキーマを取り込んだ。このタブが古いスキーマで書いた未公開の
        // セグメントは、公開する前に新しいスキーマで書き直す必要がある
        this.#pendingSchemaAdoptions.add(name);
      } else {
        this.#tables.set(name, { ...registered, partitions: { specs, currentSpecId } });
      }
    }
    // 同じ拡張を別のタブが公開済みなら、公開したファイルをもう一度書き直さない。
    // ID、スキーマ、spec の照合と同期がすべて済んでから未公開分だけを対象にする。
    if (schemaPublished && this.#pendingSchemaChanges.delete(name)) {
      this.#pendingSchemaAdoptions.add(name);
    }
  }

  /** 期限切れの判定やパーティション変更と競合しないように、登録に成功したときだけ期間を保存する */
  async #withTableRetention<Result>(
    name: string,
    retention: TableRetentionOptions | undefined,
    open: (age: number) => Promise<Result>,
  ): Promise<Result> {
    // 省略時はカタログに書き込まない。スナップショットを開いたままでも利用できる
    let release: (() => Promise<void>) | undefined;
    if (retention !== undefined) {
      release = await this.#withCatalogLockStep(() => {
        if (hasOpenCatalogReadLock(this.#catalogLock)) {
          throw new SnapshotOpenError("change table retention");
        }
        return acquireWriteLock(this.#catalogLock);
      });
    }
    try {
      const ages = await this.#catalog.loadTableRetention();
      const saved = ages.get(name);
      const age = tableMaxAgeMsOf(this.#retention, name, saved, retention);
      const effectiveAge = age ?? this.#retention.maxAgeMs;
      if (age === saved) {
        return await open(effectiveAge);
      }
      await this.#refreshPartitionHistory(name);
      const table = await open(effectiveAge);
      // 別のタブで変更してまだ公開していない spec も、共有エンジンの履歴には含まれる
      if (this.#tables.get(name)?.kind === "scalar") {
        const history = await this.#store.partitionSpecs(name);
        ensureRetentionCovers(name, history.specs, effectiveAge);
      }
      if (age === undefined) {
        ages.delete(name);
      } else {
        ages.set(name, age);
      }
      await this.#catalog.saveTableRetention(ages);
      return table;
    } finally {
      await release?.();
    }
  }

  /** テーブル 1 つ分のカタログのデータファイルを、新しいスキーマで書き直す */
  async #rewriteTableSchema(
    table: string,
    record: CatalogRecord,
    schema: Schema,
    defaults: ColumnDefaults,
    rewrittenPaths: Set<string>,
    outputPaths: Set<string>,
  ): Promise<void> {
    if (record.dataFiles.length === 0) {
      return;
    }
    const lineage = lineageOf(record, table);
    // 書き直しはパーティション単位で行う。エンジンの 1 回の書き直しは 1 パーティションだけを扱う
    const partitions = new Map<string, string[]>();
    for (const file of record.dataFiles) {
      // パーティションのディレクトリまでをキーにする。値 transform のパーティションは
      // 開始時刻を持たないため、時刻の組では区別できない
      const separator = file.relativePath.lastIndexOf("/");
      const key = file.relativePath.slice(0, separator);
      const paths = partitions.get(key) ?? [];
      paths.push(file.relativePath);
      partitions.set(key, paths);
    }
    for (const paths of partitions.values()) {
      const result = await this.#store.rewriteSegments(
        table,
        paths,
        fieldsOf(schema),
        defaults,
        lineage,
      );
      if (result.compacted === 0 || result.path === undefined) {
        throw new Error(`cannot rewrite a table for a schema change: table=${table}`);
      }
      outputPaths.add(result.path);
      // 入力の一部しか置き換えていない場合は、残った古いスキーマのファイルを公開しない。
      // 出力は先に控えてあり、呼び出し側の失敗時の後始末が退役させる
      if (result.replaced !== paths.length) {
        throw new Error(
          `cannot rewrite every input of a table for a schema change: table=${table}, inputs=${paths.length}, replaced=${result.replaced}`,
        );
      }
      for (const path of paths) {
        rewrittenPaths.add(path);
      }
    }
  }

  /**
   * テーブル 1 つ分の未公開のセグメントを、新しいスキーマで書き直す
   *
   * カタログのどの版も参照していないセグメントは、どのタブが書いたものでも、スキーマを
   * 広げて公開する前に新しいスキーマで書き直す。そのまま公開すると、古いスキーマの Parquet
   * が新しいスキーマの metadata.json に載り、`read()` がカラムを見つけられずに失敗する。
   *
   * 未公開のセグメントは行リネージを持たない。書き直すときは来歴を渡さず、出力の行 ID は
   * metadata.json の組み立てで新しいファイルとして割り当てる。
   *
   * カタログの現在の版に含まれるファイルと連番が重なるセグメントは、公開に失敗した書き換えの
   * 出力である。書き直すと行が二重になるため対象外にし、公開の直前に行う整理に任せる。
   *
   * 容量で落としたウィンドウと削除待ちのセグメントは、再公開しないため対象外にする。
   */
  async #rewriteUnpublishedSegments(
    table: string,
    snapshot: Snapshot,
    schema: Schema,
    defaults: ColumnDefaults,
    rewritePaths: UnpublishedRewritePaths,
  ): Promise<void> {
    const currentSegments = snapshot.segments.filter(
      (segment) => segment.table === table && rewritePaths.currentData.has(segment.path),
    );
    // 書き直しはパーティション単位で行う。エンジンの 1 回の書き直しは 1 パーティションだけを扱う
    const partitions = new Map<string, string[]>();
    const tables = new Set([table]);
    for (const segment of snapshot.segments) {
      const unpublished = isUnpublishedSegment(segment, {
        tables,
        retainedPaths: rewritePaths.retained,
        supersededPaths: this.#supersededSegmentPaths,
        retiredCapacityWindows: this.#retiredCapacityWindows,
        retiredFiles: rewritePaths.retired,
        currentSegments,
      });
      if (unpublished) {
        // パーティションのディレクトリまでをキーにする。値 transform のパーティションは
        // 開始時刻を持たないため、時刻の組では区別できない
        const separator = segment.path.lastIndexOf("/");
        const key = segment.path.slice(0, separator);
        const paths = partitions.get(key) ?? [];
        paths.push(segment.path);
        partitions.set(key, paths);
      }
    }
    for (const paths of partitions.values()) {
      const result = await this.#store.rewriteSegments(table, paths, fieldsOf(schema), defaults);
      if (result.compacted === 0 || result.path === undefined) {
        // データを壊さないよう、公開せずに失敗させる。呼び出し側が拡張したスキーマと
        // 既定値を渡して登録し直せば、次の commit で書き直せる
        throw new Error(
          `cannot rewrite an unpublished segment for a schema change: table=${table}, paths=${JSON.stringify(paths)}; register the table with the extended schema and its defaults before committing`,
        );
      }
      // 削除待ちの登録に失敗しても、外側の失敗時の後始末がこの出力を一覧から外せるよう、
      // 登録を待たずに控えておく
      rewritePaths.output.add(result.path);
      // エンジンが実際に確定した出力だけを削除待ちへ登録する。連番を予測すると、
      // 別のタブが同じテーブルへ追記したセグメントのパスと衝突し、その行を消しかねない。
      await this.#catalog.publishMaintenance([], new Map(), new Set([result.path]));
      rewritePaths.preRetired.add(result.path);
      // 入力の一部しか置き換えていない場合は、残った古いスキーマのセグメントを公開しない。
      // 出力は先に控えてあり、呼び出し側の失敗時の後始末が退役させる
      if (result.replaced !== paths.length) {
        throw new Error(
          `cannot rewrite every input of an unpublished segment for a schema change: table=${table}, inputs=${paths.length}, replaced=${result.replaced}, paths=${JSON.stringify(paths)}`,
        );
      }
      for (const path of paths) {
        rewritePaths.rewritten.add(path);
      }
    }
  }

  /**
   * スキーマを広げたテーブルのファイルを、新しいスキーマで書き直す
   *
   * カタログのデータファイルは、このタブがスキーマを広げたときに限り書き直す。未公開の
   * セグメントは、このタブが書いたものかどうかによらず、すべて新しいスキーマで書き直す。
   *
   * 公開はしない。呼び出し側が、返したスナップショットを閉じる。
   */
  async #rewriteSchemas(): Promise<SchemaRewriteResult> {
    // テスト専用: 書き換えの対象を取る前に、開いているセグメントを確定させた状態を作る
    await this.#beforeSchemaRewrite?.();
    const before = await this.#store.snapshotWithoutLease();
    let after: Snapshot | undefined;
    // 書き直しに成功した出力のパスである。失敗したときに退役させる対象は、このパスだけで
    // よい。before の後に現れたセグメントをすべて対象にすると、書き直しの間に別のタブが
    // 確定させたセグメントまで一覧から外し、その行を失う
    const catalogOutputPaths = new Set<string>();
    const unpublishedOutputPaths = new Set<string>();
    const preRetiredPaths = new Set<string>();
    try {
      const previousRecords = await this.#loadRecords();
      const retainedPaths = await this.#retainedPathsOf();
      // 容量で落としたウィンドウと削除待ちのファイルは、削除が完了するまで未公開の
      // セグメントとして書き換えない。書き換えると、落としたウィンドウのデータが
      // 新しい版へ再公開されるためである
      const retiredFiles = new Set(await this.#catalog.retiredFiles());
      const currentDataPaths = new Set<string>();
      for (const record of previousRecords.values()) {
        for (const path of dataPathsOf(record)) {
          currentDataPaths.add(path);
        }
      }
      // カタログのデータファイルを書き直すのは、このタブがスキーマを広げた場合だけである。
      // 別のタブが広げたスキーマを取り込んだだけなら、そのタブが書き直し済みである
      const rewrittenPaths = new Set<string>();
      for (const table of this.#pendingSchemaChanges) {
        const record = previousRecords.get(table);
        const registered = this.#tables.get(table);
        if (record !== undefined && registered?.kind === "scalar") {
          await this.#rewriteTableSchema(
            table,
            record,
            registered.schema,
            registered.defaults,
            rewrittenPaths,
            catalogOutputPaths,
          );
        }
      }
      // 未公開のセグメントは、このタブが書いたものかどうかによらず書き直す。別のタブが
      // 古いスキーマで書いたまま、このタブがスキーマを広げて公開する場合もある
      const rewrittenUnpublishedPaths = new Set<string>();
      const pending = new Set([...this.#pendingSchemaChanges, ...this.#pendingSchemaAdoptions]);
      for (const table of pending) {
        const registered = this.#tables.get(table);
        if (registered?.kind === "scalar") {
          await this.#rewriteUnpublishedSegments(
            table,
            before,
            registered.schema,
            registered.defaults,
            {
              retained: retainedPaths,
              currentData: currentDataPaths,
              rewritten: rewrittenUnpublishedPaths,
              output: unpublishedOutputPaths,
              preRetired: preRetiredPaths,
              retired: retiredFiles,
            },
          );
        }
      }
      after = await this.#store.snapshotWithoutLease();
      // カタログのファイルの書き直しの出力と、未公開セグメントの書き直しの出力を分ける。
      // 前者だけが、置き換えたファイルの行リネージを引き継ぐ。書き直しのたびに返る
      // 出力のパスで分けるため、ほかのタブが確定させたセグメントと混ざらない
      const outputs = after.segments.filter((segment) => catalogOutputPaths.has(segment.path));
      const unpublishedOutputs = after.segments.filter((segment) =>
        unpublishedOutputPaths.has(segment.path),
      );
      // スキーマの書き直しでは、入力をそのまま指定しているため、パスで置き換えを求める
      const replaced = before.segments.filter(
        (input) => currentDataPaths.has(input.path) && rewrittenPaths.has(input.path),
      );
      const replacedUnpublished = before.segments.filter((input) =>
        rewrittenUnpublishedPaths.has(input.path),
      );
      return {
        previousRecords,
        before,
        after,
        outputs,
        replaced,
        unpublishedOutputs,
        replacedUnpublished,
        preRetiredPaths,
      };
    } catch (error) {
      try {
        await after?.close();
      } catch {
        // 書き換えの失敗の原因を報告するため、閉じる失敗では上書きしない
      }
      try {
        // 書き換えた出力は、公開しないまま確定済みの一覧に残る。再起動の復旧で拾い直されない
        // よう、一覧から外して削除待ちに載せる。書き直しの途中で失敗した場合は、成功した
        // 分の出力だけが残る。後始末が失敗しても、読み取りリースだけは解放する
        await retireFailedRewriteOutputs(this.#catalog, this.#store, [
          ...catalogOutputPaths,
          ...unpublishedOutputPaths,
        ]);
      } finally {
        await before.close();
      }
      throw error;
    }
  }

  /**
   * スキーマを広げたテーブルの既存ファイルを、新しいスキーマで書き直して公開する
   *
   * 現在のスナップショットのファイルがすべて新しいスキーマになるよう、カタログのデータ
   * ファイルと未公開のセグメントをすべて書き直す。元のカタログのファイルは、過去の版が
   * 参照しなくなるまで残す。
   */
  async #rewriteSchemasAndPublish(): Promise<readonly string[]> {
    const rewrite = await this.#rewriteSchemas();
    try {
      const currentPaths = new Set<string>();
      for (const record of rewrite.previousRecords.values()) {
        for (const path of pathsOf(record)) {
          currentPaths.add(path);
        }
      }
      const replacedIds = new Set(rewrite.replaced.map((segment) => segment.id));
      const catalogSegments = [
        ...rewrite.before.segments.filter(
          (segment) => currentPaths.has(segment.path) && !replacedIds.has(segment.id),
        ),
        ...rewrite.outputs,
        ...rewrite.unpublishedOutputs,
      ];
      let published: readonly string[];
      try {
        // 置き換えた未公開セグメントは、公開と同じカタログのトランザクションで削除待ちに
        // 登録する。公開だけ済んで一覧から外す前に落ちても、次の保守で回収され、どの版も
        // 参照しないファイルとして再び公開されることはない
        published = await this.#publishCompaction(
          rewrite.previousRecords,
          combinedGetFile(rewrite.before, rewrite.after),
          catalogSegments,
          rewrite.outputs,
          rewrite.replaced,
          new Set(rewrite.replacedUnpublished.map((segment) => segment.path)),
          new Set(this.#pendingSchemaChanges),
        );
      } catch (error) {
        // 公開できなかった未公開セグメントの書き直しの出力も、一覧から外して削除待ちに載せる
        await retireFailedRewriteOutputs(
          this.#catalog,
          this.#store,
          rewrite.unpublishedOutputs.map((segment) => segment.path),
        );
        throw error;
      }
      // 削除待ちへ登録した書き直しの出力は公開できたため、削除待ちから外す
      try {
        await this.#catalog.forgetRetiredFiles([...rewrite.preRetiredPaths]);
      } catch {
        // 削除待ちから外せなくても、現在の版が参照しているうちは回収されない
      }
      // 削除待ちに登録済みの置き換え済みセグメントを、エンジンの一覧からすぐに外す。
      // 残すと、このタブの次の公開で、どの版も参照していないセグメントとして再び
      // 公開されてしまう
      await this.#finalizeSupersededSegments(
        rewrite.replacedUnpublished.map((segment) => segment.path),
      );
      return published;
    } finally {
      try {
        await rewrite.after.close();
      } finally {
        await rewrite.before.close();
      }
    }
  }

  /**
   * 公開したファイルに置き換えた未公開のセグメントを、エンジンの一覧から外して削除する
   *
   * 削除待ちへの登録は、公開と同じカタログのトランザクションで済んでいる。ここでは
   * 一覧から外して削除を依頼し、パスを控え続けるのを止める。
   *
   * 一覧から外せたことを確かめるまで、パスを控えておく。外せないまま次の公開へ進むと、
   * どのカタログの版も参照していないセグメントとして再び公開され、行が二重になる。
   */
  async #finalizeSupersededSegments(paths: readonly string[]): Promise<void> {
    for (const path of paths) {
      this.#supersededSegmentPaths.add(path);
    }
    if (this.#supersededSegmentPaths.size === 0) {
      return;
    }
    const pending = [...this.#supersededSegmentPaths];
    // finalize は一覧から外して削除を依頼する。失敗した場合は、次に公開するときに再試行する
    await this.#store.finalize(pending);
    for (const path of pending) {
      this.#supersededSegmentPaths.delete(path);
    }
  }

  /** カタログの書き込みロックの下で、新しい版、期限切れの版、削除待ち、容量で落としたウィンドウの記録を原子的に更新する */
  async #publishAndExpire(
    publications: readonly CatalogPublication[],
    unusedPaths: ReadonlySet<string> = new Set(),
    retiredCapacityWindows?: readonly RetiredCapacityWindow[],
  ): Promise<void> {
    const records = publications.map(({ record }) => record);
    const expiredVersions = new Map<string, number[]>();
    const candidates = new Set(unusedPaths);
    // メタデータの生成中に期限を過ぎても、そこに載せた版を同じ公開で外してはならない。
    // 書き込みロックの下で既に判定した結果を使い、ここでは時刻を取り直さない。
    for (const { record, expired } of publications) {
      if (expired.length > 0) {
        expiredVersions.set(
          record.table,
          expired.map((version) => version.version),
        );
        for (const version of expired) {
          for (const file of version.dataFiles) {
            candidates.add(file.relativePath);
          }
          for (const path of deletionVectorPathsOf(version)) {
            candidates.add(path);
          }
        }
      }
    }
    if (candidates.size > 0) {
      // 新しい版と、引き続き読めるすべての版が参照するファイルを回収候補から外す。
      const keepFiles = (record: CatalogRecord): void => {
        for (const file of record.dataFiles) {
          candidates.delete(file.relativePath);
        }
        for (const path of deletionVectorPathsOf(record)) {
          candidates.delete(path);
        }
      };
      const published = new Set<string>();
      for (const { record, retained } of publications) {
        published.add(record.table);
        keepFiles(record);
        for (const version of retained) {
          keepFiles(version);
        }
      }
      // 新しい版を公開しないテーブルでは、現行版を含む履歴をそのまま残す。
      for (const table of await this.#catalog.listTables()) {
        if (!published.has(table)) {
          for (const version of await this.#catalog.listVersions(table)) {
            keepFiles(version);
          }
        }
      }
    }
    if (records.length > 0 || candidates.size > 0 || retiredCapacityWindows !== undefined) {
      await this.#catalog.publishMaintenance(
        records,
        expiredVersions,
        candidates,
        retiredCapacityWindows,
      );
    }
    // spec だけの変更は削除の版でも公開する。公開後も変更を残すと、別のタブが公開した
    // 新しい spec を巻き戻してしまう。カラム追加を伴う変更は、削除ではまだ公開せず、
    // 書き直しを公開した commit またはコンパクションがスキーマと一緒に保留を解く。
    for (const record of records) {
      if (!this.#pendingSchemaChanges.has(record.table)) {
        this.#pendingPartitionChanges.delete(record.table);
      }
    }
  }

  /** 公開済みのスキーマで削除の版を作るときに使える spec の履歴を返す */
  #partitionsForDeletion(
    record: CatalogRecord,
    registered: PartitionHistory | undefined,
  ): PartitionHistory {
    // 未公開のカラムを参照する spec は、古いスキーマには記録できない。現在の spec だけを
    // 戻しても、履歴にそのカラムを参照する spec が残るため、履歴ごとカタログに合わせる。
    if (registered !== undefined && !this.#pendingSchemaChanges.has(record.table)) {
      return registered;
    }
    const history = partitionHistoryOfMetadata(record.metadataBytes);
    if (history === undefined) {
      throw new PartitionSpecMismatchError(record.table);
    }
    return history;
  }

  /** カタログに保存された、容量で落とした時間ウィンドウを読み直す */
  async #refreshRetiredCapacityWindows(): Promise<void> {
    const windows = await this.#catalog.loadRetiredCapacityWindows();
    this.#retiredCapacityWindows.clear();
    for (const window of windows) {
      this.#retiredCapacityWindows.set(capacityWindowKeyOf(window), window);
    }
  }

  /** 時計が戻った再起動では、追記を受け付ける前に、容量削除の対象を復旧したファイルに絞る */
  async #recoverRetiredCapacityWindows(): Promise<void> {
    const windows = await this.#catalog.loadRetiredCapacityWindows();
    if (windows.length === 0) {
      return;
    }
    const histories = new Map<string, PartitionHistory>();
    for (const table of new Set(windows.map((window) => window.table))) {
      const record = await this.#catalog.load(table);
      const history =
        record === undefined ? undefined : partitionHistoryOfMetadata(record.metadataBytes);
      if (history === undefined) {
        throw new PartitionSpecMismatchError(table);
      }
      histories.set(table, history);
    }
    const { completed, reopened } = partitionRetiredCapacityWindows(
      windows,
      histories,
      await this.#store.maintenanceClock(),
    );
    if (reopened.size === 0) {
      return;
    }
    // ワーカーを起動し直した時点では、以前の未確定のセグメントはもうない。孤立ファイルの
    // 回収を実行できなかった場合も、復旧したセグメントを次の commit で再公開させない。
    const paths = await this.#collectExpiredSegmentPaths(
      histories,
      new Map(),
      reopened,
      partitionWindowOf,
    );
    // 途中で停止しても再試行できるよう、削除待ちへの登録とウィンドウの解除を同時に行う。
    await this.#publishAndExpire([], paths, completed);
  }

  /**
   * 容量の上限を超えていれば、落とす最も古い完了済みの時間ウィンドウを選ぶ
   *
   * 時間による期限切れで落とすファイルも同時に集める。上限以下ならファイルを走査しない。
   */
  #selectCapacityWindow(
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

  /**
   * 時間で期限切れになるセグメントと、容量で落とすセグメントのパスを集める
   *
   * カタログのファイルだけを消すと、次の commit で未公開のセグメントが再公開される。
   * 確定済みの一覧から外す対象を、エンジンの一覧から求める。
   */
  async #collectExpiredSegmentPaths(
    histories: ReadonlyMap<string, PartitionHistory | undefined>,
    deadlines: ReadonlyMap<string, bigint>,
    capacityWindows: RetiredCapacityWindowLookup,
    windowOf: PartitionWindowResolver,
  ): Promise<Set<string>> {
    if (deadlines.size === 0 && capacityWindows.size === 0) {
      return new Set();
    }
    const snapshot = await this.#store.snapshotWithoutLease();
    try {
      return expiredSegmentPathsOf(
        snapshot.segments,
        histories,
        deadlines,
        capacityWindows,
        windowOf,
      );
    } finally {
      await snapshot.close();
    }
  }

  /**
   * 期限切れパーティションと、容量の上限を超えた古いパーティションを、新しい Iceberg の
   * スナップショットから外す
   *
   * 時間による期限切れと容量による削除は同じ保守でまとめて公開する。容量による削除は
   * 1 回の保守で 1 つの時間ウィンドウに絞り、削除するファイルと書き換えるメタデータの量を
   * 抑える。上限を下回るまで複数回の保守が必要になることがある。
   *
   * `allowCapacity` が false の場合は新しい容量のウィンドウを選ばない。容量で落とした
   * ウィンドウのうち、まだエンジンにセグメントが残っているものは、次の保守で同じウィンドウの
   * セグメントを確定済みの一覧から外す。
   */
  async #expireData(allowCapacity = true): Promise<void> {
    // 別のタブで保存した期間も、まだ開いていないテーブルの期間も反映する
    const ages = await this.#catalog.loadTableRetention();
    const { maxAgeMs, maxBytes } = this.#retention;
    const clock = await this.#store.maintenanceClock();
    const logicalWallMs = BigInt(clock.wallMs) + BigInt(clock.elapsedMs);
    const timeGracePassed =
      clock.elapsedMs >= maxAgeMs || [...ages.values()].some((age) => clock.elapsedMs >= age);
    // 別のタブが容量で落としたウィンドウも、このタブの保守で退役させる
    await this.#refreshRetiredCapacityWindows();
    // 容量の上限がなく、どのテーブルも起動後の猶予を過ぎていなければ、ファイルやカタログを
    // 走査しない。容量の上限がある場合は、上限を超えていないかを確かめるために読む
    if (
      (maxBytes === undefined || !allowCapacity) &&
      !timeGracePassed &&
      this.#retiredCapacityWindows.size === 0
    ) {
      return;
    }
    // 初回の commit で確定したファイルは、まだカタログに版がない段階で期限を判定する。
    // 登録時の履歴を先に集め、このタブで開いていないテーブルだけカタログから補う。
    const currents = new Map<string, CatalogRecord | undefined>();
    const histories = new Map<string, PartitionHistory | undefined>();
    for (const [table, registered] of this.#tables) {
      histories.set(table, registered.partitions);
    }
    for (const table of await this.#catalog.listTables()) {
      const current = await this.#catalog.load(table);
      currents.set(table, current);
      if (!histories.has(table) && current !== undefined) {
        histories.set(table, partitionHistoryOfMetadata(current.metadataBytes));
      }
    }
    const specOf = (table: string, specId: number): readonly PartitionDefinition[] | undefined =>
      histories.get(table)?.specs[specId];
    // 同じ保守の中で同じファイルを何度も解析しない。記録と spec ID を含むキーにして、
    // パスだけの一致で別の spec や記録の食い違いを隠さない。
    const windowCache = new Map<string, ReturnType<PartitionWindowResolver>>();
    const windowOf: PartitionWindowResolver = (file, fileSpecOf, table) => {
      const key = `${table ?? ""}\u0000${file.relativePath}\u0000${file.partitionSpecId ?? ""}\u0000${file.partitionStartMs ?? ""}`;
      if (windowCache.has(key)) {
        return windowCache.get(key);
      }
      const window = partitionWindowOf(file, fileSpecOf, table);
      windowCache.set(key, window);
      return window;
    };

    // 初回の公開前も含め、起動後の猶予を過ぎたテーブルの締め切りを求める。
    const deadlines = new Map<string, bigint>();
    for (const table of histories.keys()) {
      if (!this.#unverifiedPartitionHistories.has(table)) {
        const deadline = expiryCutoffOf(ages.get(table) ?? maxAgeMs, clock);
        if (deadline !== undefined) {
          deadlines.set(table, deadline);
        }
      }
    }

    // 容量の上限を超えていれば、最も古い完了済みの時間ウィンドウを 1 つだけ選ぶ
    const capacityWindow = this.#selectCapacityWindow(
      currents,
      deadlines,
      specOf,
      maxBytes,
      allowCapacity,
      logicalWallMs,
      windowOf,
      this.#unverifiedPartitionHistories,
    );
    // 時間で期限切れにするエンジンのセグメントと、容量で落としたウィンドウのセグメントを
    // 確定済みの一覧から外す。カタログのファイルだけを消すと、次の commit で未公開の
    // セグメントが再公開される
    const capacityWindows =
      capacityWindow === undefined
        ? this.#retiredCapacityWindows
        : new Set(this.#retiredCapacityWindows.keys()).add(capacityWindowKeyOf(capacityWindow));
    const expiredSegments = await this.#collectExpiredSegmentPaths(
      histories,
      deadlines,
      capacityWindows,
      windowOf,
    );
    const newlyExpiredBeforeFirstPublication = new Set<string>();
    for (const path of expiredSegments) {
      const partition = parseSealedSegmentPath(path);
      if (
        partition !== undefined &&
        this.#tables.has(partition.table) &&
        !currents.has(partition.table)
      ) {
        this.#expiredBeforeFirstPublication.add(partition.table);
        newlyExpiredBeforeFirstPublication.add(partition.table);
      }
    }
    for (const table of newlyExpiredBeforeFirstPublication) {
      await this.#catalog.setExpiredBeforeFirstPublication(table, true);
    }

    // 時間と容量による削除をテーブルごとに 1 つの版へまとめる。現行版のパスだけでは、
    // 過去版にしかないファイルや、版の間で開始時刻の記録が食い違うファイルを判定できない。
    const publications: CatalogPublication[] = [];
    for (const [table, current] of currents) {
      const deadline = deadlines.get(table);
      const capacity = capacityWindow?.table === table ? capacityWindow : undefined;
      if (current !== undefined && (deadline !== undefined || capacity !== undefined)) {
        const history = histories.get(table);
        const expiredFile: ExpiredFilePredicate = (file) => {
          const window = windowOf(file, (specId) => history?.specs[specId], table);
          return (
            isWindowExpired(window, deadline) ||
            (window !== undefined &&
              capacity !== undefined &&
              window.specId === capacity.specId &&
              window.startMs === capacity.startMs)
          );
        };
        const result = await this.#expireTableFiles(table, current, expiredFile, history);
        if (result !== undefined) {
          publications.push(result);
        }
      }
    }
    let retiredCapacityWindows: readonly RetiredCapacityWindow[] | undefined;
    if (
      capacityWindow !== undefined &&
      publications.some(({ record }) => record.table === capacityWindow.table)
    ) {
      const key = capacityWindowKeyOf(capacityWindow);
      if (!this.#retiredCapacityWindows.has(key)) {
        const startMs = Number(capacityWindow.startMs);
        // パスと記録の照合で安全な整数に限られているが、壊れた記録で誤った削除を
        // 避けるよう、ここでも安全な整数であることを確かめる。
        if (!Number.isSafeInteger(startMs)) {
          throw new RangeError(
            `invalid capacity window start time: table=${capacityWindow.table}, specId=${capacityWindow.specId}, startMs=${capacityWindow.startMs}`,
          );
        }
        this.#retiredCapacityWindows.set(key, {
          table: capacityWindow.table,
          specId: capacityWindow.specId,
          startMs,
        });
        retiredCapacityWindows = [...this.#retiredCapacityWindows.values()];
      }
    }
    if (!allowCapacity && this.#retiredCapacityWindows.size > 0) {
      // commit の 2 回目の判定では、commit が開いているセグメントをすべて確定させている。
      // ここまでで残っている容量のウィンドウのセグメントは削除待ちへ登録し終えている。
      // 登録に失敗した場合はカタログの記憶が残り、次の保守で再試行する
      this.#retiredCapacityWindows.clear();
      retiredCapacityWindows = [];
    }
    if (
      publications.length > 0 ||
      expiredSegments.size > 0 ||
      retiredCapacityWindows !== undefined
    ) {
      // 期限切れの版を外す処理と、参照を失ったファイルの削除待ちへの登録を一緒に行う。
      await this.#publishAndExpire(publications, expiredSegments, retiredCapacityWindows);
    }
  }

  /**
   * テーブルのカタログの版から、期限切れまたは容量で落とすデータファイルを外した新しい版を
   * 組み立てる
   *
   * `expiredFile` は現行版と過去版の両方に使う。現在の版に期限切れデータがなくても、古い版が
   * そのデータを参照していることがある。期限切れのデータを含む版は、履歴の保持設定より優先して
   * 外す。
   */
  async #expireTableFiles(
    table: string,
    current: CatalogRecord,
    expiredFile: ExpiredFilePredicate,
    history: PartitionHistory | undefined,
  ): Promise<CatalogPublication | undefined> {
    // 保守用のスナップショットを組み立てられないテーブルは対象外にする
    if (!canMaintainRecord(current)) {
      return undefined;
    }
    const versions = partitionSnapshotsByData(await this.#catalog.listVersions(table), expiredFile);
    if (versions.expired.length === 0) {
      return undefined;
    }
    // 先に期限切れの版を外さないと、本来残せる版を保持数の枠から追い出してしまう。
    const snapshots = this.#previousVersions(versions.retained);
    const removed = new Set(current.dataFiles.filter(expiredFile).map((file) => file.relativePath));
    // 未公開セグメントの期限判定にはエンジンの履歴が要るが、期限切れの版はまだ
    // 書き直し前のスキーマで作るため、公開できる履歴だけを記録する。
    const partitions = this.#partitionsForDeletion(current, history);
    const args = [
      snapshots.retained,
      currentPartitionOf(partitions),
      partitions.specs,
      partitions.currentSpecId,
    ] as const;
    const record =
      removed.size > 0
        ? await buildDeleteSnapshot(current, removed, ...args)
        : await buildHistorySnapshot(current, ...args);
    return {
      record,
      retained: snapshots.retained,
      expired: [...versions.expired, ...snapshots.expired],
    };
  }

  /** 次の版の公開に使う過去版の保持判定 */
  #previousVersions(versions: readonly CatalogRecord[]): SnapshotHistory<CatalogRecord> {
    const snapshotRetention = this.#snapshotRetention;
    if (snapshotRetention === false) {
      return { retained: versions, expired: [] };
    }
    return partitionPreviousSnapshots(
      versions,
      lastUpdatedMsOf,
      snapshotRetention.minCount,
      snapshotRetention.maxAgeMs,
      Date.now(),
    );
  }

  /** 参照を外したファイルを削除し、削除が済んだものだけを再試行の対象から外す */
  /** 初回公開前に期限切れで除いた記録を、空の初版を公開できた後に解除する */
  async #clearExpiredBeforeFirstPublication(
    publications: readonly CatalogPublication[],
  ): Promise<void> {
    for (const { record } of publications) {
      if (this.#expiredBeforeFirstPublication.delete(record.table)) {
        await this.#catalog.setExpiredBeforeFirstPublication(record.table, false);
      }
    }
  }

  async #reclaimFiles(): Promise<void> {
    const retiredFiles = await this.#catalog.retiredFiles();
    if (retiredFiles.length === 0) {
      return;
    }
    // 書き直した出力や、公開できなかった出力は削除待ちへ登録する。公開済みの出力が
    // まだ削除待ちに残っていても、どの版も参照しなくなってから回収する
    const retainedPaths = await this.#allRetainedPathsOf();
    const pending = retiredFiles.filter((path) => !retainedPaths.has(path));
    if (pending.length === 0) {
      return;
    }
    const sealed = pending.filter((path) => parseSealedSegmentPath(path) !== undefined);
    const puffin = pending.filter((path) => isDeletionVectorPath(path));
    let deleted: readonly string[];
    try {
      deleted = [
        ...(await this.#store.reclaimFiles(sealed)),
        ...(await this.#store.deleteFiles(puffin)),
      ];
    } catch (error) {
      // 別のタブがコンパクション中だと、確定済みの一覧を外せない。公開は済んでいるため
      // コミット自体を失敗にせず、次の保守で再試行する
      if (isCompactionInProgress(error)) {
        return;
      }
      throw error;
    }
    await this.#catalog.forgetRetiredFiles(deleted);
  }

  /** カタログの全テーブルについて、どの版かが参照しているファイルを返す */
  async #allRetainedPathsOf(): Promise<Set<string>> {
    const paths = new Set<string>();
    for (const table of await this.#catalog.listTables()) {
      for (const record of await this.#catalog.listVersions(table)) {
        for (const path of dataPathsOf(record)) {
          paths.add(path);
        }
        for (const file of record.deleteFiles ?? []) {
          paths.add(file.puffinRelativePath);
        }
      }
    }
    return paths;
  }

  /** 自動コミットを無効にしている場合も、既存データの回収は進める */
  async #runRetention(): Promise<void> {
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("expire data");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      // 期限切れの判定に使う spec の履歴を、公開の前に読み直す。別のタブが spec を
      // 公開していると、古い履歴ではパーティションの終了時刻を決められない
      await this.#refreshPartitionHistories();
      await this.#expireData();
      await this.#reclaimFiles();
    } finally {
      await release();
    }
  }

  /**
   * 置き換えたファイルの来歴と、引き継ぐ削除ベクターを求める
   *
   * 書き直したファイルには、元のファイルの先頭の行 ID を引き継ぎ、データ sequence number を
   * 新しい版にする。削除ベクターは、置き換えたファイルを参照するものを新しいファイルへ移す。
   */
  async #replacedArtifacts(
    table: string,
    previous: CatalogRecord | undefined,
    version: number,
    outputs: readonly SegmentInfo[],
    replaced: readonly SegmentInfo[],
  ): Promise<{
    readonly rewrittenFiles: Map<string, { firstRowId: bigint; dataSequenceNumber: number }>;
    readonly deleteFiles: readonly CatalogDeleteFile[] | undefined;
  }> {
    const rewrittenFiles = rewrittenFilesOf(previous, outputs, replaced, version);
    const replacedPaths = new Set(replaced.map((segment) => segment.path));
    let deleteFiles: readonly CatalogDeleteFile[] | undefined;
    if ((previous?.deleteFiles?.length ?? 0) > 0) {
      const carried = (previous?.deleteFiles ?? []).filter(
        (file) => !replacedPaths.has(file.referencedDataFile),
      );
      const rewritten = await buildCompactionDeletionVectors({
        encryption: this.#encryption,
        directory: this.#directory,
        table,
        version,
        previous,
        outputs,
        replaced,
      });
      deleteFiles = [...carried, ...rewritten];
    }
    return { rewrittenFiles, deleteFiles };
  }

  /** コンパクション後のカタログを公開する。失敗した場合は rewrite の出力を一覧から外す */
  async #publishCompaction(
    previousRecords: ReadonlyMap<string, CatalogRecord>,
    getFile: (segment: SegmentInfo) => Promise<File>,
    catalogSegments: readonly SegmentInfo[],
    outputs: readonly SegmentInfo[],
    replaced: readonly SegmentInfo[],
    retiredPaths: ReadonlySet<string> = new Set(),
    schemaChangedTables: ReadonlySet<string> = new Set(),
  ): Promise<readonly string[]> {
    const publishedTables: string[] = [];
    try {
      const publications: CatalogPublication[] = [];
      for (const [table, registered] of this.#tables) {
        const previous = previousRecords.get(table);
        const previousPaths = dataPathsOf(previous);
        const segments = catalogSegments.filter((segment) => segment.table === table);
        // セグメントの一覧が変わっていないテーブルは、新しいバージョンを作らない
        const unchanged =
          previousPaths.size === segments.length &&
          segments.every((segment) => previousPaths.has(segment.path));
        if (!unchanged) {
          const version = (previous?.version ?? 0) + 1;
          const tableSnapshot: Snapshot = {
            segments,
            getFile,
            close: () => Promise.resolve(),
          };
          const replacedOfTable = replaced.filter((segment) => segment.table === table);
          const outputsOfTable = outputs.filter((segment) => segment.table === table);
          // スキーマを広げたテーブルは、置き換えるデータファイルが 0 件でも replace の版を
          // 作る。append のままでは Iceberg のスキーマ拡張の検証に通らない
          publications.push(
            await this.#buildCommitRecord(
              table,
              registered,
              tableSnapshot,
              version,
              previous,
              replacedOfTable,
              outputsOfTable,
              schemaChangedTables.has(table) && previous !== undefined,
            ),
          );
          publishedTables.push(table);
        }
      }
      if (publications.length > 0 || retiredPaths.size > 0) {
        // 置き換えた未公開セグメントは、新しい版の公開と同じトランザクションで
        // 削除待ちに登録する
        await this.#publishAndExpire(publications, retiredPaths);
      }
      return publishedTables;
    } catch (error) {
      // カタログを公開できなかったため、rewrite の出力を一覧から外して元の状態に戻す。
      // 一覧から外すだけでは再起動の復旧で拾い直されるため、削除待ちにも載せる
      const outputPaths = outputs.map((segment) => segment.path);
      await retireFailedRewriteOutputs(this.#catalog, this.#store, outputPaths);
      throw error;
    }
  }

  /** カタログのすべてのバージョンが参照する相対パスを返す */
  async #retainedPathsOf(): Promise<Set<string>> {
    const paths = new Set<string>();
    for (const table of this.#tables.keys()) {
      for (const record of await this.#catalog.listVersions(table)) {
        for (const path of dataPathsOf(record)) {
          paths.add(path);
        }
      }
    }
    return paths;
  }

  /** コミット 1 回分の、テーブル 1 つ分のレコードを組み立てる */
  async #buildCommitRecord(
    table: string,
    registered: RegisteredTable,
    snapshot: Snapshot,
    version: number,
    previous: CatalogRecord | undefined,
    replaced: readonly SegmentInfo[],
    outputs: readonly SegmentInfo[],
    schemaChanged: boolean,
  ): Promise<CatalogPublication> {
    // スキーマを広げた公開は、置き換えるファイルが 0 件でも operation を replace に
    // する。append のままだと、カタログのスキーマと食い違うため、Iceberg のスナップショットを
    // 組み立てられない (データファイルが 1 つも無いテーブルでは置き換えも 0 件になる)
    if (replaced.length === 0 && !schemaChanged) {
      return this.#buildRecord(table, registered, snapshot, version);
    }
    const { rewrittenFiles, deleteFiles } = await this.#replacedArtifacts(
      table,
      previous,
      version,
      outputs,
      replaced,
    );
    return this.#buildRecord(
      table,
      registered,
      snapshot,
      version,
      replaced,
      rewrittenFiles,
      deleteFiles,
    );
  }

  /** テーブルのスキーマに応じた Iceberg のレコードを組み立てる */
  async #buildRecord(
    table: string,
    registered: RegisteredTable,
    snapshot: Snapshot,
    version: number,
    replaced?: readonly SegmentInfo[],
    rewrittenFiles?: ReadonlyMap<
      string,
      { readonly firstRowId: bigint; readonly dataSequenceNumber: number }
    >,
    deleteFilesOverride?: readonly CatalogDeleteFile[],
  ): Promise<CatalogPublication> {
    const versions = await this.#catalog.listVersions(table);
    // カタログに実在し、公開後も参照できる過去版だけを metadata に載せる。
    const latestMetadata = versions.at(-1);
    const snapshots = this.#previousVersions(versions);
    const deletedFiles =
      replaced === undefined || latestMetadata === undefined
        ? []
        : latestMetadata.dataFiles.filter((file) =>
            replaced.some((segment) => segment.path === file.relativePath),
          );
    let deleteFilesForBuild = deleteFilesOverride;
    if (
      deleteFilesForBuild === undefined &&
      replaced === undefined &&
      latestMetadata?.deleteFiles !== undefined
    ) {
      deleteFilesForBuild = latestMetadata.deleteFiles;
    }
    if (deleteFilesForBuild !== undefined) {
      // 公開する前に、参照するデータファイル・cardinality・Puffin 内の範囲を確かめる。
      // 壊れた削除ベクターを Iceberg のカタログへ出さない
      validateDeletionVectors(
        table,
        deleteFilesForBuild,
        deletionVectorDataFilesOf(snapshot.segments, latestMetadata?.dataFiles),
      );
    }
    const record = toIcebergCatalogRecord(
      await buildIcebergFromFields({
        directory: this.#directory,
        encryption: this.#encryption,
        table,
        snapshot,
        version,
        ...registeredSchemaOf(registered),
        ...(latestMetadata === undefined ? {} : { previous: latestMetadata }),
        retained: snapshots.retained,
        ...(rewrittenFiles === undefined ? {} : { rewrittenFiles }),
        ...(deleteFilesForBuild === undefined ? {} : { deleteFiles: deleteFilesForBuild }),
        ...(replaced === undefined
          ? {}
          : {
              operation: "replace" as const,
              deleted: deletedFilesOf(replaced),
              deletedFiles,
            }),
        // 既存ファイルの shredding 構成を、再起動後も照合できるよう metadata に残す
        properties: shreddingPropertiesOf(registered),
        // 現在の spec と履歴の両方を渡す。spec を変えたテーブルでは、古い spec の
        // データファイルも作成時の spec の manifest に載せる
        partition: currentPartitionOf(registered.partitions),
        partitions: registered.partitions.specs,
        defaultSpecId: registered.partitions.currentSpecId,
      }),
    );
    return { record, ...snapshots };
  }

  /**
   * 追加した行を確定し、変更のあったテーブルだけを Iceberg のカタログへ公開する
   *
   * エンジンが確定したセグメントを、そのままテーブルのデータファイルとして扱う。
   * カタログのファイル一覧と変わらない場合は、カタログを更新しない。
   *
   * カタログの読み書きは排他ロックで直列化する。読み取り中の snapshot がある間は、
   * その snapshot が閉じるまでコミットを待たせる。
   *
   * OPFS へのコミットが成功しても、カタログの公開に失敗した場合はリジェクトする。
   * そのデータは同じセッションの次の自動コミットまたは明示的な commit で、保持対象なら
   * 公開を再試行する。
   * 公開できていないデータは、ストアを閉じたときや再起動したときの GC で削除されることがある。
   */
  async commit(): Promise<void> {
    // このストアの snapshot を開いたままだと、自分が保持している共有ロックを待ち続ける。
    // 呼び出し側が閉じられるよう、待たずにエラーにする。検査と取得は直列化する
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("commit");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      // 別のタブが公開した partition spec を、公開の前に取り込む。古い履歴のままだと、
      // 新しい spec のパスを説明できず、このタブの commit が永久に失敗する
      await this.#refreshPartitionHistories();
      // 新しい書き込みが容量不足でも、先に不要なファイルの回収を試す。
      await this.#expireData();
      await this.#reclaimFiles();
      await this.#store.commit();
      // コミットで確定したファイルも、公開前に期限を判定する。容量による削除は 1 回の
      // commit で 1 ウィンドウに抑えるため、2 回目の判定では新しいウィンドウを選ばない
      await this.#expireData(false);
      await this.#reclaimFiles();
      // スキーマを広げたテーブルは、既存のファイルを書き直し、通常のコミットと同じ 1 つの版にまとめる
      const schemaRewrite =
        this.#pendingSchemaChanges.size > 0 || this.#pendingSchemaAdoptions.size > 0
          ? await this.#rewriteSchemas()
          : undefined;
      let previousRecords: ReadonlyMap<string, CatalogRecord>;
      if (schemaRewrite === undefined) {
        previousRecords = await this.#loadRecords();
      } else {
        const { before, after, previousRecords: records } = schemaRewrite;
        try {
          await before.close();
        } finally {
          await after.close();
        }
        previousRecords = records;
      }
      // 書き直して置き換えたファイルは、この版のデータファイルに含めない。カタログの
      // データファイルとして置き換えたものは DELETED として別に渡し、未公開のセグメントは
      // 公開しないまま一覧から外す
      const replacedPaths = new Set((schemaRewrite?.replaced ?? []).map((segment) => segment.path));
      const supersededPaths = new Set(
        (schemaRewrite?.replacedUnpublished ?? []).map((segment) => segment.path),
      );
      const outputsByTable = new Map<string, SegmentInfo[]>();
      for (const segment of schemaRewrite?.outputs ?? []) {
        const outputs = outputsByTable.get(segment.table) ?? [];
        outputs.push(segment);
        outputsByTable.set(segment.table, outputs);
      }
      const replacedByTable = new Map<string, SegmentInfo[]>();
      for (const segment of schemaRewrite?.replaced ?? []) {
        const replaced = replacedByTable.get(segment.table) ?? [];
        replaced.push(segment);
        replacedByTable.set(segment.table, replaced);
      }
      const retainedPaths = await this.#retainedPathsOf();
      // 削除待ちのファイルは、削除が完了するまで公開対象にしない。コンパクション中で
      // 回収が後回しになった場合も、退役したウィンドウのセグメントを再公開しないためである
      const retiredFiles = new Set(await this.#catalog.retiredFiles());
      const snapshot = await this.#store.snapshot();
      // 公開した後に一覧から外す、置き換え済みの未公開セグメントのパス
      let supersededInputPaths: readonly string[] = [];
      try {
        // どのバージョンにもないセグメントのうち、現在のカタログのセグメントと連番が重なるものは、
        // カタログ公開前に落ちた rewrite の出力である。現在のスナップショットを二重に公開しないよう、
        // 一覧から外す。追記されたセグメントは連番が後ろに続くため、ここには含まれない
        const currentSegments = snapshot.segments.filter((segment) =>
          dataPathsOf(previousRecords.get(segment.table)).has(segment.path),
        );
        const uncoveredSegments = snapshot.segments.filter(
          (segment) => !retainedPaths.has(segment.path),
        );
        // このコミットのスキーマの書き換えで作った出力は、これから公開する正規のファイルである。
        // 過去に落ちた書き換えの出力だけを、カタログのセグメントと重なるものとして整理する
        const rewriteOutputPaths = new Set(
          [...(schemaRewrite?.outputs ?? []), ...(schemaRewrite?.unpublishedOutputs ?? [])].map(
            (segment) => segment.path,
          ),
        );
        const covered = uncoveredSegments.filter(
          (segment) =>
            !rewriteOutputPaths.has(segment.path) &&
            !supersededPaths.has(segment.path) &&
            !this.#supersededSegmentPaths.has(segment.path) &&
            currentSegments.some((current) => rangesOverlap(current, segment)),
        );
        const coveredIds = new Set(covered.map((segment) => segment.id));
        const coveredPaths = covered.map((segment) => segment.path);
        if (coveredPaths.length > 0) {
          await this.#publishAndExpire([], new Set(coveredPaths));
        }

        const publications: CatalogPublication[] = [];
        for (const [table, registered] of this.#tables) {
          const previous = previousRecords.get(table);
          const previousPaths = dataPathsOf(previous);
          // 現在のスナップショットと、まだどのバージョンにもないセグメントだけを公開する。
          // 古いスナップショットだけが参照するセグメントは、そのスナップショットのものとして残す
          const segments = snapshot.segments.filter((segment) => {
            if (segment.table !== table) {
              return false;
            }
            const { path } = segment;
            // スキーマの書き換えで置き換えた入力は、DELETED のエントリーとして別に渡す
            // か、未公開のセグメントとして公開せずに一覧から外す
            if (
              replacedPaths.has(path) ||
              supersededPaths.has(path) ||
              this.#supersededSegmentPaths.has(path) ||
              (retiredFiles.has(path) && !previousPaths.has(path) && !rewriteOutputPaths.has(path))
            ) {
              return false;
            }
            if (previousPaths.has(path)) {
              return true;
            }
            return !retainedPaths.has(path) && !coveredIds.has(segment.id);
          });
          const currentPaths = new Set(segments.map((segment) => segment.path));
          const unchanged =
            previousPaths.size === currentPaths.size &&
            [...currentPaths].every((path) => previousPaths.has(path));
          // スキーマや partition spec が変わったテーブルは、ファイルの一覧が変わらなくても
          // 新しい版を作る。spec の変更は、データファイルを変えずに metadata.json の
          // partition-specs と default-spec-id を更新する
          const schemaChanged = this.#pendingSchemaChanges.has(table) && previous !== undefined;
          const partitionChanged =
            this.#pendingPartitionChanges.has(table) && previous !== undefined;
          const expiredBeforeFirstPublication =
            previous === undefined && this.#expiredBeforeFirstPublication.has(table);
          if (!unchanged || schemaChanged || partitionChanged || expiredBeforeFirstPublication) {
            const tableSnapshot: Snapshot = {
              segments,
              getFile: snapshot.getFile,
              close: () => Promise.resolve(),
            };
            const version = (previous?.version ?? 0) + 1;
            publications.push(
              await this.#buildCommitRecord(
                table,
                registered,
                tableSnapshot,
                version,
                previous,
                replacedByTable.get(table) ?? [],
                outputsByTable.get(table) ?? [],
                schemaChanged,
              ),
            );
          }
        }
        if (publications.length > 0 || supersededPaths.size > 0) {
          // 置き換えた未公開セグメントは、新しい版の公開と同じトランザクションで
          // 削除待ちに登録する。公開だけ済んで一覧から外す前に落ちても、次の保守で
          // 回収され、どの版も参照しないファイルとして再び公開されることはない
          await this.#publishAndExpire(publications, supersededPaths);
          await this.#clearExpiredBeforeFirstPublication(publications);
        }
        // 公開したため、書き直して置き換えた未公開のセグメントは一覧から外す。削除待ちへの
        // 登録は公開と同じトランザクションで済んでいる。一覧に残すと、このタブの次の
        // commit で、どの版も参照していないセグメントとして再び公開される
        supersededInputPaths = (schemaRewrite?.replacedUnpublished ?? []).map(
          (segment) => segment.path,
        );
        // 公開できたため、スキーマの書き換えと spec の変更を完了する
        this.#pendingSchemaChanges.clear();
        this.#pendingSchemaAdoptions.clear();
        this.#pendingPartitionChanges.clear();
      } catch (error) {
        // 公開できなかった書き換えの出力は、確定済みの一覧から外したうえで削除待ちに載せる。
        // 一覧から外すだけでは、再起動の復旧で完全なファイルとして拾い直され、
        // 次のコミットで追記ファイルとして公開されて行が二重になる
        const outputPaths = [
          ...(schemaRewrite?.outputs ?? []),
          ...(schemaRewrite?.unpublishedOutputs ?? []),
        ].map((segment) => segment.path);
        await retireFailedRewriteOutputs(this.#catalog, this.#store, outputPaths);
        throw error;
      } finally {
        await snapshot.close();
      }
      // 削除待ちへ登録した書き直しの出力は公開できたため、削除待ちから外す。外せなくても
      // 現在の版が参照しているうちは回収されないので、次の保守に任せる
      if (schemaRewrite !== undefined) {
        try {
          await this.#catalog.forgetRetiredFiles([...schemaRewrite.preRetiredPaths]);
        } catch {
          // 削除待ちから外せなくても、公開済みのデータは残る
        }
      }
      // 公開した後に、置き換えた未公開セグメントを一覧から外す。失敗しても、控えたパスは
      // 次の公開で対象から外し続ける。削除待ちには登録済みである
      await this.#finalizeSupersededSegments(supersededInputPaths);
      await this.#reclaimFiles();
    } finally {
      await release();
    }
  }

  /**
   * ローカルのテーブルをリモートの Iceberg REST Catalog と S3 へ送信する
   *
   * このストアのローカルのスナップショットを開き、指定したテーブルをリモートへ
   * 書き込む。初回はローカルの全データを送信し、2 回目以降は前回の送信以降に
   * 増えたデータだけを追記する。リモートの既存の manifest は引き継ぐため、
   * 別のクライアントが追加した行も残る。同じスナップショットを再び送信しても、
   * リモートへ重複した commit は送らない。
   *
   * ローカルとリモートはどちらも format-version 3 に限る。前回の送信から
   * いずれかのテーブル UUID や既存のカラムと partition field の ID の対応が
   * 変わった場合は拒否する。削除ベクター、暗号化ストア、暗号化されたリモートテーブルは
   * 未対応である。
   * 前回の送信以降にローカルのファイルが置き換えられた場合、partition spec の
   * 履歴がある場合、リモートに削除 manifest がある場合はエラーにする。
   *
   * 保存済みの状態が使えない場合は PushStateResetRequiredError で失敗する。
   * resetPushState() で宛先の状態をリセットしてからやり直す。
   */
  async push(options: StorePushOptions): Promise<PushTableResult> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    validateOptions("Store.push", options, [
      "table",
      "namespace",
      "remoteTable",
      "storePath",
      "catalog",
      "storage",
      "conflictRetry",
    ]);
    const target = pushTargetOf("Store.push", options);
    if (this.#encryption !== undefined) {
      throw new Error("Store.push is not supported for encrypted stores");
    }
    const catalog = await IcebergRestCatalogClient.connect(options.catalog);
    const storage = new S3ObjectClient(options.storage);
    const snapshot = await this.snapshot();
    try {
      return await pushTable({
        snapshot,
        table: target.table,
        target: {
          catalog,
          storage,
          namespace: target.namespace,
          table: target.table,
          ...(target.storePath === undefined ? {} : { storePath: target.storePath }),
        },
        stateScope: target.stateScope,
        ...(options.conflictRetry === undefined ? {} : { conflictRetry: options.conflictRetry }),
      });
    } finally {
      await snapshot.close();
    }
  }

  /**
   * 宛先の送信状態を消して、次回の送信を初回として扱えるようにする
   *
   * 保存済みの状態が使えない場合や、前回の送信先を作り直した場合に呼ぶ。状態は宛先ごとに
   * 分かれており、ほかの宛先の状態は残る。ローカルのデータには触れず、リモートにも
   * 通信しない。次回の送信はすべてのファイルを送信するため、リモートに行が残っていれば
   * 重複する。
   */
  async resetPushState(options: StorePushStateOptions): Promise<void> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    validateOptions("Store.resetPushState", options, [
      "table",
      "namespace",
      "remoteTable",
      "storePath",
      "catalog",
      "storage",
    ]);
    const target = pushTargetOf("Store.resetPushState", options);
    await clearPushState(this.#directory, target, target.stateScope);
  }

  /**
   * カタログの最新版が参照しているセグメントだけを返す
   *
   * カタログに記録がないテーブルは含まれない。返した一覧を閉じるまで、カタログの
   * 読み取りロックと、基になるストアの読み取りロックを保持する。
   *
   * `getFile()` は保存したままのファイルを返す。`decrypt: true` を指定すると、暗号化
   * ストアでは復号した通常の Parquet を返す。`segment.bytes` は常に保存時の長さである。
   */
  async snapshot(options: { readonly decrypt?: boolean } = {}): Promise<CatalogSnapshot> {
    // 型検査を通さずに版を指定した場合も、黙って最新版を返さない。
    if (arguments.length > 1) {
      throw new TypeError(`snapshot expects at most one argument, actual=${arguments.length}`);
    }
    validateOptions("Store.snapshot", options, ["decrypt"]);
    // 型検査を通さずに真偽値以外を渡した場合も、黙って暗号文を返さない
    if (options.decrypt !== undefined && typeof options.decrypt !== "boolean") {
      throw new TypeError(
        `Store.snapshot.decrypt must be a boolean: actual=${typeof options.decrypt}`,
      );
    }
    const snapshot = await this.#openSnapshot(undefined, options.decrypt === true);
    return snapshot;
  }

  /** スナップショットを開く。Iceberg の構造を扱う内部の入口 */
  #openSnapshot(version?: number, decrypt = false): Promise<CatalogSnapshot> {
    return this.#openSnapshotWith(async () => {
      const records = await this.#loadRecords(version);
      // 登録しているテーブルが 1 つもない場合は、版が存在するかを判断できない
      if (version !== undefined && records.size === 0 && this.#tables.size > 0) {
        throw new SnapshotVersionNotFoundError(version);
      }
      return records;
    }, decrypt);
  }

  /** 指定した時刻以前の最新のスナップショットを開く */
  #openSnapshotAt(timestampMs: number): Promise<CatalogSnapshot> {
    if (!Number.isSafeInteger(timestampMs) || timestampMs < 0) {
      // 同期的に throw せず、Promise の reject として返す。呼び出し側が catch できる
      return Promise.reject(
        new RangeError(
          `invalid timestampMs: expected a non-negative safe integer, actual=${timestampMs}`,
        ),
      );
    }
    return this.#openSnapshotWith(async () => {
      const records = await this.#loadRecordsAt(timestampMs);
      if (records.size === 0 && this.#tables.size > 0) {
        throw new SnapshotAtNotFoundError(timestampMs);
      }
      return records;
    }, false);
  }

  /** レコードを解決してスナップショットを開く */
  async #openSnapshotWith(
    resolveRecords: () => Promise<Map<string, CatalogRecord>>,
    decrypt: boolean,
  ): Promise<CatalogSnapshot> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    const release = await this.#withCatalogLockStep(() =>
      acquireCatalogReadLock(this.#catalogLock),
    );
    let inner: Snapshot;
    try {
      inner = await this.#store.snapshot(decrypt);
    } catch (error) {
      await release();
      throw error;
    }
    try {
      const records = await resolveRecords();
      // ストアを閉じ始めた後に新しい読み取りリースが残ると、最後のコミットを妨げる。
      if (this.#closed) {
        throw new Error("store is closed");
      }
      const visiblePaths = this.#visiblePathsOf(records);
      const segments = inner.segments.filter(
        (segment) => this.#tables.has(segment.table) && visiblePaths.has(segment.path),
      );
      let closed = false;
      const close = async (): Promise<void> => {
        if (closed) {
          return;
        }
        closed = true;
        this.#snapshotReleases.delete(close);
        // カタログの読み取りロックの解放を先に開始する。このスナップショットは閉じ始めて
        // おり、ファイルの削除は内側の読み取りリースが防ぐため、先に解放しても安全である。
        // ワーカーが止まった後に同じタブですぐ開き直せるよう、ロックの数を先に減らす
        const releasing = release();
        try {
          await inner.close();
        } finally {
          await releasing;
        }
      };
      this.#snapshotReleases.add(close);
      const snapshot: CatalogSnapshot = {
        segments,
        getFile: inner.getFile,
        getDeleteFile: async (file: CatalogDeleteFile): Promise<File> => {
          if (closed) {
            throw new Error("snapshot is closed");
          }
          if (!visiblePaths.has(file.puffinRelativePath)) {
            throw new Error(
              `deletion vector is not visible in this snapshot: path=${file.puffinRelativePath}`,
            );
          }
          const bytes = await readIcebergFile(this.#directory, file.puffinRelativePath);
          // File は SharedArrayBuffer の上のバイト列を受け付けないため、新しい配列へ写す
          const data = new Uint8Array(bytes.byteLength);
          data.set(bytes);
          const name = file.puffinRelativePath.split("/").at(-1) ?? "deletion-vector.puffin";
          return new File([data], name);
        },
        close,
        records,
      };
      if (this.#encryption !== undefined) {
        registerEncryptedSnapshot(snapshot, decrypt);
      }
      return snapshot;
    } catch (error) {
      try {
        await inner.close();
      } finally {
        await release();
      }
      throw error;
    }
  }

  /**
   * スナップショットを開いて処理し、処理が終わったら必ず閉じる
   *
   * `snapshot()` を直接開く場合と違い、例外が起きた場合も close を呼ぶ。スナップショットを
   * 開いたままにすると、そのストアの commit() と compact() が SnapshotOpenError になる。
   */
  async withSnapshot<Result>(
    operation: (snapshot: CatalogSnapshot) => Result | Promise<Result>,
    options?: { readonly decrypt?: boolean },
  ): Promise<Result> {
    const snapshot = await this.snapshot(options);
    try {
      const result = await operation(snapshot);
      return result;
    } finally {
      await snapshot.close();
    }
  }

  /**
   * カタログが参照しているファイルだけでコンパクションし、カタログを切り替える
   *
   * 未公開のセグメントがある場合は、カタログが参照しているファイルを消さないよう、
   * コンパクションを拒否する。カタログを公開するまで読み取りリースを保持し、公開後に
   * 解放する。これにより、入力ファイルの削除は新しいカタログの公開後に行われる。
   */
  compact(): Promise<CompactionResult> {
    // 手動のコンパクションは、利用者が求めた時点で最小限のファイル数から始める
    return this.#runCompaction(true, COMPACTION_MIN_FILE_COUNT);
  }

  /**
   * コンパクションを 1 回実行する
   *
   * `maintainBefore` が false の場合は、コンパクションの前に期限切れと回収を行わない。
   * 自動の周期では、直前に commit が同じ保守を行っているため、重ねて走らせない。
   */
  async #runCompaction(maintainBefore: boolean, minFileCount: number): Promise<CompactionResult> {
    // このストアの snapshot を開いたままだと、自分が保持している共有ロックを待ち続ける。
    // 検査と取得は直列化する
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("compact");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      // コンパクションはカタログのファイル一覧と spec の履歴を突き合わせて組み立てる。
      // 書き込みロックの下で、別のタブが公開した履歴を先に取り込む
      await this.#refreshPartitionHistories();
      if (maintainBefore) {
        await this.#expireData();
        await this.#reclaimFiles();
      }
      const result = await this.#compactUnderCatalogLock(minFileCount);
      // 置き換えたファイルの回収は、公開の後で必ず行う
      await this.#reclaimFiles();
      return result;
    } finally {
      await release();
    }
  }

  /**
   * 登録したテーブルの行を読む
   *
   * 現在のカタログが参照するデータファイルを読み、削除ベクターに記録された位置の行を
   * 除いて返す。削除ベクターを適用するのはこの API であり、`snapshot()` の
   * `getFile()` が返す Parquet には削除済みの行も含まれる。
   *
   * スカラーカラムのテーブルでは `where` を受け付ける。JSON テーブルでは `where` を
   * 受け付けず、payload をそのまま JSON の値として返す。
   */
  async read(
    tableName: string,
    options: { readonly where?: ReadFilter } = {},
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    const registered = this.#tables.get(tableName);
    if (registered === undefined) {
      throw new Error(`table is not registered: table=${tableName}`);
    }
    if (registered.kind === "json") {
      if (options.where !== undefined) {
        throw new RangeError("where is not supported for json tables");
      }
      const rows = await this.withSnapshot(
        (snapshot) => {
          const record = snapshot.records.get(tableName);
          if (record === undefined) {
            return [];
          }
          return readJsonTableRows({
            directory: this.#directory,
            table: tableName,
            segments: snapshot.segments,
            getFile: snapshot.getFile,
            dataFiles: record.dataFiles,
            deleteFiles: record.deleteFiles ?? [],
            payload: registered.schema.payload,
          });
        },
        { decrypt: true },
      );
      return rows;
    }
    const rows = await this.withSnapshot(
      (snapshot) => {
        const record = snapshot.records.get(tableName);
        if (record === undefined) {
          return [];
        }
        // カタログのスキーマで読む。登録済みのスキーマは、コミット前のカラム追加を
        // 反映しているため、まだ書き直していないファイルには無いカラムを含む
        const fields = catalogFieldsOf(record);
        if (options.where !== undefined) {
          validateFilter(fields, options.where);
        }
        return readTableRows({
          directory: this.#directory,
          table: tableName,
          segments: snapshot.segments,
          getFile: snapshot.getFile,
          dataFiles: record.dataFiles,
          deleteFiles: record.deleteFiles ?? [],
          fields,
          where: options.where,
        });
      },
      { decrypt: true },
    );
    return rows;
  }

  /**
   * SQL でテーブルを読む
   *
   * SQL は DuckDB-Wasm 互換 SQL のほんの一部である。ブラウザで Ake にため込んだ
   * データを解析する場合は、DuckDB-Wasm を検討すること。
   * `FROM <テーブル名>` でテーブルを指定する。`JOIN` で複数のテーブルを結合できる。
   * 結果は列指向で返す。DuckDB-Wasm で同じ問い合わせを実行する場合は、`FROM` を
   * `iceberg_scan('<テーブルの場所>')` に置き換える。
   *
   * SQL の実行は専用の Worker で行い、SQL の Wasm はクエリのたびに読み込む。
   * `signal` で中止でき、読み取る行数とメモリには上限を指定できる。
   *
   * JSON テーブルは未対応である。JSON テーブルを指定した場合は例外を投げる。
   */
  query(sql: string, options: QueryOptions = {}): Promise<QueryResult> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    validateOptions("Store.query", options, [
      "signal",
      "maxRows",
      "maxBytes",
      "maxPageBytes",
      "maxFileBytes",
    ]);
    if (typeof sql !== "string") {
      throw new TypeError(`Store.query.sql must be a string: actual=${typeof sql}`);
    }
    return this.withSnapshot(
      async (snapshot) => {
        // 現在時刻は、エンジンがデータに付ける時刻と同じ論理壁時計を使う。
        const clock = await this.#store.maintenanceClock();
        return querySql({
          snapshot,
          sql,
          options,
          nowMs: clock.wallMs + clock.elapsedMs,
          isRegisteredTable: (table) => this.#tables.has(table),
        });
      },
      { decrypt: true },
    );
  }

  /**
   * 行を 1 つずつ読む
   *
   * `read()` と違い、すべての行をメモリに載せない。反復している間はスナップショットを
   * 開いたままにするため、`for await` を抜けるとスナップショットを閉じる。
   */
  readStream(
    tableName: string,
    options: { readonly where?: ReadFilter } = {},
  ): AsyncIterable<Readonly<Record<string, unknown>>> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    const registered = this.#tables.get(tableName);
    if (registered === undefined) {
      throw new Error(`table is not registered: table=${tableName}`);
    }
    if (registered.kind === "json") {
      // AsyncIterable なので、where の拒否は反復を始めたときに返す
      return this.#readJsonStream(tableName, registered.schema.payload, options.where);
    }
    return this.#readStream(tableName, options.where);
  }

  /** スナップショットを開いたまま、行を 1 ファイルずつ返す */
  async *#readStream(
    tableName: string,
    where: ReadFilter | undefined,
  ): AsyncGenerator<Readonly<Record<string, unknown>>> {
    const snapshot = await this.snapshot({ decrypt: true });
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        return;
      }
      const fields = catalogFieldsOf(record);
      // フィルタの誤りは、スナップショットを開いてスキーマを決めた後に拒否する
      if (where !== undefined) {
        validateFilter(fields, where);
      }
      yield* iterateTableRows({
        directory: this.#directory,
        table: tableName,
        segments: snapshot.segments,
        getFile: snapshot.getFile,
        dataFiles: record.dataFiles,
        deleteFiles: record.deleteFiles ?? [],
        fields,
        where,
      });
    } finally {
      await snapshot.close();
    }
  }

  /** スナップショットを開いたまま、JSON テーブルの行を 1 ファイルずつ返す */
  async *#readJsonStream(
    tableName: string,
    payload: string,
    where: ReadFilter | undefined,
  ): AsyncGenerator<Readonly<Record<string, unknown>>> {
    if (where !== undefined) {
      throw new RangeError("where is not supported for json tables");
    }
    const snapshot = await this.snapshot({ decrypt: true });
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        return;
      }
      yield* iterateJsonTableRows({
        directory: this.#directory,
        table: tableName,
        segments: snapshot.segments,
        getFile: snapshot.getFile,
        dataFiles: record.dataFiles,
        deleteFiles: record.deleteFiles ?? [],
        payload,
      });
    } finally {
      await snapshot.close();
    }
  }

  /**
   * 述語に一致する行を削除する
   *
   * 行はデータファイル内の位置で削除ベクターに記録する。同じデータファイルにすでに
   * 削除ベクターがある場合は、位置を統合して 1 つの削除ベクターにする。
   * JSON テーブルでは、型付きのカラムだけを述語の行に渡す。VARIANT の payload は渡さない。
   */
  async deleteWhere(
    tableName: string,
    predicate: (row: Readonly<Record<string, unknown>>) => boolean,
  ): Promise<number> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    const registered = this.#tables.get(tableName);
    if (registered === undefined) {
      throw new Error(`table is not registered: table=${tableName}`);
    }
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("deleteWhere");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      // 別のタブが公開した spec とスキーマを、削除ベクターの組み立ての前に取り込む。
      // 古い履歴のまま組み立てると、古い spec のデータファイルを説明できずに失敗する
      await this.#refreshPartitionHistories();
      const current = this.#tables.get(tableName);
      if (current === undefined) {
        throw new Error(`table is not registered: table=${tableName}`);
      }
      const record = await this.#catalog.load(tableName);
      if (record === undefined) {
        return 0;
      }
      const inner = await this.#store.snapshot(true);
      let listing: Snapshot | undefined;
      try {
        // 公開用の組み立ては暗号文の一覧で行う。走査で復号したファイルを、公開が終わるまで
        // 保持しないためである。行数はカタログの記録から決まる。
        // 共有ロックを 2 本取ると、待ち行列に排他の要求が入った時点で後から取れなくなるため、
        // この一覧はリースを取らない
        listing = await this.#store.snapshotWithoutLease();
        // エンジンの一覧には、過去版だけを参照するコンパクションの入力や未公開のファイルも
        // 含まれる。delete では現在の版のファイルだけを走査し、そのまま次の版に引き継ぐ。
        const currentPaths = dataPathsOf(record);
        const tableSegments = inner.segments.filter((segment) => currentPaths.has(segment.path));
        // 削除位置は Puffin にだけ持つ。繰り返しの削除では、そこから読み直して統合する
        const existing = await readDeletionPositions(this.#directory, record.deleteFiles ?? []);
        // 走査するカラムもカタログのスキーマから決める。登録済みのスキーマは、
        // コミット前のカラム追加を反映しており、まだ書き直していないファイルに無い
        const schema = resolvedSchemaOfMetadata(record.metadataBytes);
        if (schema === undefined) {
          throw new SchemaMismatchError(tableName);
        }
        const partitions = this.#partitionsForDeletion(record, current.partitions);
        const scanFields =
          current.kind === "scalar" ? schema.fields : jsonColumnsOf(current.schema);
        const scan = await scanForDeletions({
          segments: tableSegments,
          getFile: inner.getFile,
          dataFiles: record.dataFiles,
          fields: scanFields,
          existing,
          predicate,
        });
        if (scan.newlyDeleted === 0) {
          return 0;
        }
        const { deleteFiles: newDeleteFiles } = await writeDeletionVectors({
          directory: this.#directory,
          table: tableName,
          version: record.version + 1,
          affected: scan.affected,
          dataFiles: record.dataFiles,
        });
        const newlyAffected = new Set(scan.affected.keys());
        const deleteFiles = [...newDeleteFiles];
        // 新しい Puffin に含めなかった既存の削除ベクターは、そのまま引き継ぐ
        for (const file of record.deleteFiles ?? []) {
          if (!newlyAffected.has(file.referencedDataFile)) {
            deleteFiles.push(file);
          }
        }

        // getFile は、その一覧を通して得たセグメントだけを受け付ける
        const listingSegments = listing.segments.filter(({ path }) => currentPaths.has(path));
        // 2 つの一覧が食い違うと、新しい版からファイルが抜け落ちるため、パスの集合で確かめる
        const scanPaths = new Set(tableSegments.map(({ path }) => path));
        if (
          listingSegments.length !== scanPaths.size ||
          listingSegments.some(({ path }) => !scanPaths.has(path))
        ) {
          throw new Error(
            `snapshot segments changed during delete: paths=${scanPaths.size}, listed=${listingSegments.length}`,
          );
        }
        const tableSnapshot: Snapshot = {
          segments: listingSegments,
          getFile: listing.getFile,
          close: () => Promise.resolve(),
        };
        // 新しい削除ベクターと引き継ぐ削除ベクターの両方を、公開の前に確かめる
        validateDeletionVectors(
          tableName,
          deleteFiles,
          deletionVectorDataFilesOf(tableSegments, record.dataFiles),
        );
        const snapshots = this.#previousVersions(await this.#catalog.listVersions(tableName));
        const built = await buildIcebergFromFields({
          directory: this.#directory,
          encryption: this.#encryption,
          table: tableName,
          snapshot: tableSnapshot,
          version: record.version + 1,
          previous: record,
          retained: snapshots.retained,
          ...schema,
          operation: "delete",
          deleteFiles,
          properties: shreddingPropertiesOf(current),
          partition: currentPartitionOf(partitions),
          partitions: partitions.specs,
          defaultSpecId: partitions.currentSpecId,
        });
        await this.#publishAndExpire([{ record: toIcebergCatalogRecord(built), ...snapshots }]);
        return scan.newlyDeleted;
      } finally {
        try {
          await listing?.close();
        } finally {
          await inner.close();
        }
      }
    } finally {
      await release();
    }
  }

  /** カタログを排他している間に、読み取り用のファイルを残したまま 1 組を書き直す */
  async #compactUnderCatalogLock(minFileCount: number): Promise<CompactionResult> {
    // 別のタブが容量で落としたウィンドウのセグメントを、未公開のセグメントとして扱わない
    await this.#refreshRetiredCapacityWindows();
    // スキーマを広げたテーブルと、別のタブのスキーマを取り込んだテーブルは、カタログを
    // 公開する前に、古いスキーマのファイルを書き直す
    if (this.#pendingSchemaChanges.size > 0 || this.#pendingSchemaAdoptions.size > 0) {
      const published = await this.#rewriteSchemasAndPublish();
      // 公開できたテーブルだけ、スキーマの変更を完了する。データファイルが 1 つも無い
      // テーブルは、書き直すファイルが無いため、この経路では公開されない。ここで
      // 消してしまうと、次の commit が古いスキーマのまま組み立てられて失敗する
      for (const table of published) {
        this.#pendingSchemaChanges.delete(table);
        this.#pendingPartitionChanges.delete(table);
      }
      // 取り込んだスキーマの未公開セグメントは、公開の有無にかかわらず書き直しが済んでいる
      this.#pendingSchemaAdoptions.clear();
    }
    // コンパクションの前後を比べる一覧は、スキーマの書き換えを公開した後に取る。先に公開した
    // 書き換えの出力を before に含めないと、コンパクションの公開に失敗したときに、公開済みの
    // 出力まで退役させてしまい、現行の metadata.json が参照する Parquet を消す
    const before = await this.#store.snapshot();
    try {
      const previousRecords = await this.#loadRecords();
      const retainedPaths = await this.#retainedPathsOf();
      const currentPaths = new Set<string>();
      for (const record of previousRecords.values()) {
        for (const path of dataPathsOf(record)) {
          currentPaths.add(path);
        }
      }
      // 削除待ちのファイルは、回収が後回しになっていても未公開のセグメントとして扱わない
      const retiredFiles = new Set(await this.#catalog.retiredFiles());
      const tables = new Set(this.#tables.keys());
      const unpublished = before.segments.some((segment) =>
        isUnpublishedSegment(segment, {
          tables,
          retainedPaths,
          supersededPaths: this.#supersededSegmentPaths,
          retiredCapacityWindows: this.#retiredCapacityWindows,
          retiredFiles,
        }),
      );
      if (unpublished) {
        throw new UnpublishedSegmentsError();
      }

      // 行リネージを保つため、現在のカタログにある各ファイルの来歴を渡す。
      // 来歴を持たない古いカタログは、書き換えると行 ID を復元できないため対象から外す。
      const lineage: Record<string, readonly [string, string]> = {};
      const rewriteTables = new Set<string>();
      for (const [table, record] of previousRecords) {
        let complete = true;
        for (const file of record.dataFiles) {
          if (file.firstRowId === undefined || file.dataSequenceNumber === undefined) {
            complete = false;
            break;
          }
          lineage[file.relativePath] = [file.firstRowId, String(file.dataSequenceNumber)];
        }
        // 既存の削除ベクターの来歴が欠けている場合も、書き換えで来歴を捏造せず対象から外す
        if (
          complete &&
          (record.deleteFiles ?? []).some(
            (file) => file.addedSnapshotId === undefined || file.dataSequenceNumber === undefined,
          )
        ) {
          complete = false;
        }
        if (complete) {
          rewriteTables.add(table);
        }
      }
      if (rewriteTables.size === 0) {
        return { compacted: 0, replaced: 0 };
      }
      // 登録しているテーブルのうち、来歴を復元できるものだけを書き換える
      const result = await this.#store.rewrite([...rewriteTables], lineage, minFileCount);
      if (result.compacted === 0 && result.replaced === 0) {
        return result;
      }

      const after = await this.#store.snapshotWithoutLease();
      try {
        // 書き換えが実際に確定させた出力だけを求める。before と after の差分で
        // 求めると、書き換えの間に別のタブの追記やエンジンの tick で確定した
        // セグメントも出力に含まれ、公開に失敗したときに退役させて行を失う
        const outputs = compactionOutputsOf(after.segments, result.path);
        // 書き換えが出力を作ったのに一覧から見つからない場合は、公開する出力を
        // 特定できない。置き換えた入力だけをカタログから外して行を失わないよう、
        // 黙って続けずにエラーにする
        if (result.compacted > 0 && outputs.length === 0) {
          throw new Error(
            `compaction output is missing from the sealed segments: path=${result.path ?? "undefined"}, compacted=${result.compacted}`,
          );
        }
        // 出力が置き換えた元のセグメントを求める
        const replaced = before.segments.filter(
          (input) =>
            currentPaths.has(input.path) &&
            outputs.some(
              (output) =>
                output.table === input.table &&
                // 書き換えの入出力は同じパーティションにある。別のパーティションの
                // セグメントを置き換え済みと誤認しないよう、パーティションのディレクトリ名も
                // 比べる。複数フィールドのパーティションでも一意な名前である
                output.partitionStartMs === input.partitionStartMs &&
                output.partitionName === input.partitionName &&
                input.sequence >= output.sequence &&
                input.lastSequence <= output.lastSequence,
            ),
        );
        const replacedIds = new Set(replaced.map((segment) => segment.id));
        // 過去版と未公開のファイルは引き継がない。現在の版と今回の出力だけを公開する。
        // 書き換えの間に別のタブが確定させたセグメントは含めない。未公開のまま残し、
        // そのタブのコミットまたはこのストアの次のコミットで公開する
        const catalogSegments = [
          ...before.segments.filter(
            (segment) => currentPaths.has(segment.path) && !replacedIds.has(segment.id),
          ),
          ...outputs,
        ];

        await this.#publishCompaction(
          previousRecords,
          combinedGetFile(before, after),
          catalogSegments,
          outputs,
          replaced,
        );
      } finally {
        await after.close();
      }
      return result;
    } finally {
      await before.close();
    }
  }

  /**
   * ワーカーとの接続が失われたときに、このストアの後始末をする
   *
   * 開いているスナップショットの読み取りロックを解放し、背景処理を止めてカタログを閉じる。
   * ワーカーが止まった後はコミットも公開もできないため、close() の公開処理は行わない。
   */
  #onWorkerTerminated(): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    if (this.#backgroundTaskTimer !== undefined) {
      clearInterval(this.#backgroundTaskTimer);
      this.#backgroundTaskTimer = undefined;
    }
    // スナップショットが保持するカタログの読み取りロックを解放する。解放しないと、
    // 同じカタログを開く別のタブのコミットが待ち続ける
    const releases = [...this.#snapshotReleases];
    this.#snapshotReleases.clear();
    void Promise.allSettled(releases.map((closeSnapshot) => closeSnapshot()));
    this.#catalog.close();
    openCatalogNames.delete(this.#catalogName);
  }

  /**
   * ストアを閉じ、カタログが参照していない Parquet を回収してからカタログを閉じる
   *
   * ほかのタブが同じストアを開いている場合は、ファイルの安全性を優先して回収しない。
   */
  close(): Promise<void> {
    if (this.#closing !== undefined) {
      return this.#closing;
    }
    if (this.#closed) {
      return Promise.resolve();
    }
    this.#closed = true;
    this.#closing = this.#close();
    return this.#closing;
  }

  /** ストアを閉じる本体。二重に実行しないよう、呼び出しは close() が直列化する */
  async #close(): Promise<void> {
    if (this.#backgroundTaskTimer !== undefined) {
      clearInterval(this.#backgroundTaskTimer);
      this.#backgroundTaskTimer = undefined;
    }
    const releases = [...this.#snapshotReleases];
    this.#snapshotReleases.clear();
    await Promise.allSettled(releases.map((close) => close()));
    await this.#backgroundTask;
    let committed = false;
    try {
      // 閉じる前に、残っているデータを Iceberg として公開する
      await this.commit();
      committed = true;
    } finally {
      try {
        await this.#store.close();
        // 公開に失敗したデータは、利用者が再試行できるよう、この close では消さない
        if (committed) {
          await navigator.locks.request(this.#catalogLock, { ifAvailable: true }, async (lock) => {
            if (lock !== null) {
              await gcOrphanFiles(
                this.#directory,
                this.#catalog,
                this.#catalogName,
                this.#encryption,
              );
            }
          });
        }
      } finally {
        this.#catalog.close();
        openCatalogNames.delete(this.#catalogName);
      }
    }
  }
}

/** 書き直すファイルの、先頭の行 ID とデータ sequence number を集める */
function lineageOf(
  record: CatalogRecord,
  table: string,
): Record<string, readonly [string, string]> {
  const lineage: Record<string, readonly [string, string]> = {};
  for (const file of record.dataFiles) {
    if (
      file.firstRowId === undefined ||
      file.dataSequenceNumber === undefined ||
      file.partitionStartMs === undefined
    ) {
      throw new Error(`cannot rewrite a table without lineage or partition: table=${table}`);
    }
    lineage[file.relativePath] = [file.firstRowId, String(file.dataSequenceNumber)];
  }
  return lineage;
}

/** 書き直した出力ファイルごとに、先頭行 ID と新しいデータ sequence number を求める */
function rewrittenFilesOf(
  previous: CatalogRecord | undefined,
  outputs: readonly SegmentInfo[],
  replaced: readonly SegmentInfo[],
  version: number,
): Map<string, { firstRowId: bigint; dataSequenceNumber: number }> {
  const rewrittenFiles = new Map<string, { firstRowId: bigint; dataSequenceNumber: number }>();
  for (const output of outputs) {
    let inputs = replaced.filter((input) => isInputOf(output, input));
    if (inputs.length === 0) {
      // スキーマを変える書き直しでは、出力に新しい連番を割り当てるため、
      // 連番の範囲では入力を求められない。同じパーティションの入力を対応させる
      inputs = replaced.filter((input) => hasSamePartitionRange(output, input));
    }
    const inputFiles = inputs.flatMap((input) => {
      const { path } = input;
      const file = previous?.dataFiles.find((candidate) => candidate.relativePath === path);
      return file === undefined ? [] : [file];
    });
    if (inputFiles.length !== inputs.length) {
      throw new Error(`compaction input is missing from the catalog: table=${output.table}`);
    }
    let firstRowId: bigint | undefined;
    for (const file of inputFiles) {
      if (file.firstRowId === undefined) {
        throw new Error(`row lineage is missing from the catalog: path=${file.relativePath}`);
      }
      const value = BigInt(file.firstRowId);
      firstRowId = firstRowId === undefined || value < firstRowId ? value : firstRowId;
    }
    if (firstRowId === undefined) {
      throw new Error(`compaction input is empty: table=${output.table}`);
    }
    rewrittenFiles.set(output.path, {
      firstRowId,
      dataSequenceNumber: version,
    });
  }
  return rewrittenFiles;
}

/** ワーカーの起動時点で期限切れに見えた、現在のスナップショットのデータを集計する */
async function startupExpiryCandidatesOf(
  catalog: IcebergCatalog,
  store: Store,
  maxAgeMs: number,
  tableAges: ReadonlyMap<string, number>,
  excludedTables: ReadonlySet<string> = new Set(),
): Promise<StartupExpiryCandidates> {
  const { wallMs } = await store.maintenanceClock();
  const bootWall = BigInt(wallMs);
  const partitions = new Set<string>();
  let segments = 0;
  let bytes = 0n;
  for (const table of await catalog.listTables()) {
    const record = excludedTables.has(table) ? undefined : await catalog.load(table);
    if (record !== undefined) {
      // パーティションの終了時刻は、カタログに記録した spec の履歴から決める
      const history = partitionHistoryOfMetadata(record.metadataBytes);
      const specOf = (specId: number) => history?.specs[specId];
      const deadline = bootWall - BigInt(tableAges.get(table) ?? maxAgeMs);
      for (const file of record.dataFiles) {
        if (isTimeExpired(file, specOf, deadline, table)) {
          partitions.add(file.relativePath.slice(0, file.relativePath.lastIndexOf("/")));
          segments += 1;
          bytes += BigInt(file.sizeInBytes);
        }
      }
    }
  }
  return { partitions: partitions.size, segments, bytes };
}

/**
 * 指定した版のカタログレコードを返す
 *
 * 要求した版が、保持している最新の版より後なら最新の版を返す。保持している範囲の
 * 欠番と、保持している最も古い版より前の版は、版が存在しないものとしてエラーにする。
 */
function recordAtVersion(
  versions: readonly CatalogRecord[],
  version: number,
): CatalogRecord | undefined {
  const [oldest] = versions;
  const newest = versions.at(-1);
  if (oldest === undefined || newest === undefined) {
    return undefined;
  }
  if (version < oldest.version) {
    throw new SnapshotVersionNotFoundError(version);
  }
  if (version > newest.version) {
    return newest;
  }
  const record = versions.find((candidate) => candidate.version === version);
  if (record === undefined) {
    throw new SnapshotVersionNotFoundError(version);
  }
  return record;
}

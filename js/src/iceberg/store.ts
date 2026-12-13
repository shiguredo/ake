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
//
// すべての書き込みをこのクラス経由で行うこと。

// カタログ、削除、読み取り、保持を 1 か所で調停するため、依存が多くなる
// oxlint-disable import/max-dependencies

import { jsonColumnsOf, jsonShreddedKeysOf } from "../json.ts";
import type { JsonSchema, JsonTable } from "../json.ts";
import { acquireReadLock, acquireWriteLock, catalogLockName } from "../lock.ts";
import { fieldsExtend } from "../messages.ts";
import {
  currentPartitionOf,
  isSamePartitionDefinition,
  isSingleTimePartition,
  normalizePartition,
  partitionHistoryOf,
  validatePartition,
} from "../partition.ts";
import type { PartitionHistory } from "../partition.ts";
import { defaultsOf, fieldsOf } from "../schema.ts";
import type {
  ColumnDefaults,
  FieldDefinition,
  PartitionDefinition,
  PartitionSpec,
  Schema,
} from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import {
  Store,
  isTimePartitionSegment,
  openConfiguredStore,
  registerStoreInternalOperations,
  storeInternalOperations,
} from "../store.ts";
import type { DroppedRows, SegmentInfo, Snapshot, StorageFailure, StoreOptions } from "../store.ts";
import type { CompactionResult, StartupExpiryCandidates } from "../wasm.ts";
import { IcebergCatalog, lastUpdatedMsOf, toIcebergCatalogRecord } from "./catalog.ts";
import type { CatalogDeleteFile, CatalogRecord } from "./catalog.ts";
import {
  catalogFieldsOf,
  deletedFilesOf,
  expectedPartitionSpec,
  partitionHistoryOfMetadata,
  partitionSpecsOfMetadata,
  shreddingPropertiesOf,
  shreddedColumnsOf,
  userFieldsOfMetadata,
} from "./catalog_schema.ts";
import type { RegisteredTable } from "./catalog_schema.ts";
import { buildCompactionDeletionVectors } from "./compact.ts";
import { scanForDeletions, writeDeletionVectors } from "./delete.ts";
import {
  PartitionSpecMismatchError,
  SchemaMismatchError,
  SnapshotAtNotFoundError,
  SnapshotOpenError,
  SnapshotVersionNotFoundError,
  UnpublishedSegmentsError,
} from "./errors.ts";
import {
  buildDeleteSnapshot,
  buildIcebergFromFields,
  fieldsForJson,
  matchesIcebergSchema,
  readIcebergFile,
} from "./export.ts";
import type { IcebergFieldDefinition } from "./export.ts";
import { validateFilter } from "./filter.ts";
import type { ReadFilter } from "./filter.ts";
import { destroyIcebergStorage, gcOrphanFiles } from "./gc.ts";
import { isDeletionVectorPath } from "./paths.ts";
import { readDeletionPositions } from "./positions.ts";
import {
  iterateJsonTableRows,
  iterateTableRows,
  readJsonTableRows,
  readTableRows,
} from "./read.ts";
import {
  expiryCutoffOf,
  normalizeIcebergRetention,
  partitionEndOf,
  retentionAgeOf,
  specPartitionEndOf,
} from "./retention.ts";
import type { RetentionOptions } from "./retention.ts";
import { hasSamePartitionRange, isInputOf, rangesOverlap } from "./segments.ts";

/**
 * IcebergStore を開くときの設定
 *
 * `retention` は、受け付け時刻で区切ったパーティションの保持期間。期限切れのデータを
 * 最新のスナップショットから外し、参照がなくなったファイルを稼働中に回収する。
 */
export interface IcebergStoreOptions extends StoreOptions {
  /**
   * IndexedDB の Iceberg カタログの名前。省略した場合はディレクトリから作る
   *
   * 通常は変更しない。同じディレクトリを別名のカタログで開く場合だけ指定する。
   */
  readonly catalogName?: string;
  /**
   * 自動コミットの間隔 (ミリ秒)。0 以下で無効にする。既定は 5000
   *
   * 追記したデータは、この間隔で自動的に Iceberg のスナップショットとして公開される。
   */
  readonly autoCommitIntervalMs?: number;
  /**
   * 自動コンパクションを始めるセグメント数の下限。0 以下で無効にする。既定は 12
   *
   * テーブルのセグメント数がこの値以上になると、Iceberg のスナップショットを公開した後で
   * 自動的に小さなファイルをまとめる。
   */
  readonly autoCompactMinSegments?: number;
  /**
   * テーブルごとに保持する最新の Iceberg スナップショット数。既定は 2
   *
   * 通常は変更しない。Iceberg のスナップショットを直接扱う場合だけ調整する。
   * 保持数を超えた古いスナップショットをカタログから外す。期限切れパーティションを
   * 参照する古いスナップショットは、容量を回収するため、この数に達する前でも外す。
   */
  readonly snapshotRetentionCount?: number;
}

/**
 * IcebergStore の内部経路だけで使う設定
 *
 * 公開 API には出さない。E2E テストが、過去に書いたデータを作るためにだけ使う。
 * 配布エントリには含めない。
 */
export interface IcebergStoreInternalOptions {
  /**
   * テスト専用: エンジンを起動する実時刻をずらすミリ秒
   *
   * 過去に書いたデータを作るために、E2E テストだけが使う。ストアを起動するときにだけ
   * 効く。
   */
  readonly initialWallOffsetMs?: number;
}

/** metadata.json の partition spec の 2 つが、フィールドの並びまで同じかどうかを返す */
function isSameMetadataPartitionSpec(
  left: readonly { readonly sourceId: number; readonly name: string; readonly transform: string }[],
  right: readonly {
    readonly sourceId: number;
    readonly name: string;
    readonly transform: string;
  }[],
): boolean {
  // フィールドの数と並び順も spec の一部である
  return (
    left.length === right.length &&
    left.every(
      (field, index) =>
        field.sourceId === right[index]?.sourceId &&
        field.name === right[index]?.name &&
        field.transform === right[index]?.transform,
    )
  );
}

/** ディレクトリから既定のカタログ名を作る */
function defaultCatalogName(directory: string): string {
  return `ake-${directory}`;
}

/** 自動コミットと、自動コミットを無効にした場合の保守周期 (ミリ秒) */
const DEFAULT_MAINTENANCE_INTERVAL_MS = 5000;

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

/** カタログのレコードが参照する削除ベクターのパスを返す */
function deletionVectorPathsOf(record: CatalogRecord | undefined): string[] {
  return (record?.deleteFiles ?? []).map((file) => file.puffinRelativePath);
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

/** 非公開の生成処理を、モジュール内の試験用入口から呼ぶ */
let openIcebergStoreWithOptions: (
  options: IcebergStoreOptions,
  internal: IcebergStoreInternalOptions,
) => Promise<IcebergStore>;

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

/** カタログが参照するファイルだけを見せるストア */
export class IcebergStore {
  static {
    openIcebergStoreWithOptions = (options, internal) => IcebergStore.#open(options, internal);
  }

  readonly #store: Store;
  readonly #catalog: IcebergCatalog;
  readonly #directory: string;
  readonly #catalogName: string;
  readonly #catalogLock: string;
  readonly #autoCommitIntervalMs: number;
  readonly #autoCompactMinSegments: number;
  /** 保持する Iceberg のスナップショット数 */
  readonly #snapshotRetentionCount: number;
  readonly #retention: RetentionOptions | undefined;
  /** 期限切れに見えるが、エンジンの起動時はまだ削除しないデータ */
  readonly startupExpiryCandidates: StartupExpiryCandidates;
  /** 正規化済みの保持期間。指定していない場合は undefined */
  get retention(): RetentionOptions | undefined {
    return this.#retention;
  }
  /** このストアで登録したテーブル */
  readonly #tables = new Map<string, RegisteredTable>();
  /** スキーマを広げたが、まだカタログを新しいスキーマにしていないテーブル */
  readonly #pendingSchemaChanges = new Set<string>();
  /** partition spec を変えたが、まだカタログを新しい spec にしていないテーブル */
  readonly #pendingPartitionChanges = new Set<string>();
  /** 閉じていない snapshot が保持しているカタログの読み取りロックの解放関数 */
  readonly #snapshotReleases = new Set<() => Promise<void>>();
  /** 自動コミットのタイマー */
  #autoCommitTimer: ReturnType<typeof setInterval> | undefined;
  /** 実行中の自動保守。閉じるときはこれが終わるまで待つ */
  #autoCommitTask: Promise<void> | undefined;
  /** 閉じる処理を始めたかどうか */
  #closed = false;
  /** このタブ内で、カタログのロック取得を直列化する待ち行列 */
  #catalogQueue: Promise<void> = Promise.resolve();

  /**
   * 自動コミットに失敗したときに呼ばれる関数
   *
   * 自動コミットは失敗しても次の周期で再試行するため、失敗はこの関数で知らせる。
   * 省略した場合は何もしない。
   */
  onCommitError: ((error: Error) => void) | undefined;

  /** 直近の自動コミットの失敗。次に成功すると undefined に戻る */
  #lastCommitError: Error | undefined;

  /** 直近の自動コミットの失敗。まだ失敗していない場合は undefined */
  get lastCommitError(): Error | undefined {
    return this.#lastCommitError;
  }

  private constructor(
    store: Store,
    catalog: IcebergCatalog,
    directory: string,
    catalogName: string,
    autoCommitIntervalMs: number,
    autoCompactMinSegments: number,
    snapshotRetentionCount: number,
    retention: RetentionOptions | undefined,
    startupExpiryCandidates: StartupExpiryCandidates,
  ) {
    this.#store = store;
    this.#catalog = catalog;
    this.#directory = directory;
    this.#catalogName = catalogName;
    this.#catalogLock = catalogLockName(catalogName);
    this.#autoCommitIntervalMs = autoCommitIntervalMs;
    this.#autoCompactMinSegments = autoCompactMinSegments;
    this.#snapshotRetentionCount = snapshotRetentionCount;
    this.#retention = retention;
    this.startupExpiryCandidates = Object.freeze(startupExpiryCandidates);
  }

  /**
   * ストアとカタログを開く
   *
   * エンジンを起動する前に、カタログが参照していない Parquet を回収する。前回の
   * 公開に失敗したデータが対象である。開いた後は、一定間隔で自動的にカタログを更新する。
   */
  static open(options: IcebergStoreOptions): Promise<IcebergStore> {
    // 公開の入口からは内部設定を渡さない
    return openIcebergStoreInternal(options);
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
    const retention = normalizeIcebergRetention(options.retention);
    const snapshotRetentionCount = options.snapshotRetentionCount ?? 2;
    if (!Number.isSafeInteger(snapshotRetentionCount) || snapshotRetentionCount < 1) {
      throw new RangeError("snapshotRetentionCount must be a positive safe integer");
    }
    const catalogName = options.catalogName ?? defaultCatalogName(options.directory);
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
      await gcOrphanFiles(options.directory, catalog, catalogName);
      // エンジン自身の自動コンパクションは行わない。カタログを更新しない書き換えは、
      // カタログが参照するファイルを消すためである。Iceberg のカタログは、自動コミットの
      // 周期で呼ぶ #maybeCompact が更新する
      // 復旧で置き換え済みのセグメントを削除すると、保持している過去のスナップショットが
      // 参照するファイルが消える。カタログが参照しなくなった後に、こちらで削除する
      store = await openConfiguredStore(
        // 省略すると起動済みのワーカーの設定を引き継ぐため、無効を明示する
        { ...options, retention: false },
        {
          compactionMinSegments: 0,
          keepSupersededSegments: true,
          icebergCatalogName: catalogName,
          icebergSettings: JSON.stringify([catalogName, snapshotRetentionCount, retention]),
          ...(internal.initialWallOffsetMs === undefined
            ? {}
            : { initialWallOffsetMs: internal.initialWallOffsetMs }),
        },
      );
      const icebergStore = new IcebergStore(
        store,
        catalog,
        options.directory,
        catalogName,
        options.autoCommitIntervalMs ?? DEFAULT_MAINTENANCE_INTERVAL_MS,
        options.autoCompactMinSegments ?? 12,
        snapshotRetentionCount,
        retention,
        await startupExpiryCandidatesOf(catalog, store, retention),
      );
      // テスト専用の時計の操作を、包んでいるストアのものとして使えるようにする。配布
      // エントリには含めない
      const runningStore = store;
      registerStoreInternalOperations(icebergStore, {
        advanceClock: (ms) => storeInternalOperations(runningStore).advanceClock(ms),
      });
      // すでに参照を外したファイルだけを起動時に回収する。保持数の変更は次の公開と同時に適用する。
      await icebergStore.#reclaimFiles();
      icebergStore.#startAutoCommit();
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

  /** テーブルを登録する。スキーマは commit 時のメタデータの組み立てに使う */
  async table<SchemaType extends Schema>(
    name: string,
    schema: SchemaType,
    options: {
      readonly defaults?: ColumnDefaults;
      /**
       * パーティションの指定。省略した場合は受け付けた時刻の 1 時間ごとになる
       *
       * 値 transform のソースには、Int64 で NULL を許容しないカラムを指定する。
       * 時間 transform (`hour` など) ではカラムを指定しない。
       */
      readonly partition?: PartitionSpec;
    } = {},
  ) {
    const fields = fieldsOf(schema);
    // 不正な指定は、カタログやストレージに触れる前に拒否する
    const partition = normalizePartition(options.partition);
    validatePartition(partition, fields);
    const defaults = defaultsOf(fields, options.defaults);
    const change = await this.#schemaChangeOf(name, fields, defaults);
    if (change === "mismatch") {
      throw new SchemaMismatchError(name);
    }
    // カタログに履歴があれば、それをエンジンへ渡して、古い spec のデータファイルも
    // 作成時の spec のまま読めるようにする
    const partitions = await this.#partitionHistoryFor(name, partition, fields);
    const table = await this.#store.table(name, schema, {
      defaults,
      partition,
      partitions: partitions.specs,
      defaultSpecId: partitions.currentSpecId,
    });
    this.#tables.set(name, {
      kind: "scalar",
      schema,
      defaults,
      partitions,
    });
    if (change === "extend") {
      this.#pendingSchemaChanges.add(name);
    }
    return table;
  }

  /** JSON テーブルを登録する。VARIANT は Iceberg v3 の variant として書き出す */
  async jsonTable(
    name: string,
    schema: JsonSchema,
    options: { readonly partition?: PartitionSpec } = {},
  ): Promise<JsonTable> {
    const partition = normalizePartition(options.partition);
    if (!isSingleTimePartition(partition)) {
      throw new RangeError(
        `value partition is not supported for json tables: partition=${JSON.stringify(partition)}`,
      );
    }
    await this.#ensureSchemaMatches(name, fieldsForJson(schema));
    await this.#ensureShreddingMatches(name, schema);
    // JSON テーブルのパーティションは時間 transform だけであり、カラムを使わないため、
    // spec の検証にフィールドの型は要らない
    const partitions = await this.#partitionHistoryFor(name, partition, []);
    // JSON テーブルのエンジンは、受け付けた時刻の 1 時間ごとの spec だけを作る
    if (partitions.specs.length !== 1) {
      throw new PartitionSpecMismatchError(name);
    }
    const table = await this.#store.jsonTable(name, schema);
    this.#tables.set(name, { kind: "json", schema, partitions });
    return table;
  }

  /**
   * テーブルの partition spec を変更する
   *
   * 新しい spec を履歴の末尾へ追加し、以降の行の追加を新しい spec で行う。開いている
   * セグメントは先に確定する。既存のデータファイルは作成時の spec ID のまま読めるため、
   * 変更後のスナップショットでも古い spec の行を読める。追加した spec ID を返す。
   *
   * カタログの metadata.json は、次の commit で新しい spec の履歴に更新する。変更だけを
   * 行った場合は、データファイルが変わらなくても新しい版を公開する。
   *
   * 値 transform だけのパーティションは、時間では期限切れにならない。
   * JSON テーブルではパーティションを変更できない。
   */
  async alterPartition(name: string, partition: PartitionSpec): Promise<number> {
    const registered = this.#tables.get(name);
    if (registered === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    const current = normalizePartition(partition);
    // JSON テーブルのパーティションは時間 transform だけであるため、カラムの型は要らない
    validatePartition(current, registered.kind === "scalar" ? fieldsOf(registered.schema) : []);
    if (registered.kind !== "scalar") {
      throw new RangeError(`json tables do not support partition evolution: table=${name}`);
    }
    // 現在の spec と同じ指定なら、エンジンも何もしない。履歴は増えない
    const specId = await this.#store.alterPartition(name, current);
    const specs = [...registered.partitions.specs];
    // エンジンが履歴の末尾へ追加した場合だけ、履歴を伸ばしてカタログの更新を予約する
    const appended = specId >= specs.length;
    if (appended) {
      specs.push(current);
    }
    this.#tables.set(name, {
      kind: "scalar",
      schema: registered.schema,
      defaults: registered.defaults,
      partitions: { specs, currentSpecId: specId },
    });
    if (appended) {
      this.#pendingPartitionChanges.add(name);
    }
    return specId;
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
  async snapshotVersions(table: string): Promise<readonly number[]> {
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

  /** ストアとカタログを破棄する */
  static destroy(directory: string, catalogName?: string): Promise<void> {
    return destroyIcebergStorage(directory, catalogName ?? defaultCatalogName(directory));
  }

  /** 一定間隔でデータを公開し、期限切れや削除に失敗したファイルを回収する */
  #startAutoCommit(): void {
    this.#autoCommitTimer = setInterval(
      () => {
        // 読み取り中は、このストア自身のカタログロックを待たないよう次の周期に回す。
        if (
          !this.#closed &&
          this.#autoCommitTask === undefined &&
          !hasOpenCatalogReadLock(this.#catalogLock)
        ) {
          this.#autoCommitTask = this.#runAutoCommit();
        }
      },
      this.#autoCommitIntervalMs > 0 ? this.#autoCommitIntervalMs : DEFAULT_MAINTENANCE_INTERVAL_MS,
    );
  }

  /** 自動コミットと保守を 1 回実行する。失敗しても次の周期で再試行する */
  async #runAutoCommit(): Promise<void> {
    try {
      // commit は期限切れと回収も行うため、この周期で重ねて実行しない。
      // 自動コミットを無効にしている場合だけ、保守を単独で回す
      await (this.#autoCommitIntervalMs > 0 ? this.commit() : this.#runRetention());
      // 自動コンパクションは、自動コミットの有無にかかわらず独立して回す
      if (!this.#closed) {
        await this.#maybeCompact();
      }
      this.#lastCommitError = undefined;
    } catch (error) {
      // スナップショットを開いているだけの場合は、次の周期に回す。失敗ではない
      if (error instanceof SnapshotOpenError) {
        this.#lastCommitError = undefined;
        return;
      }
      // 次の周期で再試行する。失敗は利用者へ知らせる
      this.#reportCommitError(error);
    } finally {
      this.#autoCommitTask = undefined;
    }
  }

  /** 自動コミットの失敗を利用者へ知らせる */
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

  /** 現在の版にセグメントが十分あるテーブルがあれば、コンパクションを行う */
  async #maybeCompact(): Promise<void> {
    if (this.#autoCompactMinSegments <= 0) {
      return;
    }
    const snapshot = await this.#openSnapshot();
    try {
      const counts = new Map<string, number>();
      for (const segment of snapshot.segments) {
        counts.set(segment.table, (counts.get(segment.table) ?? 0) + 1);
      }
      if (![...counts.values()].some((count) => count >= this.#autoCompactMinSegments)) {
        return;
      }
    } finally {
      await snapshot.close();
    }
    await this.#runCompaction(false);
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
   * テーブルごとに、メタデータの更新時刻が指定した時刻以前である最も新しい
   * バージョンを選ぶ。その時刻より後に作られたテーブルは含まれない。
   */
  async #loadRecordsAt(timestampMs: number): Promise<Map<string, CatalogRecord>> {
    const records = new Map<string, CatalogRecord>();
    for (const table of this.#tables.keys()) {
      const versions = await this.#catalog.listVersions(table);
      let found: CatalogRecord | undefined;
      for (const record of versions) {
        if (lastUpdatedMsOf(record) <= timestampMs) {
          found = record;
        }
      }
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
   * カタログに保存しているスキーマに対して、登録しようとしているスキーマがどう違うかを返す
   *
   * 同じなら `same`、末尾への NULL を許容するカラムの追加なら `extend`、
   * それ以外の変更は `mismatch` である。
   */
  async #schemaChangeOf(
    name: string,
    fields: readonly FieldDefinition[],
    defaults: ColumnDefaults,
  ): Promise<"same" | "extend" | "mismatch"> {
    const record = await this.#catalog.load(name);
    if (record === undefined) {
      return "same";
    }
    if (await matchesIcebergSchema(record, fields)) {
      return "same";
    }
    const current = userFieldsOfMetadata(record.metadataBytes);
    if (current === undefined || !fieldsExtend(current, fields)) {
      return "mismatch";
    }
    // 既存の行を埋める必要があるため、NULL を許容しないカラムには既定値が要る
    for (const field of fields.slice(current.length)) {
      if (!field.nullable && defaults[field.name] === undefined) {
        return "mismatch";
      }
    }
    return "extend";
  }

  /**
   * カタログに保存しているスキーマと、登録しようとしているスキーマが同じかどうかを確かめる
   *
   * Iceberg のスキーマは field ID でカラムを識別する。違うスキーマで登録し直すと、
   * 同じ field ID が別のカラムを指すことになり、過去のデータを誤って読む。
   */
  async #ensureSchemaMatches(
    name: string,
    fields: readonly IcebergFieldDefinition[],
  ): Promise<void> {
    const record = await this.#catalog.load(name);
    if (record === undefined) {
      return;
    }
    if (!(await matchesIcebergSchema(record, fields))) {
      throw new SchemaMismatchError(name);
    }
  }

  /**
   * カタログに記録した shredding の構成と、登録しようとしている構成が同じか確かめる
   *
   * 構成が変わると、既存ファイルの `typed_value` の持ち方が新しく書くファイルと食い違う。
   */
  async #ensureShreddingMatches(name: string, schema: JsonSchema): Promise<void> {
    const record = await this.#catalog.load(name);
    if (record === undefined) {
      return;
    }
    const recorded = shreddedColumnsOf(record.metadataBytes);
    const requested = [...jsonShreddedKeysOf(schema, jsonColumnsOf(schema))];
    if (recorded === undefined) {
      // 記録のない古いカタログは、Shredding しない構成として扱う
      if (requested.length > 0) {
        throw new SchemaMismatchError(name);
      }
      return;
    }
    if (recorded.length !== requested.length || recorded.some((key) => !requested.includes(key))) {
      throw new SchemaMismatchError(name);
    }
  }

  /**
   * テーブルの partition spec の履歴を決める
   *
   * 登録済みのテーブルは、このストアが保持している履歴を使う。まだ登録していない場合は
   * カタログの metadata.json から履歴を読む。どちらの場合も、登録しようとしている現在の
   * spec が履歴の現在の spec と同じでなければ、[`PartitionSpecMismatchError`] にする。
   * spec を変えるときは `alterPartition` を使う。
   */
  async #partitionHistoryFor(
    name: string,
    partition: readonly PartitionDefinition[],
    fields: readonly FieldDefinition[],
  ): Promise<PartitionHistory> {
    const registered = this.#tables.get(name);
    if (registered !== undefined) {
      const history = registered.partitions;
      if (!isSamePartitionDefinition(currentPartitionOf(history), partition)) {
        throw new PartitionSpecMismatchError(name);
      }
      return history;
    }
    const record = await this.#catalog.load(name);
    if (record === undefined) {
      return partitionHistoryOf(partition);
    }
    const history = partitionHistoryOfMetadata(record.metadataBytes);
    if (history === undefined) {
      throw new PartitionSpecMismatchError(name);
    }
    // 現在の spec が一致することを確かめる
    if (!isSamePartitionDefinition(currentPartitionOf(history), partition)) {
      throw new PartitionSpecMismatchError(name);
    }
    // 履歴のすべての spec が、登録するスキーマと整合することを確かめる
    for (const spec of history.specs) {
      validatePartition(spec, fields);
    }
    // 記録した spec のフィールド名も、組み立て直した spec と一致しなければならない。
    // 一致しないと、field ID と名前の対応が変わって古いデータを誤って読む
    const recorded = partitionSpecsOfMetadata(record.metadataBytes);
    if (recorded === undefined) {
      throw new PartitionSpecMismatchError(name);
    }
    for (const [index, spec] of history.specs.entries()) {
      const expected = expectedPartitionSpec(spec, fields);
      const actual = recorded[index];
      if (actual === undefined || !isSameMetadataPartitionSpec(actual, expected)) {
        throw new PartitionSpecMismatchError(name);
      }
    }
    return history;
  }

  /** テーブル 1 つ分の既存ファイルを、新しいスキーマで書き直す */
  async #rewriteTableSchema(
    table: string,
    record: CatalogRecord,
    schema: Schema,
    defaults: ColumnDefaults,
    rewrittenPaths: Set<string>,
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
      if (result.compacted === 0) {
        throw new Error(`cannot rewrite a table for a schema change: table=${table}`);
      }
      for (const path of paths) {
        rewrittenPaths.add(path);
      }
    }
  }

  /**
   * スキーマを広げたテーブルの既存ファイルを、新しいスキーマで書き直す
   *
   * 公開はしない。呼び出し側が、返したスナップショットを閉じる。
   */
  async #rewriteSchemas(): Promise<{
    readonly previousRecords: ReadonlyMap<string, CatalogRecord>;
    readonly before: Snapshot;
    readonly after: Snapshot;
    readonly outputs: readonly SegmentInfo[];
    readonly replaced: readonly SegmentInfo[];
  }> {
    const before = await this.#store.snapshotWithoutLease();
    let after: Snapshot | undefined;
    try {
      const previousRecords = await this.#loadRecords();
      const currentPaths = new Set<string>();
      for (const record of previousRecords.values()) {
        for (const path of pathsOf(record)) {
          currentPaths.add(path);
        }
      }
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
          );
        }
      }
      after = await this.#store.snapshotWithoutLease();
      const beforeIds = new Set(before.segments.map((segment) => segment.id));
      const outputs = after.segments.filter((segment) => !beforeIds.has(segment.id));
      // スキーマの書き直しでは、入力をそのまま指定しているため、パスで置き換えを求める
      const replaced = before.segments.filter(
        (input) => currentPaths.has(input.path) && rewrittenPaths.has(input.path),
      );
      return { previousRecords, before, after, outputs, replaced };
    } catch (error) {
      await after?.close();
      // 途中まで書き直した出力は、公開しないまま確定済みの一覧に残る。再起動の復旧で
      // 拾い直されないよう、一覧から外して削除待ちに載せる
      const interrupted = await this.#store.snapshotWithoutLease();
      let outputPaths: string[];
      try {
        outputPaths = interrupted.segments
          .filter(
            (segment) =>
              !before.segments.some((previous) => previous.id === segment.id) &&
              this.#tables.has(segment.table),
          )
          .map((segment) => segment.path);
      } finally {
        await interrupted.close();
      }
      await retireFailedRewriteOutputs(this.#catalog, this.#store, outputPaths);
      await before.close();
      throw error;
    }
  }

  /**
   * スキーマを広げたテーブルの既存ファイルを、新しいスキーマで書き直して公開する
   *
   * 現在のスナップショットのファイルがすべて新しいスキーマになるよう、すべてのパーティションを
   * 書き直す。元のファイルは、過去の版が参照しなくなるまで残す。
   */
  async #rewriteSchemasAndPublish(): Promise<void> {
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
      ];
      await this.#publishCompaction(
        rewrite.previousRecords,
        rewrite.after,
        catalogSegments,
        rewrite.outputs,
        rewrite.replaced,
      );
    } finally {
      await rewrite.after.close();
      await rewrite.before.close();
    }
  }

  /** カタログの書き込みロックの下で、新しい版、期限切れの版、削除待ちを原子的に更新する */
  async #publishAndExpire(
    records: readonly CatalogRecord[],
    expiredByAge: ReadonlyMap<string, ReadonlySet<number>> = new Map(),
    unusedPaths: ReadonlySet<string> = new Set(),
  ): Promise<void> {
    const publications = new Map(records.map((record) => [record.table, record]));
    const tables = new Set([...(await this.#catalog.listTables()), ...publications.keys()]);
    const expiredVersions = new Map<string, number[]>();
    const candidates = new Set(unusedPaths);
    const referenced = new Set<string>();

    for (const table of tables) {
      const publication = publications.get(table);
      const current = publication ?? (await this.#catalog.load(table));
      const byAge = expiredByAge.get(table);
      const versions = await this.#catalog.listVersions(table);
      const retained = versions.filter((record) => byAge?.has(record.version) !== true);
      // 現行の metadata.json に履歴が残るため、新しい版を公開するテーブルだけ保持数を適用する。
      const removed = new Set(
        publication === undefined
          ? []
          : retained.slice(0, Math.max(0, retained.length - this.#snapshotRetentionCount + 1)),
      );
      const expired: number[] = [];
      for (const record of versions) {
        if (
          record.version !== current?.version &&
          (byAge?.has(record.version) === true || removed.has(record))
        ) {
          expired.push(record.version);
          for (const file of record.dataFiles) {
            candidates.add(file.relativePath);
          }
          for (const path of deletionVectorPathsOf(record)) {
            candidates.add(path);
          }
        } else {
          for (const file of record.dataFiles) {
            referenced.add(file.relativePath);
          }
          for (const path of deletionVectorPathsOf(record)) {
            referenced.add(path);
          }
        }
      }
      for (const file of current?.dataFiles ?? []) {
        referenced.add(file.relativePath);
      }
      for (const path of deletionVectorPathsOf(current)) {
        referenced.add(path);
      }
      if (expired.length > 0) {
        expiredVersions.set(table, expired);
      }
    }
    for (const path of referenced) {
      candidates.delete(path);
    }
    if (records.length > 0 || expiredVersions.size > 0 || candidates.size > 0) {
      await this.#catalog.publishMaintenance(records, expiredVersions, candidates);
    }
  }

  /** 期限切れパーティションを新しい Iceberg スナップショットから外す */
  async #expireData(): Promise<void> {
    const retention = this.#retention;
    if (retention === undefined) {
      return;
    }
    const clock = await this.#store.maintenanceClock();
    // どのテーブルも起動後の猶予を過ぎていなければ、ファイルやカタログを走査しない。
    if (
      clock.elapsedMs < (retention.maxAgeMs ?? Number.POSITIVE_INFINITY) &&
      !Object.values(retention.tableMaxAgeMs ?? {}).some((age) => clock.elapsedMs >= age)
    ) {
      return;
    }
    // パーティションの終了時刻は、テーブルの partition spec の時間 transform から決まる。
    // カタログの現在の版から spec の履歴を読み、テーブルごとに引けるようにする
    const currents = new Map<string, CatalogRecord | undefined>();
    const histories = new Map<string, PartitionHistory | undefined>();
    for (const table of await this.#catalog.listTables()) {
      const current = await this.#catalog.load(table);
      currents.set(table, current);
      histories.set(
        table,
        this.#tables.get(table)?.partitions ??
          (current === undefined ? undefined : partitionHistoryOfMetadata(current.metadataBytes)),
      );
    }
    const specOf = (table: string, specId: number): readonly PartitionDefinition[] | undefined =>
      histories.get(table)?.specs[specId];

    const snapshot = await this.#store.snapshotWithoutLease();
    const expiredSegments = new Set<string>();
    try {
      for (const segment of snapshot.segments) {
        // 値 transform だけのパーティションは受け付けた時刻を持たないため期限切れにしない
        const deadline = isTimePartitionSegment(segment)
          ? expiryCutoffOf(retention, segment.table, clock)
          : undefined;
        const spec =
          deadline === undefined ? undefined : specOf(segment.table, segment.partitionSpecId);
        const end =
          spec === undefined
            ? undefined
            : specPartitionEndOf(spec, BigInt(segment.partitionStartMs));
        if (deadline !== undefined && end !== undefined && end <= deadline) {
          expiredSegments.add(segment.path);
        }
      }
    } finally {
      await snapshot.close();
    }

    const records: CatalogRecord[] = [];
    const expiredByAge = new Map<string, ReadonlySet<number>>();
    for (const [table, current] of currents) {
      const deadline = expiryCutoffOf(retention, table, clock);
      if (current !== undefined && deadline !== undefined) {
        const result = await this.#expireTableFiles(
          table,
          current,
          deadline,
          (specId) => specOf(table, specId),
          histories.get(table),
        );
        if (result !== undefined) {
          if (result.expiredVersions.size > 0) {
            expiredByAge.set(table, result.expiredVersions);
          }
          if (result.record !== undefined) {
            records.push(result.record);
          }
        }
      }
    }
    if (records.length > 0 || expiredByAge.size > 0 || expiredSegments.size > 0) {
      await this.#publishAndExpire(records, expiredByAge, expiredSegments);
    }
  }

  /**
   * テーブルのカタログの版から、期限切れのデータファイルを外した新しい版を組み立てる
   *
   * 期限切れのデータファイルが 1 つも無い場合でも、期限切れのパーティションを参照する過去版が
   * あれば、その版を返す。データファイルの期限は、spec の時間 transform とカタログに記録した
   * パーティションの開始時刻から決める。
   */
  async #expireTableFiles(
    table: string,
    current: CatalogRecord,
    deadline: bigint,
    specOf: (specId: number) => readonly PartitionDefinition[] | undefined,
    history: PartitionHistory | undefined,
  ): Promise<
    | {
        readonly record: CatalogRecord | undefined;
        readonly expiredVersions: ReadonlySet<number>;
      }
    | undefined
  > {
    const expired = (file: {
      readonly relativePath: string;
      readonly partitionStartMs?: number;
    }): boolean => {
      const end = partitionEndOf(file, specOf);
      return end !== undefined && end <= deadline;
    };
    const versions = await this.#catalog.listVersions(table);
    // 書き直しでパスが変わった過去版も、同じ期限切れパーティションを参照していれば外す。
    // 現行版から期限切れファイルが消えている場合でも、過去版だけを外せるようにする
    const expiredVersions = new Set(
      versions.filter((record) => record.dataFiles.some(expired)).map((record) => record.version),
    );
    const removed = new Set(current.dataFiles.filter(expired).map((file) => file.relativePath));
    if (removed.size === 0) {
      return expiredVersions.size === 0 ? undefined : { record: undefined, expiredVersions };
    }
    const retained = this.#previousVersions(
      versions.filter((record) => !expiredVersions.has(record.version)),
    );
    // spec の履歴も渡し、削除後の metadata でも古い spec のデータを読めるようにする
    const record = await buildDeleteSnapshot(
      current,
      removed,
      retained,
      history === undefined ? undefined : currentPartitionOf(history),
      history?.specs,
      history?.currentSpecId,
    );
    return { record, expiredVersions };
  }

  /** 次の版を作った後も保持する過去版 */
  #previousVersions(versions: readonly CatalogRecord[]): readonly CatalogRecord[] {
    return versions.slice(Math.max(0, versions.length - this.#snapshotRetentionCount + 1));
  }

  /** 参照を外したファイルを削除し、削除が済んだものだけを再試行の対象から外す */
  async #reclaimFiles(): Promise<void> {
    const pending = await this.#catalog.retiredFiles();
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

  /** 自動コミットを無効にしている場合も、既存データの回収は進める */
  async #runRetention(): Promise<void> {
    if (this.#retention === undefined) {
      const pending = await this.#catalog.retiredFiles();
      if (pending.length === 0) {
        return;
      }
    }
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("expire data");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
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
    after: Snapshot,
    catalogSegments: readonly SegmentInfo[],
    outputs: readonly SegmentInfo[],
    replaced: readonly SegmentInfo[],
  ): Promise<void> {
    try {
      const publishedRecords: CatalogRecord[] = [];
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
            getFile: after.getFile,
            close: () => Promise.resolve(),
          };
          const replacedOfTable = replaced.filter((segment) => segment.table === table);
          const outputsOfTable = outputs.filter((segment) => segment.table === table);
          const { rewrittenFiles, deleteFiles } = await this.#replacedArtifacts(
            table,
            previous,
            version,
            outputsOfTable,
            replacedOfTable,
          );
          publishedRecords.push(
            await this.#buildRecord(
              table,
              registered,
              tableSnapshot,
              version,
              replacedOfTable,
              rewrittenFiles,
              deleteFiles,
            ),
          );
        }
      }
      if (publishedRecords.length > 0) {
        await this.#publishAndExpire(publishedRecords);
      }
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
  ): Promise<CatalogRecord> {
    if (replaced.length === 0) {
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
  ): Promise<CatalogRecord> {
    const versions = await this.#catalog.listVersions(table);
    // カタログに実在し、公開後も参照できる過去版だけを metadata に載せる。
    const latestMetadata = versions.at(-1);
    const retained = this.#previousVersions(versions);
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
    return toIcebergCatalogRecord(
      await buildIcebergFromFields({
        directory: this.#directory,
        table,
        snapshot,
        version,
        fields:
          registered.kind === "scalar"
            ? fieldsOf(registered.schema)
            : fieldsForJson(registered.schema),
        ...(latestMetadata === undefined ? {} : { previous: latestMetadata }),
        retained,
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
   * そのデータは同じセッションの次の自動コミットまたは明示的な commit で公開される。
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
      // 新しい書き込みが容量不足でも、先に不要なファイルの回収を試す。
      await this.#expireData();
      await this.#reclaimFiles();
      await this.#store.commit();
      if (this.#retention !== undefined) {
        // コミットで確定したファイルも、公開前に期限を判定する。
        await this.#expireData();
        await this.#reclaimFiles();
      }
      // スキーマを広げたテーブルは、既存のファイルを書き直し、通常のコミットと同じ 1 つの版にまとめる
      const schemaRewrite =
        this.#pendingSchemaChanges.size > 0 ? await this.#rewriteSchemas() : undefined;
      let previousRecords: ReadonlyMap<string, CatalogRecord>;
      if (schemaRewrite === undefined) {
        previousRecords = await this.#loadRecords();
      } else {
        const { before, after, previousRecords: records } = schemaRewrite;
        await before.close();
        await after.close();
        previousRecords = records;
      }
      const replacedPaths = new Set((schemaRewrite?.replaced ?? []).map((segment) => segment.path));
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
      const snapshot = await this.#store.snapshot();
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
          (schemaRewrite?.outputs ?? []).map((segment) => segment.path),
        );
        const covered = uncoveredSegments.filter(
          (segment) =>
            !rewriteOutputPaths.has(segment.path) &&
            currentSegments.some((current) => rangesOverlap(current, segment)),
        );
        const coveredIds = new Set(covered.map((segment) => segment.id));
        const coveredPaths = covered.map((segment) => segment.path);
        if (coveredPaths.length > 0) {
          await this.#publishAndExpire([], new Map(), new Set(coveredPaths));
        }

        const records: CatalogRecord[] = [];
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
            if (replacedPaths.has(path)) {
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
          if (!unchanged || schemaChanged || partitionChanged) {
            const tableSnapshot: Snapshot = {
              segments,
              getFile: snapshot.getFile,
              close: () => Promise.resolve(),
            };
            const version = (previous?.version ?? 0) + 1;
            records.push(
              await this.#buildCommitRecord(
                table,
                registered,
                tableSnapshot,
                version,
                previous,
                replacedByTable.get(table) ?? [],
                outputsByTable.get(table) ?? [],
              ),
            );
          }
        }
        if (records.length > 0) {
          await this.#publishAndExpire(records);
        }
        // 公開できたため、スキーマの書き換えと spec の変更を完了する
        this.#pendingSchemaChanges.clear();
        this.#pendingPartitionChanges.clear();
      } catch (error) {
        // 公開できなかった書き換えの出力は、確定済みの一覧から外したうえで削除待ちに載せる。
        // 一覧から外すだけでは、再起動の復旧で完全なファイルとして拾い直され、
        // 次のコミットで追記ファイルとして公開されて行が二重になる
        const outputPaths = (schemaRewrite?.outputs ?? []).map((segment) => segment.path);
        await retireFailedRewriteOutputs(this.#catalog, this.#store, outputPaths);
        throw error;
      } finally {
        await snapshot.close();
      }
      await this.#reclaimFiles();
    } finally {
      await release();
    }
  }

  /**
   * カタログが参照しているセグメントだけを返す
   *
   * カタログに記録がないテーブルは含まれない。返した一覧を閉じるまで、カタログの
   * 読み取りロックと、基になるストアの読み取りロックを保持する。
   *
   * バージョンを指定した場合は、保持しているそのバージョンのスナップショットを返す。
   * 期限切れになったバージョンは読めず、[`SnapshotVersionNotFoundError`] になる。
   */
  snapshot(version?: number): Promise<CatalogSnapshot> {
    return this.#openSnapshot(version);
  }

  /**
   * 指定した時刻以前の最新のスナップショットを返す
   *
   * Iceberg のメタデータに書いた更新時刻が、指定した時刻以前である最も新しい
   * スナップショットを返す。保持しているスナップショットがすべて指定した時刻より
   * 新しい場合は、[`SnapshotAtNotFoundError`] になる。
   */
  snapshotAt(timestampMs: number): Promise<CatalogSnapshot> {
    return this.#openSnapshotAt(timestampMs);
  }

  /** スナップショットを開く。Iceberg の構造を扱う内部の入口 */
  #openSnapshot(version?: number): Promise<CatalogSnapshot> {
    return this.#openSnapshotWith(async () => {
      const records = await this.#loadRecords(version);
      // 登録しているテーブルが 1 つもない場合は、版が存在するかを判断できない
      if (version !== undefined && records.size === 0 && this.#tables.size > 0) {
        throw new SnapshotVersionNotFoundError(version);
      }
      return records;
    });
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
    });
  }

  /** レコードを解決してスナップショットを開く */
  async #openSnapshotWith(
    resolveRecords: () => Promise<Map<string, CatalogRecord>>,
  ): Promise<CatalogSnapshot> {
    if (this.#closed) {
      throw new Error("store is closed");
    }
    const release = await this.#withCatalogLockStep(() =>
      acquireCatalogReadLock(this.#catalogLock),
    );
    let inner: Snapshot;
    try {
      inner = await this.#store.snapshot();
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
        try {
          await inner.close();
        } finally {
          await release();
        }
      };
      this.#snapshotReleases.add(close);
      return {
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
  ): Promise<Result> {
    const snapshot = await this.#openSnapshot();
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
    return this.#runCompaction(true);
  }

  /**
   * コンパクションを 1 回実行する
   *
   * `maintainBefore` が false の場合は、コンパクションの前に期限切れと回収を行わない。
   * 自動の周期では、直前に commit が同じ保守を行っているため、重ねて走らせない。
   */
  async #runCompaction(maintainBefore: boolean): Promise<CompactionResult> {
    // このストアの snapshot を開いたままだと、自分が保持している共有ロックを待ち続ける。
    // 検査と取得は直列化する
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("compact");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      if (maintainBefore) {
        await this.#expireData();
        await this.#reclaimFiles();
      }
      const result = await this.#compactUnderCatalogLock();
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
      const rows = await this.withSnapshot((snapshot) => {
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
      });
      return rows;
    }
    const rows = await this.withSnapshot((snapshot) => {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        return [];
      }
      // カタログのスキーマで読む。登録済みのスキーマは、コミット前のカラム追加を
      // 反映しているため、まだ書き直していないファイルには無いカラムを含む
      const fields = catalogFieldsOf(record, registered.schema);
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
    });
    return rows;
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
    return this.#readStream(tableName, registered.schema, options.where);
  }

  /** スナップショットを開いたまま、行を 1 ファイルずつ返す */
  async *#readStream(
    tableName: string,
    schema: Schema,
    where: ReadFilter | undefined,
  ): AsyncGenerator<Readonly<Record<string, unknown>>> {
    const snapshot = await this.snapshot();
    try {
      const record = snapshot.records.get(tableName);
      if (record === undefined) {
        return;
      }
      const fields = catalogFieldsOf(record, schema);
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
    const snapshot = await this.snapshot();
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
    // JSON テーブルは、型付きのカラムだけを述語に渡す。VARIANT の payload は読まない
    const buildFields =
      registered.kind === "scalar" ? fieldsOf(registered.schema) : fieldsForJson(registered.schema);
    const release = await this.#withCatalogLockStep(() => {
      if (hasOpenCatalogReadLock(this.#catalogLock)) {
        throw new SnapshotOpenError("deleteWhere");
      }
      return acquireWriteLock(this.#catalogLock);
    });
    try {
      const record = await this.#catalog.load(tableName);
      if (record === undefined) {
        return 0;
      }
      const versions = await this.#catalog.listVersions(tableName);
      const retained = this.#previousVersions(versions);
      const inner = await this.#store.snapshot();
      try {
        const tableSegments = inner.segments.filter((segment) => segment.table === tableName);
        // 削除位置は Puffin にだけ持つ。繰り返しの削除では、そこから読み直して統合する
        const existing = await readDeletionPositions(this.#directory, record.deleteFiles ?? []);
        // 走査するカラムもカタログのスキーマから決める。登録済みのスキーマは、
        // コミット前のカラム追加を反映しており、まだ書き直していないファイルに無い
        const scanFields =
          registered.kind === "scalar"
            ? catalogFieldsOf(record, registered.schema)
            : jsonColumnsOf(registered.schema);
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

        const tableSnapshot: Snapshot = {
          segments: tableSegments,
          getFile: inner.getFile,
          close: () => Promise.resolve(),
        };
        const built = await buildIcebergFromFields({
          directory: this.#directory,
          table: tableName,
          snapshot: tableSnapshot,
          version: record.version + 1,
          previous: record,
          retained,
          fields: buildFields,
          operation: "delete",
          deleteFiles,
          partition: currentPartitionOf(registered.partitions),
          partitions: registered.partitions.specs,
          defaultSpecId: registered.partitions.currentSpecId,
        });
        await this.#publishAndExpire([toIcebergCatalogRecord(built)]);
        return scan.newlyDeleted;
      } finally {
        await inner.close();
      }
    } finally {
      await release();
    }
  }

  /** カタログを排他している間に、読み取り用のファイルを残したまま 1 組を書き直す */
  async #compactUnderCatalogLock(): Promise<CompactionResult> {
    const before = await this.#store.snapshot();
    try {
      // スキーマを広げたテーブルは、カタログを公開する前に既存のファイルを書き直す
      if (this.#pendingSchemaChanges.size > 0) {
        await this.#rewriteSchemasAndPublish();
        this.#pendingSchemaChanges.clear();
      }
      const previousRecords = await this.#loadRecords();
      const retainedPaths = await this.#retainedPathsOf();
      const currentPaths = new Set<string>();
      for (const record of previousRecords.values()) {
        for (const path of dataPathsOf(record)) {
          currentPaths.add(path);
        }
      }
      const unpublished = before.segments.some(
        (segment) => this.#tables.has(segment.table) && !retainedPaths.has(segment.path),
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
        if (complete) {
          rewriteTables.add(table);
        }
      }
      if (rewriteTables.size === 0) {
        return { compacted: 0, replaced: 0 };
      }
      // 登録しているテーブルのうち、来歴を復元できるものだけを書き換える
      const result = await this.#store.rewrite([...rewriteTables], lineage);
      if (result.compacted === 0 && result.replaced === 0) {
        return result;
      }

      const after = await this.#store.snapshotWithoutLease();
      try {
        // rewrite で追加された出力と、出力が置き換えた元のセグメントを求める
        const beforeIds = new Set(before.segments.map((segment) => segment.id));
        const outputs = after.segments.filter((segment) => !beforeIds.has(segment.id));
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
        const catalogSegments = [
          ...before.segments.filter(
            (segment) => currentPaths.has(segment.path) && !replacedIds.has(segment.id),
          ),
          ...outputs,
        ];

        await this.#publishCompaction(previousRecords, after, catalogSegments, outputs, replaced);
      } finally {
        await after.close();
      }
      return result;
    } finally {
      await before.close();
    }
  }

  /**
   * ストアを閉じ、カタログが参照していない Parquet を回収してからカタログを閉じる
   *
   * ほかのタブが同じストアを開いている場合は、ファイルの安全性を優先して回収しない。
   */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    if (this.#autoCommitTimer !== undefined) {
      clearInterval(this.#autoCommitTimer);
      this.#autoCommitTimer = undefined;
    }
    const releases = [...this.#snapshotReleases];
    this.#snapshotReleases.clear();
    await Promise.allSettled(releases.map((close) => close()));
    await this.#autoCommitTask;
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
              await gcOrphanFiles(this.#directory, this.#catalog, this.#catalogName);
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
  retention: RetentionOptions | undefined,
): Promise<StartupExpiryCandidates> {
  if (retention === undefined) {
    return { partitions: 0, segments: 0, bytes: 0n };
  }
  const { wallMs } = await store.maintenanceClock();
  const bootWall = BigInt(wallMs);
  const partitions = new Set<string>();
  let segments = 0;
  let bytes = 0n;
  for (const table of await catalog.listTables()) {
    const age = retentionAgeOf(retention, table);
    const record = age === undefined ? undefined : await catalog.load(table);
    if (record !== undefined && age !== undefined) {
      // パーティションの終了時刻は、カタログに記録した spec の履歴から決める
      const history = partitionHistoryOfMetadata(record.metadataBytes);
      const specOf = (specId: number) => history?.specs[specId];
      const deadline = bootWall - BigInt(age);
      for (const file of record.dataFiles) {
        const end = partitionEndOf(file, specOf);
        if (end !== undefined && end <= deadline) {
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

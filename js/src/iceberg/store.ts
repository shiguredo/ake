// Iceberg を前提にしたストア。
//
// ake の通常の Store は OPFS にあるセグメントをそのまま見せる。このストアは、
// IndexedDB の Iceberg カタログを可視性の正本にする。
//
// - 一定間隔または commit のたびに、エンジンが確定したセグメントを Iceberg の
//   データファイルとしてカタログへ公開する
// - snapshot は、カタログが参照しているデータファイルだけを返す
// - カタログを更新できなかった場合、そのデータは次に公開するまで snapshot に出てこない
// - コンパクションは、カタログが参照しているファイルだけで行い、終わった後に
//   カタログを新しいセグメントへ切り替える
//
// すべての書き込みをこのクラス経由で行うこと。

import type { JsonSchema, JsonTable } from "../json.ts";
import { acquireReadLock, acquireWriteLock, catalogLockName } from "../lock.ts";
import type { Schema } from "../schema.ts";
import { Store, openConfiguredStore } from "../store.ts";
import type {
  DroppedRows,
  RetentionDrop,
  RetentionDropFailed,
  Snapshot,
  StoreOptions,
} from "../store.ts";
import type { Table } from "../table.ts";
import type { CompactionResult, StartupExpiryCandidates } from "../wasm.ts";
import { IcebergCatalog, toCatalogRecord } from "./catalog.ts";
import type { CatalogRecord } from "./catalog.ts";
import { buildIcebergJsonTable, buildIcebergTable, segmentRelativePathOf } from "./export.ts";
import { gcOrphanParquet } from "./gc.ts";

/** IcebergStore を開くときの設定 */
export interface IcebergStoreOptions extends StoreOptions {
  /** IndexedDB のカタログの名前。省略した場合はディレクトリから作る */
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
}

/** ディレクトリから既定のカタログ名を作る */
function defaultCatalogName(directory: string): string {
  return `ake-${directory}`;
}

/** IcebergStore で登録したテーブル */
type RegisteredTable =
  | { readonly kind: "scalar"; readonly schema: Schema }
  | { readonly kind: "json"; readonly schema: JsonSchema };

/** Iceberg のカタログとデータファイルを、同じ時点で見せるスナップショット */
export interface IcebergSnapshot extends Snapshot {
  /** テーブル名ごとのカタログレコード */
  readonly records: ReadonlyMap<string, CatalogRecord>;
}

/** カタログのレコードが参照する相対パスの集合を返す */
function pathsOf(record: CatalogRecord | undefined): Set<string> {
  const paths = new Set<string>();
  if (record !== undefined) {
    for (const file of record.dataFiles) {
      paths.add(file.relativePath);
    }
  }
  return paths;
}

/** カタログが参照するファイルだけを見せるストア */
export class IcebergStore {
  readonly #store: Store;
  readonly #catalog: IcebergCatalog;
  readonly #directory: string;
  readonly #catalogLock: string;
  readonly #autoCommitIntervalMs: number;
  readonly #autoCompactMinSegments: number;
  /** このストアで登録したテーブル */
  readonly #tables = new Map<string, RegisteredTable>();
  /** 閉じていない snapshot が保持しているカタログの読み取りロックの解放関数 */
  readonly #snapshotReleases = new Set<() => Promise<void>>();
  /** 自動コミットのタイマー */
  #autoCommitTimer: ReturnType<typeof setInterval> | undefined;
  /** 自動コミットが実行中かどうか */
  #autoCommitRunning = false;
  /** 閉じる処理を始めたかどうか */
  #closed = false;

  private constructor(
    store: Store,
    catalog: IcebergCatalog,
    directory: string,
    catalogLock: string,
    autoCommitIntervalMs: number,
    autoCompactMinSegments: number,
  ) {
    this.#store = store;
    this.#catalog = catalog;
    this.#directory = directory;
    this.#catalogLock = catalogLock;
    this.#autoCommitIntervalMs = autoCommitIntervalMs;
    this.#autoCompactMinSegments = autoCompactMinSegments;
  }

  /**
   * ストアとカタログを開く
   *
   * エンジンを起動する前に、カタログが参照していない Parquet を回収する。前回の
   * 公開に失敗したデータが対象である。開いた後は、一定間隔で自動的にカタログを更新する。
   */
  static async open(options: IcebergStoreOptions): Promise<IcebergStore> {
    const catalogName = options.catalogName ?? defaultCatalogName(options.directory);
    const catalog = await IcebergCatalog.open(catalogName);
    try {
      await gcOrphanParquet(options.directory, catalog);
      // カタログを更新しない自動コンパクションは行わない。コンパクションは compact() で明示する
      const store = await openConfiguredStore(options, { compactionMinSegments: 4_294_967_295 });
      const icebergStore = new IcebergStore(
        store,
        catalog,
        options.directory,
        catalogLockName(catalogName),
        options.autoCommitIntervalMs ?? 5000,
        options.autoCompactMinSegments ?? 12,
      );
      icebergStore.#startAutoCommit();
      return icebergStore;
    } catch (error) {
      catalog.close();
      throw error;
    }
  }

  /** テーブルを登録する。スキーマは commit 時のメタデータの組み立てに使う */
  async table<SchemaType extends Schema>(
    name: string,
    schema: SchemaType,
  ): Promise<Table<SchemaType>> {
    const table = await this.#store.table(name, schema);
    this.#tables.set(name, { kind: "scalar", schema });
    return table;
  }

  /** JSON テーブルを登録する。VARIANT は Iceberg v3 の variant として書き出す */
  async jsonTable(name: string, schema: JsonSchema): Promise<JsonTable> {
    const table = await this.#store.jsonTable(name, schema);
    this.#tables.set(name, { kind: "json", schema });
    return table;
  }

  /** 行を保存できずに捨てたときに呼ばれる関数 */
  get onDropped(): ((dropped: DroppedRows) => void) | undefined {
    return this.#store.onDropped;
  }

  set onDropped(handler: ((dropped: DroppedRows) => void) | undefined) {
    this.#store.onDropped = handler;
  }

  /** 期限切れのデータをドロップしたときに呼ばれる関数 */
  get onRetentionDrop(): ((dropped: RetentionDrop) => void) | undefined {
    return this.#store.onRetentionDrop;
  }

  set onRetentionDrop(handler: ((dropped: RetentionDrop) => void) | undefined) {
    this.#store.onRetentionDrop = handler;
  }

  /** 期限切れデータのドロップに失敗したときに呼ばれる関数 */
  get onRetentionDropFailed(): ((failed: RetentionDropFailed) => void) | undefined {
    return this.#store.onRetentionDropFailed;
  }

  set onRetentionDropFailed(handler: ((failed: RetentionDropFailed) => void) | undefined) {
    this.#store.onRetentionDropFailed = handler;
  }

  /** 保存できずに捨てた行数の合計 */
  get droppedRows(): number {
    return this.#store.droppedRows;
  }

  /** このエンジンの起動時に期限切れに見えたデータの概要 */
  get startupExpiryCandidates(): StartupExpiryCandidates {
    return this.#store.startupExpiryCandidates;
  }

  /** エンジンが実際に使っているリテンションの設定 */
  get retention() {
    return this.#store.retention;
  }

  /** ストレージが永続化されているかどうかと、容量の見積もりを取得する */
  static storageStatus() {
    return Store.storageStatus();
  }

  /** ストアとカタログを破棄する */
  static async destroy(directory: string, catalogName?: string): Promise<void> {
    await Store.destroy(directory);
    await IcebergCatalog.delete(catalogName ?? defaultCatalogName(directory));
  }

  /** 一定間隔で追加したデータを Iceberg へ公開する */
  #startAutoCommit(): void {
    if (this.#autoCommitIntervalMs <= 0) {
      return;
    }
    this.#autoCommitTimer = setInterval(() => {
      void this.#runAutoCommit();
    }, this.#autoCommitIntervalMs);
  }

  /** 自動コミットを 1 回実行する。失敗しても次の周期で再試行する */
  async #runAutoCommit(): Promise<void> {
    if (this.#closed || this.#autoCommitRunning) {
      return;
    }
    this.#autoCommitRunning = true;
    try {
      await this.commit();
      await this.#maybeCompact();
    } catch {
      // 次の周期で再試行する
    } finally {
      this.#autoCommitRunning = false;
    }
  }

  /** セグメント数が下限以上になったテーブルがあれば、自動コンパクションを行う */
  async #maybeCompact(): Promise<void> {
    if (this.#autoCompactMinSegments <= 0) {
      return;
    }
    const snapshot = await this.#store.snapshot();
    try {
      const counts = new Map<string, number>();
      for (const segment of snapshot.segments) {
        if (this.#tables.has(segment.table)) {
          counts.set(segment.table, (counts.get(segment.table) ?? 0) + 1);
        }
      }
      if (![...counts.values()].some((count) => count >= this.#autoCompactMinSegments)) {
        return;
      }
    } finally {
      await snapshot.close();
    }
    await this.compact();
  }

  /** 登録したテーブルのカタログレコードを読み込む */
  async #loadRecords(): Promise<Map<string, CatalogRecord>> {
    const records = new Map<string, CatalogRecord>();
    for (const table of this.#tables.keys()) {
      const record = await this.#catalog.load(table);
      if (record !== undefined) {
        records.set(table, record);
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

  /** テーブルのスキーマに応じた Iceberg のレコードを組み立てる */
  async #buildRecord(
    table: string,
    registered: RegisteredTable,
    snapshot: Snapshot,
    version: number,
  ): Promise<CatalogRecord> {
    const built =
      registered.kind === "scalar"
        ? await buildIcebergTable({
            directory: this.#directory,
            table,
            schema: registered.schema,
            snapshot,
            version,
          })
        : await buildIcebergJsonTable({
            directory: this.#directory,
            table,
            jsonSchema: registered.schema,
            snapshot,
            version,
          });
    return toCatalogRecord(built);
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
   * そのデータは次の自動コミットまたは明示的な commit で公開される。
   */
  async commit(): Promise<void> {
    const release = await acquireWriteLock(this.#catalogLock);
    try {
      const previousRecords = await this.#loadRecords();
      await this.#store.commit();
      const snapshot = await this.#store.snapshot();
      try {
        const records: CatalogRecord[] = [];
        for (const [table, registered] of this.#tables) {
          const segments = snapshot.segments.filter((segment) => segment.table === table);
          const previous = previousRecords.get(table);
          const previousPaths = pathsOf(previous);
          const currentPaths = new Set(segments.map((segment) => segmentRelativePathOf(segment)));
          const unchanged =
            previousPaths.size === currentPaths.size &&
            [...currentPaths].every((path) => previousPaths.has(path));
          if (!unchanged) {
            const tableSnapshot: Snapshot = {
              segments,
              getFile: snapshot.getFile,
              close: () => Promise.resolve(),
            };
            const version = (previous?.version ?? 0) + 1;
            records.push(await this.#buildRecord(table, registered, tableSnapshot, version));
          }
        }
        if (records.length > 0) {
          await this.#catalog.publishMany(records);
        }
      } finally {
        await snapshot.close();
      }
    } finally {
      await release();
    }
  }

  /**
   * カタログが参照しているセグメントだけを返す
   *
   * カタログに記録がないテーブルは含まれない。返した一覧を閉じるまで、カタログの
   * 読み取りロックと、基になるストアの読み取りロックを保持する。
   */
  async snapshot(): Promise<IcebergSnapshot> {
    const release = await acquireReadLock(this.#catalogLock);
    let inner: Snapshot;
    try {
      inner = await this.#store.snapshot();
    } catch (error) {
      await release();
      throw error;
    }
    try {
      const records = await this.#loadRecords();
      const visiblePaths = this.#visiblePathsOf(records);
      const segments = inner.segments.filter(
        (segment) =>
          this.#tables.has(segment.table) && visiblePaths.has(segmentRelativePathOf(segment)),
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
      return { segments, getFile: inner.getFile, close, records };
    } catch (error) {
      await inner.close();
      await release();
      throw error;
    }
  }

  /**
   * カタログが参照しているファイルだけでコンパクションし、カタログを切り替える
   *
   * 未公開のセグメントがある場合は、カタログが参照しているファイルを消さないよう、
   * コンパクションを拒否する。カタログを公開するまで読み取りリースを保持し、公開後に
   * 解放する。これにより、入力ファイルの削除は新しいカタログの公開後に行われる。
   */
  async compact(): Promise<CompactionResult> {
    const release = await acquireWriteLock(this.#catalogLock);
    try {
      const before = await this.#store.snapshot();
      let rewriteCompleted = false;
      let published = false;
      try {
        const previousRecords = await this.#loadRecords();
        const visiblePaths = this.#visiblePathsOf(previousRecords);
        const unpublished = before.segments.some(
          (segment) =>
            this.#tables.has(segment.table) && !visiblePaths.has(segmentRelativePathOf(segment)),
        );
        if (unpublished) {
          throw new Error("cannot compact: unpublished segments exist");
        }

        const result = await this.#store.compact();
        if (result.compacted === 0 && result.replaced === 0) {
          return result;
        }
        rewriteCompleted = true;

        const after = await this.#store.snapshotWithoutLease();
        try {
          const publishedRecords: CatalogRecord[] = [];
          for (const [table, registered] of this.#tables) {
            const previous = await this.#catalog.load(table);
            const version = (previous?.version ?? 0) + 1;
            publishedRecords.push(await this.#buildRecord(table, registered, after, version));
          }
          if (publishedRecords.length > 0) {
            await this.#catalog.publishMany(publishedRecords);
          }
        } finally {
          await after.close();
        }
        published = true;
        return result;
      } finally {
        // カタログを公開できた場合だけ、入力の削除を許す
        if (published || !rewriteCompleted) {
          await before.close();
        }
      }
    } finally {
      await release();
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
    try {
      // 閉じる前に、残っているデータを Iceberg として公開する
      await this.commit();
    } finally {
      try {
        await this.#store.close();
        await gcOrphanParquet(this.#directory, this.#catalog);
      } finally {
        this.#catalog.close();
      }
    }
  }
}

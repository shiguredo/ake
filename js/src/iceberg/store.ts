// Iceberg を前提にしたストア。
//
// ake の通常の Store は OPFS にあるセグメントをそのまま見せる。このストアは、
// IndexedDB の Iceberg カタログを可視性の正本にする。
//
// - commit のたびに、前回のカタログが参照していたファイルと、その commit で増えた
//   セグメントだけから Iceberg のメタデータを組み立てて公開する
// - snapshot は、カタログが参照しているデータファイルだけを返す
// - カタログを更新できなかった場合、その commit のデータは次に公開するまで見えない
// - コンパクションは、カタログが参照しているファイルだけで行い、終わった後に
//   カタログを新しいセグメントへ切り替える
//
// すべての書き込みをこのクラス経由で行うこと。通常の Store を同じディレクトリに開いて
// 書き込んだデータは、カタログにないため snapshot に出てこない。そのような未公開の
// セグメントがある間は、コンパクションを拒否する。

import type { JsonSchema, JsonTable } from "../json.ts";
import { acquireReadLock, acquireWriteLock, catalogLockName } from "../lock.ts";
import type { Schema } from "../schema.ts";
import { Store } from "../store.ts";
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
  /** IndexedDB のカタログの名前 */
  readonly catalogName: string;
}

/** IcebergStore で登録したテーブル */
type RegisteredTable =
  | { readonly kind: "scalar"; readonly schema: Schema }
  | { readonly kind: "json"; readonly schema: JsonSchema };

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
  /** このストアで登録したテーブル */
  readonly #tables = new Map<string, RegisteredTable>();
  /** 閉じていない snapshot が保持しているカタログの読み取りロックの解放関数 */
  readonly #snapshotReleases = new Set<() => Promise<void>>();
  /** 閉じる処理を始めたかどうか */
  #closed = false;

  private constructor(
    store: Store,
    catalog: IcebergCatalog,
    directory: string,
    catalogLock: string,
  ) {
    this.#store = store;
    this.#catalog = catalog;
    this.#directory = directory;
    this.#catalogLock = catalogLock;
  }

  /**
   * ストアとカタログを開く
   *
   * エンジンを起動する前に、カタログが参照していない Parquet を回収する。前回の
   * 公開に失敗したデータや、通常の Store から直接書き込まれたデータが対象である。
   */
  static async open(options: IcebergStoreOptions): Promise<IcebergStore> {
    const catalog = await IcebergCatalog.open(options.catalogName);
    try {
      await gcOrphanParquet(options.directory, catalog);
      const store = await Store.open(options);
      return new IcebergStore(
        store,
        catalog,
        options.directory,
        catalogLockName(options.catalogName),
      );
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
  static async destroy(directory: string, catalogName: string): Promise<void> {
    await Store.destroy(directory);
    await IcebergCatalog.delete(catalogName);
  }

  /** スナップショットの中で、指定したテーブルの最大連番を返す */
  #maxSequence(snapshot: Snapshot, table: string): bigint {
    let max = -1n;
    for (const segment of snapshot.segments) {
      if (segment.table === table && segment.lastSequence > max) {
        max = segment.lastSequence;
      }
    }
    return max;
  }

  /** カタログが参照するすべての相対パスを返す */
  async #visiblePaths(): Promise<Set<string>> {
    const paths = new Set<string>();
    for (const table of this.#tables.keys()) {
      const record = await this.#catalog.load(table);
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
   * 追加した行を確定し、その結果を Iceberg のカタログへ公開する
   *
   * コミットの前にカタログとセグメントの最大連番を記録しておき、コミットで増えた
   * セグメントだけを新しいスナップショットに加える。通常の Store から直接書き込まれた
   * セグメントは、カタログにないため引き継がない。
   *
   * カタログの読み書きは排他ロックで直列化する。読み取り中の snapshot がある間は、
   * その snapshot が閉じるまでコミットを待たせる。
   *
   * OPFS へのコミットが成功しても、カタログの公開に失敗した場合はリジェクトする。
   * そのデータは次に commit が成功するまで snapshot に出てこない。
   */
  async commit(): Promise<void> {
    const release = await acquireWriteLock(this.#catalogLock);
    try {
      const before = await this.#store.snapshot();
      const previousRecords = new Map<string, CatalogRecord | undefined>();
      const maxSequences = new Map<string, bigint>();
      try {
        for (const table of this.#tables.keys()) {
          previousRecords.set(table, await this.#catalog.load(table));
          maxSequences.set(table, this.#maxSequence(before, table));
        }
      } finally {
        await before.close();
      }

      await this.#store.commit();
      const snapshot = await this.#store.snapshot();
      try {
        const records: CatalogRecord[] = [];
        for (const [table, registered] of this.#tables) {
          const previous = previousRecords.get(table);
          const previousPaths = pathsOf(previous);
          const max = maxSequences.get(table) ?? -1n;
          const segments = snapshot.segments.filter(
            (segment) =>
              segment.table === table &&
              (segment.lastSequence > max || previousPaths.has(segmentRelativePathOf(segment))),
          );
          const tableSnapshot: Snapshot = {
            segments,
            getFile: snapshot.getFile,
            close: () => Promise.resolve(),
          };
          const version = (previous?.version ?? 0) + 1;
          records.push(await this.#buildRecord(table, registered, tableSnapshot, version));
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
   * カタログに記録がないテーブルや、通常の Store から直接コミットしたセグメントは
   * 含まれない。返した一覧を閉じるまで、カタログの読み取りロックと、基になる
   * ストアの読み取りロックを保持する。
   */
  async snapshot(): Promise<Snapshot> {
    const release = await acquireReadLock(this.#catalogLock);
    let inner: Snapshot;
    try {
      inner = await this.#store.snapshot();
    } catch (error) {
      await release();
      throw error;
    }
    try {
      const visiblePaths = await this.#visiblePaths();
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
      return { segments, getFile: inner.getFile, close };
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
   * コンパクションを拒否する。カタログの読み書きは排他ロックで直列化するため、
   * 切り替えの途中で新しい snapshot が古いカタログを読むことはない。
   */
  async compact(): Promise<CompactionResult> {
    const release = await acquireWriteLock(this.#catalogLock);
    try {
      // 未公開のセグメントがあると、コンパクションがカタログ参照中のファイルを消す
      const before = await this.#store.snapshot();
      try {
        const visiblePaths = await this.#visiblePaths();
        const unpublished = before.segments.some(
          (segment) =>
            this.#tables.has(segment.table) && !visiblePaths.has(segmentRelativePathOf(segment)),
        );
        if (unpublished) {
          throw new Error("cannot compact: unpublished segments exist");
        }
      } finally {
        await before.close();
      }

      const result = await this.#store.compact();
      if (result.compacted === 0 && result.replaced === 0) {
        return result;
      }

      const after = await this.#store.snapshot();
      try {
        const records: CatalogRecord[] = [];
        for (const [table, registered] of this.#tables) {
          const previous = await this.#catalog.load(table);
          const version = (previous?.version ?? 0) + 1;
          records.push(await this.#buildRecord(table, registered, after, version));
        }
        if (records.length > 0) {
          await this.#catalog.publishMany(records);
        }
      } finally {
        await after.close();
      }
      return result;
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
    const releases = [...this.#snapshotReleases];
    this.#snapshotReleases.clear();
    await Promise.allSettled(releases.map((close) => close()));
    try {
      await this.#store.close();
      await gcOrphanParquet(this.#directory, this.#catalog);
    } finally {
      this.#catalog.close();
    }
  }
}

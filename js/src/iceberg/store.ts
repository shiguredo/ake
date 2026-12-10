// Iceberg を前提にしたストア。
//
// ake の通常の Store は OPFS にあるセグメントをそのまま見せる。このストアは、
// IndexedDB の Iceberg カタログを可視性の正本にする。
//
// - commit のたびに、前回のカタログが参照していたファイルと、その commit で増えた
//   セグメントだけから Iceberg のメタデータを組み立てて公開する
// - snapshot は、カタログが参照しているデータファイルだけを返す
// - カタログを更新できなかった場合、その commit のデータは次に公開するまで見えない
//
// すべての書き込みをこのクラス経由で行うこと。通常の Store を同じディレクトリに開いて
// 書き込んだデータは、カタログにないため snapshot に出てこない。コンパクションはまだ
// このクラスに統合していない。

import type { JsonSchema, JsonTable } from "../json.ts";
import type { Schema } from "../schema.ts";
import { Store } from "../store.ts";
import type { Snapshot, StoreOptions } from "../store.ts";
import type { Table } from "../table.ts";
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

/** カタログが参照するファイルだけを見せるストア */
export class IcebergStore {
  readonly #store: Store;
  readonly #catalog: IcebergCatalog;
  readonly #directory: string;
  /** このストアで登録したテーブル */
  readonly #tables = new Map<string, RegisteredTable>();
  /** 閉じる処理を始めたかどうか */
  #closed = false;

  private constructor(store: Store, catalog: IcebergCatalog, directory: string) {
    this.#store = store;
    this.#catalog = catalog;
    this.#directory = directory;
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
      return new IcebergStore(store, catalog, options.directory);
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

  /**
   * 追加した行を確定し、その結果を Iceberg のカタログへ公開する
   *
   * コミットの前にカタログとセグメントの最大連番を記録しておき、コミットで増えた
   * セグメントだけを新しいスナップショットに加える。通常の Store から直接書き込まれた
   * セグメントは、カタログにないため引き継がない。
   *
   * OPFS へのコミットが成功しても、カタログの公開に失敗した場合はリジェクトする。
   * そのデータは次に commit が成功するまで snapshot に出てこない。
   */
  async commit(): Promise<void> {
    const before = await this.#store.snapshot();
    const previousRecords = new Map<string, CatalogRecord | undefined>();
    const maxSequences = new Map<string, bigint>();
    try {
      for (const table of this.#tables.keys()) {
        previousRecords.set(table, await this.#catalog.load(table));
        let max = -1n;
        for (const segment of before.segments) {
          if (segment.table === table && segment.lastSequence > max) {
            max = segment.lastSequence;
          }
        }
        maxSequences.set(table, max);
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
        const previousPaths = new Set<string>();
        if (previous !== undefined) {
          for (const file of previous.dataFiles) {
            previousPaths.add(file.relativePath);
          }
        }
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
        const built =
          registered.kind === "scalar"
            ? await buildIcebergTable({
                directory: this.#directory,
                table,
                schema: registered.schema,
                snapshot: tableSnapshot,
                version,
              })
            : await buildIcebergJsonTable({
                directory: this.#directory,
                table,
                jsonSchema: registered.schema,
                snapshot: tableSnapshot,
                version,
              });
        records.push(toCatalogRecord(built));
      }
      if (records.length > 0) {
        await this.#catalog.publishMany(records);
      }
    } finally {
      await snapshot.close();
    }
  }

  /**
   * カタログが参照しているセグメントだけを返す
   *
   * カタログに記録がないテーブルや、通常の Store から直接コミットしたセグメントは
   * 含まれない。返した一覧を閉じるまで、基になる読み取りロックは保持される。
   */
  async snapshot(): Promise<Snapshot> {
    const inner = await this.#store.snapshot();
    try {
      const visiblePaths = new Set<string>();
      for (const table of this.#tables.keys()) {
        const record = await this.#catalog.load(table);
        if (record !== undefined) {
          for (const file of record.dataFiles) {
            visiblePaths.add(file.relativePath);
          }
        }
      }
      const segments = inner.segments.filter(
        (segment) =>
          this.#tables.has(segment.table) && visiblePaths.has(segmentRelativePathOf(segment)),
      );
      return { segments, getFile: inner.getFile, close: inner.close };
    } catch (error) {
      await inner.close();
      throw error;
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
    try {
      await this.#store.close();
      await gcOrphanParquet(this.#directory, this.#catalog);
    } finally {
      this.#catalog.close();
    }
  }
}

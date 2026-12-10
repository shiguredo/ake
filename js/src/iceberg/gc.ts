// カタログが参照していない Parquet を、OPFS から回収する。
//
// ストアがほかのワーカーで開かれている間にファイルを削除すると、エンジンが持っている
// セグメントの一覧と実際のファイルが食い違う。GC は OpfsStorage.open() が取得する
// ストアの排他ロックを使い、誰もストアを開いていないときだけ実行する。
//
// カタログにレコードが 1 つもない場合は、まだ何も公開されていないストアを消さないよう、
// 削除を行わない。最初の公開より前のデータは、利用者が明示的に削除するまで残す。

import { OpfsStorage } from "../storage/opfs.ts";
import type { IcebergCatalog } from "./catalog.ts";

/** 孤立ファイルの回収結果 */
export interface OrphanGcResult {
  /** 削除したファイルの相対パス */
  readonly deleted: readonly string[];
  /** 残したファイルの数 */
  readonly kept: number;
}

/** ストアがほかのワーカーで開かれていることを表すエラーの接頭辞 */
const STORE_ALREADY_OPEN_PREFIX = "store is already open in another worker:";

/** ストアがほかのワーカーで開かれているかどうか */
function isStoreAlreadyOpen(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith(STORE_ALREADY_OPEN_PREFIX);
}

/**
 * カタログが参照していない Parquet を削除する
 *
 * ストアがほかのワーカーで開かれている場合は、ファイルの安全性を優先して何もしない。
 * 戻り値が undefined の場合は、ほかのワーカーが開いているため実行しなかったことを表す。
 */
export async function gcOrphanParquet(
  directory: string,
  catalog: IcebergCatalog,
): Promise<OrphanGcResult | undefined> {
  let storage: OpfsStorage;
  try {
    storage = await OpfsStorage.open(directory);
  } catch (error) {
    if (isStoreAlreadyOpen(error)) {
      return undefined;
    }
    throw error;
  }
  try {
    const tables = await catalog.listTables();
    const entries = await storage.list();
    if (tables.length === 0) {
      return { deleted: [], kept: entries.length };
    }
    const referenced = new Set<string>();
    for (const table of tables) {
      // 現在のスナップショットと、保持しているすべてのバージョンのファイルを残す
      const record = await catalog.load(table);
      if (record !== undefined) {
        for (const file of record.dataFiles) {
          referenced.add(file.relativePath);
        }
      }
      for (const version of await catalog.listVersions(table)) {
        for (const file of version.dataFiles) {
          referenced.add(file.relativePath);
        }
      }
    }
    const deleted: string[] = [];
    for (const entry of entries) {
      if (
        entry.path.startsWith("tables/") &&
        entry.path.endsWith(".parquet") &&
        !referenced.has(entry.path)
      ) {
        await storage.delete(entry.path);
        deleted.push(entry.path);
      }
    }
    return { deleted, kept: entries.length - deleted.length };
  } finally {
    await storage.close();
  }
}

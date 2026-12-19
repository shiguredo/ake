// カタログが参照していない Parquet と Puffin を、OPFS から回収する。
//
// ストアがほかのワーカーで開かれている間にファイルを削除すると、エンジンが持っている
// セグメントの一覧と実際のファイルが食い違う。GC は OpfsStorage.open() が取得する
// ストアの排他ロックを使い、誰もストアを開いていないときだけ実行する。
//
// カタログにレコードが 1 つもない場合は、削除待ちに載っているファイルだけを処理する。
// 最初の公開より前のデータは、まだ削除が確定していなければ残す。

import { catalogLockName } from "../lock.ts";
import { deletePushStatesForDirectory } from "../remote/push_state.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import { OpfsStorage } from "../storage/opfs.ts";
import { IcebergCatalog } from "./catalog.ts";
import { isDeletionVectorPath } from "./paths.ts";

/** 孤立ファイルの回収結果 */
export interface OrphanGcResult {
  /** 削除したファイルの相対パス */
  readonly deleted: readonly string[];
  /** 残したファイルの数 */
  readonly kept: number;
}

/** ストアがほかのワーカーで開かれていることを表すエラーの接頭辞 */
const STORE_ALREADY_OPEN_PREFIX = "store is already open in another worker:";

/** Iceberg のストアが保存するファイルかどうか */
function isKnownStoredFile(path: string): boolean {
  return parseSealedSegmentPath(path) !== undefined || isDeletionVectorPath(path);
}

/** ストアがほかのワーカーで開かれているかどうか */
function isStoreAlreadyOpen(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith(STORE_ALREADY_OPEN_PREFIX);
}

/**
 * カタログが参照していない Parquet と Puffin を削除する
 *
 * ストアがほかのワーカーで開かれている場合は、ファイルの安全性を優先して何もしない。
 * 戻り値が undefined の場合は、ほかのワーカーが開いているため実行しなかったことを表す。
 */
export async function gcOrphanFiles(
  directory: string,
  catalog: IcebergCatalog,
  catalogName: string,
  encryption?: CryptoKey,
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
    await storage.bindIcebergCatalog(catalogName, encryption);
    const tables = await catalog.listTables();
    const entries = await storage.list();
    const retired = await catalog.retiredFiles();
    const referenced = new Set<string>();
    for (const table of tables) {
      // 現在のスナップショットと、保持しているすべてのバージョンのファイルを残す
      const record = await catalog.load(table);
      if (record !== undefined) {
        for (const file of record.dataFiles) {
          referenced.add(file.relativePath);
        }
        for (const file of record.deleteFiles ?? []) {
          referenced.add(file.puffinRelativePath);
        }
      }
      for (const version of await catalog.listVersions(table)) {
        for (const file of version.dataFiles) {
          referenced.add(file.relativePath);
        }
        for (const file of version.deleteFiles ?? []) {
          referenced.add(file.puffinRelativePath);
        }
      }
    }
    const pending = new Set(
      retired.filter((path) => !referenced.has(path) && isKnownStoredFile(path)),
    );
    const deleted: string[] = [];
    const candidates = entries.filter(
      ({ path }) =>
        (pending.has(path) || (tables.length > 0 && !referenced.has(path))) &&
        isKnownStoredFile(path),
    );
    const failed = new Set<string>();
    for (const { path } of candidates) {
      try {
        await storage.delete(path);
        await storage.pruneEmptySegmentPartition(path);
        deleted.push(path);
      } catch {
        // 削除できなかったファイルは、次に開いたときの回収へ回す。1 ファイルの失敗で
        // ストアを開けなくしない
        failed.add(path);
        pending.add(path);
      }
    }
    // 孤立ファイルとして見つけたものも、削除待ちとして記録してから開く。
    if (failed.size > 0) {
      await catalog.publishMaintenance([], new Map(), failed);
    }
    // ディレクトリの排他を解放する前に完了を記録する。起動後に同じパスで作るファイルは消さない。
    await catalog.forgetRetiredFiles([...pending].filter((path) => !failed.has(path)));
    return { deleted, kept: entries.length - deleted.length };
  } finally {
    await storage.close();
  }
}

/**
 * カタログと OPFS の対応を照合してから、データをすべて破棄する
 *
 * カタログが無い場合は作らない。古い版のカタログは開いた時点で更新され、照合に
 * 失敗した場合は削除せずに残る。
 */
export async function destroyIcebergStorage(directory: string, catalogName: string): Promise<void> {
  await navigator.locks.request(
    catalogLockName(catalogName),
    { ifAvailable: true },
    async (lock) => {
      if (lock === null) {
        throw new Error(`iceberg catalog is in use: name=${catalogName}`);
      }
      // カタログが無い場合は、ディレクトリだけを消す。ここでカタログを作ると、
      // ディレクトリの削除に失敗したときに、空のカタログがその名前を占有してしまう
      const databases = await indexedDB.databases();
      if (!databases.some((database) => database.name === catalogName)) {
        await OpfsStorage.destroy(directory, catalogName);
        await deletePushStatesForDirectory(directory);
        return;
      }
      const catalog = await IcebergCatalog.open(catalogName);
      let pushStateError: Error | undefined;
      try {
        await catalog.bindDirectory(directory, "destroy");
        await OpfsStorage.destroy(directory, catalogName);
        try {
          await deletePushStatesForDirectory(directory);
        } catch (error) {
          // OPFS を消した後にカタログの削除を止めないよう、記録して後で投げる
          pushStateError = error instanceof Error ? error : new Error("delete push states failed");
        }
      } finally {
        catalog.close();
      }
      await IcebergCatalog.delete(catalogName);
      if (pushStateError !== undefined) {
        throw pushStateError;
      }
    },
  );
}

// 閉じたストアから、新しい鍵を使うストアへ公開済みの最新データを複製する。
// 移行元の Parquet、Puffin、カタログは、成功時も失敗時も変更しない。

// カタログ、ストレージ、暗号化、削除ベクターを 1 か所で調停するため、依存が多くなる
// oxlint-disable import/max-dependencies

import { splitParquet } from "../encryption/parquet.ts";
import { catalogLockName } from "../lock.ts";
import { currentPartitionOf } from "../partition.ts";
import { validateName } from "../schema.ts";
import { parseSealedSegmentPath } from "../segment_path.ts";
import { OpfsStorage } from "../storage/opfs.ts";
import { IcebergCatalog } from "./catalog.ts";
import type { CatalogDeleteFile, CatalogRecord } from "./catalog.ts";
import { partitionHistoryOfMetadata } from "./catalog_schema.ts";
import { writeDeletionVectors } from "./delete.ts";
import { buildHistorySnapshot } from "./export.ts";
import { readDeletionPositions } from "./positions.ts";

interface Location {
  readonly directory: string;
  readonly catalogName: string;
}

/** 元の manifest には平文のサイズや列統計があるため、再利用せず全件を書き直す */
export function buildEncryptedCopyRecord(
  source: CatalogRecord,
  directory: string,
  sizes: ReadonlyMap<string, bigint>,
  deleteFiles: readonly CatalogDeleteFile[],
): Promise<CatalogRecord> {
  const history = partitionHistoryOfMetadata(source.metadataBytes);
  if (history === undefined) {
    throw new Error(`invalid partition history: table=${source.table}`);
  }
  const dataFiles = source.dataFiles.map(({ statistics: _statistics, ...file }) => {
    const size = sizes.get(file.relativePath);
    if (size === undefined) {
      throw new Error(`missing encrypted size: path=${file.relativePath}`);
    }
    return {
      ...file,
      path: `opfs://${directory}/${file.relativePath}`,
      sizeInBytes: size.toString(),
      splitOffsets: [],
    };
  });
  // metadata.json の 64 bit の行 ID を JavaScript の数値に変換せず、Wasm に引き継ぐ。
  return buildHistorySnapshot(
    { ...source, tablePath: `opfs://${directory}/tables/${source.table}`, dataFiles, deleteFiles },
    [],
    currentPartitionOf(history),
    history.specs,
    history.currentSpecId,
  );
}

/** エンジンを起動せず、公開されているセグメントだけを 1 つずつ再暗号化する */
async function copyTable(
  record: CatalogRecord,
  source: string,
  reader: OpfsStorage,
  destination: string,
  writer: OpfsStorage,
): Promise<CatalogRecord> {
  const sizes = new Map<string, bigint>();
  for (const file of record.dataFiles) {
    const path = file.relativePath;
    if (
      parseSealedSegmentPath(path)?.table !== record.table ||
      file.path !== `opfs://${source}/${path}` ||
      sizes.has(path)
    ) {
      throw new Error(`invalid source data file: path=${path}`);
    }
    const stored = await reader.getFile(path);
    if (String(stored.size) !== file.sizeInBytes) {
      throw new Error(`source data file size mismatch: path=${path}`);
    }
    const bytes = await reader.read(path);
    try {
      await writer.create(path);
      // 暗号化したストレージは、1 回の書き込みを 1 つのローグループとして扱う。
      // ファイル全体をまとめて渡すと、2 つ目以降のローグループの序数が合わなくなる
      let offset = 0;
      for (const piece of await splitParquet(bytes)) {
        await writer.write(path, offset, piece);
        offset += piece.byteLength;
      }
      await writer.sync(path);
    } finally {
      bytes.fill(0);
    }
    const size = writer.encryptedSize(path);
    if (size === undefined) {
      throw new Error(`missing encrypted size: path=${path}`);
    }
    sizes.set(path, size);
  }
  // Puffin にも参照先の絶対パスが含まれるので、削除位置から作り直す。
  const affected = await readDeletionPositions(source, record.deleteFiles ?? []);
  let deleteFiles: readonly CatalogDeleteFile[] = [];
  if (affected.size > 0) {
    ({ deleteFiles } = await writeDeletionVectors({
      directory: destination,
      table: record.table,
      version: record.version + 1,
      affected,
      dataFiles: record.dataFiles,
    }));
  }
  return buildEncryptedCopyRecord(record, destination, sizes, deleteFiles);
}

/** どちらのロックも待たない。逆向きの複製や使用中のストアと相互待ちにならないようにする */
async function withStore(
  location: Location,
  mode: "existing" | "new",
  operation: (storage: OpfsStorage, catalog: IcebergCatalog) => Promise<void>,
): Promise<void> {
  await navigator.locks.request(
    catalogLockName(location.catalogName),
    { ifAvailable: true },
    async (lock) => {
      if (lock === null) {
        throw new Error(`iceberg catalog is in use: name=${location.catalogName}`);
      }
      // OPFS だけが消失している場合も、既存カタログの場所に空のディレクトリを作らない。
      // 一覧は取得時点のものなので、カタログを開く際にも新規作成であることを確認する。
      if (mode === "new") {
        const databases = await indexedDB.databases();
        if (databases.some(({ name }) => name === location.catalogName)) {
          throw new Error(`iceberg catalog already exists: name=${location.catalogName}`);
        }
      }
      const storage = await OpfsStorage.open(location.directory, mode);
      try {
        const catalog = await IcebergCatalog.open(location.catalogName, mode);
        try {
          await operation(storage, catalog);
        } finally {
          catalog.close();
        }
      } finally {
        await storage.close();
      }
    },
  );
}

/** 移行元の確認がすべて終わってから移行先を作り、成功した場合だけ公開する */
export async function copyEncryptedStore(
  source: Location & { readonly key: CryptoKey | undefined },
  destination: Location & { readonly key: CryptoKey },
): Promise<void> {
  await withStore(source, "existing", async (reader, original) => {
    await original.verifyComplete(source.directory);
    await reader.verifyIcebergCatalog(source.catalogName, source.key);
    const retention = await original.loadTableRetention();
    const unverifiedPartitionHistories = await original.loadUnverifiedPartitionHistories();
    const tables = await original.listTables();
    await withStore(destination, "new", async (writer, copy) => {
      await copy.beginCopy(destination.directory);
      await writer.bindIcebergCatalog(destination.catalogName, destination.key);
      const records: CatalogRecord[] = [];
      for (const table of tables) {
        validateName("table", table);
        const record = await original.load(table);
        if (
          record?.table !== table ||
          record.tablePath !== `opfs://${source.directory}/tables/${table}`
        ) {
          throw new Error(`invalid source catalog record: table=${table}`);
        }
        records.push(
          await copyTable(record, source.directory, reader, destination.directory, writer),
        );
      }
      await copy.finishCopy(
        destination.directory,
        records,
        retention,
        unverifiedPartitionHistories,
      );
    });
  });
}

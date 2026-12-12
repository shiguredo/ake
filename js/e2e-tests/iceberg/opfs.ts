// OPFS のファイルを列挙し、参照されていないファイルを回収する実験用の実装。
//
// このモジュールは実験用である。IndexedDB のカタログを基準に、OPFS に残った
// 未参照の Parquet を削除できるかを確かめる。本番では、ake のエンジンと
// カタログが協調して、読み取り中のスナップショットを削除しないようにする。

/** OPFS にあるファイル 1 つ分の情報 */
export interface OpfsFile {
  /** ストアのディレクトリからの相対パス */
  readonly path: string;
  /** ファイルのバイト数 */
  readonly size: number;
}

/** ストアのディレクトリを開く。存在しない場合は作る */
async function openStoreDirectory(storeDirectory: string): Promise<FileSystemDirectoryHandle> {
  const origin = await navigator.storage.getDirectory();
  return origin.getDirectoryHandle(storeDirectory, { create: true });
}

/** ディレクトリの中のファイルを再帰的に集める */
async function walk(
  directory: FileSystemDirectoryHandle,
  prefix: string,
  files: OpfsFile[],
): Promise<void> {
  for await (const [name, handle] of directory.entries()) {
    const path = `${prefix}${name}`;
    if (handle.kind === "directory") {
      try {
        await walk(handle, `${path}/`, files);
      } catch (error) {
        // 列挙中に削除されたディレクトリは、一覧に含めない
        if (!(error instanceof DOMException && error.name === "NotFoundError")) {
          throw error;
        }
      }
    } else {
      try {
        const file = await handle.getFile();
        files.push({ path, size: file.size });
      } catch (error) {
        // 列挙中に削除されたファイルは、一覧に含めない
        if (!(error instanceof DOMException && error.name === "NotFoundError")) {
          throw error;
        }
      }
    }
  }
}

/** ストアのディレクトリにあるファイルをすべて列挙する */
export async function listOpfsFiles(storeDirectory: string): Promise<readonly OpfsFile[]> {
  const directory = await openStoreDirectory(storeDirectory);
  const files: OpfsFile[] = [];
  await walk(directory, "", files);
  return files;
}

/** ストアのディレクトリにあるファイルを 1 つ削除する */
export async function deleteOpfsFile(storeDirectory: string, relativePath: string): Promise<void> {
  const parts = relativePath.split("/");
  const name = parts.pop();
  if (name === undefined || name === "") {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await openStoreDirectory(storeDirectory);
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part);
  }
  try {
    await directory.removeEntry(name);
  } catch (error) {
    if (error instanceof DOMException && error.name === "NotFoundError") {
      return;
    }
    throw error;
  }
}

/** 参照されていない Parquet を削除した結果 */
export interface GcResult {
  /** 削除したファイルの相対パス */
  readonly deleted: readonly string[];
  /** 残したファイルの相対パス */
  readonly kept: readonly string[];
}

/**
 * 参照されていない Parquet を削除する
 *
 * Parquet 以外のファイルは、ake の内部ファイルや一時ファイルの可能性があるため残す。
 * 参照の集合は、IndexedDB のカタログに記録されたデータファイルの相対パスである。
 */
export async function gcOrphans(
  storeDirectory: string,
  referencedPaths: readonly string[],
): Promise<GcResult> {
  const referenced = new Set(referencedPaths);
  const files = await listOpfsFiles(storeDirectory);
  const deleted: string[] = [];
  const kept: string[] = [];
  for (const file of files) {
    if (!file.path.endsWith(".parquet") || referenced.has(file.path)) {
      kept.push(file.path);
    } else {
      await deleteOpfsFile(storeDirectory, file.path);
      deleted.push(file.path);
    }
  }
  return { deleted, kept };
}

/** ストアのディレクトリにファイルを 1 つ書く */
export async function writeOpfsFile(
  storeDirectory: string,
  relativePath: string,
  bytes: Uint8Array<ArrayBuffer>,
): Promise<void> {
  const parts = relativePath.split("/");
  const name = parts.pop();
  if (name === undefined || name === "") {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await openStoreDirectory(storeDirectory);
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part, { create: true });
  }
  const handle = await directory.getFileHandle(name, { create: true });
  const writable = await handle.createWritable();
  try {
    await writable.write(bytes);
  } finally {
    await writable.close();
  }
}

/** ストアのディレクトリにあるファイルを 1 つ読む */
export async function readOpfsFile(storeDirectory: string, relativePath: string): Promise<File> {
  const parts = relativePath.split("/");
  const name = parts.pop();
  if (name === undefined || name === "") {
    throw new Error(`invalid path: path=${JSON.stringify(relativePath)}`);
  }
  let directory = await openStoreDirectory(storeDirectory);
  for (const part of parts) {
    directory = await directory.getDirectoryHandle(part);
  }
  const handle = await directory.getFileHandle(name);
  return handle.getFile();
}

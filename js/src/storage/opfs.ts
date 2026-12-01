// Origin Private File System (OPFS) にファイルを保存するストレージ。
//
// 書き込みには FileSystemWritableFileStream を使う。SharedWorker の中で動かすためである。
// FileSystemSyncAccessHandle は Dedicated Worker でしか使えない。
//
// 根拠: WHATWG File System Standard (Living Standard)。
//
// - 3 節 "Accessing the Bucket File System": navigator.storage.getDirectory()
// - 2.3.2 節 "The createWritable() method": 書き込み用のストリームを作る。書き込んだ内容は
//   一時的な場所に置かれ、ストリームを閉じたときにファイルへ反映される
// - 2.3.3 節 "The createSyncAccessHandle() method": Dedicated Worker でだけ使える
// - 2.5 節 "The FileSystemWritableFileStream interface": write() / close() / abort()
//
// Living Standard であり、節番号と内容は将来変更される可能性がある。
// FileSystemFileHandle.move() はこの仕様にまだ含まれておらず、ブラウザごとの実装に
// 依存している。仕様に取り込まれる際に、挙動が変更される可能性がある。
//
// move() の引数もブラウザごとに異なる。WebKit は移動先の親ディレクトリと新しい名前の
// 2 つを必須とするが、Chromium と Firefox は新しい名前だけでも受け付ける。どのブラウザでも
// 動くよう、常に 2 つを渡す。

import type { FileEntry } from "../wasm.ts";
import type { StorageBackend } from "./backend.ts";

/** パスの区切り文字 */
const SEPARATOR = "/";

/** 名前を変える機能を持つファイルのハンドル */
interface MovableFileHandle extends FileSystemFileHandle {
  readonly move: (parent: FileSystemDirectoryHandle, name: string) => Promise<void>;
}

/** ファイルのハンドルが名前を変える機能を持つかどうかを判定する */
function isMovable(handle: FileSystemFileHandle): handle is MovableFileHandle {
  return "move" in handle && typeof handle.move === "function";
}

/** 書き込みのために開いているファイル */
interface OpenFile {
  /** ファイルがあるディレクトリ。move() で移動先の親として渡す */
  readonly directory: FileSystemDirectoryHandle;
  readonly handle: FileSystemFileHandle;
  /**
   * 書き込み用のストリーム
   *
   * 同期を終えると閉じられ、undefined になる。それ以降は書き込めない。
   */
  stream: FileSystemWritableFileStream | undefined;
}

/** パスを、親ディレクトリの名前の並びとファイル名に分ける */
function splitPath(path: string): { directories: string[]; name: string } {
  const directories = path.split(SEPARATOR);
  const name = directories.pop();
  if (name === undefined || name === "") {
    throw new RangeError(`invalid path: expected a file path, actual=${JSON.stringify(path)}`);
  }
  return { directories, name };
}

/** OPFS にファイルを保存するストレージ */
export class OpfsStorage implements StorageBackend {
  readonly #root: FileSystemDirectoryHandle;
  /** 書き込みのために開いているファイル (キーはパス) */
  readonly #openFiles = new Map<string, OpenFile>();

  private constructor(root: FileSystemDirectoryHandle) {
    this.#root = root;
  }

  /** OPFS の直下にある指定した名前のディレクトリを、ストアのルートとして開く */
  static async open(directory: string): Promise<OpfsStorage> {
    const origin = await navigator.storage.getDirectory();
    const root = await origin.getDirectoryHandle(directory, { create: true });
    return new OpfsStorage(root);
  }

  async list(): Promise<FileEntry[]> {
    const entries: FileEntry[] = [];
    await OpfsStorage.#walk(this.#root, "", entries);
    return entries;
  }

  async create(path: string): Promise<void> {
    const { directories, name } = splitPath(path);
    const directory = await this.#directory(directories, true);
    const handle = await directory.getFileHandle(name, { create: true });
    // 同じパスのファイルが残っていた場合に備えて、既存の中身は引き継がない
    const stream = await handle.createWritable({ keepExistingData: false });
    this.#openFiles.set(path, { directory, handle, stream });
  }

  async write(path: string, offset: number, bytes: Uint8Array): Promise<void> {
    const stream = this.#openFiles.get(path)?.stream;
    if (stream === undefined) {
      throw new Error(`file is not open for writing: path=${path}`);
    }
    // ストリームは、共有メモリ (SharedArrayBuffer) の上のバイト列を受け付けない
    const { buffer } = bytes;
    if (!(buffer instanceof ArrayBuffer)) {
      throw new TypeError(`bytes must not be backed by a shared buffer: path=${path}`);
    }
    const data = new Uint8Array(buffer, bytes.byteOffset, bytes.byteLength);
    // 書き込めなかった場合は reject される。一部だけを書き込んで成功することはない
    await stream.write({ type: "write", position: offset, data });
  }

  async sync(path: string): Promise<void> {
    const file = this.#openFiles.get(path);
    if (file?.stream === undefined) {
      throw new Error(`file is not open for writing: path=${path}`);
    }
    // 書き込んだ内容は、ストリームを閉じたときにファイルへ反映される。
    // エンジンは、同期を依頼した後のファイルには書き込まない
    const { stream } = file;
    file.stream = undefined;
    await stream.close();
  }

  async rename(from: string, to: string): Promise<void> {
    const file = this.#openFiles.get(from);
    if (file === undefined) {
      throw new Error(`file is not open: path=${from}`);
    }
    if (file.stream !== undefined) {
      throw new Error(`file is not synced: path=${from}`);
    }
    const source = splitPath(from);
    const target = splitPath(to);
    if (source.directories.join(SEPARATOR) !== target.directories.join(SEPARATOR)) {
      throw new RangeError(`rename across directories is not supported: from=${from}, to=${to}`);
    }
    this.#openFiles.delete(from);
    if (!isMovable(file.handle)) {
      throw new Error("FileSystemFileHandle.move is not supported in this browser");
    }
    // WebKit は親ディレクトリを要求するため、Chromium と Firefox にも 2 つを渡す
    await file.handle.move(file.directory, target.name);
  }

  async read(path: string): Promise<Uint8Array> {
    // 確定済みのセグメントは書き込み用に開かれていないため、File として読める
    const { directories, name } = splitPath(path);
    const directory = await this.#directory(directories, false);
    const handle = await directory.getFileHandle(name);
    const file = await handle.getFile();
    return new Uint8Array(await file.arrayBuffer());
  }

  async delete(path: string): Promise<void> {
    const file = this.#openFiles.get(path);
    if (file !== undefined) {
      this.#openFiles.delete(path);
      // 書き込んだ内容を捨てる
      await file.stream?.abort();
    }
    const { directories, name } = splitPath(path);
    try {
      const directory = await this.#directory(directories, false);
      await directory.removeEntry(name);
    } catch (error) {
      // 対象が存在しない場合は、削除できたものとして扱う
      if (error instanceof DOMException && error.name === "NotFoundError") {
        return;
      }
      throw error;
    }
  }

  async close(): Promise<void> {
    const files = [...this.#openFiles.values()];
    this.#openFiles.clear();
    // 確定していないファイルの内容は捨てる。空のファイルが残り、次の起動で片付けられる
    await Promise.all(
      files.map(async (file) => {
        await file.stream?.abort();
      }),
    );
  }

  /** ディレクトリの中のファイルを再帰的に列挙する */
  static async #walk(
    directory: FileSystemDirectoryHandle,
    prefix: string,
    entries: FileEntry[],
  ): Promise<void> {
    for await (const [name, handle] of directory.entries()) {
      const path = `${prefix}${name}`;
      if (handle.kind === "directory") {
        await OpfsStorage.#walk(handle, `${path}${SEPARATOR}`, entries);
      } else {
        const file = await handle.getFile();
        entries.push({ path, size: file.size });
      }
    }
  }

  /** ルートからディレクトリの名前の並びをたどり、そのディレクトリを返す */
  async #directory(names: readonly string[], create: boolean): Promise<FileSystemDirectoryHandle> {
    let directory = this.#root;
    for (const name of names) {
      directory = await directory.getDirectoryHandle(name, { create });
    }
    return directory;
  }
}

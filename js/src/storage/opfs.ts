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
//
// すべての操作は、このクラスの中で 1 つずつ順に実行する。エンジンの I/O と、ワーカーから
// 直接依頼されるファイルの取得が交差すると、削除の途中のファイルを読んだり、閉じる途中の
// ストリームへ書き込んだりするためである。

import { acquireLock, UNAVAILABLE } from "../lock.ts";
import { validateName } from "../schema.ts";
import type { FileEntry } from "../wasm.ts";
import type { StorageBackend } from "./backend.ts";

/** パスの区切り文字 */
const SEPARATOR = "/";

/** ディレクトリの取り違えを防ぐ、Iceberg カタログ名の記録 */
const ICEBERG_CATALOG_FILE = "iceberg-catalog";

/** エラーが、対象の不在を表すかどうかを返す */
function isNotFound(error: unknown): boolean {
  return error instanceof DOMException && error.name === "NotFoundError";
}

/** カタログ名の記録があれば照合する。空の記録は途中で中断した初回作成として扱う */
async function icebergCatalogBinding(
  directory: FileSystemDirectoryHandle,
  catalogName: string,
): Promise<boolean> {
  try {
    const handle = await directory.getFileHandle(ICEBERG_CATALOG_FILE);
    const binding = await handle.getFile();
    if (binding.size === 0) {
      return false;
    }
    const actual: unknown = JSON.parse(await binding.text());
    if (actual !== catalogName) {
      throw new Error(
        `store belongs to a different iceberg catalog: expected=${JSON.stringify(catalogName)}, actual=${JSON.stringify(actual)}`,
      );
    }
    return true;
  } catch (error) {
    if (isNotFound(error)) {
      return false;
    }
    throw error;
  }
}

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
  /** まだストリームへ書き込んでいない write の並び */
  pending: PendingWrite[];
  /** `pending` のバイト数の合計 */
  pendingBytes: number;
}

/** ストリームへ書き込む前の write */
interface PendingWrite {
  readonly offset: number;
  readonly bytes: Uint8Array<ArrayBuffer>;
}

/**
 * メモリに保持する write の上限 (バイト)
 *
 * コミットまでは write をまとめるが、大きなローグループを書くときにメモリを保持し続けない
 * よう、この量を超えたらストリームへ書き出す。ストリームを閉じるまでファイルには
 * 反映されないため、耐久性の境界は変わらない。
 */
const MAX_PENDING_WRITE_BYTES = 1024 * 1024;

/** パスを、親ディレクトリの名前の並びとファイル名に分ける */
function splitPath(path: string): { directories: string[]; name: string } {
  const directories = path.split(SEPARATOR);
  const name = directories.pop();
  if (name === undefined || name === "") {
    throw new RangeError(`invalid path: expected a file path, actual=${JSON.stringify(path)}`);
  }
  return { directories, name };
}

/**
 * ストアのディレクトリの名前を検証する
 *
 * Web Locks のロックの名前は DOMString であり、OPFS のディレクトリの名前は USVString で
 * ある。孤立サロゲートを含む文字列は USVString へ変換すると U+FFFD に置き換わるため、
 * 別の文字列が同じディレクトリを指すことがある。ロックの名前とディレクトリの名前が同じ
 * 文字列になるよう、既存の validateName で ASCII の英数字・`_`・`-` だけを許可する。
 *
 * 根拠: Web IDL Standard (Living Standard) の 3.2.10 節 "DOMString" と 3.2.12 節
 * "USVString"、File System Standard (Living Standard) の 2.4.3 節
 * "The getDirectoryHandle() method" と 2.4.4 節 "The removeEntry() method"。
 * どちらも Living Standard であり、将来変更される可能性がある。
 */
function validateDirectory(directory: string): void {
  validateName("directory", directory);
}

/**
 * 親ディレクトリの中に、指定した名前のディレクトリが無いかどうかを返す
 *
 * 不在以外の理由で確かめられなかった場合は、対象が残っているものとして false を返す。
 */
async function directoryIsMissing(
  parent: FileSystemDirectoryHandle,
  name: string,
): Promise<boolean> {
  try {
    await parent.getDirectoryHandle(name);
    return false;
  } catch (error) {
    return isNotFound(error);
  }
}

/**
 * 親ディレクトリの中の、指定した名前のディレクトリを再帰的に削除する
 *
 * 名前がディレクトリであることを確かめてから削除する。removeEntry() は recursive に true を
 * 指定してもファイルを削除するため、ストアやパーティションのつもりの名前がファイルだと、
 * ファイルを消してしまう。
 *
 * 再帰的な削除は非原子的であり、NotFoundError が返ってもほかのファイルやディレクトリが
 * 残っていることがある。そのため、NotFoundError を受けた場合は実際に対象が消えているかを
 * 確かめ、残っていれば失敗を返す。呼び出し側は、次のティックで削除を再試行できる。
 *
 * 根拠: File System Standard (Living Standard) の 2.4.3 節
 * "The getDirectoryHandle() method" と 2.4.4 節 "The removeEntry() method"。2.4.4 節は、
 * recursive の削除が非原子的に失敗し得るとしている。Living Standard であり、将来変更される
 * 可能性がある。
 */
async function removeDirectory(parent: FileSystemDirectoryHandle, name: string): Promise<void> {
  try {
    // ファイルを削除しないよう、名前がディレクトリであることを確かめる
    await parent.getDirectoryHandle(name);
  } catch (error) {
    // 対象が存在しない場合は、削除できたものとして扱う
    if (isNotFound(error)) {
      return;
    }
    throw error;
  }
  try {
    await parent.removeEntry(name, { recursive: true });
  } catch (error) {
    if (!isNotFound(error)) {
      throw error;
    }
    // 非原子的な削除では、NotFoundError でも対象が残っていることがある。
    // 実際に対象が無くなったときだけ成功とする
    if (!(await directoryIsMissing(parent, name))) {
      throw error;
    }
  }
}

/** OPFS にファイルを保存するストレージ */
export class OpfsStorage implements StorageBackend {
  readonly #root: FileSystemDirectoryHandle;
  /** ストアの排他ロックを解放する関数。解放が完了するまで解決しない */
  readonly #releaseLock: () => Promise<void>;
  /** 書き込みのために開いているファイル (キーはパス) */
  readonly #openFiles = new Map<string, OpenFile>();
  /** FIFO に積まれた、まだ実行していない操作 */
  readonly #queue: (() => Promise<void>)[] = [];
  /** FIFO の操作を実行中かどうか */
  #running = false;
  /** 閉じ始めた後の close の完了を待つ Promise。閉じていない間は undefined */
  #closing: Promise<void> | undefined;
  /** ベンチマーク用: ストリームへ書き出した回数 */
  #streamWriteCalls = 0;

  private constructor(root: FileSystemDirectoryHandle, releaseLock: () => Promise<void>) {
    this.#root = root;
    this.#releaseLock = releaseLock;
  }

  /** OPFS の直下にある指定した名前のディレクトリを、ストアのルートとして開く */
  static async open(directory: string): Promise<OpfsStorage> {
    // ロックの名前 (DOMString) と OPFS のディレクトリの名前 (USVString) の食い違いで、
    // 別のストアが同じディレクトリを指さないようにする
    validateDirectory(directory);
    // 同じディレクトリを 2 つのエンジンで同時に開くと、連番と .tmp が衝突してセグメントが失われる
    const releaseLock = await acquireLock(directory);
    if (releaseLock === UNAVAILABLE) {
      throw new Error(`store is already open in another worker: directory=${directory}`);
    }
    try {
      const origin = await navigator.storage.getDirectory();
      const root = await origin.getDirectoryHandle(directory, { create: true });
      return new OpfsStorage(root, releaseLock);
    } catch (error) {
      // 取得に失敗した場合も、ロックを解放して再試行できるようにする
      await releaseLock();
      throw error;
    }
  }

  /** Iceberg のカタログ名を、ディレクトリの排他を保持している間に記録する */
  bindIcebergCatalog(catalogName: string): Promise<void> {
    return this.#enqueue(async () => {
      if (!(await icebergCatalogBinding(this.#root, catalogName))) {
        const handle = await this.#root.getFileHandle(ICEBERG_CATALOG_FILE, { create: true });
        const stream = await handle.createWritable();
        try {
          await stream.write(JSON.stringify(catalogName));
          await stream.close();
        } catch (error) {
          await stream.abort().catch(() => {});
          throw error;
        }
      }
    });
  }

  /**
   * OPFS の直下にあるストアのディレクトリを、中身ごと削除する
   *
   * ストアを開いているワーカーやエンジンがある場合は削除せずにリジェクトする。名前が
   * ディレクトリでない場合も削除せずにリジェクトする。削除の間はストアの排他ロックを
   * 保持し、ロックが実際に解放されるまで解決しない。削除の後に同じストアを開こうとする
   * ワーカーが、削除の途中のディレクトリを開かないようにするためである。
   */
  static async destroy(directory: string, catalogName?: string): Promise<void> {
    validateDirectory(directory);
    const releaseLock = await acquireLock(directory);
    if (releaseLock === UNAVAILABLE) {
      throw new Error(`store is already open in another worker: directory=${directory}`);
    }
    try {
      const origin = await navigator.storage.getDirectory();
      if (catalogName !== undefined) {
        try {
          const root = await origin.getDirectoryHandle(directory);
          await icebergCatalogBinding(root, catalogName);
        } catch (error) {
          if (!isNotFound(error)) {
            throw error;
          }
        }
      }
      await removeDirectory(origin, directory);
    } finally {
      // 削除を終えてからロックを解放し、解放が完了するまで待つ
      await releaseLock();
    }
  }

  /** ベンチマーク用: ストリームへ書き出した回数 */
  get streamWriteCalls(): number {
    return this.#streamWriteCalls;
  }

  list(): Promise<FileEntry[]> {
    return this.#enqueue(async () => {
      const entries: FileEntry[] = [];
      await OpfsStorage.#walk(this.#root, "", entries);
      return entries;
    });
  }

  create(path: string): Promise<void> {
    return this.#enqueue(async () => {
      const { directories, name } = splitPath(path);
      const directory = await this.#directory(directories, true);
      const handle = await directory.getFileHandle(name, { create: true });
      const existing = this.#openFiles.get(path);
      if (existing?.stream !== undefined) {
        // 同じパスのストリームが開いたままなら、古い書き込みを捨ててから作り直す。
        // そのまま上書きすると、古いストリームを解放しないまま追跡できなくなる
        await existing.stream.abort();
      }
      this.#openFiles.delete(path);
      // 同じパスのファイルが残っていた場合に備えて、既存の中身は引き継がない
      const stream = await handle.createWritable({ keepExistingData: false });
      this.#openFiles.set(path, {
        directory,
        handle,
        stream,
        pending: [],
        pendingBytes: 0,
      });
    });
  }

  write(path: string, offset: number, bytes: Uint8Array): Promise<void> {
    return this.#enqueue(async () => {
      const file = this.#openFiles.get(path);
      if (file?.stream === undefined) {
        throw new Error(`file is not open for writing: path=${path}`);
      }
      // ストリームは、共有メモリ (SharedArrayBuffer) の上のバイト列を受け付けない
      const { buffer } = bytes;
      if (!(buffer instanceof ArrayBuffer)) {
        throw new TypeError(`bytes must not be backed by a shared buffer: path=${path}`);
      }
      file.pending.push({
        offset,
        bytes: new Uint8Array(buffer, bytes.byteOffset, bytes.byteLength),
      });
      file.pendingBytes += bytes.byteLength;
      if (file.pendingBytes >= MAX_PENDING_WRITE_BYTES) {
        await this.#flush(file);
      }
    });
  }

  sync(path: string): Promise<void> {
    return this.#enqueue(async () => {
      const file = this.#openFiles.get(path);
      if (file?.stream === undefined) {
        throw new Error(`file is not open for writing: path=${path}`);
      }
      await this.#flush(file);
      // 書き込んだ内容は、ストリームを閉じたときにファイルへ反映される
      const { stream } = file;
      await stream.close();
      // 閉じ終えてから、同期済みとして扱う。閉じるのに失敗した場合は、未同期のままにして
      // 古い内容を読ませない
      file.stream = undefined;
    });
  }

  rename(from: string, to: string): Promise<void> {
    return this.#enqueue(async () => {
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
      if (this.#openFiles.has(to)) {
        // 移動先に開いているストリームがあると、そのストリームの書き込み先が変わる
        throw new Error(`rename target is open: path=${to}`);
      }
      if (!isMovable(file.handle)) {
        throw new Error("FileSystemFileHandle.move is not supported in this browser");
      }
      // WebKit は親ディレクトリを要求するため、Chromium と Firefox にも 2 つを渡す
      await file.handle.move(file.directory, target.name);
      // 移動に成功してから、開いているファイルの一覧から外す。失敗した場合は一覧に残し、
      // 次の rename で再試行できるようにする
      this.#openFiles.delete(from);
    });
  }

  /**
   * パスが指すファイルを File として返す
   *
   * File はファイル全体をメモリへ読み込まずに扱えるため、DuckDB-Wasm などへそのまま
   * 登録できる。確定済みのセグメントに対してだけ呼ばれる。返す File は呼び出した時点の
   * ファイルの状態を表す。その後にファイルが削除されると、読めなくなることがある。
   *
   * 根拠: File System Standard (Living Standard) の 2.3.1 節 "The getFile() method"。
   * Living Standard であり、将来変更される可能性がある。
   */
  getFile(path: string): Promise<File> {
    return this.#enqueue(() => this.#fileOf(path));
  }

  read(path: string): Promise<Uint8Array> {
    return this.#enqueue(async () => {
      const file = await this.#fileOf(path);
      return new Uint8Array(await file.arrayBuffer());
    });
  }

  delete(path: string): Promise<void> {
    return this.#enqueue(async () => {
      const file = this.#openFiles.get(path);
      if (file?.stream !== undefined) {
        // 書き込んだ内容を捨てる。abort に失敗した場合は追跡を続け、close でもう一度試す
        await file.stream.abort();
      }
      this.#openFiles.delete(path);
      const { directories, name } = splitPath(path);
      try {
        const directory = await this.#directory(directories, false);
        await directory.removeEntry(name);
      } catch (error) {
        // 対象が存在しない場合は、削除できたものとして扱う
        if (isNotFound(error)) {
          return;
        }
        throw error;
      }
    });
  }

  /** 確定済みのファイルを消した後、空になったパーティションだけを掃除する */
  pruneEmptySegmentPartition(path: string): Promise<void> {
    return this.#enqueue(async () => {
      const { directories } = splitPath(path);
      const name = directories.pop();
      // パーティションのディレクトリは `tables/<table>/p/<パーティション>` である。
      // 時間 transform の名前は先頭に 0 を付けない数字、Int64 の identity transform と
      // truncate transform の名前は接頭辞に続く 16 桁の 16 進数、String の identity
      // transform は `s_` に続く URL-safe base64、bucket transform は `bucket_` に続く
      // 10 進数、void transform は `void`、値 transform のソースが NULL である行は `null`
      // だけであり、それ以外は掃除しない
      if (
        directories.length !== 3 ||
        directories[2] !== "p" ||
        name === undefined ||
        !/^(?:(?:0|[1-9][0-9]*)|i64_[0-9a-f]{16}|s_[A-Za-z0-9_-]*|bucket_(?:0|[1-9][0-9]*)|trunc_[0-9a-f]{16}|void|null)$/u.test(
          name,
        )
      ) {
        return;
      }
      try {
        const parent = await this.#directory(directories, false);
        // 再帰削除を使わない。未確定の .tmp や参照が残るファイルは削除しない。
        await parent.removeEntry(name);
      } catch {
        // 空でない、すでに消えた、または掃除できなかった場合も、ファイル削除は成功済みである。
      }
    });
  }

  deleteDirectory(path: string): Promise<void> {
    return this.#enqueue(async () => {
      const directories = path.split(SEPARATOR);
      const name = directories.pop();
      if (name === undefined || name === "") {
        throw new RangeError(
          `invalid path: expected a directory path, actual=${JSON.stringify(path)}`,
        );
      }
      const prefix = `${path}${SEPARATOR}`;
      for (const [openPath, file] of this.#openFiles) {
        if (openPath.startsWith(prefix)) {
          if (file.stream !== undefined) {
            await file.stream.abort();
          }
          this.#openFiles.delete(openPath);
        }
      }
      let directory: FileSystemDirectoryHandle;
      try {
        directory = await this.#directory(directories, false);
      } catch (error) {
        // 親ディレクトリが無ければ、対象のディレクトリも無い
        if (isNotFound(error)) {
          return;
        }
        throw error;
      }
      await removeDirectory(directory, name);
    });
  }

  /**
   * 開いているファイルをすべて閉じ、ストアの排他ロックを解放する
   *
   * 閉じ始めた後に再度呼び出した場合は、同じ Promise を返す。閉じ始めた後に他の操作を
   * 呼び出すとリジェクトする。受理済みの操作がすべて終わってから、ストリームの abort と
   * 排他ロックの解放を行う。すべての abort の結果を待ち、失敗があればロックを解放した後に
   * リジェクトする。ファイルが残っている場合は、次に開いたときに復旧の対象になる。
   */
  close(): Promise<void> {
    const closing = this.#closing;
    if (closing !== undefined) {
      return closing;
    }
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    this.#closing = promise;
    void this.#finishClose(resolve, reject);
    return promise;
  }

  /** 受理済みの操作がすべて終わってから、ストリームを捨てて排他を解放する */
  async #finishClose(resolve: () => void, reject: (error: Error) => void): Promise<void> {
    try {
      // 受理済みの操作は FIFO の先頭側にあるため、この操作が走る時点ですべて終わっている
      await this.#enqueueAccepted(async () => {
        // 確定していないファイルの内容は捨てる。空のファイルが残り、次の起動で片付けられる。
        // Streams Standard §5.4.1 の WritableStreamFinishErroring は、ストリームが
        // errored になってから abort の結果を返す。ストリームは外部へ渡さず、実行中の
        // 書き込みもないため、すべての結果を受け取ってから排他を解放できる。
        // Living Standard であり、将来変更される可能性がある。
        const results = await Promise.allSettled(
          [...this.#openFiles.values()].map(async (file) => {
            await file.stream?.abort();
          }),
        );
        this.#openFiles.clear();
        const failure = results.find((result) => result.status === "rejected");
        // Web Locks の request() の Promise が解決するまで待つ。解放が完了する前に
        // 別のワーカーが同じストアを開けないようにするためである
        await this.#releaseLock();
        if (failure !== undefined) {
          throw failure.reason instanceof Error
            ? failure.reason
            : new Error(String(failure.reason));
        }
      });
      resolve();
    } catch (error) {
      reject(error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * 操作を FIFO に積み、その操作の完了を待つ
   *
   * 閉じ始めている場合は、積まずにリジェクトする。
   */
  #enqueue<Value>(operation: () => Promise<Value>): Promise<Value> {
    if (this.#closing !== undefined) {
      return Promise.reject(new Error("storage is closed"));
    }
    return this.#enqueueAccepted(operation);
  }

  /**
   * 受理済みの操作を FIFO に積み、その操作の完了を待つ
   *
   * 実行中の操作がない場合は、ほかの操作の完了を待たずに開始する。先行する操作が失敗しても、
   * 後続の操作は実行する。
   */
  #enqueueAccepted<Value>(operation: () => Promise<Value>): Promise<Value> {
    const { promise, resolve, reject } = Promise.withResolvers<Value>();
    this.#queue.push(async () => {
      try {
        resolve(await operation());
      } catch (error) {
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
    // 実行中の操作がない場合は、積むのと同じ同期の流れで先頭の操作を開始する
    if (!this.#running) {
      void this.#drain();
    }
    return promise;
  }

  /** FIFO の先頭から操作を 1 つずつ実行する */
  async #drain(): Promise<void> {
    this.#running = true;
    try {
      for (;;) {
        const task = this.#queue.shift();
        if (task === undefined) {
          break;
        }
        try {
          await task();
        } catch {
          // 操作の失敗は task の中でリジェクト済みである。ここに来ても後続は実行する
        }
      }
    } finally {
      this.#running = false;
    }
  }

  /**
   * パスが指すファイルを返す
   *
   * FIFO の中でだけ呼ぶ。同期していないファイルは、ストリームを閉じるまで書き込んだ内容が
   * ファイルへ反映されないため、古い内容を返さずにリジェクトする。
   */
  async #fileOf(path: string): Promise<File> {
    const open = this.#openFiles.get(path);
    if (open?.stream !== undefined) {
      throw new Error(`file is not synced: path=${path}`);
    }
    // 確定済みのセグメントは書き込み用に開かれていないため、File として読める
    const { directories, name } = splitPath(path);
    const directory = await this.#directory(directories, false);
    const handle = await directory.getFileHandle(name);
    return handle.getFile();
  }

  /**
   * バッファしている write をストリームへ書き出す
   *
   * 連続した位置の write は 1 つのバイト列にまとめ、`FileSystemWritableFileStream.write`
   * の呼び出し回数を減らす。書き込みに失敗した場合はリジェクトし、コミットは完了しない。
   */
  async #flush(file: OpenFile): Promise<void> {
    const { stream } = file;
    if (stream === undefined) {
      throw new Error("file is not open for writing");
    }
    if (file.pending.length === 0) {
      return;
    }
    const { pending } = file;
    file.pending = [];
    file.pendingBytes = 0;
    let index = 0;
    while (index < pending.length) {
      const first = pending[index];
      if (first === undefined) {
        break;
      }
      const start = first.offset;
      const chunks: Uint8Array<ArrayBuffer>[] = [first.bytes];
      let end = start + first.bytes.length;
      index += 1;
      while (index < pending.length) {
        const next = pending[index];
        if (next === undefined || next.offset !== end) {
          break;
        }
        chunks.push(next.bytes);
        end += next.bytes.length;
        index += 1;
      }
      let data: Uint8Array<ArrayBuffer> | undefined = chunks[0];
      if (data === undefined) {
        throw new Error("write chunk is empty");
      }
      if (chunks.length > 1) {
        const combined = new Uint8Array(end - start);
        let offset = 0;
        for (const chunk of chunks) {
          combined.set(chunk, offset);
          offset += chunk.length;
        }
        data = combined;
      }
      // 書き込めなかった場合はリジェクトされる。一部だけを書き込んで成功することはない
      this.#streamWriteCalls += 1;
      await stream.write({ type: "write", position: start, data });
    }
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

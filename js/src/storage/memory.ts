// メモリ上にファイルを保持するストレージ。テストや、永続化が不要な用途で使う。

import type { FileEntry } from "../wasm.ts";
import type { StorageBackend } from "./backend.ts";

/** メモリ上にファイルを保持するストレージ */
export class MemoryStorage implements StorageBackend {
  /** パスごとのファイルの中身 */
  readonly files = new Map<string, Uint8Array>();

  list(): Promise<FileEntry[]> {
    const entries: FileEntry[] = [];
    for (const [path, bytes] of this.files) {
      entries.push({ path, size: bytes.length });
    }
    return Promise.resolve(entries);
  }

  create(path: string): Promise<void> {
    this.files.set(path, new Uint8Array());
    return Promise.resolve();
  }

  write(path: string, offset: number, bytes: Uint8Array): Promise<void> {
    const file = this.files.get(path);
    if (file === undefined) {
      return Promise.reject(new Error(`file does not exist: path=${path}`));
    }
    // 途中への書き込みにも対応するが、エンジンは末尾への追記しか依頼しない
    const grown = new Uint8Array(Math.max(file.length, offset + bytes.length));
    grown.set(file);
    grown.set(bytes, offset);
    this.files.set(path, grown);
    return Promise.resolve();
  }

  sync(path: string): Promise<void> {
    if (!this.files.has(path)) {
      return Promise.reject(new Error(`file does not exist: path=${path}`));
    }
    return Promise.resolve();
  }

  rename(from: string, to: string): Promise<void> {
    const file = this.files.get(from);
    if (file === undefined) {
      return Promise.reject(new Error(`file does not exist: path=${from}`));
    }
    this.files.delete(from);
    this.files.set(to, file);
    return Promise.resolve();
  }

  read(path: string): Promise<Uint8Array<ArrayBuffer>> {
    const file = this.files.get(path);
    if (file === undefined) {
      return Promise.reject(new Error(`file does not exist: path=${path}`));
    }
    // 呼び出し側が書き換えても、保持している内容に影響しないよう、コピーを返す
    return Promise.resolve(new Uint8Array(file));
  }

  delete(path: string): Promise<void> {
    this.files.delete(path);
    return Promise.resolve();
  }

  deleteDirectory(path: string): Promise<void> {
    const prefix = `${path}/`;
    for (const key of this.files.keys()) {
      if (key.startsWith(prefix)) {
        this.files.delete(key);
      }
    }
    return Promise.resolve();
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

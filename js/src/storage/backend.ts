// エンジンが依頼する I/O を実行するストレージの共通の形を定義する。

import type { FileEntry } from "../wasm.ts";

/**
 * エンジンが依頼する I/O を実行するストレージ
 *
 * パスはストアのディレクトリからの相対パスであり、区切り文字は `/` である。
 * 途中のディレクトリが存在しない場合は、ストレージが作成する。
 * どの操作も、実行できなかった場合は例外を投げる (Promise をリジェクトする)。
 */
export interface StorageBackend {
  /** ストアにあるすべてのファイルを列挙する */
  readonly list: () => Promise<FileEntry[]>;
  /** 空のファイルを作る。同じパスのファイルが既にある場合は中身を空にする */
  readonly create: (path: string) => Promise<void>;
  /**
   * ファイルの指定した位置にバイト列を書き込む
   *
   * すべてのバイトを書き込めなかった場合は例外を投げる。暗号化して保存する実装は、
   * 1 回の書き込みを 1 つのローグループとして扱うため、平文の位置を先頭から順に
   * 指定する必要がある。
   */
  readonly write: (path: string, offset: number, bytes: Uint8Array) => Promise<void>;
  /** ファイルに書き込んだ内容をストレージへ同期する */
  readonly sync: (path: string) => Promise<void>;
  /** ファイルの名前を変える */
  readonly rename: (from: string, to: string) => Promise<void>;
  /**
   * ファイルの全体を読む。確定済みのセグメントに対してだけ呼ばれる
   *
   * 暗号化して保存する実装は、復号した平文を返す。復号できない場合は例外を投げる。
   */
  readonly read: (path: string) => Promise<Uint8Array<ArrayBuffer>>;
  /** ファイルを削除する。対象が存在しない場合は何もしない */
  readonly delete: (path: string) => Promise<void>;
  /** ディレクトリを再帰的に削除する。対象が存在しない場合は何もしない */
  readonly deleteDirectory: (path: string) => Promise<void>;
  /** 開いているファイルをすべて閉じる */
  readonly close: () => Promise<void>;
}

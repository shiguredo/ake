// エンジンが依頼する I/O をストレージで実行し、その結果をエンジンへ通知する。
//
// エンジン (Wasm) 自身は I/O を行わない。このファイルがエンジンとストレージをつなぐ。

import type { JsonColumnDefinition } from "./json.ts";
import type { FieldDefinition } from "./schema.ts";
import type { StorageBackend } from "./storage/backend.ts";
import { AkeEngine } from "./wasm.ts";
import type {
  Action,
  AppendJsonResult,
  AppendStatus,
  CompactionResult,
  EngineOptions,
  SegmentInfo,
  StartupDrops,
  WireColumnData,
} from "./wasm.ts";

/** コミットの完了を待っている Promise を解決するための関数の組 */
interface CommitWaiter {
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

/** 進行中のコンパクションの結末 */
type CompactionOutcome =
  | { readonly kind: "completed"; readonly replaced: number }
  | { readonly kind: "failed"; readonly skipped: string | undefined };

/** コンパクションの結末を待っている Promise を解決するための関数の組 */
interface CompactionWaiter {
  readonly resolve: (outcome: CompactionOutcome) => void;
  readonly reject: (error: Error) => void;
}

/** エンジンからアプリケーションへ知らせる出来事を受け取る関数 */
export interface EngineListener {
  /** I/O の失敗によりセグメントが破棄され、追加済みの行が失われた */
  readonly onSegmentFailed: (path: string, lostRows: bigint) => void;
  /** 期限切れのパーティションをドロップした */
  readonly onPartitionDropped?: (dropped: {
    readonly table: string;
    readonly partitionStartMs: number;
    readonly segments: number;
    readonly bytes: bigint;
  }) => void;
  /** 期限切れのパーティションのドロップに失敗した */
  readonly onPartitionDropFailed?: (failed: {
    readonly table: string;
    readonly partitionStartMs: number;
    readonly segments: number;
    readonly bytes: bigint;
  }) => void;
}

/** エンジンを起動した結果 */
export interface EngineStartResult {
  readonly runner: EngineRunner;
  /** 起動時に削除を依頼した、不完全なセグメントの数 */
  readonly deletedIncompleteSegments: number;
  /** 起動時にドロップ待ちだった期限切れデータの概要 */
  readonly startupDrops: StartupDrops;
}

/** エンジンとストレージをつなぎ、I/O を順に実行するクラス */
export class EngineRunner {
  readonly #engine: AkeEngine;
  readonly #storage: StorageBackend;
  readonly #listener: EngineListener;
  /** コミットの ID ごとの、完了を待っている Promise */
  readonly #commits = new Map<bigint, CommitWaiter>();
  /** 進行中のコンパクションの結末を待っている Promise */
  #compactionWaiters: CompactionWaiter[] = [];
  /** テーブル名からエンジンのテーブル ID への対応 */
  readonly #tables = new Map<string, number>();
  /** 実行中の I/O の処理。実行していない間は undefined */
  #pumping: Promise<void> | undefined;
  /** I/O の処理の実行中に、新たな処理の開始を求められたかどうか */
  #rerun = false;
  /** 起動時の復旧の結果。まだ通知されていない間は undefined */
  #recovery:
    | { deletedIncompleteSegments: number; startupDrops: StartupDrops }
    | "failed"
    | undefined;
  /** Wasm のパニックなどで、これ以上続けられなくなった理由 */
  #fatal: Error | undefined;

  private constructor(engine: AkeEngine, storage: StorageBackend, listener: EngineListener) {
    this.#engine = engine;
    this.#storage = storage;
    this.#listener = listener;
  }

  /**
   * エンジンを作り、起動時の復旧が完了するまで待つ
   *
   * 復旧では、ストアにあるファイルを列挙し、異常終了で残った不完全なセグメントを削除する。
   */
  static async start(
    wasm: BufferSource,
    storage: StorageBackend,
    options: EngineOptions,
    listener: EngineListener,
  ): Promise<EngineStartResult> {
    const holder: { runner: EngineRunner | undefined } = { runner: undefined };
    try {
      const engine = await AkeEngine.create(wasm, options, (message) => {
        holder.runner?.fail(new Error(`wasm panicked: ${message}`));
      });
      const runner = new EngineRunner(engine, storage, listener);
      holder.runner = runner;
      await runner.pump();
      if (runner.#fatal !== undefined) {
        throw runner.#fatal;
      }
      const recovery = runner.#recovery;
      if (recovery === undefined || recovery === "failed") {
        throw new Error("recovery failed: files in the store could not be listed");
      }
      return {
        runner,
        deletedIncompleteSegments: recovery.deletedIncompleteSegments,
        startupDrops: recovery.startupDrops,
      };
    } catch (error) {
      // 起動に失敗したエンジンとストレージを解放する
      await (holder.runner === undefined ? storage.close() : holder.runner.close());
      throw error;
    }
  }

  /** テーブルを作る */
  createTable(name: string, fields: readonly FieldDefinition[], retentionMaxAgeMs?: number): void {
    this.#ensureUsable();
    this.#tables.set(name, this.#engine.createTable(name, fields, retentionMaxAgeMs));
  }

  /**
   * テーブルに行を追加する
   *
   * 追加によって依頼された I/O は、この関数が戻った後に非同期で実行される。
   */
  append(table: string, columns: readonly WireColumnData[]): AppendStatus {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const status = this.#engine.append(tableId, columns);
    this.#schedule();
    return status;
  }

  /** JSON のテキストを行として取り込むテーブルを作る */
  createJsonTable(
    name: string,
    columns: readonly JsonColumnDefinition[],
    payload: string,
    retentionMaxAgeMs?: number,
  ): void {
    this.#ensureUsable();
    this.#tables.set(name, this.#engine.createJsonTable(name, columns, payload, retentionMaxAgeMs));
  }

  /**
   * JSON のテキストを 1 件 1 行として、テーブルに追加する
   *
   * 行にできなかったテキストは取り込まず、残りのテキストだけを追加する。
   * 追加によって依頼された I/O は、この関数が戻った後に非同期で実行される。
   */
  appendJson(table: string, texts: readonly string[]): AppendJsonResult {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const result = this.#engine.appendJson(tableId, texts);
    this.#schedule();
    return result;
  }

  /**
   * UTF-8 にした JSON のテキストを、テーブルに追加する
   *
   * 呼び出し側で UTF-8 にしておくことで、文字列の複写と変換を省く。
   */
  appendJsonEncoded(table: string, data: Uint8Array, lengths: Uint32Array): AppendJsonResult {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const result = this.#engine.appendJsonEncoded(tableId, data, lengths);
    this.#schedule();
    return result;
  }

  /** 時刻が進んだことを通知する */
  tick(monotonicMs: number, wallMs: number = monotonicMs): void {
    if (this.#fatal !== undefined) {
      return;
    }
    this.#engine.tick(monotonicMs, wallMs);
    this.#schedule();
  }

  /**
   * これまでに追加した行をすべて確定済みのセグメントとして公開する
   *
   * 公開が終わると解決する。対象の行の一部が I/O の失敗で失われた場合はリジェクトする。
   */
  async commit(): Promise<void> {
    this.#ensureUsable();
    const commit = this.#engine.commit();
    const { promise: completed, resolve, reject } = Promise.withResolvers<void>();
    this.#commits.set(commit, { resolve, reject });
    // 公開すべきものがない場合はただちに完了が通知されているため、先に通知を処理する
    this.#drainNotifications();
    this.#schedule();
    await completed;
  }

  /**
   * 小さなセグメントをまとめて書き直す
   *
   * まとめられるセグメントがなくなるまで、コンパクションを繰り返す。自動で始まった
   * コンパクションが進行中の場合は、その終了を待ってから続ける。
   *
   * 読めないセグメントと、スキーマが他と合わないセグメントは、対象から外して続ける。
   * I/O の失敗や、入力のパーティションの期限切れで中止した場合はリジェクトする。中止自体では
   * 行は失われないが、期限切れの場合は入力のパーティションがリテンションでドロップされる。
   */
  async compact(): Promise<CompactionResult> {
    let compacted = 0;
    let replaced = 0;
    for (;;) {
      this.#ensureUsable();
      if (!this.#engine.isCompacting() && !this.#engine.compact()) {
        return { compacted, replaced };
      }
      const { promise, resolve, reject } = Promise.withResolvers<CompactionOutcome>();
      this.#compactionWaiters.push({ resolve, reject });
      this.#schedule();
      const outcome = await promise;
      if (outcome.kind === "completed") {
        compacted += 1;
        replaced += outcome.replaced;
      } else if (outcome.skipped === undefined) {
        // 期限切れのパーティションや I/O の失敗など、まとめられなかった
        throw new Error("compaction aborted: the input could not be compacted");
      }
    }
  }

  /** 確定済みのセグメントの一覧を返す */
  segments(): SegmentInfo[] {
    this.#ensureUsable();
    return this.#engine.segments();
  }

  /** 依頼されている I/O がなくなるまで実行し、その完了を待つ */
  async pump(): Promise<void> {
    this.#schedule();
    // 待っている間に新たな処理が始まることがあるため、動いているものがなくなるまで待つ
    while (this.#pumping !== undefined) {
      await this.#pumping;
    }
  }

  /** 実行中の I/O の完了を待ち、エンジンとストレージを閉じる */
  async close(): Promise<void> {
    try {
      await this.pump();
      await this.#storage.close();
    } finally {
      if (this.#fatal === undefined) {
        this.#engine.free();
      }
      this.fail(new Error("store is closed"));
    }
  }

  /** これ以上続けられないことを記録し、待っているコミットをすべて失敗させる */
  fail(error: Error): void {
    this.#fatal ??= error;
    for (const waiter of this.#commits.values()) {
      waiter.reject(error);
    }
    this.#commits.clear();
    for (const waiter of this.#compactionWaiters) {
      waiter.reject(error);
    }
    this.#compactionWaiters = [];
  }

  /** コンパクションの結末を、待っている Promise へ知らせる */
  #settleCompaction(outcome: CompactionOutcome): void {
    const waiters = this.#compactionWaiters;
    this.#compactionWaiters = [];
    for (const waiter of waiters) {
      waiter.resolve(outcome);
    }
  }

  /** 続けられない状態であれば、その理由を例外として投げる */
  #ensureUsable(): void {
    if (this.#fatal !== undefined) {
      throw this.#fatal;
    }
  }

  /**
   * I/O の処理が動いていなければ開始する
   *
   * 処理は 1 つだけを動かす。同じファイルに対する操作の順序を入れ替えないためである。
   */
  #schedule(): void {
    if (this.#pumping !== undefined) {
      // 動いている処理が依頼を取り出し終えた直後かもしれないため、終了後にもう一度動かす
      this.#rerun = true;
      return;
    }
    this.#rerun = false;
    this.#pumping = this.#runAndReschedule();
  }

  /** I/O の処理を実行し、その間に求められていれば終了後にもう一度開始する */
  async #runAndReschedule(): Promise<void> {
    await this.#run();
    this.#pumping = undefined;
    if (this.#rerun) {
      this.#schedule();
    }
  }

  /**
   * 依頼されている I/O を、取り出した順に 1 つずつ実行する
   *
   * 例外は投げない。エンジンとのやり取りに失敗した場合は fail() に記録して終了する。
   */
  async #run(): Promise<void> {
    try {
      for (;;) {
        if (this.#fatal !== undefined) {
          return;
        }
        const action = this.#engine.pollAction();
        if (action === undefined) {
          break;
        }
        await this.#execute(action);
        this.#drainNotifications();
      }
      this.#drainNotifications();
    } catch (error) {
      // エンジンとのやり取り自体が失敗した場合は、状態が分からないため続行しない
      this.fail(error instanceof Error ? error : new Error(String(error)));
    }
  }

  /** I/O 操作を 1 つ実行し、その結果をエンジンへ通知する */
  async #execute(action: Action): Promise<void> {
    if (action.kind === "list") {
      try {
        const entries = await this.#storage.list();
        this.#engine.listed(action.operation, entries);
      } catch {
        this.#engine.ioFailed(action.operation);
      }
      return;
    }
    if (action.kind === "read") {
      let bytes: Uint8Array;
      try {
        bytes = await this.#storage.read(action.path);
      } catch {
        this.#engine.ioFailed(action.operation);
        return;
      }
      this.#engine.readCompleted(action.operation, bytes);
      return;
    }
    try {
      await this.#perform(action);
    } catch {
      // 失敗の扱い (セグメントの破棄やコミットの失敗) はエンジンが決める
      this.#engine.ioFailed(action.operation);
      return;
    }
    this.#engine.ioCompleted(action.operation);
  }

  /** ファイルの列挙以外の I/O 操作をストレージで実行する */
  async #perform(action: Exclude<Action, { kind: "list" | "read" }>): Promise<void> {
    switch (action.kind) {
      case "create": {
        await this.#storage.create(action.path);
        return;
      }
      case "write": {
        if (action.offset > BigInt(Number.MAX_SAFE_INTEGER)) {
          throw new RangeError(
            `offset is too large: expected at most ${Number.MAX_SAFE_INTEGER}, actual=${action.offset}`,
          );
        }
        await this.#storage.write(action.path, Number(action.offset), action.bytes);
        return;
      }
      case "sync": {
        await this.#storage.sync(action.path);
        return;
      }
      case "rename": {
        await this.#storage.rename(action.from, action.to);
        return;
      }
      case "delete": {
        await this.#storage.delete(action.path);
        return;
      }
      case "deleteDirectory": {
        await this.#storage.deleteDirectory(action.path);
      }
    }
  }

  /** エンジンからの通知をすべて取り出して処理する */
  #drainNotifications(): void {
    for (;;) {
      const notification = this.#engine.pollNotification();
      if (notification === undefined) {
        return;
      }
      // 利用者のコールバックの例外で、エンジン全体を止めない
      try {
        switch (notification.kind) {
          case "ready": {
            this.#recovery = {
              deletedIncompleteSegments: notification.deletedIncompleteSegments,
              startupDrops: notification.startupDrops,
            };
            break;
          }
          case "recoveryFailed": {
            this.#recovery = "failed";
            break;
          }
          case "segmentSealed": {
            break;
          }
          case "segmentFailed": {
            this.#listener.onSegmentFailed(notification.path, notification.lostRows);
            break;
          }
          case "commitCompleted": {
            this.#commits.get(notification.commit)?.resolve();
            this.#commits.delete(notification.commit);
            break;
          }
          case "commitFailed": {
            this.#commits
              .get(notification.commit)
              ?.reject(new Error("commit failed: some rows were lost because of an I/O failure"));
            this.#commits.delete(notification.commit);
            break;
          }
          case "compactionCompleted": {
            this.#settleCompaction({ kind: "completed", replaced: notification.replaced });
            break;
          }
          case "compactionFailed": {
            this.#settleCompaction({ kind: "failed", skipped: notification.skipped });
            break;
          }
          case "partitionDropped": {
            this.#listener.onPartitionDropped?.(notification);
            break;
          }
          case "partitionDropFailed": {
            this.#listener.onPartitionDropFailed?.(notification);
            break;
          }
        }
      } catch {
        // 通知の処理に失敗しても、ほかの通知は処理し続ける
      }
    }
  }
}

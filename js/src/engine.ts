// エンジンが依頼する I/O をストレージで実行し、その結果をエンジンへ通知する。
//
// エンジン (Wasm) 自身は I/O を行わない。このファイルがエンジンとストレージをつなぐ。

import type { JsonColumnDefinition } from "./json_types.ts";
import type { PartitionHistory } from "./partition.ts";
import type {
  FieldDefinition,
  ResolvedFieldDefinition,
  PartitionDefinition,
  PartitionSpec,
  TableFieldIds,
} from "./schema.ts";
import type { StorageBackend } from "./storage/backend.ts";
import { AkeEngine } from "./wasm.ts";
import type {
  Action,
  AppendJsonResult,
  AppendStatus,
  CompactionResult,
  EngineOptions,
  Notification,
  SegmentInfo,
  StartupExpiryCandidates,
  WireColumnData,
} from "./wasm.ts";

/** コミットの完了を待っている Promise を解決するための関数の組 */
interface CommitWaiter {
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

/** 進行中のコンパクションの結末 */
type CompactionOutcome = Extract<
  Notification,
  { readonly kind: "compactionCompleted" | "compactionFailed" | "compactionCancelledByRetention" }
>;

/** コンパクションの結末を待っている Promise を解決するための関数の組 */
interface CompactionWaiter {
  readonly resolve: (outcome: CompactionOutcome) => void;
  readonly reject: (error: Error) => void;
}

/** エンジンからアプリケーションへ知らせる出来事を受け取る関数 */
export interface EngineListener {
  /** I/O の失敗によりセグメントが破棄され、追加済みの行が失われた */
  readonly onSegmentFailed: (path: string, lostRows: bigint) => void;
  /**
   * ストレージの I/O に失敗した。エンジンは失敗の扱いを自分で決める
   *
   * 容量不足 (`QuotaExceededError`) など、利用者に知らせるべき原因を渡す。
   */
  readonly onIoFailed?: (error: unknown, path: string | undefined) => void;
  /** 期限切れのパーティションをドロップした */
  readonly onPartitionDropped?: (dropped: {
    readonly table: string;
    readonly partitionStartMs: number;
    /** パーティションの終了時刻 (次のウィンドウの開始時刻)。単位はエポックミリ秒 */
    readonly partitionEndMs: number;
    readonly segments: number;
    readonly bytes: bigint;
  }) => void;
  /** 期限切れのパーティションのドロップに失敗した */
  readonly onPartitionDropFailed?: (failed: {
    readonly table: string;
    readonly partitionStartMs: number;
    /** パーティションの終了時刻 (次のウィンドウの開始時刻)。単位はエポックミリ秒 */
    readonly partitionEndMs: number;
    readonly segments: number;
    readonly bytes: bigint;
  }) => void;
}

/** I/O 操作が対象とするパスを返す。列挙のように対象がない場合は undefined を返す */
function actionPathOf(action: Exclude<Action, { kind: "list" | "read" }>): string | undefined {
  return action.kind === "rename" ? action.from : action.path;
}

/** 書き込み途中で、まだ公開していないファイルのパスかどうかを返す */
function isIncompletePath(path: string): boolean {
  return path.endsWith(".tmp");
}

/** エンジンを起動した結果 */
export interface EngineStartResult {
  readonly runner: EngineRunner;
  /** 起動時に削除を依頼した、不完全なセグメントの数 */
  readonly deletedIncompleteSegments: number;
  /**
   * 起動時刻では期限を過ぎているが、起動後の猶予中は残すデータの概要
   *
   * パーティションの終了時刻はテーブルの partition spec から決まるため、起動した時点では
   * まだ数えられていない。テーブルを登録するたびに増える。
   */
  readonly startupExpiryCandidates: StartupExpiryCandidates;
}

/**
 * ファイルの削除を、読み取り中のスナップショットと排他にする関数
 *
 * 共有ロックを保持している読み取りがある間は、関数は削除を待つ。渡された操作の中で
 * 排他ロックを保持し、操作が終わってから解放する。
 */
export type DeleteGuard = (operation: () => Promise<void>) => Promise<void>;

/** エンジンとストレージをつなぎ、I/O を順に実行するクラス */
export class EngineRunner {
  readonly #engine: AkeEngine;
  readonly #storage: StorageBackend;
  readonly #listener: EngineListener;
  readonly #deleteGuard: DeleteGuard;
  /** コミットの ID ごとの、完了を待っている Promise */
  readonly #commits = new Map<bigint, CommitWaiter>();
  /** 進行中のコンパクションの結末を待っている Promise */
  #compactionWaiter: CompactionWaiter | undefined;
  /** 同時に依頼された手動のコンパクションが共有する処理 */
  #compacting: Promise<CompactionResult> | undefined;
  /** 手動のコンパクションと書き換えの依頼を、1 つずつ実行する待ち行列 */
  #compactionQueue: Promise<void> = Promise.resolve();
  /** テーブル名からエンジンのテーブル ID への対応 */
  readonly #tables = new Map<string, number>();
  /** 実行中の I/O の処理。実行していない間は undefined */
  #pumping: Promise<void> | undefined;
  /** I/O の処理の実行中に、新たな処理の開始を求められたかどうか */
  #rerun = false;
  /** 読み取りのリース解放を待っている削除。ほかの I/O とは並行して進める */
  readonly #backgroundDeletes = new Set<Promise<void>>();
  /** 起動時の復旧の結果。まだ通知されていない間は undefined */
  #recovery: Extract<Notification, { kind: "ready" | "recoveryFailed" }> | undefined;
  /** Wasm のパニックなどで、これ以上続けられなくなった理由 */
  #fatal: Error | undefined;
  /** 閉じる処理を開始したら、その結果を後から呼び出した処理とも共有する */
  #closing: Promise<void> | undefined;

  private constructor(
    engine: AkeEngine,
    storage: StorageBackend,
    listener: EngineListener,
    deleteGuard: DeleteGuard,
  ) {
    this.#engine = engine;
    this.#storage = storage;
    this.#listener = listener;
    this.#deleteGuard = deleteGuard;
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
    deleteGuard: DeleteGuard = (operation) => operation(),
  ): Promise<EngineStartResult> {
    const holder: { runner: EngineRunner | undefined } = { runner: undefined };
    try {
      const engine = await AkeEngine.create(wasm, options, (message) => {
        holder.runner?.fail(new Error(`wasm panicked: ${message}`));
      });
      const runner = new EngineRunner(engine, storage, listener, deleteGuard);
      holder.runner = runner;
      await runner.pump();
      if (runner.#fatal !== undefined) {
        throw runner.#fatal;
      }
      const recovery = runner.#recovery;
      if (recovery === undefined) {
        throw new Error("recovery failed: no result was reported");
      }
      if (recovery.kind === "recoveryFailed") {
        throw new Error(`recovery failed: ${recovery.reason}`);
      }
      return {
        runner,
        deletedIncompleteSegments: recovery.deletedIncompleteSegments,
        startupExpiryCandidates: runner.startupExpiryCandidates(),
      };
    } catch (error) {
      try {
        await (holder.runner === undefined ? storage.close() : holder.runner.close());
      } catch {
        // 後始末も失敗した場合は、起動できなかった原因を報告する
      }
      throw error;
    }
  }

  /** 起動した実時刻の上で期限切れに見えるパーティションの概要を返す */
  startupExpiryCandidates(): StartupExpiryCandidates {
    return this.#engine.startupExpiryCandidates();
  }

  /** テーブルを作る */
  createTable(
    name: string,
    fields: readonly FieldDefinition[],
    partition?: PartitionSpec,
    partitionColumnId?: number,
  ): void {
    this.#ensureUsable();
    this.#tables.set(name, this.#engine.createTable(name, fields, partition, partitionColumnId));
  }

  /** partition spec の履歴を持つテーブルを作る */
  createTableWithHistory(
    name: string,
    fields: readonly FieldDefinition[],
    partitions: readonly (readonly PartitionDefinition[])[],
    defaultSpecId: number,
    partitionColumnId?: number,
  ): void {
    this.#ensureUsable();
    this.#tables.set(
      name,
      this.#engine.createTableWithHistory(
        name,
        fields,
        partitions,
        defaultSpecId,
        partitionColumnId,
      ),
    );
  }

  /**
   * テーブルの partition spec を変更し、履歴に同じ spec が無ければ末尾へ追加し、あれば
   * その spec へ切り替えて、現在の spec の ID を返す
   */
  alterPartition(name: string, partition: readonly PartitionDefinition[]): number {
    this.#ensureUsable();
    const tableId = this.#tables.get(name);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    const specId = this.#engine.alterPartition(tableId, partition);
    this.#schedule();
    return specId;
  }

  /**
   * テーブルの partition spec の履歴と、現在の spec ID を返す
   *
   * エンジンはタブ間で共有されるため、カタログを更新する側は、spec を変更する前に
   * この履歴と、自分が記録している履歴を照合する。
   */
  partitionSpecs(name: string): PartitionHistory {
    this.#ensureUsable();
    const tableId = this.#tables.get(name);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    return this.#engine.partitionSpecs(tableId);
  }

  /** テーブルの field ID を返す。共有しているエンジンの既存登録を読むために使う */
  fieldIdsOf(name: string): TableFieldIds {
    this.#ensureUsable();
    const tableId = this.#tables.get(name);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    return this.#engine.tableFieldIds(tableId);
  }

  /** テーブルのスキーマを、末尾へのカラム追加で広げる */
  alterTable(name: string, fields: readonly FieldDefinition[]): void {
    this.#ensureUsable();
    const tableId = this.#tables.get(name);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${name}`);
    }
    this.#engine.alterTable(tableId, fields);
    this.#schedule();
  }

  /**
   * 起動時と同じ時計の単調時刻で、テーブルに行を追加する
   *
   * 追加によって依頼された I/O は、この関数が戻った後に非同期で実行される。
   */
  append(table: string, columns: readonly WireColumnData[], monotonicMs: number): AppendStatus {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const status = this.#engine.append(tableId, columns, monotonicMs);
    this.#schedule();
    return status;
  }

  /** JSON のテキストを行として取り込むテーブルを作る */
  createJsonTable(
    name: string,
    columns: readonly JsonColumnDefinition[],
    payload: string,
    shredded: readonly string[],
    partition: readonly PartitionDefinition[],
    fieldIds?: readonly number[],
    partitionColumnId?: number,
  ): void {
    this.#ensureUsable();
    this.#tables.set(
      name,
      this.#engine.createJsonTable(
        name,
        columns,
        payload,
        shredded,
        partition,
        fieldIds,
        partitionColumnId,
      ),
    );
  }

  /**
   * JSON のテキストを 1 件 1 行として、テーブルに追加する
   *
   * 行にできなかったテキストは取り込まず、残りのテキストだけを追加する。
   * 追加によって依頼された I/O は、この関数が戻った後に非同期で実行される。
   */
  appendJson(table: string, texts: readonly string[], monotonicMs: number): AppendJsonResult {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const result = this.#engine.appendJson(tableId, texts, monotonicMs);
    this.#schedule();
    return result;
  }

  /**
   * UTF-8 にした JSON のテキストを、テーブルに追加する
   *
   * 呼び出し側で UTF-8 にしておくことで、文字列の複写と変換を省く。
   */
  appendJsonEncoded(
    table: string,
    data: Uint8Array,
    lengths: Uint32Array,
    monotonicMs: number,
  ): AppendJsonResult {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const result = this.#engine.appendJsonEncoded(tableId, data, lengths, monotonicMs);
    this.#schedule();
    return result;
  }

  /** 起動時と同じ時計の単調時刻を通知する */
  tick(monotonicMs: number): void {
    if (this.#fatal !== undefined || this.#closing !== undefined) {
      return;
    }
    this.#engine.tick(monotonicMs);
    this.#schedule();
  }

  /**
   * これまでに追加した行をすべて確定済みのセグメントとして公開する
   *
   * 対象の行がすべて一度公開されると解決する。その後のリテンションによるドロップは妨げない。
   * 対象の行の一部が I/O の失敗で失われた場合はリジェクトする。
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
   * コンパクションが進行中の場合は、その終了を待ってから続ける。同時に依頼された場合は
   * 一つの処理を共有し、進行中だったコンパクションも含む同じ結果を返す。
   *
   * リテンションで期限切れになった入力や、対象から外せるセグメントを飛ばし、残りをまとめる。
   * 入力を飛ばせずコンパクションを続けられない I/O の失敗は、リジェクトして知らせる。
   */
  async compact(): Promise<CompactionResult> {
    this.#ensureUsable();
    if (this.#compacting !== undefined) {
      return this.#compacting;
    }
    const compacting = this.#serializeCompaction(() => this.#compact());
    this.#compacting = compacting;
    try {
      return await compacting;
    } finally {
      if (this.#compacting === compacting) {
        this.#compacting = undefined;
      }
    }
  }

  /**
   * 入力を残したまま、小さなセグメントをまとめて書き直す
   *
   * 出力を確定済みの一覧へ追加し、元のセグメントも一覧に残す。Iceberg のカタログを
   * 切り替えた後に finalize で元のセグメントを削除する。
   *
   * 同時に依頼された書き換えやコンパクションは、依頼された順に 1 つずつ実行する。
   * 自動で始まったコンパクションが進行中の場合は、その終了を待ってから書き換える。
   */
  async rewrite(
    tables?: readonly string[],
    lineage?: Readonly<Record<string, readonly [string, string]>>,
    minSegments?: number,
  ): Promise<CompactionResult> {
    this.#ensureUsable();
    const result = await this.#serializeCompaction(() =>
      this.#rewrite(tables, lineage, minSegments),
    );
    return result;
  }

  /**
   * 指定したセグメントを、指定したスキーマで書き直す
   *
   * スキーマは末尾へのカラム追加でなければならない。追加したカラムは NULL で埋める。
   * 元のセグメントは、カタログを新しいスナップショットへ切り替えた後に finalize で削除する。
   *
   * `lineage` を省略した場合は行リネージを引き継がない。まだカタログへ公開していない
   * セグメントは行 ID を持たないため、書き直すときは省略する。
   *
   * 同時に依頼された書き換えやコンパクションは、依頼された順に 1 つずつ実行する。
   * 自動で始まったコンパクションが進行中の場合は、その終了を待ってから書き換える。
   */
  async rewriteSegments(
    table: string,
    paths: readonly string[],
    fields: readonly ResolvedFieldDefinition[],
    defaults: Readonly<Record<string, string>>,
    lineage: Readonly<Record<string, readonly [string, string]>> | undefined,
  ): Promise<CompactionResult> {
    this.#ensureUsable();
    const tableId = this.#tables.get(table);
    if (tableId === undefined) {
      throw new RangeError(`unknown table: name=${table}`);
    }
    const result = await this.#serializeCompaction(() =>
      this.#rewriteSegments(tableId, paths, fields, defaults, lineage),
    );
    return result;
  }

  /**
   * 手動のコンパクションと書き換えを、依頼された順に 1 つずつ実行する
   *
   * エンジンは進行中のコンパクションの完了を待つ処理を共有するため、別の依頼が進行中に
   * 来ると、その依頼の結果を自分の結果として受け取ることがある。書き換えの対象や
   * スキーマは依頼ごとに違うため、結果を共有せず、1 つずつ実行する。
   */
  async #serializeCompaction<Result>(operation: () => Promise<Result>): Promise<Result> {
    const previous = this.#compactionQueue;
    const { promise: release, resolve } = Promise.withResolvers<void>();
    this.#compactionQueue = (async () => {
      await previous;
      await release;
    })();
    await previous;
    try {
      return await operation();
    } finally {
      resolve();
    }
  }

  /** 進行中のコンパクションの結末を待つ */
  async #awaitCompactionOutcome(): Promise<CompactionOutcome> {
    const { promise, resolve, reject } = Promise.withResolvers<CompactionOutcome>();
    this.#compactionWaiter = { resolve, reject };
    this.#schedule();
    const outcome = await promise;
    this.#ensureUsable();
    return outcome;
  }

  /**
   * エンジンが行っているコンパクションが終わるまで待つ
   *
   * 自動で始まったコンパクションの結果は、書き換えの依頼の結果ではない。自分の
   * 書き換えを始める前に、進行中のコンパクションが終わるのを待つ。待っている間に
   * I/O の失敗でコンパクションが中断した場合は、エンジンを続けて使える状態とは
   * 限らないため、書き換えを失敗させる。
   */
  async #waitForCompactionIdle(): Promise<void> {
    while (this.#engine.isCompacting()) {
      const outcome = await this.#awaitCompactionOutcome();
      if (outcome.kind === "compactionFailed" && outcome.skipped === undefined) {
        throw new Error("compaction aborted: the input could not be compacted");
      }
    }
    this.#ensureUsable();
  }

  /** 指定したセグメントを、指定したスキーマで 1 回書き直す */
  async #rewriteSegments(
    tableId: number,
    paths: readonly string[],
    fields: readonly ResolvedFieldDefinition[],
    defaults: Readonly<Record<string, string>>,
    lineage: Readonly<Record<string, readonly [string, string]>> | undefined,
  ): Promise<CompactionResult> {
    await this.#waitForCompactionIdle();
    if (!this.#engine.rewriteSegments(tableId, paths, fields, defaults, lineage)) {
      return { compacted: 0, replaced: 0 };
    }
    const outcome = await this.#awaitCompactionOutcome();
    if (outcome.kind === "compactionCompleted") {
      return { compacted: 1, replaced: outcome.replaced, path: outcome.path };
    }
    // 指定したパスだけを書き直す依頼では、対象から外して続けるという扱いがない。
    // スキップする入力が示されていても、書き直しは失敗したものとして扱う
    if (outcome.kind === "compactionFailed") {
      throw new Error("compaction aborted: the input could not be compacted");
    }
    return { compacted: 0, replaced: 0 };
  }

  /** 入力を残したまま、コンパクションを 1 回行う */
  async #rewrite(
    tables?: readonly string[],
    lineage?: Readonly<Record<string, readonly [string, string]>>,
    minSegments?: number,
  ): Promise<CompactionResult> {
    await this.#waitForCompactionIdle();
    if (!this.#engine.rewrite(tables, lineage, minSegments)) {
      return { compacted: 0, replaced: 0 };
    }
    const outcome = await this.#awaitCompactionOutcome();
    if (outcome.kind === "compactionCompleted") {
      return { compacted: 1, replaced: outcome.replaced, path: outcome.path };
    }
    // テーブルや来歴を指定した書き直しは、対象を絞って明示的に依頼している。
    // 入力をスキップして続けると、呼び出し側が依頼した書き換えが済んだと誤解するため、
    // スキップする入力が示されていても失敗として扱う
    if (
      outcome.kind === "compactionFailed" &&
      (tables !== undefined || lineage !== undefined || outcome.skipped === undefined)
    ) {
      throw new Error("compaction aborted: the input could not be compacted");
    }
    return { compacted: 0, replaced: 0 };
  }

  /** まとめられるセグメントがなくなるまで書き直す */
  async #compact(): Promise<CompactionResult> {
    let compacted = 0;
    let replaced = 0;
    let path: string | undefined;
    for (;;) {
      this.#ensureUsable();
      if (!this.#engine.isCompacting() && !this.#engine.compact()) {
        return { compacted, replaced, ...(path === undefined ? {} : { path }) };
      }
      const { promise, resolve, reject } = Promise.withResolvers<CompactionOutcome>();
      this.#compactionWaiter = { resolve, reject };
      this.#schedule();
      const outcome = await promise;
      if (outcome.kind === "compactionCompleted") {
        const { replaced: replacedSegments, path: outputPath } = outcome;
        compacted += 1;
        replaced += replacedSegments;
        path = outputPath;
      } else if (outcome.kind === "compactionFailed" && outcome.skipped === undefined) {
        throw new Error("compaction aborted: the input could not be compacted");
      }
    }
  }

  /** 指定したパスを確定済みの一覧から外す。ファイルは削除しない */
  removeSealed(paths: readonly string[]): Promise<number> {
    this.#ensureUsable();
    const removed = this.#engine.removeSealed(paths);
    this.#schedule();
    return Promise.resolve(removed);
  }

  /** rewrite が残した元のセグメントを、一覧から外して削除する */
  finalize(paths: readonly string[]): Promise<number> {
    this.#ensureUsable();
    const removed = this.#engine.finalize(paths);
    this.#schedule();
    return Promise.resolve(removed);
  }

  /** 確定済みのセグメントの一覧を返す */
  segments(): SegmentInfo[] {
    this.#ensureUsable();
    return this.#engine.segments();
  }

  /** 依頼されている I/O がなくなるまで実行し、その完了を待つ */
  async pump(): Promise<void> {
    await (this.#closing ?? this.#drain());
  }

  /** 閉じる途中でも、受理した I/O は最後まで実行する */
  async #drain(): Promise<void> {
    this.#schedule();
    // 待っている間に新たな処理が始まることがあるため、動いているものがなくなるまで待つ
    for (;;) {
      if (this.#pumping !== undefined) {
        await this.#pumping;
      } else if (this.#backgroundDeletes.size > 0) {
        // 削除の完了で新しい I/O が依頼されることがあるため、そのあとに続けて実行する
        await Promise.allSettled(this.#backgroundDeletes);
      } else {
        return;
      }
    }
  }

  /** 実行中の I/O の完了を待ち、エンジンとストレージを閉じる */
  close(): Promise<void> {
    this.#closing ??= this.#close();
    return this.#closing;
  }

  /** 依頼済みの I/O を終えてから、ストレージと Wasm の所有権を手放す */
  async #close(): Promise<void> {
    try {
      await this.#drain();
    } finally {
      try {
        await this.#storage.close();
      } finally {
        this.fail(new Error("store is closed"));
        this.#engine.free();
      }
    }
  }

  /** これ以上続けられないことを記録し、待っているコミットをすべて失敗させる */
  fail(error: Error): void {
    this.#fatal ??= error;
    for (const waiter of this.#commits.values()) {
      waiter.reject(error);
    }
    this.#commits.clear();
    this.#compactionWaiter?.reject(error);
    this.#compactionWaiter = undefined;
  }

  /** コンパクションの結末を、待っている Promise へ知らせる */
  #settleCompaction(outcome: CompactionOutcome): void {
    this.#compactionWaiter?.resolve(outcome);
    this.#compactionWaiter = undefined;
  }

  /** 続けられない状態であれば、その理由を例外として投げる */
  #ensureUsable(): void {
    if (this.#fatal !== undefined) {
      throw this.#fatal;
    }
    if (this.#closing !== undefined) {
      throw new Error("store is closing");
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
   * 削除だけは、読み取りのリースが解放されるまで待つため、別に進める。削除するファイルは
   * 以後書き込まれないので、ほかの I/O と並行しても順序は変わらない。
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
      let entries;
      try {
        entries = await this.#storage.list();
      } catch (error) {
        this.#reportIoFailed(error);
        this.#engine.ioFailed(action.operation);
        return;
      }
      this.#engine.listed(action.operation, entries);
      return;
    }
    if (action.kind === "read") {
      let bytes: Uint8Array;
      try {
        bytes = await this.#storage.read(action.path);
      } catch (error) {
        this.#reportIoFailed(error, action.path);
        this.#engine.ioFailed(action.operation);
        return;
      }
      this.#engine.readCompleted(action.operation, bytes);
      return;
    }
    if (action.kind === "delete" || action.kind === "deleteDirectory") {
      // 書き込み途中のファイルは読み取りの対象にならない。削除を待たせずに直列に実行し、
      // 同じパスを作り直す次の試行と順序が入れ替わらないようにする
      if (action.kind === "delete" && isIncompletePath(action.path)) {
        try {
          await this.#storage.delete(action.path);
        } catch (error) {
          this.#reportIoFailed(error, action.path);
          this.#engine.ioFailed(action.operation);
          return;
        }
        this.#engine.ioCompleted(action.operation);
        return;
      }
      // 読み取りのリースが解放されるまで待つ削除は、ほかの I/O を止めないよう別に進める
      this.#startDelete(action);
      return;
    }
    try {
      await this.#perform(action);
    } catch (error) {
      // 失敗の扱い (セグメントの破棄やコミットの失敗) はエンジンが決める
      this.#reportIoFailed(error, actionPathOf(action));
      this.#engine.ioFailed(action.operation);
      return;
    }
    this.#engine.ioCompleted(action.operation);
  }

  /** I/O の失敗を、原因の分かる形で利用者へ知らせる */
  #reportIoFailed(error: unknown, path?: string): void {
    try {
      this.#listener.onIoFailed?.(error, path);
    } catch {
      // 通知の失敗で、エンジンへの結果の通知を止めない
    }
  }

  /**
   * 削除を、ほかの I/O と並行して進める
   *
   * 削除は読み取りのリースが解放されるまで待つ。待っている間も書き込みや読み取りを
   * 進められるよう、処理をポンプから切り離す。削除するファイルは以後書き込まれない。
   */
  #startDelete(action: {
    readonly kind: "delete" | "deleteDirectory";
    readonly operation: bigint;
    readonly path: string;
  }): void {
    const task = this.#deleteInBackground(action);
    this.#backgroundDeletes.add(task);
    void this.#trackDelete(task);
  }

  /** 削除の完了を待ち、通知の取り出しと次の処理の開始を行う */
  async #trackDelete(task: Promise<void>): Promise<void> {
    try {
      await task;
    } finally {
      this.#backgroundDeletes.delete(task);
      this.#drainNotifications();
      this.#schedule();
    }
  }

  /** 削除を実行し、結果をエンジンへ通知する。例外は投げない */
  async #deleteInBackground(action: {
    readonly kind: "delete" | "deleteDirectory";
    readonly operation: bigint;
    readonly path: string;
  }): Promise<void> {
    try {
      await this.#deleteGuard(() =>
        action.kind === "delete"
          ? this.#storage.delete(action.path)
          : this.#storage.deleteDirectory(action.path),
      );
    } catch (error) {
      this.#reportIoFailed(error, action.path);
      // エンジンが壊れている場合は、もう結果を通知できない
      if (this.#fatal === undefined) {
        this.#engine.ioFailed(action.operation);
      }
      return;
    }
    if (this.#fatal === undefined) {
      this.#engine.ioCompleted(action.operation);
    }
  }

  /** ファイルの列挙以外の I/O 操作をストレージで実行する */
  async #perform(
    action: Exclude<Action, { kind: "list" | "read" | "delete" | "deleteDirectory" }>,
  ): Promise<void> {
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
          case "ready":
          case "recoveryFailed": {
            this.#recovery = notification;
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
          case "compactionCompleted":
          case "compactionFailed":
          case "compactionCancelledByRetention": {
            this.#settleCompaction(notification);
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

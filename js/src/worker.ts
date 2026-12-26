// SharedWorker のエントリ。
//
// エンジン (Wasm) と OPFS への書き込みをワーカーの中で動かし、圧縮や I/O が
// メインスレッドのリアルタイム処理を妨げないようにする。同じストアを開いたタブは、
// すべて同じワーカーにつながり、1 つのエンジンを共有する。
//
// 根拠: HTML Standard (WHATWG Living Standard) の 10.2.6.4 節 "Shared workers and the
// SharedWorker interface"。同じオリジンの、スクリプトの URL と名前が同じ SharedWorker は、
// 1 つのワーカーを共有する。Living Standard であり、将来変更される可能性がある。

// 拒否の理由をタブへ伝えるため、エラーの種類ごとにクラスを持つ
// oxlint-disable max-classes-per-file
// ストアの起動、エンジン、ストレージ、Iceberg の設定を 1 か所で受け持つため、依存が多くなる
// oxlint-disable import/max-dependencies

import { importEncryptionKey } from "./encryption/aes_gcm.ts";
import { StoreEncryptionError } from "./encryption/errors.ts";
import { EngineRunner } from "./engine.ts";
import { snapshotLockName } from "./lock.ts";
import {
  fieldsExtend,
  missingDefaultsOf,
  tableDefinitionOf,
  tableSchemaDefinitionOf,
  WORKER_PROTOCOL_VERSION,
} from "./messages.ts";
import type {
  AdvanceClockRequest,
  AdvanceMaintenanceClockRequest,
  AlterPartitionRequest,
  AppendJsonRequest,
  DeleteFilesRequest,
  AppendRequest,
  CreateJsonTableRequest,
  CreateTableRequest,
  GetFileRequest,
  MaintenanceClock,
  OpenRequest,
  PartitionSpecsRequest,
  ReclaimFilesRequest,
  ResultValue,
  WorkerRequest,
  WorkerResponse,
} from "./messages.ts";
import { isSamePartitionDefinition } from "./partition.ts";
import type { PartitionHistory } from "./partition.ts";
import type { RetentionOptions } from "./retention.ts";
import {
  compatibleFieldIds,
  hasDefaultValue,
  mergeDefaults,
  registrationFieldsOf,
} from "./schema.ts";
import type { ColumnDefaults, FieldDefinition, PartitionDefinition } from "./schema.ts";
import { parseSealedSegmentPath } from "./segment_path.ts";
import { OpfsStorage } from "./storage/opfs.ts";
import { messageOf, nameOf } from "./strings.ts";
import type { EngineOptions, StartupExpiryCandidates } from "./wasm.ts";

/** ワーカーが登録した、スカラーカラムのテーブルの定義 */
interface ScalarTableRegistration {
  readonly type: "createTable";
  /** テーブル種別とスキーマの照合に使う文字列表現 */
  readonly definition: string;
  /** テーブル種別とスキーマだけの照合に使う文字列表現。partition spec を含まない */
  readonly schemaDefinition: string;
  /** カラム定義 */
  readonly fields: readonly FieldDefinition[];
  /** 別のタブが先に公開するときに、旧スキーマのセグメントを埋めるための既定値 */
  readonly extensionDefaults?: ColumnDefaults;
  /** パーティションの指定 (現在の spec) */
  readonly partition?: readonly PartitionDefinition[];
  /** パーティションの指定の履歴。spec ID の昇順に並び、添字が spec ID である */
  readonly partitions: readonly (readonly PartitionDefinition[])[];
  /** 新しい書き込みに使う spec の ID */
  readonly defaultSpecId: number;
}

/** ワーカーが登録した、JSON テーブルの定義 */
interface JsonTableRegistration {
  readonly type: "createJsonTable";
  /** テーブル種別とスキーマの照合に使う文字列表現 */
  readonly definition: string;
  /** テーブル種別とスキーマだけの照合に使う文字列表現。partition spec を含まない */
  readonly schemaDefinition: string;
  /** パーティションの指定 (現在の spec) */
  readonly partition?: readonly PartitionDefinition[];
}

/** ワーカーが登録したテーブルの定義 */
type TableRegistration = ScalarTableRegistration | JsonTableRegistration;

/** 開いているストアの状態 */
interface OpenStore {
  readonly directory: string;
  readonly runner: EngineRunner;
  readonly storage: OpfsStorage;
  /** エンジンを起動したときの設定。後から開くタブの設定と比べる */
  readonly options: OpenRequest["options"];
  readonly retention: RetentionOptions | undefined;
  readonly startupExpiryCandidates: StartupExpiryCandidates;
  readonly tickIntervalMs: number;
  /** ストアのスナップショットの読み取りと、ファイルの削除を排他にするロックの名前 */
  readonly snapshotLock: string;
  /** エンジンを起動したときの、置き換え済みセグメントを残すかどうか */
  readonly keepSupersededSegments: boolean;
  /**
   * 束縛済みの Iceberg の設定
   *
   * 最初に Iceberg の設定を持つ接続が来るまでは undefined であり、そのときに束縛する。
   * 一度束縛した後は、異なる設定の接続を受け付けない。
   */
  icebergSettings: string | undefined;
  /**
   * このディレクトリが属することを確かめた Iceberg のカタログの名前
   *
   * Iceberg を使わない生の接続として起動した場合は undefined であり、最初に Iceberg の
   * 接続が来たときに確かめて記録する。2 回目以降は確かめ直さない。
   */
  icebergCatalogName: string | undefined;
  /** エンジンを起動したときの実時刻と単調時計。メンテナンスも同じ起点を使う */
  readonly clock: { readonly wallMs: number; readonly monotonicMs: number };
  /**
   * テスト用に進めた、単調時計のずれ (ミリ秒)
   *
   * 0 の場合は実時間の単調時計を使う。E2E テストだけが進める。
   */
  readonly clockOffset: { ms: number };
  /** エンジンへ時刻を通知するタイマーの ID */
  readonly timer: ReturnType<typeof setInterval>;
  /** ポートごとの、完了の応答を待つコミット */
  readonly clients: Map<MessagePort, Set<Promise<void>>>;
  /** 作成済みのテーブルの定義 (キーは名前、値は定義を文字列にしたもの) */
  readonly tables: Map<string, TableRegistration>;
  /** 手動のコンパクションと書き換えを 1 つずつ実行するための待ち行列 */
  compactionQueue: Promise<void>;
  /** ワーカーがこのストアを閉じたかどうか */
  closed: boolean;
}

/** 起動済みのエンジンと異なるリテンションが明示された */
class RetentionConflictError extends Error {
  override name = "RetentionConflictError";
}

/**
 * 共有しているエンジンの既存の登録を、受け取ったスキーマで広げられない
 *
 * 同じテーブル種別で、末尾へのカラム追加になっていない場合と、末尾へのカラム追加で
 * NULL を許容しないカラムに既定値が無い場合に投げる。エンジンは変更しない。
 */
class SchemaMismatchRequestError extends Error {
  override name = "SchemaMismatchRequestError";
}

/**
 * 共有しているエンジンの既存の登録と、受け取った partition spec が違う
 *
 * スキーマの不一致とは区別する。エンジンは変更しない。
 */
class PartitionSpecMismatchRequestError extends Error {
  override name = "PartitionSpecMismatchRequestError";
}

/**
 * 共有しているエンジンに、同じ名前の別の種別のテーブルが登録されている
 *
 * スカラーカラムのテーブルと JSON テーブルは、同じ名前で共存できない。スキーマや
 * partition spec の不一致とは区別できるよう、専用のエラーにする。エンジンは変更しない。
 */
class TableKindMismatchRequestError extends Error {
  override name = "TableKindMismatchRequestError";
}

/** 開いているストア。開いているタブがない間は undefined */
let store: OpenStore | undefined;

/** タブへメッセージを送る */
function respond(port: MessagePort, response: WorkerResponse): void {
  port.postMessage(response);
}

/** ストレージの I/O の失敗を、開いているすべてのタブへ知らせる */
function reportStorageError(
  clients: ReadonlyMap<MessagePort, Set<Promise<void>>>,
  error: unknown,
  path: string | undefined,
): void {
  const event: WorkerResponse = {
    type: "storageError",
    name: nameOf(error),
    message: messageOf(error),
    path,
  };
  for (const client of clients.keys()) {
    respond(client, event);
  }
}

/** エンジンを起動し、ストアを開く */
async function start(
  request: OpenRequest,
  retention: RetentionOptions | undefined,
  encryption: CryptoKey | undefined,
): Promise<OpenStore> {
  const response = await fetch(request.wasmUrl);
  if (!response.ok) {
    throw new Error(`wasm could not be fetched: url=${request.wasmUrl}, status=${response.status}`);
  }
  const wasm = await response.arrayBuffer();
  const storage = await OpfsStorage.open(request.directory);
  // 起動に失敗した場合も、ストレージと排他ロックの解放は runner に任せる
  const { options } = request;
  // ディレクトリが Iceberg のどのカタログのものかを、ストアの排他を保持している間に確かめる。
  // カタログごとの GC は、この排他を取れなかったときに何もしないため、ここで束縛して
  // おかないと、GC とワーカーの起動の間に別のカタログが同じディレクトリを扱い得る
  try {
    await (request.icebergCatalogName === undefined
      ? storage.bindEncryption(encryption)
      : storage.bindIcebergCatalog(request.icebergCatalogName, encryption));
  } catch (error) {
    // エンジンを起動する前に失敗した場合は、ストアの排他を解放して、開き直せるようにする
    try {
      await storage.close();
    } catch {
      // 排他の解放も失敗した場合は、ディレクトリを開けなかった原因を報告する
    }
    throw error;
  }
  const clients = new Map<MessagePort, Set<Promise<void>>>();
  // ファイルの削除は、スナップショットの読み取りロックと排他にする。読み取り中に
  // OPFS のファイルが消えて、登録済みの File が読めなくなるのを防ぐ
  const snapshotLock = snapshotLockName(request.directory);
  const deleteGuard = (operation: () => Promise<void>): Promise<void> =>
    navigator.locks.request(snapshotLock, { mode: "exclusive" }, operation);
  // 復旧で置き換え済みのセグメントを残すかどうかは、エンジンを起動するときにだけ使う。
  // 後から接続するタブでも、ここで設定した値と一致させる。
  // 実時刻と単調時計は、同じ時点で一度だけ取得する。保守で期限切れを判定するときも、
  // エンジンがデータへ付ける時刻と同じ起点を使う
  const wallMs = Date.now() + request.initialWallOffsetMs;
  const monotonicMs = Math.floor(performance.now());
  // テスト用に時計を進めるための、単調時計のずれ
  const clockOffset = { ms: 0 };
  const engineOptions: EngineOptions = {
    ...options,
    initialClock: { wallMs, monotonicMs },
    keepSupersededSegments: request.keepSupersededSegments,
    ...(retention === undefined ? {} : { retention }),
  };
  const { runner, startupExpiryCandidates } = await EngineRunner.start(
    wasm,
    storage,
    engineOptions,
    {
      onSegmentFailed: (path, lostRows) => {
        // 破棄したセグメントの行が、どのタブのものかは分からない。開いているすべてのタブへ知らせる
        for (const client of clients.keys()) {
          respond(client, {
            type: "dropped",
            table: "",
            rows: Number(lostRows),
            reason: `segment was discarded because of an I/O failure: path=${path}`,
          });
        }
      },
      onIoFailed: (error, path) => {
        // 容量不足など、利用者に知らせるべき原因を、開いているすべてのタブへ知らせる
        reportStorageError(clients, error, path);
      },
      onPartitionDropped: (dropped) => {
        for (const client of clients.keys()) {
          respond(client, {
            type: "retentionDrop",
            table: dropped.table,
            segments: dropped.segments,
            bytes: dropped.bytes,
            droppedBeforeMs: dropped.partitionEndMs,
          });
        }
      },
      onPartitionDropFailed: (failed) => {
        for (const client of clients.keys()) {
          respond(client, {
            type: "retentionDropFailed",
            table: failed.table,
            segments: failed.segments,
            bytes: failed.bytes,
            droppedBeforeMs: failed.partitionEndMs,
          });
        }
      },
    },
    deleteGuard,
  );
  // エンジンの起動時と同じワーカーにある単調時計を使う。テスト用のずれを加える
  const timer = setInterval(() => {
    try {
      runner.tick(performance.now() + clockOffset.ms);
    } catch (error) {
      clearInterval(timer);
      // 継続できないときは、開いているタブの操作に失敗理由を返す
      runner.fail(new Error(`engine tick failed: ${messageOf(error)}`));
    }
  }, request.tickIntervalMs);
  return {
    directory: request.directory,
    runner,
    storage,
    options,
    retention,
    startupExpiryCandidates,
    tickIntervalMs: request.tickIntervalMs,
    snapshotLock,
    keepSupersededSegments: request.keepSupersededSegments,
    icebergSettings: request.icebergSettings,
    icebergCatalogName: request.icebergCatalogName,
    clock: { wallMs, monotonicMs },
    clockOffset,
    timer,
    clients,
    tables: new Map(),
    compactionQueue: Promise.resolve(),
    closed: false,
  };
}

/**
 * 後から開くタブの設定が、起動済みのエンジンの設定と同じであることを確かめる
 *
 * エンジンの設定は、起動した後には変えられない。違う設定を黙って無視すると、タブは自分の
 * 設定で動いていると誤解するため、エラーにする。
 */
function ensureSameOptions(current: OpenStore, request: OpenRequest): void {
  const expected: Record<string, unknown> = {
    ...current.options,
    directory: current.directory,
    tickIntervalMs: current.tickIntervalMs,
    keepSupersededSegments: current.keepSupersededSegments,
  };
  const actual: Record<string, unknown> = {
    ...request.options,
    directory: request.directory,
    tickIntervalMs: request.tickIntervalMs,
    keepSupersededSegments: request.keepSupersededSegments,
  };
  const different = Object.keys(expected).filter((key) => expected[key] !== actual[key]);
  if (different.length > 0) {
    const details = different
      .map((key) => `${key}: expected=${String(expected[key])}, actual=${String(actual[key])}`)
      .join("; ");
    throw new Error(`store is already open with different options: ${details}`);
  }
}

/**
 * Iceberg の設定を、起動済みのエンジンに束縛し、以後の接続と照合する
 *
 * Iceberg を使わない接続は照合に加えない。同じエンジンを共有する接続には、Iceberg の
 * ストアと、同じディレクトリを直接扱う生のストアが混ざるためである。最初に Iceberg の
 * 設定を持つ接続が来たときに束縛し、それ以降は同じ値だけを受け付ける。違う設定を黙って
 * 受け入れると、同じストアのファイルを別の基準で期限切れにしてしまう。
 */
function bindIcebergSettings(current: OpenStore, request: OpenRequest): void {
  const requested = request.icebergSettings;
  if (requested === undefined) {
    return;
  }
  if (current.icebergSettings === undefined) {
    current.icebergSettings = requested;
    return;
  }
  if (current.icebergSettings !== requested) {
    throw new Error(
      `store is already open with different iceberg settings: expected=${current.icebergSettings}, actual=${requested}`,
    );
  }
}

/**
 * このディレクトリが、指定した Iceberg のカタログのものであることを確かめる
 *
 * 生のストアとして先に起動した場合も、最初に Iceberg の接続が来た時点で確かめて記録する。
 * ストアの排他は、エンジンが起動している間ずっとこのワーカーが保持しているため、この
 * 検査の間に別のカタログの GC が同じディレクトリを削除することはない。
 *
 * 一度確かめた後は、同じカタログの接続では名前を読み直さない。鍵は接続ごとに照合する。
 */
async function bindIcebergCatalog(
  current: OpenStore,
  request: OpenRequest,
  encryption: CryptoKey | undefined,
): Promise<void> {
  const catalogName = request.icebergCatalogName;
  if (catalogName === undefined || current.icebergCatalogName === catalogName) {
    await current.storage.bindEncryption(encryption);
    return;
  }
  await current.storage.bindIcebergCatalog(catalogName, encryption);
  current.icebergCatalogName = catalogName;
}

/**
 * タブがいなくなったら、そのタブを切り離す
 *
 * タブは、開いている間、自分だけが知っている名前のロックを保持している。閉じるか、
 * 読み込み直すか、異常終了すると、ロックは解放される。同じ名前のロックを要求しておくと、
 * そのときに取得できる。ポートには、相手がいなくなったことを確実に知る手段がない。
 */
function watchClient(port: MessagePort, clientLock: string): void {
  const watch = async (): Promise<void> => {
    try {
      await navigator.locks.request(clientLock, () => {
        enqueue(() => detachSilently(port));
      });
    } catch {
      // ロックを要求できない場合は、タブからの閉じる依頼だけで切り離す
    }
  };
  // タブがいなくなるまで完了しないため、完了は待たない。失敗は watch の中で処理している
  void watch();
}

/**
 * テスト用に時計を進める
 *
 * エンジンの単調時計を進め、パーティションの切り替えと保持期間によるドロップを進める。
 * 公開 API には出さず、E2E テストからだけ使う。
 */
async function advanceClock(
  current: OpenStore,
  request: AdvanceClockRequest,
): Promise<ResultValue> {
  if (!Number.isSafeInteger(request.ms) || request.ms < 0) {
    throw new RangeError(`invalid clock advance: expected a non-negative safe integer`);
  }
  current.clockOffset.ms += request.ms;
  current.runner.tick(performance.now() + current.clockOffset.ms);
  await current.runner.pump();
  return { kind: "done" };
}

/**
 * テスト用に保守用の時計だけを進める
 *
 * エンジンのティックを起こさず、開いているセグメントを確定させずに、保守の期限判定だけを
 * 進める。公開 API には出さず、E2E テストからだけ使う。
 */
function advanceMaintenanceClock(
  current: OpenStore,
  request: AdvanceMaintenanceClockRequest,
): ResultValue {
  if (!Number.isSafeInteger(request.ms) || request.ms < 0) {
    throw new RangeError("invalid maintenance clock advance: expected a non-negative safe integer");
  }
  current.clockOffset.ms += request.ms;
  return { kind: "done" };
}

/** ストアを開く。エンジンが起動済みであれば、それを共有する */
async function open(port: MessagePort, request: OpenRequest): Promise<ResultValue> {
  if (request.protocolVersion !== WORKER_PROTOCOL_VERSION) {
    throw new Error("incompatible store worker: reload the application with matching assets");
  }
  if (store?.clients.has(port) === true) {
    throw new Error("store is already open in this tab");
  }
  // WebKit は CryptoKey を共有ワーカーへ複製できないため、鍵のバイト列を受け取って
  // ここで取り出せない鍵に変換する。受け取ったバイト列は、変換した後に消す
  const bytes = request.encryption;
  let encryption: CryptoKey | undefined;
  try {
    encryption = bytes === undefined ? undefined : await importEncryptionKey(bytes);
  } finally {
    // 変換に失敗した場合も、ワーカーに複製された鍵のバイト列を残さない
    bytes?.fill(0);
  }
  // 入力はメイン側で正規化済み。false と省略は、合流の可否を判断するまで区別する
  const retention = request.retention === false ? undefined : request.retention;
  if (store === undefined) {
    store = await start(request, retention, encryption);
  } else {
    ensureSameOptions(store, request);
    // 受け付けない接続の設定を残さないよう、リテンションの不一致は Iceberg の束縛より先に
    // 判定する。束縛を書いた後に拒否すると、次に正しい設定で開いても不一致が残る
    const expected = JSON.stringify(store.retention ?? false);
    const actual = JSON.stringify(retention ?? false);
    if (request.retention !== undefined && expected !== actual) {
      throw new RetentionConflictError(
        `store retention differs from the already open store: expected=${expected}, actual=${actual}`,
      );
    }
    // 生の接続として先に起動した場合も、Iceberg の接続が合流する前にディレクトリの
    // 所属を確かめる。確かめられない場合は、この接続を受け付けない
    await bindIcebergCatalog(store, request, encryption);
    bindIcebergSettings(store, request);
  }
  store.clients.set(port, new Set());
  watchClient(port, request.clientLock);
  return {
    kind: "opened",
    protocolVersion: WORKER_PROTOCOL_VERSION,
    startupExpiryCandidates: store.startupExpiryCandidates,
    retention: store.retention,
  };
}

/** タブが開いているストアを返す。開いていなければ例外を投げる */
function openStore(port: MessagePort): OpenStore {
  if (store?.clients.has(port) !== true) {
    throw new Error("store is not open");
  }
  return store;
}

/** パーティションを省略したときの、既定の時間 transform */
const DEFAULT_PARTITION: readonly PartitionDefinition[] = [{ transform: "hour" }];

/**
 * 登録済みのスカラーカラムのテーブルと、登録しようとしている partition spec の履歴が
 * 同じであることを確かめる
 *
 * 現在の spec だけでなく、spec の履歴全体と現在の spec ID を照合する。現在の spec が
 * 同じでも履歴が違うテーブルは、古いデータの spec ID を説明できないため、別の定義として
 * 拒否する。スキーマの不一致とは区別できるよう、専用のエラーにする。スキーマの不一致と
 * partition spec の不一致が同時にある場合は、呼び出し側がスキーマの不一致を先に判定する。
 * この関数は、スキーマの不一致が無いことを確かめた後で呼ばれる。
 *
 * JSON テーブルは partition spec を変更できず、登録し直すときも spec が同じであること
 * だけを確かめるため、この関数は使わない。
 */
function ensureSamePartitionHistory(
  existing: ScalarTableRegistration,
  partitions: readonly (readonly PartitionDefinition[])[],
  defaultSpecId: number,
  name: string,
): void {
  if (
    existing.defaultSpecId !== defaultSpecId ||
    existing.partitions.length !== partitions.length
  ) {
    throw partitionSpecMismatch(name);
  }
  for (const [index, existingSpec] of existing.partitions.entries()) {
    const requestedSpec = partitions[index];
    if (requestedSpec === undefined || !isSamePartitionDefinition(existingSpec, requestedSpec)) {
      throw partitionSpecMismatch(name);
    }
  }
}

/**
 * 登録済みの履歴が、依頼の履歴の先頭と一致することを確かめる
 *
 * カタログの履歴が別のタブによって末尾へ伸びた場合、既存の履歴は依頼の履歴の先頭と
 * 一致し、現在の spec も変わらない。この場合は同じテーブルとして再利用し、登録の履歴
 * だけを新しいものへ更新する。既存の spec が変わった場合や履歴が縮んだ場合は拒否する。
 * エンジンの履歴はここでは変えない。現在の spec を変えずに履歴だけを足す操作を
 * エンジンは持たないため、履歴がずれた状態で spec を変えようとしたときは、上位の
 * ストアがエンジンの履歴との不一致として拒否する。
 */
function ensurePartitionHistoryExtends(
  existing: ScalarTableRegistration,
  partitions: readonly (readonly PartitionDefinition[])[],
  defaultSpecId: number,
  name: string,
): void {
  if (existing.defaultSpecId !== defaultSpecId || existing.partitions.length > partitions.length) {
    throw partitionSpecMismatch(name);
  }
  for (const [index, existingSpec] of existing.partitions.entries()) {
    const requestedSpec = partitions[index];
    if (requestedSpec === undefined || !isSamePartitionDefinition(existingSpec, requestedSpec)) {
      throw partitionSpecMismatch(name);
    }
  }
}

/**
 * 登録の依頼から partition spec の履歴を組み立てる
 *
 * 履歴が省略された場合は、現在の spec だけの履歴として扱う。JSON テーブルは履歴を
 * 持たないため、現在の spec だけの履歴にする。現在の spec ID が履歴の範囲にあり、
 * 履歴の現在の spec が依頼の partition と一致することを確かめる。一致しない依頼で
 * エンジンの履歴を作ると、metadata.json の default-spec-id と食い違うためである。
 */
function requestedPartitionHistory(
  request: CreateTableRequest | CreateJsonTableRequest,
  partition: readonly PartitionDefinition[],
): PartitionHistory {
  if (request.type === "createJsonTable") {
    return { specs: [partition], currentSpecId: 0 };
  }
  const specs = request.partitions ?? [partition];
  const currentSpecId = request.defaultSpecId ?? specs.length - 1;
  const current = specs[currentSpecId];
  if (
    !Number.isSafeInteger(currentSpecId) ||
    current === undefined ||
    !isSamePartitionDefinition(current, partition)
  ) {
    throw new RangeError(
      `invalid partition spec history: table=${request.name}, defaultSpecId=${String(request.defaultSpecId)}, specs=${specs.length}`,
    );
  }
  return { specs, currentSpecId };
}

/** 登録済みのテーブルと、受け取った partition spec が違うことを伝えるエラーを作る */
function partitionSpecMismatch(name: string): PartitionSpecMismatchRequestError {
  return new PartitionSpecMismatchRequestError(
    `partition spec does not match the engine: table=${name}`,
  );
}

/** 登録済みのテーブルと、受け取ったスキーマが違うことを伝えるエラーを作る */
function schemaMismatch(name: string, missing: readonly string[] = []): SchemaMismatchRequestError {
  // 既定値が足りない場合は、どのカラムかをエラーのメッセージに含める
  const detail = missing.length === 0 ? "" : `, missingDefaults=${JSON.stringify(missing)}`;
  return new SchemaMismatchRequestError(`schema does not match the engine: table=${name}${detail}`);
}

/** 共有しているエンジンに、同じ名前の別の種別のテーブルが登録されていることを伝える */
function tableKindMismatch(name: string): TableKindMismatchRequestError {
  return new TableKindMismatchRequestError(`table kind does not match the engine: table=${name}`);
}

/**
 * テーブルを作る。同じ定義で、かつ fieldIds が共有エンジンの既存の ID と互換であれば何もしない
 *
 * 複数のタブが同じテーブルを使うためである。違う定義で作成済みの場合は、テーブル種別の
 * 衝突、partition spec の不一致、スキーマの不一致を区別して拒否する。末尾へのカラム
 * 追加でエンジンのスキーマを広げた場合は、その事実を真として返す。エンジンは旧スキーマの
 * 開いているセグメントを確定させるため、高レベル API は commit 時にそのセグメントを
 * 新しいスキーマで書き直す必要がある。
 *
 * スキーマの不一致と partition spec の不一致が同時にある場合は、スキーマの不一致を先に
 * 返す。スキーマはテーブルの同一性を決める基本の定義であり、カタログとの照合もスキーマを
 * 先に行うため、エンジンの登録との照合でも順序をそろえる。どちらの不一致でも、エンジンは
 * 変更しない。定義が同じでも fieldIds が共有エンジンの現在の ID と互換でなければ、
 * スキーマの不一致として拒否する。
 */
function createTable(
  current: OpenStore,
  request: CreateTableRequest | CreateJsonTableRequest,
): boolean {
  const definition = tableDefinitionOf(request);
  const schemaDefinition = tableSchemaDefinitionOf(request);
  // 省略は既定の時間 transform を明示したのと同じ扱いにする
  const partition = request.partition ?? DEFAULT_PARTITION;
  // 履歴の照合には、現在の spec だけでなく履歴全体と現在の spec ID を使う
  const history = requestedPartitionHistory(request, partition);
  const existing = current.tables.get(request.name);
  const { fieldIds } = request;
  if (existing !== undefined) {
    if (existing.type !== request.type) {
      throw tableKindMismatch(request.name);
    }
    // 初回の commit 前でも、共有エンジンの登録がカタログより新しいことがある。
    // 同じ定義を再利用するときも、公開済みの ID との食い違いを見逃さない。
    if (
      fieldIds !== undefined &&
      !compatibleFieldIds(current.runner.fieldIdsOf(request.name), fieldIds)
    ) {
      throw schemaMismatch(request.name);
    }
    switch (request.type) {
      case "createTable": {
        // 同じ名前を別の種別のテーブルとして登録しようとしている場合は区別する。
        // 冒頭の種別の照合でも拒否しているが、登録の型を絞り込むためここでも確かめる
        if (existing.type !== "createTable") {
          throw tableKindMismatch(request.name);
        }
        if (existing.schemaDefinition === schemaDefinition) {
          // スキーマが同じ場合は、partition spec の履歴が同じか、既存の履歴が依頼の
          // 履歴の先頭と一致するときだけ同じ定義とみなす。現在の spec が同じで、別の
          // タブが履歴の末尾へ spec を足した場合は、登録の履歴を更新して再利用する
          ensurePartitionHistoryExtends(
            existing,
            history.specs,
            history.currentSpecId,
            request.name,
          );
          if (existing.definition !== definition) {
            // 履歴が先頭で一致していても現在の spec の定義が違う場合は、別の定義である
            throw partitionSpecMismatch(request.name);
          }
          current.tables.set(request.name, {
            ...existing,
            partition,
            partitions: history.specs,
            defaultSpecId: history.currentSpecId,
          });
          return false;
        }
        // 末尾へのカラム追加でないスキーマは、エンジンを変更せずに拒否する
        if (!fieldsExtend(existing.fields, request.fields)) {
          throw schemaMismatch(request.name);
        }
        // 追加するカラムは、それ以前の行を既定値で埋めなければならない。partition
        // spec の履歴の不一致より先に、共有しているエンジンを広げる前に確かめ、足りなければ
        // エンジンを変更せずに拒否する。このタブが低レベル API で登録済みの場合は同じ
        // 検証を通っているが、別のタブが登録したエンジンを初回登録で広げる場合も
        // ここで確かめる
        const missing = missingDefaultsOf(
          existing.fields,
          request.fields,
          (column) => request.defaults !== undefined && hasDefaultValue(request.defaults, column),
        );
        if (missing.length > 0) {
          throw schemaMismatch(request.name, missing);
        }
        // スキーマの不一致が無いので、partition spec の履歴を照合する。履歴が違えば
        // エンジンのスキーマも広げずに拒否する
        ensureSamePartitionHistory(existing, history.specs, history.currentSpecId, request.name);
        // ここへ来るのは、末尾へのカラム追加で partition spec の履歴が同じ場合だけである
        current.runner.alterTable(
          request.name,
          fieldIds === undefined ? request.fields : registrationFieldsOf(request.fields, fieldIds),
        );
        // 何度かに分けて追加した場合も、最初のスキーマで書いた行から埋められるようにする。
        // 既定値が 1 つも無くても空の対応を残し、拡張していない登録と区別する。
        current.tables.set(request.name, {
          type: "createTable",
          definition,
          schemaDefinition,
          fields: request.fields,
          extensionDefaults: mergeDefaults(
            existing.extensionDefaults ?? {},
            request.defaults ?? {},
          ),
          partition,
          partitions: history.specs,
          defaultSpecId: history.currentSpecId,
        });
        return true;
      }
      case "createJsonTable": {
        if (existing.definition === definition) {
          return false;
        }
        // JSON テーブルはスキーマを広げられない。カラム定義か Shredding の構成が違えば
        // スキーマの不一致であり、partition spec の不一致より先に判定する
        if (existing.schemaDefinition !== schemaDefinition) {
          throw schemaMismatch(request.name);
        }
        // スキーマが同じで定義が違う場合は partition spec だけが違う
        throw partitionSpecMismatch(request.name);
      }
    }
  }
  if (request.type === "createTable") {
    // カタログに記録した spec の履歴があれば、それを使ってエンジンのテーブルを作る。
    // 省略した場合は、現在の spec だけの履歴になる
    const fields =
      fieldIds === undefined ? request.fields : registrationFieldsOf(request.fields, fieldIds);
    if (request.partitions === undefined) {
      current.runner.createTable(request.name, fields, partition, fieldIds?.partitionColumnId);
    } else {
      current.runner.createTableWithHistory(
        request.name,
        fields,
        request.partitions,
        history.currentSpecId,
        fieldIds?.partitionColumnId,
      );
    }
    current.tables.set(request.name, {
      type: "createTable",
      definition,
      schemaDefinition,
      fields: request.fields,
      partition,
      partitions: history.specs,
      defaultSpecId: history.currentSpecId,
    });
  } else {
    current.runner.createJsonTable(
      request.name,
      request.columns,
      request.payload,
      request.shredded,
      partition,
      fieldIds?.fields.map((field) => field.id),
      fieldIds?.partitionColumnId,
    );
    current.tables.set(request.name, {
      type: "createJsonTable",
      definition,
      schemaDefinition,
      ...(request.partition === undefined ? {} : { partition }),
    });
  }
  return false;
}

/**
 * テーブルの partition spec を変更する
 *
 * エンジンは開いているセグメントを確定し、以降の追加を新しい spec で書く。同じワーカーを
 * 共有するタブのために、登録している現在の spec も新しいものへ置き換える。
 */
function alterPartition(current: OpenStore, request: AlterPartitionRequest): number {
  const existing = current.tables.get(request.name);
  if (existing === undefined) {
    throw new RangeError(`unknown table: name=${request.name}`);
  }
  const specId = current.runner.alterPartition(request.name, request.partition);
  if (existing.type === "createTable") {
    // 現在の spec と履歴が変わったため、テーブルの定義も作り直す。spec の切り替えと
    // 追加の規則はエンジンが持つため、確定した履歴をそのまま登録へ取り込む。履歴を
    // ここで作り直すと、履歴に同じ spec がある場合の切り替えと、まだ公開していない
    // 変更の扱いが二重になる
    const history = current.runner.partitionSpecs(request.name);
    if (history.currentSpecId !== specId) {
      throw new Error(
        `partition spec history changed unexpectedly: table=${request.name}, expected=${specId}, actual=${history.currentSpecId}`,
      );
    }
    current.tables.set(request.name, {
      ...existing,
      definition: tableDefinitionOf({
        type: "createTable",
        name: request.name,
        fields: existing.fields,
        partition: request.partition,
      }),
      partition: request.partition,
      partitions: history.specs,
      defaultSpecId: history.currentSpecId,
    });
  }
  return specId;
}

/**
 * 手動のコンパクションと書き換えを、依頼された順に 1 つずつ実行する
 *
 * エンジンは進行中のコンパクションの完了を待つ処理を共有するため、別の依頼が進行中に
 * 来ると、その依頼の結果を自分の結果として受け取ることがある。共有しているワーカーでは
 * 別のタブからも依頼が来るため、ワーカーで直列化し、それぞれの依頼が自分の結果だけを
 * 受け取るようにする。
 */
async function serializeCompaction<Result>(
  current: OpenStore,
  operation: () => Promise<Result>,
): Promise<Result> {
  const previous = current.compactionQueue;
  const { promise: release, resolve } = Promise.withResolvers<void>();
  current.compactionQueue = (async () => {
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

/**
 * テーブルの partition spec の履歴と、現在の spec ID を返す
 *
 * エンジンはタブ間で共有されるため、別のタブが spec を変更すると、このタブが持つ履歴は
 * 古くなる。カタログを更新する側が、エンジンを変更する前に照合するために使う。
 */
function partitionSpecs(
  current: OpenStore,
  request: PartitionSpecsRequest,
): { readonly specs: readonly (readonly PartitionDefinition[])[]; readonly currentSpecId: number } {
  return current.runner.partitionSpecs(request.name);
}

/** 行を追加する。追加できなかった場合は、捨てた行数をタブへ知らせる */
function append(port: MessagePort, request: AppendRequest): void {
  try {
    const current = openStore(port);
    const status = current.runner.append(
      request.table,
      request.columns,
      performance.now() + current.clockOffset.ms,
    );
    if (status === "backpressure") {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: request.rowCount,
        reason: "too many pending writes",
      });
    }
  } catch (error) {
    respond(port, {
      type: "dropped",
      table: request.table,
      rows: request.rowCount,
      reason: messageOf(error),
    });
  }
}

/**
 * JSON のテキストを行として追加する
 *
 * 行にできなかったテキストは、1 件ごとに理由を付けてタブへ知らせる。
 * 行にできたテキストを追加できなかった場合は、その行数をまとめて知らせる。
 */
function appendJson(port: MessagePort, request: AppendJsonRequest): void {
  try {
    const current = openStore(port);
    const result = current.runner.appendJsonEncoded(
      request.table,
      request.data,
      request.lengths,
      performance.now() + current.clockOffset.ms,
    );
    for (const rejected of result.rejected) {
      respond(port, { type: "dropped", table: request.table, rows: 1, reason: rejected.reason });
    }
    const accepted = request.lengths.length - result.rejected.length;
    if (result.status === "backpressure" && accepted > 0) {
      respond(port, {
        type: "dropped",
        table: request.table,
        rows: accepted,
        reason: "too many pending writes",
      });
    }
  } catch (error) {
    respond(port, {
      type: "dropped",
      table: request.table,
      rows: request.lengths.length,
      reason: messageOf(error),
    });
  }
}

/**
 * タブを切り離す。ストアを開いているタブがなくなったら、エンジンを止める
 *
 * すでに切り離したタブに対しては、何もしない。
 */
async function detach(port: MessagePort): Promise<void> {
  const current = store;
  if (current?.clients.delete(port) !== true || current.clients.size > 0) {
    return;
  }
  store = undefined;
  current.closed = true;
  clearInterval(current.timer);
  // 次の open が同じディレクトリを取得する前に排他の解放まで待つ
  await current.runner.close();
}

/** いなくなったタブを切り離す。エンジンを止めるときの失敗は、知らせる相手がいないため無視する */
async function detachSilently(port: MessagePort): Promise<void> {
  try {
    await detach(port);
  } catch {
    // 開いているタブがないため、失敗を知らせる相手がいない
  }
}

/** 応答を返す依頼を処理する */
function handle(
  port: MessagePort,
  request: Extract<
    WorkerRequest,
    {
      type:
        | "open"
        | "createTable"
        | "createJsonTable"
        | "snapshot"
        | "advanceClock"
        | "advanceMaintenanceClock";
    }
  >,
): ResultValue | Promise<ResultValue> {
  switch (request.type) {
    case "open": {
      return open(port, request);
    }
    case "createTable":
    case "createJsonTable": {
      const current = openStore(port);
      const extended = createTable(current, request);
      // 今回の登録で広げなかった場合も、以前の拡張を初めて公開するタブに既定値を渡す。
      const registered = current.tables.get(request.name);
      // 期限切れに見えるパーティションの概要は、テーブルの spec が分かってから数える
      return {
        kind: "registered",
        fieldIds: current.runner.fieldIdsOf(request.name),
        extended,
        extensionDefaults:
          registered?.type === "createTable" ? registered.extensionDefaults : undefined,
        startupExpiryCandidates: current.runner.startupExpiryCandidates(),
      };
    }
    case "snapshot": {
      const current = openStore(port);
      // この起動中に作ったセグメントは、エンジンが知る平文の長さから保存時の長さに直す。
      const segments = current.runner.segments();
      for (const [index, segment] of segments.entries()) {
        const bytes = current.storage.encryptedSize(segment.path);
        if (bytes !== undefined) {
          segments[index] = { ...segment, bytes };
        }
      }
      return { kind: "snapshot", segments };
    }
    case "advanceClock": {
      return advanceClock(openStore(port), request);
    }
    case "advanceMaintenanceClock": {
      return advanceMaintenanceClock(openStore(port), request);
    }
  }
}

/** ストアを開き直して別の世代から読まないよう、取得の前後で所有者を確認する */
async function getFile(port: MessagePort, request: GetFileRequest): Promise<ResultValue> {
  const current = openStore(port);
  const file = await current.storage.getFile(request.path, request.decrypt);
  if (openStore(port) !== current) {
    throw new Error("store was closed while opening a segment");
  }
  // File API §4 では File を構造化複製できる。バイト列を明示的に読み込まずにタブへ返す。
  return { kind: "file", file };
}

/**
 * 削除するパスを検証し、対象にできるものと拒否したものに分ける
 *
 * ストアが書くファイルだけを削除するため、テーブルのセグメントの相対パスだけを受け付ける。
 * ディレクトリや、Iceberg のメタデータのファイルは対象にしない。対象にできないパスは、
 * ほかのパスの削除を妨げないよう、失敗として知らせたうえで除外する。重複したパスは 1 つにする。
 */
function segmentPathsOf(paths: readonly string[]): {
  readonly accepted: readonly string[];
  readonly rejected: readonly string[];
} {
  const accepted: string[] = [];
  const rejected: string[] = [];
  for (const path of new Set(paths)) {
    if (parseSealedSegmentPath(path) === undefined) {
      rejected.push(path);
    } else {
      accepted.push(path);
    }
  }
  return { accepted, rejected };
}

/**
 * 参照されなくなったセグメントを、一覧から外して削除する
 *
 * 一覧から外すのは、読み取り中の一覧があるかどうかによらない。外さないままにすると、
 * 次の復旧や公開で、参照されていないファイルとして一覧へ戻り、再び公開される。
 *
 * 削除は、読み取り中の一覧がない場合だけ行う。読み取り中の一覧が返した File を、削除で
 * 読めなくしないためである。読み取り中の一覧がある場合は、削除したパスを返さず、次の
 * 保守で再試行させる。
 *
 * ファイルが存在しない場合は、削除できたものとして扱う。1 つのファイルの削除に失敗しても、
 * ほかのファイルの削除は続ける。失敗は、ストレージの I/O の失敗として開いているタブへ
 * 知らせ、削除できたパスには含めない。
 */
async function reclaimFiles(port: MessagePort, request: ReclaimFilesRequest): Promise<ResultValue> {
  const current = openStore(port);
  const { accepted: paths, rejected } = segmentPathsOf(request.paths);
  for (const path of rejected) {
    // 削除できなかった他のパスと同じく、失敗として知らせて再試行の対象に残す
    reportStorageError(
      current.clients,
      new RangeError(
        `refusing to reclaim a path that is not a sealed segment: path=${JSON.stringify(path)}`,
      ),
      path,
    );
  }
  if (paths.length === 0) {
    return { kind: "reclaimed", paths: [] };
  }
  // コンパクションの進行中などに一覧から外せなければ、エラーを返して保守全体を中断する。
  // 一覧に残したままカタログの公開へ進むと、期限切れのファイルを再公開してしまう。
  await current.runner.removeSealed(paths);
  let deleted: readonly string[] = [];
  // Web Locks の排他をすぐに取れるときだけ消す。request() はロックの解放後に解決する。
  await navigator.locks.request(current.snapshotLock, { ifAvailable: true }, async (lock) => {
    if (lock !== null) {
      deleted = await deleteSealedFiles(current, paths);
    }
  });
  return { kind: "reclaimed", paths: deleted };
}

/** スナップショットの排他ロックを保持している間に、ファイルを順に削除する */
async function deleteSealedFiles(current: OpenStore, paths: readonly string[]): Promise<string[]> {
  const deleted: string[] = [];
  for (const path of paths) {
    // ワーカーがストアを閉じた場合は、残りを消さずに次の保守に任せる。
    if (current.closed) {
      break;
    }
    try {
      await current.storage.delete(path);
      deleted.push(path);
      await current.storage.pruneEmptySegmentPartition(path).catch(() => {
        // ここでストレージが閉じても、消したファイルは完了として返す。
      });
    } catch (error) {
      // 1 つのファイルの失敗で、ほかのファイルの削除を止めない。
      reportStorageError(current.clients, error, path);
    }
  }
  return deleted;
}

/** 確定済みの一覧に属さないファイルを、読み取り中の一覧がなければ削除する */
async function deleteFiles(port: MessagePort, request: DeleteFilesRequest): Promise<ResultValue> {
  const current = openStore(port);
  let deleted: readonly string[] = [];
  await navigator.locks.request(current.snapshotLock, { ifAvailable: true }, async (lock) => {
    if (lock !== null) {
      deleted = await deleteSealedFiles(current, request.paths);
    }
  });
  return { kind: "reclaimed", paths: deleted };
}

/** メンテナンスで使う時計の値を返す */
function maintenanceClock(current: OpenStore): MaintenanceClock {
  return {
    wallMs: current.clock.wallMs,
    // エンジンへ渡す単調時計の値はミリ秒未満を切り捨てるため、経過も同じ丸めで求める。
    // テスト用に時計を進めた分も含める
    elapsedMs: Math.floor(performance.now()) + current.clockOffset.ms - current.clock.monotonicMs,
  };
}

/** 操作できなかった理由をタブへ返す */
function respondError(port: MessagePort, id: number, error: unknown): void {
  const message = messageOf(error);
  if (error instanceof RetentionConflictError) {
    respond(port, { type: "error", id, message, code: "retentionConflict" });
  } else if (error instanceof SchemaMismatchRequestError) {
    respond(port, { type: "error", id, message, code: "schemaMismatch" });
  } else if (error instanceof PartitionSpecMismatchRequestError) {
    respond(port, { type: "error", id, message, code: "partitionSpecMismatch" });
  } else if (error instanceof TableKindMismatchRequestError) {
    respond(port, { type: "error", id, message, code: "tableKindMismatch" });
  } else if (error instanceof StoreEncryptionError) {
    respond(port, { type: "error", id, message, code: "encryption" });
  } else {
    respond(port, { type: "error", id, message });
  }
}

/** 結果を待ち、操作の受け付けとは独立して応答する */
async function reply(
  port: MessagePort,
  id: number,
  handleRequest: () => ResultValue | Promise<ResultValue>,
): Promise<void> {
  try {
    const value = await handleRequest();
    respond(port, { type: "result", id, value });
  } catch (error) {
    respondError(port, id, error);
  }
}

/** コミットを受信順で登録し、完了の応答だけを後から送る */
function commit(port: MessagePort, id: number): void {
  const current = openStore(port);
  const pending = current.clients.get(port);
  if (pending === undefined) {
    throw new Error("store is not open");
  }
  const completed = reply(port, id, async () => {
    await current.runner.commit();
    return { kind: "done" };
  });
  pending.add(completed);
  const forget = async (): Promise<void> => {
    try {
      await completed;
    } catch {
      // タブへの応答が失敗しても、応答待ちの一覧から外す
    } finally {
      pending.delete(completed);
    }
  };
  void forget();
}

/** タブからのメッセージを処理する */
async function dispatch(port: MessagePort, request: WorkerRequest): Promise<void> {
  if (request.type === "append") {
    append(port, request);
    return;
  }
  if (request.type === "appendJson") {
    appendJson(port, request);
    return;
  }
  try {
    switch (request.type) {
      case "commit": {
        commit(port, request.id);
        break;
      }
      case "close": {
        const pending = openStore(port).clients.get(port);
        await detach(port);
        // このタブへのコミットの応答を先に送る。他のタブの操作は待たせない
        void reply(port, request.id, async () => {
          if (pending !== undefined) {
            await Promise.allSettled(pending);
          }
          return { kind: "done" };
        });
        break;
      }
      case "compact": {
        const current = openStore(port);
        void reply(port, request.id, async () => ({
          kind: "compacted",
          result: await serializeCompaction(current, () => current.runner.compact()),
        }));
        break;
      }
      case "rewrite": {
        const current = openStore(port);
        void reply(port, request.id, async () => ({
          kind: "compacted",
          result: await serializeCompaction(current, () =>
            current.runner.rewrite(request.tables, request.lineage, request.minSegments),
          ),
        }));
        break;
      }
      case "rewriteSegments": {
        const current = openStore(port);
        void reply(port, request.id, async () => ({
          kind: "compacted",
          result: await serializeCompaction(current, () =>
            current.runner.rewriteSegments(
              request.table,
              request.paths,
              request.fields,
              request.defaults,
              request.lineage,
            ),
          ),
        }));
        break;
      }
      case "alterPartition": {
        void reply(port, request.id, () => ({
          kind: "alteredPartition",
          specId: alterPartition(openStore(port), request),
        }));
        break;
      }
      case "partitionSpecs": {
        void reply(port, request.id, () => ({
          kind: "partitionSpecs",
          ...partitionSpecs(openStore(port), request),
        }));
        break;
      }
      case "finalize": {
        void reply(port, request.id, async () => ({
          kind: "finalized",
          removed: await openStore(port).runner.finalize(request.paths),
        }));
        break;
      }
      case "removeSealed": {
        void reply(port, request.id, async () => ({
          kind: "removedSealed",
          removed: await openStore(port).runner.removeSealed(request.paths),
        }));
        break;
      }
      case "maintenanceClock": {
        void reply(port, request.id, () => ({
          kind: "maintenanceClock",
          clock: maintenanceClock(openStore(port)),
        }));
        break;
      }
      case "reclaimFiles": {
        void reply(port, request.id, () => reclaimFiles(port, request));
        break;
      }
      case "deleteFiles": {
        void reply(port, request.id, () => deleteFiles(port, request));
        break;
      }
      case "getFile": {
        void reply(port, request.id, () => getFile(port, request));
        break;
      }
      case "inspectTable": {
        // 登録もエンジンの変更も行わず、共有エンジンの登録種別、拡張時の既定値、現在の field ID を返す
        void reply(port, request.id, () => {
          const current = openStore(port);
          const table = current.tables.get(request.name);
          return {
            kind: "inspectedTable",
            tableType: table?.type,
            extensionDefaults: table?.type === "createTable" ? table.extensionDefaults : undefined,
            fieldIds: table === undefined ? undefined : current.runner.fieldIdsOf(request.name),
          };
        });
        break;
      }
      case "open":
      case "createTable":
      case "createJsonTable":
      case "snapshot":
      case "advanceClock":
      case "advanceMaintenanceClock": {
        await reply(port, request.id, () => handle(port, request));
        break;
      }
    }
  } catch (error) {
    respondError(port, request.id, error);
  }
}

/**
 * 最後に受け取ったメッセージの処理
 *
 * メッセージは、どのタブから届いたものも、届いた順に 1 つずつ処理する。ストアを開き終える
 * 前に届いたテーブルの作成や行の追加を、開き終えた後に実行するためである。
 */
let queue: Promise<void> = Promise.resolve();

/** 前の処理が終わってから、次の処理を実行する */
function enqueue(task: () => Promise<void>): void {
  const run = async (previous: Promise<void>): Promise<void> => {
    try {
      await previous;
    } catch {
      // 前の処理の失敗で、この処理を止めない
    }
    await task();
  };
  queue = run(queue);
}

globalThis.addEventListener("connect", (event) => {
  if (!(event instanceof MessageEvent)) {
    return;
  }
  const [port] = event.ports;
  if (port === undefined) {
    return;
  }
  port.addEventListener("message", (message: MessageEvent<WorkerRequest>) => {
    enqueue(() => dispatch(port, message.data));
  });
  port.start();
});

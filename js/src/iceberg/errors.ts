// ストアの状態に応じて、呼び出し側が判別できるエラー。
//
// ストアの状態に依存するエラーであり、実装から切り離して公開する。
// 利用者はどのエラーかを名前で判別するため、1 つのモジュールにまとめる。

// oxlint-disable max-classes-per-file

/** Iceberg v3 以外のメタデータを読んだときに、Rust が返すメッセージの先頭 */
export const UNSUPPORTED_VERSION_PREFIX = "unsupported iceberg format version: expected=3, actual=";

/** Iceberg v3 以外のメタデータを読んだ */
export class UnsupportedFormatError extends Error {
  constructor(actual: unknown) {
    super(`${UNSUPPORTED_VERSION_PREFIX}${String(actual)}`);
    this.name = "UnsupportedFormatError";
  }
}

/** スナップショットを開いたまま、そのストアのコミットやコンパクションを呼んだ */
export class SnapshotOpenError extends Error {
  constructor(operation: string) {
    super(`cannot ${operation} while an iceberg snapshot of this store is open: close it first`);
    this.name = "SnapshotOpenError";
  }
}

/** 未公開のセグメントがあるため、コンパクションを行えなかった */
export class UnpublishedSegmentsError extends Error {
  constructor() {
    super("cannot compact: unpublished segments exist");
    this.name = "UnpublishedSegmentsError";
  }
}

/** 指定したバージョンのスナップショットが、カタログに残っていない */
export class SnapshotVersionNotFoundError extends Error {
  constructor(version: number) {
    super(`snapshot version is not found: version=${version}`);
    this.name = "SnapshotVersionNotFoundError";
  }
}

/** 指定した時刻以前のスナップショットが、どの登録テーブルの snapshot-log にも残っていない */
export class SnapshotAtNotFoundError extends Error {
  /** 指定した時刻 (エポックミリ秒) */
  readonly timestampMs: number;

  constructor(timestampMs: number) {
    super(`snapshot at the given time is not found: timestampMs=${timestampMs}`);
    this.name = "SnapshotAtNotFoundError";
    this.timestampMs = timestampMs;
  }
}

/**
 * カタログに保存しているスキーマ、共有しているエンジンの既存の登録のスキーマ、
 * または初回の公開前に復旧した未公開セグメントのスキーマと、登録しようとしている
 * スキーマが違う
 *
 * 末尾へのカラム追加でない変更、NULL を許容しない追加カラムに既定値が無い場合、
 * JSON テーブルの Shredding の構成が復旧した未公開セグメントと違う場合を含む。
 * 同じ名前を別の種別のテーブルとして登録しようとした場合は別のエラーになる。
 * 登録 API では partition spec だけが違う場合も別のエラーになる。push では、
 * リモートのスキーマや partition spec がローカルと合わない場合にこのエラーになる。
 */
export class SchemaMismatchError extends Error {
  constructor(table: string, detail?: string) {
    super(
      detail === undefined
        ? `schema does not match the existing table: table=${table}`
        : `schema does not match the existing table: table=${table}: ${detail}`,
    );
    this.name = "SchemaMismatchError";
  }
}

/**
 * カタログに保存している partition spec、または共有しているエンジンの既存の登録の
 * partition spec と、登録しようとしている指定が違う
 */
export class PartitionSpecMismatchError extends Error {
  constructor(table: string) {
    super(`partition spec does not match the existing table: table=${table}`);
    this.name = "PartitionSpecMismatchError";
  }
}

/**
 * 同じ名前のテーブルを、スカラーカラムのテーブルと JSON テーブルの別の種別で
 * 登録しようとした
 *
 * このタブの登録、カタログの metadata.json から判定した種別、共有しているエンジンの
 * 登録のどれかが別の種別であれば返す。スキーマや partition spec の不一致より先に判定し、
 * それらのエラーとは区別する。エンジンとカタログの登録は変更しない。
 */
export class TableKindMismatchError extends Error {
  constructor(table: string) {
    super(`table kind does not match the existing table: table=${table}`);
    this.name = "TableKindMismatchError";
  }
}

/** 保持期間が、テーブルの partition spec の時間 transform のウィンドウの幅より短い */
export class RetentionShorterThanPartitionUnitError extends Error {
  /** テーブルの名前 */
  readonly table: string;
  /** テーブルの保持期間 (ミリ秒) */
  readonly maxAgeMs: number;
  /** 時間 transform のウィンドウの幅 (ミリ秒) */
  readonly unitMs: number;

  constructor(table: string, maxAgeMs: number, unitMs: number) {
    super(
      `retention is shorter than the partition unit: table=${table}, maxAgeMs=${maxAgeMs}, unitMs=${unitMs}`,
    );
    this.name = "RetentionShorterThanPartitionUnitError";
    this.table = table;
    this.maxAgeMs = maxAgeMs;
    this.unitMs = unitMs;
  }
}

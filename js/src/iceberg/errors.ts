// ストアの状態に応じて、呼び出し側が判別できるエラー。
//
// ストアの状態に依存するエラーであり、実装から切り離して公開する。
// 利用者はどのエラーかを名前で判別するため、1 つのモジュールにまとめる。

// oxlint-disable max-classes-per-file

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

/** 指定した時刻以前のスナップショットが、カタログに残っていない */
export class SnapshotAtNotFoundError extends Error {
  /** 指定した時刻 (エポックミリ秒) */
  readonly timestampMs: number;

  constructor(timestampMs: number) {
    super(`snapshot at the given time is not found: timestampMs=${timestampMs}`);
    this.name = "SnapshotAtNotFoundError";
    this.timestampMs = timestampMs;
  }
}

/** カタログに保存しているスキーマと、登録しようとしているスキーマが違う */
export class SchemaMismatchError extends Error {
  constructor(table: string) {
    super(`schema does not match the catalog: table=${table}`);
    this.name = "SchemaMismatchError";
  }
}

/** カタログに保存している partition spec と、登録しようとしている指定が違う */
export class PartitionSpecMismatchError extends Error {
  constructor(table: string) {
    super(`partition spec does not match the catalog: table=${table}`);
    this.name = "PartitionSpecMismatchError";
  }
}

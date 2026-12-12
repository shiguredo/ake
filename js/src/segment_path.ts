// OPFS に確定済みのセグメントを置くパスを読む。
// src/partition_path.rs の生成規則に合わせ、.tmp やメタデータは扱わない。

/**
 * パーティションのディレクトリ名は `p` である。時間 transform は開始時刻 (先頭に 0 を
 * 付けない 10 進数)、identity transform は `i64_` に続く Int64 の two's complement の
 * 16 桁 16 進数である。ファイル名の連番は最低 6 桁にそろえる。
 */
const SEALED_SEGMENT_PATTERN =
  /^tables\/(?<table>[A-Za-z0-9_-]{1,64})\/p\/(?:(?<start>0|[1-9][0-9]{0,19})|i64_(?<identity>[0-9a-f]{16}))\/(?<first>[0-9]{6,20})(?:-(?<last>[0-9]{6,20}))?\.parquet$/u;

/** パスに入る数値の上限 */
const MAX_U64 = 18_446_744_073_709_551_615n;

/** identity transform の値の 16 進表記の桁数 */
const IDENTITY_DIGITS = 16;

/** セグメントのパスから読み取ったパーティション */
interface SegmentPartition {
  readonly table: string;
  /** 時間 transform のパーティションの開始時刻。identity transform では無い */
  readonly partitionStartMs?: bigint;
  /** identity transform のパーティションの値。時間 transform では無い */
  readonly partitionIdentity?: bigint;
}

/** 確定済みセグメントとして正しい相対パスであれば、そのパーティションを返す */
export function parseSealedSegmentPath(path: string): SegmentPartition | undefined {
  const match = SEALED_SEGMENT_PATTERN.exec(path);
  const groups = match?.groups;
  // 正規表現の $ が末尾の改行の前に一致した場合も拒否する。
  if (match?.[0] !== path || groups === undefined) {
    return;
  }
  const { table, start, identity, first, last } = groups;
  if (table === undefined || first === undefined) {
    return;
  }
  const firstSequence = BigInt(first);
  const lastSequence = last === undefined ? firstSequence : BigInt(last);
  if (
    lastSequence > MAX_U64 ||
    firstSequence.toString().padStart(6, "0") !== first ||
    (last !== undefined &&
      (lastSequence <= firstSequence || lastSequence.toString().padStart(6, "0") !== last))
  ) {
    return;
  }
  if (identity !== undefined) {
    // 16 桁の 16 進数は、そのまま Int64 の two's complement である
    const value = BigInt.asIntN(64, BigInt(`0x${identity}`));
    // 書き出した表現だけを受け付ける。先頭に 0 を付けた別の表現は受け付けない
    if (BigInt.asUintN(64, value).toString(16).padStart(IDENTITY_DIGITS, "0") !== identity) {
      return;
    }
    return { table, partitionIdentity: value };
  }
  if (start === undefined) {
    return;
  }
  return { table, partitionStartMs: BigInt(start) };
}

// OPFS に確定済みのセグメントを置くパスを読む。
// src/partition_path.rs の生成規則に合わせ、.tmp やメタデータは扱わない。

/** パーティションのディレクトリ名は `p` で、開始時刻は先頭に 0 を付けない。ファイル名の連番は最低 6 桁にそろえる */
const SEALED_SEGMENT_PATTERN =
  /^tables\/(?<table>[A-Za-z0-9_-]{1,64})\/p\/(?<start>0|[1-9][0-9]{0,19})\/(?<first>[0-9]{6,20})(?:-(?<last>[0-9]{6,20}))?\.parquet$/u;

/** パスに入る数値の上限 */
const MAX_U64 = 18_446_744_073_709_551_615n;

/** セグメントのパスから読み取ったパーティション */
interface SegmentPartition {
  readonly table: string;
  readonly partitionStartMs: bigint;
}

/** 確定済みセグメントとして正しい相対パスであれば、そのパーティションを返す */
export function parseSealedSegmentPath(path: string): SegmentPartition | undefined {
  const match = SEALED_SEGMENT_PATTERN.exec(path);
  const groups = match?.groups;
  // 正規表現の $ が末尾の改行の前に一致した場合も拒否する。
  if (match?.[0] !== path || groups === undefined) {
    return;
  }
  const { table, start, first, last } = groups;
  if (table === undefined || start === undefined || first === undefined) {
    return;
  }
  const partitionStartMs = BigInt(start);
  const firstSequence = BigInt(first);
  const lastSequence = last === undefined ? firstSequence : BigInt(last);
  if (
    partitionStartMs > MAX_U64 ||
    lastSequence > MAX_U64 ||
    firstSequence.toString().padStart(6, "0") !== first ||
    (last !== undefined &&
      (lastSequence <= firstSequence || lastSequence.toString().padStart(6, "0") !== last))
  ) {
    return;
  }
  return { table, partitionStartMs };
}

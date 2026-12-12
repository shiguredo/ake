// OPFS に確定済みのセグメントを置くパスを読む。
// src/partition_path.rs の生成規則に合わせ、.tmp やメタデータは扱わない。

/** ディレクトリ名は先頭に 0 を付けず、ファイル名の連番は最低 6 桁にそろえる */
const SEALED_SEGMENT_PATTERN =
  /^tables\/(?<table>[A-Za-z0-9_-]{1,64})\/partition_ms=(?<width>[1-9][0-9]{0,19})\/partition_start_ms=(?<start>0|[1-9][0-9]{0,19})\/(?<first>[0-9]{6,20})(?:-(?<last>[0-9]{6,20}))?\.parquet$/u;

/** ディレクトリ名とファイル名に入る数値の上限 */
const MAX_U64 = 18_446_744_073_709_551_615n;

/** セグメントのパスから読み取ったパーティション */
interface SegmentPartition {
  readonly table: string;
  readonly partitionMs: bigint;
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
  const { table, width, start, first, last } = groups;
  if (table === undefined || width === undefined || start === undefined || first === undefined) {
    return;
  }
  const partitionMs = BigInt(width);
  const partitionStartMs = BigInt(start);
  const firstSequence = BigInt(first);
  const lastSequence = last === undefined ? firstSequence : BigInt(last);
  if (
    partitionMs > MAX_U64 ||
    partitionStartMs > MAX_U64 ||
    partitionStartMs % partitionMs !== 0n ||
    lastSequence > MAX_U64 ||
    firstSequence.toString().padStart(6, "0") !== first ||
    (last !== undefined &&
      (lastSequence <= firstSequence || lastSequence.toString().padStart(6, "0") !== last))
  ) {
    return;
  }
  return { table, partitionMs, partitionStartMs };
}

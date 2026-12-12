// OPFS に確定済みのセグメントを置くパスを読む。
// src/partition_path.rs の生成規則に合わせ、.tmp やメタデータは扱わない。

import { decodeBase64Url } from "./base64url.ts";

/**
 * パーティションのディレクトリ名の表現。
 *
 * 時間 transform は開始時刻 (先頭に 0 を付けない 10 進数)、Int64 の identity transform は
 * `i64_` に続く Int64 の two's complement の 16 桁 16 進数、String の identity transform は
 * `s_` に続く UTF-8 の URL-safe base64 (パディングなし)、bucket transform は `bucket_` に
 * 続く 10 進数、truncate transform は `trunc_` に続く 16 桁 16 進数、void transform は
 * `void`、値 transform のソースが NULL である行は `null` である。
 *
 * 複数フィールドの spec では、各フィールドのコンポーネントを `.` で結合する。時間
 * transform のコンポーネントには、複合キーでは `t` の接頭辞を付ける (`t3600000.s_YWJj`)。
 * ファイル名の連番は最低 6 桁にそろえる。
 */
const SEALED_SEGMENT_PATTERN =
  /^tables\/(?<table>[A-Za-z0-9_-]{1,64})\/p\/(?<partition>[^/]+)\/(?<first>[0-9]{6,20})(?:-(?<last>[0-9]{6,20}))?\.parquet$/u;

/** コンポーネント 1 つの表現。複合キーのコンポーネントは、この形のどれかである */
const COMPONENT_PATTERN =
  /^(?:t(?:0|[1-9][0-9]{0,19})|i64_[0-9a-f]{16}|s_[A-Za-z0-9_-]*|bucket_(?:0|[1-9][0-9]{0,9})|trunc_[0-9a-f]{16}|void|null)$/u;

/** 単一フィールドの、各コンポーネントの表現 */
const TIME_COMPONENT_PATTERN = /^(?:0|[1-9][0-9]{0,19})$/u;
const IDENTITY_COMPONENT_PATTERN = /^i64_[0-9a-f]{16}$/u;
const STRING_IDENTITY_COMPONENT_PATTERN = /^s_[A-Za-z0-9_-]*$/u;
const TRUNCATED_COMPONENT_PATTERN = /^trunc_[0-9a-f]{16}$/u;
const BUCKET_COMPONENT_PATTERN = /^bucket_(?:0|[1-9][0-9]{0,9})$/u;

/** パスのコンポーネントの区切り */
const COMPONENT_SEPARATOR = ".";

/** パスに入る数値の上限 */
const MAX_U64 = 18_446_744_073_709_551_615n;

/** bucket の値の上限 */
const MAX_U32 = 4_294_967_295n;

/** identity / truncate transform の値の 16 進表記の桁数 */
const IDENTITY_DIGITS = 16;

/** パーティションのフィールドの最大の数。Rust 側の `MAX_PARTITION_FIELDS` と同じ値である */
const MAX_PARTITION_FIELDS = 32;

/** セグメントのパスから読み取ったパーティション */
interface SegmentPartition {
  readonly table: string;
  /** 時間 transform のパーティションの開始時刻。時間 transform では無い */
  readonly partitionStartMs?: bigint;
  /** Int64 の identity transform のパーティションの値。identity transform では無い */
  readonly partitionIdentity?: bigint;
  /** String の identity transform のパーティションの値。String の identity transform では無い */
  readonly partitionStringIdentity?: string;
  /** bucket transform のパーティションの値。bucket transform では無い */
  readonly partitionBucket?: number;
  /** truncate transform のパーティションの値。truncate transform では無い */
  readonly partitionTruncated?: bigint;
  /** void transform のパーティションかどうか */
  readonly partitionVoid?: boolean;
  /** 値 transform のソースが NULL である行のパーティションかどうか */
  readonly partitionNull?: boolean;
}

/** 確定済みセグメントとして正しい相対パスであれば、そのパーティションを返す */
export function parseSealedSegmentPath(path: string): SegmentPartition | undefined {
  const match = SEALED_SEGMENT_PATTERN.exec(path);
  const groups = match?.groups;
  // 正規表現の $ が末尾の改行の前に一致した場合も拒否する。
  if (match?.[0] !== path || groups === undefined) {
    return;
  }
  const { table, partition, first, last } = groups;
  if (table === undefined || partition === undefined || first === undefined) {
    return;
  }
  const sequences = parseSequenceRange(first, last);
  if (sequences === undefined) {
    return;
  }
  return parsePartitionName(table, partition);
}

/** セグメントのファイル名の連番の範囲を解釈する */
function parseSequenceRange(
  first: string,
  last: string | undefined,
): { readonly first: bigint; readonly last: bigint } | undefined {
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
  return { first: firstSequence, last: lastSequence };
}

/**
 * パーティションのディレクトリ名を解釈する
 *
 * `.` を含む名前は複合キーであり、各コンポーネントは型付きの表現でなければならない。
 * `.` を含まない名前は単一フィールドのキーであり、時間 transform のコンポーネントには
 * 接頭辞を付けない。書き出した表現と一致しない名前は受け付けない。
 */
function parsePartitionName(table: string, name: string): SegmentPartition | undefined {
  if (name.includes(COMPONENT_SEPARATOR)) {
    const components = name.split(COMPONENT_SEPARATOR);
    if (
      components.length > MAX_PARTITION_FIELDS ||
      components.some((component) => !COMPONENT_PATTERN.test(component))
    ) {
      return;
    }
    // 複合キーは開始時刻を持たない。リテンションとカタログの期限の判定では、値 transform の
    // パーティションと同じく、時刻では扱わない
    return { table };
  }
  if (name === "void") {
    return { table, partitionVoid: true };
  }
  if (name === "null") {
    return { table, partitionNull: true };
  }
  const identity = IDENTITY_COMPONENT_PATTERN.test(name) ? name.slice("i64_".length) : undefined;
  if (identity !== undefined) {
    // 16 桁の 16 進数は、そのまま Int64 の two's complement である
    const value = BigInt.asIntN(64, BigInt(`0x${identity}`));
    // 書き出した表現だけを受け付ける。先頭に 0 を付けた別の表現は受け付けない
    if (BigInt.asUintN(64, value).toString(16).padStart(IDENTITY_DIGITS, "0") !== identity) {
      return;
    }
    return { table, partitionIdentity: value };
  }
  if (STRING_IDENTITY_COMPONENT_PATTERN.test(name)) {
    // URL-safe base64 を厳密に復号する。復号できない場合は確定済みのセグメントではない
    const value = decodeBase64Url(name.slice("s_".length));
    if (value === undefined) {
      return;
    }
    return { table, partitionStringIdentity: value };
  }
  if (TRUNCATED_COMPONENT_PATTERN.test(name)) {
    const truncated = name.slice("trunc_".length);
    const value = BigInt.asIntN(64, BigInt(`0x${truncated}`));
    // 書き出した表現だけを受け付ける
    if (BigInt.asUintN(64, value).toString(16).padStart(IDENTITY_DIGITS, "0") !== truncated) {
      return;
    }
    return { table, partitionTruncated: value };
  }
  if (BUCKET_COMPONENT_PATTERN.test(name)) {
    const bucket = name.slice("bucket_".length);
    const value = BigInt(bucket);
    if (value > MAX_U32) {
      return;
    }
    return { table, partitionBucket: Number(value) };
  }
  if (!TIME_COMPONENT_PATTERN.test(name)) {
    return;
  }
  return { table, partitionStartMs: BigInt(name) };
}

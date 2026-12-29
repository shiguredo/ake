// OPFS に確定済みのセグメントを置くパスを読む。
// ake/src/partition_path.rs の生成規則に合わせ、.tmp やメタデータは扱わない。

import { decodeBase64Url } from "./base64url.ts";

/**
 * パーティションのディレクトリ名の表現。
 *
 * 時間 transform は開始時刻 (先頭に 0 を付けない 10 進数)、Int64 の identity transform は
 * `i64_` に続く Int64 の two's complement の 16 桁 16 進数、String の identity transform は
 * `s_` に続く UTF-8 の URL-safe base64 (パディングなし)、bucket transform は `bucket_` に
 * 続く 10 進数である。identity と bucket のソースが NULL なら `null`、void transform は
 * ソースが NULL かどうかにかかわらず `void` である。
 *
 * 複数フィールドの spec では、各フィールドのコンポーネントを `.` で結合する。時間
 * transform のコンポーネントには、複合キーでは `t` の接頭辞を付ける (`t3600000.s_YWJj`)。
 * ファイル名の連番は最低 6 桁にそろえる。
 *
 * partition spec を変えたテーブルでは、spec 1 以降のディレクトリ名の先頭に `v<specId>_` が
 * 付く (`v1_t3600000.s_YWJj`)。spec 0 は既存の保存パスとの互換性のために付けない。
 *
 * 書き直した出力は、連番の範囲に続けて置き換え元の連番の範囲を
 * `-r<置き換え元の最初>-<置き換え元の最後>` の形で記録する。置き換え元の連番は
 * 6 桁にそろえず、単一の入力の場合も範囲で記録する。
 */
const SEALED_SEGMENT_PATTERN =
  /^tables\/(?<table>[A-Za-z0-9_-]{1,64})\/p\/(?<partition>[^/]+)\/(?<first>[0-9]{6,20})(?:-(?<last>[0-9]{6,20}))?(?:-r(?<replaced>[0-9r-]+))?\.parquet$/u;

/** 開始時刻と置き換え元の連番は、先頭に 0 を付けない */
const CANONICAL_NUMBER_PATTERN = /^(?:0|[1-9][0-9]{0,19})$/u;
const IDENTITY_COMPONENT_PATTERN = /^i64_[0-9a-f]{16}$/u;
const STRING_IDENTITY_COMPONENT_PATTERN = /^s_[A-Za-z0-9_-]*$/u;
const BUCKET_COMPONENT_PATTERN = /^bucket_(?:0|[1-9][0-9]{0,9})$/u;

/** パスのコンポーネントの区切り */
const COMPONENT_SEPARATOR = ".";

/** パスに入る数値の上限 */
const MAX_U64 = 18_446_744_073_709_551_615n;

/** bucket の値の上限 */
const MAX_U32 = 4_294_967_295n;

/** パーティションのフィールドの最大の数。Rust 側の `MAX_PARTITION_FIELDS` と同じ値である */
const MAX_PARTITION_FIELDS = 32;

/** パス構文の解析結果を保持する上限。記録や spec との照合はここでは共有しない */
const PARSED_PATH_CACHE_LIMIT = 8192;

/** パス文字列から、構文だけを解析した結果への対応。挿入順を古い順として追い出す */
const parsedPathCache = new Map<string, SegmentPartition>();

/** パーティションのディレクトリ名に付く、spec ID の接頭辞の表現 */
const SPEC_ID_PREFIX_PATTERN = /^v(?<specId>0|[1-9][0-9]{0,9})_(?<name>.+)$/u;

/** セグメントのパスから読み取ったパーティションの共通部分 */
interface SegmentPartitionBase {
  readonly table: string;
  /**
   * パーティションが使う partition spec の ID
   *
   * spec 0 のパーティションは、既存のパスの形を変えないため省略する。spec 1 以降だけが
   * `v<specId>_` の接頭辞を持ち、その ID がここに入る。
   */
  readonly specId?: number;
}

/** 単一の値だけを持つパーティションの、値以外の欄 */
interface NoPartitionValue {
  readonly partitionStartMs?: never;
  readonly partitionIdentity?: never;
  readonly partitionStringIdentity?: never;
  readonly partitionBucket?: never;
  readonly partitionVoid?: never;
  readonly partitionNull?: never;
}

/** パーティションキーの 1 フィールド。変換結果に対応する値だけを持つ */
export type PartitionComponent =
  | {
      readonly partitionStartMs: bigint;
      readonly partitionIdentity?: never;
      readonly partitionStringIdentity?: never;
      readonly partitionBucket?: never;
      readonly partitionVoid?: never;
      readonly partitionNull?: never;
    }
  | {
      readonly partitionStartMs?: never;
      readonly partitionIdentity: bigint;
      readonly partitionStringIdentity?: never;
      readonly partitionBucket?: never;
      readonly partitionVoid?: never;
      readonly partitionNull?: never;
    }
  | {
      readonly partitionStartMs?: never;
      readonly partitionIdentity?: never;
      readonly partitionStringIdentity: string;
      readonly partitionBucket?: never;
      readonly partitionVoid?: never;
      readonly partitionNull?: never;
    }
  | {
      readonly partitionStartMs?: never;
      readonly partitionIdentity?: never;
      readonly partitionStringIdentity?: never;
      readonly partitionBucket: number;
      readonly partitionVoid?: never;
      readonly partitionNull?: never;
    }
  | {
      readonly partitionStartMs?: never;
      readonly partitionIdentity?: never;
      readonly partitionStringIdentity?: never;
      readonly partitionBucket?: never;
      readonly partitionVoid: true;
      readonly partitionNull?: never;
    }
  | {
      readonly partitionStartMs?: never;
      readonly partitionIdentity?: never;
      readonly partitionStringIdentity?: never;
      readonly partitionBucket?: never;
      readonly partitionVoid?: never;
      readonly partitionNull: true;
    };

/** 単一キーのパーティション。複合キーの欄は持たない */
type SingleSegmentPartition = SegmentPartitionBase &
  PartitionComponent & {
    readonly components?: never;
  };

/** 複合キーのパーティション。単一キーの値は持たない */
type CompositeSegmentPartition = SegmentPartitionBase &
  NoPartitionValue & {
    /** 複合キーの型付きコンポーネント。書き込み時の spec と同じ順序で並ぶ */
    readonly components: readonly PartitionComponent[];
  };

/** セグメントのパスから読み取ったパーティション */
export type SegmentPartition = SingleSegmentPartition | CompositeSegmentPartition;

/** 確定済みセグメントとして正しい相対パスであれば、そのパーティションを返す */
export function parseSealedSegmentPath(path: string): SegmentPartition | undefined {
  const cached = parsedPathCache.get(path);
  if (cached !== undefined) {
    return cached;
  }
  const parsed = parseSealedSegmentPathUncached(path);
  if (parsed === undefined) {
    return;
  }
  if (parsedPathCache.size >= PARSED_PATH_CACHE_LIMIT) {
    const oldest = parsedPathCache.keys().next().value;
    if (oldest !== undefined) {
      parsedPathCache.delete(oldest);
    }
  }
  parsedPathCache.set(path, parsed);
  return parsed;
}

/** パス構文を解析する。結果は呼び出し側でキャッシュする */
function parseSealedSegmentPathUncached(path: string): SegmentPartition | undefined {
  const match = SEALED_SEGMENT_PATTERN.exec(path);
  const groups = match?.groups;
  // 正規表現の $ が末尾の改行の前に一致した場合も拒否する。
  if (match?.[0] !== path || groups === undefined) {
    return;
  }
  const { table, partition, first, last, replaced } = groups;
  if (table === undefined || partition === undefined || first === undefined) {
    return;
  }
  if (parseSequenceRange(first, last) === undefined) {
    return;
  }
  if (replaced !== undefined) {
    for (const range of replaced.split("-r")) {
      const parts = range.split("-");
      const start = parseCanonicalNumber(parts[0]);
      const end = parseCanonicalNumber(parts[1]);
      if (parts.length !== 2 || start === undefined || end === undefined || start > end) {
        return;
      }
    }
  }
  return parsePartitionName(table, partition);
}

/** 書き出した表現と一致する符号なし 64 bit 整数を返す */
function parseCanonicalNumber(text: string | undefined): bigint | undefined {
  if (text === undefined || !CANONICAL_NUMBER_PATTERN.test(text)) {
    return;
  }
  const value = BigInt(text);
  return value <= MAX_U64 ? value : undefined;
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
  // spec 1 以降は `v<specId>_` の接頭辞が付く。spec 0 は接頭辞を付けない
  let specId = 0;
  let remainder = name;
  const prefix = SPEC_ID_PREFIX_PATTERN.exec(name)?.groups;
  if (prefix?.["name"] !== undefined && prefix["specId"] !== undefined) {
    const parsed = Number(prefix["specId"]);
    // spec 0 は接頭辞を付けないため、`v0_` は書き出した名前ではない
    if (!Number.isSafeInteger(parsed) || parsed === 0 || parsed > 4_294_967_295) {
      return;
    }
    specId = parsed;
    remainder = prefix["name"];
  }
  // spec 0 のパーティションは識別子を持たない。spec 1 以降だけ specId を返す
  const base = specId === 0 ? { table } : { table, specId };
  if (!remainder.includes(COMPONENT_SEPARATOR)) {
    const component = parsePartitionComponent(remainder, false);
    return component === undefined ? undefined : { ...base, ...component };
  }
  const parts = remainder.split(COMPONENT_SEPARATOR);
  if (parts.length > MAX_PARTITION_FIELDS) {
    return;
  }
  const components: PartitionComponent[] = [];
  for (const part of parts) {
    const component = parsePartitionComponent(part, true);
    if (component === undefined) {
      return;
    }
    components.push(component);
  }
  // 時刻が複数あっても、パスだけではどれが取り込み用かを決めない。
  return { ...base, components };
}

/** 時刻の接頭辞以外は単一キーと複合キーで同じ規則を使う */
function parsePartitionComponent(text: string, composite: boolean): PartitionComponent | undefined {
  if (text === "void") {
    return { partitionVoid: true };
  }
  if (text === "null") {
    return { partitionNull: true };
  }
  if (IDENTITY_COMPONENT_PATTERN.test(text)) {
    // 小文字 16 桁の 16 進数は、そのまま Int64 の 2 の補数表現である。
    const identity = text.slice("i64_".length);
    return { partitionIdentity: BigInt.asIntN(64, BigInt(`0x${identity}`)) };
  }
  if (STRING_IDENTITY_COMPONENT_PATTERN.test(text)) {
    // URL-safe base64 を厳密に復号する。復号できない場合は確定済みのセグメントではない
    const value = decodeBase64Url(text.slice("s_".length));
    return value === undefined ? undefined : { partitionStringIdentity: value };
  }
  if (BUCKET_COMPONENT_PATTERN.test(text)) {
    const value = BigInt(text.slice("bucket_".length));
    return value > MAX_U32 ? undefined : { partitionBucket: Number(value) };
  }
  if (composite && !text.startsWith("t")) {
    return;
  }
  const startMs = parseCanonicalNumber(composite ? text.slice(1) : text);
  return startMs === undefined ? undefined : { partitionStartMs: startMs };
}

/**
 * パーティションのディレクトリ名として正しいかどうかを返す
 *
 * spec ID の接頭辞を含めて確かめる。空のパーティションのディレクトリを削除してよいかの
 * 判定に使う。
 */
export function isPartitionDirectoryName(name: string): boolean {
  return parsePartitionName("t", name) !== undefined;
}

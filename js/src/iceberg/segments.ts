// セグメントの対応関係を判定する。
//
// エンジンは、同じテーブルの同じパーティションのセグメントを連番の昇順に連結して
// 1 つの出力にする。そのため、出力の連番の範囲に入力が含まれるかどうかで、
// どの入力がどの出力に対応するかが決まる。

import type { SegmentInfo } from "../store.ts";

/** 2 つのセグメントが同じテーブルの同じパーティションにあるかを返す */
export function isSamePartition(left: SegmentInfo, right: SegmentInfo): boolean {
  return (
    left.table === right.table &&
    left.partitionMs === right.partitionMs &&
    left.partitionStartMs === right.partitionStartMs &&
    left.partitionIdentity === right.partitionIdentity &&
    left.partitionStringIdentity === right.partitionStringIdentity &&
    left.partitionBucket === right.partitionBucket &&
    left.partitionTruncated === right.partitionTruncated &&
    left.partitionVoid === right.partitionVoid &&
    left.partitionNull === right.partitionNull
  );
}

/**
 * `input` が `output` にまとめられた入力かを返す
 *
 * 出力の連番の範囲が、入力の連番の範囲を含むかどうかで判定する。
 */
export function isInputOf(output: SegmentInfo, input: SegmentInfo): boolean {
  return (
    isSamePartition(output, input) &&
    input.sequence >= output.sequence &&
    input.lastSequence <= output.lastSequence
  );
}

/**
 * 同じパーティションにあるかを返す（テーブルを見ない版）
 *
 * 連番はテーブルとパーティションの組で数えるため、通常は [`isSamePartition`] を使う。
 */
export function hasSamePartitionRange(left: SegmentInfo, right: SegmentInfo): boolean {
  return (
    left.partitionMs === right.partitionMs &&
    left.partitionStartMs === right.partitionStartMs &&
    left.partitionIdentity === right.partitionIdentity &&
    left.partitionStringIdentity === right.partitionStringIdentity &&
    left.partitionBucket === right.partitionBucket &&
    left.partitionTruncated === right.partitionTruncated &&
    left.partitionVoid === right.partitionVoid &&
    left.partitionNull === right.partitionNull
  );
}

/**
 * 2 つのセグメントの連番の範囲が、どちらか一方を含むかを返す
 *
 * 過去に落ちた書き換えの出力を、現在のカタログのセグメントと重なるものとして
 * 見つけるときに使う。連番はテーブルとパーティションの組で数えるため、
 * パーティションを比べないと別のパーティションのセグメントを誤認する。
 */
export function rangesOverlap(left: SegmentInfo, right: SegmentInfo): boolean {
  return (
    isSamePartition(left, right) &&
    left.sequence <= right.lastSequence &&
    right.sequence <= left.lastSequence
  );
}

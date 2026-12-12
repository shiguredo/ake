// Puffin ファイルに Iceberg v3 の削除ベクターを書き出す。
//
// バイト列の生成は Rust に任せ、Footer の JSON だけを JavaScript で読む。Footer には
// データファイルごとの Blob のオフセットと長さが入っており、削除 manifest に必要である。

import { callInitializedWasm } from "../wasm.ts";
import { buildDeletionVectors } from "../wasm/ake_wasm.js";
import { ensurePackagedWasm } from "../wasm_loader.ts";

/** Puffin に書く削除ベクター 1 つ分の入力 */
export interface DeletionVectorInput {
  /** 削除ベクターが参照するデータファイルの、Iceberg の location */
  readonly referencedDataFile: string;
  /** データファイル内の、削除する行の位置。0 始まり */
  readonly positions: readonly bigint[];
}

/** Puffin の Blob 1 つ分の情報 */
export interface PuffinBlobInfo {
  /** Blob の種類 */
  readonly type: string;
  /** Puffin ファイル内での開始オフセット */
  readonly offset: number;
  /** Puffin ファイル内での長さ */
  readonly length: number;
  /** 参照するデータファイル */
  readonly referencedDataFile: string;
  /** 削除する行数 */
  readonly cardinality: number;
}

/** 生成した Puffin ファイル */
export interface PuffinFile {
  /** Puffin のバイト列 */
  readonly bytes: Uint8Array;
  /** Blob の情報 */
  readonly blobs: readonly PuffinBlobInfo[];
}

/** UTF-8 の JSON から、必須の文字列を取り出す */
function memberString(value: unknown, key: string): string {
  if (typeof value !== "object" || value === null) {
    throw new Error("Puffin footer is not an object");
  }
  const member: unknown = Reflect.get(value, key);
  if (typeof member !== "string") {
    throw new TypeError(`Puffin footer member is not a string: key=${key}`);
  }
  return member;
}

/** UTF-8 の JSON から、必須の数値を取り出す */
function memberNumber(value: unknown, key: string): number {
  if (typeof value !== "object" || value === null) {
    throw new Error("Puffin footer is not an object");
  }
  const member: unknown = Reflect.get(value, key);
  if (typeof member !== "number" || !Number.isSafeInteger(member) || member < 0) {
    throw new Error(`Puffin footer member is not a non-negative safe integer: key=${key}`);
  }
  return member;
}

/** Puffin の Footer から Blob の情報を読む */
function blobsOf(bytes: Uint8Array): PuffinBlobInfo[] {
  if (bytes.byteLength < 16) {
    throw new Error("Puffin file is too short");
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const payloadSize = view.getUint32(bytes.byteLength - 12, true);
  const payloadStart = bytes.byteLength - 12 - payloadSize;
  if (payloadStart < 4) {
    throw new Error("Puffin footer payload is out of range");
  }
  const payload = new TextDecoder().decode(
    bytes.subarray(payloadStart, payloadStart + payloadSize),
  );
  const parsed: unknown = JSON.parse(payload);
  if (typeof parsed !== "object" || parsed === null) {
    throw new Error("Puffin footer is not an object");
  }
  const blobs: unknown = Reflect.get(parsed, "blobs");
  if (!Array.isArray(blobs)) {
    throw new TypeError("Puffin footer has no blobs");
  }
  return blobs.map((blob: unknown) => {
    const type = memberString(blob, "type");
    const offset = memberNumber(blob, "offset");
    const length = memberNumber(blob, "length");
    const properties: unknown =
      typeof blob === "object" && blob !== null ? Reflect.get(blob, "properties") : undefined;
    const referencedDataFile = memberString(properties, "referenced-data-file");
    const cardinality = Number(memberString(properties, "cardinality"));
    if (!Number.isSafeInteger(cardinality) || cardinality < 0) {
      throw new Error("Puffin blob cardinality is not a non-negative safe integer");
    }
    return { type, offset, length, referencedDataFile, cardinality };
  });
}

/** 削除ベクターを 1 つの Puffin ファイルにまとめる */
export async function buildPuffinDeletionVectors(
  vectors: readonly DeletionVectorInput[],
): Promise<PuffinFile> {
  if (vectors.length === 0) {
    throw new Error("deletion vectors must not be empty");
  }
  await ensurePackagedWasm();
  const request = vectors.map((vector) => ({
    referencedDataFile: vector.referencedDataFile,
    positions: vector.positions.map((position) => position.toString()),
  }));
  const bytes = callInitializedWasm(() => buildDeletionVectors(JSON.stringify(request)));
  const blobs = blobsOf(bytes);
  if (blobs.some((blob) => blob.type !== "deletion-vector-v1")) {
    throw new Error("Puffin file has an unexpected blob type");
  }
  return { bytes, blobs };
}

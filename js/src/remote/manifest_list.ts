// Iceberg の manifest list を読み、リモートの既存 manifest を引き継ぐ情報を作る。
//
// リモートへ追記するときは、現在のスナップショットが参照する manifest を
// そのまま次のスナップショットへ引き継ぐ。manifest list は Avro の Object
// Container File であり、ここでは Iceberg v3 の manifest list を読むために
// 必要な範囲の Avro デコーダを持つ。
//
// 根拠: Apache Avro Specification 1.12.0 の "Object Container Files" 節と
// "Binary Encoding" 節、Apache Iceberg Table Spec の "Manifest Lists" 節。
// 仕様は将来変更される可能性がある。

// oxlint-disable unicorn/no-null -- Avro の null 値を表現するため

/** リモートの manifest list 1 エントリー分の情報 */
export interface RemoteManifestListEntry {
  readonly content: number;
  readonly partitionSpecId: number;
  readonly manifestPath: string;
  readonly manifestLength: string;
  readonly sequenceNumber: string;
  readonly addedSnapshotId: string;
  readonly addedDataFiles: number;
  readonly existingDataFiles: number;
  readonly deletedDataFiles: number;
  readonly addedRows: string;
  readonly existingRows: string;
  readonly deletedRows: string;
  readonly minSequenceNumber: string;
  readonly firstRowId?: string;
  readonly partitionSummaries: readonly RemotePartitionSummary[];
}

/** manifest list に書かれた、partition field 1 つ分の要約 */
export interface RemotePartitionSummary {
  readonly containsNull: boolean;
  readonly kind?: PartitionSummaryKind;
  readonly minimum?: string;
  readonly maximum?: string;
}

/** partition field の値の型 */
export type PartitionSummaryKind = "int" | "long" | "string" | "void";

/** manifest list を読むときの指定 */
export interface ReadManifestListOptions {
  /**
   * partition spec の各フィールドの値の型
   *
   * 省略した場合は partitions の要約を読まず、空の配列にする。要約を次の版へ
   * 引き継ぐときは、現在の partition spec の順に型を指定する
   */
  readonly partitionKinds?: readonly PartitionSummaryKind[];
}

/** Avro スキーマのフィールド */
interface AvroField {
  readonly name: string;
  readonly type: AvroSchema;
}

/** Avro スキーマ */
type AvroSchema =
  | string
  | readonly AvroSchema[]
  | {
      readonly kind: "record";
      readonly name: string | undefined;
      readonly fields: readonly AvroField[];
    }
  | { readonly kind: "array"; readonly items: AvroSchema }
  | { readonly kind: "map"; readonly values: AvroSchema }
  | {
      readonly kind: "enum";
      readonly name: string | undefined;
      readonly symbols: readonly string[];
    }
  | { readonly kind: "fixed"; readonly name: string | undefined; readonly size: number }
  | { readonly kind: "primitive"; readonly name: string };

/** オブジェクトかどうかを返す */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Avro の文字列を UTF-8 として読むデコーダ
 *
 * Avro の string は任意の文字列を運ぶ。既定の `ignoreBOM: false` は先頭の U+FEFF を
 * 除去して値を壊すため、`ignoreBOM: true` で U+FEFF を値の一部として保持する。
 */
const AVRO_STRING_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });

/**
 * 文字列パーティションの境界を UTF-8 として読むデコーダ
 *
 * 境界の文字列でも先頭の U+FEFF を値の一部として保持する。UTF-8 として読めない
 * 境界は、値として扱えないため拒否する。
 */
const PARTITION_STRING_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** 配列かどうかを返す */
function isArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

/** JSON の値を Avro スキーマにする */
function parseAvroSchema(value: unknown): AvroSchema {
  if (typeof value === "string") {
    return value;
  }
  if (isArray(value)) {
    return value.map((item) => parseAvroSchema(item));
  }
  if (!isRecord(value)) {
    throw new Error("invalid avro schema: expected an object");
  }
  const { type, name } = value;
  if (isArray(type)) {
    return parseAvroSchema(type);
  }
  if (typeof type !== "string") {
    throw new TypeError(`invalid avro schema: type=${JSON.stringify(type)}`);
  }
  const optionalName = typeof name === "string" ? name : undefined;
  switch (type) {
    case "record": {
      const { fields } = value;
      if (!isArray(fields)) {
        throw new Error("invalid avro record schema: fields must be an array");
      }
      return {
        kind: "record",
        name: optionalName,
        fields: fields.map((field) => {
          if (!isRecord(field)) {
            throw new Error("invalid avro record field schema");
          }
          const { name: fieldName, type: fieldType } = field;
          if (typeof fieldName !== "string") {
            throw new TypeError("invalid avro record field name");
          }
          return { name: fieldName, type: parseAvroSchema(fieldType) };
        }),
      };
    }
    case "array": {
      const { items } = value;
      return { kind: "array", items: parseAvroSchema(items) };
    }
    case "map": {
      const { values } = value;
      return { kind: "map", values: parseAvroSchema(values) };
    }
    case "enum": {
      const { symbols } = value;
      if (!isArray(symbols) || symbols.some((symbol) => typeof symbol !== "string")) {
        throw new Error("invalid avro enum schema: symbols must be strings");
      }
      return {
        kind: "enum",
        name: optionalName,
        symbols: symbols.filter((symbol): symbol is string => typeof symbol === "string"),
      };
    }
    case "fixed": {
      const { size } = value;
      if (typeof size !== "number" || !Number.isSafeInteger(size) || size < 0) {
        throw new Error("invalid avro fixed schema: size must be a non-negative integer");
      }
      return { kind: "fixed", name: optionalName, size };
    }
    default: {
      return { kind: "primitive", name: type };
    }
  }
}

/** 名前付きの Avro 型を、スキーマから集める */
function registerNamedSchemas(schema: AvroSchema, registry: Map<string, AvroSchema>): void {
  if (typeof schema === "string") {
    return;
  }
  if (isArray(schema)) {
    for (const branch of schema) {
      registerNamedSchemas(branch, registry);
    }
    return;
  }
  if (
    (schema.kind === "record" || schema.kind === "enum" || schema.kind === "fixed") &&
    schema.name !== undefined
  ) {
    registry.set(schema.name, schema);
  }
  switch (schema.kind) {
    case "record": {
      for (const field of schema.fields) {
        registerNamedSchemas(field.type, registry);
      }
      break;
    }
    case "array": {
      registerNamedSchemas(schema.items, registry);
      break;
    }
    case "map": {
      registerNamedSchemas(schema.values, registry);
      break;
    }
    case "enum":
    case "fixed":
    case "primitive": {
      break;
    }
    default: {
      break;
    }
  }
}

/** Avro のバイナリ表現を読むカーソル */
class AvroCursor {
  readonly #bytes: Uint8Array;
  #offset = 0;
  readonly #view: DataView;

  constructor(bytes: Uint8Array) {
    this.#bytes = bytes;
    this.#view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  /** 残りのバイト数 */
  get remaining(): number {
    return this.#bytes.byteLength - this.#offset;
  }

  /** 指定した長さのバイト列を読む */
  bytes(length: number): Uint8Array {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
      throw new Error(`invalid avro bytes length: length=${String(length)}`);
    }
    const value = this.#bytes.subarray(this.#offset, this.#offset + length);
    this.#offset += length;
    return value;
  }

  /** 符号付きの long を読む */
  long(): bigint {
    let result = 0n;
    let shift = 0n;
    while (true) {
      if (this.#offset >= this.#bytes.byteLength) {
        throw new Error("unexpected end of avro input");
      }
      const byte = this.#bytes[this.#offset] ?? 0;
      this.#offset += 1;
      result |= BigInt(byte & 127) << shift;
      if ((byte & 128) === 0) {
        break;
      }
      shift += 7n;
      if (shift > 63n) {
        throw new Error("avro long is too large");
      }
    }
    return (result >> 1n) ^ -(result & 1n);
  }

  /** 符号付きの int を読む */
  int(): number {
    const value = Number(this.long());
    if (!Number.isSafeInteger(value)) {
      throw new TypeError("avro int is out of range");
    }
    return value;
  }

  /** 長さ付きのバイト列を読む */
  sized(): Uint8Array {
    const length = this.long();
    if (length < 0n || length > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error(`invalid avro length: length=${String(length)}`);
    }
    return this.bytes(Number(length));
  }

  /** 文字列を読む */
  string(): string {
    return AVRO_STRING_DECODER.decode(this.sized());
  }

  /** 32 bit の浮動小数点数を読む */
  float(): number {
    if (this.remaining < 4) {
      throw new Error("unexpected end of avro float");
    }
    const value = this.#view.getFloat32(this.#offset, true);
    this.#offset += 4;
    return value;
  }

  /** 64 bit の浮動小数点数を読む */
  double(): number {
    if (this.remaining < 8) {
      throw new Error("unexpected end of avro double");
    }
    const value = this.#view.getFloat64(this.#offset, true);
    this.#offset += 8;
    return value;
  }
}

/** Avro の値を読む */
function decodeAvroValue(
  cursor: AvroCursor,
  schema: AvroSchema,
  named: ReadonlyMap<string, AvroSchema>,
): unknown {
  if (typeof schema === "string") {
    switch (schema) {
      case "null": {
        return null;
      }
      case "boolean": {
        return cursor.long() !== 0n;
      }
      case "int": {
        return cursor.int();
      }
      case "long": {
        return cursor.long();
      }
      case "float": {
        return cursor.float();
      }
      case "double": {
        return cursor.double();
      }
      case "bytes": {
        return cursor.sized();
      }
      case "string": {
        return cursor.string();
      }
      default: {
        const referenced = named.get(schema);
        if (referenced === undefined) {
          throw new Error(`unknown avro type: type=${schema}`);
        }
        return decodeAvroValue(cursor, referenced, named);
      }
    }
  }
  if (isArray(schema)) {
    const index = cursor.long();
    if (index < 0n || index >= BigInt(schema.length)) {
      throw new Error(`invalid avro union index: index=${String(index)}`);
    }
    const branch = schema[Number(index)];
    if (branch === undefined) {
      throw new Error(`invalid avro union index: index=${String(index)}`);
    }
    return decodeAvroValue(cursor, branch, named);
  }
  switch (schema.kind) {
    case "record": {
      const record: Record<string, unknown> = {};
      for (const field of schema.fields) {
        record[field.name] = decodeAvroValue(cursor, field.type, named);
      }
      return record;
    }
    case "array": {
      const values: unknown[] = [];
      decodeArray(cursor, () => {
        values.push(decodeAvroValue(cursor, schema.items, named));
      });
      return values;
    }
    case "map": {
      const values: Record<string, unknown> = {};
      decodeArray(cursor, () => {
        const key = cursor.string();
        values[key] = decodeAvroValue(cursor, schema.values, named);
      });
      return values;
    }
    case "enum": {
      const index = cursor.int();
      const symbol = schema.symbols[index];
      if (symbol === undefined) {
        throw new Error(`invalid avro enum index: index=${index}`);
      }
      return symbol;
    }
    case "fixed": {
      return cursor.bytes(schema.size);
    }
    case "primitive": {
      return decodeAvroValue(cursor, schema.name, named);
    }
  }
}

/** Avro の配列または map のブロックを読む */
function decodeArray(cursor: AvroCursor, readItem: (index: number) => void): void {
  while (true) {
    let count = cursor.long();
    if (count === 0n) {
      return;
    }
    if (count < 0n) {
      count = -count;
      cursor.long();
    }
    for (let index = 0n; index < count; index += 1n) {
      readItem(Number(index));
    }
  }
}

/** ヘッダーの map を読む */
function readMetadata(cursor: AvroCursor): Map<string, Uint8Array> {
  const metadata = new Map<string, Uint8Array>();
  while (true) {
    let count = cursor.long();
    if (count === 0n) {
      return metadata;
    }
    if (count < 0n) {
      count = -count;
      cursor.long();
    }
    for (let index = 0n; index < count; index += 1n) {
      const key = cursor.string();
      metadata.set(key, cursor.sized());
    }
  }
}

/** OCF のヘッダーを読む */
function readContainerHeader(cursor: AvroCursor): {
  readonly schema: AvroSchema;
  readonly sync: Uint8Array;
  readonly codec: string;
} {
  const magic = cursor.bytes(4);
  if (magic[0] !== 79 || magic[1] !== 98 || magic[2] !== 106 || magic[3] !== 1) {
    throw new Error("invalid avro object container file magic");
  }
  const metadata = readMetadata(cursor);
  const schemaBytes = metadata.get("avro.schema");
  if (schemaBytes === undefined) {
    throw new Error("avro object container file has no avro.schema");
  }
  const codecBytes = metadata.get("avro.codec");
  const codec = codecBytes === undefined ? "null" : new TextDecoder().decode(codecBytes);
  if (codec !== "null" && codec !== "deflate") {
    throw new Error(`unsupported avro codec for manifest list: codec=${codec}`);
  }
  const schema = parseAvroSchema(JSON.parse(new TextDecoder().decode(schemaBytes)) as unknown);
  const sync = cursor.bytes(16);
  return { schema, sync, codec };
}

/** 圧縮された Avro のブロックを展開する */
async function decodeBlock(block: Uint8Array, codec: string): Promise<Uint8Array> {
  if (codec === "null") {
    return block;
  }
  if (codec !== "deflate") {
    throw new Error(`unsupported avro codec for manifest list: codec=${codec}`);
  }
  const copy = new Uint8Array(block.byteLength);
  copy.set(block);
  const stream = new Blob([copy]).stream().pipeThrough(new DecompressionStream("deflate-raw"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/** OCF のブロックを読む */
async function readContainerRecords(
  cursor: AvroCursor,
  schema: AvroSchema,
  sync: Uint8Array,
  codec: string,
): Promise<unknown[]> {
  const named = new Map<string, AvroSchema>();
  registerNamedSchemas(schema, named);
  const records: unknown[] = [];
  while (cursor.remaining > 0) {
    const count = cursor.long();
    if (count < 0n) {
      throw new Error(`invalid avro block record count: count=${String(count)}`);
    }
    const size = cursor.long();
    if (size < 0n) {
      throw new Error(`invalid avro block size: size=${String(size)}`);
    }
    const block = cursor.bytes(Number(size));
    const blockSync = cursor.bytes(16);
    if (blockSync.length !== sync.length || blockSync.some((byte, index) => byte !== sync[index])) {
      throw new Error("avro block sync marker mismatch");
    }
    const blockCursor = new AvroCursor(await decodeBlock(block, codec));
    for (let index = 0n; index < count; index += 1n) {
      records.push(decodeAvroValue(blockCursor, schema, named));
    }
    if (blockCursor.remaining !== 0) {
      throw new Error(`avro block has trailing bytes: bytes=${blockCursor.remaining}`);
    }
  }
  return records;
}

/** 旧版と標準のどちらの名前でも、整数のフィールドを読む */
function intFieldAny(record: Record<string, unknown>, names: readonly string[]): number {
  for (const name of names) {
    if (record[name] !== undefined) {
      return intField(record, name);
    }
  }
  throw new Error(`manifest list has no integer: field=${names.join("|")}`);
}

/** 記録から文字列を取り出す */
function stringField(record: Record<string, unknown>, name: string): string {
  const value = record[name];
  if (typeof value !== "string") {
    throw new TypeError(`manifest list has no string: field=${name}`);
  }
  return value;
}

/** 記録から整数を取り出す */
function intField(record: Record<string, unknown>, name: string): number {
  const value = record[name];
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    return value;
  }
  if (
    typeof value === "bigint" &&
    value >= BigInt(Number.MIN_SAFE_INTEGER) &&
    value <= BigInt(Number.MAX_SAFE_INTEGER)
  ) {
    return Number(value);
  }
  throw new Error(`manifest list has no integer: field=${name}`);
}

/** 記録から long を取り出す */
function longField(record: Record<string, unknown>, name: string): bigint {
  const value = record[name];
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  throw new Error(`manifest list has no long: field=${name}`);
}

/** manifest list の非負の整数を確かめる */
function nonNegativeInt(value: number, field: string): number {
  if (value < 0) {
    throw new Error(`invalid manifest list ${field}: expected>=0, actual=${value}`);
  }
  return value;
}

/** manifest list の非負の long を確かめる */
function nonNegativeLong(value: bigint, field: string): bigint {
  if (value < 0n) {
    throw new Error(`invalid manifest list ${field}: expected>=0, actual=${value}`);
  }
  return value;
}

/** manifest list の正の long を確かめる */
function positiveLong(value: bigint, field: string): bigint {
  if (value <= 0n) {
    throw new Error(`invalid manifest list ${field}: expected>0, actual=${value}`);
  }
  return value;
}

/** Avro の値を、エラーメッセージに書ける文字列にする */
function avroValueText(value: unknown): string {
  return typeof value === "bigint" ? value.toString() : (JSON.stringify(value) ?? "undefined");
}

/** リトルエンディアンのバイト列から、partition の境界を読む */
function partitionBoundOf(kind: PartitionSummaryKind, bytes: Uint8Array): string {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  switch (kind) {
    case "int": {
      if (bytes.byteLength !== 4) {
        throw new Error(`invalid int partition bound: bytes=${bytes.byteLength}`);
      }
      return view.getInt32(0, true).toString();
    }
    case "long": {
      if (bytes.byteLength !== 8) {
        throw new Error(`invalid long partition bound: bytes=${bytes.byteLength}`);
      }
      return view.getBigInt64(0, true).toString();
    }
    case "string": {
      return PARTITION_STRING_DECODER.decode(bytes);
    }
    case "void": {
      throw new Error("void partition field must not have bounds");
    }
  }
}

/** manifest list の partitions フィールドを、引き継ぎ用の要約に変換する */
function partitionSummariesOf(
  value: unknown,
  kinds: readonly PartitionSummaryKind[] | undefined,
): readonly RemotePartitionSummary[] {
  if (value === undefined || value === null || kinds === undefined) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new TypeError("manifest list partitions is not an array");
  }
  if (value.length !== kinds.length) {
    throw new Error(
      `manifest list partition summary count does not match partition spec: expected=${kinds.length}, actual=${value.length}`,
    );
  }
  return value.map((item, index) => {
    if (!isRecord(item)) {
      throw new Error(`manifest list partition summary is not an object: index=${index}`);
    }
    const containsNull = item["contains_null"];
    if (typeof containsNull !== "boolean") {
      throw new TypeError(`manifest list partition summary has no contains_null: index=${index}`);
    }
    const kind = kinds[index];
    if (kind === undefined) {
      throw new Error(`manifest list partition summary kind is missing: index=${index}`);
    }
    const lower = item["lower_bound"];
    const upper = item["upper_bound"];
    const lowerPresent = lower !== undefined && lower !== null;
    const upperPresent = upper !== undefined && upper !== null;
    if (kind === "void") {
      if (lowerPresent || upperPresent) {
        throw new Error(`void partition field must not have bounds: index=${index}`);
      }
      return { containsNull };
    }
    if (
      (lowerPresent && !(lower instanceof Uint8Array)) ||
      (upperPresent && !(upper instanceof Uint8Array))
    ) {
      throw new TypeError(`manifest list partition summary bound is not bytes: index=${index}`);
    }
    if (!lowerPresent || !upperPresent) {
      // Ake は境界を両側そろえて持つため、片側だけの要約は境界を省いて contains_null だけを残す
      return { containsNull };
    }
    return {
      containsNull,
      kind,
      minimum: partitionBoundOf(kind, lower),
      maximum: partitionBoundOf(kind, upper),
    };
  });
}

/** manifest list のバイト列を読み、引き継ぎ用のエントリーを返す */
export async function readManifestList(
  bytes: Uint8Array,
  options: ReadManifestListOptions = {},
): Promise<readonly RemoteManifestListEntry[]> {
  const cursor = new AvroCursor(bytes);
  const { schema, sync, codec } = readContainerHeader(cursor);
  const records = await readContainerRecords(cursor, schema, sync, codec);
  const entries: RemoteManifestListEntry[] = [];
  for (const record of records) {
    if (!isRecord(record)) {
      throw new Error("manifest list record is not an object");
    }
    if (record["key_metadata"] !== undefined && record["key_metadata"] !== null) {
      throw new Error("encrypted manifest lists are not supported");
    }
    // 根拠: Apache Iceberg Table Spec の "Manifest Lists" 節。content は 0 がデータ、
    // 1 が削除であり、そのほかの値は解釈できない。仕様は将来変更される可能性がある。
    const content = intField(record, "content");
    if (content !== 0 && content !== 1) {
      throw new Error(`invalid manifest list content: expected=0 or 1, actual=${content}`);
    }
    const partitionSpecId = nonNegativeInt(
      intField(record, "partition_spec_id"),
      "partition_spec_id",
    );
    const manifestPath = stringField(record, "manifest_path");
    if (manifestPath === "") {
      throw new Error(
        `invalid manifest list manifest_path: expected non-empty string, actual=${JSON.stringify(manifestPath)}`,
      );
    }
    const manifestLength = nonNegativeLong(longField(record, "manifest_length"), "manifest_length");
    const sequenceNumber = positiveLong(longField(record, "sequence_number"), "sequence_number");
    const addedSnapshotId = positiveLong(
      longField(record, "added_snapshot_id"),
      "added_snapshot_id",
    );
    const addedDataFiles = nonNegativeInt(
      intFieldAny(record, ["added_files_count", "added_data_files_count"]),
      "added_data_files",
    );
    const existingDataFiles = nonNegativeInt(
      intFieldAny(record, ["existing_files_count", "existing_data_files_count"]),
      "existing_data_files",
    );
    const deletedDataFiles = nonNegativeInt(
      intFieldAny(record, ["deleted_files_count", "deleted_data_files_count"]),
      "deleted_data_files",
    );
    const addedRows = nonNegativeLong(longField(record, "added_rows_count"), "added_rows_count");
    const existingRows = nonNegativeLong(
      longField(record, "existing_rows_count"),
      "existing_rows_count",
    );
    const deletedRows = nonNegativeLong(
      longField(record, "deleted_rows_count"),
      "deleted_rows_count",
    );
    const minSequenceNumber = nonNegativeLong(
      longField(record, "min_sequence_number"),
      "min_sequence_number",
    );
    if (minSequenceNumber > sequenceNumber) {
      throw new Error(
        `invalid manifest list min_sequence_number: expected<=${sequenceNumber}, actual=${minSequenceNumber}`,
      );
    }
    const firstRowIdValue = record["first_row_id"];
    let firstRowId: bigint | undefined;
    if (firstRowIdValue !== null && firstRowIdValue !== undefined) {
      // 削除 manifest の行は削除ベクターであり、行 ID を持たない。
      // 根拠: Apache Iceberg Table Spec の "First Row ID Inheritance" 節。
      if (content === 1) {
        throw new Error(
          `invalid manifest list first_row_id: delete manifest must be null, content=${content}, actual=${avroValueText(firstRowIdValue)}`,
        );
      }
      firstRowId = nonNegativeLong(longField(record, "first_row_id"), "first_row_id");
    }
    entries.push({
      content,
      partitionSpecId,
      manifestPath,
      manifestLength: manifestLength.toString(),
      sequenceNumber: sequenceNumber.toString(),
      addedSnapshotId: addedSnapshotId.toString(),
      addedDataFiles,
      existingDataFiles,
      deletedDataFiles,
      addedRows: addedRows.toString(),
      existingRows: existingRows.toString(),
      deletedRows: deletedRows.toString(),
      minSequenceNumber: minSequenceNumber.toString(),
      ...(firstRowId === undefined ? {} : { firstRowId: firstRowId.toString() }),
      partitionSummaries: partitionSummariesOf(record["partitions"], options.partitionKinds),
    });
  }
  return entries;
}

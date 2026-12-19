// oxlint-disable unicorn/no-null -- REST の null を表現するため
//
// Iceberg REST Catalog の型と、その JSON への変換をまとめる。
//
// push で使う範囲の定義だけを持つ。スキーマの照合や、どの更新を送るかの判断は
// クライアントの利用側に残す。JSON の整数は 64 bit を失わない表現で扱う。
//
// 根拠: Apache Iceberg REST Catalog OpenAPI 仕様の Config、Namespaces、Tables、
// TableMetadata、CommitTable の定義と Apache Iceberg Table Spec の
// 「Table Metadata」「Row Lineage」節 (v3)。節番号はなく、仕様は将来変更される可能性がある。

import { parseJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import { isUuid } from "./uuid.ts";

/** 応答の形が Iceberg REST Catalog の型と合わないことを表す例外 */
export class IcebergRestProtocolError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "IcebergRestProtocolError";
  }
}

/** /v1/config の応答 */
export interface CatalogConfig {
  /** クライアントの設定より前に使う既定値 */
  readonly defaults: Readonly<Record<string, string>>;
  /** クライアントの設定より後に使う上書き */
  readonly overrides: Readonly<Record<string, string>>;
  /** サーバーが対応するエンドポイント */
  readonly endpoints?: readonly string[];
  /** Idempotency-Key を使える期間 */
  readonly idempotencyKeyLifetime?: string;
}

/** カタログが返すストレージの認証情報 */
export interface StorageCredential {
  /** この認証情報を使えるロケーションの接頭辞 */
  readonly prefix: string;
  /** ストレージの設定。s3.access-key-id などを含む */
  readonly config: Readonly<Record<string, string>>;
}

/** テーブルを読み込んだ結果 */
export interface LoadTableResult {
  /** metadata.json の場所。stage-create では null になる */
  readonly metadataLocation: string | null;
  /** テーブルの metadata */
  readonly metadata: TableMetadata;
  /** テーブル固有の設定 */
  readonly config: Readonly<Record<string, string>>;
  /** ストレージの認証情報 */
  readonly storageCredentials: readonly StorageCredential[];
}

/** updateTable の結果 */
export interface CommitTableResponse {
  /** 新しい metadata.json の場所 */
  readonly metadataLocation: string;
  /** 更新後のテーブルの metadata */
  readonly metadata: TableMetadata;
}

/** テーブルの metadata のうち、push で使う値 */
export interface TableMetadata {
  /** Iceberg の format version */
  readonly formatVersion: 3;
  /** テーブルの UUID */
  readonly tableUuid: string;
  /** テーブルの場所 */
  readonly location: string;
  /** 最後に使った sequence number */
  readonly lastSequenceNumber: bigint;
  /** 次に割り当てる行 ID */
  readonly nextRowId: bigint;
  /** 現在のスナップショット ID。ない場合は null */
  readonly currentSnapshotId: bigint | null;
  /** スナップショットの履歴 */
  readonly snapshots: readonly Snapshot[];
  /** 現在のスキーマ ID */
  readonly currentSchemaId: number;
  /** スキーマの履歴 */
  readonly schemas: readonly Schema[];
  /** partition spec の履歴 */
  readonly partitionSpecs: readonly PartitionSpec[];
  /** 既定の partition spec ID */
  readonly defaultSpecId: number;
  /** テーブルのプロパティ */
  readonly properties: Readonly<Record<string, string>>;
  /** metadata に暗号化キーの情報があるか */
  readonly hasEncryptionKeys?: boolean;
}

/** Iceberg のスキーマ */
export interface Schema {
  /** スキーマの種類。Iceberg では struct だけを使う */
  readonly type: "struct";
  /** スキーマ ID。作成の要求では省略できる */
  readonly schemaId?: number;
  /** フィールドの並び */
  readonly fields: readonly SchemaField[];
  /** 識別子にするフィールドの ID */
  readonly identifierFieldIds?: readonly number[];
}

/** スキーマのフィールド */
export interface SchemaField {
  /** フィールド ID */
  readonly id: number;
  /** フィールドの名前 */
  readonly name: string;
  /** NULL を許容しないか */
  readonly required: boolean;
  /** 型。構造を持つ型もそのまま JSON の値として保つ */
  readonly type: JsonValue;
  /** 説明 */
  readonly doc?: string;
  /** 追加前の行に使う既定値 */
  readonly initialDefault?: JsonValue;
  /** 書き込みで省略したときの既定値 */
  readonly writeDefault?: JsonValue;
}

/** partition spec */
export interface PartitionSpec {
  /** spec ID。追加の要求では省略できる */
  readonly specId?: number;
  /** パーティションのフィールド */
  readonly fields: readonly PartitionField[];
}

/** partition spec のフィールド */
export interface PartitionField {
  /** 変換元のフィールド ID */
  readonly sourceId: number;
  /** パーティションのフィールド ID */
  readonly fieldId: number;
  /** パーティションの名前 */
  readonly name: string;
  /** transform の名前 */
  readonly transform: string;
}

/** スナップショット */
export interface Snapshot {
  /** スナップショット ID */
  readonly snapshotId: bigint;
  /** 親のスナップショット ID */
  readonly parentSnapshotId?: bigint;
  /** スナップショットの sequence number */
  readonly sequenceNumber: bigint;
  /** 作った時刻 */
  readonly timestampMs: bigint;
  /** manifest list の場所 */
  readonly manifestList: string;
  /** summary */
  readonly summary: Readonly<Record<string, string>>;
  /** スナップショットが使うスキーマ ID */
  readonly schemaId?: number;
  /** スナップショットで割り当てる行 ID の最初の値 */
  readonly firstRowId?: bigint;
  /** スナップショットで割り当てる行 ID の数の上限 */
  readonly addedRows?: bigint;
  /** 暗号化されたスナップショットのキー ID */
  readonly keyId?: string;
}

/** テーブルを作るときの要求 */
export interface CreateTableRequest {
  /** テーブルの名前 */
  readonly name: string;
  /** テーブルの場所。省略した場合はカタログが決める */
  readonly location?: string;
  /** スキーマ */
  readonly schema: Schema;
  /** partition spec */
  readonly partitionSpec?: PartitionSpec;
  /** テーブルのプロパティ */
  readonly properties?: Readonly<Record<string, string>>;
}

/** add-schema の更新 */
export interface AddSchemaUpdate {
  readonly action: "add-schema";
  readonly schema: Schema;
}

/** set-current-schema の更新 */
export interface SetCurrentSchemaUpdate {
  readonly action: "set-current-schema";
  readonly schemaId: number;
}

/** add-spec の更新 */
export interface AddPartitionSpecUpdate {
  readonly action: "add-spec";
  readonly spec: PartitionSpec;
}

/** set-default-spec の更新 */
export interface SetDefaultSpecUpdate {
  readonly action: "set-default-spec";
  readonly specId: number;
}

/** add-snapshot の更新 */
export interface AddSnapshotUpdate {
  readonly action: "add-snapshot";
  readonly snapshot: Snapshot;
}

/** set-snapshot-ref の更新 */
export interface SetSnapshotRefUpdate {
  readonly action: "set-snapshot-ref";
  readonly refName: string;
  readonly snapshotId: bigint;
  readonly type: "branch" | "tag";
  readonly maxRefAgeMs?: bigint;
  readonly maxSnapshotAgeMs?: bigint;
  readonly minSnapshotsToKeep?: number;
}

/** set-properties の更新 */
export interface SetPropertiesUpdate {
  readonly action: "set-properties";
  readonly updates: Readonly<Record<string, string>>;
}

/** remove-properties の更新 */
export interface RemovePropertiesUpdate {
  readonly action: "remove-properties";
  readonly removals: readonly string[];
}

/** updateTable で送る更新 */
export type TableUpdate =
  | AddSchemaUpdate
  | SetCurrentSchemaUpdate
  | AddPartitionSpecUpdate
  | SetDefaultSpecUpdate
  | AddSnapshotUpdate
  | SetSnapshotRefUpdate
  | SetPropertiesUpdate
  | RemovePropertiesUpdate;

/** assert-table-uuid の requirement */
export interface AssertTableUUID {
  readonly type: "assert-table-uuid";
  readonly uuid: string;
}

/** assert-ref-snapshot-id の requirement */
export interface AssertRefSnapshotId {
  readonly type: "assert-ref-snapshot-id";
  readonly ref: string;
  readonly snapshotId: bigint | null;
}

/** assert-current-schema-id の requirement */
export interface AssertCurrentSchemaId {
  readonly type: "assert-current-schema-id";
  readonly currentSchemaId: number;
}

/** assert-default-spec-id の requirement */
export interface AssertDefaultSpecId {
  readonly type: "assert-default-spec-id";
  readonly defaultSpecId: number;
}

/** updateTable で送る requirement */
export type TableRequirement =
  | AssertTableUUID
  | AssertRefSnapshotId
  | AssertCurrentSchemaId
  | AssertDefaultSpecId;

/** updateTable の要求 */
export interface CommitTableRequest {
  /** 満たしていなければコミットを拒否する条件 */
  readonly requirements: readonly TableRequirement[];
  /** 適用する更新 */
  readonly updates: readonly TableUpdate[];
}

/** undefined の値を除いた JSON のオブジェクトを作る */
function jsonObjectOf(entries: Readonly<Record<string, JsonValue | undefined>>): JsonObject {
  const result: Record<string, JsonValue> = {};
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined) {
      result[key] = value;
    }
  }
  return result;
}

/** JSON の値がオブジェクトかどうか */
function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** JSON の値が配列かどうか */
function isJsonArray(value: JsonValue | undefined): value is readonly JsonValue[] {
  return Array.isArray(value);
}

/** 設定には認証情報も含まれるため、文字列やオブジェクトの内容を診断に出さない */
function protocolError(
  path: string,
  expected: string,
  value: JsonValue | undefined,
): IcebergRestProtocolError {
  let actual: string;
  if (typeof value === "string") {
    actual = "invalid string";
  } else if (value === undefined) {
    actual = "missing";
  } else if (isJsonArray(value)) {
    actual = "array";
  } else if (isJsonObject(value)) {
    actual = "object";
  } else {
    actual = String(value);
  }
  return new IcebergRestProtocolError(`${path}: expected=${expected}, actual=${actual}`);
}

/**
 * カタログの設定やストレージの認証情報の診断を作る
 *
 * 設定値には認証情報が含まれるため、値そのものや文字列の内容は出さず、型の名前だけを示す。
 */
function configProtocolError(
  path: string,
  expected: string,
  value: JsonValue | undefined,
): IcebergRestProtocolError {
  let actual: string;
  if (value === undefined) {
    actual = "missing";
  } else if (value === null) {
    actual = "null";
  } else if (isJsonArray(value)) {
    actual = "array";
  } else if (isJsonObject(value)) {
    actual = "object";
  } else {
    actual = `invalid ${typeof value}`;
  }
  return new IcebergRestProtocolError(`${path}: expected=${expected}, actual=${actual}`);
}

/** 設定のオブジェクトを確かめる。値は診断に出さず、型の名前だけを示す */
function requireConfigObject(value: JsonValue | undefined, path: string): JsonObject {
  if (!isJsonObject(value)) {
    throw configProtocolError(path, "an object", value);
  }
  return value;
}

/** 設定の配列を確かめる。値は診断に出さず、型の名前だけを示す */
function requireConfigArray(value: JsonValue | undefined, path: string): readonly JsonValue[] {
  if (!isJsonArray(value)) {
    throw configProtocolError(path, "an array", value);
  }
  return value;
}

/** 設定の文字列を確かめる。内容は診断に出さず、型の名前だけを示す */
function requireConfigString(value: JsonValue | undefined, path: string): string {
  if (typeof value !== "string") {
    throw configProtocolError(path, "a string", value);
  }
  return value;
}

/** 設定の文字列の対応表を読む。メンバーの値も診断に出さない */
function parseConfigStringMap(
  value: JsonValue | undefined,
  path: string,
): Readonly<Record<string, string>> {
  const object = requireConfigObject(value, path);
  const entries: [string, string][] = [];
  for (const [key, member] of Object.entries(object)) {
    entries.push([key, requireConfigString(member, `${path}.${key}`)]);
  }
  return Object.fromEntries(entries);
}

/** フィールドを取り出す。存在しなければ失敗する */
function requireField(object: JsonObject, key: string, path: string): JsonValue {
  const value = object[key];
  if (value === undefined) {
    throw protocolError(`${path}.${key}`, "a required field", value);
  }
  return value;
}

/** オブジェクトであることを確かめる */
function requireObject(value: JsonValue | undefined, path: string): JsonObject {
  if (!isJsonObject(value)) {
    throw protocolError(path, "an object", value);
  }
  return value;
}

/** 配列であることを確かめる */
function requireArray(value: JsonValue | undefined, path: string): readonly JsonValue[] {
  if (!isJsonArray(value)) {
    throw protocolError(path, "an array", value);
  }
  return value;
}

/** 文字列であることを確かめる */
function requireString(value: JsonValue | undefined, path: string): string {
  if (typeof value !== "string") {
    throw protocolError(path, "a string", value);
  }
  return value;
}

/** 真偽値であることを確かめる */
function requireBoolean(value: JsonValue | undefined, path: string): boolean {
  if (typeof value !== "boolean") {
    throw protocolError(path, "a boolean", value);
  }
  return value;
}

/** 整数を number として読む。安全な範囲と整数であることを確かめる */
function requireInteger(value: JsonValue | undefined, path: string): number {
  if (typeof value === "number" || typeof value === "bigint") {
    const integer = Number(value);
    if (Number.isSafeInteger(integer)) {
      return integer;
    }
  }
  throw protocolError(path, "a safe integer", value);
}

/** 32 bit の整数として読む */
function requireInt32(value: JsonValue | undefined, path: string): number {
  const number = requireInteger(value, path);
  if (number < -(2 ** 31) || number > 2 ** 31 - 1) {
    throw protocolError(path, "a 32-bit integer", value);
  }
  return number;
}

/** JSON の整数を精度を落とさず読む */
function requireBigInt(value: JsonValue | undefined, path: string): bigint {
  if (typeof value === "bigint") {
    return value;
  }
  return BigInt(requireInteger(value, path));
}

/** カタログの採番と保存した再送要求に共通の、非負の long の範囲を確認する */
export function isNonNegativeLong(value: unknown): value is bigint {
  return typeof value === "bigint" && value >= 0n && value <= 9_223_372_036_854_775_807n;
}

/** 連番と行 ID を v3 の long として検証する */
function requireNonNegativeLong(value: JsonValue, path: string): bigint {
  const id = requireBigInt(value, path);
  if (!isNonNegativeLong(id)) {
    throw protocolError(path, "non-negative long", id);
  }
  return id;
}

/** 文字列の対応表を読む */
function parseStringMap(
  value: JsonValue | undefined,
  path: string,
): Readonly<Record<string, string>> {
  const object = requireObject(value, path);
  const entries: [string, string][] = [];
  for (const [key, member] of Object.entries(object)) {
    entries.push([key, requireString(member, `${path}.${key}`)]);
  }
  return Object.fromEntries(entries);
}

/** スキーマのフィールドを読む */
function parseSchemaField(value: JsonValue, path: string): SchemaField {
  const object = requireObject(value, path);
  const { doc } = object;
  const initialDefault = object["initial-default"];
  const writeDefault = object["write-default"];
  return {
    id: requireInt32(requireField(object, "id", path), `${path}.id`),
    name: requireString(requireField(object, "name", path), `${path}.name`),
    required: requireBoolean(requireField(object, "required", path), `${path}.required`),
    type: requireField(object, "type", path),
    ...(doc === undefined ? {} : { doc: requireString(doc, `${path}.doc`) }),
    ...(initialDefault === undefined ? {} : { initialDefault }),
    ...(writeDefault === undefined ? {} : { writeDefault }),
  };
}

/** スキーマを読む */
function parseSchema(value: JsonValue, path: string): Schema {
  const object = requireObject(value, path);
  const schemaType = requireString(requireField(object, "type", path), `${path}.type`);
  if (schemaType !== "struct") {
    throw protocolError(`${path}.type`, "struct", object["type"]);
  }
  const fields = requireArray(requireField(object, "fields", path), `${path}.fields`).map(
    (field, index) => parseSchemaField(field, `${path}.fields[${index}]`),
  );
  const schemaId = object["schema-id"];
  const identifierFieldIds = object["identifier-field-ids"];
  return {
    type: "struct",
    ...(schemaId === undefined ? {} : { schemaId: requireInt32(schemaId, `${path}.schema-id`) }),
    fields,
    ...(identifierFieldIds === undefined
      ? {}
      : {
          identifierFieldIds: requireArray(identifierFieldIds, `${path}.identifier-field-ids`).map(
            (fieldId, index) => requireInt32(fieldId, `${path}.identifier-field-ids[${index}]`),
          ),
        }),
  };
}

/** partition spec のフィールドを読む */
function parsePartitionField(value: JsonValue, path: string): PartitionField {
  const object = requireObject(value, path);
  return {
    sourceId: requireInt32(requireField(object, "source-id", path), `${path}.source-id`),
    fieldId: requireInt32(requireField(object, "field-id", path), `${path}.field-id`),
    name: requireString(requireField(object, "name", path), `${path}.name`),
    transform: requireString(requireField(object, "transform", path), `${path}.transform`),
  };
}

/** partition spec を読む */
function parsePartitionSpec(value: JsonValue, path: string): PartitionSpec {
  const object = requireObject(value, path);
  const fields = requireArray(requireField(object, "fields", path), `${path}.fields`).map(
    (field, index) => parsePartitionField(field, `${path}.fields[${index}]`),
  );
  const specId = object["spec-id"];
  return {
    ...(specId === undefined ? {} : { specId: requireInt32(specId, `${path}.spec-id`) }),
    fields,
  };
}

/** スナップショットを読む */
function parseSnapshot(value: JsonValue, path: string): Snapshot {
  const object = requireObject(value, path);
  const parentSnapshotId = object["parent-snapshot-id"];
  const schemaId = object["schema-id"];
  const firstRowId = object["first-row-id"];
  const addedRows = object["added-rows"];
  const keyId = object["key-id"];
  if (keyId !== undefined && keyId !== null && (typeof keyId !== "string" || keyId === "")) {
    throw protocolError(`${path}.key-id`, "a non-empty string", keyId);
  }
  return {
    snapshotId: requireNonNegativeLong(
      requireField(object, "snapshot-id", path),
      `${path}.snapshot-id`,
    ),
    ...(parentSnapshotId === undefined || parentSnapshotId === null
      ? {}
      : {
          parentSnapshotId: requireNonNegativeLong(parentSnapshotId, `${path}.parent-snapshot-id`),
        }),
    sequenceNumber: requireNonNegativeLong(
      requireField(object, "sequence-number", path),
      `${path}.sequence-number`,
    ),
    timestampMs: requireBigInt(requireField(object, "timestamp-ms", path), `${path}.timestamp-ms`),
    manifestList: requireString(
      requireField(object, "manifest-list", path),
      `${path}.manifest-list`,
    ),
    summary: parseStringMap(requireField(object, "summary", path), `${path}.summary`),
    ...(schemaId === undefined ? {} : { schemaId: requireInt32(schemaId, `${path}.schema-id`) }),
    ...(firstRowId === undefined || firstRowId === null
      ? {}
      : { firstRowId: requireNonNegativeLong(firstRowId, `${path}.first-row-id`) }),
    ...(addedRows === undefined || addedRows === null
      ? {}
      : { addedRows: requireNonNegativeLong(addedRows, `${path}.added-rows`) }),
    ...(keyId === undefined || keyId === null
      ? {}
      : { keyId: requireString(keyId, `${path}.key-id`) }),
  };
}

/** カタログの設定を読む */
export function parseCatalogConfig(value: JsonValue): CatalogConfig {
  const object = requireConfigObject(value, "config");
  const { defaults } = object;
  const { overrides } = object;
  const { endpoints } = object;
  const idempotencyKeyLifetime = object["idempotency-key-lifetime"];
  return {
    defaults: defaults === undefined ? {} : parseConfigStringMap(defaults, "config.defaults"),
    overrides: overrides === undefined ? {} : parseConfigStringMap(overrides, "config.overrides"),
    ...(endpoints === undefined
      ? {}
      : {
          endpoints: requireConfigArray(endpoints, "config.endpoints").map((endpoint, index) =>
            requireConfigString(endpoint, `config.endpoints[${index}]`),
          ),
        }),
    ...(idempotencyKeyLifetime === undefined
      ? {}
      : {
          idempotencyKeyLifetime: requireConfigString(
            idempotencyKeyLifetime,
            "config.idempotency-key-lifetime",
          ),
        }),
  };
}

/** ローカルで生成した metadata を、カタログ応答と同じ精度で読み込む */
export function parseTableMetadataBytes(bytes: Uint8Array): TableMetadata {
  return parseTableMetadata(parseJson(new TextDecoder().decode(bytes)));
}

/** テーブルの metadata を読む */
export function parseTableMetadata(value: JsonValue): TableMetadata {
  const object = requireObject(value, "metadata");
  const formatVersion = requireInteger(
    requireField(object, "format-version", "metadata"),
    "metadata.format-version",
  );
  if (formatVersion !== 3) {
    throw protocolError("metadata.format-version", "3", formatVersion);
  }
  const tableUuid = requireField(object, "table-uuid", "metadata");
  if (!isUuid(tableUuid)) {
    throw protocolError("metadata.table-uuid", "a UUID", tableUuid);
  }
  const currentSnapshotIdValue = object["current-snapshot-id"];
  let currentSnapshotId: bigint | null = null;
  if (currentSnapshotIdValue !== undefined && currentSnapshotIdValue !== null) {
    const snapshotId = requireBigInt(currentSnapshotIdValue, "metadata.current-snapshot-id");
    // Iceberg の metadata では、現在のスナップショットがないとき -1 になることがある
    if (snapshotId !== -1n) {
      currentSnapshotId = requireNonNegativeLong(snapshotId, "metadata.current-snapshot-id");
    }
  }
  const propertiesValue = object["properties"];
  const snapshotsValue = object["snapshots"];
  const snapshots =
    snapshotsValue === undefined
      ? []
      : requireArray(snapshotsValue, "metadata.snapshots").map((snapshot, index) =>
          parseSnapshot(snapshot, `metadata.snapshots[${index}]`),
        );
  const encryptionKeys = object["encryption-keys"];
  const encryptionKeyEntries =
    encryptionKeys === undefined || encryptionKeys === null
      ? []
      : requireArray(encryptionKeys, "metadata.encryption-keys");
  const hasEncryptionKeys =
    encryptionKeyEntries.length > 0 || snapshots.some((snapshot) => snapshot.keyId !== undefined);
  return {
    formatVersion,
    tableUuid,
    location: requireString(requireField(object, "location", "metadata"), "metadata.location"),
    lastSequenceNumber: requireNonNegativeLong(
      requireField(object, "last-sequence-number", "metadata"),
      "metadata.last-sequence-number",
    ),
    nextRowId: requireNonNegativeLong(
      requireField(object, "next-row-id", "metadata"),
      "metadata.next-row-id",
    ),
    currentSnapshotId,
    snapshots,
    currentSchemaId: requireInt32(
      requireField(object, "current-schema-id", "metadata"),
      "metadata.current-schema-id",
    ),
    schemas: requireArray(requireField(object, "schemas", "metadata"), "metadata.schemas").map(
      (schema, index) => parseSchema(schema, `metadata.schemas[${index}]`),
    ),
    partitionSpecs: requireArray(
      requireField(object, "partition-specs", "metadata"),
      "metadata.partition-specs",
    ).map((spec, index) => parsePartitionSpec(spec, `metadata.partition-specs[${index}]`)),
    defaultSpecId: requireInt32(
      requireField(object, "default-spec-id", "metadata"),
      "metadata.default-spec-id",
    ),
    properties:
      propertiesValue === undefined ? {} : parseStringMap(propertiesValue, "metadata.properties"),
    ...(hasEncryptionKeys ? { hasEncryptionKeys: true } : {}),
  };
}

/** ストレージの認証情報を読む */
function parseStorageCredential(value: JsonValue, path: string): StorageCredential {
  const object = requireConfigObject(value, path);
  return {
    prefix: requireConfigString(requireField(object, "prefix", path), `${path}.prefix`),
    config: parseConfigStringMap(requireField(object, "config", path), `${path}.config`),
  };
}

/** テーブルを読み込んだ結果を読む */
export function parseLoadTableResult(value: JsonValue): LoadTableResult {
  const object = requireConfigObject(value, "loadTable");
  const metadataLocationValue = object["metadata-location"];
  let metadataLocation: string | null = null;
  if (metadataLocationValue !== undefined && metadataLocationValue !== null) {
    metadataLocation = requireConfigString(metadataLocationValue, "loadTable.metadata-location");
  }
  const configValue = object["config"];
  const credentialsValue = object["storage-credentials"];
  return {
    metadataLocation,
    metadata: parseTableMetadata(requireField(object, "metadata", "loadTable")),
    config: configValue === undefined ? {} : parseConfigStringMap(configValue, "loadTable.config"),
    storageCredentials:
      credentialsValue === undefined
        ? []
        : requireConfigArray(credentialsValue, "loadTable.storage-credentials").map(
            (credential, index) =>
              parseStorageCredential(credential, `loadTable.storage-credentials[${index}]`),
          ),
  };
}

/** updateTable の結果を読む */
export function parseCommitTableResponse(value: JsonValue): CommitTableResponse {
  const object = requireObject(value, "commitTable");
  return {
    metadataLocation: requireString(
      requireField(object, "metadata-location", "commitTable"),
      "commitTable.metadata-location",
    ),
    metadata: parseTableMetadata(requireField(object, "metadata", "commitTable")),
  };
}

/** スキーマのフィールドを JSON にする */
function schemaFieldToJson(field: SchemaField): JsonObject {
  return jsonObjectOf({
    id: field.id,
    name: field.name,
    required: field.required,
    type: field.type,
    doc: field.doc,
    "initial-default": field.initialDefault,
    "write-default": field.writeDefault,
  });
}

/** スキーマを JSON にする */
function schemaToJson(schema: Schema): JsonObject {
  return jsonObjectOf({
    type: "struct",
    "schema-id": schema.schemaId,
    fields: schema.fields.map(schemaFieldToJson),
    "identifier-field-ids": schema.identifierFieldIds,
  });
}

/** partition spec のフィールドを JSON にする */
function partitionFieldToJson(field: PartitionField): JsonObject {
  return jsonObjectOf({
    "source-id": field.sourceId,
    "field-id": field.fieldId,
    name: field.name,
    transform: field.transform,
  });
}

/** partition spec を JSON にする */
function partitionSpecToJson(spec: PartitionSpec): JsonObject {
  return jsonObjectOf({
    "spec-id": spec.specId,
    fields: spec.fields.map(partitionFieldToJson),
  });
}

/** スナップショットを JSON にする */
function snapshotToJson(snapshot: Snapshot): JsonObject {
  return jsonObjectOf({
    "snapshot-id": snapshot.snapshotId,
    "parent-snapshot-id": snapshot.parentSnapshotId,
    "sequence-number": snapshot.sequenceNumber,
    "timestamp-ms": snapshot.timestampMs,
    "manifest-list": snapshot.manifestList,
    summary: snapshot.summary,
    "schema-id": snapshot.schemaId,
    "first-row-id": snapshot.firstRowId,
    "added-rows": snapshot.addedRows,
  });
}

/** テーブルを作る要求を JSON にする */
export function createTableRequestToJson(request: CreateTableRequest): JsonObject {
  // 既定の形式はカタログによって異なる。新規作成時に必ず v3 を指定する。
  const version = request.properties?.["format-version"];
  if (version !== undefined && version !== "3") {
    throw protocolError("properties.format-version", "3", version);
  }
  return jsonObjectOf({
    name: request.name,
    location: request.location,
    schema: schemaToJson(request.schema),
    "partition-spec":
      request.partitionSpec === undefined ? undefined : partitionSpecToJson(request.partitionSpec),
    properties: { ...request.properties, "format-version": "3" },
  });
}

/** 更新を JSON にする */
function updateToJson(update: TableUpdate): JsonObject {
  switch (update.action) {
    case "add-schema": {
      return jsonObjectOf({ action: "add-schema", schema: schemaToJson(update.schema) });
    }
    case "set-current-schema": {
      return jsonObjectOf({ action: "set-current-schema", "schema-id": update.schemaId });
    }
    case "add-spec": {
      return jsonObjectOf({ action: "add-spec", spec: partitionSpecToJson(update.spec) });
    }
    case "set-default-spec": {
      return jsonObjectOf({ action: "set-default-spec", "spec-id": update.specId });
    }
    case "add-snapshot": {
      return jsonObjectOf({ action: "add-snapshot", snapshot: snapshotToJson(update.snapshot) });
    }
    case "set-snapshot-ref": {
      return jsonObjectOf({
        action: "set-snapshot-ref",
        "ref-name": update.refName,
        "snapshot-id": update.snapshotId,
        type: update.type,
        "max-ref-age-ms": update.maxRefAgeMs,
        "max-snapshot-age-ms": update.maxSnapshotAgeMs,
        "min-snapshots-to-keep": update.minSnapshotsToKeep,
      });
    }
    case "set-properties": {
      return jsonObjectOf({ action: "set-properties", updates: update.updates });
    }
    case "remove-properties": {
      return jsonObjectOf({ action: "remove-properties", removals: [...update.removals] });
    }
  }
}

/** requirement を JSON にする */
function requirementToJson(requirement: TableRequirement): JsonObject {
  switch (requirement.type) {
    case "assert-table-uuid": {
      return jsonObjectOf({ type: "assert-table-uuid", uuid: requirement.uuid });
    }
    case "assert-ref-snapshot-id": {
      return jsonObjectOf({
        type: "assert-ref-snapshot-id",
        ref: requirement.ref,
        "snapshot-id": requirement.snapshotId,
      });
    }
    case "assert-current-schema-id": {
      return jsonObjectOf({
        type: "assert-current-schema-id",
        "current-schema-id": requirement.currentSchemaId,
      });
    }
    case "assert-default-spec-id": {
      return jsonObjectOf({
        type: "assert-default-spec-id",
        "default-spec-id": requirement.defaultSpecId,
      });
    }
  }
}

/** updateTable の要求を JSON にする */
export function commitTableRequestToJson(request: CommitTableRequest): JsonObject {
  return jsonObjectOf({
    requirements: request.requirements.map(requirementToJson),
    updates: request.updates.map(updateToJson),
  });
}

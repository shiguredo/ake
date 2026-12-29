// テーブルのスキーマと、行やバッチをカラム単位のデータへ変換する処理を定義する。

/**
 * 値のデータ型
 *
 * `timestamp` は UTC の 1970-01-01T00:00:00 からのマイクロ秒を `bigint` で表す。
 * Parquet では `TIMESTAMP(MICROS, isAdjustedToUTC=true)`、Iceberg では `timestamptz`、
 * SQL では `TIMESTAMPTZ` に対応する。
 *
 * `date` は 1970-01-01 からの日数を `number` で表し、Parquet では `DATE`、Iceberg では
 * `date`、SQL では `DATE` に対応する。`time` は真夜中からのマイクロ秒を `bigint` で表し、
 * Parquet では `TIME(MICROS, isAdjustedToUTC=false)`、Iceberg では `time`、SQL では
 * `TIME` に対応する。
 */
export type ValueType =
  | "boolean"
  | "int32"
  | "int64"
  | "timestamp"
  | "date"
  | "time"
  | "float32"
  | "float64"
  | "binary"
  | "string";

/**
 * カラムのデータ型
 *
 * 末尾に `?` を付けると NULL を許容するカラムになる。
 */
export type ColumnType = ValueType | `${ValueType}?`;

/**
 * テーブルのスキーマ
 *
 * キーがカラム名、値がデータ型であり、キーを列挙した順がカラムの並びになる。
 */
export type Schema = Readonly<Record<string, ColumnType>>;

/** 値のデータ型に対応する、行の中での値の型 */
type ValueOf<Type extends ValueType> = Type extends "boolean"
  ? boolean
  : Type extends "int64" | "timestamp" | "time"
    ? bigint
    : Type extends "binary"
      ? Uint8Array
      : Type extends "string"
        ? string
        : number;

/** カラムのデータ型に対応する、行の中での値の型。NULL は null または undefined で表す */
type CellOf<Type extends ColumnType> = Type extends `${infer Base extends ValueType}?`
  ? ValueOf<Base> | null | undefined
  : Type extends ValueType
    ? ValueOf<Type>
    : never;

/** スキーマのうち、NULL を許容するカラムの名前 */
type NullableNames<TableSchema extends Schema> = {
  [Name in keyof TableSchema]: TableSchema[Name] extends `${string}?` ? Name : never;
}[keyof TableSchema];

/**
 * スキーマに対応する行の型
 *
 * NULL を許容するカラムは、プロパティごと省略できる。
 */
export type RowOf<TableSchema extends Schema> = {
  readonly [Name in Exclude<keyof TableSchema, NullableNames<TableSchema>>]: CellOf<
    TableSchema[Name]
  >;
} & {
  readonly [Name in NullableNames<TableSchema>]?: CellOf<TableSchema[Name]>;
};

/** 値のデータ型に対応する、バッチの中での値の並びの型 */
type ValuesOf<Type extends ValueType> = Type extends "boolean"
  ? readonly boolean[]
  : Type extends "int32"
    ? Int32Array
    : Type extends "date"
      ? Int32Array
      : Type extends "int64" | "timestamp" | "time"
        ? BigInt64Array
        : Type extends "float32"
          ? Float32Array
          : Type extends "float64"
            ? Float64Array
            : Type extends "binary"
              ? readonly Uint8Array[]
              : readonly string[];

/**
 * カラムのデータ型に対応する、バッチの中での値の並びの型
 *
 * NULL を許容するカラムには、NULL を null または undefined で表した配列を渡す。
 * NULL を含まない場合は、許容しないカラムと同じ並び (型付き配列など) も渡せる。
 */
type ColumnValuesOf<Type extends ColumnType> = Type extends `${infer Base extends ValueType}?`
  ? readonly (ValueOf<Base> | null | undefined)[] | ValuesOf<Base>
  : Type extends ValueType
    ? ValuesOf<Type>
    : never;

/** スキーマに対応するバッチの型 */
export type BatchOf<TableSchema extends Schema> = {
  readonly [Name in keyof TableSchema]: ColumnValuesOf<TableSchema[Name]>;
};

/** カラム名から既定値への対応 */
export type ColumnDefaults = Readonly<Record<string, Validated>>;

/** 登録時のカラム定義。新しいカラムは Rust が ID を割り当てる */
export interface FieldDefinition {
  readonly name: string;
  readonly type: ValueType;
  /** NULL を許容するかどうか */
  readonly nullable: boolean;
  /** 既存カラムを登録するときに引き継ぐ Iceberg の field ID */
  readonly id?: number;
}

/** 採番後のカラム定義。読み取り、書き直し、統計の照合では ID を省略できない */
export type ResolvedFieldDefinition = FieldDefinition & { readonly id: number };

/** エンジンが採番し、Iceberg のスキーマに永続化するカラムの ID */
export interface TableFieldIds {
  /** JSON テーブルでは型付きカラムの次に payload が続く */
  readonly fields: readonly { readonly name: string; readonly id: number }[];
  /** パーティション用カラム `_ake_partition_start` の field ID */
  readonly partitionColumnId: number;
}

/** テーブルのカラムに割り当てられる Iceberg の field ID かを確かめる */
export function isValidFieldId(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value > 0 && value <= MAX_FIELD_ID;
}

/** 2 つのカラム定義の並びが、名前・型・NULL の許容まで同じかどうかを返す */
export function isSameFieldDefinitions(
  left: readonly FieldDefinition[],
  right: readonly FieldDefinition[],
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (field, index) =>
        field.name === right[index]?.name &&
        field.type === right[index]?.type &&
        field.nullable === right[index]?.nullable,
    )
  );
}

/**
 * 公開済みと未公開のスキーマで、両方にあるカラムの ID が一致するかを確かめる
 *
 * どちらが新しくても、末尾追加なら共通部分と合成カラムの ID は変わらない。
 */
export function compatibleFieldIds(left: TableFieldIds, right: TableFieldIds): boolean {
  return (
    left.partitionColumnId === right.partitionColumnId &&
    left.fields.every((field, index) => {
      const other = right.fields[index];
      return other === undefined || (field.name === other.name && field.id === other.id);
    })
  );
}

/** 登録時だけ、保存した定義の後ろに未採番のカラムを追加できる */
export function registrationFieldsOf(
  fields: readonly FieldDefinition[],
  ids: TableFieldIds,
): readonly FieldDefinition[] {
  const count = ids.fields.length;
  return [...resolvedFieldsOf(fields.slice(0, count), ids), ...fields.slice(count)];
}

/** 登録後は全カラムの ID を必須にし、列数、順序、名前と明示された ID を照合する */
export function resolvedFieldsOf<Field extends { readonly name: string; readonly id?: number }>(
  fields: readonly Field[],
  ids: TableFieldIds,
): readonly (Field & { readonly id: number })[] {
  if (ids.fields.length !== fields.length) {
    throw new RangeError(
      `field id count does not match schema: expected=${ids.fields.length}, actual=${fields.length}`,
    );
  }
  return fields.map((field, index) => {
    const stored = ids.fields[index];
    if (stored?.name !== field.name) {
      throw new RangeError(
        `column name mismatch: index=${index}, expected=${stored?.name}, actual=${field.name}`,
      );
    }
    if (field.id !== undefined && stored.id !== field.id) {
      throw new RangeError(
        `field id does not match column: name=${field.name}, expected=${stored.id}, actual=${field.id}`,
      );
    }
    return { ...field, id: stored.id };
  });
}

/**
 * パーティションの transform の名前
 *
 * Ake が扱うのは、受け付けた時刻の時間 transform (`hour`、`day`、`month`) と、
 * ユーザーの Int64 カラムの値を使う値 transform (`identity`、`bucket[N]`、`void`) である。
 * N は正の整数で、10 進表記のまま名前に含める。
 */
export type PartitionTransform =
  | "hour"
  | "day"
  | "month"
  | "identity"
  | "void"
  | `bucket[${number}]`;

/** テーブルのパーティションの指定 */
export interface PartitionDefinition {
  /** 値 transform のソースのカラム名。時間 transform では省略する */
  readonly column?: string;
  /** 適用する transform */
  readonly transform: PartitionTransform;
}

/** パーティションのフィールド 1 つ分の指定。transform の名前だけでもよい */
export type PartitionInput = PartitionTransform | PartitionDefinition;

/**
 * テーブルのパーティションの指定
 *
 * 1 つのフィールドの指定か、フィールドの指定の配列である。配列の場合は、並び順のまま
 * 複数フィールドのパーティションになり、行ごとに全フィールドのキーを並べた複合キーで
 * パーティションが決まる。時間 transform のフィールドは 1 つまでである。
 */
export type PartitionSpec = PartitionInput | readonly PartitionInput[];

/** ワーカーへ送るカラム 1 つ分の値の並び。真偽値は 1 値 1 バイト (0 または 1) で表す */
type ColumnValues =
  | { readonly type: "boolean"; readonly values: Uint8Array }
  | { readonly type: "int32"; readonly values: Int32Array }
  | { readonly type: "int64"; readonly values: BigInt64Array }
  | { readonly type: "timestamp"; readonly values: BigInt64Array }
  | { readonly type: "date"; readonly values: Int32Array }
  | { readonly type: "time"; readonly values: BigInt64Array }
  | { readonly type: "float32"; readonly values: Float32Array }
  | { readonly type: "float64"; readonly values: Float64Array }
  | { readonly type: "binary"; readonly values: readonly Uint8Array[] }
  | { readonly type: "string"; readonly values: readonly string[] };

/**
 * ワーカーへ送るカラム 1 つ分のデータ
 *
 * validity は行ごとの有効フラグ (1 値 1 バイト、0 が NULL) である。省略した場合は
 * すべての行に値がある。NULL の行にも values の要素は存在するが、その内容は保存されない。
 */
export type ColumnData = ColumnValues & { readonly validity?: Uint8Array };

/** 検証済みの値。undefined は NULL を表す */
export type Validated = boolean | number | bigint | string | Uint8Array | undefined;

/** テーブル名・ディレクトリ名として使える名前の形式 */
const NAME_PATTERN = /^[A-Za-z0-9_-]{1,64}$/u;

/**
 * プロトタイプを持たない、既定値の対応を作る
 *
 * `__proto__`、`toString`、`constructor` と同名のカラムを既定値として持てるようにする。
 * 通常のオブジェクトでは `__proto__` への代入がプロトタイプの変更として扱われ、
 * `toString` などの継承したプロパティが既定値として見えてしまう。
 */
export function defaultsRecord<Value = Validated>(): Record<string, Value> {
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Object.create(null) は any を返す
  return Object.create(null) as Record<string, Value>;
}

/**
 * 既定値の対応に、指定したカラムの既定値があるかどうかを返す
 *
 * 既定値の対応はプロトタイプを持たないオブジェクトで作るが、ワーカーを経由した値や
 * 呼び出し側が渡した値は、プロトタイプを持つ通常のオブジェクトであることがある。
 * `toString` や `constructor` などの継承したプロパティを既定値と取り違えないよう、
 * 自身のプロパティだけを見る。
 */
export function hasDefaultValue(defaults: ColumnDefaults, name: string): boolean {
  return Object.hasOwn(defaults, name) && defaults[name] !== undefined;
}

/**
 * 既定値の対応を 1 つにまとめる
 *
 * `override` の値が `base` の値より優先する。`base` と `override` のどちらも、
 * すべてのカラム名を自身のプロパティとして持つ必要はない。
 */
export function mergeDefaults(
  base: ColumnDefaults,
  override: ColumnDefaults,
): Record<string, Validated> {
  const values = defaultsRecord();
  for (const source of [base, override]) {
    for (const [name, value] of Object.entries(source)) {
      // プロトタイプを持たないため、`__proto__` と同名のカラムも自身のプロパティになる
      values[name] = value;
    }
  }
  return values;
}

/**
 * 書き直しのときに Wasm へ渡せない既定値を、登録の時点で拒否する
 *
 * `binary` の既定値は、Parquet の書き直しで値を埋める経路がない。登録を許すと、
 * カラム追加のコミットで初めて失敗し、自動コミットが毎周期失敗し続ける。
 */
export function ensureRewritableDefaults(
  fields: readonly FieldDefinition[],
  defaults: ColumnDefaults,
): void {
  for (const field of fields) {
    if (hasDefaultValue(defaults, field.name) && field.type === "binary") {
      throw new RangeError(`binary default is not supported: column=${field.name}`);
    }
  }
}

/** カラムの既定値を検証し、カラム名ごとの対応にする */
export function defaultsOf(
  fields: readonly FieldDefinition[],
  defaults?: ColumnDefaults,
): Record<string, Validated> {
  const values = defaultsRecord();
  for (const [name, value] of Object.entries(defaults ?? {})) {
    const field = fields.find((candidate) => candidate.name === name);
    if (field === undefined) {
      throw new RangeError(`default value is given for an unknown column: column=${name}`);
    }
    const validated = validateDefault(field, value);
    if (validated !== undefined) {
      // プロトタイプを持たないため、`__proto__` と同名のカラムも自身のプロパティになる
      values[name] = validated;
    }
  }
  return values;
}

/**
 * 既定値を、ワーカーへ送る文字列の対応にする
 *
 * カラム名をキーにした通常のオブジェクトを返さないのは、`toString` などの継承した
 * プロパティが既定値として見えないようにするためである。
 */
export function wireDefaultsOf(
  fields: readonly FieldDefinition[],
  defaults: ColumnDefaults,
): Record<string, string> {
  const values = defaultsRecord<string>();
  for (const field of fields) {
    const value = hasDefaultValue(defaults, field.name) ? defaults[field.name] : undefined;
    if (value !== undefined) {
      if (field.type === "binary") {
        throw new RangeError(`binary default is not supported: column=${field.name}`);
      }
      values[field.name] = String(value);
    }
  }
  return values;
}

/** 既定値を検証し、保存に使う値にして返す。スキーマに合わない場合は例外を投げる */
export function validateDefault(field: FieldDefinition, value: unknown): Validated {
  if (value === null) {
    if (!field.nullable) {
      throw new RangeError(`default value is null for a non-nullable column: column=${field.name}`);
    }
    return undefined;
  }
  return validate(field, value);
}

/** Ake が時間 transform のソースとして追加するカラム名 */
export const PARTITION_COLUMN_NAME = "_ake_partition_start";

/**
 * Ake が予約しているカラム名
 *
 * Ake は保存したデータの一部を内部の情報から復元するため、同名のカラムがあると
 * ユーザーの値と衝突する。`partition_ms` と `partition_start_ms` は、以前の Hive 形式の
 * パスを DuckDB の hive_partitioning で読むときにカラムとして現れる。古いストアの
 * ファイルを読んでもユーザーのカラムと衝突しないよう、引き続き予約する。
 * SQL の識別子は大文字小文字を区別しないため、小文字に正規化して比較する。
 */
export const RESERVED_COLUMN_NAMES: ReadonlySet<string> = new Set([
  "partition_ms",
  "partition_start_ms",
  "_row_id",
  "_last_updated_sequence_number",
  PARTITION_COLUMN_NAME,
]);

/** NULL を許容するカラムのデータ型の末尾に付ける記号 */
const NULLABLE_SUFFIX = "?";

/** 32 bit 符号付き整数の最小値 */
const INT32_MIN = -2_147_483_648;

/** 32 bit 符号付き整数の最大値 */
const INT32_MAX = 2_147_483_647;

// Apache Iceberg Table Spec v3 の "Reserved Field IDs" 節では上位 200 個の ID が予約済み。
// 将来の仕様変更時には、Rust 側の ID 上限と合わせて見直す。
const MAX_FIELD_ID = INT32_MAX - 200;

/** 64 bit 符号付き整数のビット数 */
const INT64_BITS = 64;

/** 値のデータ型として使える文字列の一覧 */
const VALUE_TYPES: ReadonlySet<string> = new Set<ValueType>([
  "boolean",
  "int32",
  "int64",
  "timestamp",
  "date",
  "time",
  "float32",
  "float64",
  "binary",
  "string",
]);

/** 値が、値のデータ型を表す文字列かどうかを判定する */
function isValueType(value: unknown): value is ValueType {
  return typeof value === "string" && VALUE_TYPES.has(value);
}

/** エラーメッセージに載せるために、値の種類を短い文字列にする */
function describe(value: unknown): string {
  if (value === null) {
    return "null";
  }
  if (value instanceof Uint8Array) {
    return "Uint8Array";
  }
  if (Array.isArray(value)) {
    return "Array";
  }
  if (typeof value === "object") {
    return value.constructor.name;
  }
  return typeof value;
}

/**
 * テーブル名・ディレクトリ名として使える名前かどうかを検証する
 *
 * どのストレージでもそのままファイル名として使えるように、
 * 1 文字以上 64 文字以下の ASCII 英数字・`_`・`-` だけを許可する。
 */
export function validateName(kind: string, name: string): void {
  if (typeof name !== "string" || !NAME_PATTERN.test(name)) {
    throw new RangeError(
      `invalid ${kind}: expected 1 to 64 characters of [A-Za-z0-9_-], actual=${JSON.stringify(name)}`,
    );
  }
}

/** スキーマを検証し、カラムの並びにする */
export function fieldsOf(schema: Schema): FieldDefinition[] {
  const fields: FieldDefinition[] = [];
  for (const [name, columnType] of Object.entries(schema)) {
    if (name === "") {
      throw new RangeError("invalid column name: expected a non-empty string, actual=''");
    }
    if (RESERVED_COLUMN_NAMES.has(name.toLowerCase())) {
      throw new RangeError(
        `invalid column name: name is reserved by Ake: column=${JSON.stringify(name)}`,
      );
    }
    const text: unknown = columnType;
    const nullable = typeof text === "string" && text.endsWith(NULLABLE_SUFFIX);
    const type = nullable ? text.slice(0, -NULLABLE_SUFFIX.length) : text;
    if (!isValueType(type)) {
      throw new TypeError(
        `invalid column type: column=${name}, expected one of ${[...VALUE_TYPES].join("|")} with an optional "?" suffix, actual=${JSON.stringify(columnType)}`,
      );
    }
    fields.push({ name, type, nullable });
  }
  if (fields.length === 0) {
    throw new RangeError("invalid schema: expected at least one column, actual=0");
  }
  return fields;
}

/** 値がカラムのデータ型に合わないことを表すエラーを作る */
function typeMismatch(field: FieldDefinition, expected: string, value: unknown): TypeError {
  return new TypeError(
    `invalid value: column=${field.name}, type=${field.type}, expected ${expected}, actual=${describe(value)}`,
  );
}

/**
 * 値がカラムのデータ型に合うことを確かめ、保持する形にして返す
 *
 * NULL を許容するカラムでは、null と undefined を NULL として扱い undefined を返す。
 */
function validate(field: FieldDefinition, value: unknown): Validated {
  if (field.nullable && (value === null || value === undefined)) {
    return undefined;
  }
  switch (field.type) {
    case "boolean": {
      if (typeof value !== "boolean") {
        throw typeMismatch(field, "boolean", value);
      }
      return value;
    }
    case "int32":
    case "date": {
      if (typeof value !== "number" || !Number.isInteger(value)) {
        throw typeMismatch(field, "an integer number", value);
      }
      if (value < INT32_MIN || value > INT32_MAX) {
        throw new RangeError(
          `value out of range: column=${field.name}, expected ${INT32_MIN} to ${INT32_MAX}, actual=${value}`,
        );
      }
      return value;
    }
    case "int64":
    case "timestamp":
    case "time": {
      // timestamp は UTC のマイクロ秒、time は真夜中からのマイクロ秒を表す。
      // int64 と同じ 64 bit 符号付き整数の範囲だけを受け付ける
      if (typeof value !== "bigint") {
        throw typeMismatch(field, "bigint", value);
      }
      if (BigInt.asIntN(INT64_BITS, value) !== value) {
        throw new RangeError(
          `value out of range: column=${field.name}, expected a 64 bit signed integer, actual=${value}`,
        );
      }
      return value;
    }
    case "float32":
    case "float64": {
      if (typeof value !== "number") {
        throw typeMismatch(field, "number", value);
      }
      return value;
    }
    case "binary": {
      if (!(value instanceof Uint8Array)) {
        throw typeMismatch(field, "Uint8Array", value);
      }
      // 追加した後に呼び出し側が書き換えても影響を受けないよう、コピーを保持する
      return new Uint8Array(value);
    }
    case "string": {
      if (typeof value !== "string") {
        throw typeMismatch(field, "string", value);
      }
      return value;
    }
  }
}

/**
 * 値の並びと有効フラグを、ワーカーへ送るカラム 1 つ分のデータにまとめる
 *
 * 有効フラグが不要な場合は省略する。エンジンは省略を全行有効として扱う。
 */
function withValidity(column: ColumnValues, validity: Uint8Array | undefined): ColumnData {
  if (validity === undefined) {
    return column;
  }
  return { ...column, validity };
}

/**
 * 検証済みの値の並びを、ワーカーへ送るカラム 1 つ分のデータにする
 *
 * NULL の行には、内容が保存されない仮の値 (0 や空文字列) を入れる。
 * NULL を許容するカラムでは、値と同じ添字ループで有効フラグを書く。NULL の行が
 * 1 つもない場合は有効フラグを省略する (エンジンは省略を全行有効として扱う)。
 * `Array.from` のコールバック呼び出しとイテレータの生成を避けるため、データ型ごとに
 * 添字ループ 1 回で、値と有効フラグを作る。
 */
function columnOf(field: FieldDefinition, values: readonly Validated[]): ColumnData {
  const { length } = values;
  // NULL を許容するカラムだけ、行数分の有効フラグを用意する。NULL の行は 0 のままにする
  const validity = field.nullable ? new Uint8Array(length) : undefined;
  // NULL の行があったかどうか。1 つもなければ有効フラグを省略する
  let hasNull = false;
  switch (field.type) {
    case "boolean": {
      const packed = new Uint8Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (value === true) {
          packed[index] = 1;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "boolean", values: packed }, hasNull ? validity : undefined);
    }
    case "int32":
    case "date": {
      const packed = new Int32Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (typeof value === "number") {
          packed[index] = value;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity(
        { type: field.type === "date" ? "date" : "int32", values: packed },
        hasNull ? validity : undefined,
      );
    }
    case "int64": {
      const packed = new BigInt64Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (typeof value === "bigint") {
          packed[index] = value;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "int64", values: packed }, hasNull ? validity : undefined);
    }
    case "timestamp":
    case "time": {
      // timestamp と time は int64 と同じ 8 バイトの bigint で、
      // エンジンへはそれぞれ TIMESTAMP と TIME のカラムとして渡す
      const packed = new BigInt64Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (typeof value === "bigint") {
          packed[index] = value;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity(
        { type: field.type === "time" ? "time" : "timestamp", values: packed },
        hasNull ? validity : undefined,
      );
    }
    case "float32": {
      const packed = new Float32Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (typeof value === "number") {
          // Float32Array への代入では、値が 32 bit に丸められる
          packed[index] = value;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "float32", values: packed }, hasNull ? validity : undefined);
    }
    case "float64": {
      const packed = new Float64Array(length);
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        if (typeof value === "number") {
          packed[index] = value;
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "float64", values: packed }, hasNull ? validity : undefined);
    }
    case "binary": {
      const packed: Uint8Array[] = [];
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        // 非 NULL のバイト列は、validate がコピーしたものをそのまま渡す
        if (value instanceof Uint8Array) {
          packed.push(value);
        } else {
          packed.push(new Uint8Array());
        }
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "binary", values: packed }, hasNull ? validity : undefined);
    }
    case "string": {
      const packed: string[] = [];
      for (let index = 0; index < length; index += 1) {
        const value = values[index];
        packed.push(typeof value === "string" ? value : "");
        if (validity !== undefined) {
          if (value === undefined) {
            hasNull = true;
          } else {
            validity[index] = 1;
          }
        }
      }
      return withValidity({ type: "string", values: packed }, hasNull ? validity : undefined);
    }
  }
}

/** NULL を許容しないカラムの、カラムの並びの中での添字と定義 */
interface RequiredColumn {
  readonly index: number;
  readonly field: FieldDefinition;
}

/**
 * 行を溜めて、カラム単位のデータへまとめるバッファ
 *
 * 行を追加するたびにワーカーへ送ると 1 行ごとにメッセージが発生してしまうため、
 * ここで溜めてからまとめて送る。
 */
export class RowBuffer {
  readonly #fields: readonly FieldDefinition[];
  /** カラム名から、カラムの並びの中での添字への対応 */
  readonly #indices: ReadonlyMap<string, number>;
  /** NULL を許容しないカラム */
  readonly #required: readonly RequiredColumn[];
  /** 値を省略したときに使う既定値。キーはカラムの名前である */
  readonly #defaults: ReadonlyMap<string, Validated>;
  /** 1 行分の検証済みの値を書き込む作業領域。行ごとに配列を作らずに使い回す */
  readonly #scratch: Validated[];
  /** カラムごとの、検証済みの値の並び */
  #columns: Validated[][];
  #rowCount = 0;

  constructor(
    fields: readonly FieldDefinition[],
    defaults: ReadonlyMap<string, Validated> = new Map(),
  ) {
    this.#fields = fields;
    this.#defaults = defaults;
    const indices = new Map<string, number>();
    const required: RequiredColumn[] = [];
    const columns: Validated[][] = [];
    const scratch: Validated[] = [];
    for (const [index, field] of fields.entries()) {
      indices.set(field.name, index);
      if (!field.nullable) {
        required.push({ index, field });
      }
      columns.push([]);
      scratch.push(undefined);
    }
    this.#indices = indices;
    this.#required = required;
    this.#columns = columns;
    this.#scratch = scratch;
  }

  /** 溜まっている行数 */
  get rowCount(): number {
    return this.#rowCount;
  }

  /**
   * 行を 1 つ追加する
   *
   * 値がスキーマに合わない場合は例外を投げ、その行は一切追加しない。
   * 行はプレーンオブジェクトとし、自身の列挙可能なプロパティだけを読む。プロトタイプ上の
   * プロパティと、列挙できないプロパティは読まない。スキーマにないプロパティは無視する。
   * 値の検証はカラムの並び順ではなく、プロパティのキーの順に行う。その後に、スキーマの
   * 並び順で、足りない NULL を許容しないカラムを検証する。
   *
   * NULL を許容するカラムは、null または undefined を渡すか、プロパティごと省略すると
   * NULL になる。NULL を許容しないカラムを省略した場合は、既定値があればそれを使い、
   * 無ければ例外を投げる。既定値は NULL を許容するカラムの省略には使わない。
   */
  append(row: Readonly<Record<string, unknown>>): void {
    const fields = this.#fields;
    const indices = this.#indices;
    const required = this.#required;
    const scratch = this.#scratch;
    // 前の行に渡した値が残らないよう、すべて NULL として初期化する
    // oxlint-disable-next-line unicorn/no-useless-undefined -- undefined で全カラムを NULL に戻す
    scratch.fill(undefined);
    // 自身の列挙可能なプロパティだけを読み、スキーマにあるカラムだけを検証する
    const names = Object.keys(row);
    // oxlint-disable-next-line typescript/prefer-for-of -- 行ごとのイテレータ生成を避ける
    for (let position = 0; position < names.length; position += 1) {
      const name = names[position];
      if (name === undefined) {
        // Object.keys の結果は詰まっているため通常は到達しない。念のため打ち切る
        break;
      }
      const index = indices.get(name);
      // スキーマにないプロパティは無視する
      if (index !== undefined) {
        const field = fields[index];
        if (field !== undefined) {
          const value = row[name];
          // NULL を許容するカラムの NULL は、型の判定をせずに NULL のままにする
          if (!field.nullable || (value !== null && value !== undefined)) {
            scratch[index] = validate(field, value);
          }
        }
      }
    }
    // 足りない NULL を許容しないカラムは、undefined を渡した場合と同じ例外にする。
    // 途中で例外を投げても、カラムへは 1 つも追加していないため行は追加されない
    // oxlint-disable-next-line typescript/prefer-for-of -- 行ごとのイテレータ生成を避ける
    for (let position = 0; position < required.length; position += 1) {
      const entry = required[position];
      if (entry !== undefined && scratch[entry.index] === undefined) {
        const fallback = this.#defaults.get(entry.field.name);
        if (fallback === undefined) {
          // oxlint-disable-next-line unicorn/no-useless-undefined -- undefined を渡した場合と同じエラーにする
          validate(entry.field, undefined);
        } else {
          scratch[entry.index] = fallback;
        }
      }
    }
    // すべての値を検証できたため、カラムの末尾へ追加する
    const columns = this.#columns;
    for (let index = 0; index < columns.length; index += 1) {
      const column = columns[index];
      if (column !== undefined) {
        column.push(scratch[index]);
      }
    }
    this.#rowCount += 1;
  }

  /** 溜まっている行をカラム単位のデータとして取り出し、バッファを空にする */
  take(): ColumnData[] {
    const columns = this.#fields.map((field, index) => columnOf(field, this.#columns[index] ?? []));
    this.#columns = this.#fields.map(() => []);
    this.#rowCount = 0;
    // 取り出した後に、直前の行の値への参照を作業領域に残さない
    // oxlint-disable-next-line unicorn/no-useless-undefined -- undefined で全カラムを NULL に戻す
    this.#scratch.fill(undefined);
    return columns;
  }
}

/** バッチのカラム 1 つ分を検証し、ワーカーへ送る形 (呼び出し側の配列のコピー) にする */
function columnFromValues(field: FieldDefinition, values: unknown): ColumnData {
  // NULL を表せるのは通常の配列だけである。型付き配列が渡された場合は NULL のない並びとして扱う
  if (Array.isArray(values)) {
    const items: readonly unknown[] = values;
    return columnOf(
      field,
      items.map((value) => validate(field, value)),
    );
  }
  switch (field.type) {
    case "int32": {
      if (!(values instanceof Int32Array)) {
        throw typeMismatch(field, "Int32Array", values);
      }
      return { type: "int32", values: new Int32Array(values) };
    }
    case "date": {
      if (!(values instanceof Int32Array)) {
        throw typeMismatch(field, "Int32Array", values);
      }
      return { type: "date", values: new Int32Array(values) };
    }
    case "int64": {
      if (!(values instanceof BigInt64Array)) {
        throw typeMismatch(field, "BigInt64Array", values);
      }
      return { type: "int64", values: new BigInt64Array(values) };
    }
    case "timestamp": {
      if (!(values instanceof BigInt64Array)) {
        throw typeMismatch(field, "BigInt64Array", values);
      }
      return { type: "timestamp", values: new BigInt64Array(values) };
    }
    case "time": {
      if (!(values instanceof BigInt64Array)) {
        throw typeMismatch(field, "BigInt64Array", values);
      }
      return { type: "time", values: new BigInt64Array(values) };
    }
    case "float32": {
      if (!(values instanceof Float32Array)) {
        throw typeMismatch(field, "Float32Array", values);
      }
      return { type: "float32", values: new Float32Array(values) };
    }
    case "float64": {
      if (!(values instanceof Float64Array)) {
        throw typeMismatch(field, "Float64Array", values);
      }
      return { type: "float64", values: new Float64Array(values) };
    }
    case "boolean":
    case "binary":
    case "string": {
      throw typeMismatch(field, `an array of ${field.type}`, values);
    }
  }
}

/**
 * バッチが、指定したカラムの値を自身のプロパティとして持つかどうかを返す
 *
 * `toString`、`constructor`、`__proto__` と同名のカラムを省略した場合、通常の
 * オブジェクトでは `Object.prototype` の継承したプロパティが見えてしまう。
 * `undefined` は、従来どおり値を省略したのと同じ扱いにする。
 */
function batchHasField(batch: Readonly<Record<string, unknown>>, name: string): boolean {
  return Object.hasOwn(batch, name) && batch[name] !== undefined;
}

/**
 * バッチを検証し、カラム単位のデータにする
 *
 * 行数が揃っていない場合や、値の並びがスキーマに合わない場合は例外を投げる。
 *
 * カラムを省略したかどうかは、バッチが自身のプロパティとして持つかどうかで判定する。
 * `toString` などの継承したプロパティを値と取り違えたり、`undefined` を明示した値を
 * 値ありとして扱ったりしない。
 */
export function columnsFromBatch(
  fields: readonly FieldDefinition[],
  batch: Readonly<Record<string, unknown>>,
  defaults: ReadonlyMap<string, Validated> = new Map(),
): { rowCount: number; columns: ColumnData[] } {
  // 行数は、値が渡されたカラムの長さから決める
  let rowCount = 0;
  for (const field of fields) {
    const values = batchHasField(batch, field.name) ? batch[field.name] : undefined;
    if (typeof values === "object" && values !== null) {
      const length: unknown = Reflect.get(values, "length");
      if (typeof length === "number") {
        rowCount = length;
        break;
      }
    }
  }
  const columns = fields.map((field) => {
    const values = batchHasField(batch, field.name) ? batch[field.name] : undefined;
    if (values !== undefined) {
      return columnFromValues(field, values);
    }
    // 値を省略したカラムは、NULL を許容しない場合だけ既定値で埋める。NULL を許容する
    // カラムは、既定値があっても省略を NULL として扱う。行の追加と同じ規則にする
    if (!field.nullable) {
      const fallback = defaults.get(field.name);
      if (fallback !== undefined) {
        return columnOf(
          field,
          Array.from({ length: rowCount }, () => fallback),
        );
      }
      // oxlint-disable-next-line unicorn/no-useless-undefined -- undefined を渡した場合と同じエラーにする
      validate(field, undefined);
    }
    return columnOf(field, Array.from({ length: rowCount }));
  });
  for (const [index, column] of columns.entries()) {
    if (column.values.length !== rowCount) {
      throw new RangeError(
        `row count mismatch: column=${fields[index]?.name}, expected=${rowCount}, actual=${column.values.length}`,
      );
    }
  }
  return { rowCount, columns };
}

/** カラム単位のデータのうち、ワーカーへ所有権ごと渡せるバッファを集める */
export function transferablesOf(columns: readonly ColumnData[]): ArrayBufferLike[] {
  const buffers: ArrayBufferLike[] = [];
  for (const column of columns) {
    if (column.type === "binary") {
      for (const value of column.values) {
        buffers.push(value.buffer);
      }
    } else if (column.type !== "string") {
      buffers.push(column.values.buffer);
    }
    if (column.validity !== undefined) {
      buffers.push(column.validity.buffer);
    }
  }
  return buffers;
}

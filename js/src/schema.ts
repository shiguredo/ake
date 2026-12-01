// テーブルのスキーマと、行やバッチをカラム単位のデータへ変換する処理を定義する。

/** 値のデータ型 */
export type ValueType = "boolean" | "int32" | "int64" | "float32" | "float64" | "binary" | "string";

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
  : Type extends "int64"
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
    : Type extends "int64"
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

/** カラム 1 つ分の定義 */
export interface FieldDefinition {
  readonly name: string;
  readonly type: ValueType;
  /** NULL を許容するかどうか */
  readonly nullable: boolean;
}

/** ワーカーへ送るカラム 1 つ分の値の並び。真偽値は 1 値 1 バイト (0 または 1) で表す */
type ColumnValues =
  | { readonly type: "boolean"; readonly values: Uint8Array }
  | { readonly type: "int32"; readonly values: Int32Array }
  | { readonly type: "int64"; readonly values: BigInt64Array }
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
type Validated = boolean | number | bigint | string | Uint8Array | undefined;

/** テーブル名・セッション名・ディレクトリ名として使える名前の形式 */
const NAME_PATTERN = /^[A-Za-z0-9_-]{1,64}$/u;

/** NULL を許容するカラムのデータ型の末尾に付ける記号 */
const NULLABLE_SUFFIX = "?";

/** 32 bit 符号付き整数の最小値 */
const INT32_MIN = -2_147_483_648;

/** 32 bit 符号付き整数の最大値 */
const INT32_MAX = 2_147_483_647;

/** 64 bit 符号付き整数のビット数 */
const INT64_BITS = 64;

/** 値のデータ型として使える文字列の一覧 */
const VALUE_TYPES: ReadonlySet<string> = new Set<ValueType>([
  "boolean",
  "int32",
  "int64",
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
 * テーブル名・セッション名・ディレクトリ名として使える名前かどうかを検証する
 *
 * どのストレージでもそのままファイル名として使えるように、
 * 1 文字以上 64 文字以下の ASCII 英数字・`_`・`-` だけを許可する。
 */
export function validateName(kind: string, name: string): void {
  if (!NAME_PATTERN.test(name)) {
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
    case "int32": {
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
    case "int64": {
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
 * 検証済みの値の並びを、ワーカーへ送るカラム 1 つ分のデータにする
 *
 * NULL の行には、内容が保存されない仮の値 (0 や空文字列) を入れる。
 * NULL を許容するカラムには、NULL の行がなくても有効フラグを付ける。
 */
function columnOf(field: FieldDefinition, values: readonly Validated[]): ColumnData {
  const validity = field.nullable
    ? { validity: Uint8Array.from(values, (value) => Number(value !== undefined)) }
    : {};
  switch (field.type) {
    case "boolean": {
      return {
        type: "boolean",
        values: Uint8Array.from(values, (value) => Number(value === true)),
        ...validity,
      };
    }
    case "int32": {
      return {
        type: "int32",
        values: Int32Array.from(values, (value) => (typeof value === "number" ? value : 0)),
        ...validity,
      };
    }
    case "int64": {
      return {
        type: "int64",
        values: BigInt64Array.from(values, (value) => (typeof value === "bigint" ? value : 0n)),
        ...validity,
      };
    }
    case "float32": {
      return {
        type: "float32",
        values: Float32Array.from(values, (value) => (typeof value === "number" ? value : 0)),
        ...validity,
      };
    }
    case "float64": {
      return {
        type: "float64",
        values: Float64Array.from(values, (value) => (typeof value === "number" ? value : 0)),
        ...validity,
      };
    }
    case "binary": {
      return {
        type: "binary",
        values: values.map((value) => (value instanceof Uint8Array ? value : new Uint8Array())),
        ...validity,
      };
    }
    case "string": {
      return {
        type: "string",
        values: values.map((value) => (typeof value === "string" ? value : "")),
        ...validity,
      };
    }
  }
}

/**
 * 行を溜めて、カラム単位のデータへまとめるバッファ
 *
 * 行を追加するたびにワーカーへ送ると 1 行ごとにメッセージが発生してしまうため、
 * ここで溜めてからまとめて送る。
 */
export class RowBuffer {
  readonly #fields: readonly FieldDefinition[];
  /** カラムごとの、検証済みの値の並び */
  #columns: Validated[][];
  #rowCount = 0;

  constructor(fields: readonly FieldDefinition[]) {
    this.#fields = fields;
    this.#columns = fields.map(() => []);
  }

  /** 溜まっている行数 */
  get rowCount(): number {
    return this.#rowCount;
  }

  /**
   * 行を 1 つ追加する
   *
   * 値がスキーマに合わない場合は例外を投げ、その行は一切追加しない。
   * NULL を許容するカラムは、null または undefined を渡すか、プロパティごと省略すると
   * NULL になる。
   */
  append(row: Readonly<Record<string, unknown>>): void {
    // 途中のカラムで失敗しても中途半端に追加されないよう、先にすべての値を検証する
    const values = this.#fields.map((field) => validate(field, row[field.name]));
    for (const [index, value] of values.entries()) {
      this.#columns[index]?.push(value);
    }
    this.#rowCount += 1;
  }

  /** 溜まっている行をカラム単位のデータとして取り出し、バッファを空にする */
  take(): ColumnData[] {
    const columns = this.#fields.map((field, index) => columnOf(field, this.#columns[index] ?? []));
    this.#columns = this.#fields.map(() => []);
    this.#rowCount = 0;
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
    case "int64": {
      if (!(values instanceof BigInt64Array)) {
        throw typeMismatch(field, "BigInt64Array", values);
      }
      return { type: "int64", values: new BigInt64Array(values) };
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
 * バッチを検証し、カラム単位のデータにする
 *
 * 行数が揃っていない場合や、値の並びがスキーマに合わない場合は例外を投げる。
 */
export function columnsFromBatch(
  fields: readonly FieldDefinition[],
  batch: Readonly<Record<string, unknown>>,
): { rowCount: number; columns: ColumnData[] } {
  const columns = fields.map((field) => columnFromValues(field, batch[field.name]));
  const rowCount = columns[0]?.values.length ?? 0;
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

// oxlint-disable max-classes-per-file -- クライアントとそのエラーを同じモジュールに置く
//
// Iceberg REST Catalog のクライアント。
//
// /v1/config の取得、名前空間とテーブルの読み書き、updateTable によるコミットを
// 行う。テーブルの metadata をどう組み立てるか、どの更新を送るかの判断は
// 呼び出し側に残す。認証と HTTP の送信は差し替えられるようにする。
//
// 根拠: Apache Iceberg REST Catalog OpenAPI 仕様の /v1/config、
// /v1/{prefix}/namespaces、/v1/{prefix}/namespaces/{namespace}/tables の各
// エンドポイント。仕様は将来変更される可能性がある。

import type { AuthRequest, RequestAuth } from "./auth.ts";
import { defaultFetch } from "./http.ts";
import type { FetchLike } from "./http.ts";
import {
  commitTableRequestToJson,
  createTableRequestToJson,
  IcebergRestProtocolError,
  parseCatalogConfig,
  parseCommitTableResponse,
  parseLoadTableResult,
} from "./iceberg_rest_types.ts";
import type {
  CatalogConfig,
  CommitTableRequest,
  CommitTableResponse,
  CreateTableRequest,
  LoadTableResult,
} from "./iceberg_rest_types.ts";
import { parseJson, stringifyJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import { encodeNamespacePath, encodePathSegment, encodeQueryValue } from "./uri.ts";

/** Iceberg REST Catalog クライアントの接続設定 */
export interface IcebergRestCatalogClientOptions {
  /** カタログの URI。例: https://catalog.example.com */
  readonly uri: string;
  /** warehouse の指定。カタログによっては必要 */
  readonly warehouse?: string;
  /** 認証プロバイダー。省略した場合は認証ヘッダーを付けない */
  readonly auth?: RequestAuth;
  /** 送信に使う fetch。省略した場合は既定の fetch */
  readonly fetch?: FetchLike;
  /** 中断するためのシグナル */
  readonly signal?: AbortSignal;
}

/** テーブルの操作で使う指定 */
export interface TableRequestOptions {
  /** ストレージの認証情報を要求するか */
  readonly accessDelegation?: "vended-credentials";
}

/** updateTable の指定 */
export interface UpdateTableOptions {
  /** 同じコミットを再送するときに使うキー */
  readonly idempotencyKey?: string;
}

/** Iceberg REST Catalog のエラーの種類 */
export type IcebergRestCatalogErrorKind =
  | "notFound"
  | "unauthorized"
  | "forbidden"
  | "invalid"
  | "conflict"
  | "server"
  | "unknown";

/** カタログの HTTP の要求が失敗したことを表す例外 */
export class IcebergRestCatalogError extends Error {
  /** HTTP の状態 */
  readonly status: number;
  /** Iceberg のエラー応答の type。取れない場合は undefined */
  readonly errorType: string | undefined;
  /** Iceberg のエラー応答の code。取れない場合は undefined */
  readonly errorCode: string | undefined;
  /** 状態から分類した種類 */
  readonly kind: IcebergRestCatalogErrorKind;

  constructor(
    status: number,
    kind: IcebergRestCatalogErrorKind,
    errorType: string | undefined,
    errorCode: string | undefined,
    message: string,
  ) {
    super(message);
    this.name = "IcebergRestCatalogError";
    this.status = status;
    this.kind = kind;
    this.errorType = errorType;
    this.errorCode = errorCode;
  }
}

/** エラー応答から取り出す値 */
interface CatalogErrorBody {
  readonly message?: string;
  readonly type?: string;
  readonly code?: string;
}

/** HTTP の状態からエラーの種類を決める */
function kindOfStatus(status: number): IcebergRestCatalogErrorKind {
  if (status === 400 || status === 422) {
    return "invalid";
  }
  if (status === 401) {
    return "unauthorized";
  }
  if (status === 403) {
    return "forbidden";
  }
  if (status === 404) {
    return "notFound";
  }
  if (status === 409) {
    return "conflict";
  }
  if (status >= 500) {
    return "server";
  }
  return "unknown";
}

/** エラー応答の JSON から値を取り出す。読めない場合は空を返す */
function errorBodyOf(text: string): CatalogErrorBody {
  if (text === "") {
    return {};
  }
  let value: JsonValue;
  try {
    value = parseJson(text);
  } catch {
    return {};
  }
  if (!isJsonObject(value)) {
    return {};
  }
  const { error } = value;
  if (!isJsonObject(error)) {
    return {};
  }
  const { message } = error;
  const { type } = error;
  const { code } = error;
  return {
    ...(typeof message === "string" ? { message } : {}),
    ...(typeof type === "string" ? { type } : {}),
    ...(typeof code === "string" ? { code } : {}),
  };
}

/** JSON の値がオブジェクトかどうか */
function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** 失敗した応答から例外を作る */
export function icebergRestCatalogErrorOfResponse(
  status: number,
  text: string,
): IcebergRestCatalogError {
  const body = errorBodyOf(text);
  const kind = kindOfStatus(status);
  const details = [
    `status=${status}`,
    ...(body.type === undefined ? [] : [`type=${body.type}`]),
    ...(body.message === undefined ? [] : [`message=${body.message}`]),
  ].join(", ");
  return new IcebergRestCatalogError(
    status,
    kind,
    body.type,
    body.code,
    `REST catalog request failed: ${details}`,
  );
}

/** カタログの URI を、末尾のスラッシュを除いた絶対 URL にする */
export function icebergRestCatalogBaseUri(uri: string): string {
  const url = new URL(uri);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError(`unsupported catalog URI protocol: protocol=${url.protocol}`);
  }
  if (url.search !== "" || url.hash !== "") {
    throw new TypeError("catalog URI must not have a query or fragment");
  }
  const path = url.pathname === "/" ? "" : url.pathname.replace(/\/+$/u, "");
  return `${url.origin}${path}`;
}

/** prefix 付きのエンドポイントの URL を作る */
export function icebergRestCatalogUrl(baseUri: string, prefix: string, path: string): string {
  const trimmedPrefix = prefix.replaceAll(/^\/+|\/+$/gu, "");
  const prefixPart = trimmedPrefix === "" ? "" : `${trimmedPrefix}/`;
  return `${baseUri}/v1/${prefixPart}${path}`;
}

/** 設定を取得するエンドポイントの URL を作る */
export function icebergRestCatalogConfigUrl(
  baseUri: string,
  warehouse: string | undefined,
): string {
  const query = warehouse === undefined ? "" : `?warehouse=${encodeQueryValue(warehouse)}`;
  return `${baseUri}/v1/config${query}`;
}

/** 名前空間の指定を検査する */
function validateNamespace(namespace: readonly string[]): void {
  if (!Array.isArray(namespace) || namespace.length === 0) {
    throw new TypeError("namespace must have at least one level");
  }
  for (const part of namespace) {
    if (typeof part !== "string" || part === "") {
      throw new TypeError("namespace levels must be non-empty strings");
    }
  }
}

/** テーブル名を検査する */
function validateTableName(table: string): void {
  if (typeof table !== "string" || table === "") {
    throw new TypeError("table name must not be empty");
  }
}

/** Iceberg REST Catalog のクライアント */
export class IcebergRestCatalogClient {
  #baseUri: string;
  readonly #warehouse: string | undefined;
  readonly #auth: RequestAuth | undefined;
  readonly #fetch: FetchLike;
  readonly #signal: AbortSignal | undefined;
  #prefix = "";
  #config: CatalogConfig = { defaults: {}, overrides: {} };

  constructor(options: IcebergRestCatalogClientOptions) {
    this.#baseUri = icebergRestCatalogBaseUri(options.uri);
    this.#warehouse = options.warehouse;
    this.#auth = options.auth;
    this.#fetch = options.fetch ?? defaultFetch;
    this.#signal = options.signal;
  }

  /**
   * カタログに接続し、設定を取得する
   *
   * /v1/config の overrides にある prefix と URI を、以降の要求に使う。
   */
  static async connect(
    options: IcebergRestCatalogClientOptions,
  ): Promise<IcebergRestCatalogClient> {
    const client = new IcebergRestCatalogClient(options);
    await client.#refreshConfig();
    return client;
  }

  /** サーバーが返した設定 */
  get config(): CatalogConfig {
    return this.#config;
  }

  /** 設定を取得して prefix と URI を反映する */
  async #refreshConfig(): Promise<void> {
    const url = icebergRestCatalogConfigUrl(this.#baseUri, this.#warehouse);
    const response = await this.#send("GET", url);
    const value = await this.#readJson(response);
    const config = parseCatalogConfig(value);
    this.#config = config;
    const prefix = config.overrides["prefix"] ?? config.defaults["prefix"];
    if (prefix !== undefined) {
      this.#prefix = prefix.replaceAll(/^\/+|\/+$/gu, "");
    }
    const { uri } = config.overrides;
    if (uri !== undefined) {
      this.#baseUri = icebergRestCatalogBaseUri(uri);
    }
  }

  /** 設定の取得後に、prefix 付きのエンドポイントの URL を作る */
  #urlOf(path: string): string {
    return icebergRestCatalogUrl(this.#baseUri, this.#prefix, path);
  }

  /** 名前空間のパスを作る */
  #namespacePath(namespace: readonly string[]): string {
    return `namespaces/${encodeNamespacePath(namespace)}`;
  }

  /** テーブルのパスを作る */
  #tablePath(namespace: readonly string[], table: string): string {
    return `${this.#namespacePath(namespace)}/tables/${encodePathSegment(table)}`;
  }

  /** 応答の本文を JSON として読む */
  async #readJson(response: Response): Promise<JsonValue> {
    const text = await response.text();
    try {
      return parseJson(text);
    } catch (error) {
      throw new IcebergRestProtocolError(
        `catalog response is not valid JSON: status=${response.status}, cause=${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  /** リクエストを送る。失敗した応答は IcebergRestCatalogError にする */
  async #send(
    method: string,
    url: string,
    body?: string,
    extraHeaders: Readonly<Record<string, string>> = {},
  ): Promise<Response> {
    let headers: Record<string, string> = {
      accept: "application/json",
      ...extraHeaders,
    };
    if (body !== undefined) {
      headers = { ...headers, "content-type": "application/json" };
    }
    if (this.#auth !== undefined) {
      const request: AuthRequest = {
        method,
        url,
        headers,
        ...(body === undefined ? {} : { body }),
      };
      const authHeaders = await this.#auth.authorize(request);
      headers = { ...headers, ...authHeaders };
    }
    const response = await this.#fetch(url, {
      method,
      headers,
      ...(body === undefined ? {} : { body }),
      ...(this.#signal === undefined ? {} : { signal: this.#signal }),
    });
    if (!response.ok) {
      const text = method === "HEAD" ? "" : await response.text();
      throw icebergRestCatalogErrorOfResponse(response.status, text);
    }
    return response;
  }

  /** 名前空間が存在するか */
  async namespaceExists(namespace: readonly string[]): Promise<boolean> {
    validateNamespace(namespace);
    const url = this.#urlOf(this.#namespacePath(namespace));
    try {
      await this.#send("HEAD", url);
      return true;
    } catch (error) {
      if (error instanceof IcebergRestCatalogError && error.status === 404) {
        return false;
      }
      throw error;
    }
  }

  /** 名前空間を作る */
  async createNamespace(
    namespace: readonly string[],
    properties: Readonly<Record<string, string>> = {},
  ): Promise<void> {
    validateNamespace(namespace);
    const body = stringifyJson({
      namespace: [...namespace],
      ...(Object.keys(properties).length === 0 ? {} : { properties }),
    });
    await this.#send("POST", this.#urlOf("namespaces"), body);
  }

  /** テーブルを読み込む */
  async loadTable(
    namespace: readonly string[],
    table: string,
    options: TableRequestOptions = {},
  ): Promise<LoadTableResult> {
    validateNamespace(namespace);
    validateTableName(table);
    const extraHeaders =
      options.accessDelegation === undefined
        ? {}
        : { "x-iceberg-access-delegation": options.accessDelegation };
    const response = await this.#send(
      "GET",
      this.#urlOf(this.#tablePath(namespace, table)),
      undefined,
      extraHeaders,
    );
    return parseLoadTableResult(await this.#readJson(response));
  }

  /** テーブルを作る */
  async createTable(
    namespace: readonly string[],
    request: CreateTableRequest,
  ): Promise<LoadTableResult> {
    validateNamespace(namespace);
    const response = await this.#send(
      "POST",
      this.#urlOf(`${this.#namespacePath(namespace)}/tables`),
      stringifyJson(createTableRequestToJson(request)),
    );
    return parseLoadTableResult(await this.#readJson(response));
  }

  /** テーブルを更新する */
  async updateTable(
    namespace: readonly string[],
    table: string,
    request: CommitTableRequest,
    options: UpdateTableOptions = {},
  ): Promise<CommitTableResponse> {
    validateNamespace(namespace);
    validateTableName(table);
    const extraHeaders =
      options.idempotencyKey === undefined ? {} : { "idempotency-key": options.idempotencyKey };
    const response = await this.#send(
      "POST",
      this.#urlOf(this.#tablePath(namespace, table)),
      stringifyJson(commitTableRequestToJson(request)),
      extraHeaders,
    );
    return parseCommitTableResponse(await this.#readJson(response));
  }
}

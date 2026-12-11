// テーブルへ行を追加する公開 API を定義する。

import { RowBuffer, columnsFromBatch } from "./schema.ts";
import type {
  BatchOf,
  ColumnData,
  ColumnDefaults,
  FieldDefinition,
  RowOf,
  Schema,
} from "./schema.ts";

/** カラム単位のデータをワーカーへ送る関数 */
export type SendColumns = (table: string, rowCount: number, columns: ColumnData[]) => void;

/**
 * テーブル
 *
 * `Store.table()` で取得する。追加した行はコミットするまで永続化されない。
 */
export class Table<TableSchema extends Schema> {
  /** テーブルの名前 */
  readonly name: string;
  readonly #fields: readonly FieldDefinition[];
  readonly #defaults: ColumnDefaults;
  readonly #buffer: RowBuffer;
  readonly #send: SendColumns;
  readonly #batchRows: () => number;
  readonly #ensureOpen: () => void;

  /** @internal `Store.table()` から呼び出す */
  constructor(
    name: string,
    fields: readonly FieldDefinition[],
    defaults: ColumnDefaults,
    batchRows: () => number,
    send: SendColumns,
    ensureOpen: () => void,
  ) {
    this.name = name;
    this.#fields = fields;
    this.#defaults = defaults;
    this.#buffer = new RowBuffer(fields, new Map(Object.entries(defaults)));
    this.#batchRows = batchRows;
    this.#send = send;
    this.#ensureOpen = ensureOpen;
  }

  /**
   * 行を 1 つ追加する
   *
   * 行はいったんメインスレッドに溜め、一定の行数または時間ごとにまとめてワーカーへ送る。
   * 値がスキーマに合わない場合は例外を投げ、その行は追加しない。
   * 行はプレーンオブジェクトとし、自身の列挙可能なプロパティだけを読む。プロトタイプ上の
   * プロパティと、列挙できないプロパティは読まない。スキーマにないプロパティは無視する。
   * 値の検証はカラムの並び順ではなく、プロパティのキーの順に行う。その後に、スキーマの
   * 並び順で、足りない NULL を許容しないカラムを検証する。
   * NULL を許容するカラムは、プロパティごと省略すると NULL になる。
   *
   * INT64 のカラムには bigint を渡す。number からの暗黙の変換は行わない。
   */
  append(row: RowOf<TableSchema>): void {
    this.#ensureOpen();
    this.#buffer.append(row);
    if (this.#buffer.rowCount >= this.#batchRows()) {
      this.flush();
    }
  }

  /**
   * カラム単位の値の並びとして、複数の行をまとめて追加する
   *
   * 高頻度の観測データ向けである。渡した配列はコピーするため、呼び出した後に
   * 書き換えても追加した内容には影響しない。
   * 行数が揃っていない場合や、値の並びがスキーマに合わない場合は例外を投げる。
   */
  appendBatch(batch: BatchOf<TableSchema>): void {
    this.#ensureOpen();
    const { rowCount, columns } = columnsFromBatch(
      this.#fields,
      batch,
      new Map(Object.entries(this.#defaults)),
    );
    if (rowCount === 0) {
      return;
    }
    // 行の順序を保つため、先に溜まっている行を送る
    this.flush();
    this.#send(this.name, rowCount, columns);
  }

  /**
   * メインスレッドに溜まっている行をワーカーへ送る
   *
   * コミットの前には自動で呼ばれるため、通常は呼び出す必要はない。
   */
  flush(): void {
    this.#ensureOpen();
    const { rowCount } = this.#buffer;
    if (rowCount === 0) {
      return;
    }
    this.#send(this.name, rowCount, this.#buffer.take());
  }
}
